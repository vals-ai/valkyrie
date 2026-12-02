import io
import json
import re
import sqlite3
import urllib.error
import urllib.request
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.message import Message
from functools import partial
from threading import Event
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, call
from uuid import UUID, uuid4

import boto3
import httpx
import pytest
from botocore.exceptions import ClientError, ParamValidationError, PartialCredentialsError
from fastapi.testclient import TestClient
from projects import cost, gateway, redshift_spend, tracker_cost
from projects.database import engine
from projects.main import app
from projects.models import Project, ProjectLimit, SpendType
from projects.schemas import LimitedProject
from sqlalchemy.orm import Session

_ORG = UUID("00000000-0000-0000-0000-0000000000a1")
_PROJECT = UUID("00000000-0000-0000-0000-0000000000c1")
_TOKEN = {"Authorization": "Bearer project-token"}
_TRACKER = "http://tracker.test"
_GATEWAY = "http://gateway.test"
_REGISTRY = f"{_GATEWAY}/registry"
_INTROSPECT = f"{_GATEWAY}/admin/managed-auth/machine/run-tokens/introspect"
_RUN_TOKEN = "mgwt_test"
_RUN_AUTH = {"Authorization": f"Bearer {_RUN_TOKEN}"}
_ROLE = "arn:aws:iam::123456789012:role/projects-reader"
_READER = "arn:aws:secretsmanager:us-east-1:123456789012:secret:reader"
_THROUGH = "2026-11-11T23:55:00Z"
_KEPT = "00000000-0000-0000-0000-000000000ad1"
_IDLE = "00000000-0000-0000-0000-0000000000d2"
_RELINKED = "00000000-0000-0000-0000-000000000ad3"
_IGNORED = "seller/ignored"
_SETTINGS = (
    "TRACKER_URL",
    "PROJECT_SERVICE_TOKEN",
    "MODEL_GATEWAY_URL",
    "MODEL_GATEWAY_PROJECT_AUTH_KEY",
    "GATEWAY_USAGE_REDSHIFT_ROLE_ARN",
)


class Warehouse:
    def __init__(self) -> None:
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.db.executescript(
            "CREATE TABLE usage_export_watermark (stage TEXT, data_through TEXT);"
            "CREATE TABLE usage_events (run_id TEXT, project_id TEXT, project_environment TEXT,"
            " project_org_id TEXT, completed_at TEXT, served_model_key TEXT, requested_model_key TEXT,"
            " agent_name TEXT, cost_usd NUMERIC);"
        )
        self.db.executemany(
            "INSERT INTO usage_export_watermark VALUES (?, ?)", [("dev", _THROUGH), ("prod", "2026-11-11T23:59:00Z")]
        )
        self.statements: list[dict[str, str]] = []
        self.records: list[list[dict[str, Any]]] = []
        self.session_requests = 0
        self.expiration = datetime.now(UTC) + timedelta(minutes=15)

    def event(
        self,
        minutes: int,
        cost: float | None,
        run: str | None = None,
        project: UUID | str | None = _PROJECT,
        environment: str | None = "dev",
        served: str | None = None,
        requested: str = "seller/billed",
        agent: str = "solver",
        org: str | None = str(_ORG),
    ) -> None:
        self.db.execute(
            "INSERT INTO usage_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                run,
                str(project) if project is not None else None,
                environment,
                org,
                (datetime.fromisoformat(_THROUGH) + timedelta(minutes=minutes - 55)).isoformat(),
                served,
                requested,
                agent,
                cost,
            ),
        )

    def execute_statement(
        self, WorkgroupName: str, Database: str, SecretArn: str, Sql: str, Parameters: list[dict[str, str]]
    ) -> dict[str, str]:
        assert (WorkgroupName, Database, SecretArn) == ("gateway-usage", "gateway_usage", _READER)
        parameters = {param["name"]: param["value"] for param in Parameters}
        self.statements.append(parameters)
        sql = re.sub(r"CAST\((:\w+) AS TIMESTAMPTZ\)", r"\1", Sql).replace("BTRIM(", "TRIM(")
        self.records = [
            [{"isNull": True} if field is None else {"stringValue": str(field)} for field in row]
            for row in self.db.execute(sql, parameters)
        ]
        return {"Id": "statement"}

    def describe_statement(self, Id: str) -> dict[str, str]:
        assert Id == "statement"
        return {"Status": "FINISHED"}

    def get_statement_result(self, Id: str, NextToken: str = "0") -> dict[str, object]:
        assert Id == "statement"
        start = int(NextToken)
        page: dict[str, object] = {"Records": self.records[start : start + 100]}
        if start + 100 < len(self.records):
            page["NextToken"] = str(start + 100)
        return page

    def assume_role(self, **kwargs: object) -> dict[str, object]:
        assert kwargs["RoleArn"] == _ROLE
        self.session_requests += 1
        return {
            "Credentials": {
                "AccessKeyId": "access",
                "SecretAccessKey": "secret",
                "SessionToken": "session",
                "Expiration": self.expiration,
            }
        }


@pytest.fixture
def warehouse(monkeypatch: pytest.MonkeyPatch) -> Iterator[Warehouse]:
    fake = Warehouse()

    def client(service: str, **kwargs: Any) -> Warehouse:
        assert kwargs["region_name"] == "us-east-1"
        if service == "redshift-data":
            assert kwargs["aws_session_token"] == "session"
        else:
            assert service == "sts"
        return fake

    monkeypatch.setattr(boto3, "client", client)
    for name, value in zip(
        redshift_spend.SETTINGS, (_ROLE, _READER, "gateway-usage", "gateway_usage", "main", "dev"), strict=True
    ):
        monkeypatch.setenv(name, value)
    yield fake
    fake.db.close()


@pytest.mark.description(
    "One warehouse statement sums budget spend only for requested projects and their budget windows."
)
def test_batched_budget_spend_filters_projects_org_stage_and_time(warehouse: Warehouse) -> None:
    second = UUID(int=2)
    warehouse.event(50, 1, environment="bench")
    warehouse.event(52, 2, project=second, environment="bench")
    warehouse.event(49, 30, project=second, environment="bench")
    warehouse.event(52, 40, org=str(UUID(int=3)), environment="bench")
    warehouse.event(52, 50)
    warehouse.event(52, 60, project=UUID(int=4), environment="bench")
    warehouse.event(53, 70, served=_IGNORED, environment="bench")
    warehouse.event(55, 80, environment="bench")
    reader = redshift_spend.RedshiftSpend()
    through = reader.watermark()
    projects = [
        LimitedProject(_PROJECT, _ORG, through - timedelta(minutes=5), Decimal(10)),
        LimitedProject(second, _ORG, through - timedelta(minutes=4), Decimal(10)),
    ]

    assert reader.budget_spend(_ORG, projects, "bench", (_IGNORED,), through) == {
        _PROJECT: Decimal(1),
        second: Decimal(2),
    }
    assert len(warehouse.statements) == 2


class Upstreams:
    def __init__(self) -> None:
        self.tracker_runs: list[dict[str, object]] = []
        self.linked: list[str] = []
        self.failure: tuple[str, int | Exception] | None = None
        self.calls: list[tuple[str, str, dict[str, str], Any]] = []
        self.registry_calls: list[httpx.Request] = []
        self.registry_timeout_once = False
        self.registry: object = {"models": {_IGNORED: {"metadata": {"ignored_for_cost": True}}}}
        self.legacy_grading: str | None = None
        self.legacy_through = [_THROUGH]
        self.timeouts: list[object] = []

    def urlopen(self, request: urllib.request.Request, timeout: float) -> io.BytesIO:
        body = request.data
        assert isinstance(body, bytes)
        response = self.response(
            httpx.Request(
                request.get_method(),
                request.full_url,
                headers=request.header_items(),
                content=body,
                extensions={"timeout": timeout},
            )
        )
        if response.is_error:
            raise urllib.error.HTTPError(request.full_url, response.status_code, "failed", Message(), None)
        return io.BytesIO(response.content)

    def response(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/registry":
            return self.registry_response(request)
        url = str(request.url)
        body: Any = json.loads(request.content) if request.content else None
        self.calls.append((request.method, url, dict(request.headers.items()), body))
        self.timeouts.append(request.extensions.get("timeout"))
        if self.failure is not None and url.startswith(self.failure[0]):
            return self.failure_response(self.failure[1])
        if url == _INTROSPECT:
            return httpx.Response(200, json={"org_id": str(_ORG), "project_id": str(_PROJECT)})
        if request.url.path.endswith("/linked-runs"):
            assert request.method == "GET" and body is None
            return self.linked_runs_response(request.url.params.get_list("run_ids"))
        if url.startswith(_TRACKER):
            return self.run_costs_response()
        if request.url.path == "/admin/managed-auth/machine/usage/run-sums":
            return self.legacy_run_sums_response(request, body)
        raise AssertionError(f"Unexpected request {url}")

    @staticmethod
    def failure_response(error: int | Exception) -> httpx.Response:
        if isinstance(error, int):
            return httpx.Response(error)
        raise error

    def linked_runs_response(self, run_ids: list[str]) -> httpx.Response:
        asked = {run.lower() for run in run_ids}
        return httpx.Response(
            200, json={"org_id": str(_ORG), "run_ids": [run for run in self.linked if run.lower() in asked]}
        )

    def run_costs_response(self) -> httpx.Response:
        runs = [{"by_type": {"sandbox": run["cost_usd"]}, **run} for run in self.tracker_runs]
        return httpx.Response(
            200, json={"org_id": str(_ORG), "project_id": str(_PROJECT), "environment": "dev", "runs": runs}
        )

    def legacy_run_sums_response(self, request: httpx.Request, body: dict[str, Any]) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer machine-test-key"
        assert body["project_environment"] in ("bench", "prod")
        run_rows = [{"run_id": run_id, "amount_usd": "5"} for run_id in body["run_ids"]]
        for row in run_rows:
            if self.legacy_grading is not None:
                row["grading_usd"] = self.legacy_grading
        batch = sum(url.endswith("/usage/run-sums") for _, url, _, _ in self.calls) - 1
        return httpx.Response(
            200,
            json={
                "runs": run_rows,
                "project_key": [{"run_id": None, "amount_usd": "7"}] if body["project_id"] else [],
                "through": self.legacy_through[batch],
            },
        )

    def registry_response(self, request: httpx.Request) -> httpx.Response:
        assert str(request.url).split("?")[0] == _REGISTRY
        self.registry_calls.append(request)
        if self.registry_timeout_once:
            self.registry_timeout_once = False
            raise httpx.ReadTimeout("registry timed out", request=request)
        if self.failure is not None and self.failure[0] == _REGISTRY:
            return self.failure_response(self.failure[1])
        return httpx.Response(200, json=self.registry)


@pytest.fixture(autouse=True)
def upstreams(monkeypatch: pytest.MonkeyPatch) -> Iterator[Upstreams]:
    fake = Upstreams()
    monkeypatch.setattr(urllib.request, "urlopen", fake.urlopen)
    gateway.registry_gateway.cache_clear()
    tracker_cost.tracker.cache_clear()
    http_client = httpx.Client
    with httpx.MockTransport(fake.response) as transport:
        monkeypatch.setattr(httpx, "Client", partial(http_client, transport=transport))
        yield fake
    gateway.registry_gateway.cache_clear()
    tracker_cost.tracker.cache_clear()


@pytest.fixture
def client(client: TestClient, monkeypatch: pytest.MonkeyPatch, warehouse: Warehouse) -> TestClient:
    monkeypatch.setenv("TRACKER_URL", _TRACKER)
    monkeypatch.setenv("MODEL_GATEWAY_URL", _GATEWAY)
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "shared-projects-test-key")
    monkeypatch.delenv("MODEL_GATEWAY_MACHINE_API_KEY", raising=False)
    monkeypatch.setenv("VALKYRIE_STAGE", "dev")
    with Session(app.dependency_overrides[engine]()) as session:
        session.add(
            Project(
                id=_PROJECT,
                org_id=_ORG,
                handle="router-bench",
                name="Router Bench",
                spend_type=SpendType.CUSTOMER,
                extra_tags={},
                created_at=datetime(2026, 11, 1, tzinfo=UTC),
            )
        )
        session.commit()
    return client


def _cost(
    client: TestClient, project: UUID = _PROJECT, org: UUID = _ORG, environment: str = "dev", **headers: str
) -> Any:
    return client.get(
        f"/orgs/{org}/projects/{project}/cost", params={"environment": environment}, headers=headers or _TOKEN
    )


def _dollars(response: Any, *fields: str) -> tuple[Decimal, ...]:
    assert response.status_code == 200
    return tuple(Decimal(response.json()[field]) for field in fields)


@pytest.fixture(params=["bench", "prod"])
def cutover_baseline(
    request: pytest.FixtureRequest,
    client: TestClient,
    upstreams: Upstreams,
    warehouse: Warehouse,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[str, httpx.Response]:
    stage: str = request.param
    grading = 3 if stage == "prod" else 0
    monkeypatch.setenv("VALKYRIE_STAGE", stage)
    monkeypatch.setenv("GATEWAY_STAGE", stage)
    monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
    upstreams.tracker_runs = [{"run_id": _KEPT, "cost_usd": 1}]
    upstreams.legacy_grading = str(grading) if grading else None
    warehouse.db.execute("DELETE FROM usage_export_watermark WHERE stage = ?", (stage,))
    warehouse.db.execute("INSERT INTO usage_export_watermark VALUES (?, ?)", (stage, _THROUGH))
    warehouse.event(54, 5 - grading, _KEPT, environment=stage)
    warehouse.event(54, grading, _KEPT, environment=stage, agent="grader")
    warehouse.event(54, 7, environment=stage)
    with monkeypatch.context() as unconfigured:
        for setting in redshift_spend.READER_SETTINGS:
            unconfigured.delenv(setting)
        unconfigured.delenv("MODEL_GATEWAY_PROJECT_AUTH_KEY")
        return stage, _cost(client, environment=stage)


class TestProjectCost:
    @pytest.mark.parametrize(
        ("value", "status"),
        [(None, 503), ("yesterday", 503), ("2026-11-11 23:55:00", 503), ("2026-11-11 15:55:00-08", 200)],
        ids=["missing", "invalid", "naive", "offset"],
    )
    @pytest.mark.description("An unusable stage watermark fails first, and an offset watermark is reported in UTC.")
    def test_stage_watermark(
        self,
        client: TestClient,
        upstreams: Upstreams,
        warehouse: Warehouse,
        value: str | None,
        status: int,
    ) -> None:
        warehouse.db.execute("DELETE FROM usage_export_watermark WHERE stage = 'dev'")
        if value is not None:
            warehouse.db.execute("INSERT INTO usage_export_watermark VALUES ('dev', ?)", (value,))
        response = _cost(client)
        assert response.status_code == status
        if status == 200:
            assert response.json()["through"] == _THROUGH
        else:
            assert warehouse.statements == [{"stage": "dev"}]
            assert not upstreams.calls and not upstreams.registry_calls

    @pytest.mark.description("Usage at the export cutoff stays out of project cost until the watermark advances.")
    def test_exported_usage_waits_for_watermark(self, client: TestClient, warehouse: Warehouse) -> None:
        warehouse.event(54, 2)
        warehouse.event(55, 5)

        pending = _cost(client)

        assert _dollars(pending, "total_usd") == (2,)
        assert pending.json()["through"] == _THROUGH

        next_through = "2026-11-11T23:56:00Z"
        warehouse.db.execute("UPDATE usage_export_watermark SET data_through = ? WHERE stage = 'dev'", (next_through,))

        published = _cost(client)
        quiet = _cost(client)

        assert _dollars(published, "total_usd") == _dollars(quiet, "total_usd") == (7,)
        assert published.json()["through"] == quiet.json()["through"] == next_through

    @pytest.mark.description("Overlapping cost reads keep their own cutoffs when the export advances.")
    def test_each_request_keeps_its_watermark(
        self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        first_read_at_registry = Event()
        resume_first_read = Event()
        read_registry = upstreams.registry_response
        next_through = "2026-11-11T23:57:00Z"
        warehouse.event(54, 2)
        warehouse.event(56, 5)

        def registry_response(request: httpx.Request) -> httpx.Response:
            if not first_read_at_registry.is_set():
                first_read_at_registry.set()
                assert resume_first_read.wait(timeout=5)
            return read_registry(request)

        monkeypatch.setattr(upstreams, "registry_response", registry_response)
        with ThreadPoolExecutor(max_workers=1) as executor:
            first = executor.submit(_cost, client)
            try:
                assert first_read_at_registry.wait(timeout=5)
                warehouse.db.execute(
                    "UPDATE usage_export_watermark SET data_through = ? WHERE stage = 'dev'", (next_through,)
                )
                second = _cost(client)
            finally:
                resume_first_read.set()
            original = first.result(timeout=5)

        assert _dollars(original, "total_usd") == (2,)
        assert original.json()["through"] == _THROUGH
        assert _dollars(second, "total_usd") == (7,)
        assert second.json()["through"] == next_through

    @pytest.mark.description("An invalid reader ARN identifies the setting without exposing its value.")
    def test_invalid_reader_arn_logs_setting(
        self,
        client: TestClient,
        warehouse: Warehouse,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setenv("GATEWAY_USAGE_REDSHIFT_READER_SECRET_ARN", "invalid-reader-value")

        response = _cost(client)

        assert response.status_code == 503
        assert response.json() == {"detail": "A project spend source failed"}
        assert "GATEWAY_USAGE_REDSHIFT_READER_SECRET_ARN must be an ARN with a region" in caplog.messages
        assert "invalid-reader-value" not in caplog.text
        assert warehouse.session_requests == 0

    @pytest.mark.description("An invalid Redshift schema returns 503 before opening a warehouse session.")
    def test_invalid_schema(self, client: TestClient, warehouse: Warehouse, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("GATEWAY_USAGE_REDSHIFT_SCHEMA_NAME", "invalid-schema")
        assume_role = Mock(side_effect=AssertionError("The schema must be rejected before opening a warehouse session"))
        monkeypatch.setattr(warehouse, "assume_role", assume_role)

        response = _cost(client)

        assert response.status_code == 503
        assert response.json() == {"detail": "A project spend source failed"}
        assume_role.assert_not_called()

    @pytest.mark.description("A Redshift statement still running at its deadline is cancelled and returns 503.")
    def test_statement_deadline(
        self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ticks = iter((0, 0, redshift_spend.STATEMENT_SECONDS))
        monkeypatch.setattr(redshift_spend, "time", SimpleNamespace(monotonic=lambda: next(ticks), sleep=Mock()))
        describe = Mock(side_effect=[{"Status": "STARTED"}, {"Status": "FINISHED"}, {"Status": "FINISHED"}])
        cancel = Mock()
        monkeypatch.setattr(warehouse, "describe_statement", describe)
        monkeypatch.setattr(warehouse, "cancel_statement", cancel, raising=False)

        assert _cost(client).status_code == 503
        cancel.assert_called_once_with(Id="statement")
        describe.assert_called_once_with(Id="statement")
        assert not upstreams.registry_calls and not upstreams.calls

    @pytest.mark.parametrize(
        ("status", "error", "reason"),
        [
            ("FAILED", 'ERROR: permission denied for relation "private_value"', "permission denied"),
            ("FAILED", 'ERROR: relation "private_value" does not exist', "missing relation or schema"),
            ("FAILED", 'ERROR: syntax error at or near "private_value"', "syntax error"),
            ("FAILED", "ERROR: unexpected error for private_value", "unclassified error"),
            pytest.param("ABORTED", "private_value", None, id="aborted"),
        ],
    )
    @pytest.mark.description("A failed or aborted Redshift statement returns 503 without polling again.")
    def test_statement_failure(
        self,
        client: TestClient,
        warehouse: Warehouse,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        status: str,
        error: str,
        reason: str | None,
    ) -> None:
        describe = Mock(return_value={"Status": status, "Error": error})
        sleep = Mock(side_effect=AssertionError("A terminal statement must not wait for another poll"))
        monkeypatch.setattr(warehouse, "describe_statement", describe)
        monkeypatch.setattr(redshift_spend, "time", SimpleNamespace(monotonic=lambda: 0, sleep=sleep))

        response = _cost(client)

        assert response.status_code == 503
        assert response.json() == {"detail": "A project spend source failed"}
        describe.assert_called_once_with(Id="statement")
        sleep.assert_not_called()
        if reason is not None:
            assert f"Redshift spend query statement failed ({reason})" in caplog.messages
        assert "private_value" not in caplog.text

    @pytest.mark.parametrize(
        "error",
        [
            ClientError({"Error": {"Code": "AccessDenied"}}, "AssumeRole"),
            ParamValidationError(report="invalid parameters"),
            PartialCredentialsError(provider="local", cred_var="AWS_SECRET_ACCESS_KEY"),
        ],
        ids=["service-error", "invalid-parameters", "partial-credentials"],
    )
    @pytest.mark.description("AWS service, request validation, and credential failures return a generic 503.")
    def test_aws_failure(
        self, client: TestClient, warehouse: Warehouse, monkeypatch: pytest.MonkeyPatch, error: Exception
    ) -> None:
        monkeypatch.setattr(warehouse, "assume_role", Mock(side_effect=error))

        response = _cost(client)

        assert response.status_code == 503
        assert response.json() == {"detail": "A project spend source failed"}

    @pytest.mark.description("A result page pending at the statement deadline is skipped and cost returns 503.")
    def test_result_deadline(
        self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ticks = iter((0, 0, redshift_spend.STATEMENT_SECONDS))
        monkeypatch.setattr(redshift_spend, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
        get_results = Mock(return_value={"Records": [[{"stringValue": _THROUGH}]], "NextToken": "1"})
        monkeypatch.setattr(warehouse, "get_statement_result", get_results)

        assert _cost(client).status_code == 503
        get_results.assert_called_once_with(Id="statement")
        assert not upstreams.registry_calls and not upstreams.calls

    @pytest.mark.description("Each cost read uses one reader session for both the cutoff and the sums.")
    def test_one_reader_session_per_request(self, client: TestClient, warehouse: Warehouse) -> None:
        assert _cost(client).status_code == 200
        assert warehouse.session_requests == 1
        assert len(warehouse.statements) == 2

        assert _cost(client).status_code == 200
        assert warehouse.session_requests == 2

    @pytest.mark.description(
        "Repeated or reordered pending statuses still require a finished statement before results."
    )
    def test_waits_for_statement(
        self, client: TestClient, warehouse: Warehouse, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sleep = Mock()
        monkeypatch.setattr(redshift_spend, "time", SimpleNamespace(monotonic=lambda: 0, sleep=sleep))
        describe = Mock(
            side_effect=[{"Status": status} for status in ("STARTED", "PICKED", "STARTED", "FINISHED", "FINISHED")]
        )
        monkeypatch.setattr(warehouse, "describe_statement", describe)
        timeline = Mock()
        timeline.attach_mock(describe, "describe")
        get_results = timeline.get_results
        get_results.side_effect = warehouse.get_statement_result
        monkeypatch.setattr(warehouse, "get_statement_result", get_results)

        assert _cost(client).status_code == 200
        assert sleep.call_args_list == [call(0.25)] * 3
        assert timeline.mock_calls == [
            call.describe(Id="statement"),
            call.describe(Id="statement"),
            call.describe(Id="statement"),
            call.describe(Id="statement"),
            call.get_results(Id="statement"),
            call.describe(Id="statement"),
            call.get_results(Id="statement"),
        ]

    @pytest.mark.description("Each Redshift cost read uses the current registry flags and surfaces registry failures.")
    def test_reads_registry_per_request(self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse) -> None:
        warehouse.event(54, 5, served=_IGNORED)
        assert _dollars(_cost(client), "total_usd") == (0,)
        upstreams.failure = (_REGISTRY, 503)
        assert _cost(client).status_code == 503
        upstreams.failure = None
        assert _dollars(_cost(client), "total_usd") == (0,)
        assert len(upstreams.registry_calls) == 3

    @pytest.mark.description("A transient registry timeout is retried with the same deprecated-model filter.")
    def test_retries_registry_timeout(self, client: TestClient, upstreams: Upstreams) -> None:
        upstreams.registry_timeout_once = True
        assert _cost(client).status_code == 200
        assert [request.url.params["include_deprecated"] for request in upstreams.registry_calls] == ["true", "true"]

    @pytest.mark.parametrize(
        ("spelling", "uppercase", "mixed_tracker_case"),
        [
            ("{}", False, False),
            ("{}", True, False),
            ("{0.hex}", True, False),
            ("{{{0}}}", False, False),
            ("{0.urn}", False, False),
            ("{{{0.urn}}}", True, False),
            ("{}", False, True),
        ],
        ids=["plain", "uppercase", "compact", "braces", "urn", "braced-urn", "mixed-tracker-case"],
    )
    @pytest.mark.description("Ledger run UUIDs count linked spend once across spelling and case variations.")
    def test_linked_run_spend_matches_tracker_ids(
        self,
        client: TestClient,
        upstreams: Upstreams,
        warehouse: Warehouse,
        spelling: str,
        uppercase: bool,
        mixed_tracker_case: bool,
    ) -> None:
        upstreams.tracker_runs = [
            {"run_id": _KEPT.replace("ad", "aD") if mixed_tracker_case else _KEPT, "cost_usd": 0.0}
        ]
        upstreams.linked = [_RELINKED.replace("ad", "aD") if mixed_tracker_case else _RELINKED]
        for run, amount in ((_KEPT, 5), (_RELINKED, 7)):
            stored = spelling.format(UUID(run))
            warehouse.event(54, amount, stored.upper() if uppercase else stored)
        assert _dollars(_cost(client), "run_model_usd", "key_model_usd", "total_usd") == (5, 0, 5)

    @pytest.mark.parametrize(
        ("org", "run_usd", "key_usd"),
        [(str(_ORG).upper(), 5, 7), (str(UUID(int=1)), 0, 0), (None, 5, 0)],
        ids=["matching-uppercase-org", "another-org", "legacy-untagged"],
    )
    @pytest.mark.description("Run spend allows legacy untagged rows and key spend requires a matching organization.")
    def test_spend_organization(
        self,
        client: TestClient,
        upstreams: Upstreams,
        warehouse: Warehouse,
        org: str | None,
        run_usd: int,
        key_usd: int,
    ) -> None:
        upstreams.tracker_runs = [{"run_id": _KEPT, "cost_usd": 0.0}]
        warehouse.event(54, 5, _KEPT, org=org)
        warehouse.event(54, 7, project=str(_PROJECT).upper(), org=org)
        assert _dollars(_cost(client), "run_model_usd", "key_model_usd") == (run_usd, key_usd)

    @pytest.mark.parametrize(
        ("served", "requested", "expected"),
        [
            (_IGNORED, "seller/billed", 0),
            (None, _IGNORED, 0),
            ("seller/billed", _IGNORED, 5),
            (None, "seller/unknown", 5),
        ],
    )
    @pytest.mark.description("Registry flags zero cost using the served model first and the shared Projects key.")
    def test_ignored_cost(
        self,
        client: TestClient,
        upstreams: Upstreams,
        warehouse: Warehouse,
        served: str | None,
        requested: str,
        expected: int,
    ) -> None:
        warehouse.event(54, 5, "a1b2c3d4", served=served, requested=requested)
        assert _dollars(_cost(client), "key_model_usd", "total_usd") == (expected, expected)
        assert len(warehouse.statements) == 2 and len(upstreams.calls) == 1
        (request,) = upstreams.registry_calls
        assert request.method == "GET"
        assert request.url.params["include_deprecated"] == "true"
        assert request.headers["Authorization"] == "Bearer shared-projects-test-key"

    @pytest.mark.parametrize(
        "failure",
        [
            401,
            503,
            httpx.ReadTimeout("registry timed out"),
            {},
            {"models": {}},
            {"models": {_IGNORED: {"metadata": {"ignored_for_cost": "false"}}}},
        ],
        ids=["denied", "unavailable", "timeout", "missing-models", "empty-models", "non-boolean"],
    )
    @pytest.mark.description("An unavailable or unusable registry returns 503 before Tracker and Redshift sums.")
    def test_registry_unavailable(
        self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse, failure: object
    ) -> None:
        if isinstance(failure, (int, Exception)):
            upstreams.failure = (_REGISTRY, failure)
        else:
            upstreams.registry = failure
        assert _cost(client).status_code == 503
        assert len(upstreams.registry_calls) == (2 if isinstance(failure, httpx.ReadTimeout) else 1)
        assert not upstreams.calls
        assert warehouse.statements == [{"stage": "dev"}]

    @pytest.mark.parametrize(("agent", "expected"), [("grader", 12), ("solver", 0)])
    @pytest.mark.description("The grading subtotal adds billed grader events across both model spend sources.")
    def test_splits_grader_dollars(
        self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse, agent: str, expected: int
    ) -> None:
        upstreams.tracker_runs = [{"run_id": _KEPT, "cost_usd": 0.0}]
        warehouse.event(54, 5, _KEPT, agent=agent)
        warehouse.event(54, 7, agent=agent)
        warehouse.event(54, 11, requested=_IGNORED, agent="grader")
        assert _dollars(_cost(client), "total_usd", "grading_model_usd") == (12, expected)

    @pytest.mark.description(
        "Total is Tracker dollars plus model dollars on the project's runs and on its key outside any linked run."
    )
    def test_total_adds_tracker_runs_and_key_outside_runs(
        self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse
    ) -> None:
        upstreams.tracker_runs = [{"run_id": _KEPT, "cost_usd": 1.5}, {"run_id": _IDLE, "cost_usd": 0.0}]
        upstreams.linked = [_RELINKED]
        warehouse.event(54, 2.25, _KEPT, project=uuid4())
        warehouse.event(54, 0.25, _IDLE)
        warehouse.event(54, 7, _RELINKED, agent="grader")
        warehouse.event(54, 0.75, "a1b2c3d4")
        warehouse.event(54, 11, environment="bench")
        warehouse.event(54, 19, project=uuid4())
        warehouse.event(54, None)
        warehouse.event(55, 13, _KEPT)
        warehouse.event(56, 17)
        response = _cost(client)
        body = response.json()
        assert (body["org_id"], body["project_id"], body["environment"]) == (str(_ORG), str(_PROJECT), "dev")
        assert body["through"] == _THROUGH
        fields = ("tracker_usd", "run_model_usd", "key_model_usd", "model_usd", "total_usd")
        assert _dollars(response, *fields) == tuple(map(Decimal, ("1.5", "2.5", "0.75", "3.25", "4.75")))
        assert [
            scope["stringValue"] for scope, run, *_ in warehouse.records if run.get("stringValue") == UUID(_IDLE).hex
        ] == ["run"]
        assert Decimal(body["tracker_by_type_usd"]["sandbox"]) == Decimal("1.5")
        method, url, headers, _ = upstreams.calls[0]
        assert method == "GET" and url.endswith(f"/orgs/{_ORG}/projects/{_PROJECT}/run-costs?environment=dev")
        assert headers["authorization"] == "Bearer project-token"
        method, url, _, body = upstreams.calls[1]
        assert (method, url) == ("GET", f"{_TRACKER}/project-service/orgs/{_ORG}/linked-runs?run_ids={_RELINKED}")
        assert body is None
        assert all(timeout for timeout in upstreams.timeouts)

    @pytest.mark.description("Redshift batches runs in groups of 1000 and reads project key spend once.")
    def test_batches_runs(self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse) -> None:
        runs = [str(uuid4()) for _ in range(1001)]
        upstreams.tracker_runs = [{"run_id": run, "cost_usd": 0.0} for run in runs]
        for run in runs:
            warehouse.event(54, 1, run)
        warehouse.event(54, 1, "a1b2c3d4")
        assert _dollars(_cost(client), "total_usd") == (1002,)
        first, second = warehouse.statements[1:]
        assert [sum(name.startswith("run_") for name in params) for params in (first, second)] == [1000, 1]
        assert [params.get("project_id") for params in (first, second)] == [str(_PROJECT), None]
        assert first["through"] == second["through"] == datetime.fromisoformat(_THROUGH).isoformat()

    @pytest.mark.description("Linked-run lookups use the Tracker batch limit and apply results from every batch.")
    def test_batches_linked_runs(self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse) -> None:
        candidates = [str(UUID(int=index)) for index in range(1, 130)]
        upstreams.linked = [candidates[0], candidates[-1]]
        for run in candidates:
            warehouse.event(54, 1, run)

        assert _dollars(_cost(client), "key_model_usd") == (127,)
        batches = [
            httpx.URL(url).params.get_list("run_ids")
            for _, url, _, _ in upstreams.calls
            if httpx.URL(url).path.endswith("/linked-runs")
        ]
        assert batches == [candidates[:128], candidates[128:]]

    @pytest.mark.description("Tracker receives the URL-encoded environment and Redshift receives it as a parameter.")
    def test_encodes_environment(self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse) -> None:
        assert _cost(client, environment="prod&environment=dev").status_code == 200
        assert upstreams.calls[0][1].endswith("/run-costs?environment=prod%26environment%3Ddev")
        assert warehouse.statements[1]["project_environment"] == "prod&environment=dev"

    @pytest.mark.parametrize("org", [_ORG, uuid4()], ids=["unknown-project", "other-org"])
    @pytest.mark.description("A project not in the org is 404 and neither upstream is called.")
    def test_unknown_project(self, client: TestClient, upstreams: Upstreams, org: UUID) -> None:
        response = _cost(client, project=uuid4() if org == _ORG else _PROJECT, org=org)

        assert (response.status_code, response.json()) == (404, {"detail": "Project not found"})
        assert upstreams.calls == []

    @pytest.mark.description("A deleted project is 404 and neither upstream is called.")
    def test_deleted_project(self, client: TestClient, upstreams: Upstreams) -> None:
        with Session(app.dependency_overrides[engine]()) as session:
            session.get_one(Project, _PROJECT).deleted_at = datetime(2026, 11, 2, tzinfo=UTC)
            session.commit()

        response = _cost(client)

        assert (response.status_code, response.json()) == (404, {"detail": "Project not found"})
        assert upstreams.calls == []

    @pytest.mark.description("Only the project service token is accepted.")
    def test_needs_token(self, client: TestClient, upstreams: Upstreams) -> None:
        assert _cost(client, Authorization="Bearer wrong").status_code == 401
        assert upstreams.calls == []

    @pytest.mark.description("The cost route answers 409 when Tracker serves another environment.")
    def test_tracker_other_environment(self, client: TestClient, upstreams: Upstreams) -> None:
        upstreams.failure = (_TRACKER, 409)

        assert _cost(client).status_code == 409
        assert len(upstreams.calls) == 1

    @pytest.mark.description("A linked-run lookup conflict returns 503 because it cannot attest spend attribution.")
    def test_linked_run_lookup_conflict(self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse) -> None:
        warehouse.event(54, 5, run=_RELINKED)
        url = f"{_TRACKER}/project-service/orgs/{_ORG}/linked-runs"
        upstreams.failure = (url, 409)

        assert _cost(client).status_code == 503
        assert [(method, body) for method, target, _, body in upstreams.calls if target.startswith(url)] == [
            ("GET", None)
        ]

    @pytest.mark.description("Unconfigured bench and prod get model spend and the cutoff from Gateway.")
    def test_unconfigured_stage_reads_gateway(
        self, cutover_baseline: tuple[str, httpx.Response], upstreams: Upstreams, warehouse: Warehouse
    ) -> None:
        stage, response = cutover_baseline
        fields = ("run_model_usd", "key_model_usd", "grading_model_usd", "total_usd")
        assert _dollars(response, *fields) == (5, 7, 3 if stage == "prod" else 0, 13)
        assert response.json()["through"] == _THROUGH
        assert not warehouse.statements and not upstreams.registry_calls
        assert upstreams.calls[-1][3] == {"run_ids": [_KEPT], "project_environment": stage, "project_id": str(_PROJECT)}
        assert upstreams.timeouts[-1] == 20

    @pytest.mark.description("Bench and prod return the same cost when their model spend source switches to Redshift.")
    def test_stage_reader_cutover(
        self,
        client: TestClient,
        cutover_baseline: tuple[str, httpx.Response],
        upstreams: Upstreams,
        warehouse: Warehouse,
    ) -> None:
        stage, baseline = cutover_baseline
        baseline_calls = len(upstreams.calls)
        direct = _cost(client, environment=stage)

        assert direct.status_code == 200
        assert direct.json() == baseline.json()
        assert warehouse.statements[:1] == [{"stage": stage}]
        assert [request.url.params["include_deprecated"] for request in upstreams.registry_calls] == ["true"]
        assert [method for method, _, _, _ in upstreams.calls[baseline_calls:]] == ["GET"]

    @pytest.mark.description("A malformed Gateway spend response returns a generic 503.")
    def test_malformed_legacy_reply(
        self, client: TestClient, upstreams: Upstreams, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "bench")
        monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
        for setting in redshift_spend.READER_SETTINGS:
            monkeypatch.delenv(setting)
        reply = Mock(return_value=httpx.Response(200, content=b"not json"))
        monkeypatch.setattr(upstreams, "legacy_run_sums_response", reply)

        response = _cost(client, environment="bench")

        assert response.status_code == 503
        assert response.json() == {"detail": "A project spend source failed"}
        reply.assert_called_once()

    @pytest.mark.parametrize("stage", ["bench", "prod"])
    @pytest.mark.description("The fallback returns 503 before calling upstreams when the machine key is missing.")
    def test_missing_legacy_machine_key(
        self, client: TestClient, upstreams: Upstreams, monkeypatch: pytest.MonkeyPatch, stage: str
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", stage)
        monkeypatch.delenv("MODEL_GATEWAY_MACHINE_API_KEY", raising=False)
        for setting in redshift_spend.READER_SETTINGS:
            monkeypatch.delenv(setting)

        response = _cost(client, environment=stage)

        assert response.status_code == 503
        assert response.json() == {"detail": "Project spend sources are not configured"}
        assert not upstreams.calls and not upstreams.registry_calls

    @pytest.mark.description("The fallback reports the earliest cutoff across batches and reads key spend once.")
    def test_legacy_batches(self, client: TestClient, upstreams: Upstreams, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "bench")
        monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
        for setting in redshift_spend.READER_SETTINGS:
            monkeypatch.delenv(setting)
        monkeypatch.setattr(cost, "GATEWAY_RUN_LIMIT", 1)
        upstreams.tracker_runs = [{"run_id": run_id, "cost_usd": 1} for run_id in (_KEPT, _IDLE)]
        upstreams.legacy_through = ["2026-11-12T00:00:00Z", _THROUGH]
        response = _cost(client, environment="bench")
        assert _dollars(response, "run_model_usd", "key_model_usd", "total_usd") == (10, 7, 19)
        assert response.json()["through"] == _THROUGH
        assert [call[3]["project_id"] for call in upstreams.calls[1:]] == [str(_PROJECT), None]

    @pytest.mark.description("A partially configured stage returns 503 without using legacy Gateway spend.")
    def test_partial_redshift_configuration(
        self, client: TestClient, warehouse: Warehouse, upstreams: Upstreams, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "bench")
        monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
        monkeypatch.delenv("GATEWAY_USAGE_REDSHIFT_READER_SECRET_ARN")
        assert _cost(client, environment="bench").status_code == 503
        assert not warehouse.statements and not upstreams.calls and not upstreams.registry_calls

    @pytest.mark.parametrize(
        "failure",
        [
            (_TRACKER, 500),
            (_TRACKER, httpx.ConnectError("refused")),
            (_TRACKER, httpx.ReadTimeout("timed out")),
            (_TRACKER, httpx.RemoteProtocolError("disconnected")),
            (_TRACKER, httpx.ReadError("incomplete reply")),
        ],
        ids=["tracker-500", "refused", "timeout", "disconnected", "incomplete"],
    )
    @pytest.mark.description("The cost route answers 503 when an upstream fails, never a partial total.")
    def test_upstream_failure(
        self, client: TestClient, upstreams: Upstreams, failure: tuple[str, int | Exception]
    ) -> None:
        upstreams.failure = failure

        assert _cost(client).status_code == 503

    @pytest.mark.parametrize(
        "reply",
        [
            {"tracker_runs": [{"run_id": _KEPT, "cost_usd": "lots"}]},
            {"tracker_runs": [{"run_id": _KEPT, "cost_usd": 1.5, "by_type": None}]},
        ],
        ids=["tracker-cost", "tracker-by-type"],
    )
    @pytest.mark.description("The cost route answers 503 when an upstream reply carries a malformed field.")
    def test_malformed_reply(self, client: TestClient, upstreams: Upstreams, reply: dict[str, Any]) -> None:
        upstreams.tracker_runs = [{"run_id": _KEPT, "cost_usd": 1.5}]
        for name, value in reply.items():
            setattr(upstreams, name, value)

        assert _cost(client).status_code == 503

    @pytest.mark.description("An internal cost calculation error reaches the server error handler.")
    def test_calculation_bug_returns_500(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(cost, "_model_totals", Mock(side_effect=TypeError("calculation bug")))
        with TestClient(app, raise_server_exceptions=False) as caller:
            assert _cost(caller).status_code == 500

    @pytest.mark.parametrize("setting", _SETTINGS)
    @pytest.mark.description("The cost route answers 503 without calling upstreams when a setting is unset.")
    def test_unset_setting(
        self, client: TestClient, upstreams: Upstreams, monkeypatch: pytest.MonkeyPatch, setting: str
    ) -> None:
        monkeypatch.delenv(setting)

        assert _cost(client, Authorization="Bearer project-token").status_code == 503
        assert not upstreams.calls and not upstreams.registry_calls


def _budget(client: TestClient, project: UUID = _PROJECT, environment: str = "dev") -> Any:
    return client.get(f"/orgs/{_ORG}/projects/{project}/budget", params={"environment": environment}, headers=_TOKEN)


def _save_limit(dollars: str) -> None:
    with Session(app.dependency_overrides[engine]()) as session:
        session.add(
            ProjectLimit(
                project_id=_PROJECT,
                limit_dollars=Decimal(dollars),
                version=1,
                updated_at=datetime(2026, 11, 2, tzinfo=UTC),
            )
        )
        session.commit()


class TestProjectBudget:
    @pytest.mark.description(
        "Budget spend is the cost route total and the remaining dollars are the limit minus spend."
    )
    def test_limit_set(self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse) -> None:
        _save_limit("10")
        upstreams.tracker_runs = [{"run_id": _KEPT, "cost_usd": 1.5}]
        warehouse.event(54, 2.25, _KEPT, project=uuid4())
        warehouse.event(54, 1, "a1b2c3d4")
        cost_total = Decimal(_cost(client).json()["total_usd"])
        cost_reads = ([(method, url) for method, url, _, _ in upstreams.calls], warehouse.statements)
        upstreams.calls, warehouse.statements, upstreams.registry_calls = [], [], []

        response = _budget(client)

        assert _dollars(response, "limit_usd", "spend_usd", "remaining_usd") == (
            Decimal(10),
            cost_total,
            Decimal("5.25"),
        )
        assert cost_total == Decimal("4.75")
        assert response.json()["data_through"] == _THROUGH
        budget_reads = ([(method, url) for method, url, _, _ in upstreams.calls], warehouse.statements)
        assert budget_reads == cost_reads
        assert len(upstreams.registry_calls) == 1

    @pytest.mark.description("A project with no saved limit has a null limit and null remaining dollars.")
    def test_no_limit(self, client: TestClient, warehouse: Warehouse) -> None:
        warehouse.event(54, 0.75, "a1b2c3d4")

        response = _budget(client)

        assert _dollars(response, "spend_usd") == (Decimal("0.75"),)
        assert (response.json()["limit_usd"], response.json()["remaining_usd"]) == (None, None)

    @pytest.mark.description("Spend over the limit leaves zero remaining dollars, never a negative amount.")
    def test_spend_over_limit(self, client: TestClient, warehouse: Warehouse) -> None:
        _save_limit("1")
        warehouse.event(54, 3, "a1b2c3d4")

        response = _budget(client)

        assert _dollars(response, "limit_usd", "spend_usd", "remaining_usd") == (Decimal(1), Decimal(3), Decimal(0))

    @pytest.mark.description("A project not in the org is 404 and neither upstream is called.")
    def test_unknown_project(self, client: TestClient, upstreams: Upstreams) -> None:
        response = _budget(client, project=uuid4())

        assert (response.status_code, response.json()) == (404, {"detail": "Project not found"})
        assert not upstreams.calls and not upstreams.registry_calls

    @pytest.mark.description("The budget route answers 409 when Tracker serves another environment.")
    def test_tracker_other_environment(self, client: TestClient, upstreams: Upstreams) -> None:
        _save_limit("10")
        upstreams.failure = (_TRACKER, 409)

        assert _budget(client).status_code == 409

    @pytest.mark.description("The budget route answers 503 when the Gateway registry fails, never a remaining amount.")
    def test_upstream_failure(self, client: TestClient, upstreams: Upstreams) -> None:
        _save_limit("10")
        upstreams.failure = (_REGISTRY, 503)

        assert _budget(client).status_code == 503

    @pytest.mark.description("The machine budget route still accepts only the project service credential.")
    def test_machine_route_keeps_its_own_authentication(self, client: TestClient, upstreams: Upstreams) -> None:
        path = f"/orgs/{_ORG}/projects/{_PROJECT}/budget"

        rejected = client.get(path, params={"environment": "dev"}, headers=_RUN_AUTH)
        accepted = client.get(path, params={"environment": "dev"}, headers=_TOKEN)

        assert rejected.status_code == 401
        assert accepted.status_code == 200
        assert all(url != _INTROSPECT for _, url, _, _ in upstreams.calls)


class TestRunTokenBudget:
    @pytest.mark.description("A run token reads the saved project budget for the project Gateway resolves.")
    def test_returns_verified_project_budget(
        self, client: TestClient, upstreams: Upstreams, warehouse: Warehouse
    ) -> None:
        _save_limit("10")
        upstreams.tracker_runs = [{"run_id": _KEPT, "cost_usd": 1.5}]
        warehouse.event(54, 3.25, _IDLE)
        expected = _budget(client).json()
        upstreams.calls.clear()

        response = client.get("/budget", headers=_RUN_AUTH, params={"project_id": str(uuid4()), "environment": "prod"})

        assert response.status_code == 200
        assert response.json() == expected
        method, url, headers, body = upstreams.calls[0]
        assert (method, url) == ("POST", _INTROSPECT)
        assert headers["authorization"] == "Bearer shared-projects-test-key"
        assert body == {"run_token": _RUN_TOKEN}

    @pytest.mark.description("Missing authorization and the service credential cannot read a run budget.")
    @pytest.mark.parametrize("headers", [{}, _TOKEN], ids=["missing", "machine"])
    def test_non_run_credentials_are_rejected(
        self, client: TestClient, upstreams: Upstreams, headers: dict[str, str]
    ) -> None:
        response = client.get("/budget", headers=headers)

        assert response.status_code == 401
        assert not upstreams.calls and not upstreams.registry_calls

    @pytest.mark.description("Failure to verify a run token never exposes the project budget.")
    @pytest.mark.parametrize(
        ("failure", "expected"),
        [(401, 401), (503, 503), (httpx.ReadTimeout("introspection timed out"), 503)],
        ids=["invalid", "unavailable", "timeout"],
    )
    def test_gateway_failure_fails_closed(
        self, client: TestClient, upstreams: Upstreams, failure: int | Exception, expected: int
    ) -> None:
        upstreams.failure = (_INTROSPECT, failure)

        response = client.get("/budget", headers=_RUN_AUTH)

        assert response.status_code == expected
        assert upstreams.calls and all(url == _INTROSPECT for _, url, _, _ in upstreams.calls)
        assert not upstreams.registry_calls

    @pytest.mark.description("An unconfigured Gateway project key makes the run budget unavailable.")
    def test_missing_gateway_project_key_fails_closed(
        self, client: TestClient, upstreams: Upstreams, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("MODEL_GATEWAY_PROJECT_AUTH_KEY")

        response = client.get("/budget", headers=_RUN_AUTH)

        assert response.status_code == 503
        assert not upstreams.calls and not upstreams.registry_calls
