import io
import json
import urllib.error
import urllib.request
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.message import Message
from functools import partial
from typing import Any
from unittest.mock import Mock
from uuid import UUID, uuid4

import boto3
import httpx
import pytest
from botocore.credentials import Credentials
from fastapi.testclient import TestClient
from projects import cost, gateway, tracker_cost, usage_spend
from projects.database import engine
from projects.main import app
from projects.models import Project, ProjectLimit, SpendType
from projects.schemas import LimitedProject
from projects.spend_upstreams import SpendUnavailable
from sqlalchemy.orm import Session

_ORG = UUID("00000000-0000-0000-0000-0000000000a1")
_PROJECT = UUID("00000000-0000-0000-0000-0000000000c1")
_TOKEN = {"Authorization": "Bearer project-token"}
_TRACKER = "http://tracker.test"
_GATEWAY = "http://gateway.test"
_USAGE = "https://abc123.lambda-url.us-west-2.on.aws"
_INTROSPECT = f"{_GATEWAY}/admin/managed-auth/machine/run-tokens/introspect"
_RUN_TOKEN = "mgwt_test"
_RUN_AUTH = {"Authorization": f"Bearer {_RUN_TOKEN}"}
_THROUGH = "2026-11-11T23:55:00Z"
_KEPT = "00000000-0000-0000-0000-000000000ad1"
_IDLE = "00000000-0000-0000-0000-0000000000d2"
_NOW = datetime(2026, 11, 12, 14, 30, tzinfo=UTC)


class FakeSession:
    def __init__(self, has_credentials: bool = True) -> None:
        self.has_credentials = has_credentials

    def get_credentials(self) -> Credentials | None:
        if not self.has_credentials:
            return None
        return Credentials("AKIAEXAMPLE", "secret-example", "session-example")


class UsageUpstream:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.batch_results: list[dict[str, Any]] | None = None
        self.batch_queue: list[list[dict[str, Any]]] = []
        self.as_of: str | None = _THROUGH
        self.truncated = False
        self.usage_failure: int | Exception | None = None
        self.tracker_runs: list[dict[str, Any]] = []
        self.linked: list[str] = []
        self.legacy_through: list[str] = [_THROUGH]
        self.legacy_failure: int | Exception | None = None
        self.introspect_failure: int | Exception | None = None
        self.usage_calls: list[tuple[str, dict[str, str], dict[str, Any]]] = []
        self.calls: list[tuple[str, str, dict[str, str], Any]] = []
        self.timeouts: list[float | None] = []

    def legacy_run_sums_response(self, body: dict[str, Any]) -> httpx.Response:
        through = self.legacy_through.pop(0) if len(self.legacy_through) > 1 else self.legacy_through[0]
        runs = [{"run_id": run_id, "amount_usd": 5, "grading_usd": 1} for run_id in body["run_ids"]]
        key = [{"run_id": None, "amount_usd": 7, "grading_usd": 2}] if body["project_id"] else []
        return httpx.Response(200, json={"runs": runs, "project_key": key, "through": through})

    def handle_httpx(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        headers = {key.lower(): value for key, value in request.headers.items()}
        body: Any = json.loads(request.content) if request.content else None
        if url.startswith(_USAGE):
            self.usage_calls.append((request.url.path, headers, body))
            if isinstance(self.usage_failure, Exception):
                raise self.usage_failure
            if isinstance(self.usage_failure, int):
                return httpx.Response(self.usage_failure, json={"detail": "failed"})
            if request.url.path == "/aggregate/batch":
                items = self.batch_queue.pop(0) if self.batch_queue else self.batch_results
                assert items is not None
                wrapped = [item if "status" in item else {"status": 200, "body": item} for item in items]
                return httpx.Response(200, json={"results": wrapped})
            return httpx.Response(200, json={"rows": self.rows, "asOf": self.as_of, "truncated": self.truncated})
        self.calls.append((request.method, url, headers, body))
        if url == _INTROSPECT:
            if isinstance(self.introspect_failure, Exception):
                raise self.introspect_failure
            if isinstance(self.introspect_failure, int):
                return httpx.Response(self.introspect_failure, json={"detail": "failed"})
            return httpx.Response(200, json={"org_id": str(_ORG), "project_id": str(_PROJECT)})
        if request.url.path.endswith("/run-costs"):
            if isinstance(self.legacy_failure, int):
                return httpx.Response(self.legacy_failure)
            runs = [
                {"by_type": {"sandbox": run["cost_usd"]}, **run} if "by_type" not in run else run
                for run in self.tracker_runs
            ]
            return httpx.Response(200, json={"runs": runs})
        if request.url.path.endswith("/linked-runs"):
            return httpx.Response(200, json={"run_ids": self.linked})
        raise AssertionError(f"Unexpected httpx request: {request.method} {url}")

    def handle_urllib(self, request: urllib.request.Request, timeout: float | None = None) -> io.BytesIO:
        self.timeouts.append(timeout)
        raw = request.data
        assert isinstance(raw, bytes)
        body: dict[str, Any] = json.loads(raw)
        headers = {key.lower(): value for key, value in request.header_items()}
        self.calls.append((request.get_method(), request.full_url, headers, body))
        if isinstance(self.legacy_failure, Exception):
            raise self.legacy_failure
        if isinstance(self.legacy_failure, int):
            raise urllib.error.HTTPError(request.full_url, self.legacy_failure, "error", Message(), None)
        response = self.legacy_run_sums_response(body)
        return io.BytesIO(response.content)


@pytest.fixture
def upstreams(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> Iterator[UsageUpstream]:
    fake = UsageUpstream()
    fake_session = FakeSession()
    monkeypatch.setenv("USAGE_API_URL", _USAGE)
    monkeypatch.setenv("GATEWAY_STAGE", "dev")
    monkeypatch.setenv("VALKYRIE_STAGE", "dev")
    monkeypatch.setenv("TRACKER_URL", _TRACKER)
    monkeypatch.setenv("MODEL_GATEWAY_URL", _GATEWAY)
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "shared-projects-test-key")
    monkeypatch.setattr(boto3, "Session", lambda: fake_session)
    monkeypatch.setattr(httpx, "Client", partial(httpx.Client, transport=httpx.MockTransport(fake.handle_httpx)))
    monkeypatch.setattr(urllib.request, "urlopen", fake.handle_urllib)
    usage_spend.usage_spend.cache_clear()
    tracker_cost.tracker.cache_clear()
    gateway.registry_gateway.cache_clear()
    with Session(app.dependency_overrides[engine]()) as session:
        session.add(
            Project(
                id=_PROJECT,
                org_id=_ORG,
                handle="router-bench",
                name="Router Bench",
                spend_type=SpendType.CUSTOMER,
                extra_tags={},
                created_at=datetime(2026, 11, 1, 12, 34, tzinfo=UTC),
            )
        )
        session.commit()
    yield fake
    usage_spend.usage_spend.cache_clear()
    tracker_cost.tracker.cache_clear()
    gateway.registry_gateway.cache_clear()


def _cost(
    client: TestClient, org: UUID = _ORG, project: UUID = _PROJECT, environment: str = "dev", **headers: str
) -> Any:
    return client.get(
        f"/orgs/{org}/projects/{project}/cost",
        params={"environment": environment},
        headers={**_TOKEN, **headers},
    )


def _budget(client: TestClient, project: UUID = _PROJECT, environment: str = "dev") -> Any:
    return client.get(f"/orgs/{_ORG}/projects/{project}/budget", params={"environment": environment}, headers=_TOKEN)


def _dollars(response: Any, *fields: str) -> tuple[Decimal, ...]:
    assert response.status_code == 200
    body = response.json()
    return tuple(Decimal(body[field]) for field in fields)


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


class TestUsageSpendClient:
    @pytest.mark.description("UsageSpend signs requests with SigV4 using the Lambda Function URL region and gzip.")
    def test_signs_request_with_sigv4_and_day_boundaries(self, upstreams: UsageUpstream) -> None:
        upstreams.rows = [{"source": "gateway", "attribution": "run", "costCategory": "generation", "cost": 2.5}]
        reader = usage_spend.UsageSpend()

        through, rows = reader.project_cost(_ORG, _PROJECT, datetime(2026, 11, 1, 12, 34, tzinfo=UTC), _NOW)

        assert through == datetime.fromisoformat(_THROUGH)
        assert len(rows) == 1
        (path, headers, body) = upstreams.usage_calls[0]
        assert path == "/aggregate"
        assert headers["accept-encoding"] == "gzip"
        assert headers["authorization"].startswith("AWS4-HMAC-SHA256 ")
        assert "/us-west-2/lambda/aws4_request" in headers["authorization"]
        assert headers["x-amz-security-token"] == "session-example"
        assert body == {
            "environment": "dev",
            "range": {"start": "2026-11-01T00:00:00+00:00", "end": "2026-11-13T00:00:00+00:00"},
            "filters": {"org": str(_ORG), "project": str(_PROJECT)},
            "groupBy": ["source", "attribution", "costCategory"],
            "measures": ["cost"],
        }

    @pytest.mark.description("Bulk budget_spend fetches all projects in one day-aligned aggregate call.")
    def test_bulk_budget_spend_single_call(self, upstreams: UsageUpstream) -> None:
        other = UUID(int=2)
        upstreams.rows = [
            {"project": str(_PROJECT), "cost": 3.25},
            {"project": str(uuid4()), "cost": 99},
        ]
        projects = [
            LimitedProject(_PROJECT, _ORG, datetime(2026, 11, 10, 9, 45, tzinfo=UTC), Decimal(10)),
            LimitedProject(other, UUID(int=3), datetime(2026, 11, 11, 8, 15, tzinfo=UTC), Decimal(10)),
        ]

        through, totals = usage_spend.UsageSpend().budget_spend(projects, _NOW)

        assert through == datetime.fromisoformat(_THROUGH)
        assert totals == {_PROJECT: Decimal("3.25"), other: Decimal(0)}
        assert len(upstreams.usage_calls) == 1
        path, _, body = upstreams.usage_calls[0]
        assert path == "/aggregate"
        assert body == {
            "environment": "dev",
            "range": {"start": "2026-11-10T00:00:00+00:00", "end": "2026-11-13T00:00:00+00:00"},
            "groupBy": ["project"],
            "measures": ["cost"],
        }

    @pytest.mark.description("Newer projects with spend in the shared window are re-read from their own start day.")
    def test_refines_newer_project_with_nonzero_spend(self, upstreams: UsageUpstream) -> None:
        newer = UUID(int=2)
        upstreams.rows = [
            {"project": str(_PROJECT), "cost": 3.25},
            {"project": str(newer), "cost": 9.0},
        ]
        earlier = "2026-11-11T23:50:00Z"
        upstreams.batch_results = [{"rows": [{"cost": 1.5}], "asOf": earlier, "truncated": False}]
        projects = [
            LimitedProject(_PROJECT, _ORG, datetime(2026, 11, 10, 9, 45, tzinfo=UTC), Decimal(10)),
            LimitedProject(newer, UUID(int=3), datetime(2026, 11, 11, 8, 15, tzinfo=UTC), Decimal(10)),
        ]

        through, totals = usage_spend.UsageSpend().budget_spend(projects, _NOW)

        assert through == datetime.fromisoformat(earlier)
        assert totals == {_PROJECT: Decimal("3.25"), newer: Decimal("1.5")}
        assert [path for path, _, _ in upstreams.usage_calls] == ["/aggregate", "/aggregate/batch"]
        assert upstreams.usage_calls[1][2]["requests"] == [
            {
                "environment": "dev",
                "range": {"start": "2026-11-11T00:00:00+00:00", "end": "2026-11-13T00:00:00+00:00"},
                "filters": {"org": str(UUID(int=3)), "project": str(newer)},
                "groupBy": [],
                "measures": ["cost"],
            }
        ]

    @pytest.mark.description("Truncated bulk budget_spend falls back to batched per-org aggregate requests.")
    def test_truncated_bulk_spend_batches_by_org(self, upstreams: UsageUpstream) -> None:
        other = UUID(int=2)
        other_org = UUID(int=9)
        upstreams.truncated = True
        earlier = "2026-11-11T23:50:00Z"
        upstreams.batch_results = [
            {"rows": [{"project": str(other), "cost": 1.25}], "asOf": earlier, "truncated": False},
            {"rows": [{"project": str(_PROJECT), "cost": 4.5}], "asOf": _THROUGH, "truncated": False},
        ]
        projects = [
            LimitedProject(_PROJECT, _ORG, datetime(2026, 11, 10, 9, 45, tzinfo=UTC), Decimal(10)),
            LimitedProject(other, other_org, datetime(2026, 11, 11, 8, 15, tzinfo=UTC), Decimal(10)),
        ]

        through, totals = usage_spend.UsageSpend().budget_spend(projects, _NOW)

        assert through == datetime.fromisoformat(earlier)
        assert totals == {_PROJECT: Decimal("4.5"), other: Decimal("1.25")}
        assert [path for path, _, _ in upstreams.usage_calls] == ["/aggregate", "/aggregate/batch"]
        batch_requests = upstreams.usage_calls[1][2]["requests"]
        assert [req["filters"] for req in batch_requests] == [{"org": str(other_org)}, {"org": str(_ORG)}]

    @pytest.mark.description("One truncated org falls back to per-project queries while keeping complete org totals.")
    def test_truncated_org_falls_back_per_project(self, upstreams: UsageUpstream) -> None:
        other = UUID(int=2)
        other_org = UUID(int=9)
        upstreams.truncated = True
        earlier = "2026-11-11T23:50:00Z"
        upstreams.batch_queue = [
            [
                {"rows": [{"project": str(other), "cost": 1.25}], "asOf": _THROUGH, "truncated": False},
                {"rows": [], "asOf": _THROUGH, "truncated": True},
            ],
            [{"rows": [{"cost": 4.5}], "asOf": earlier, "truncated": False}],
        ]
        projects = [
            LimitedProject(_PROJECT, _ORG, datetime(2026, 11, 10, 9, 45, tzinfo=UTC), Decimal(10)),
            LimitedProject(other, other_org, datetime(2026, 11, 11, 8, 15, tzinfo=UTC), Decimal(10)),
        ]

        through, totals = usage_spend.UsageSpend().budget_spend(projects, _NOW)

        assert through == datetime.fromisoformat(earlier)
        assert totals == {_PROJECT: Decimal("4.5"), other: Decimal("1.25")}
        assert [path for path, _, _ in upstreams.usage_calls] == ["/aggregate", "/aggregate/batch", "/aggregate/batch"]
        assert upstreams.usage_calls[2][2]["requests"] == [
            {
                "environment": "dev",
                "range": {"start": "2026-11-10T00:00:00+00:00", "end": "2026-11-13T00:00:00+00:00"},
                "filters": {"org": str(_ORG), "project": str(_PROJECT)},
                "groupBy": [],
                "measures": ["cost"],
            }
        ]

    @pytest.mark.description(
        "Missing watermark, truncated per-project reply, or non-200 batch item raises SpendUnavailable."
    )
    @pytest.mark.parametrize(
        ("as_of", "truncated", "batch_results"),
        [
            (None, False, None),
            (_THROUGH, True, [dict(rows=[], asOf=_THROUGH, truncated=True)]),
            (_THROUGH, True, [dict(rows=[], asOf=None, truncated=False)]),
            (_THROUGH, True, [dict(status=500, body=dict(error="boom"))]),
        ],
        ids=["missing-watermark", "still-truncated", "batch-missing-watermark", "batch-item-error"],
    )
    def test_budget_spend_rejects_incomplete_replies(
        self,
        upstreams: UsageUpstream,
        as_of: str | None,
        truncated: bool,
        batch_results: list[dict[str, Any]] | None,
    ) -> None:
        upstreams.as_of = as_of
        upstreams.truncated = truncated
        upstreams.batch_results = batch_results
        projects = [LimitedProject(_PROJECT, _ORG, _NOW - timedelta(hours=2), Decimal(10))]

        with pytest.raises(SpendUnavailable):
            usage_spend.UsageSpend().budget_spend(projects, _NOW)

    @pytest.mark.description("Missing AWS credentials raise SpendUnavailable before sending HTTP requests.")
    def test_missing_aws_credentials(self, upstreams: UsageUpstream, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(boto3, "Session", lambda: FakeSession(has_credentials=False))

        with pytest.raises(SpendUnavailable):
            usage_spend.UsageSpend().project_cost(_ORG, _PROJECT, _NOW - timedelta(days=1), _NOW)
        assert not upstreams.usage_calls


class TestProjectCost:
    @pytest.mark.description("Project cost maps Usage API tracker, run, key, and evaluation rows in one call.")
    def test_maps_usage_rows_into_project_cost(self, client: TestClient, upstreams: UsageUpstream) -> None:
        upstreams.rows = [
            {"source": "tracker", "attribution": "run", "costCategory": "sandbox", "cost": 1.5},
            {"source": "tracker", "attribution": "run", "costCategory": "search", "cost": 0.25},
            {"source": "gateway", "attribution": "run", "costCategory": "generation", "cost": 2.0},
            {"source": "gateway", "attribution": "run", "costCategory": "evaluation", "cost": 0.5},
            {"source": "gateway", "attribution": "key", "costCategory": "evaluation", "cost": 0.75},
            {"source": "gateway", "attribution": "none", "costCategory": "generation", "cost": 99.0},
        ]

        response = _cost(client)

        body = response.json()
        assert (body["org_id"], body["project_id"], body["environment"]) == (str(_ORG), str(_PROJECT), "dev")
        assert body["through"] == _THROUGH
        fields = ("tracker_usd", "run_model_usd", "key_model_usd", "grading_model_usd", "model_usd", "total_usd")
        assert _dollars(response, *fields) == tuple(map(Decimal, ("1.75", "2.5", "0.75", "1.25", "3.25", "5.00")))
        assert {k: Decimal(v) for k, v in body["tracker_by_type_usd"].items()} == {
            "sandbox": Decimal("1.5"),
            "search": Decimal("0.25"),
        }
        assert len(upstreams.usage_calls) == 1
        assert not upstreams.calls

    @pytest.mark.parametrize("org", [_ORG, uuid4()], ids=["unknown-project", "other-org"])
    @pytest.mark.description("A project not in the org is 404 and no upstream is called.")
    def test_unknown_project(self, client: TestClient, upstreams: UsageUpstream, org: UUID) -> None:
        response = _cost(client, project=uuid4() if org == _ORG else _PROJECT, org=org)

        assert (response.status_code, response.json()) == (404, {"detail": "Project not found"})
        assert not upstreams.usage_calls and not upstreams.calls

    @pytest.mark.description("A deleted project is 404 and no upstream is called.")
    def test_deleted_project(self, client: TestClient, upstreams: UsageUpstream) -> None:
        with Session(app.dependency_overrides[engine]()) as session:
            session.get_one(Project, _PROJECT).deleted_at = datetime(2026, 11, 2, tzinfo=UTC)
            session.commit()

        response = _cost(client)

        assert (response.status_code, response.json()) == (404, {"detail": "Project not found"})
        assert not upstreams.usage_calls and not upstreams.calls

    @pytest.mark.description("Only the project service token is accepted.")
    def test_needs_token(self, client: TestClient, upstreams: UsageUpstream) -> None:
        assert _cost(client, Authorization="Bearer wrong").status_code == 401
        assert not upstreams.usage_calls

    @pytest.mark.description("The cost route answers 409 when environment does not match VALKYRIE_STAGE.")
    def test_other_environment(self, client: TestClient, upstreams: UsageUpstream) -> None:
        assert _cost(client, environment="prod").status_code == 409
        assert not upstreams.usage_calls

    @pytest.mark.parametrize(
        "failure",
        [500, 503, httpx.ConnectError("refused"), httpx.ReadTimeout("timed out")],
        ids=["http-500", "http-503", "refused", "timeout"],
    )
    @pytest.mark.description("The cost route answers 503 when the Usage API fails.")
    def test_usage_api_failure(self, client: TestClient, upstreams: UsageUpstream, failure: int | Exception) -> None:
        upstreams.usage_failure = failure

        assert _cost(client).status_code == 503

    @pytest.mark.description("Missing export watermark from Usage API returns 503.")
    def test_missing_watermark(self, client: TestClient, upstreams: UsageUpstream) -> None:
        upstreams.as_of = None

        assert _cost(client).status_code == 503

    @pytest.mark.parametrize("setting", usage_spend.SETTINGS)
    @pytest.mark.description("The cost route answers 503 without calling upstreams when a Usage setting is unset.")
    def test_unset_setting(
        self, client: TestClient, upstreams: UsageUpstream, monkeypatch: pytest.MonkeyPatch, setting: str
    ) -> None:
        monkeypatch.delenv(setting)

        assert _cost(client).status_code == 503
        assert not upstreams.usage_calls

    @pytest.mark.parametrize("stage", ["bench", "prod"])
    @pytest.mark.description("Unconfigured bench and prod fall back to Tracker and Gateway run-sums.")
    def test_unconfigured_stage_reads_legacy_gateway(
        self, client: TestClient, upstreams: UsageUpstream, monkeypatch: pytest.MonkeyPatch, stage: str
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", stage)
        monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
        for setting in usage_spend.READER_SETTINGS:
            monkeypatch.delenv(setting)
        upstreams.tracker_runs = [{"run_id": _KEPT, "cost_usd": 1.0}]

        response = _cost(client, environment=stage)

        fields = ("tracker_usd", "run_model_usd", "key_model_usd", "grading_model_usd", "total_usd")
        assert _dollars(response, *fields) == (Decimal(1), Decimal(5), Decimal(7), Decimal(3), Decimal(13))
        assert response.json()["through"] == _THROUGH
        assert not upstreams.usage_calls
        assert upstreams.calls[-1][3] == {"run_ids": [_KEPT], "project_environment": stage, "project_id": str(_PROJECT)}

    @pytest.mark.description("Legacy fallback batches runs and takes the earliest cutoff across batches.")
    def test_legacy_batches(
        self, client: TestClient, upstreams: UsageUpstream, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "bench")
        monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
        for setting in usage_spend.READER_SETTINGS:
            monkeypatch.delenv(setting)
        monkeypatch.setattr(cost, "GATEWAY_RUN_LIMIT", 1)
        upstreams.tracker_runs = [{"run_id": run_id, "cost_usd": 1} for run_id in (_KEPT, _IDLE)]
        upstreams.legacy_through = ["2026-11-12T00:00:00Z", _THROUGH]

        response = _cost(client, environment="bench")

        assert _dollars(response, "run_model_usd", "key_model_usd", "total_usd") == (10, 7, 19)
        assert response.json()["through"] == _THROUGH
        assert [call[3]["project_id"] for call in upstreams.calls[1:]] == [str(_PROJECT), None]

    @pytest.mark.parametrize("stage", ["bench", "prod"])
    @pytest.mark.description("Legacy fallback returns 503 when the machine key is missing.")
    def test_missing_legacy_machine_key(
        self, client: TestClient, upstreams: UsageUpstream, monkeypatch: pytest.MonkeyPatch, stage: str
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", stage)
        monkeypatch.delenv("MODEL_GATEWAY_MACHINE_API_KEY", raising=False)
        for setting in usage_spend.READER_SETTINGS:
            monkeypatch.delenv(setting)

        response = _cost(client, environment=stage)

        assert response.status_code == 503
        assert response.json() == {"detail": "Project spend sources are not configured"}
        assert not upstreams.calls and not upstreams.usage_calls

    @pytest.mark.description("An internal cost calculation error reaches the server error handler.")
    def test_calculation_bug_returns_500(
        self, client: TestClient, upstreams: UsageUpstream, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(cost, "_cost_from_usage", Mock(side_effect=TypeError("calculation bug")))
        with TestClient(app, raise_server_exceptions=False) as caller:
            assert _cost(caller).status_code == 500


class TestProjectBudget:
    @pytest.mark.description("Budget spend is the cost route total and remaining dollars are limit minus spend.")
    def test_limit_set(self, client: TestClient, upstreams: UsageUpstream) -> None:
        _save_limit("10")
        upstreams.rows = [
            {"source": "tracker", "attribution": "run", "costCategory": "sandbox", "cost": 1.5},
            {"source": "gateway", "attribution": "run", "costCategory": "generation", "cost": 2.25},
            {"source": "gateway", "attribution": "key", "costCategory": "generation", "cost": 1.0},
        ]

        response = _budget(client)

        assert _dollars(response, "limit_usd", "spend_usd", "remaining_usd") == (
            Decimal(10),
            Decimal("4.75"),
            Decimal("5.25"),
        )
        assert response.json()["data_through"] == _THROUGH
        assert len(upstreams.usage_calls) == 1

    @pytest.mark.description("A project with no saved limit has a null limit and null remaining dollars.")
    def test_no_limit(self, client: TestClient, upstreams: UsageUpstream) -> None:
        upstreams.rows = [{"source": "gateway", "attribution": "key", "costCategory": "generation", "cost": 0.75}]

        response = _budget(client)

        assert _dollars(response, "spend_usd") == (Decimal("0.75"),)
        assert (response.json()["limit_usd"], response.json()["remaining_usd"]) == (None, None)

    @pytest.mark.description("Spend over the limit leaves zero remaining dollars, never a negative amount.")
    def test_spend_over_limit(self, client: TestClient, upstreams: UsageUpstream) -> None:
        _save_limit("1")
        upstreams.rows = [{"source": "gateway", "attribution": "key", "costCategory": "generation", "cost": 3}]

        response = _budget(client)

        assert _dollars(response, "limit_usd", "spend_usd", "remaining_usd") == (Decimal(1), Decimal(3), Decimal(0))

    @pytest.mark.description("A project not in the org is 404 and no upstream is called.")
    def test_unknown_project(self, client: TestClient, upstreams: UsageUpstream) -> None:
        response = _budget(client, project=uuid4())

        assert (response.status_code, response.json()) == (404, {"detail": "Project not found"})
        assert not upstreams.usage_calls and not upstreams.calls

    @pytest.mark.description("The budget route answers 409 when environment does not match VALKYRIE_STAGE.")
    def test_other_environment(self, client: TestClient, upstreams: UsageUpstream) -> None:
        _save_limit("10")

        assert _budget(client, environment="prod").status_code == 409

    @pytest.mark.description("The budget route answers 503 when the Usage API fails, never a remaining amount.")
    def test_upstream_failure(self, client: TestClient, upstreams: UsageUpstream) -> None:
        _save_limit("10")
        upstreams.usage_failure = 503

        assert _budget(client).status_code == 503

    @pytest.mark.description("The machine budget route still accepts only the project service credential.")
    def test_machine_route_keeps_its_own_authentication(self, client: TestClient, upstreams: UsageUpstream) -> None:
        path = f"/orgs/{_ORG}/projects/{_PROJECT}/budget"

        rejected = client.get(path, params={"environment": "dev"}, headers=_RUN_AUTH)
        accepted = client.get(path, params={"environment": "dev"}, headers=_TOKEN)

        assert rejected.status_code == 401
        assert accepted.status_code == 200
        assert all(url != _INTROSPECT for _, url, _, _ in upstreams.calls)


class TestRunTokenBudget:
    @pytest.mark.description("A run token reads the saved project budget for the project Gateway resolves.")
    def test_returns_verified_project_budget(self, client: TestClient, upstreams: UsageUpstream) -> None:
        _save_limit("10")
        upstreams.rows = [
            {"source": "tracker", "attribution": "run", "costCategory": "sandbox", "cost": 1.5},
            {"source": "gateway", "attribution": "run", "costCategory": "generation", "cost": 3.25},
        ]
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
        self, client: TestClient, upstreams: UsageUpstream, headers: dict[str, str]
    ) -> None:
        response = client.get("/budget", headers=headers)

        assert response.status_code == 401
        assert not upstreams.calls and not upstreams.usage_calls

    @pytest.mark.description("Failure to verify a run token never exposes the project budget.")
    @pytest.mark.parametrize(
        ("failure", "expected"),
        [(401, 401), (503, 503), (httpx.ReadTimeout("introspection timed out"), 503)],
        ids=["invalid", "unavailable", "timeout"],
    )
    def test_gateway_failure_fails_closed(
        self, client: TestClient, upstreams: UsageUpstream, failure: int | Exception, expected: int
    ) -> None:
        upstreams.introspect_failure = failure

        response = client.get("/budget", headers=_RUN_AUTH)

        assert response.status_code == expected
        assert upstreams.calls and all(url == _INTROSPECT for _, url, _, _ in upstreams.calls)
        assert not upstreams.usage_calls

    @pytest.mark.description("An unconfigured Gateway project key makes the run budget unavailable.")
    def test_missing_gateway_project_key_fails_closed(
        self, client: TestClient, upstreams: UsageUpstream, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("MODEL_GATEWAY_PROJECT_AUTH_KEY")

        response = client.get("/budget", headers=_RUN_AUTH)

        assert response.status_code == 503
        assert not upstreams.calls and not upstreams.usage_calls
