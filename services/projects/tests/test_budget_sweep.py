import json
import logging
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import cast
from unittest.mock import Mock
from uuid import UUID

import boto3
import httpx
import pytest
from botocore.exceptions import BotoCoreError
from projects import budget_sweep
from projects.gateway import registry_gateway as gateway
from projects.models import Base, ManagedKeyLimit, Project, ProjectLimit, SpendType
from projects.schemas import LimitedProject
from projects.spend_upstreams import SpendUnavailable
from projects.usage_spend import UsageSpend
from sqlalchemy import Connection, Engine, create_engine
from sqlalchemy.orm import Session

NOW = datetime(2026, 11, 25, 20, tzinfo=UTC)
PID = UUID(int=10)
OTHER_PID = UUID(int=11)
UNCAPPED_PID = UUID(int=12)
KEY_ID = UUID(int=13)
EXCEEDED_PATH = "/admin/managed-auth/machine/projects/{}/limit-exceeded"
KEY_PATH = "/admin/managed-auth/machine/keys/{}/limit-exceeded"
Rig = tuple[Engine, "Upstream", budget_sweep.BudgetSweep]


@dataclass
class Upstream:
    spend: dict[UUID, Decimal] = field(default_factory=lambda: {PID: Decimal("0.01")})
    key_attributed_project: UUID = PID
    age: int = 0
    spend_failure: Exception | None = None
    incomplete_projects: set[UUID] = field(default_factory=set)
    write_failures: dict[str, int | httpx.ReadTimeout] = field(default_factory=dict)
    flagged: bool = False
    spend_reads: list[list[dict[str, object]]] = field(default_factory=list)
    clock: Mock = field(default_factory=lambda: Mock(return_value=NOW))
    lock: Mock = field(default_factory=lambda: Mock(return_value=True))
    writes: list[httpx.Request] = field(default_factory=list)

    def respond(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/aggregate/windows":
            return self.respond_spend(request)
        assert request.url.host == "gateway.test"
        assert request.method in ("PUT", "DELETE")
        assert request.url.path in {
            KEY_PATH.format(KEY_ID),
            *(EXCEEDED_PATH.format(pid) for pid in (PID, OTHER_PID, UNCAPPED_PID)),
        }
        self.writes.append(request)
        failure = self.write_failures.get(request.method)
        if isinstance(failure, int):
            return httpx.Response(failure)
        self.flagged = request.method == "PUT"
        if failure is not None:
            failure.request = request
            raise failure
        return httpx.Response(204)

    def respond_spend(self, request: httpx.Request) -> httpx.Response:
        body: dict[str, object] = json.loads(request.content)
        self.spend_reads.append([body])
        if self.spend_failure is not None:
            raise self.spend_failure
        dimension = cast(str, body["dimension"])
        windows = cast(list[dict[str, str]], body["windows"])
        if dimension == "project":
            requested = [UUID(w["value"]) for w in windows]
            truncated = any(pid in self.incomplete_projects for pid in requested)
            rows = [{"project": str(pid), "cost": str(self.spend.get(pid, Decimal(0)))} for pid in requested]
        else:
            assert dimension == "managedKey"
            truncated = False
            rows = [
                {"managedKey": w["value"], "cost": str(self.spend.get(self.key_attributed_project, Decimal(0)))}
                for w in windows
            ]
        return httpx.Response(
            200,
            json={"asOf": (NOW - timedelta(minutes=self.age)).isoformat(), "truncated": truncated, "rows": rows},
        )


def add_project(session: Session, pid: UUID, org_id: UUID, limit: Decimal | None) -> None:
    session.add(
        Project(
            id=pid,
            org_id=org_id,
            name=pid.hex,
            handle=pid.hex,
            created_at=NOW,
            extra_tags={},
            spend_type=SpendType.CUSTOMER,
        )
    )
    if limit is not None:
        session.add(ProjectLimit(project_id=pid, limit_dollars=limit, version=1, updated_at=NOW))


@pytest.mark.description("A key cap blocks at its period's spend and clears when its cap is removed.")
def test_sweeps_key_caps(rig: Rig) -> None:
    database, upstream, sweeper = rig
    upstream.spend[UNCAPPED_PID] = Decimal("0.03")
    upstream.key_attributed_project = UNCAPPED_PID
    with Session(database) as session:
        add_project(session, UNCAPPED_PID, UUID(int=1), None)
        session.add(
            ManagedKeyLimit(key_id=KEY_ID, project_id=UNCAPPED_PID, limit_dollars=Decimal("0.03"), period="daily")
        )
        session.commit()

    sweeper.sweep_limit_exceeded(database)
    with Session(database) as session:
        cap = session.get(ManagedKeyLimit, KEY_ID)
        assert cap is not None
        cap.limit_dollars = None
        session.commit()
    upstream.spend_failure = SpendUnavailable("offline")
    upstream.clock.return_value = NOW + timedelta(seconds=1)
    sweeper.sweep_limit_exceeded(database)

    assert [request.method for request in upstream.writes if request.url.path == KEY_PATH.format(KEY_ID)] == [
        "PUT",
        "DELETE",
    ]


@pytest.mark.description("A rejected key mark precedes the project clear and retries on the next sweep.")
def test_project_to_key_handoff(rig: Rig) -> None:
    database, upstream, sweeper = rig
    project_path = EXCEEDED_PATH.format(PID)
    key_path = KEY_PATH.format(KEY_ID)
    upstream.spend[PID] = Decimal("0.03")
    assert sweep(rig) == ["PUT"]

    with Session(database) as session:
        cap = session.get(ProjectLimit, PID)
        assert cap is not None
        cap.limit_dollars = Decimal("0.04")
        session.add(ManagedKeyLimit(key_id=KEY_ID, project_id=PID, limit_dollars=Decimal("0.02"), period="daily"))
        session.commit()
    upstream.writes.clear()
    upstream.write_failures["PUT"] = 503
    upstream.clock.return_value = NOW + timedelta(seconds=1)
    sweeper.sweep_limit_exceeded(database)

    assert [(request.method, request.url.path) for request in upstream.writes] == [
        ("PUT", key_path),
        ("DELETE", project_path),
    ]
    del upstream.write_failures["PUT"]
    upstream.writes.clear()
    retry_at = NOW + timedelta(seconds=2)
    upstream.clock.return_value = retry_at
    sweeper.sweep_limit_exceeded(database)

    (retry,) = upstream.writes
    assert (retry.method, retry.url.path) == ("PUT", key_path)
    assert json.loads(retry.content) == {
        "evaluated_at": retry_at.isoformat(),
        "expires_at": "2026-11-26T00:00:00+00:00",
    }


@pytest.mark.description("A project mark precedes the clear of a key cap that is raised or removed.")
@pytest.mark.parametrize("key_limit", [Decimal("0.04"), None], ids=["raised", "removed"])
def test_key_to_project_handoff(rig: Rig, key_limit: Decimal | None) -> None:
    database, upstream, sweeper = rig
    key_path = KEY_PATH.format(KEY_ID)
    with Session(database) as session:
        session.add(ManagedKeyLimit(key_id=KEY_ID, project_id=PID, limit_dollars=Decimal("0.01"), period="daily"))
        session.commit()
    sweep(rig)
    assert ("PUT", key_path) in [(request.method, request.url.path) for request in upstream.writes]

    with Session(database) as session:
        cap = session.get(ManagedKeyLimit, KEY_ID)
        assert cap is not None
        cap.limit_dollars = key_limit
        session.commit()
    upstream.spend[PID] = Decimal("0.03")
    upstream.writes.clear()
    upstream.clock.return_value = NOW + timedelta(seconds=1)
    sweeper.sweep_limit_exceeded(database)

    assert [(request.method, request.url.path) for request in upstream.writes] == [
        ("PUT", EXCEEDED_PATH.format(PID)),
        ("DELETE", key_path),
    ]


@pytest.fixture
def rig(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Rig]:
    upstream = Upstream()
    monkeypatch.setattr(budget_sweep, "datetime", Mock(now=upstream.clock))
    monkeypatch.setattr(Connection, "scalar", upstream.lock)
    monkeypatch.setattr(httpx, "Client", partial(httpx.Client, transport=httpx.MockTransport(upstream.respond)))
    monkeypatch.setenv("MODEL_GATEWAY_URL", "http://gateway.test")
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "test-project-key")
    monkeypatch.setenv("USAGE_API_URL", "https://example.lambda-url.us-east-1.on.aws")
    monkeypatch.setenv("GATEWAY_STAGE", "dev")
    gateway.cache_clear()
    spend = UsageSpend(session=boto3.Session(aws_access_key_id="test", aws_secret_access_key="test"))
    monkeypatch.setattr(budget_sweep, "usage_spend", lambda: spend)
    bound = create_engine(f"sqlite:///{tmp_path / 'sweep.db'}")
    Base.metadata.create_all(bound)
    with Session(bound) as session:
        add_project(session, PID, UUID(int=1), Decimal("0.02"))
        session.commit()
    sweeper = budget_sweep.BudgetSweep()
    yield bound, upstream, sweeper
    sweeper.close()
    bound.dispose()
    gateway.cache_clear()


def sweep(rig: Rig, times: int = 1) -> list[str]:
    database, upstream, sweeper = rig
    for tick in range(times):
        upstream.clock.return_value = NOW + timedelta(seconds=tick)
        sweeper.sweep_limit_exceeded(database)
    return [request.method for request in upstream.writes]


@pytest.mark.description("The Gateway client authenticates both exceeded writes with its shared project key.")
@pytest.mark.parametrize("method", ["PUT", "DELETE"])
def test_exceeded_write_uses_project_key(rig: Rig, method: str) -> None:
    _, upstream, _ = rig
    client = gateway()

    if method == "PUT":
        client.put_limit_exceeded(PID, NOW)
    else:
        client.delete_limit_exceeded(PID, NOW)

    (request,) = upstream.writes
    assert request.method == method
    assert request.url.path == EXCEEDED_PATH.format(PID)
    assert request.headers["Authorization"] == "Bearer test-project-key"
    if method == "PUT":
        assert not request.url.params
        assert json.loads(request.content) == {"evaluated_at": NOW.isoformat()}
    else:
        assert not request.content
        assert dict(request.url.params) == {"evaluated_at": NOW.isoformat()}


@pytest.mark.description("A retagged run still blocks its capped key after the destination project is marked.")
def test_retagged_run_still_blocks_key(rig: Rig) -> None:
    database, upstream, _ = rig
    imported_start = NOW - timedelta(minutes=12, seconds=34)
    with Session(database) as session:
        session.get_one(ProjectLimit, PID).gateway_started_at = imported_start
        add_project(session, OTHER_PID, UUID(int=1), Decimal("0.02"))
        session.add(ManagedKeyLimit(key_id=KEY_ID, project_id=PID, limit_dollars=Decimal("0.01"), period="monthly"))
        session.commit()
    upstream.spend = {OTHER_PID: Decimal("0.03")}
    upstream.key_attributed_project = OTHER_PID

    sweep(rig)
    (project_req,), (key_req,) = upstream.spend_reads
    assert project_req["dimension"] == "project"
    assert project_req["filters"] == {"org": str(UUID(int=1))}
    assert project_req["end"] == "2026-11-26T00:00:00+00:00"
    assert project_req["windows"] == [
        {"value": str(PID), "start": imported_start.isoformat()},
        {"value": str(OTHER_PID), "start": "2026-11-25T00:00:00+00:00"},
    ]
    assert key_req["dimension"] == "managedKey"
    assert key_req["filters"] == {}
    assert key_req["end"] == "2026-11-26T00:00:00+00:00"
    assert key_req["windows"] == [{"value": str(KEY_ID), "start": "2026-11-01T00:00:00+00:00"}]
    assert [(w.method, w.url.path, w.headers["Authorization"]) for w in upstream.writes] == [
        ("PUT", EXCEEDED_PATH.format(OTHER_PID), "Bearer test-project-key"),
        ("PUT", KEY_PATH.format(KEY_ID), "Bearer test-project-key"),
        ("DELETE", EXCEEDED_PATH.format(PID), "Bearer test-project-key"),
    ]


@pytest.mark.description("Incomplete spend skips a project decision but cannot suppress its zero-dollar key block.")
def test_sweep_marks_complete_project(rig: Rig) -> None:
    database, upstream, _ = rig
    with Session(database) as session:
        add_project(session, OTHER_PID, UUID(int=2), Decimal("0.02"))
        session.add(ManagedKeyLimit(key_id=KEY_ID, project_id=PID, limit_dollars=Decimal(0), period="daily"))
        session.commit()
    upstream.incomplete_projects = {PID}
    upstream.spend = {OTHER_PID: Decimal("0.03")}

    assert sweep(rig) == ["PUT", "PUT"]
    assert upstream.writes[0].url.path == EXCEEDED_PATH.format(OTHER_PID)
    assert upstream.writes[1].url.path == KEY_PATH.format(KEY_ID)
    assert json.loads(upstream.writes[1].content) == {"evaluated_at": NOW.isoformat()}
    assert all("managedKey" not in cast(dict[str, str], request["filters"]) for request in upstream.spend_reads[0])


@pytest.mark.description("The sweep does not clear when data ages past the freshness bound while reading spend.")
def test_rechecks_spend_freshness_before_clear(rig: Rig) -> None:
    _, upstream, _ = rig
    upstream.spend = {PID: Decimal("0.019")}
    upstream.age = 15
    upstream.clock.side_effect = [NOW - timedelta(seconds=1), NOW + timedelta(seconds=1)]

    assert sweep(rig) == []


@pytest.mark.description("A key write can age spend past the freshness bound before a project clear.")
def test_rechecks_spend_freshness_after_key_write(rig: Rig) -> None:
    database, upstream, _ = rig
    with Session(database) as session:
        session.add(ManagedKeyLimit(key_id=KEY_ID, project_id=PID, limit_dollars=Decimal("0.01"), period="daily"))
        session.commit()
    upstream.age = 15

    def now(_: object) -> datetime:
        return NOW + timedelta(seconds=1 if upstream.writes else 0)

    upstream.clock.side_effect = now

    assert sweep(rig) == ["PUT"]
    assert upstream.writes[0].url.path == KEY_PATH.format(KEY_ID)


@pytest.mark.description("Spend at or above the limit is reported each tick, and clears need fresh data.")
@pytest.mark.parametrize(
    ("total", "age", "methods"),
    [
        ("0.019", 0, ["DELETE"]),
        ("0.019", 16, []),
        ("0.02", 16, ["PUT"] * 2),
        ("0.021", 0, ["PUT"] * 2),
    ],
)
def test_sets_and_clears(rig: Rig, total: str, age: int, methods: list[str]) -> None:
    _, upstream, _ = rig
    upstream.spend = {PID: Decimal(total)}
    upstream.age = age
    assert sweep(rig, times=2) == methods
    for tick, request in enumerate(upstream.writes):
        if request.method == "PUT":
            stamp = (NOW + timedelta(seconds=tick)).isoformat()
            assert json.loads(request.content) == {"evaluated_at": stamp}


@pytest.mark.description("A committed PUT with a lost reply invalidates a confirmed clear so the next DELETE is sent.")
def test_clears_after_put_response_is_lost(rig: Rig) -> None:
    database, upstream, sweeper = rig
    upstream.spend = {PID: Decimal("0.019")}
    _ = sweep(rig)
    upstream.spend = {PID: Decimal("0.021")}
    upstream.clock.return_value = NOW + timedelta(seconds=1)
    upstream.write_failures["PUT"] = httpx.ReadTimeout("PUT response lost")
    sweeper.sweep_limit_exceeded(database)
    assert upstream.flagged
    upstream.spend = {PID: Decimal("0.019")}
    upstream.clock.return_value = NOW + timedelta(seconds=2)
    del upstream.write_failures["PUT"]
    sweeper.sweep_limit_exceeded(database)

    assert [request.method for request in upstream.writes] == ["DELETE", "PUT", "DELETE"]
    assert not upstream.flagged


@pytest.mark.description("Only successful exceeded writes change the cached state, so rejected writes are retried.")
@pytest.mark.parametrize("method", ["PUT", "DELETE"])
def test_retries_rejected_exceeded_writes(rig: Rig, method: str) -> None:
    database, upstream, sweeper = rig
    upstream.spend = {PID: Decimal("0.021") if method == "PUT" else Decimal("0.019")}
    upstream.write_failures[method] = 404
    _ = sweep(rig)

    del upstream.write_failures[method]
    sweep_at = NOW + timedelta(seconds=1)
    upstream.clock.return_value = sweep_at
    sweeper.sweep_limit_exceeded(database)

    assert [request.method for request in upstream.writes] == [method, method]
    if method == "PUT":
        assert json.loads(upstream.writes[1].content) == {"evaluated_at": sweep_at.isoformat()}


@pytest.mark.description("A project without a saved cap is not cleared or queried.")
def test_no_limit_skips_writes_and_spend(rig: Rig) -> None:
    database, upstream, _ = rig
    with Session(database) as session:
        session.delete(session.get_one(ProjectLimit, PID))
        session.commit()

    assert sweep(rig, times=2) == []
    assert not upstream.spend_reads


@pytest.mark.description("Archived and deleted projects keep their saved caps, and deletion never clears the flag.")
def test_enforces_inactive_projects_with_caps(rig: Rig) -> None:
    database, upstream, _ = rig
    with Session(database) as session:
        session.get_one(Project, PID).archived_at = NOW
        add_project(session, OTHER_PID, UUID(int=1), Decimal("0.02"))
        session.flush()
        session.get_one(Project, OTHER_PID).deleted_at = NOW
        add_project(session, UNCAPPED_PID, UUID(int=1), None)
        session.commit()

    upstream.spend = {PID: Decimal("0.021"), OTHER_PID: Decimal("0.021")}
    assert sweep(rig) == ["PUT", "PUT"]
    upstream.spend = {PID: Decimal("0.01"), OTHER_PID: Decimal("0.01")}
    assert sweep(rig) == ["PUT", "PUT", "DELETE"]
    assert [w.url.path for w in upstream.writes] == [EXCEEDED_PATH.format(pid) for pid in (PID, OTHER_PID, PID)]


@pytest.mark.description("A failed Usage API read, or a worker without the advisory lock, writes nothing.")
@pytest.mark.parametrize(
    ("spend_failure", "has_lock"),
    [
        (SpendUnavailable("down"), True),
        (BotoCoreError(), True),
        (httpx.ReadTimeout("timed out"), True),
        (None, False),
    ],
    ids=["unavailable", "boto", "timeout", "lock"],
)
def test_skips_without_inputs_or_lock(rig: Rig, spend_failure: Exception | None, has_lock: bool) -> None:
    _, upstream, _ = rig
    upstream.spend = {PID: Decimal("0.021")}
    upstream.spend_failure = spend_failure
    upstream.lock.return_value = has_lock
    assert sweep(rig) == []


@pytest.mark.description(
    "`evaluated_at` is taken before projects are read. A 409 is informational, and the next sweep sends a newer stamp."
)
def test_stamps_before_read_and_409_is_superseded(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _, upstream, _ = rig
    caplog.set_level(logging.INFO, logger=budget_sweep.__name__)
    order: list[str] = []
    read = budget_sweep.all_projects

    def stamp(*_: object) -> datetime:
        order.append("stamp")
        return upstream.clock.return_value

    def read_projects(bound: Connection) -> list[tuple[LimitedProject, bool]]:
        order.append("read")
        return read(bound)

    upstream.clock.side_effect = stamp
    monkeypatch.setattr(budget_sweep, "all_projects", read_projects)
    upstream.spend = {PID: Decimal("0.019")}
    upstream.write_failures["DELETE"] = 409
    assert sweep(rig, times=2) == ["DELETE"] * 2
    assert order[:2] == ["stamp", "read"]
    stamps = [w.url.params["evaluated_at"] for w in upstream.writes]
    assert stamps == [NOW.isoformat(), (NOW + timedelta(seconds=1)).isoformat()]
    assert [r.levelno for r in caplog.records if str(PID) in r.getMessage()] == [
        logging.INFO,
        logging.INFO,
    ]


@pytest.mark.description(
    "A raised limit leaves the project exceeded until a sweep with fresh data, which sends one DELETE."
)
def test_limit_raise_clears_only_on_fresh_sweep(rig: Rig) -> None:
    database, upstream, sweeper = rig
    upstream.spend = {PID: Decimal("0.021")}
    upstream.age = 16
    sweeper.sweep_limit_exceeded(database)
    with Session(database) as session:
        session.get_one(ProjectLimit, PID).limit_dollars = Decimal(1)
        session.commit()
    methods: list[list[str]] = []
    for tick, age in [(30, 16), (60, 0), (90, 0)]:
        upstream.age, upstream.clock.return_value = age, NOW + timedelta(seconds=tick)
        sweeper.sweep_limit_exceeded(database)
        methods.append([w.method for w in upstream.writes])
    assert methods == [["PUT"], ["PUT", "DELETE"], ["PUT", "DELETE"]]


@pytest.mark.description(
    "`UsageSpend.iter_budget_totals` queries `/aggregate/windows` once per org and once for managed keys."
)
@pytest.mark.parametrize(
    ("truncated", "expected_totals"),
    [
        (False, [Decimal(15), Decimal("8.5"), Decimal(0), Decimal(4)]),
        (True, [None, None, None, None]),
    ],
    ids=["returns-totals", "truncated-yields-none"],
)
def test_iter_budget_totals_uses_windows_endpoint(
    truncated: bool,
    expected_totals: list[Decimal | None],
) -> None:
    org_id = UUID(int=1)
    edge_since = datetime(2026, 11, 22, 14, 30, tzinfo=UTC)
    projects = [
        LimitedProject(PID, org_id, datetime(2026, 11, 20, tzinfo=UTC), Decimal(100)),
        LimitedProject(OTHER_PID, org_id, edge_since, Decimal(100)),
        LimitedProject(UNCAPPED_PID, org_id, datetime(2026, 11, 24, tzinfo=UTC), Decimal(100)),
    ]
    calls: list[dict[str, object]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/aggregate/windows"
        payload = cast(dict[str, object], json.loads(request.content))
        calls.append(payload)
        if payload["dimension"] == "project":
            rows = [
                {"project": str(PID), "cost": "15"},
                {"project": str(OTHER_PID), "cost": "8.5"},
            ]
        else:
            rows = [{"managedKey": str(KEY_ID), "cost": "4"}]
        return httpx.Response(200, json={"asOf": NOW.isoformat(), "truncated": truncated, "rows": rows})

    reader = UsageSpend(
        url="https://example.lambda-url.us-east-1.on.aws",
        stage="prod",
        client=httpx.Client(transport=httpx.MockTransport(respond)),
        session=boto3.Session(aws_access_key_id="k", aws_secret_access_key="s", region_name="us-east-1"),
    )
    totals = list(reader.iter_budget_totals(projects, {KEY_ID: datetime(2026, 11, 25, tzinfo=UTC)}, NOW))

    assert [item.total if item else None for item in totals] == expected_totals
    assert len(calls) == 2
    assert calls[0]["dimension"] == "project"
    assert calls[0]["filters"] == {"org": str(org_id)}
    assert calls[1]["dimension"] == "managedKey"
