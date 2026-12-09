import json
import logging
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from unittest.mock import Mock
from uuid import UUID

import httpx
import pytest
from botocore.exceptions import BotoCoreError
from projects import budget_sweep
from projects.gateway import registry_gateway as gateway
from projects.models import Base, Project, ProjectLimit, SpendType
from projects.schemas import LimitedProject
from projects.spend_upstreams import SpendUnavailable
from projects.usage_spend import usage_spend
from sqlalchemy import Connection, Engine, create_engine
from sqlalchemy.orm import Session

NOW = datetime(2026, 11, 25, 20, tzinfo=UTC)
PID = UUID(int=10)
OTHER_PID = UUID(int=11)
UNCAPPED_PID = UUID(int=12)
EXCEEDED_PATH = "/admin/managed-auth/machine/projects/{}/limit-exceeded"
Rig = tuple[Engine, "Upstream", budget_sweep.BudgetSweep]


@dataclass
class Upstream:
    spend: dict[UUID, Decimal] = field(default_factory=lambda: {PID: Decimal("0.01")})
    age: int = 0
    spend_failure: Exception | None = None
    write_failures: dict[str, int | httpx.ReadTimeout] = field(default_factory=dict)
    flagged: bool = False
    spend_reads: list[tuple[list[LimitedProject], datetime]] = field(default_factory=list)
    clock: Mock = field(default_factory=lambda: Mock(return_value=NOW))
    lock: Mock = field(default_factory=lambda: Mock(return_value=True))
    writes: list[httpx.Request] = field(default_factory=list)

    def respond(self, request: httpx.Request) -> httpx.Response:
        assert request.url.host == "gateway.test"
        assert request.method in ("PUT", "DELETE")
        assert request.url.path in {EXCEEDED_PATH.format(pid) for pid in (PID, OTHER_PID, UNCAPPED_PID)}
        self.writes.append(request)
        failure = self.write_failures.get(request.method)
        if isinstance(failure, int):
            return httpx.Response(failure)
        self.flagged = request.method == "PUT"
        if failure is not None:
            failure.request = request
            raise failure
        return httpx.Response(204)

    def budget_spend(
        self, projects: list[LimitedProject], now: datetime | None = None
    ) -> tuple[datetime, dict[UUID, Decimal]]:
        self.spend_reads.append((projects, now or NOW))
        if self.spend_failure is not None:
            raise self.spend_failure
        return NOW - timedelta(minutes=self.age), {
            project.id: self.spend.get(project.id, Decimal(0)) for project in projects
        }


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


@pytest.fixture
def rig(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Rig]:
    upstream = Upstream()
    monkeypatch.setattr(budget_sweep, "usage_spend", lambda: upstream)
    monkeypatch.setattr(budget_sweep, "datetime", Mock(now=upstream.clock))
    monkeypatch.setattr(Connection, "scalar", upstream.lock)
    monkeypatch.setattr(httpx, "Client", partial(httpx.Client, transport=httpx.MockTransport(upstream.respond)))
    monkeypatch.setenv("MODEL_GATEWAY_URL", "http://gateway.test")
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "test-project-key")
    monkeypatch.setenv("USAGE_API_URL", "https://example.lambda-url.us-east-1.on.aws")
    monkeypatch.setenv("GATEWAY_STAGE", "dev")
    gateway.cache_clear()
    usage_spend.cache_clear()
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
    usage_spend.cache_clear()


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


@pytest.mark.description("The sweep pulls all capped projects in one bulk Usage API read and writes Gateway flags.")
def test_bulk_usage_spend_read(rig: Rig) -> None:
    database, upstream, _ = rig
    with Session(database) as session:
        add_project(session, OTHER_PID, UUID(int=2), Decimal("0.02"))
        session.commit()
    upstream.spend = {PID: Decimal("0.02"), OTHER_PID: Decimal("0.01")}

    assert sweep(rig) == ["PUT", "DELETE"]
    assert len(upstream.spend_reads) == 1
    projects, read_at = upstream.spend_reads[0]
    assert read_at == NOW
    assert [(project.id, project.org_id, project.since) for project in projects] == [
        (PID, UUID(int=1), NOW),
        (OTHER_PID, UUID(int=2), NOW),
    ]
    assert [(w.method, w.url.path, w.headers["Authorization"]) for w in upstream.writes] == [
        ("PUT", EXCEEDED_PATH.format(PID), "Bearer test-project-key"),
        ("DELETE", EXCEEDED_PATH.format(OTHER_PID), "Bearer test-project-key"),
    ]


@pytest.mark.description("The sweep does not clear when data ages past the freshness bound while reading spend.")
def test_rechecks_spend_freshness_before_clear(rig: Rig) -> None:
    _, upstream, _ = rig
    upstream.spend = {PID: Decimal("0.019")}
    upstream.age = 15
    upstream.clock.side_effect = [NOW - timedelta(seconds=1), NOW + timedelta(seconds=1)]

    assert sweep(rig) == []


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
