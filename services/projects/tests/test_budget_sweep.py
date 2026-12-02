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
from projects.tracker_cost import tracker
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
    sandbox: float = 0
    age: int = 0
    tracker_failure: int | None = None
    write_failures: dict[str, int | httpx.ReadTimeout] = field(default_factory=dict)
    warehouse_failures: dict[UUID, BotoCoreError] = field(default_factory=dict)
    flagged: bool = False
    tracker_omits_project: bool = False
    watermark_reads: int = 0
    warehouse_reads: list[tuple[UUID, list[LimitedProject], datetime]] = field(default_factory=list)
    clock: Mock = field(default_factory=lambda: Mock(return_value=NOW))
    lock: Mock = field(default_factory=lambda: Mock(return_value=True))
    writes: list[httpx.Request] = field(default_factory=list)
    gateway_reads: list[httpx.Request] = field(default_factory=list)
    tracker_reads: list[httpx.Request] = field(default_factory=list)

    def respond(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/registry":
            assert request.headers["Authorization"] == "Bearer test-project-key"
            return httpx.Response(200, json={"models": {"test": {"metadata": {"ignored_for_cost": False}}}})
        if request.method != "GET":
            return self.flag_response(request)
        if request.url.host == "tracker.test":
            return self.tracker_response(request)
        return self.gateway_spend_response(request)

    def flag_response(self, request: httpx.Request) -> httpx.Response:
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

    def tracker_response(self, request: httpx.Request) -> httpx.Response:
        self.tracker_reads.append(request)
        if self.tracker_failure is not None:
            return httpx.Response(self.tracker_failure)
        ids = [entry.split(",")[0] for entry in request.url.params.get_list("p")]
        return httpx.Response(200, json={} if self.tracker_omits_project else dict.fromkeys(ids, str(self.sandbox)))

    def gateway_spend_response(self, request: httpx.Request) -> httpx.Response:
        self.gateway_reads.append(request)
        ids = [entry.split(",")[0] for entry in request.url.params.get_list("p")]
        through = NOW - timedelta(minutes=self.age)
        return httpx.Response(200, json={"data_through": through.isoformat(), "spend_usd": dict.fromkeys(ids, 0.01)})

    def watermark(self) -> datetime:
        self.watermark_reads += 1
        return NOW - timedelta(minutes=self.age)

    def budget_spend(
        self, org: UUID, projects: list[LimitedProject], environment: str, ignored: tuple[str, ...], through: datetime
    ) -> dict[UUID, Decimal]:
        assert environment == "bench"
        assert ignored == ()
        self.warehouse_reads.append((org, projects, through))
        if failure := self.warehouse_failures.get(org):
            raise failure
        return dict.fromkeys((p.id for p in projects), Decimal("0.01"))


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
    monkeypatch.setattr(budget_sweep, "RedshiftSpend", lambda: upstream)
    monkeypatch.setattr(budget_sweep, "datetime", Mock(now=upstream.clock))
    monkeypatch.setattr(Connection, "scalar", upstream.lock)
    monkeypatch.setattr(httpx, "Client", partial(httpx.Client, transport=httpx.MockTransport(upstream.respond)))
    for name, value in [("TRACKER_URL", "http://tracker.test"), ("MODEL_GATEWAY_URL", "http://gateway.test")]:
        monkeypatch.setenv(name, value)
    for name in ["PROJECT_SERVICE_TOKEN", "MODEL_GATEWAY_MACHINE_API_KEY", "VALKYRIE_STAGE"]:
        monkeypatch.setenv(name, "bench")
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "test-project-key")
    tracker.cache_clear()
    gateway.cache_clear()
    bound = create_engine(f"sqlite:///{tmp_path / 'sweep.db'}")
    Base.metadata.create_all(bound)
    with Session(bound) as session:
        add_project(session, PID, UUID(int=1), Decimal("0.02"))
        session.commit()
    sweeper = budget_sweep.BudgetSweep()
    yield bound, upstream, sweeper
    sweeper.close()
    bound.dispose()
    tracker.cache_clear()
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


@pytest.mark.description("The sweep does not need a machine key to read Tracker spend and write Gateway flags.")
@pytest.mark.parametrize("machine_key", [True, False], ids=["machine-key-set", "machine-key-unset"])
def test_spend_read_uses_project_key(rig: Rig, monkeypatch: pytest.MonkeyPatch, machine_key: bool) -> None:
    _, upstream, _ = rig
    if not machine_key:
        monkeypatch.delenv("MODEL_GATEWAY_MACHINE_API_KEY")

    _ = sweep(rig)

    assert upstream.gateway_reads == []
    (write,) = upstream.writes
    assert write.headers["Authorization"] == "Bearer test-project-key"
    (request,) = upstream.tracker_reads
    assert request.url.path == "/project-service/budget-spend"
    assert dict(request.url.params) == {"environment": "bench", "p": f"{PID},{UUID(int=1)},{NOW.isoformat()}"}


@pytest.mark.description("The sweep does not clear when data ages past the freshness bound while reading spend.")
def test_rechecks_spend_freshness_before_clear(rig: Rig) -> None:
    _, upstream, _ = rig
    upstream.sandbox, upstream.age = 0.009, 15
    upstream.clock.side_effect = [NOW - timedelta(seconds=1), NOW + timedelta(seconds=1)]

    assert sweep(rig) == []


@pytest.mark.description("Spend at or above the limit is reported each tick, and clears need fresh data.")
@pytest.mark.parametrize(
    ("sandbox", "age", "methods"),
    [
        (0.009, 0, ["DELETE"]),
        (0.009, 16, []),
        (0.01, 16, ["PUT"] * 2),
        (0.011, 0, ["PUT"] * 2),
    ],
)
def test_sets_and_clears(rig: Rig, sandbox: float, age: int, methods: list[str]) -> None:
    _, upstream, _ = rig
    upstream.sandbox, upstream.age = sandbox, age
    assert sweep(rig, times=2) == methods
    for tick, request in enumerate(upstream.writes):
        if request.method == "PUT":
            stamp = (NOW + timedelta(seconds=tick)).isoformat()
            assert json.loads(request.content) == {"evaluated_at": stamp}


@pytest.mark.description("A committed PUT with a lost reply invalidates a confirmed clear so the next DELETE is sent.")
def test_clears_after_put_response_is_lost(rig: Rig) -> None:
    database, upstream, sweeper = rig
    upstream.sandbox = 0.009
    _ = sweep(rig)
    upstream.sandbox, upstream.clock.return_value = 0.011, NOW + timedelta(seconds=1)
    upstream.write_failures["PUT"] = httpx.ReadTimeout("PUT response lost")
    sweeper.sweep_limit_exceeded(database)
    assert upstream.flagged
    upstream.sandbox, upstream.clock.return_value = 0.009, NOW + timedelta(seconds=2)
    del upstream.write_failures["PUT"]
    sweeper.sweep_limit_exceeded(database)

    assert [request.method for request in upstream.writes] == ["DELETE", "PUT", "DELETE"]
    assert not upstream.flagged


@pytest.mark.parametrize("tracker_failure", [503, None], ids=["tracker.test", "other-org"])
@pytest.mark.description(
    "A spend failure cannot suppress independent clears or another organization's successful read."
)
def test_isolates_spend_read_failures(rig: Rig, tracker_failure: int | None) -> None:
    database, upstream, _ = rig
    with Session(database) as session:
        add_project(session, OTHER_PID, UUID(int=2), Decimal("0.02"))
        add_project(session, UNCAPPED_PID, UUID(int=3), Decimal("0.02"))
        session.flush()
        session.get_one(Project, UNCAPPED_PID).deleted_at = NOW
        session.commit()
    upstream.sandbox, upstream.tracker_failure = 0.011, tracker_failure
    if tracker_failure is None:
        upstream.warehouse_failures[UUID(int=2)] = BotoCoreError()

    _ = sweep(rig)

    expected: set[tuple[str, str]] = set()
    if tracker_failure is None:
        expected.update(("PUT", EXCEEDED_PATH.format(pid)) for pid in (PID, UNCAPPED_PID))
    assert {(request.method, request.url.path) for request in upstream.writes} == expected


@pytest.mark.description("Only successful exceeded writes change the cached state, so rejected writes are retried.")
@pytest.mark.parametrize("method", ["PUT", "DELETE"])
def test_retries_rejected_exceeded_writes(rig: Rig, method: str) -> None:
    database, upstream, sweeper = rig
    upstream.sandbox = 0.011 if method == "PUT" else 0.009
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
    assert not (upstream.gateway_reads or upstream.tracker_reads or upstream.warehouse_reads)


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

    upstream.sandbox = 0.011
    assert sweep(rig) == ["PUT", "PUT"]
    upstream.sandbox = 0
    assert sweep(rig) == ["PUT", "PUT", "DELETE"]
    assert [w.url.path for w in upstream.writes] == [EXCEEDED_PATH.format(pid) for pid in (PID, OTHER_PID, PID)]


@pytest.mark.description(
    "Model-only spend sets the flag above the cap and clears it only with fresh, successful reads."
)
@pytest.mark.parametrize(
    ("limit", "age", "tracker_failure", "flagged", "writes", "expected_flag"),
    [
        ("0.005", 0, None, False, ["PUT"], True),
        ("0.01", 0, 503, False, ["PUT"], True),
        ("0.02", 0, None, True, ["DELETE"], False),
        ("0.02", 16, None, True, [], True),
        ("0.02", 0, 503, True, [], True),
    ],
    ids=["above-cap", "tracker-error-above-cap", "fresh-below-cap", "stale-below-cap", "tracker-error"],
)
def test_model_only_spend(
    rig: Rig, limit: str, age: int, tracker_failure: int | None, flagged: bool, writes: list[str], expected_flag: bool
) -> None:
    database, upstream, _ = rig
    upstream.tracker_omits_project = True
    upstream.age, upstream.tracker_failure, upstream.flagged = age, tracker_failure, flagged
    with Session(database) as session:
        session.get_one(ProjectLimit, PID).limit_dollars = Decimal(limit)
        session.commit()

    assert sweep(rig) == writes
    assert upstream.flagged is expected_flag


@pytest.mark.description("The sweep reads warehouse spend by organization using the export watermark, not Gateway.")
def test_sweep_reads_model_spend_from_redshift(rig: Rig) -> None:
    database, upstream, _ = rig
    with Session(database) as session:
        add_project(session, OTHER_PID, UUID(int=1), Decimal("0.02"))
        session.commit()
    upstream.sandbox = 0.01

    assert sweep(rig) == ["PUT", "PUT"]
    assert upstream.gateway_reads == []
    assert len(upstream.warehouse_reads) == 1
    org, projects, through = upstream.warehouse_reads[0]
    assert (org, through) == (UUID(int=1), NOW)
    assert [(project.id, project.since) for project in projects] == [(PID, NOW), (OTHER_PID, NOW)]


@pytest.mark.description("A failed spend read, or a worker without the advisory lock, writes nothing.")
@pytest.mark.parametrize(
    ("tracker_failure", "warehouse_failure", "has_lock"),
    [(503, None, True), (None, BotoCoreError(), True), (None, None, False)],
    ids=["tracker.test", "warehouse", "lock"],
)
def test_skips_without_inputs_or_lock(
    rig: Rig, tracker_failure: int | None, warehouse_failure: BotoCoreError | None, has_lock: bool
) -> None:
    _, upstream, _ = rig
    upstream.sandbox, upstream.tracker_failure, upstream.lock.return_value = 0.011, tracker_failure, has_lock
    if warehouse_failure is not None:
        upstream.warehouse_failures[UUID(int=1)] = warehouse_failure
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
    upstream.sandbox = 0.009
    upstream.write_failures["DELETE"] = 409
    assert sweep(rig, times=2) == ["DELETE"] * 2
    assert order[:2] == ["stamp", "read"]
    stamps = [w.url.params["evaluated_at"] for w in upstream.writes]
    assert stamps == [NOW.isoformat(), (NOW + timedelta(seconds=1)).isoformat()]
    assert [r.levelno for r in caplog.records if str(PID) in r.getMessage()] == [
        logging.INFO,
        logging.INFO,
    ]


@pytest.mark.description("The sweep reuses model spend at the same watermark and holds clears after a failed refresh.")
@pytest.mark.parametrize(
    ("age", "minutes", "advanced", "warehouse_failure", "methods"),
    [
        (0, 1, False, None, ["PUT", "DELETE"]),
        (4, 2, False, None, ["PUT", "DELETE"]),
        (4, 6, True, None, ["PUT", "DELETE"]),
        (4, 6, True, BotoCoreError(), ["PUT"]),
    ],
)
def test_reuses_model_spend_until_watermark_advances(
    rig: Rig, age: int, minutes: int, advanced: bool, warehouse_failure: BotoCoreError | None, methods: list[str]
) -> None:
    database, upstream, sweeper = rig
    upstream.sandbox, upstream.age = 0.011, age
    sweeper.sweep_limit_exceeded(database)
    upstream.sandbox, upstream.clock.return_value = 0.009, NOW + timedelta(minutes=minutes)
    if advanced:
        upstream.age = 0
    if warehouse_failure is not None:
        upstream.warehouse_failures[UUID(int=1)] = warehouse_failure
    sweeper.sweep_limit_exceeded(database)
    assert len(upstream.warehouse_reads) == 1 + advanced
    assert len(upstream.tracker_reads) == upstream.watermark_reads == 2
    assert [w.method for w in upstream.writes] == methods


@pytest.mark.description("The sweep reuses its Redshift reader within 12 minutes and renews it at the deadline.")
def test_reuses_redshift_reader_until_renewal(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    database, upstream, sweeper = rig
    reader = Mock(side_effect=[upstream, upstream])
    clock = Mock(side_effect=[100, 819, 820])
    monkeypatch.setattr(budget_sweep, "RedshiftSpend", reader)
    monkeypatch.setattr(budget_sweep, "monotonic", clock)

    for builds in (1, 1, 2):
        sweeper.sweep_limit_exceeded(database)
        assert reader.call_count == builds


@pytest.mark.description("Tracker-only spend at the cap sets the flag despite an unavailable Redshift watermark.")
def test_tracker_only_when_watermark_fails(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    _, upstream, _ = rig
    upstream.sandbox = 0.02
    monkeypatch.setattr(upstream, "watermark", Mock(side_effect=BotoCoreError()))
    assert sweep(rig) == ["PUT"]


@pytest.mark.description(
    "A raised limit leaves the project exceeded until a sweep with fresh data, which sends one DELETE."
)
def test_limit_raise_clears_only_on_fresh_sweep(rig: Rig) -> None:
    database, upstream, sweeper = rig
    upstream.sandbox, upstream.age = 0.011, 16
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
