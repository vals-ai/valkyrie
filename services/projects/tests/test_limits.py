import asyncio
import json
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from uuid import UUID, uuid4

import httpx
import httpx2
import pytest
from fastapi.testclient import TestClient
from projects import gateway, main
from projects.backfill_caps import KeyCap, backfill, read_gateway_caps
from projects.database import engine
from projects.main import app
from projects.models import Base, Project, ProjectLimit
from projects.schemas import LimitedProject
from projects.usage_spend import SETTINGS as USAGE_SETTINGS
from projects.usage_spend import BudgetTotal
from sqlalchemy import ScalarResult, Select, create_engine, event, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.sqlite.pysqlite import SQLiteDialect_pysqlite
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool
from starlette.types import Message

ORG = UUID("00000000-0000-0000-0000-0000000000a1")
TOKEN = {"Authorization": "Bearer project-token"}


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("PROJECT_SERVICE_TOKEN", "project-token")
    bound = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(bound)
    app.dependency_overrides[engine] = lambda: bound
    app.state.bound = bound
    yield TestClient(app)
    app.dependency_overrides.clear()


ROW = {"handle": "router-bench", "name": "Router Bench", "spend_type": "customer", "created_at": "2026-11-01T12:00:00Z"}


def _project(client: TestClient) -> str:
    project_id = str(uuid4())
    assert client.post(f"/orgs/{ORG}/projects", json={"id": project_id} | ROW, headers=TOKEN).status_code == 201
    return project_id


def _limits() -> list[tuple[Decimal, Decimal | None]]:
    with Session(app.state.bound) as session:
        return [(r.limit_dollars, r.gateway_confirmed_limit) for r in session.scalars(select(ProjectLimit))]


def _set(client: TestClient, project_id: str, limit: str, org: UUID = ORG) -> int:
    return client.put(
        f"/orgs/{org}/projects/{project_id}/limit", json={"limit_dollars": limit}, headers=TOKEN
    ).status_code


def _accepts(_project: Project, _limit: ProjectLimit) -> None:
    pass


@pytest.mark.description("Backfill imports archived project caps and $0 key caps only on apply, without duplicates.")
def test_backfill_is_dry_by_default_and_idempotent(client: TestClient) -> None:
    project = {"project_id": _project(client), "organization": str(ORG), "environment": "dev"}
    policy = {"project": project, "total_limit_usd": "80", "archived_at": "2026-11-16T00:00:00Z", "budget_reason": None}
    started_at = "2026-11-12T10:30:00+00:00"
    key_id = uuid4()

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "gateway.test"
        assert request.headers["authorization"] == "Bearer test"
        if request.url.path == "/admin/managed-auth/projects/allowances":
            total = {"started_at": started_at, "total_limit_usd": "80"}
            return httpx.Response(200, json=[{"policy": policy, "current_total": total}])
        assert request.url.path == "/admin/managed-auth/keys"

        key_limit = {"period": "weekly", "limit_usd": "0"}
        return httpx.Response(
            200,
            json=[
                {"id": str(key_id), "project": project, "status": "pending_collection", "key_limit": key_limit},
                {
                    "id": str(uuid4()),
                    "project": {**project, "environment": "bench"},
                    "status": "active",
                    "key_limit": key_limit,
                },
            ],
        )

    with httpx.Client(
        base_url="https://gateway.test",
        headers={"Authorization": "Bearer test"},
        transport=httpx.MockTransport(respond),
    ) as gateway_client:
        policies, keys = read_gateway_caps(gateway_client, "dev")

    assert policies[0].total_limit_usd == Decimal(80)
    (key,) = keys
    assert key.id == key_id and key.key_limit == KeyCap(limit_usd=Decimal(0), period="weekly")
    assert backfill(app.state.bound, policies, keys) == {"project_to_copy": 1, "key_to_copy": 1}
    assert _limits() == []
    assert backfill(app.state.bound, policies, keys, apply=True) == {"project_to_copy": 1, "key_to_copy": 1}
    assert backfill(app.state.bound, policies, keys, apply=True) == {"project_matched": 1, "key_matched": 1}
    assert client.get(f"/orgs/{ORG}/limits", headers=TOKEN).json()["limits"][0]["since"] == started_at


@pytest.mark.parametrize("missing", [None, "MODEL_GATEWAY_PROJECT_AUTH_KEY", *USAGE_SETTINGS])
@pytest.mark.description("Startup always starts cap delivery and starts the spend sweep only when configured.")
def test_sweep_requires_upstream_settings(
    caplog: pytest.LogCaptureFixture,
    missing: str | None,
    run_sweep_startup: Callable[[], list[object]],
) -> None:
    with caplog.at_level("INFO", logger=main.__name__):
        jobs = run_sweep_startup()
    expected: list[object] = [(main.push_budgets, 30), (main.push_key_changes, 30)]
    if missing is None:
        expected.insert(0, (main.BudgetSweep.sweep_limit_exceeded, 300))
    assert jobs == expected
    disabled = [record for record in caplog.records if record.message.startswith("Limit exceeded sweep disabled:")]
    if missing is None:
        assert disabled == []
    else:
        (record,) = disabled
        assert record.levelname == "INFO"
        assert missing in record.message


def _refuses(_project: Project, _limit: ProjectLimit) -> None:
    raise OSError("gateway down")


def _record(monkeypatch: pytest.MonkeyPatch) -> list[tuple[UUID, Decimal]]:
    sent: list[tuple[UUID, Decimal]] = []

    def record(project: Project, limit: ProjectLimit) -> None:
        assert project.org_id == ORG
        sent.append((project.id, limit.limit_dollars))

    monkeypatch.setattr(gateway, "put_project_budget", record)
    return sent


class TestSetLimit:
    @pytest.mark.description("A project limit reduction below total spend is rejected without saving or pushing it.")
    def test_rejects_lowering_below_spend(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        sent = _record(monkeypatch)
        project_id = _project(client)
        assert _set(client, project_id, "80") == 200
        now = datetime(2026, 11, 2, tzinfo=UTC)
        spend = BudgetTotal(total=Decimal("40"), data_through=now)

        def budget_total(_project: LimitedProject) -> BudgetTotal:
            return spend

        monkeypatch.setattr(main, "read_budget_total", budget_total)

        assert _set(client, project_id, "39") == 409
        assert _limits() == [(Decimal(80), Decimal(80))]
        assert sent == [(UUID(project_id), Decimal(80))]
        assert _set(client, project_id, "40") == 200

    @pytest.mark.description("A set is pushed at once, even at the last pushed value, and a metadata save keeps it.")
    def test_sets_and_pushes(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        sent = _record(monkeypatch)
        project_id = _project(client)
        assert _set(client, project_id, "80") == 200
        assert _set(client, project_id, "80") == 200

        changes = {"name": "Router Bench 2", "spend_type": "customer"}
        assert client.put(f"/orgs/{ORG}/projects/{project_id}", json=changes, headers=TOKEN).status_code == 200
        assert sent == [(UUID(project_id), Decimal(80))] * 2
        assert _limits() == [(Decimal(80), Decimal(80))]

    @pytest.mark.description("A refused push stays unconfirmed until the next push lands.")
    def test_retries_until_the_gateway_accepts(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _refuses)
        project_id = _project(client)
        assert _set(client, project_id, "80") == 200
        assert _limits() == [(Decimal(80), None)]

        monkeypatch.setattr(gateway, "put_project_budget", _accepts)
        gateway.push_budgets(app.state.bound)

        assert _limits() == [(Decimal(80), Decimal(80))]

    @pytest.mark.description("A retry sends the version the failed push sent.")
    def test_a_retry_sends_the_same_version(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        versions: list[int] = []

        def refuse(_project: Project, limit: ProjectLimit) -> None:
            versions.append(limit.version)
            raise OSError("gateway down")

        monkeypatch.setattr(gateway, "put_project_budget", refuse)
        project_id = _project(client)
        assert _set(client, project_id, "80") == 200
        assert _set(client, project_id, "90") == 200
        gateway.push_budgets(app.state.bound)

        assert versions == [1, 2, 2]

    @pytest.mark.description("A newer limit set before the push lands replaces the older one.")
    def test_pushes_a_newer_limit(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _refuses)
        project_id = _project(client)
        assert _set(client, project_id, "80") == 200
        assert _set(client, project_id, "90") == 200
        sent = _record(monkeypatch)
        gateway.push_budgets(app.state.bound)

        assert sent == [(UUID(project_id), Decimal(90))]
        assert _limits() == [(Decimal(90), Decimal(90))]

    @pytest.mark.description("A later set keeps one row with the newest limit and clears its confirmation.")
    def test_saves_the_newest_limit(self, client: TestClient) -> None:
        project_id = _project(client)
        assert _set(client, project_id, "80") == 200
        with Session(app.state.bound) as session:
            session.get_one(ProjectLimit, UUID(project_id)).gateway_confirmed_limit = Decimal(80)
            session.commit()
        assert _set(client, project_id, "90") == 200

        assert _limits() == [(Decimal(90), None)]

    @pytest.mark.description("Every save raises the limit's version by one and stores its reason, or none.")
    def test_counts_each_save_and_keeps_its_reason(self, client: TestClient) -> None:
        project_id = _project(client)
        url = f"/orgs/{ORG}/projects/{project_id}/limit"
        assert client.put(url, json={"limit_dollars": "80", "reason": "full rerun"}, headers=TOKEN).status_code == 200
        assert _set(client, project_id, "80") == 200

        with Session(app.state.bound) as session:
            saved = session.get_one(ProjectLimit, UUID(project_id))
            assert (saved.version, saved.reason) == (2, None)
        assert _set(client, project_id, "90") == 200
        with Session(app.state.bound) as session:
            assert session.get_one(ProjectLimit, UUID(project_id)).version == 3

    @pytest.mark.description("A reason is saved with its limit.")
    def test_saves_the_reason(self, client: TestClient) -> None:
        project_id = _project(client)
        url = f"/orgs/{ORG}/projects/{project_id}/limit"
        assert client.put(url, json={"limit_dollars": "80", "reason": "full rerun"}, headers=TOKEN).status_code == 200

        with Session(app.state.bound) as session:
            saved = session.get_one(ProjectLimit, UUID(project_id))
            assert (saved.version, saved.reason) == (1, "full rerun")

    @pytest.mark.description("No token gets 401, another org or unknown project 404, and no limit is saved.")
    def test_refuses_another_org(self, client: TestClient) -> None:
        project_id = _project(client)

        assert _set(client, project_id, "80", org=uuid4()) == 404
        assert _set(client, str(uuid4()), "80") == 404
        assert client.put(f"/orgs/{ORG}/projects/{project_id}/limit", json={"limit_dollars": "80"}).status_code == 401
        assert _limits() == []

    @pytest.mark.description("The route pushes only its own project and leaves other limits to the loop.")
    def test_route_pushes_only_its_project(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _refuses)
        assert _set(client, _project(client), "70") == 200
        sent = _record(monkeypatch)
        project_id = str(uuid4())
        row = {"id": project_id} | ROW | {"handle": "second-bench", "name": "Second Bench"}
        assert client.post(f"/orgs/{ORG}/projects", json=row, headers=TOKEN).status_code == 201
        assert _set(client, project_id, "80") == 200

        assert sent == [(UUID(project_id), Decimal(80))]

    @pytest.mark.description("On Postgres the limit is saved with a Postgres insert-on-conflict.")
    def test_saves_with_the_postgres_upsert(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        project_id = _project(client)
        statements: list[object] = []

        def capture(_session: Session, statement: object) -> None:
            statements.append(statement)

        def previous_limit(_session: Session, _entity: type[ProjectLimit], _project_id: UUID) -> None:
            pass

        monkeypatch.setattr(SQLiteDialect_pysqlite, "name", "postgresql")
        monkeypatch.setattr(Session, "execute", capture)
        monkeypatch.setattr(Session, "get", previous_limit)
        assert _set(client, project_id, "80") == 200

        assert [type(s) for s in statements] == [postgresql.Insert]

    @pytest.mark.description(
        "Only one concurrent key cap edit wins. Clearing a $0 cap keeps its revision for recreation."
    )
    def test_manages_project_key_cap(self, pg_client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        org, project_id, key_id = uuid4(), uuid4(), uuid4()
        project = pg_client.post(f"/orgs/{org}/projects", json=ROW | {"id": str(project_id)}, headers=TOKEN)
        assert project.status_code == 201
        caps = f"/orgs/{org}/projects/{project_id}/key-limits"
        url = f"{caps}/{key_id}"
        cap = {"limit_dollars": "12.50", "period": "weekly", "expected_revision": None}

        def get_key_project(_gateway: gateway.GatewayClient, key: UUID) -> gateway.RunTokenProject:
            return gateway.RunTokenProject(org_id=org, project_id=project_id if key == key_id else uuid4())

        monkeypatch.setattr(main, "registry_gateway", lambda: gateway.GatewayClient("https://gateway.test", "test"))
        monkeypatch.setattr(gateway.GatewayClient, "managed_key_project", get_key_project)

        assert pg_client.put(f"{caps}/{uuid4()}", json=cap, headers=TOKEN).status_code == 404
        created = pg_client.put(url, json=cap, headers=TOKEN)
        assert created.status_code == 200
        saved = created.json()
        assert saved["key_id"] == str(key_id)
        assert saved["period"] == "weekly"
        assert Decimal(saved["limit_dollars"]) == Decimal("12.50")

        start = threading.Barrier(2, timeout=5)

        def edit(period: str) -> httpx2.Response:
            _ = start.wait()
            body = {"limit_dollars": "0", "period": period, "expected_revision": saved["revision"]}
            return pg_client.put(url, json=body, headers=TOKEN)

        with ThreadPoolExecutor(max_workers=2) as workers:
            edits = list(workers.map(edit, ("daily", "monthly")))
        winner, stale = sorted(edits, key=lambda response: response.status_code)
        assert (winner.status_code, stale.status_code) == (200, 409)
        zero = winner.json()
        assert Decimal(zero["limit_dollars"]) == 0
        assert zero["revision"] == saved["revision"] + 1
        assert pg_client.get(caps, headers=TOKEN).json() == [zero]

        def clear(revision: int) -> int:
            return pg_client.delete(url, params={"expected_revision": revision}, headers=TOKEN).status_code

        assert clear(saved["revision"]) == 409
        assert clear(zero["revision"]) == 204
        cleared = zero | {"limit_dollars": None, "revision": zero["revision"] + 1}
        assert pg_client.put(url, json=cap, headers=TOKEN).status_code == 409
        stale_cap = cap | {"expected_revision": zero["revision"]}
        assert pg_client.put(url, json=stale_cap, headers=TOKEN).status_code == 409
        assert pg_client.get(caps, headers=TOKEN).json() == [cleared]

        new_cap = cap | {"expected_revision": cleared["revision"]}
        assert pg_client.put(url, json=new_cap, headers=TOKEN).status_code == 200
        assert pg_client.get(caps, headers=TOKEN).json() == [saved | {"revision": cleared["revision"] + 1}]

    @pytest.mark.description("The route answers before its push starts, so a stalled Gateway never stalls a set.")
    def test_answers_before_the_push(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        project_id = _project(client)
        sent = _record(monkeypatch)
        pushed_at_reply: list[int] = []
        headers = [(b"authorization", b"Bearer project-token"), (b"content-type", b"application/json")]
        path = f"/orgs/{ORG}/projects/{project_id}/limit"
        scope = {"type": "http", "method": "PUT", "path": path, "headers": headers, "query_string": b""}

        async def receive() -> Message:
            return {"type": "http.request", "body": b'{"limit_dollars": "80"}'}

        async def send(_message: Message) -> None:
            pushed_at_reply.append(len(sent))

        asyncio.run(app(scope, receive, send))
        assert (pushed_at_reply, sent) == ([0, 0], [(UUID(project_id), Decimal(80))])

    @pytest.mark.description("The push commits after each row, so a row's lock lasts one Gateway call.")
    def test_push_commits_each_row(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _refuses)
        assert _set(client, _project(client), "70") == 200
        project_id = str(uuid4())
        row = {"id": project_id} | ROW | {"handle": "second-bench", "name": "Second Bench"}
        assert client.post(f"/orgs/{ORG}/projects", json=row, headers=TOKEN).status_code == 201
        assert _set(client, project_id, "80") == 200
        commits: list[bool] = []
        commit = Session.commit

        def count(session: Session) -> None:
            commits.append(True)
            commit(session)

        monkeypatch.setattr(Session, "commit", count)
        gateway.push_budgets(app.state.bound)

        assert len(commits) == 3

    @pytest.mark.description(
        "The outbox loop drains again 30 seconds after any failed drain and after a successful one."
    )
    def test_loop_drains_every_30_seconds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        outcomes: list[BaseException | None] = [
            OperationalError("SELECT 1", {}, OSError("database down")),
            None,
            asyncio.CancelledError(),
        ]
        waits: list[float] = []

        drains: list[tuple[bool, object]] = []

        def drain(bound: object) -> None:
            drains.append((threading.current_thread() is threading.main_thread(), bound))
            if outcome := outcomes.pop(0):
                raise outcome

        async def wait(seconds: float) -> None:
            waits.append(seconds)
            monkeypatch.setenv("DATABASE_URL", "sqlite://")

        monkeypatch.delenv("DATABASE_URL", raising=False)
        engine.cache_clear()
        monkeypatch.setattr(asyncio, "sleep", wait)
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(main.run_periodic_job(drain, "Gateway budget outbox drain"))

        assert outcomes == []
        assert waits == [30, 30, 30]
        assert drains == [(False, engine())] * 3

    @pytest.mark.description("Stopping the service cancels the budget and key sync loops.")
    def test_shutdown_cancels_the_loop(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("PROJECT_SERVICE_TOKEN", "project-token")

        async def cycle() -> list[bool]:
            async with main.lifespan(app):
                loops = asyncio.all_tasks() - {asyncio.current_task()}
            await asyncio.sleep(0)
            return [loop.cancelled() for loop in loops]

        assert asyncio.run(cycle()) == [True, True]

    @pytest.mark.description("A slow budget push never holds back key sync, so a revoke reaches the Gateway at once.")
    def test_a_slow_budget_push_never_delays_key_sync(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("PROJECT_SERVICE_TOKEN", "project-token")
        monkeypatch.setenv("DATABASE_URL", "sqlite://")
        engine.cache_clear()
        release, synced = threading.Event(), threading.Event()

        def slow_budget_push(_bound: object) -> None:
            _ = release.wait(5)

        def key_sync(_bound: object) -> None:
            synced.set()

        monkeypatch.setattr(main, "push_budgets", slow_budget_push)
        monkeypatch.setattr(main, "push_key_changes", key_sync)

        async def cycle() -> bool:
            async with main.lifespan(app):
                was_synced = await asyncio.to_thread(synced.wait, 2)
                release.set()
                return was_synced

        assert asyncio.run(cycle())
        engine.cache_clear()

    @pytest.mark.description("Each pending row is read with `FOR UPDATE SKIP LOCKED` on Postgres.")
    def test_push_locks_each_row(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _refuses)
        assert _set(client, _project(client), "80") == 200
        statements: list[str] = []
        scalars = Session.scalars

        def capture(session: Session, statement: Select[tuple[object]]) -> ScalarResult[tuple[object]]:
            statements.append(str(statement.compile(dialect=postgresql.dialect())))
            return scalars(session, statement)

        monkeypatch.setattr(Session, "scalars", capture)
        gateway.push_budgets(app.state.bound)

        assert [s for s in statements if "FOR UPDATE SKIP LOCKED" in s] == statements[1:]

    @pytest.mark.description("Pending limits are pushed oldest change first.")
    def test_pushes_the_oldest_change_first(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _refuses)
        first = _project(client)
        assert _set(client, first, "70") == 200
        second = str(uuid4())
        row = {"id": second} | ROW | {"handle": "second-bench", "name": "Second Bench"}
        assert client.post(f"/orgs/{ORG}/projects", json=row, headers=TOKEN).status_code == 201
        assert _set(client, second, "80") == 200
        assert _set(client, first, "75") == 200
        sent = _record(monkeypatch)
        gateway.push_budgets(app.state.bound)

        assert sent == [(UUID(second), Decimal(80)), (UUID(first), Decimal(75))]

    @pytest.mark.description("A row confirmed by another push between the read and the lock is not pushed again.")
    def test_skips_a_row_confirmed_before_its_lock(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _refuses)
        project_id = _project(client)
        assert _set(client, project_id, "80") == 200
        reads: list[bool] = []
        scalars = Session.scalars

        def confirm_before_lock(session: Session, statement: Select[tuple[object]]) -> ScalarResult[tuple[object]]:
            if reads:
                with Session(app.state.bound) as other:
                    other.get_one(ProjectLimit, UUID(project_id)).gateway_confirmed_limit = Decimal(80)
                    other.commit()
            reads.append(True)
            return scalars(session, statement)

        monkeypatch.setattr(Session, "scalars", confirm_before_lock)
        sent = _record(monkeypatch)
        gateway.push_budgets(app.state.bound)

        assert sent == []


class TestGatewayClient:
    @pytest.mark.description("The client puts the limit on the Gateway route with the machine key and a 10s timeout.")
    def test_puts_the_budget(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: list[httpx.Request] = []
        answer = httpx.MockTransport(lambda request: seen.append(request) or httpx.Response(200))
        monkeypatch.setattr(httpx, "Client", partial(httpx.Client, transport=answer))
        project = Project(id=uuid4(), org_id=ORG)
        limit = ProjectLimit(project_id=project.id, limit_dollars=Decimal(80), version=3, reason="full rerun")
        gateway.GatewayClient("https://gateway.test", "machine-key").put_project_budget(project, "dev", limit)

        assert [(r.method, str(r.url), r.headers["Authorization"], r.extensions["timeout"]["read"]) for r in seen] == [
            (
                "PUT",
                f"https://gateway.test/admin/managed-auth/machine/projects/{project.id}/budget",
                "Bearer machine-key",
                10,
            )
        ]
        assert json.loads(seen[0].content) == {
            "project_organization_id": str(ORG),
            "project_environment": "dev",
            "limit_usd": "80",
            "version": 3,
            "reason": "full rerun",
        }

    @pytest.mark.description("A push reads the Gateway settings once, and a 409 stays unconfirmed with a warning.")
    @pytest.mark.parametrize(("stage", "environment"), [("bench", "bench"), ("smith", "prod")])
    def test_a_refusal_stays_unconfirmed(
        self,
        client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        stage: str,
        environment: str,
    ) -> None:
        sent: list[httpx.Request] = []
        refused = httpx.MockTransport(lambda request: sent.append(request) or httpx.Response(409))
        monkeypatch.setattr(httpx, "Client", partial(httpx.Client, transport=refused))
        monkeypatch.setenv("MODEL_GATEWAY_URL", "https://gateway.test")
        monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-key")
        monkeypatch.setenv("VALKYRIE_STAGE", stage)
        gateway.gateway.cache_clear()
        assert _set(client, _project(client), "80") == 200
        assert gateway.gateway() is gateway.gateway()
        gateway.gateway.cache_clear()

        assert [
            (r.url.host, r.headers["Authorization"], json.loads(r.content)["project_environment"]) for r in sent
        ] == [("gateway.test", "Bearer machine-key", environment)]
        assert _limits() == [(Decimal(80), None)]
        assert "Gateway budget push failed" in caplog.text


class TestGetLimit:
    @pytest.mark.description("A project with no limit returns null rather than 404.")
    def test_no_limit_is_null(self, client: TestClient) -> None:
        project_id = _project(client)
        response = client.get(f"/orgs/{ORG}/projects/{project_id}/limit", headers=TOKEN)

        assert response.status_code == 200
        assert response.json() == {"limit_dollars": None, "reason": None, "applied": False, "updated_at": None}

    @pytest.mark.description("The limit reads back unapplied until the Gateway accepts it.")
    def test_reads_the_limit_and_whether_the_gateway_applied_it(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _refuses)
        project_id = _project(client)
        assert (
            client.put(
                f"/orgs/{ORG}/projects/{project_id}/limit",
                json={"limit_dollars": "80", "reason": "full rerun"},
                headers=TOKEN,
            ).status_code
            == 200
        )
        pending = client.get(f"/orgs/{ORG}/projects/{project_id}/limit", headers=TOKEN).json()
        monkeypatch.setattr(gateway, "put_project_budget", _accepts)
        gateway.push_budgets(app.state.bound)
        applied = client.get(f"/orgs/{ORG}/projects/{project_id}/limit", headers=TOKEN).json()

        assert (Decimal(pending["limit_dollars"]), pending["reason"], pending["applied"]) == (
            Decimal(80),
            "full rerun",
            False,
        )
        assert applied["applied"] is True
        assert applied["updated_at"] is not None

    @pytest.mark.description(
        "The org list reads every limited project in one query, archived ones included, and skips deleted and unlimited ones."
    )
    def test_lists_the_orgs_limits(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "put_project_budget", _accepts)
        ids = {handle: str(uuid4()) for handle in ("archived", "deleted", "limited", "open")}
        for handle, project_id in ids.items():
            row = {"id": project_id} | ROW | {"handle": handle, "name": handle.title()}
            assert client.post(f"/orgs/{ORG}/projects", json=row, headers=TOKEN).status_code == 201
        for handle in ("archived", "deleted", "limited"):
            assert _set(client, ids[handle], "80") == 200
        gateway.push_budgets(app.state.bound)
        archived = {"archived_at": "2026-11-02T12:00:00Z"}
        assert (
            client.post(f"/orgs/{ORG}/projects/{ids['archived']}/archive", json=archived, headers=TOKEN).status_code
            == 200
        )
        assert client.post(f"/orgs/{ORG}/projects/{ids['deleted']}/delete", headers=TOKEN).status_code == 204
        statements: list[str] = []
        event.listen(app.state.bound, "before_cursor_execute", lambda *args: statements.append(args[2]))

        response = client.get(f"/orgs/{ORG}/limits", headers=TOKEN)
        other = client.get("/orgs/00000000-0000-0000-0000-0000000000b2/limits", headers=TOKEN)

        assert response.status_code == 200, response.text
        limits = response.json()["limits"]
        assert [
            (limit["handle"], Decimal(limit["limit_dollars"]), limit["reason"], limit["applied"]) for limit in limits
        ] == [
            ("archived", Decimal(80), None, True),
            ("limited", Decimal(80), None, True),
        ]
        assert {limit["since"] for limit in limits} == {"2026-11-01T12:00:00+00:00"}
        assert other.json() == {"limits": []}
        assert len(statements) == 2

    @pytest.mark.description("Another org's project and a missing token are refused.")
    def test_refuses_other_orgs_and_missing_tokens(self, client: TestClient) -> None:
        project_id = _project(client)
        other = UUID("00000000-0000-0000-0000-0000000000b2")

        assert client.get(f"/orgs/{other}/projects/{project_id}/limit", headers=TOKEN).status_code == 404
        assert client.get(f"/orgs/{ORG}/projects/{project_id}/limit").status_code == 401
