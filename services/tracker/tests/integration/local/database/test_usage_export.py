from collections.abc import Generator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import Engine
from sqlmodel import Session, select

import tracker.config as config_module
from tests.factories import make_benchmark
from tests.utils import TEST_ORG_ID
from tracker.api import usage_export
from tracker.clients.model_gateway.machine import RunSums
from tracker.database.models import Benchmark, BenchmarkStatus, Org, RunCharge, RunCost
from tracker.database.session import get_session
from tracker.exceptions import GatewayUnavailableError
from tracker.repositories.fleet import FleetRepository
from tracker.repositories.organization import OrganizationRepository
from tracker.repositories.run_hold import RunHoldRepository
from tracker.services import run_holds
from tracker.secret_access import tenant_secret_prefix
from tracker.services.run_holds import OrgRunsHeldError, ensure_not_held, stop_held_runs
from tracker.services.wallet import bill as bill_module
from tracker.services.wallet import price
from tracker.services.wallet.price import GATEWAY_SECRETS, RunModelSpend

NOW = datetime(2026, 12, 3, 12, tzinfo=UTC)
SINCE = datetime(2026, 12, 1, tzinfo=UTC)
TOKEN = "usage-export-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}
OWN_SANDBOX_SECRET = f"{tenant_secret_prefix(TEST_ORG_ID)}daytona"


@dataclass
class StoppedRuns:
    run_ids: list[UUID] = field(default_factory=lambda: [])

    async def __call__(self, run: Benchmark, org: Org, reason: str) -> None:
        self.run_ids.append(run.id)


@pytest.fixture
def gateway(monkeypatch: pytest.MonkeyPatch) -> dict[UUID, RunModelSpend]:
    spend: dict[UUID, RunModelSpend] = {}

    async def read(run_ids: list[UUID], project_id: UUID | None = None) -> RunSums:
        runs = [
            {"run_id": run_id, "amount_usd": spend[run_id].total_usd, "grading_usd": spend[run_id].grading_usd}
            for run_id in run_ids
            if run_id in spend
        ]
        return RunSums.model_validate({"runs": runs, "project_key": [], "through": NOW})

    monkeypatch.setattr(bill_module, "run_sums", read)
    return spend


@pytest.fixture
def contact_org(postgres_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> Engine:
    monkeypatch.setattr(config_module, "AWS_SHARED_SECRET_TENANTS", "default")
    monkeypatch.setattr(config_module, "BILLING_MARKUP_PERCENT", "{}")
    monkeypatch.setattr(config_module, "USAGE_EXPORT_TOKEN", TOKEN)
    monkeypatch.setattr(usage_export, "held_now", lambda: NOW)
    monkeypatch.setattr(run_holds, "held_now", lambda: NOW)
    usage_export._gateway_cooldown.reset()
    price.markup.cache_clear()
    with Session(postgres_engine) as session:
        session.add(Org(id=TEST_ORG_ID, name="default"))
        session.commit()
        OrganizationRepository(session).start_billing("default", "admin@acme.example", SINCE)
    return postgres_engine


@pytest.fixture
def client(contact_org: Engine) -> Generator[TestClient, None, None]:
    app = FastAPI()
    app.include_router(usage_export.router)

    def session() -> Generator[Session, None, None]:
        with Session(contact_org) as database_session:
            yield database_session

    app.dependency_overrides[get_session] = session
    app.dependency_overrides[usage_export.usage_engine] = lambda: contact_org
    with TestClient(app) as test_client:
        yield test_client


def _run(
    engine: Engine,
    *,
    status: BenchmarkStatus = BenchmarkStatus.IN_PROGRESS,
    gateway: bool = False,
    own_sandbox: bool = False,
    org_id: UUID | None = None,
) -> UUID:
    with Session(engine, expire_on_commit=False) as session:
        run = make_benchmark(status=status, started_at=NOW - timedelta(hours=1), session=session)
        if org_id is not None:
            run.org_id = org_id
        if own_sandbox:
            run.arguments = run.arguments.model_copy(update={"sandbox_provider_secret_name": OWN_SANDBOX_SECRET})
        if gateway:
            contract = run.arguments.contract.model_copy(update={"secrets": dict.fromkeys(GATEWAY_SECRETS, "ref")})
            run.arguments = run.arguments.model_copy(update={"contract": contract})
        if status is not BenchmarkStatus.IN_PROGRESS:
            run.finished_at = NOW - timedelta(minutes=5)
        session.add(run)
        session.commit()
        return run.id


def _cost(engine: Engine, run_id: UUID, sandbox_usd: float) -> None:
    with Session(engine) as session:
        session.add(
            RunCost(
                benchmark_id=run_id,
                cost_type="sandbox",
                source_id=str(uuid4()),
                provider="daytona",
                amount_usd=sandbox_usd,
            )
        )
        session.commit()


def _usage(client: TestClient, *org_ids: UUID) -> usage_export.UsageResponse:
    response = client.post(
        "/usage-export/usage",
        headers=AUTH,
        json={"orgs": [{"org_id": str(org_id), "since": SINCE.isoformat()} for org_id in org_ids]},
    )
    assert response.status_code == 200, response.text
    return usage_export.UsageResponse.model_validate_json(response.content)


class TestUsageExport:
    @pytest.mark.description("Every usage export route refuses a caller without the export token.")
    @pytest.mark.parametrize(
        ("method", "path"),
        [
            ("GET", "/orgs"),
            ("POST", "/usage"),
            ("PUT", f"/orgs/{TEST_ORG_ID}/hold"),
            ("DELETE", f"/orgs/{TEST_ORG_ID}/hold"),
            ("PUT", f"/orgs/{TEST_ORG_ID}/payment-method"),
        ],
    )
    def test_routes_need_the_token(self, client: TestClient, method: str, path: str) -> None:
        response = client.request(method, f"/usage-export{path}", headers={"Authorization": "Bearer wrong"})
        assert response.status_code == 401

    @pytest.mark.description(
        "The contact list names every org with a usage contact and every held org, and leaves ValSmith orgs out."
    )
    def test_contact_orgs(self, client: TestClient, contact_org: Engine) -> None:
        with Session(contact_org) as session:
            organizations = OrganizationRepository(session)
            organizations.start_billing("acme", "admin@acme.com", NOW)
            organizations.start_billing("vals-smith-prod-gh-1", "bot@vals.ai", NOW)
            held_id = uuid4()
            session.add(Org(id=held_id, name="no-contact"))
            session.commit()
            RunHoldRepository(session).hold(held_id, "Add funds.", NOW)

        response = client.get("/usage-export/orgs", headers=AUTH)

        assert sorted((org["name"], org["email"], org["since"]) for org in response.json()["orgs"]) == [
            ("acme", "admin@acme.com", "2026-12-03T12:00:00Z"),
            ("default", "admin@acme.example", "2026-12-01T00:00:00Z"),
        ]
        orgs_by_name = {org["name"]: org["org_id"] for org in response.json()["orgs"]}
        assert set(response.json()["held_org_ids"]) == {str(held_id), orgs_by_name["acme"]}

    @pytest.mark.description(
        "A running run is priced on each export, and new cost replaces its earlier total.\n"
        "\n"
        "Test cases:\n"
        "- An org with no contact is still priced from the given start.\n"
        "- Only an org that `AWS_SHARED_SECRET_TENANTS` matches is marked `internal`.\n"
        "- An unknown org is listed in `unknown_org_ids`."
    )
    def test_running_run_is_priced_as_costs_arrive(
        self,
        client: TestClient,
        contact_org: Engine,
        gateway: dict[UUID, RunModelSpend],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(config_module, "AWS_SHARED_SECRET_TENANTS", "linked")
        run = _run(contact_org, gateway=True)
        _cost(contact_org, run, 3.0)
        gateway[run] = RunModelSpend(total_usd=Decimal("1.5"), grading_usd=Decimal("0.5"))
        linked = uuid4()
        with Session(contact_org) as session:
            session.add(Org(id=linked, name="linked"))
            session.commit()
        ghost = uuid4()
        first = _usage(client, TEST_ORG_ID)

        _cost(contact_org, run, 2.0)
        second = _usage(client, TEST_ORG_ID, linked, ghost)

        assert Decimal(first.orgs[0].total_usd) == Decimal("4.5")
        orgs = {org.name: org for org in second.orgs}
        assert orgs["default"].total_usd == Decimal("6.5")
        assert [(item.run_id, item.usd) for item in orgs["default"].runs] == [(run, Decimal("6.5"))]
        assert (orgs["linked"].email, orgs["linked"].total_usd) == (None, Decimal(0))
        assert (orgs["default"].internal, orgs["linked"].internal) == (False, True)
        assert second.unknown_org_ids == [ghost]

    @pytest.mark.description(
        "An old, invalid cost never interrupts billing for other runs.\n"
        "\n"
        "Test cases:\n"
        "- A charge that overflows keeps the previous total for its run.\n"
        "- A cost whose timestamp falls outside the supported UTC range still counts toward its run."
    )
    @pytest.mark.parametrize(
        ("amount", "usage_end", "expected"),
        [(1e11, None, 3), (2, datetime.fromisoformat("9999-12-31T23:59:59-12:00"), 6)],
    )
    def test_legacy_costs(
        self, client: TestClient, contact_org: Engine, amount: float, usage_end: datetime | None, expected: int
    ) -> None:
        poisoned = _run(contact_org)
        healthy = _run(contact_org)
        _cost(contact_org, poisoned, 3.0)
        _cost(contact_org, healthy, 2.0)
        assert _usage(client, TEST_ORG_ID).orgs[0].total_usd == 5

        with Session(contact_org) as session:
            session.add(
                RunCost(
                    benchmark_id=poisoned,
                    attempt_id="attempt-1",
                    cost_type="cluster_gpu",
                    source_id="nodes",
                    provider="coreweave",
                    reporter="custom:https://bench.example",
                    amount_usd=amount,
                    usage_end=usage_end,
                    updated_at=NOW,
                )
            )
            session.commit()
        _cost(contact_org, poisoned, 1.0)
        _cost(contact_org, healthy, 7.0)
        usage = _usage(client, TEST_ORG_ID).orgs[0]

        with Session(contact_org) as session:
            costs = FleetRepository(session).costs_since(SINCE)
            assert [row.incurred_at for row in costs if row.provider == "coreweave"] == [NOW - timedelta(hours=1)]
        assert usage.total_usd == expected + 9
        assert {run.run_id: run.usd for run in usage.runs} == {poisoned: expected, healthy: 9}

    @pytest.mark.description(
        "A run that costs under a cent is saved at its exact amount, and exporting again keeps it."
    )
    def test_sub_cent_run_keeps_its_saved_amount(self, client: TestClient, contact_org: Engine) -> None:
        run = _run(contact_org, status=BenchmarkStatus.FINISHED)
        _cost(contact_org, run, 0.004)

        first = _usage(client, TEST_ORG_ID)
        second = _usage(client, TEST_ORG_ID)

        with Session(contact_org) as session:
            saved = session.exec(select(RunCharge.billed_usd).where(RunCharge.run_id == run)).all()
        assert saved == [Decimal("0.004")]
        assert first.orgs[0].total_usd == second.orgs[0].total_usd == Decimal("0.004")


class TestRunHolds:
    @pytest.mark.description(
        "A held org can't start runs and sees the hold's reason, and releasing it lets runs start."
    )
    def test_hold_refuses_and_release_allows(self, client: TestClient, contact_org: Engine) -> None:
        org = Org(id=TEST_ORG_ID, name="default")
        held = client.put(f"/usage-export/orgs/{TEST_ORG_ID}/hold", headers=AUTH, json={"reason": "Add funds."})
        with Session(contact_org) as session, pytest.raises(OrgRunsHeldError, match="Add funds."):
            ensure_not_held(session, org, {})

        released = client.delete(f"/usage-export/orgs/{TEST_ORG_ID}/hold", headers=AUTH)
        with Session(contact_org) as session:
            ensure_not_held(session, org, {})

        assert (held.status_code, released.status_code) == (204, 204)

    @pytest.mark.description(
        "A held org can still start a run on its own model and sandbox keys, but not one that uses either of ours."
    )
    def test_hold_spares_runs_on_own_keys(self, contact_org: Engine) -> None:
        org = Org(id=TEST_ORG_ID, name="default")
        own_keys = {
            "contract": {"secrets": {"OPENAI_API_KEY": "openai"}},
            "sandbox_provider_secret_name": OWN_SANDBOX_SECRET,
        }
        our_gateway = {**own_keys, "contract": {"secrets": dict.fromkeys(GATEWAY_SECRETS, "ref")}}
        our_sandbox = {**own_keys, "sandbox_provider_secret_name": "daytona"}
        with Session(contact_org) as session:
            RunHoldRepository(session).hold(TEST_ORG_ID, "Add funds.", NOW)
            ensure_not_held(session, org, own_keys)
            for arguments in (our_gateway, our_sandbox):
                with pytest.raises(OrgRunsHeldError, match="Add funds."):
                    ensure_not_held(session, org, arguments)

    @pytest.mark.description("Holding an org that doesn't exist returns 404.")
    def test_unknown_org_hold(self, client: TestClient) -> None:
        response = client.put(f"/usage-export/orgs/{uuid4()}/hold", headers=AUTH, json={"reason": "Add funds."})
        assert response.status_code == 404

    @pytest.mark.description("A held org's running runs are stopped, and finished runs and other orgs are left alone.")
    async def test_held_org_runs_are_stopped(self, contact_org: Engine) -> None:
        running = _run(contact_org)
        _ = _run(contact_org, status=BenchmarkStatus.FINISHED)
        stopped = StoppedRuns()
        await stop_held_runs(contact_org, stopped)
        before_hold = list(stopped.run_ids)

        with Session(contact_org) as session:
            RunHoldRepository(session).hold(TEST_ORG_ID, "Add funds.", NOW)
        await stop_held_runs(contact_org, stopped)

        assert before_hold == []
        assert stopped.run_ids == [running]

    @pytest.mark.description("A held org's runs on its own model and sandbox keys keep running.")
    async def test_held_org_own_key_runs_keep_running(self, contact_org: Engine) -> None:
        _ = _run(contact_org, own_sandbox=True)
        on_our_gateway = _run(contact_org, own_sandbox=True, gateway=True)
        on_our_sandbox = _run(contact_org)
        stopped = StoppedRuns()
        with Session(contact_org) as session:
            RunHoldRepository(session).hold(TEST_ORG_ID, "Add funds.", NOW)
        await stop_held_runs(contact_org, stopped)

        assert set(stopped.run_ids) == {on_our_gateway, on_our_sandbox}

    @pytest.mark.description("A hold released while held runs are stopping spares the org's remaining runs.")
    async def test_release_mid_stop_spares_runs(self, contact_org: Engine) -> None:
        runs = {_run(contact_org), _run(contact_org)}
        stopped: list[UUID] = []

        async def stop_and_release(run: Benchmark, org: Org, reason: str) -> None:
            stopped.append(run.id)
            with Session(contact_org) as session:
                RunHoldRepository(session).release(org.id)

        with Session(contact_org) as session:
            RunHoldRepository(session).hold(TEST_ORG_ID, "Add funds.", NOW)
        await stop_held_runs(contact_org, stop_and_release)

        assert len(stopped) == 1
        assert stopped[0] in runs

    @pytest.mark.description(
        "A Gateway outage is reported to Sentry once across export requests during cooldown while BYOK orgs still get priced."
    )
    def test_gateway_outage_is_captured_once_during_cooldown(
        self, client: TestClient, contact_org: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        other_org = uuid4()
        with Session(contact_org) as session:
            session.add(Org(id=other_org, name="other"))
            session.commit()
        _run(contact_org, gateway=True)
        _run(contact_org, org_id=other_org, gateway=True)
        byok_run = _run(contact_org, org_id=other_org, gateway=False)
        _cost(contact_org, byok_run, 4.0)
        gateway_calls = 0
        captured: list[BaseException] = []

        async def failing_spend(*_args: object, **_kwargs: object) -> object:
            nonlocal gateway_calls
            gateway_calls += 1
            raise GatewayUnavailableError("503 Service Unavailable")

        monkeypatch.setattr("tracker.services.wallet.charges.read_model_spend", failing_spend)
        monkeypatch.setattr(usage_export.sentry_sdk, "capture_exception", captured.append)

        first = _usage(client, TEST_ORG_ID)
        second = _usage(client, other_org)

        assert len(first.orgs) == 1
        assert len(second.orgs) == 1
        assert gateway_calls == 1
        assert len(captured) == 1
        assert isinstance(captured[0], GatewayUnavailableError)
        assert second.orgs[0].total_usd == Decimal("4.0")
