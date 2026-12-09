from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import inspect
from sqlmodel import Session

import tracker.config as config_module
from tests.factories import make_benchmark, make_error_result, make_task
from tests.utils import TEST_ORG_ID
from tracker.clients.model_gateway.machine import RunSums
from tracker.exceptions import GatewayUnavailableError
from tracker.repositories.cost import CostRepository
from tracker.database.models import Benchmark, BenchmarkStatus, Org, RunCost
from tracker.domain import FailureCategory
from tracker.types import AgentContractRequest
from tracker.services.wallet import bill as bill_module
from tracker.services.wallet.bill import read_billing_rows
from tracker.services.wallet import price
from tracker.services.wallet.price import RunModelSpend
from tracker.api.run_costs import month_start

API_KEY = {"X-Api-Key": "fake"}
GATEWAY_SECRETS = {"MODEL_GATEWAY_URL": "gateway-url", "MODEL_GATEWAY_API_KEY": "gateway-key"}


def _attempt(task_row_id: UUID, started_at: datetime) -> str:
    return f"{task_row_id.hex}-{int(started_at.timestamp() * 1_000_000):x}"


def _finished_run(
    session: Session, finished_at: datetime, *, gateway: bool = True, org_id: UUID | None = None
) -> Benchmark:
    run = make_benchmark(
        "terminal-bench",
        status=BenchmarkStatus.FINISHED,
        started_at=finished_at - timedelta(hours=3),
        contract=AgentContractRequest(
            name="a", install_cmd="i", run_cmd="r", secrets=GATEWAY_SECRETS if gateway else {}
        ),
        org_id=org_id or TEST_ORG_ID,
        session=session,
    )
    run.finished_at = finished_at
    session.commit()
    return run


def _cost(session: Session, run: Benchmark, cost_type: str, amount_usd: float, attempt_id: str | None) -> None:
    session.add(
        RunCost(
            benchmark_id=run.id,
            cost_type=cost_type,
            source_id=str(uuid4()),
            provider="daytona",
            amount_usd=amount_usd,
            attempt_id=attempt_id,
        )
    )
    session.commit()


@pytest.fixture
def gateway_spend(monkeypatch: pytest.MonkeyPatch) -> dict[UUID, RunModelSpend]:
    spend: dict[UUID, RunModelSpend] = {}

    async def read(run_ids: list[UUID], project_id: UUID | None = None) -> RunSums:
        runs = [
            {"run_id": run_id, "amount_usd": spend[run_id].total_usd, "grading_usd": spend[run_id].grading_usd}
            for run_id in run_ids
            if run_id in spend
        ]
        return RunSums.model_validate({"runs": runs, "project_key": [], "through": datetime.now(UTC)})

    monkeypatch.setattr(bill_module, "run_sums", read)
    monkeypatch.setattr(config_module, "AWS_SHARED_SECRET_TENANTS", "default")
    monkeypatch.setattr(config_module, "BILLING_MARKUP_PERCENT", "{}")
    price.markup.cache_clear()
    return spend


def _priced_run(session: Session, spend: dict[UUID, RunModelSpend], finished_at: datetime) -> tuple[Benchmark, str]:
    run = _finished_run(session, finished_at)
    task = make_task(run, "task-1", started_at=finished_at - timedelta(hours=2))
    session.add(task)
    session.commit()
    lost = _attempt(task.id, finished_at - timedelta(hours=2))
    kept = _attempt(task.id, finished_at - timedelta(hours=1))
    session.add(
        make_error_result(
            task, "sandbox died", finished_at - timedelta(minutes=90), category=FailureCategory.INFRASTRUCTURE
        )
    )
    _cost(session, run, "sandbox", 4.0, lost)
    _cost(session, run, "sandbox", 10.0, kept)
    _cost(session, run, "search", 1.0, kept)
    spend[run.id] = RunModelSpend(total_usd=Decimal("6"), grading_usd=Decimal("1"))
    return run, kept


def _parts(body: dict[str, object]) -> dict[str, dict[str, str]]:
    return {str(part["part"]): part for part in body["parts"]}  # type: ignore[union-attr, index]


@pytest.mark.description("Cost breakdown routes split run cost into billed, customer-paid and Vals-paid amounts.")
class TestRunCostRoutes:
    @pytest.mark.description(
        "A run's breakdown bills its sandbox, search, agent and grading cost and leaves a lost attempt to Vals.\n"
        "\n"
        "Test cases:\n"
        "- Sandboxes cost $14 and the $4 attempt lost to infrastructure is Vals', so $10 is billed.\n"
        "- Search bills $1, agent model calls $5 and grading $1, for a $17 bill.\n"
        "- Model calls read `tracked`."
    )
    def test_run_breakdown_waives_lost_attempt(
        self, client: TestClient, database_session: Session, gateway_spend: dict[UUID, RunModelSpend]
    ) -> None:
        run, _ = _priced_run(database_session, gateway_spend, datetime(2026, 11, 2, tzinfo=UTC))

        response = client.get(f"/costs/runs/{run.id}", headers=API_KEY)

        assert response.status_code == 200, response.text
        body = response.json()
        assert body["model_calls"] == "tracked"
        assert Decimal(body["billed_usd"]) == Decimal(17)

        parts = _parts(body)
        assert {name: Decimal(part["billed_usd"]) for name, part in parts.items()} == {
            "sandboxes": Decimal(10),
            "search": Decimal(1),
            "model_calls": Decimal(5),
            "grading": Decimal(1),
        }
        assert Decimal(parts["sandboxes"]["vals_usd"]) == Decimal(4)

    @pytest.mark.description(
        "An attempt's breakdown holds only that attempt's rows and reads model calls as `not_split_by_attempt`."
    )
    def test_attempt_breakdown(
        self, client: TestClient, database_session: Session, gateway_spend: dict[UUID, RunModelSpend]
    ) -> None:
        run, kept = _priced_run(database_session, gateway_spend, datetime(2026, 11, 2, tzinfo=UTC))

        response = client.get(f"/costs/runs/{run.id}/attempts/{kept}", headers=API_KEY)

        assert response.status_code == 200, response.text
        body = response.json()
        assert body["model_calls"] == "not_split_by_attempt"
        assert {name: Decimal(part["billed_usd"]) for name, part in _parts(body).items()} == {
            "sandboxes": Decimal(10),
            "search": Decimal(1),
        }

    @pytest.mark.description(
        "A run that skipped the Gateway reads model calls as `not_tracked` instead of $0, and the Gateway is not asked."
    )
    def test_run_without_gateway_is_not_tracked(
        self, client: TestClient, database_session: Session, gateway_spend: dict[UUID, RunModelSpend]
    ) -> None:
        run = _finished_run(database_session, datetime(2026, 11, 2, tzinfo=UTC), gateway=False)
        _cost(database_session, run, "sandbox", 2.0, None)
        gateway_spend[run.id] = RunModelSpend(total_usd=Decimal(9), grading_usd=Decimal(0))

        response = client.get(f"/costs/runs/{run.id}", headers=API_KEY)

        assert response.status_code == 200, response.text
        assert response.json()["model_calls"] == "not_tracked"
        assert set(_parts(response.json())) == {"sandboxes"}

    @pytest.mark.description("Another organization's run returns 404.")
    def test_other_org_run_is_not_found(
        self, client: TestClient, database_session: Session, gateway_spend: dict[UUID, RunModelSpend]
    ) -> None:
        other = Org(id=uuid4(), name="other")
        database_session.add(other)
        database_session.commit()
        run = _finished_run(database_session, datetime(2026, 11, 2, tzinfo=UTC), org_id=other.id)

        response = client.get(f"/costs/runs/{run.id}", headers=API_KEY)

        assert response.status_code == 404

    @pytest.mark.description("Month-to-date cost sums this month's runs per part and leaves out last month's runs.")
    def test_month_to_date_sums_this_month(
        self, client: TestClient, database_session: Session, gateway_spend: dict[UUID, RunModelSpend]
    ) -> None:
        this_month = month_start(datetime.now(UTC)) + timedelta(minutes=1)
        current, _ = _priced_run(database_session, gateway_spend, this_month)
        _priced_run(database_session, gateway_spend, this_month - timedelta(days=40))

        response = client.get("/costs/month-to-date", headers=API_KEY)

        assert response.status_code == 200, response.text
        body = response.json()
        assert [run["run_id"] for run in body["runs"]] == [str(current.id)]
        assert Decimal(body["billed_usd"]) == Decimal(17)
        assert Decimal(_parts(body)["sandboxes"]["vals_usd"]) == Decimal(4)

    @pytest.mark.description(
        "Month-to-date part totals add up each run's exact billed amount, and runs that can't be priced are listed."
    )
    def test_month_to_date_totals_match_runs(
        self, client: TestClient, database_session: Session, gateway_spend: dict[UUID, RunModelSpend]
    ) -> None:
        this_month = month_start(datetime.now(UTC)) + timedelta(minutes=1)
        for _ in range(2):
            _cost(database_session, _finished_run(database_session, this_month, gateway=False), "sandbox", 0.014, None)
        broken = _finished_run(database_session, this_month, gateway=False)
        _cost(database_session, broken, "sandbox", float("inf"), None)

        response = client.get("/costs/month-to-date", headers=API_KEY)

        assert response.status_code == 200, response.text
        body = response.json()
        assert Decimal(body["billed_usd"]) == Decimal(_parts(body)["sandboxes"]["billed_usd"]) == Decimal("0.028")
        assert body["unpriced_run_ids"] == [str(broken.id)]


@pytest.mark.description("Unknown attempts and Gateway outages answer without inventing costs.")
class TestRunCostEdges:
    @pytest.mark.description("An attempt ID the run never used returns 404.")
    def test_unknown_attempt_is_not_found(
        self, client: TestClient, database_session: Session, gateway_spend: dict[UUID, RunModelSpend]
    ) -> None:
        run, _ = _priced_run(database_session, gateway_spend, datetime(2026, 11, 2, tzinfo=UTC))

        response = client.get(f"/costs/runs/{run.id}/attempts/zz-not-an-attempt", headers=API_KEY)

        assert response.status_code == 404

    @pytest.mark.description(
        "When the Gateway can't answer, a run still shows its sandbox and search cost and reads model calls `unavailable`."
    )
    def test_gateway_outage_keeps_sandbox_costs(
        self,
        client: TestClient,
        database_session: Session,
        gateway_spend: dict[UUID, RunModelSpend],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        run, _ = _priced_run(database_session, gateway_spend, datetime(2026, 11, 2, tzinfo=UTC))

        async def unavailable(_run_ids: list[UUID], _project_id: UUID | None = None) -> RunSums:
            raise GatewayUnavailableError("down")

        monkeypatch.setattr(bill_module, "run_sums", unavailable)

        response = client.get(f"/costs/runs/{run.id}", headers=API_KEY)

        assert response.status_code == 200, response.text
        body = response.json()
        assert body["model_calls"] == "unavailable"
        assert set(_parts(body)) == {"sandboxes", "search"}


@pytest.mark.description("Cost rows stay loaded after the routes end their read, so pricing them runs no more queries.")
def test_cost_rows_stay_loaded_after_read(database_session: Session) -> None:
    run = _finished_run(database_session, datetime(2026, 11, 2, tzinfo=UTC), gateway=False)
    _cost(database_session, run, "sandbox", 1.0, None)
    repository = CostRepository(database_session)
    finished = repository.org_run(TEST_ORG_ID, run.id)
    assert finished is not None

    rows = read_billing_rows(repository, [finished])
    repository.end_read()

    assert [inspect(row).expired_attributes for row in rows.cost_rows[run.id]] == [set()]
