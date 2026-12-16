from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session, text

from main import app
from tests.factories import make_benchmark, make_task
from tracker import config
from tracker.api import admin_explore, org_explore
from tracker.auth.identity import RequestIdentity, get_current_identity
from tracker.database.models import Org, RunCost
from tracker.database.session import get_session
from tracker.domain import BenchmarkStatus, TaskStatus
from tracker.exceptions import GatewayUnavailableError
from tracker.services.wallet import bill, price

_client = TestClient(app)


@pytest.fixture(autouse=True)
def _fresh_cache() -> None:
    admin_explore.explore_cache.clear()


@pytest.fixture
def acme(monkeypatch: pytest.MonkeyPatch, control_postgres_session: Session) -> Org:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(config, "BILLING_MARKUP_PERCENT", '{"search": 50}')
    price.markup.cache_clear()
    monkeypatch.setitem(app.dependency_overrides, get_session, lambda: control_postgres_session)
    now = datetime.now(UTC)
    acme = Org(id=uuid4(), name="acme", storage_key="acme-bucket")
    other = Org(id=uuid4(), name="globex", storage_key="globex-bucket")
    control_postgres_session.add_all([acme, other])
    control_postgres_session.commit()
    monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: RequestIdentity(org=acme, user_id="U1"))
    monkeypatch.setattr(org_explore, "is_billing_admin", AsyncMock(return_value=True))
    bob = make_benchmark(
        status=BenchmarkStatus.FINISHED,
        org_id=acme.id,
        agent_name="agent-a",
        started_by_email="bob@acme.com",
        started_at=now - timedelta(hours=5),
    )
    eve = make_benchmark(
        status=BenchmarkStatus.ERROR,
        org_id=acme.id,
        agent_name="agent-b",
        started_by_email="eve@acme.com",
        started_at=now - timedelta(hours=3),
    )
    rival = make_benchmark(org_id=other.id, started_by_email="sam@globex.com", started_at=now - timedelta(hours=2))
    control_postgres_session.add_all([bob, eve, rival])
    control_postgres_session.commit()
    control_postgres_session.add_all(
        [
            make_task(bob, "t1", status=TaskStatus.FINISHED, started_at=now - timedelta(hours=5)),
            RunCost(benchmark_id=bob.id, cost_type="search", provider="exa", source_id="s1", amount_usd=2.0),
            RunCost(benchmark_id=bob.id, cost_type="service", provider="vals", amount_usd=1.0),
            RunCost(benchmark_id=bob.id, cost_type="sandbox", provider="daytona", source_id="s2", amount_usd=5.0),
            RunCost(benchmark_id=eve.id, cost_type="search", provider="exa", source_id="s3", amount_usd=4.0),
            RunCost(benchmark_id=rival.id, cost_type="search", provider="exa", source_id="s4", amount_usd=100.0),
        ]
    )
    control_postgres_session.commit()
    return acme


class TestOrgExplore:
    @pytest.mark.description("Usage queries get a transaction-local timeout without relaxing shorter limits.")
    @pytest.mark.parametrize("existing_ms", [0, 500])
    def test_statement_timeout(self, acme: Org, control_postgres_session: Session, existing_ms: int) -> None:
        session = control_postgres_session
        session.exec(text(f"SET LOCAL statement_timeout = {existing_ms}"))
        timeout = text("SELECT setting::int FROM pg_settings WHERE name = 'statement_timeout'")

        response = _client.get("/org/explore/options", params={"last": 86400})

        assert response.status_code == 200
        assert 0 < session.exec(timeout).scalar_one() <= (existing_ms or 15000)
        session.rollback()
        assert session.exec(timeout).scalar_one() == 0

    @pytest.mark.description("A member who is not an organization admin is refused with 403.")
    def test_members_are_refused(self, acme: Org, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(org_explore, "is_billing_admin", AsyncMock(return_value=False))

        response = _client.get("/org/explore", params={"last": 86400})

        assert response.status_code == 403
        assert "acme" in response.json()["detail"]

    @pytest.mark.description(
        "With the console closed, only Vals AI staff reach organization usage and everyone else gets 404."
    )
    @pytest.mark.parametrize(("email", "status"), [("bob@acme.com", 404), ("ops@vals.ai", 200)])
    def test_closed_console_is_staff_only(
        self, acme: Org, monkeypatch: pytest.MonkeyPatch, email: str, status: int
    ) -> None:
        monkeypatch.setattr(config, "ORG_CONSOLE_ENABLED", False)
        identity = RequestIdentity(org=acme, user_id="U1", email=email)
        monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: identity)

        response = _client.get("/org/explore", params={"last": 86400})

        assert response.status_code == status

    @pytest.mark.description(
        "The explore view counts only the caller's organization, even when another organization is asked for, "
        "and spend is the billed price without sandboxes on the organization's own account."
    )
    def test_scopes_to_the_org_and_bills_spend(self, acme: Org) -> None:
        response = _client.get("/org/explore", params={"last": 86400, "organization": str(uuid4())})

        assert response.status_code == 200, response.text
        body = response.json()
        assert (body["totals"]["runs_started"], body["totals"]["active_organizations"]) == (2, 1)
        assert body["totals"]["spend_usd"] == pytest.approx(10.0)
        assert sum(body["current"]["spend_usd"]["search"]) == pytest.approx(9.0)
        assert sum(body["current"]["spend_usd"]["service"]) == pytest.approx(1.0)
        assert sum(body["current"]["spend_usd"]["sandboxes"]) == 0
        assert body["previous_totals"]["spend_usd"] == 0

    @pytest.mark.description("The breakdown ranks the organization's users by billed spend.")
    def test_breakdown_ranks_users_by_billed_spend(self, acme: Org) -> None:
        response = _client.get("/org/explore/breakdown", params={"last": 86400})

        rows = response.json()["rows"]
        assert [(row["key"], row["spend_usd"]) for row in rows] == [("eve@acme.com", 6.0), ("bob@acme.com", 4.0)]

    @pytest.mark.description("The breakdown cannot group by organization.")
    def test_breakdown_rejects_organizations(self, acme: Org) -> None:
        response = _client.get("/org/explore/breakdown", params={"last": 86400, "dimension": "organization"})

        assert response.status_code == 422

    @pytest.mark.description("The run list shows only the organization's runs with their billed spend.")
    def test_runs_list_only_the_org(self, acme: Org) -> None:
        body = _client.get("/org/explore/runs", params={"last": 86400}).json()

        assert body["total"] == 2
        assert [(row["user"], row["spend_usd"]) for row in body["rows"]] == [
            ("eve@acme.com", 6.0),
            ("bob@acme.com", 4.0),
        ]

    @pytest.mark.description(
        "The options list only the caller's organization, never the others with runs in the window."
    )
    def test_options_hide_other_orgs(self, acme: Org) -> None:
        body = _client.get("/org/explore/options", params={"last": 86400}).json()

        assert [option["value"] for option in body["organization"]] == [str(acme.id)]
        assert sorted(option["value"] for option in body["user"]) == ["bob@acme.com", "eve@acme.com"]

    @pytest.mark.description(
        "Runs whose model spend the Gateway cannot report are counted as pending in the explore and run responses."
    )
    def test_counts_runs_with_pending_model_spend(self, acme: Org, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(bill, "uses_gateway", lambda arguments: True)
        monkeypatch.setattr(bill, "run_sums", AsyncMock(side_effect=GatewayUnavailableError("down")))

        explore = _client.get("/org/explore", params={"last": 86400}).json()
        runs = _client.get("/org/explore/runs", params={"last": 86400}).json()

        assert explore["model_spend_pending"] == 2
        assert runs["model_spend_pending"] == 2
