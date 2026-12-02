from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlmodel import Session

import tracker.config as config_module
from tests.factories import make_benchmark
from tests.utils import TEST_ORG_ID
from tracker.database.models import BenchmarkStatus, Org, RunCost, RunProject
from tracker.database.session import get_session
from tracker.domain import SandboxResource
from tracker.repositories import cost as cost_repository
from tracker.repositories.cost import SANDBOX_COST_TYPE, SEARCH_COST_TYPE

TOKEN = "project-service-token"
STAMP = datetime(2026, 10, 20, tzinfo=UTC)
_LAST_YEAR = datetime(2025, 1, 15, tzinfo=UTC)


@pytest.fixture
def machine_client(local_app: FastAPI, monkeypatch: pytest.MonkeyPatch) -> Generator[TestClient, None, None]:
    monkeypatch.setattr(config_module, "PROJECT_SERVICE_TOKEN", TOKEN, raising=False)
    monkeypatch.setattr(config_module, "VALKYRIE_STAGE", "dev")
    with TestClient(local_app) as client:
        yield client


def _run(session: Session, costs: list[tuple[str, float, datetime | None]], org_id: UUID = TEST_ORG_ID) -> UUID:
    benchmark = make_benchmark(status=BenchmarkStatus.FINISHED, started_at=STAMP, org_id=org_id, session=session)
    benchmark.finished_at = STAMP
    for cost_type, amount, usage_end in costs:
        session.add(
            RunCost(
                benchmark_id=benchmark.id,
                cost_type=cost_type,
                source_id=str(uuid4()),
                provider="daytona",
                amount_usd=amount,
                usage_end=usage_end,
            )
        )
    session.commit()
    return benchmark.id


def _link(session: Session, run_id: UUID, *project_ids: UUID) -> None:
    for offset, project_id in enumerate(project_ids):
        session.add(
            RunProject(benchmark_id=run_id, project_id=project_id, created_at=STAMP + timedelta(minutes=offset))
        )
        session.commit()


def _one_run_costs(client: TestClient, session: Session, costs: list[tuple[str, float]]) -> float:
    project = uuid4()
    run = _run(session, [(cost_type, amount, STAMP) for cost_type, amount in costs])
    _link(session, run, project)
    response = client.get(_path(project), params={"environment": "dev"}, headers={"Authorization": f"Bearer {TOKEN}"})
    assert response.status_code == 200, response.text
    [row] = response.json()["runs"]
    assert row["run_id"] == str(run)
    return row["cost_usd"]


def _path(project_id: UUID, org_id: UUID = TEST_ORG_ID) -> str:
    return f"/project-service/orgs/{org_id}/projects/{project_id}/run-costs"


@pytest.fixture
def postgres_machine_client(
    machine_client: TestClient,
    local_app: FastAPI,
    control_postgres_session: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> TestClient:
    monkeypatch.setitem(local_app.dependency_overrides, get_session, lambda: control_postgres_session)
    return machine_client


def _seed_budget_spend(session: Session, previous: UUID, project: UUID, earlier: UUID, wrong_org: UUID) -> UUID:
    run = _run(
        session,
        [(SANDBOX_COST_TYPE, 2.0, _LAST_YEAR), (SANDBOX_COST_TYPE, 0.10, STAMP), (SEARCH_COST_TYPE, 0.70, None)],
    )
    _link(session, run, previous, project)
    session.add(
        RunCost(
            benchmark_id=run,
            cost_type="cluster_gpu",
            provider="cluster",
            amount_usd=5.0,
            usage_end=STAMP,
            reporter="benchmark-service",
        )
    )
    other_org = Org(id=uuid4(), name="batch-other-tenant")
    unrequested_org = Org(id=uuid4(), name="batch-unrequested-tenant")
    session.add_all([other_org, unrequested_org])
    session.commit()
    earlier_run = _run(session, [(SANDBOX_COST_TYPE, 1.0, _LAST_YEAR)], other_org.id)
    _link(session, earlier_run, earlier)
    other_run = _run(session, [(SANDBOX_COST_TYPE, 9.0, STAMP)], other_org.id)
    _link(session, other_run, project)
    wrong_org_run = _run(session, [(SEARCH_COST_TYPE, 7.0, STAMP)], unrequested_org.id)
    _link(session, wrong_org_run, wrong_org)
    return other_org.id


@pytest.mark.description("The project service reads sandbox and search spend for batches of project budgets.")
class TestBudgetSpend:
    _entry = f"{UUID(int=1)},{TEST_ORG_ID},{STAMP.isoformat()}"
    _too_many_projects = [f"{UUID(int=i)},{TEST_ORG_ID},{STAMP.isoformat()}" for i in range(101)]

    @pytest.mark.description(
        "Budget spend rejects requests it cannot serve.\n"
        "\n"
        "Test cases:\n"
        "- Oversized, duplicate or invalid project entries yield 422.\n"
        "- A request for a different stage yields 409."
    )
    @pytest.mark.parametrize(
        ("environment", "entries", "status"),
        [
            pytest.param("dev", _too_many_projects, 422, id="over-100-projects"),
            pytest.param("dev", [_entry, _entry], 422, id="duplicate-project"),
            pytest.param("dev", [f"{UUID(int=1)},{TEST_ORG_ID},20261020"], 422, id="numeric-since"),
            pytest.param("prod", [_entry], 409, id="wrong-environment"),
        ],
    )
    def test_budget_spend_rejects_invalid_requests(
        self, machine_client: TestClient, environment: str, entries: list[str], status: int
    ) -> None:
        response = machine_client.get(
            "/project-service/budget-spend",
            headers={"Authorization": f"Bearer {TOKEN}"},
            params={"environment": environment, "p": entries},
        )

        assert response.status_code == status, response.text

    @pytest.mark.description("An empty budget spend batch returns an empty result.")
    def test_budget_spend_empty_batch(self, postgres_machine_client: TestClient) -> None:
        response = postgres_machine_client.get(
            "/project-service/budget-spend", headers={"Authorization": f"Bearer {TOKEN}"}, params={"environment": "dev"}
        )

        assert response.status_code == 200, response.text
        assert response.json() == {}

    @pytest.mark.description(
        "Budget spend uses each project's cutoff and org and counts runs only for their newest project. "
        "Spend without a usage end uses the run time. Projects without matching spend return zero."
    )
    def test_budget_spend_totals(self, postgres_machine_client: TestClient, control_postgres_session: Session) -> None:
        previous, project, earlier, unknown, wrong_org = (uuid4() for _ in range(5))
        other_org_id = _seed_budget_spend(control_postgres_session, previous, project, earlier, wrong_org)
        entries = [
            f"{previous},{TEST_ORG_ID},{_LAST_YEAR.isoformat()}",
            f"{project},{TEST_ORG_ID},{STAMP.isoformat()}",
            f"{earlier},{other_org_id},{_LAST_YEAR.isoformat()}",
            f"{unknown},{TEST_ORG_ID},{STAMP.isoformat()}",
            f"{wrong_org},{TEST_ORG_ID},{STAMP.isoformat()}",
        ]

        response = postgres_machine_client.get(
            "/project-service/budget-spend",
            headers={"Authorization": f"Bearer {TOKEN}"},
            params={"environment": "dev", "p": entries},
        )

        assert response.status_code == 200, response.text

        assert response.json() == {
            str(previous): "0",
            str(project): "0.8",
            str(earlier): "1",
            str(unknown): "0",
            str(wrong_org): "0",
        }

    @pytest.mark.description("Budget spend returns exact decimal strings without exponents.")
    @pytest.mark.parametrize(
        ("charges", "expected"),
        [
            pytest.param([1e-10], "0.0000000001", id="small-subtotal"),
            pytest.param([0.12345678901234566], "0.12345678901234566", id="stored-float-precision"),
        ],
    )
    def test_budget_spend_plain_decimal(
        self,
        postgres_machine_client: TestClient,
        control_postgres_session: Session,
        charges: list[float],
        expected: str,
    ) -> None:
        project = uuid4()
        run = _run(control_postgres_session, [(SANDBOX_COST_TYPE, amount, STAMP) for amount in charges])
        _link(control_postgres_session, run, project)

        response = postgres_machine_client.get(
            "/project-service/budget-spend",
            headers={"Authorization": f"Bearer {TOKEN}"},
            params={"environment": "dev", "p": f"{project},{TEST_ORG_ID},{STAMP.isoformat()}"},
        )

        assert response.status_code == 200, response.text
        assert response.json() == {str(project): expected}


@pytest.mark.description("Each run's project-total dollars for the project service, by its newest project link.")
class TestProjectRunCosts:
    @pytest.mark.description(
        "The project service reads a project's runs and their all-time sandbox and search dollars.\n"
        "\n"
        "Test cases:\n"
        "- A run whose newest link is the project sums its sandbox ($1.00 + $0.50 from last year) and search ($4.00).\n"
        "- A run linked to the project before it moved to another project is left out.\n"
        "- A linked run with no cost is listed at $0.\n"
        "- Another org's run linked to the same project id is left out.\n"
        "- The response echoes the org, project and environment it answers for."
    )
    def test_lists_newest_link_runs_with_their_dollars(
        self, machine_client: TestClient, database_session: Session
    ) -> None:
        router, blog = uuid4(), uuid4()
        kept = _run(
            database_session,
            [(SANDBOX_COST_TYPE, 1.0, STAMP), (SANDBOX_COST_TYPE, 0.5, _LAST_YEAR), (SEARCH_COST_TYPE, 4.0, STAMP)],
        )
        _link(database_session, kept, blog, router)
        moved = _run(database_session, [(SANDBOX_COST_TYPE, 7.0, STAMP)])
        _link(database_session, moved, router, blog)
        idle = _run(database_session, [])
        _link(database_session, idle, router)
        other_org = Org(id=uuid4(), name="other-tenant")
        database_session.add(other_org)
        database_session.commit()
        foreign = _run(database_session, [(SANDBOX_COST_TYPE, 9.0, STAMP)], org_id=other_org.id)
        _link(database_session, foreign, router)

        response = machine_client.get(
            _path(router), params={"environment": "dev"}, headers={"Authorization": f"Bearer {TOKEN}"}
        )

        assert response.status_code == 200, response.text
        body = response.json()
        assert body["org_id"] == str(TEST_ORG_ID)
        assert body["project_id"] == str(router)
        assert body["environment"] == "dev"
        assert sorted(body["runs"], key=lambda row: row["run_id"]) == sorted(
            [
                {"run_id": str(kept), "cost_usd": 5.5, "by_type": {"sandbox": 1.5, "search": 4.0}},
                {"run_id": str(idle), "cost_usd": 0.0, "by_type": {}},
            ],
            key=lambda row: row["run_id"],
        )

    @pytest.mark.description("Each cost type in the project total counts toward it.")
    @pytest.mark.parametrize("cost_type", ["sandbox", "search"])
    def test_a_listed_cost_type_counts(
        self, cost_type: str, machine_client: TestClient, database_session: Session
    ) -> None:
        assert _one_run_costs(machine_client, database_session, [(cost_type, 2.0)]) == 2.0

    @pytest.mark.description("A cost type nobody has classified yet stays out of the project total.")
    def test_an_unlisted_cost_type_stays_out(self, machine_client: TestClient, database_session: Session) -> None:
        assert _one_run_costs(machine_client, database_session, [(SANDBOX_COST_TYPE, 1.0), ("made_up", 8.0)]) == 1.0

    @pytest.mark.description(
        "A run holding an old sandbox line and four per-resource sandbox lines counts all five under the `sandbox` key."
    )
    def test_old_and_split_sandbox_lines_both_count(
        self, machine_client: TestClient, database_session: Session
    ) -> None:
        project = uuid4()
        run = _run(database_session, [(SANDBOX_COST_TYPE, 1.0, STAMP)])
        database_session.add_all(
            [
                RunCost(
                    benchmark_id=run,
                    cost_type=SANDBOX_COST_TYPE,
                    resource=resource.value,
                    source_id="sb-1:2026-10-20T00:00:00+00:00",
                    provider="daytona",
                    amount_usd=0.25,
                    usage_end=STAMP,
                )
                for resource in SandboxResource
            ]
        )
        database_session.commit()
        _link(database_session, run, project)

        response = machine_client.get(
            _path(project), params={"environment": "dev"}, headers={"Authorization": f"Bearer {TOKEN}"}
        )

        [row] = response.json()["runs"]
        assert (row["cost_usd"], row["by_type"]) == (2.0, {"sandbox": 2.0})

    @pytest.mark.description("Every cost type Tracker names is counted in the project total.")
    def test_every_cost_type_is_classified(self) -> None:
        named = {value for name, value in vars(cost_repository).items() if name.endswith("_COST_TYPE")}

        assert named == set(cost_repository.PROJECT_COST_TYPES)

    @pytest.mark.description("A project with no linked runs answers with an empty list, not 404.")
    def test_a_project_without_runs_has_no_rows(self, machine_client: TestClient) -> None:
        response = machine_client.get(
            _path(uuid4()), params={"environment": "dev"}, headers={"Authorization": f"Bearer {TOKEN}"}
        )

        assert response.status_code == 200, response.text
        assert response.json()["runs"] == []

    @pytest.mark.description("Only the project service token is accepted.")
    @pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}, {"X-Api-Key": "fake"}])
    def test_other_callers_get_401(self, machine_client: TestClient, headers: dict[str, str]) -> None:
        response = machine_client.get(_path(uuid4()), params={"environment": "dev"}, headers=headers)

        assert response.status_code == 401

    @pytest.mark.description("A valid org access key is refused too.")
    @pytest.mark.usefixtures("access_key_auth")
    def test_a_valid_org_key_gets_401(self, machine_client: TestClient) -> None:
        response = machine_client.get(_path(uuid4()), params={"environment": "dev"}, headers={"X-Api-Key": "K_caller"})

        assert response.status_code == 401

    @pytest.mark.description(
        "A request for another environment's costs is refused instead of answered with this one's."
    )
    def test_another_environment_gets_409(self, machine_client: TestClient) -> None:
        response = machine_client.get(
            _path(uuid4()), params={"environment": "prod"}, headers={"Authorization": f"Bearer {TOKEN}"}
        )

        assert response.status_code == 409


@pytest.mark.description("Which run IDs are linked to any project, for counting key spend outside tagged runs.")
class TestLinkedRuns:
    @pytest.mark.description(
        "Only the org's runs with a project link come back.\n"
        "\n"
        "Test cases:\n"
        "- A run linked to a project, even one it later moved from, is listed.\n"
        "- A run with no project link is left out.\n"
        "- Another org's linked run is left out.\n"
        "- A random 8-hex run ID from a call without a run is left out."
    )
    @pytest.mark.parametrize("method", ["GET", "POST"])
    def test_lists_linked_runs_only(self, machine_client: TestClient, database_session: Session, method: str) -> None:
        linked, moved, loose = (_run(database_session, []) for _ in range(3))
        _link(database_session, linked, uuid4())
        _link(database_session, moved, uuid4(), uuid4())
        other_org = Org(id=uuid4(), name="other-linked")
        database_session.add(other_org)
        database_session.commit()
        foreign = _run(database_session, [], org_id=other_org.id)
        _link(database_session, foreign, uuid4())

        ids = {"run_ids": [str(linked), str(moved), str(loose), str(foreign), "a1b2c3d4"]}
        response = machine_client.request(
            method,
            f"/project-service/orgs/{TEST_ORG_ID}/linked-runs",
            params=ids if method == "GET" else None,
            json=ids if method == "POST" else None,
            headers={"Authorization": f"Bearer {TOKEN}"},
        )

        assert response.status_code == 200, response.text
        assert response.json() == {"org_id": str(TEST_ORG_ID), "run_ids": sorted([str(linked), str(moved)])}

    @pytest.mark.description("A linked-run GET rejects a batch above 128 IDs.")
    def test_rejects_oversize_query(self, machine_client: TestClient) -> None:
        response = machine_client.get(
            f"/project-service/orgs/{TEST_ORG_ID}/linked-runs",
            params={"run_ids": [str(UUID(int=1))] * 129},
            headers={"Authorization": f"Bearer {TOKEN}"},
        )
        assert response.status_code == 422

    @pytest.mark.description("Only the project service token is accepted.")
    @pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}, {"X-Api-Key": "fake"}])
    def test_other_callers_get_401(self, machine_client: TestClient, headers: dict[str, str]) -> None:
        response = machine_client.get(
            f"/project-service/orgs/{TEST_ORG_ID}/linked-runs", params={"run_ids": str(UUID(int=1))}, headers=headers
        )

        assert response.status_code == 401

    @pytest.mark.description("A valid org access key is refused too.")
    @pytest.mark.usefixtures("access_key_auth")
    def test_a_valid_org_key_gets_401(self, machine_client: TestClient) -> None:
        response = machine_client.get(
            f"/project-service/orgs/{TEST_ORG_ID}/linked-runs",
            params={"run_ids": str(UUID(int=1))},
            headers={"X-Api-Key": "K_caller"},
        )

        assert response.status_code == 401
