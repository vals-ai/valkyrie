from collections.abc import Generator, Iterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlmodel import Session, col, func, select

import tracker.config as config_module
from tests.factories import make_benchmark, make_error_result, make_task
from tests.project_service import MockProjectRoutes
from tests.utils import TEST_ORG_ID
from tracker.database.models import (
    Benchmark,
    BenchmarkStatus,
    Org,
    OrgProviderSecret,
    Project,
    RunCost,
    RunGroup,
    RunProject,
    SandboxUnmatchedUsage,
    Task,
    TaskStatus,
)
from tracker.database.session import get_session
from tracker.domain import FailureCategory, SandboxResource, SpendType
from tracker.repositories import cost as cost_repository
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.cost import SANDBOX_COST_TYPE, SEARCH_COST_TYPE, CostRepository
from tracker.secret_access import tenant_secret_prefix
from tracker.services.wallet import price

TOKEN = "project-service-token"
USAGE_TOKEN = "usage-feed-token"
_AUTH = {"Authorization": f"Bearer {TOKEN}"}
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
    benchmark.finished_at = benchmark.updated_at = STAMP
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


@pytest.mark.description(
    "Every run's current project, group, benchmark, agent, and starter, paged by when its project last changed.\n"
    "\n"
    "Test cases:\n"
    "- A run moved to another project appears once, under its newest project and link time.\n"
    "- A run with a group carries its `group_id`, benchmark, agent, and starter.\n"
    "- Runs with the same `updated_at` are ordered by run ID, and `next` resumes after the last row.\n"
    "- A link made in the last five minutes waits for the next poll.\n"
    "- An empty page hands back the cursor it was given."
)
def test_run_projects_pages_by_project_change(machine_client: TestClient, database_session: Session) -> None:
    first, second = uuid4(), uuid4()
    group = RunGroup(org_id=TEST_ORG_ID, project_id=first, name="sweep")
    database_session.add(group)
    database_session.commit()
    untagged = make_benchmark(
        status=BenchmarkStatus.FINISHED,
        started_at=STAMP,
        started_by_email="alice@vals.ai",
        session=database_session,
    )
    untagged.finished_at = untagged.updated_at = STAMP
    untagged.group_id = group.id
    tagged = _run(database_session, [])
    other = _run(database_session, [])
    _link(database_session, tagged, first)
    _link(database_session, other, first)
    moved = _run(database_session, [])
    _link(database_session, moved, first, second)
    fresh = _run(database_session, [])
    database_session.add(RunProject(benchmark_id=fresh, project_id=first))
    database_session.commit()

    page = machine_client.get("/project-service/run-projects", params={"limit": 3}, headers=_AUTH).json()
    rest = machine_client.get("/project-service/run-projects", params={"after": page["next"]}, headers=_AUTH).json()
    done = machine_client.get("/project-service/run-projects", params={"after": rest["next"]}, headers=_AUTH).json()

    stamp = STAMP.isoformat().replace("+00:00", "Z")
    rows = {row["run_id"]: row for row in page["runs"] + rest["runs"]}
    assert list(rows) == [str(run) for run in sorted([untagged.id, tagged, other])] + [str(moved)]
    assert rows[str(untagged.id)] == {
        "run_id": str(untagged.id),
        "project_id": None,
        "group_id": str(group.id),
        "benchmark": untagged.name,
        "agent": untagged.agent_name,
        "member": "alice@vals.ai",
        "updated_at": stamp,
        "started_at": stamp,
        "finished_at": stamp,
    }
    assert (rows[str(tagged)]["project_id"], rows[str(other)]["project_id"]) == (str(first), str(first))
    assert (rows[str(moved)]["project_id"], rows[str(moved)]["updated_at"]) == (
        str(second),
        (STAMP + timedelta(minutes=1)).isoformat().replace("+00:00", "Z"),
    )
    assert done == {"runs": [], "next": rest["next"]}

    untagged.finished_at = untagged.updated_at = STAMP + timedelta(minutes=2)
    database_session.add(untagged)
    database_session.commit()
    after_finish = machine_client.get(
        "/project-service/run-projects", params={"after": rest["next"]}, headers=_AUTH
    ).json()
    assert [(row["run_id"], row["finished_at"]) for row in after_finish["runs"]] == [
        (str(untagged.id), (STAMP + timedelta(minutes=2)).isoformat().replace("+00:00", "Z"))
    ]


@pytest.mark.description(
    "Each changed run's counted costs page by newest cost update and skip fresh rows.\n"
    "\n"
    "Test cases:\n"
    "- Counted sandbox, search, and reported rows appear under their run with `placed_at` fallback.\n"
    "- Uncounted cost types stay out of the feed.\n"
    "- Runs updated in the last five minutes wait for the next poll.\n"
    "- Pagination resumes cleanly after `next` and an empty page echoes the cursor."
)
def test_run_costs_pages_by_run_update(machine_client: TestClient, database_session: Session) -> None:
    first_run = make_benchmark(status=BenchmarkStatus.FINISHED, started_at=STAMP, session=database_session)
    first_run.finished_at = STAMP + timedelta(minutes=5)
    second_run = make_benchmark(status=BenchmarkStatus.FINISHED, started_at=STAMP, session=database_session)
    second_run.finished_at = STAMP + timedelta(minutes=10)
    fresh_run = make_benchmark(status=BenchmarkStatus.FINISHED, started_at=STAMP, session=database_session)
    database_session.add_all(
        [
            RunCost(
                benchmark_id=first_run.id,
                cost_type=SANDBOX_COST_TYPE,
                source_id="sb-1",
                provider="daytona",
                resource="cpu",
                amount_usd=1.25,
                quantity=100.0,
                unit="vcpu_second",
                usage_end=STAMP + timedelta(minutes=2),
                updated_at=STAMP + timedelta(minutes=1),
            ),
            RunCost(
                benchmark_id=first_run.id,
                cost_type="unclassified",
                source_id="ign-1",
                provider="other",
                amount_usd=9.0,
                updated_at=STAMP + timedelta(minutes=1),
            ),
            RunCost(
                benchmark_id=first_run.id,
                cost_type=SEARCH_COST_TYPE,
                source_id="srch-fresh-on-busy-run",
                provider="tavily",
                amount_usd=7.0,
                usage_end=STAMP + timedelta(minutes=3),
                updated_at=datetime.now(UTC),
            ),
            RunCost(
                benchmark_id=second_run.id,
                cost_type=SEARCH_COST_TYPE,
                source_id="srch-1",
                provider="tavily",
                amount_usd=0.5,
                usage_end=None,
                updated_at=STAMP + timedelta(minutes=2),
            ),
            RunCost(
                benchmark_id=fresh_run.id,
                cost_type=SANDBOX_COST_TYPE,
                source_id="sb-fresh",
                provider="daytona",
                amount_usd=3.0,
                usage_end=STAMP,
                updated_at=datetime.now(UTC),
            ),
        ]
    )
    database_session.commit()

    page = machine_client.get("/project-service/run-costs", params={"limit": 1}, headers=_AUTH).json()
    rest = machine_client.get("/project-service/run-costs", params={"after": page["next"]}, headers=_AUTH).json()
    done = machine_client.get("/project-service/run-costs", params={"after": rest["next"]}, headers=_AUTH).json()

    assert [entry["run_id"] for entry in page["runs"]] == [str(first_run.id)]
    first_costs = {cost["provider"]: cost for cost in page["runs"][0]["costs"]}
    assert {provider: cost["amount_usd"] for provider, cost in first_costs.items()} == {
        "daytona": 1.25,
        "tavily": 7.0,
    }
    assert first_costs["daytona"]["placed_at"] == (STAMP + timedelta(minutes=2)).isoformat().replace("+00:00", "Z")
    assert [entry["run_id"] for entry in rest["runs"]] == [str(second_run.id)]
    assert rest["runs"][0]["costs"][0]["placed_at"] == (STAMP + timedelta(minutes=10)).isoformat().replace(
        "+00:00", "Z"
    )
    assert done == {"runs": [], "next": rest["next"]}


def _iso(moment: datetime) -> str:
    return moment.isoformat().replace("+00:00", "Z")


@pytest.fixture
def sandbox_markup(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(config_module, "AWS_SHARED_SECRET_TENANTS", "default")
    monkeypatch.setattr(config_module, "BILLING_MARKUP_PERCENT", '{"sandboxes": 20}')
    price.markup.cache_clear()
    yield
    price.markup.cache_clear()


@pytest.mark.usefixtures("sandbox_markup")
@pytest.mark.description(
    "Each run cost carries the customer charge for it next to its raw cost.\n"
    "\n"
    "Test cases:\n"
    "- A $10 sandbox row bills $12 with markup and a $1 search row bills at cost.\n"
    "- A $4 sandbox row from an attempt lost to infrastructure bills $0.\n"
    "- A $5 sandbox row on the org's own provider account bills $0.\n"
    "- A reported cost with an unreadable timestamp and an unfamiliar attempt ID still bills at cost."
)
def test_run_costs_carry_billed_usd(postgres_machine_client: TestClient, control_postgres_session: Session) -> None:
    session = control_postgres_session
    billed_run = make_benchmark(status=BenchmarkStatus.FINISHED, started_at=STAMP, session=session)
    billed_run.finished_at = STAMP + timedelta(hours=1)
    task = make_task(billed_run, "task-1", started_at=STAMP)
    own_run = make_benchmark(status=BenchmarkStatus.FINISHED, started_at=STAMP)
    own_run.arguments = own_run.arguments.model_copy(
        update={"sandbox_provider_secret_name": f"{tenant_secret_prefix(TEST_ORG_ID)}daytona"}
    )
    own_run.finished_at = STAMP + timedelta(hours=1)
    session.add_all([task, own_run])
    session.commit()
    lost, kept = _attempt(task.id, STAMP), _attempt(task.id, STAMP + timedelta(minutes=30))
    session.add(
        make_error_result(task, "sandbox died", STAMP + timedelta(minutes=10), category=FailureCategory.INFRASTRUCTURE)
    )
    for run, cost_type, amount, attempt_id in [
        (billed_run, SANDBOX_COST_TYPE, 4.0, lost),
        (billed_run, SANDBOX_COST_TYPE, 10.0, kept),
        (billed_run, SEARCH_COST_TYPE, 1.0, kept),
        (own_run, SANDBOX_COST_TYPE, 5.0, None),
    ]:
        session.add(
            RunCost(
                benchmark_id=run.id,
                cost_type=cost_type,
                source_id=str(uuid4()),
                provider="daytona",
                amount_usd=amount,
                attempt_id=attempt_id,
                updated_at=STAMP + timedelta(hours=1),
            )
        )
    session.add(
        RunCost(
            benchmark_id=billed_run.id,
            cost_type="cluster_gpu",
            source_id="nodes",
            provider="coreweave",
            reporter="custom:https://bench.example",
            amount_usd=2.0,
            attempt_id=f"{task.id.hex}-unknown",
            usage_end=datetime.fromisoformat("9999-12-31T23:59:59-12:00"),
            updated_at=STAMP + timedelta(hours=1),
        )
    )
    session.commit()

    response = postgres_machine_client.get("/project-service/run-costs", headers=_AUTH)

    assert response.status_code == 200, response.text
    billed = {
        (entry["run_id"], cost["amount_usd"]): cost["billed_usd"]
        for entry in response.json()["runs"]
        for cost in entry["costs"]
    }
    assert billed == {
        (str(billed_run.id), 2.0): 2.0,
        (str(billed_run.id), 4.0): 0.0,
        (str(billed_run.id), 10.0): 12.0,
        (str(billed_run.id), 1.0): 1.0,
        (str(own_run.id), 5.0): 0.0,
    }


def _attempt(task_row_id: UUID, started_at: datetime) -> str:
    return f"{task_row_id.hex}-{int(started_at.timestamp() * 1_000_000):x}"


@pytest.mark.description(
    "Every run's analytics facts page by `updated_at` with the Admin explorer's dimensions.\n"
    "\n"
    "Test cases:\n"
    "- A run carries its org, newest project, lowercased starter, agent, model, shown dataset, status and task count.\n"
    "- Runs page in `updated_at` order, and `next` resumes after the last row.\n"
    "- A run started in the last five minutes waits for the next poll.\n"
    "- An empty page hands back the cursor it was given."
)
def test_run_facts_pages_runs(postgres_machine_client: TestClient, control_postgres_session: Session) -> None:
    session = control_postgres_session
    project = uuid4()
    run = make_benchmark(
        "terminal-bench",
        status=BenchmarkStatus.FINISHED,
        started_at=STAMP,
        started_by_email="Alice@Vals.ai",
        agent_name="coder",
        model="acme/model-a",
        dataset="hard",
        session=session,
    )
    run.finished_at = run.updated_at = STAMP + timedelta(minutes=10)
    session.add_all([make_task(run, "task-1", started_at=STAMP), make_task(run, "task-2", started_at=STAMP)])
    session.commit()
    _link(session, run.id, project)
    idle = make_benchmark(started_at=STAMP, session=session)
    make_benchmark(started_at=datetime.now(UTC), session=session)

    page = postgres_machine_client.get("/project-service/run-facts", params={"limit": 1}, headers=_AUTH).json()
    rest = postgres_machine_client.get(
        "/project-service/run-facts", params={"after": page["next"]}, headers=_AUTH
    ).json()
    done = postgres_machine_client.get(
        "/project-service/run-facts", params={"after": rest["next"]}, headers=_AUTH
    ).json()

    session.refresh(run)
    assert [(row["run_id"], row["tasks_total"], row["member"]) for row in page["runs"]] == [(str(idle.id), 0, None)]
    assert rest["runs"] == [
        {
            "run_id": str(run.id),
            "org_id": str(TEST_ORG_ID),
            "project_id": str(project),
            "member": "alice@vals.ai",
            "agent": "coder",
            "model": "acme/model-a",
            "dataset": run.shown_dataset,
            "status": "FINISHED",
            "started_at": _iso(STAMP),
            "finished_at": _iso(STAMP + timedelta(minutes=10)),
            "updated_at": _iso(STAMP + timedelta(minutes=10)),
            "tasks_total": 2,
        }
    ]
    assert run.shown_dataset == "hard"
    assert done == {"runs": [], "next": rest["next"]}


@pytest.mark.description(
    "Every task's latest attempt pages by `updated_at` with its failed attempts by cause and turnaround.\n"
    "\n"
    "Test cases:\n"
    "- A finished task after one infrastructure retry has two attempts and the explorer's turnaround seconds.\n"
    "- A failed task's cause is its last failed attempt's category, and every cause is counted.\n"
    "- A failed attempt with no category counts as `uncategorized`.\n"
    "- A task queued in the last five minutes waits, and an empty page echoes its cursor."
)
def test_task_facts_pages_tasks(postgres_machine_client: TestClient, control_postgres_session: Session) -> None:
    session = control_postgres_session
    run = make_benchmark(status=BenchmarkStatus.FINISHED, started_at=STAMP, session=session)
    queued = make_task(run, "queued", started_at=STAMP)
    finished = make_task(run, "finished", status=TaskStatus.FINISHED, started_at=STAMP + timedelta(seconds=30))
    failed = make_task(run, "failed", status=TaskStatus.ERROR, started_at=STAMP + timedelta(minutes=1))
    session.add_all([queued, finished, failed, make_task(run, "fresh", started_at=datetime.now(UTC))])
    session.commit()
    queued.phase_started_at = STAMP
    for task, finished_at in [
        (finished, STAMP + timedelta(seconds=120, microseconds=250)),
        (failed, STAMP + timedelta(minutes=3)),
    ]:
        task.phase_started_at = task.finished_at = finished_at
    session.commit()
    infrastructure = FailureCategory.INFRASTRUCTURE
    session.add_all(
        [
            make_error_result(queued, "lost", STAMP + timedelta(seconds=5), retry_scheduled=True),
            make_error_result(finished, "died", STAMP + timedelta(seconds=20), category=infrastructure),
            make_error_result(failed, "died", STAMP + timedelta(seconds=50), category=infrastructure),
            make_error_result(failed, "quit", STAMP + timedelta(minutes=3), category=FailureCategory.AGENT),
        ]
    )
    session.commit()

    page = postgres_machine_client.get("/project-service/task-facts", params={"limit": 2}, headers=_AUTH).json()
    rest = postgres_machine_client.get(
        "/project-service/task-facts", params={"after": page["next"]}, headers=_AUTH
    ).json()
    done = postgres_machine_client.get(
        "/project-service/task-facts", params={"after": rest["next"]}, headers=_AUTH
    ).json()

    explorer_seconds = session.exec(
        select(func.extract("epoch", col(Task.finished_at) - col(Task.started_at))).where(col(Task.id) == finished.id)
    ).one()
    rows = {row["task_id"]: row for row in page["tasks"] + rest["tasks"]}
    assert list(rows) == [str(queued.id), str(finished.id), str(failed.id)]
    assert rows[str(finished.id)] == {
        "task_id": str(finished.id),
        "run_id": str(run.id),
        "org_id": str(TEST_ORG_ID),
        "status": "FINISHED",
        "failure_cause": "infrastructure",
        "failed_attempts_by_cause": {"infrastructure": 1},
        "attempts": 2,
        "failed_attempts": 1,
        "queued_at": _iso(STAMP + timedelta(seconds=30)),
        "started_at": _iso(STAMP + timedelta(seconds=30)),
        "finished_at": _iso(STAMP + timedelta(seconds=120, microseconds=250)),
        "turnaround_seconds": 90.00025,
        "updated_at": _iso(STAMP + timedelta(seconds=120, microseconds=250)),
    }
    assert float(explorer_seconds) == rows[str(finished.id)]["turnaround_seconds"]
    assert {
        key: rows[str(failed.id)][key]
        for key in ("failure_cause", "failed_attempts_by_cause", "attempts", "failed_attempts", "turnaround_seconds")
    } == {
        "failure_cause": "agent",
        "failed_attempts_by_cause": {"infrastructure": 1, "agent": 1},
        "attempts": 2,
        "failed_attempts": 2,
        "turnaround_seconds": None,
    }
    assert [rows[str(queued.id)][key] for key in ("status", "failure_cause", "attempts", "finished_at")] == [
        "PENDING",
        "uncategorized",
        2,
        None,
    ]
    assert done == {"tasks": [], "next": rest["next"]}


@pytest.mark.description(
    "Unmatched sandbox cost rows page by `updated_at`, stay attributed to Daytona, and are not duplicated."
)
def test_unmatched_sandbox_costs_pages_by_update(machine_client: TestClient, database_session: Session) -> None:
    database_session.add_all(
        [
            OrgProviderSecret(org_id=TEST_ORG_ID, provider="modal", secret_name="sec-shared"),
            OrgProviderSecret(org_id=TEST_ORG_ID, provider="daytona", secret_name="sec-shared"),
            SandboxUnmatchedUsage(
                org_id=TEST_ORG_ID,
                secret_name="sec-daytona",
                hour=STAMP,
                amount_usd=2.5,
                sandboxes=3,
                unpriced_sandboxes=0,
                updated_at=STAMP + timedelta(minutes=1),
            ),
            SandboxUnmatchedUsage(
                org_id=TEST_ORG_ID,
                secret_name="sec-shared",
                hour=STAMP + timedelta(hours=1),
                amount_usd=4.0,
                sandboxes=2,
                unpriced_sandboxes=1,
                updated_at=STAMP + timedelta(minutes=2),
            ),
            SandboxUnmatchedUsage(
                org_id=TEST_ORG_ID,
                secret_name="sec-fresh",
                hour=STAMP + timedelta(hours=2),
                amount_usd=9.0,
                sandboxes=1,
                unpriced_sandboxes=0,
                updated_at=datetime.now(UTC),
            ),
        ]
    )
    database_session.commit()

    page = machine_client.get("/project-service/unmatched-sandbox-costs", params={"limit": 1}, headers=_AUTH).json()
    rest = machine_client.get(
        "/project-service/unmatched-sandbox-costs", params={"after": page["next"]}, headers=_AUTH
    ).json()
    done = machine_client.get(
        "/project-service/unmatched-sandbox-costs", params={"after": rest["next"]}, headers=_AUTH
    ).json()

    assert [(row["secret_name"], row["provider"], row["amount_usd"]) for row in page["rows"]] == [
        ("sec-daytona", "daytona", 2.5)
    ]
    assert [(row["secret_name"], row["provider"], row["amount_usd"]) for row in rest["rows"]] == [
        ("sec-shared", "daytona", 4.0)
    ]
    assert done == {"rows": [], "next": rest["next"]}


@pytest.mark.description("Every feed route refuses a cursor it never returned with 400.")
@pytest.mark.parametrize(
    "path",
    [
        "/project-service/run-projects",
        "/project-service/run-costs",
        "/project-service/run-facts",
        "/project-service/task-facts",
        "/project-service/unmatched-sandbox-costs",
    ],
)
def test_feed_routes_reject_a_bad_cursor(machine_client: TestClient, path: str) -> None:
    response = machine_client.get(path, params={"after": "nope"}, headers=_AUTH)

    assert response.status_code == 400


@pytest.mark.description(
    "An exported task comes back in the task feed after a later failed attempt or a stop.\n"
    "\n"
    "Test cases:\n"
    "- A grading failure recorded without a phase change moves the task past the cursor.\n"
    "- A bulk stop moves the task past the cursor with its `STOPPED` status."
)
def test_task_facts_resend_failed_and_stopped_tasks(control_postgres_session: Session) -> None:
    session = control_postgres_session
    run = make_benchmark(status=BenchmarkStatus.IN_PROGRESS, started_at=STAMP, session=session)
    task = make_task(run, "graded", status=TaskStatus.EVALUATING, started_at=STAMP)
    session.add(task)
    session.commit()
    task.phase_started_at = STAMP
    session.commit()
    repository = BenchmarkRepository(session)
    later = datetime.now(UTC) + timedelta(minutes=10)
    exported = repository.task_fact_changes(None, later, 1000)
    cursor = (exported[-1].updated_at, exported[-1].task_id)
    session.add(make_error_result(task, "grader", STAMP + timedelta(minutes=1), retry_scheduled=True))
    session.commit()

    regraded = repository.task_fact_changes(cursor, later, 1000)
    repository.stop_tasks(TEST_ORG_ID, run.id, [TaskStatus.EVALUATING])
    session.commit()
    stopped = repository.task_fact_changes((regraded[-1].updated_at, task.id), later, 1000)

    assert [(fact.task_id, fact.updated_at) for fact in exported] == [(task.id, STAMP)]
    assert [(fact.task_id, fact.failed_attempt_causes) for fact in regraded] == [(task.id, ["uncategorized"])]
    assert [(fact.task_id, fact.status) for fact in stopped] == [(task.id, TaskStatus.STOPPED)]


@pytest.mark.description(
    "An exported run comes back in the run and cost feeds after a retry or a later infrastructure failure.\n"
    "\n"
    "Test cases:\n"
    "- A retried run comes back in the run facts as `IN_PROGRESS` with no finish time.\n"
    "- An infrastructure failure that waives a cost brings the run's costs back."
)
def test_feeds_resend_retried_and_waived_runs(control_postgres_session: Session) -> None:
    session = control_postgres_session
    run_id = _run(session, [(SANDBOX_COST_TYPE, 4.0, STAMP)])
    run = session.get_one(Benchmark, run_id)
    runs, costs = BenchmarkRepository(session), CostRepository(session)
    later = datetime.now(UTC) + timedelta(minutes=10)
    exported_run = runs.run_fact_changes(None, later, 1000)[-1]
    exported_cost = costs.cost_changes(None, later, 1000)[-1]
    run.status = BenchmarkStatus.IN_PROGRESS
    run.finished_at = None
    session.commit()
    retried = runs.run_fact_changes((exported_run.updated_at, exported_run.run_id), later, 1000)
    task = make_task(run, "lost", started_at=STAMP)
    session.add(task)
    session.commit()
    runs.save(make_error_result(task, "died", STAMP, category=FailureCategory.INFRASTRUCTURE))
    session.commit()

    waived = costs.cost_changes((exported_cost.updated_at, exported_cost.run_id), later, 1000)

    assert [(fact.run_id, fact.status, fact.finished_at) for fact in retried] == [
        (run_id, BenchmarkStatus.IN_PROGRESS, None)
    ]
    assert [change.run_id for change in waived] == [run_id]
    assert waived[0].updated_at > exported_cost.updated_at


@pytest.mark.usefixtures("sandbox_markup")
@pytest.mark.description("Billing markups list every pricing part's percent, with 0 for parts without a markup.")
def test_billing_markups_list_every_part(machine_client: TestClient) -> None:
    response = machine_client.get("/project-service/billing-markups", headers=_AUTH)

    assert response.status_code == 200, response.text
    assert response.json() == {
        "markup_percent": {"sandboxes": 20.0, "search": 0.0, "service": 0.0, "model_calls": 0.0, "grading": 0.0}
    }
    assert machine_client.get("/project-service/billing-markups").status_code == 401


@pytest.mark.description(
    "The project catalog lists every org's projects with archived and deleted ones included.\n"
    "\n"
    "Test cases:\n"
    "- Each project carries its org ID, handle, name, spend type and lifecycle times.\n"
    "- Opting in passes through the project service's exact budget spend or its failure.\n"
    "- A caller without the project service token gets 401."
)
def test_project_catalog_lists_every_project(machine_client: TestClient, project_service: MockProjectRoutes) -> None:
    other_org = uuid4()
    live = Project(org_id=TEST_ORG_ID, handle="router", name="Router", spend_type=SpendType.CUSTOMER, created_at=STAMP)
    archived = Project(
        org_id=other_org,
        handle="old",
        name="Old",
        spend_type=SpendType.INTERNAL,
        created_at=STAMP,
        archived_at=STAMP + timedelta(days=1),
    )
    project_service.seed(live, archived)
    project_service.rows[str(live.id)].update(limit_dollars="12.50", budget_started_at="2026-10-20T10:30:00+00:00")
    project_service.rows[str(archived.id)].update(limit_dollars=None, budget_started_at=None)
    project_service.rows[str(archived.id)]["deleted_at"] = "2026-10-22T00:00:00Z"
    project_service.catalog_spend[str(live.id)] = "12.3456789012"

    response = machine_client.get("/project-service/projects", headers=_AUTH)

    stamp = STAMP.isoformat().replace("+00:00", "Z")
    assert response.status_code == 200, response.text
    assert response.json() == {
        "projects": [
            {
                "id": str(live.id),
                "org_id": str(TEST_ORG_ID),
                "handle": "router",
                "name": "Router",
                "spend_type": "customer",
                "created_at": stamp,
                "archived_at": None,
                "deleted_at": None,
                "limit_dollars": "12.50",
                "budget_started_at": "2026-10-20T10:30:00Z",
            },
            {
                "id": str(archived.id),
                "org_id": str(other_org),
                "handle": "old",
                "name": "Old",
                "spend_type": "internal",
                "created_at": stamp,
                "archived_at": "2026-10-21T00:00:00Z",
                "deleted_at": "2026-10-22T00:00:00Z",
                "limit_dollars": None,
                "budget_started_at": None,
            },
        ]
    }
    assert machine_client.get("/project-service/projects").status_code == 401

    response = machine_client.get("/project-service/projects?include_spend=true", headers=_AUTH)

    assert response.status_code == 200, response.text
    assert response.json()["projects"][0]["spend_usd"] == "12.3456789012"
    assert "spend_usd" not in response.json()["projects"][1]

    project_service.catalog_status = 503
    failed = machine_client.get("/project-service/projects?include_spend=true", headers=_AUTH)

    assert failed.status_code == 503


@pytest.mark.description(
    "The Usage feed token reads the feed routes and is refused on the POST route and outside them."
)
@pytest.mark.parametrize(
    ("method", "path", "status"),
    [
        ("GET", "/project-service/run-projects", 200),
        ("GET", "/project-service/run-costs", 200),
        ("GET", "/project-service/run-facts", 200),
        ("GET", "/project-service/task-facts", 200),
        ("GET", "/project-service/billing-markups", 200),
        ("GET", "/project-service/unmatched-sandbox-costs", 200),
        ("GET", "/project-service/projects", 200),
        ("POST", f"/project-service/orgs/{TEST_ORG_ID}/linked-runs", 401),
        ("GET", "/benchmarks/status", 401),
    ],
)
def test_usage_feed_token_reads_only_the_feeds(
    machine_client: TestClient, monkeypatch: pytest.MonkeyPatch, method: str, path: str, status: int
) -> None:
    monkeypatch.setattr(config_module, "USAGE_FEED_TOKEN", USAGE_TOKEN)
    response = machine_client.request(
        method,
        path,
        json={"run_ids": []} if method == "POST" else None,
        headers={"Authorization": f"Bearer {USAGE_TOKEN}"},
    )

    assert response.status_code == status, response.text
