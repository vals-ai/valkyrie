import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
import httpx
from benchmark_service.client import BenchmarkServiceClient
from benchmark_service.schemas import VerifyTaskIdsResponse
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlmodel import Session, col, select

from executor_protocol import SUPPORTED_PROTOCOL_VERSION
import main as main_module
from main import app
from tests.project_service import MockProjectRoutes
from tests.utils import TEST_ORG_ID
import tracker.auth.descope as auth_descope
import tracker.auth.identity as auth_identity
from tracker.api.projects import reject_archived_project
from tracker.auth.identity import RequestIdentity, get_current_org, get_current_runner, get_current_starter
from tracker.aws.secrets import SecretsManagerStore
from tracker.clients.projects import ProjectServiceClient, UnavailableAwareTransport
from tracker.config import DESCOPE_ORG_ADMIN_ROLE, PLATFORM_ADMIN_PERMISSION
from tracker.exceptions import ProjectNameTakenError, SecretNotFoundError
import tracker.repositories.project as project_repository
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.executor_release import ExecutorReleaseRepository
from tracker.repositories import project as project_repository_module
from tracker.repositories.project import ProjectRepository
from tracker.database.models import (
    Benchmark,
    BenchmarkStatus,
    ExecutorAdmission,
    ExecutorRelease,
    ExecutorReleaseStatus,
    Org,
    Project,
    RunProject,
    SpendType,
    Task,
)
from tracker.types import AWSBenchmarkArguments, AgentContractRequest, RunExecutionRequest, StartBenchmarkRequest

pytestmark = pytest.mark.usefixtures("mapped_providers")

client = TestClient(app)

_CUSTOMER_PROJECT = {
    "handle": "google-report-xyz",
    "name": "Google Report XYZ",
    "spend_type": "customer",
    "subcategory": "report",
    "customer": "google",
    "extra_tags": {"engagement": "q4"},
}


class GatewayAPI:
    def __init__(self) -> None:
        self.request_id = uuid4()
        self.key_id = uuid4()
        self.status = "approved"
        self.requests: list[dict[str, Any]] = []
        self.collections: list[dict[str, Any]] = []
        self.paths: list[str] = []
        self.unpublished_checks = 0
        self.registry_unreachable = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.paths.append(path)
        if path == "/registry":
            assert request.headers["authorization"] == "Bearer project-gateway-key"
            if self.registry_unreachable:
                raise httpx.ConnectTimeout("registry timed out", request=request)
            if self.unpublished_checks:
                self.unpublished_checks -= 1
                return httpx.Response(401, json={"detail": "Invalid managed key"})
            return httpx.Response(200, json={"models": {}})
        assert request.headers["authorization"] == "Bearer machine-test-key"
        if path == "/admin/managed-auth/machine/requests":
            assert request.method == "POST"
            self.requests.append(json.loads(request.content))
            return httpx.Response(200, json={"id": str(self.request_id), "status": "pending"})
        if path == f"/admin/managed-auth/machine/requests/{self.request_id}":
            assert request.method == "GET"
            return httpx.Response(
                200,
                json={"id": str(self.request_id), "status": self.status, "key_id": str(self.key_id)},
            )
        if path == f"/admin/managed-auth/machine/keys/{self.key_id}":
            assert request.method == "GET"
            status = "active" if self.collections else "pending_collection"
            return httpx.Response(200, json={"id": str(self.key_id), "revision": 3, "status": status})
        if path == f"/admin/managed-auth/machine/keys/{self.key_id}/collect":
            assert request.method == "POST"
            self.collections.append(json.loads(request.content))
            return httpx.Response(200, json={"secret": "project-gateway-key"})
        raise AssertionError(f"Unexpected Gateway request: {request.method} {path}")


class ProjectServiceAPI:
    def __init__(self, gateway: GatewayAPI) -> None:
        self.gateway = gateway
        self.mints: list[str] = []
        self.hand_overs: list[dict[str, Any]] = []
        self.held = False
        self.failures = {"POST": 0, "PUT": 0}
        self.refuse_hand_over = False
        self.rows: dict[str, dict[str, Any]] = {}

    def handle(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer project-service-token"
        path = request.url.path
        if self.failures[request.method]:
            self.failures[request.method] -= 1
            raise httpx.ConnectError("project service down")
        if request.method == "POST" and path.endswith("/gateway-key"):
            self.mints.append(path)
            if self.gateway.status != "approved":
                return httpx.Response(409, json={"detail": f"Gateway key request is {self.gateway.status}"})
            if self.held:
                return httpx.Response(409, json={"detail": "Gateway key was collected elsewhere"})
            if path.split("/")[-2] in self.rows:
                self.rows[path.split("/")[-2]]["gateway_key_id"] = str(self.gateway.key_id)
            return httpx.Response(200, json={"gateway_key_id": str(self.gateway.key_id)})
        if request.method == "POST" and path.endswith("/gateway-key-id"):
            key_id = json.loads(request.content)["gateway_key_id"]
            self.rows[path.split("/")[-2]]["gateway_key_id"] = key_id
            return httpx.Response(200, json={"gateway_key_id": key_id})
        if request.method == "PUT" and path.endswith("/gateway-key/secret"):
            if self.refuse_hand_over:
                return httpx.Response(409, json={"detail": "Secret is not for the project's Gateway key"})
            self.hand_overs.append(json.loads(request.content))
            self.held = False
            return httpx.Response(204)
        raise AssertionError(f"Unexpected project service request: {request.method} {path}")


@pytest.fixture(autouse=True)
def project_service_api(
    request: pytest.FixtureRequest, monkeypatch: MonkeyPatch, gateway_api: GatewayAPI
) -> ProjectServiceAPI:
    from tracker.services.gateway import keys

    service = ProjectServiceAPI(gateway_api)
    if "project_service" in request.fixturenames:
        service.rows = cast(MockProjectRoutes, request.getfixturevalue("project_service")).rows
    tenant = f"valkyrie/tenants/{TEST_ORG_ID}/"
    secrets = {
        f"{tenant}projects/gateway-keys/{gateway_api.key_id}": "project-gateway-key",
        f"{tenant}model-gateway-{gateway_api.key_id}": "mgwk_held",
    }

    async def read_secret(_self: SecretsManagerStore, name: str) -> dict[str, str]:
        if name == "provider-secret":
            return {
                "DAYTONA_API_KEY": "test-key",
                "DAYTONA_API_URL": "https://app.daytona.io/api",
                "DAYTONA_ORGANIZATION_ID": "test-organization",
                "DAYTONA_TARGET": "us",
            }
        if name not in secrets:
            raise SecretNotFoundError(name)
        return {"MODEL_GATEWAY_URL": "https://model-gateway.example", "MODEL_GATEWAY_API_KEY": secrets[name]}

    monkeypatch.setattr(SecretsManagerStore, "get", read_secret)
    monkeypatch.setattr(
        keys,
        "project_service",
        lambda: ProjectServiceClient(
            httpx.Client(
                base_url="http://projects.test/",
                headers={"Authorization": "Bearer project-service-token"},
                transport=UnavailableAwareTransport(httpx.MockTransport(service.handle)),
            )
        ),
    )
    return service


@pytest.fixture(autouse=True)
def gateway_api(monkeypatch: MonkeyPatch) -> GatewayAPI:
    from tracker.clients.model_gateway import machine

    gateway = GatewayAPI()
    monkeypatch.setattr(machine, "VALKYRIE_STAGE", "dev")
    monkeypatch.delenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", raising=False)
    monkeypatch.setenv("MODEL_GATEWAY_URL", "https://model-gateway.example")
    monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
    monkeypatch.setattr(
        machine,
        "gateway_client",
        lambda: httpx.AsyncClient(
            base_url="https://model-gateway.example/",
            headers={"Authorization": "Bearer machine-test-key"},
            transport=httpx.MockTransport(gateway.handle),
        ),
    )
    return gateway


async def _collect_with_unpublished_checks(
    monkeypatch: MonkeyPatch, gateway_api: GatewayAPI, checks: int, gateway_key_id: UUID | None = None
) -> UUID:
    from tracker.clients.model_gateway import machine
    from tracker.services.gateway import keys

    monkeypatch.setattr(machine, "_KEY_PUBLICATION_POLL_SECONDS", 0)
    gateway_api.unpublished_checks = checks
    project = MagicMock(handle="blog", id=uuid4(), gateway_key_id=gateway_key_id)
    return await keys._project_service_gateway_key(  # pyright: ignore[reportPrivateUsage]
        project, MagicMock(id=TEST_ORG_ID), SecretsManagerStore(MagicMock())
    )


@pytest.mark.description("Run start waits until the Gateway accepts a newly collected project key.")
async def test_a_collected_project_key_is_returned_once_the_gateway_accepts_it(
    monkeypatch: MonkeyPatch, gateway_api: GatewayAPI
) -> None:
    assert await _collect_with_unpublished_checks(monkeypatch, gateway_api, 2) == gateway_api.key_id
    assert gateway_api.paths.count("/registry") == 3


@pytest.mark.description(
    "A second run start inside the Gateway's publish cycle waits for the key the first start already minted."
)
async def test_a_second_start_waits_until_the_gateway_accepts_the_already_minted_key(
    monkeypatch: MonkeyPatch, gateway_api: GatewayAPI
) -> None:
    assert await _collect_with_unpublished_checks(monkeypatch, gateway_api, 2, gateway_api.key_id) == gateway_api.key_id
    assert gateway_api.paths.count("/registry") == 3


@pytest.mark.description("Run start stops waiting for a new project key at the deadline and starts anyway.")
async def test_a_collected_project_key_the_gateway_never_accepts_stops_waiting_at_the_deadline(
    monkeypatch: MonkeyPatch, gateway_api: GatewayAPI
) -> None:
    from tracker.clients.model_gateway import machine

    monkeypatch.setattr(machine, "_KEY_PUBLICATION_TIMEOUT_SECONDS", 0)
    assert await _collect_with_unpublished_checks(monkeypatch, gateway_api, 3) == gateway_api.key_id
    assert gateway_api.paths.count("/registry") == 1


@pytest.mark.description("Run start stops waiting for a new project key at the deadline even mid registry check.")
async def test_a_collected_project_key_wait_stops_at_the_deadline_during_a_slow_registry_check(
    monkeypatch: MonkeyPatch,
) -> None:
    from tracker.clients.model_gateway import machine

    async def hang(*_: Any, **__: Any) -> httpx.Response:
        await asyncio.sleep(3600)
        raise AssertionError("registry check was not cut off")

    monkeypatch.setattr(machine, "_KEY_PUBLICATION_TIMEOUT_SECONDS", 0.01)
    monkeypatch.setattr(
        machine,
        "gateway_client",
        lambda: httpx.AsyncClient(base_url="https://model-gateway.example/", transport=httpx.MockTransport(hang)),
    )
    await asyncio.wait_for(machine.wait_for_gateway_to_accept("new-key", MagicMock(handle="blog")), timeout=1)


@pytest.mark.description("Run start keeps a newly collected project key when the Gateway registry check times out.")
async def test_a_collected_project_key_is_returned_when_the_gateway_registry_check_times_out(
    monkeypatch: MonkeyPatch, gateway_api: GatewayAPI
) -> None:
    gateway_api.registry_unreachable = True
    assert await _collect_with_unpublished_checks(monkeypatch, gateway_api, 0) == gateway_api.key_id
    assert gateway_api.paths.count("/registry") == 1


@pytest.fixture
def vals_org(monkeypatch: MonkeyPatch, database_session: Session) -> Org:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
    org = database_session.get(Org, TEST_ORG_ID)
    assert org is not None
    org.name = "vals.ai"
    database_session.add(org)
    database_session.commit()
    identity = RequestIdentity(org=org, email="alice@vals.ai")
    monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: identity)
    monkeypatch.setitem(app.dependency_overrides, get_current_runner, lambda: identity)
    monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: org)
    return org


@pytest.fixture
def active_executor_release(database_session: Session) -> None:
    release = ExecutorRelease(
        id="test-release",
        artifact_uri="source:///test-release",
        artifact_digest="a" * 64,
        protocol_version=SUPPORTED_PROTOCOL_VERSION,
        status=ExecutorReleaseStatus.ACTIVE,
    )
    admission = database_session.get(ExecutorAdmission, 1)
    assert admission is not None
    database_session.add(release)
    database_session.flush()
    admission.release_id = release.id
    database_session.add(admission)
    database_session.commit()


@pytest.fixture
def router_bench(project_service: MockProjectRoutes) -> Project:
    project = Project(
        org_id=TEST_ORG_ID,
        handle="router-bench",
        name="Router Bench",
        spend_type=SpendType.DEVELOPMENT,
        subcategory="new_benchmark_generation",
    )
    project_service.seed(project)
    return project


@pytest.fixture
def google_report(project_service: MockProjectRoutes) -> Project:
    project = Project.model_validate({**_CUSTOMER_PROJECT, "org_id": TEST_ORG_ID})
    project_service.seed(project)
    return project


async def _verify_single_task_id(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
    return VerifyTaskIdsResponse(task_ids=["task_0"])


def _start_request(contract: AgentContractRequest, project: str | None) -> dict[str, Any]:
    request = StartBenchmarkRequest(
        contract=contract, benchmark_name="swebench", sandbox_provider_secret_name="provider-secret", project=project
    )
    return request.model_dump(mode="json", exclude={"project"} if project is None else set())


def _saved_run(database_session: Session, contract: AgentContractRequest, org_id: UUID = TEST_ORG_ID) -> Benchmark:
    benchmark = Benchmark(
        org_id=org_id,
        name="swebench",
        status=BenchmarkStatus.FINISHED,
        finished_at=datetime.now(UTC),
        arguments=AWSBenchmarkArguments(contract=contract, concurrency=1),
    )
    database_session.add(benchmark)
    database_session.commit()
    return benchmark


def _other_org(database_session: Session) -> Org:
    org = Org(name="other-org")
    database_session.add(org)
    database_session.commit()
    return org


def _project_fields(project: Project) -> dict[str, Any]:
    return {
        "handle": project.handle,
        "name": project.name,
        "spend_type": project.spend_type,
        "subcategory": project.subcategory,
        "customer": project.customer,
        "extra_tags": project.extra_tags,
    }


def _link_rows(database_session: Session, run_id: UUID) -> list[RunProject]:
    database_session.expire_all()
    return list(
        database_session.exec(
            select(RunProject).where(RunProject.benchmark_id == run_id).order_by(col(RunProject.id))
        ).all()
    )


@pytest.mark.description("Creating a project saves it with its spend fields.")
@pytest.mark.parametrize(
    "project",
    [
        {
            "handle": "new-benchmark",
            "name": "New Benchmark",
            "spend_type": "development",
            "subcategory": "new_benchmark_generation",
        },
        {
            "handle": "launch-runs",
            "name": "Launch Runs",
            "spend_type": "development",
            "subcategory": "new_benchmark_launch_runs",
        },
        {
            "handle": "benchmark-update",
            "name": "Benchmark Update",
            "spend_type": "development",
            "subcategory": "post_launch_benchmark_update",
        },
        {
            "handle": "leaderboard",
            "name": "Leaderboard",
            "spend_type": "internal",
            "subcategory": "unpaid_leaderboard_run",
        },
        {
            "handle": "other-unpaid",
            "name": "Other Unpaid",
            "spend_type": "internal",
            "subcategory": "other_unpaid_run",
        },
        {
            "handle": "intern-program",
            "name": "Fellows/Interns",
            "spend_type": "internal",
            "subcategory": "fellows_interns",
        },
        {"handle": "blog", "name": "Blog", "spend_type": "internal", "subcategory": "blog"},
        {
            "handle": "internal-misc",
            "name": "Internal Miscellaneous",
            "spend_type": "internal",
            "subcategory": "miscellaneous",
        },
        _CUSTOMER_PROJECT,
        {
            "handle": "google-paid",
            "name": "Google Paid Run",
            "spend_type": "customer",
            "subcategory": "paid_run",
            "customer": "google",
        },
        {
            "handle": "google-eval",
            "name": "Google Eval Server",
            "spend_type": "customer",
            "subcategory": "eval_server",
            "customer": "google",
        },
        {
            "handle": "google-platform",
            "name": "Google Platform",
            "spend_type": "customer",
            "subcategory": "platform",
            "customer": "google",
        },
        {
            "handle": "a" * 64,
            "name": "Long",
            "spend_type": "development",
            "subcategory": "new_benchmark_generation",
        },
        {
            "handle": "blog-extra-tag",
            "name": "Blog",
            "spend_type": "internal",
            "subcategory": "blog",
            "extra_tags": {"extra_tags": "x"},
        },
    ],
    ids=[
        "new-benchmark-generation",
        "new-benchmark-launch-runs",
        "post-launch-benchmark-update",
        "unpaid-leaderboard-run",
        "other-unpaid-run",
        "intern-program",
        "blog",
        "internal-miscellaneous",
        "report",
        "paid-run",
        "eval-server",
        "platform",
        "handle-64-chars",
        "extra-tag-named-extra-tags",
    ],
)
def test_create_saves_the_project_with_its_spend_fields(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    project: dict[str, Any],
    gateway_api: GatewayAPI,
    project_service: MockProjectRoutes,
) -> None:
    creator = RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"), email="alice@vals.ai")
    monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: creator)

    response = client.post(
        "/projects", json={**project, "handle": f"  {project['handle']} ", "name": f" {project['name']}  "}
    )

    assert response.status_code == 200, response.text
    (row,) = project_service.projects()
    expected: dict[str, Any] = {"customer": None, "extra_tags": {}, **project}
    assert _project_fields(row) == expected
    assert (row.org_id, row.created_by_email) == (TEST_ORG_ID, "alice@vals.ai")
    assert {key: response.json()[key] for key in expected} == expected
    assert row.gateway_request_id is None
    assert row.gateway_key_id is None
    assert gateway_api.requests == []
    assert set(response.json()).isdisjoint({"gateway_request_id", "gateway_key_id"})


_BLOG = {"handle": "blog", "name": "Blog", "spend_type": "internal", "subcategory": "blog"}
_BUDGET = {"budget": "300", "budget_reason": "3 runs, about 100 each"}
_HANDLE_RULE = "must be lowercase letters, digits and hyphens, at most 64 characters, e.g. my-project"


@pytest.mark.description(
    "Creating a Vals project files one gateway key request and keeps gateway fields out of the response. "
    "Smith shares the prod Gateway, so it files the request for prod."
)
@pytest.mark.parametrize(("stage", "environment"), [("dev", "dev"), ("smith", "prod")])
def test_vals_project_creation_requests_gateway_key_with_generated_description(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    gateway_api: GatewayAPI,
    vals_org: Org,
    project_service: MockProjectRoutes,
    stage: str,
    environment: str,
) -> None:
    from tracker.clients.model_gateway import machine

    monkeypatch.setattr(machine, "VALKYRIE_STAGE", stage)

    response = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert response.status_code == 200, response.text
    (project,) = project_service.projects()
    project_id = str(project.id)
    assert response.json()["id"] == project_id
    listed = client.get("/projects")
    assert listed.status_code == 200, listed.text
    assert [item["id"] for item in listed.json()["projects"]] == [project_id]
    read = client.get(f"/projects/by-id/{project.id}")
    assert read.status_code == 200, read.text
    assert read.json()["id"] == project_id
    assert (project.gateway_request_id, project.gateway_key_id) == (gateway_api.request_id, None)
    assert gateway_api.requests == [
        {
            "project_id": str(project.id),
            "project_organization_id": str(project.org_id),
            "project_environment": environment,
            "display_name": "Blog",
            "description": "Valkyrie project blog",
            "requested_budget": "300",
            "budget_reason": "3 runs, about 100 each",
        }
    ]
    assert gateway_api.paths == ["/admin/managed-auth/machine/requests"]
    assert set(response.json()).isdisjoint({"gateway_request_id", "gateway_key_id", "budget", "budget_reason"})
    assert client.get("/project-limits").json()["limits"] == [
        {
            "handle": "blog",
            "limit_dollars": 300.0,
            "reason": "3 runs, about 100 each",
            "applied": False,
            "since": project.created_at.isoformat().replace("+00:00", "Z"),
        }
    ]


@pytest.mark.description(
    "A Vals project with no budget or reason is refused, and no project or gateway request is created."
)
@pytest.mark.parametrize(
    "budget",
    [{}, {"budget": "300"}, {"budget_reason": "3 runs, about 100 each"}, {"budget": "300", "budget_reason": None}],
    ids=["neither", "budget-only", "reason-only", "null-reason"],
)
def test_vals_project_creation_without_budget_and_reason_names_both_flags_and_files_nothing(
    database_session: Session,
    gateway_api: GatewayAPI,
    vals_org: Org,
    budget: dict[str, Any],
    project_service: MockProjectRoutes,
) -> None:
    response = client.post("/projects", json={**_BLOG, **budget})

    assert response.status_code == 422, response.text
    assert response.json()["detail"] == (
        "Project 'blog' needs --budget and --budget-reason: "
        "creating it requests its main Gateway key, which carries that budget"
    )
    assert project_service.projects() == []
    assert gateway_api.requests == []


@pytest.mark.description(
    "An external organization can create a gateway-provisioned project with a budget and no budget reason."
)
def test_external_org_gateway_project_creation_allows_omitted_budget_reason(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    gateway_api: GatewayAPI,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setattr("tracker.api.projects.requests_project_gateway_key", lambda _org: True)
    response = client.post(
        "/projects",
        json={
            "handle": "ext-gw",
            "name": "External Gateway Project",
            "spend_type": "research",
            "subcategory": "red_teaming",
            "budget": "250",
        },
    )

    assert response.status_code == 200, response.text
    assert len(gateway_api.requests) == 1
    assert gateway_api.requests[0]["budget_reason"] == "Project ext-gw initial budget"
    assert project_service.limits[response.json()["id"]]["reason"] is None


@pytest.mark.description(
    "A project created with a budget without gateway requests keeps that budget as its limit after it is read back."
)
def test_project_creation_without_gateway_requests_saves_the_budget_as_its_limit(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    gateway_api: GatewayAPI,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "manual")

    response = client.post("/projects", json={**_BLOG, "budget": "125", "budget_reason": "one eval pass"})

    assert response.status_code == 200, response.text
    (project,) = project_service.projects()
    assert (project.handle, project.gateway_request_id) == ("blog", None)
    assert gateway_api.requests == []
    assert set(response.json()).isdisjoint({"budget", "budget_reason"})
    assert project_service.limits[str(project.id)] == {
        "limit_dollars": "125",
        "reason": "one eval pass",
        "applied": False,
        "updated_at": None,
    }
    (limit,) = client.get("/project-limits").json()["limits"]
    assert (limit["handle"], limit["limit_dollars"], limit["reason"]) == ("blog", 125.0, "one eval pass")


@pytest.mark.description("A project whose budget can't be saved is removed again, so a retry can create it.")
def test_project_creation_removes_the_project_when_its_limit_fails(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    gateway_api: GatewayAPI,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "manual")
    project_service.limit_status = 502
    payload = {**_BLOG, "budget": "125", "budget_reason": "one eval pass"}

    response = client.post("/projects", json=payload)

    assert response.status_code == 503, response.text
    assert project_service.projects() == []
    assert project_service.limits == {}
    project_service.limit_status = 200
    assert client.post("/projects", json=payload).status_code == 200


@pytest.mark.description("A project created without a budget saves no limit.")
def test_project_creation_without_a_budget_saves_no_limit(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    gateway_api: GatewayAPI,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "manual")

    response = client.post("/projects", json=_BLOG)

    assert response.status_code == 200, response.text
    assert project_service.limits == {}
    assert client.get("/project-limits").json()["limits"] == []


@pytest.mark.description("An external org can create and update projects with custom spend types and subcategories.")
def test_external_org_accepts_custom_spend_type_subcategory_and_optional_budget_reason(
    database_session: Session,
    project_service: MockProjectRoutes,
) -> None:
    created = client.post(
        "/projects",
        json={
            "handle": "custom-evals",
            "name": "Custom Evals",
            "spend_type": "research",
            "subcategory": "red_teaming",
            "budget": "250",
        },
    )
    assert created.status_code == 200, created.text
    assert created.json()["spend_type"] == "research"
    assert created.json()["subcategory"] == "red_teaming"
    assert client.get("/project-limits").json()["limits"][0]["reason"] is None

    updated = client.put(
        "/projects/custom-evals",
        json={
            "handle": "custom-evals",
            "name": "Custom Evals",
            "spend_type": "product",
            "subcategory": "launch_qa",
        },
    )
    assert updated.status_code == 200, updated.text
    assert updated.json()["spend_type"] == "product"
    assert updated.json()["subcategory"] == "launch_qa"


@pytest.mark.description(
    "The Vals org rejects spend types, subcategories, and customer fields outside its fixed taxonomy."
)
@pytest.mark.parametrize(
    ("project", "message"),
    [
        (
            {**_BLOG, **_BUDGET, "subcategory": "report"},
            "subcategory 'report' is not allowed for spend type 'internal'; allowed: unpaid_leaderboard_run, other_unpaid_run, fellows_interns, blog, miscellaneous",
        ),
        (
            {**_BLOG, **_BUDGET, "subcategory": "blogs", "spend_type": "development"},
            "subcategory 'blogs' is not allowed for spend type 'development'; allowed: new_benchmark_generation, new_benchmark_launch_runs, post_launch_benchmark_update",
        ),
        (
            {**_BLOG, **_BUDGET, "subcategory": "miscellaneous", "spend_type": "development"},
            "subcategory 'miscellaneous' is not allowed for spend type 'development'; allowed: new_benchmark_generation, new_benchmark_launch_runs, post_launch_benchmark_update",
        ),
        (
            {**_CUSTOMER_PROJECT, **_BUDGET, "subcategory": "miscellaneous"},
            "subcategory 'miscellaneous' is not allowed for spend type 'customer'; allowed: report, paid_run, eval_server, platform",
        ),
        ({**_CUSTOMER_PROJECT, **_BUDGET, "customer": None}, "spend type 'customer' requires customer"),
        ({**_CUSTOMER_PROJECT, **_BUDGET, "customer": "   "}, "spend type 'customer' requires customer"),
        (
            {**_BLOG, **_BUDGET, "spend_type": "research"},
            "spend type 'research' is not allowed; allowed: development, internal, customer",
        ),
    ],
    ids=[
        "subcategory-of-another-spend-type",
        "retired-development-subcategory",
        "development-miscellaneous",
        "customer-miscellaneous",
        "customer-without-customer",
        "blank-customer",
        "unknown-spend-type",
    ],
)
def test_vals_create_rejects_invalid_spend_taxonomy_without_saving(
    database_session: Session,
    vals_org: Org,
    project: dict[str, Any],
    message: str,
    project_service: MockProjectRoutes,
) -> None:
    response = client.post("/projects", json=project)

    assert response.status_code == 422
    assert message in response.text
    assert project_service.projects() == []


@pytest.mark.description("An invalid project is rejected without being saved.")
@pytest.mark.parametrize(
    ("project", "message"),
    [
        ({key: value for key, value in _BLOG.items() if key != "subcategory"}, "Field required"),
        ({**_BLOG, "subcategory": None}, "Input should be a valid string"),
        ({**_BLOG, "subcategory": "   "}, "at least 1 character"),
        ({**_BLOG, "spend_type": "   "}, "at least 1 character"),
        ({key: value for key, value in _BLOG.items() if key != "handle"}, "Field required"),
        ({**_BLOG, "handle": ""}, _HANDLE_RULE),
        ({**_BLOG, "handle": "   "}, _HANDLE_RULE),
        ({**_BLOG, "handle": "My Project"}, _HANDLE_RULE),
        ({**_BLOG, "handle": "my_project"}, _HANDLE_RULE),
        ({**_BLOG, "handle": "my--project"}, _HANDLE_RULE),
        ({**_BLOG, "handle": "-my-project"}, _HANDLE_RULE),
        ({**_BLOG, "handle": "a" * 65}, _HANDLE_RULE),
        ({key: value for key, value in _BLOG.items() if key != "name"}, "Field required"),
        ({**_BLOG, "name": ""}, "at least 1 character"),
        ({**_BLOG, "name": "   "}, "at least 1 character"),
        ({**_BLOG, "extra_tags": {"name": "Blog"}}, "extra tag keys ['name'] name core fields"),
        ({**_BLOG, "extra_tags": {"handle": "blog"}}, "extra tag keys ['handle'] name core fields"),
        ({**_BLOG, "extra_tags": {"spend_type": "customer"}}, "extra tag keys ['spend_type'] name core fields"),
        ({**_BLOG, "extra_tags": {"week": 4}}, "Input should be a valid string"),
    ],
    ids=[
        "missing-subcategory",
        "null-subcategory",
        "blank-subcategory",
        "blank-spend-type",
        "missing-handle",
        "empty-handle",
        "blank-handle",
        "handle-with-space-and-capitals",
        "handle-with-underscore",
        "handle-with-double-hyphen",
        "handle-with-leading-hyphen",
        "handle-65-chars",
        "missing-name",
        "empty-name",
        "blank-name",
        "extra-tag-shadows-name",
        "extra-tag-shadows-handle",
        "extra-tag-shadows-spend-type",
        "extra-tag-value-not-a-string",
    ],
)
def test_create_rejects_invalid_projects_without_saving(
    database_session: Session,
    project: dict[str, Any],
    message: str,
    project_service: MockProjectRoutes,
) -> None:
    response = client.post("/projects", json=project)

    assert response.status_code == 422
    assert message in response.text
    assert project_service.projects() == []


@pytest.mark.description("A project cannot reuse a handle the org already has.")
def test_create_refuses_a_handle_the_org_already_uses(
    database_session: Session, router_bench: Project, project_service: MockProjectRoutes
) -> None:
    response = client.post("/projects", json={**_BLOG, "handle": "router-bench", "name": "Another name"})

    assert response.status_code == 409
    assert response.json()["detail"] == "Project 'router-bench' already exists"
    assert len(project_service.projects()) == 1


@pytest.mark.description("A project cannot reuse a name the org already has, whatever its case or outer spaces.")
@pytest.mark.parametrize("name", ["Router Bench", "router bench ", "  ROUTER BENCH"])
def test_create_refuses_a_name_the_org_already_uses_and_names_its_handle(
    database_session: Session,
    router_bench: Project,
    name: str,
    project_service: MockProjectRoutes,
) -> None:
    response = client.post("/projects", json={**_BLOG, "handle": "router-bench-2", "name": name})

    assert response.status_code == 409
    assert response.json()["detail"] == (
        "A project named 'Router Bench' already exists (handle router-bench). Choose another name."
    )
    assert [row.handle for row in project_service.projects()] == ["router-bench"]


@pytest.mark.description("A taken name is matched without case, non-ASCII letters included.")
def test_create_refuses_a_taken_non_ascii_name_and_names_its_handle(database_session: Session) -> None:
    assert client.post("/projects", json={**_BLOG, "handle": "equipe", "name": "Équipe"}).status_code == 200

    response = client.post("/projects", json={**_BLOG, "handle": "equipe-2", "name": "ÉQUIPE"})

    assert response.status_code == 409
    assert response.json()["detail"] == "A project named 'Équipe' already exists (handle equipe). Choose another name."


@pytest.mark.description("An archived project still holds its name.")
def test_create_refuses_the_name_of_an_archived_project(database_session: Session, router_bench: Project) -> None:
    assert client.post("/projects/router-bench/archive").status_code == 200

    response = client.post("/projects", json={**_BLOG, "handle": "router-bench-2", "name": "Router Bench"})

    assert response.status_code == 409
    assert "(handle router-bench)" in response.json()["detail"]


@pytest.mark.description("Another org's project names do not block this org.")
def test_create_accepts_a_name_another_org_uses(database_session: Session, project_service: MockProjectRoutes) -> None:
    project_service.seed(
        Project(
            org_id=_other_org(database_session).id,
            handle="theirs",
            name="Router Bench",
            spend_type=SpendType.INTERNAL,
            subcategory="blog",
        )
    )

    response = client.post("/projects", json={**_BLOG, "handle": "router-bench", "name": "Router Bench"})

    assert response.status_code == 200, response.text


@pytest.mark.description("A same-named insert that slips past the lookup is refused by the index and named.")
def test_create_racing_a_same_named_insert_reports_the_name_from_the_index(
    monkeypatch: MonkeyPatch, database_session: Session, router_bench: Project
) -> None:
    repository = ProjectRepository(database_session)
    lookups = iter([None, router_bench])
    monkeypatch.setattr(repository, "get_by_name", lambda _org_id, _name: next(lookups))
    racer = Project(
        org_id=TEST_ORG_ID,
        handle="router-bench-2",
        name="ROUTER BENCH",
        spend_type=SpendType.INTERNAL,
        subcategory="blog",
    )

    with pytest.raises(ProjectNameTakenError, match=r"\(handle router-bench\)"):
        repository.create(racer)


@pytest.mark.description("A taken name is refused before any Gateway key request is filed.")
def test_vals_project_with_a_taken_name_files_no_gateway_request(
    vals_org: Org, router_bench: Project, gateway_api: GatewayAPI
) -> None:
    response = client.post("/projects", json={**_BLOG, **_BUDGET, "name": "Router Bench"})

    assert response.status_code == 409
    assert gateway_api.requests == []


@pytest.mark.description("Listing projects shows only the caller's org projects, by handle.")
def test_list_shows_only_the_callers_org_projects_by_handle(
    database_session: Session,
    router_bench: Project,
    google_report: Project,
    project_service: MockProjectRoutes,
) -> None:
    project_service.seed(
        Project(
            org_id=router_bench.org_id,
            handle="a-first-by-handle",
            name="Zulu last by name",
            spend_type=SpendType.INTERNAL,
            subcategory="blog",
        ),
        Project(
            org_id=_other_org(database_session).id,
            handle="theirs",
            name="Theirs",
            spend_type=SpendType.INTERNAL,
            subcategory="blog",
        ),
    )

    response = client.get("/projects")

    assert response.status_code == 200, response.text
    projects = response.json()["projects"]
    assert [(project["handle"], project["name"]) for project in projects] == [
        ("a-first-by-handle", "Zulu last by name"),
        ("google-report-xyz", "Google Report XYZ"),
        ("router-bench", "Router Bench"),
    ]
    assert {key: projects[1][key] for key in _CUSTOMER_PROJECT} == _CUSTOMER_PROJECT


@pytest.mark.parametrize("status", [200, 503])
@pytest.mark.description(
    "Archiving an archived project retries the service and preserves its timestamp or reports its failure."
)
def test_archive_retries_an_archived_project(
    database_session: Session,
    router_bench: Project,
    project_service: MockProjectRoutes,
    monkeypatch: MonkeyPatch,
    status: int,
) -> None:
    archived_at = "2026-11-02T12:00:00+00:00"
    project_service.rows[str(router_bench.id)]["archived_at"] = archived_at
    archives: list[dict[str, str]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/archive"):
            archives.append(json.loads(request.content))
            if status != 200:
                return httpx.Response(status)

        return project_service.handle(request)

    service = ProjectServiceClient(httpx.Client(base_url="http://projects", transport=httpx.MockTransport(handle)))
    monkeypatch.setattr(project_repository_module, "project_service", lambda: service)

    if status == 200:
        response = client.post("/projects/router-bench/archive")

        assert response.status_code == 200
        assert response.json()["archived_at"] == archived_at
    else:
        with pytest.raises(httpx.HTTPStatusError):
            _ = client.post("/projects/router-bench/archive")

    assert archives == [{"archived_at": archived_at}]
    assert project_service.rows[str(router_bench.id)]["archived_at"] == archived_at


@pytest.mark.description("A project ID lookup is scoped to the caller's org.")
def test_project_id_lookup_is_scoped_to_the_callers_org(
    database_session: Session, router_bench: Project, project_service: MockProjectRoutes
) -> None:
    other = Project(
        org_id=_other_org(database_session).id,
        handle="theirs",
        name="Theirs",
        spend_type=SpendType.INTERNAL,
        subcategory="blog",
    )
    project_service.seed(other)

    response = client.get(f"/projects/by-id/{router_bench.id}")
    assert response.status_code == 200, response.text
    assert response.json() == {"id": str(router_bench.id), "org_id": str(TEST_ORG_ID)}
    for project_id in (other.id, uuid4()):
        assert client.get(f"/projects/by-id/{project_id}").status_code == 404


@pytest.fixture
def gateway_key_login(monkeypatch: MonkeyPatch) -> MagicMock:
    monkeypatch.delitem(app.dependency_overrides, get_current_runner)
    monkeypatch.setattr(auth_identity, "AUTH_REQUIRED", True)
    monkeypatch.setattr(auth_descope, "DESCOPE_MANAGEMENT_KEY", "management-key")
    monkeypatch.setattr(
        auth_descope,
        "validate_bearer",
        lambda _token: {"sub": "U-alice", "tenants": {"default": {}}},
    )
    descope = MagicMock()
    descope.mgmt.user.load_by_user_id.return_value = {
        "user": {"userId": "U-alice", "userTenants": [{"tenantId": "default", "roleNames": []}]}
    }
    monkeypatch.setattr(auth_descope, "client", descope)
    monkeypatch.setattr(auth_descope, "user_client", descope)
    return descope


@pytest.mark.description("Gateway key eligibility needs a live human who is allowed to run.")
def test_gateway_key_eligibility_requires_a_live_human_allowed_to_run(
    database_session: Session, router_bench: Project, gateway_key_login: MagicMock
) -> None:
    path = f"/projects/by-id/{router_bench.id}/gateway-key-eligibility"
    response = client.get(path, headers={"authorization": "Bearer human-session"})
    assert response.status_code == 200, response.text
    assert response.json() == {
        "project_id": str(router_bench.id),
        "org_id": str(TEST_ORG_ID),
        "subject": "U-alice",
    }
    gateway_key_login.mgmt.user.load_by_user_id.assert_any_call("U-alice")
    assert client.get(path, headers={"x-api-key": "non-human-key"}).status_code == 403

    gateway_key_login.mgmt.user.load_by_user_id.return_value["user"]["roleNames"] = ["valkyrie-no-start"]
    assert client.get(path, headers={"authorization": "Bearer human-session"}).status_code == 403

    gateway_key_login.mgmt.user.load_by_user_id.return_value["user"]["roleNames"] = []
    gateway_key_login.mgmt.user.load_by_user_id.return_value["user"]["userTenants"] = [{"tenantId": "other"}]
    assert client.get(path, headers={"authorization": "Bearer human-session"}).status_code == 403


@pytest.mark.description("Gateway key eligibility for a project in another org returns 404.")
def test_gateway_key_eligibility_hides_projects_outside_the_human_org(
    database_session: Session,
    gateway_key_login: MagicMock,
    project_service: MockProjectRoutes,
) -> None:
    other = Project(
        org_id=_other_org(database_session).id,
        handle="theirs",
        name="Theirs",
        spend_type=SpendType.INTERNAL,
        subcategory="blog",
    )
    project_service.seed(other)

    for project_id in (other.id, uuid4()):
        response = client.get(
            f"/projects/by-id/{project_id}/gateway-key-eligibility",
            headers={"authorization": "Bearer human-session"},
        )
        assert response.status_code == 404


@pytest.mark.description(
    "Unarchiving a project that looks active still reaches the service, so a timed-out archive is undone."
)
def test_unarchive_reaches_the_service_after_an_archive_timed_out(
    database_session: Session, router_bench: Project, project_service: MockProjectRoutes, monkeypatch: MonkeyPatch
) -> None:
    unarchives: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/archive"):
            return httpx.Response(503)
        if request.url.path.endswith("/unarchive"):
            unarchives.append(request.url.path)
        return project_service.handle(request)

    service = ProjectServiceClient(httpx.Client(base_url="http://projects", transport=httpx.MockTransport(handle)))
    monkeypatch.setattr(project_repository_module, "project_service", lambda: service)
    with pytest.raises(httpx.HTTPStatusError):
        _ = client.post("/projects/router-bench/archive")

    response = client.post("/projects/router-bench/unarchive")

    assert response.status_code == 200
    assert response.json()["archived_at"] is None
    assert unarchives == [f"/orgs/{TEST_ORG_ID}/projects/{router_bench.id}/unarchive"]


class LimitRoute:
    def __init__(self, routes: MockProjectRoutes) -> None:
        self.routes = routes
        self.sent: list[httpx.Request] = []
        self.status = 200

    def handle(self, request: httpx.Request) -> httpx.Response:
        if not request.url.path.endswith("/limit"):
            return self.routes.handle(request)
        self.sent.append(request)
        return httpx.Response(self.status, json=json.loads(request.content))


@pytest.fixture
def limit_route(monkeypatch: MonkeyPatch, project_service: MockProjectRoutes) -> LimitRoute:
    route = LimitRoute(project_service)

    def transport(retries: int) -> httpx.MockTransport:
        return httpx.MockTransport(route.handle)

    monkeypatch.setattr(httpx, "HTTPTransport", transport)
    monkeypatch.setattr(project_repository, "project_service", ProjectServiceClient.from_environment)
    return route


def _make_admin(login: MagicMock) -> None:
    tenants = login.mgmt.user.load_by_user_id.return_value["user"]["userTenants"]
    tenants[0]["roleNames"] = [DESCOPE_ORG_ADMIN_ROLE]


def _set_limit(project: Project, org_id: UUID = TEST_ORG_ID) -> httpx.Response:
    return client.put(
        f"/projects/by-id/{project.id}/limit",
        params={"org_id": str(org_id)},
        json={"limit_dollars": "81", "reason": "raised for evals"},
        headers={"authorization": "Bearer human-session"},
    )


@pytest.mark.parametrize(
    "tenants",
    [[{"tenantId": "default", "roleNames": []}], [{"tenantId": "other-org", "roleNames": [DESCOPE_ORG_ADMIN_ROLE]}]],
)
@pytest.mark.description("A member without the admin role, or an admin of another org, cannot set the limit.")
def test_only_an_admin_of_the_projects_org_can_set_its_limit(
    database_session: Session,
    router_bench: Project,
    gateway_key_login: MagicMock,
    limit_route: LimitRoute,
    tenants: list[dict[str, object]],
) -> None:
    gateway_key_login.mgmt.user.load_by_user_id.return_value["user"]["userTenants"] = tenants

    response = _set_limit(router_bench)

    assert response.status_code == 403, response.text
    assert "default" not in response.json()["detail"]
    assert limit_route.sent == []


@pytest.mark.description("An org admin's limit save reaches the project service with its amount, reason and token.")
def test_an_admin_limit_save_forwards_amount_and_reason_with_the_token(
    database_session: Session, router_bench: Project, gateway_key_login: MagicMock, limit_route: LimitRoute
) -> None:
    _make_admin(gateway_key_login)

    response = _set_limit(router_bench)

    assert response.status_code == 200, response.text
    assert response.json() == {"limit_dollars": "81", "reason": "raised for evals"}
    (sent,) = limit_route.sent
    assert (sent.method, sent.url.path) == ("PUT", f"/orgs/{TEST_ORG_ID}/projects/{router_bench.id}/limit")
    assert sent.headers["authorization"] == "Bearer test-token"
    assert json.loads(sent.content) == {"limit_dollars": "81", "reason": "raised for evals"}


@pytest.mark.description("A platform admin outside the project's organization sets its limit by the organization's id.")
def test_a_platform_admin_outside_the_org_sets_a_project_limit_by_org_id(
    database_session: Session,
    router_bench: Project,
    gateway_key_login: MagicMock,
    limit_route: LimitRoute,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.delitem(app.dependency_overrides, get_current_org)
    monkeypatch.setattr(auth_descope, "validate_bearer", lambda _token: {"sub": "U-alice", "tenants": {}})
    gateway_key_login.mgmt.user.load_by_user_id.return_value["user"].update(
        userTenants=[], roleNames=["platform-operator"]
    )
    gateway_key_login.mgmt.role.load_all.return_value = {
        "roles": [{"name": "platform-operator", "permissionNames": [PLATFORM_ADMIN_PERMISSION]}]
    }

    response = _set_limit(router_bench)

    assert response.status_code == 200, response.text
    assert _set_limit(router_bench, org_id=uuid4()).status_code == 404
    assert [sent.url.path for sent in limit_route.sent] == [f"/orgs/{TEST_ORG_ID}/projects/{router_bench.id}/limit"]


@pytest.mark.description("A project service failure on a limit save answers 503 with a try-again message.")
def test_a_project_service_failure_on_a_limit_save_answers_try_again(
    database_session: Session, router_bench: Project, gateway_key_login: MagicMock, limit_route: LimitRoute
) -> None:
    _make_admin(gateway_key_login)
    limit_route.status = 500

    response = _set_limit(router_bench)

    assert response.status_code == 503
    assert response.json() == {"detail": "Project service unavailable, try again."}


@pytest.mark.description("Updating a project changes its spend fields and keeps its identity.")
def test_update_changes_spend_fields_without_replacing_project_identity(
    database_session: Session,
    contract: AgentContractRequest,
    router_bench: Project,
    project_service: MockProjectRoutes,
) -> None:
    stable = (router_bench.id, router_bench.org_id, router_bench.created_at, router_bench.created_by_email)
    benchmark = _saved_run(database_session, contract)
    database_session.add(RunProject(benchmark_id=benchmark.id, project_id=router_bench.id))
    database_session.commit()
    history_before = [(row.id, row.benchmark_id, row.project_id) for row in _link_rows(database_session, benchmark.id)]

    response = client.put(
        "/projects/router-bench",
        json={**_CUSTOMER_PROJECT, "handle": "router-bench"},
    )

    assert response.status_code == 200, response.text
    assert {key: response.json()[key] for key in _CUSTOMER_PROJECT} == {
        **_CUSTOMER_PROJECT,
        "handle": "router-bench",
    }
    saved = project_service.project(router_bench.id)
    assert saved is not None
    assert _project_fields(saved) == {**_CUSTOMER_PROJECT, "handle": "router-bench"}
    assert (saved.id, saved.org_id, saved.created_by_email) == (stable[0], stable[1], stable[3])
    assert saved.created_at == stable[2]
    assert [
        (row.id, row.benchmark_id, row.project_id) for row in _link_rows(database_session, benchmark.id)
    ] == history_before
    metadata = client.get(f"/fetch-benchmark-metadata/{benchmark.id}").json()
    assert {key: metadata["project"][key] for key in _CUSTOMER_PROJECT} == {
        **_CUSTOMER_PROJECT,
        "handle": "router-bench",
    }


@pytest.mark.description("A rename to another project's name is refused and the old name stays.")
def test_update_refuses_another_projects_name_and_keeps_the_old_one(
    database_session: Session,
    router_bench: Project,
    google_report: Project,
    project_service: MockProjectRoutes,
) -> None:
    response = client.put(
        "/projects/router-bench", json={**_BLOG, "handle": "router-bench", "name": "google report xyz "}
    )

    assert response.status_code == 409
    assert response.json()["detail"] == (
        "A project named 'Google Report XYZ' already exists (handle google-report-xyz). Choose another name."
    )
    saved = project_service.project(router_bench.id)
    assert saved is not None and saved.name == "Router Bench"


@pytest.mark.description("A rename that slips past the lookup is refused by the index and named.")
def test_update_racing_a_same_named_write_reports_the_name_from_the_index(
    monkeypatch: MonkeyPatch, database_session: Session, router_bench: Project, google_report: Project
) -> None:
    repository = ProjectRepository(database_session)
    lookups = iter([None, google_report])
    monkeypatch.setattr(repository, "get_by_name", lambda _org_id, _name: next(lookups))
    router_bench.name = "GOOGLE REPORT XYZ"

    with pytest.raises(ProjectNameTakenError, match=r"'Google Report XYZ' already exists \(handle google-report-xyz\)"):
        repository.update(router_bench)


@pytest.mark.description("A project can keep its own name or change only its case.")
@pytest.mark.parametrize("name", ["Router Bench", "router bench"])
def test_update_keeps_or_recases_the_projects_own_name(
    database_session: Session, router_bench: Project, name: str
) -> None:
    response = client.put("/projects/router-bench", json={**_BLOG, "handle": "router-bench", "name": name})

    assert response.status_code == 200, response.text
    assert response.json()["name"] == name


@pytest.mark.description("An update whose body handle differs from the path is rejected.")
def test_update_rejects_a_body_handle_that_differs_from_the_path(
    database_session: Session,
    router_bench: Project,
    project_service: MockProjectRoutes,
) -> None:
    project_id = router_bench.id
    before = _project_fields(router_bench)

    response = client.put("/projects/router-bench", json={**_BLOG, "handle": "blog"})

    assert response.status_code == 422
    assert response.json()["detail"] == "Project handle in the body must match the path"
    saved = project_service.project(project_id)
    assert saved is not None
    assert _project_fields(saved) == before


@pytest.mark.description("An update applies the same spend validation as creation.")
def test_update_reuses_project_spend_validation(
    database_session: Session, vals_org: Org, router_bench: Project, project_service: MockProjectRoutes
) -> None:
    project_id = router_bench.id
    before = _project_fields(router_bench)

    response = client.put(
        "/projects/router-bench",
        json={**_BLOG, "handle": "router-bench", "spend_type": "customer", "customer": None},
    )

    assert response.status_code == 422
    assert "subcategory 'blog' is not allowed for spend type 'customer'" in response.text
    saved = project_service.project(project_id)
    assert saved is not None
    assert _project_fields(saved) == before


@pytest.mark.description("Updating another org's project returns 404.")
def test_update_hides_another_orgs_project(database_session: Session, project_service: MockProjectRoutes) -> None:
    project_service.seed(
        Project(
            org_id=_other_org(database_session).id,
            handle="theirs",
            name="Theirs",
            spend_type=SpendType.INTERNAL,
            subcategory="blog",
        )
    )

    response = client.put("/projects/theirs", json={**_BLOG, "handle": "theirs"})

    assert response.status_code == 404


@pytest.mark.description("Deleting an unused project removes it and returns it.")
def test_delete_returns_and_removes_an_unused_project(
    database_session: Session, router_bench: Project, project_service: MockProjectRoutes
) -> None:
    project_id = router_bench.id
    expected = _project_fields(router_bench)

    response = client.delete("/projects/router-bench")

    assert response.status_code == 200, response.text
    assert {key: response.json()[key] for key in expected} == expected
    assert project_service.project(project_id) is None


@pytest.mark.description("Deleting an unknown or other org's project returns 404.")
def test_delete_hides_unknown_and_other_org_projects(
    database_session: Session, project_service: MockProjectRoutes
) -> None:
    other = Project(
        org_id=_other_org(database_session).id,
        handle="theirs",
        name="Theirs",
        spend_type=SpendType.INTERNAL,
        subcategory="blog",
    )
    project_service.seed(other)

    for handle in ("missing", "theirs"):
        response = client.delete(f"/projects/{handle}")
        assert response.status_code == 404
    assert project_service.project(other.id) is not None


@pytest.mark.description("A project that was ever linked to a run cannot be deleted.")
def test_delete_rejects_a_project_with_any_historical_run_link(
    database_session: Session,
    contract: AgentContractRequest,
    router_bench: Project,
    google_report: Project,
    project_service: MockProjectRoutes,
) -> None:
    benchmark = _saved_run(database_session, contract)
    database_session.add_all(
        [
            RunProject(benchmark_id=benchmark.id, project_id=router_bench.id),
            RunProject(benchmark_id=benchmark.id, project_id=google_report.id),
        ]
    )
    database_session.commit()

    response = client.delete("/projects/router-bench")

    assert response.status_code == 409
    assert response.json()["detail"] == "Project 'router-bench' has run history and cannot be deleted"
    assert project_service.project(router_bench.id) is not None


@pytest.mark.usefixtures("active_executor_release")
def test_provision_keeps_supplied_keys_then_automatic_selects_one_project_gateway_secret(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    gateway_api: GatewayAPI,
    vals_org: Org,
    project_service: MockProjectRoutes,
    project_service_api: ProjectServiceAPI,
) -> None:
    from tracker.aws.secrets import SecretsManagerStore

    writes: list[tuple[str, str, dict[str, str]]] = []

    async def store_secret(_self: SecretsManagerStore, name: str, value: str, *, tags: dict[str, str]) -> None:
        writes.append((name, value, tags))

    monkeypatch.setattr(SecretsManagerStore, "put", store_secret)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "provision")
    gateway_api.status = "pending"
    created = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert created.status_code == 200, created.text
    (project,) = project_service.projects()
    assert (project.gateway_request_id, project.gateway_key_id) == (gateway_api.request_id, None)
    supplied_secrets = {
        "MODEL_GATEWAY_URL": "caller-url",
        "MODEL_GATEWAY_API_KEY": "caller-key",
        "UNRELATED_KEY": "caller-other",
    }
    request = _start_request(contract.model_copy(update={"secrets": supplied_secrets}), "blog")
    response = client.post("/start-benchmark", json=request)
    assert response.status_code == 200, response.text
    provision_run_id = UUID(response.json()["benchmark_id"])
    assert gateway_api.collections == []
    assert writes == []
    assert gateway_api.paths == ["/admin/managed-auth/machine/requests"]
    assert len(mock_launcher.queued_calls) == 1
    assert (
        mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]["contract"]["secrets"]
        == supplied_secrets
    )

    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
    gateway_api.status = "approved"
    for _ in range(2):
        response = client.post("/start-benchmark", json=request)
        assert response.status_code == 200, response.text

    reference = f"valkyrie/tenants/{TEST_ORG_ID}/projects/gateway-keys/{gateway_api.key_id}"
    expected_secrets = {
        "MODEL_GATEWAY_URL": reference,
        "MODEL_GATEWAY_API_KEY": reference,
        "UNRELATED_KEY": "caller-other",
    }
    assert writes == []
    assert gateway_api.collections == []
    assert project_service_api.mints == [f"/orgs/{TEST_ORG_ID}/projects/{project.id}/gateway-key"] * 2
    stored = project_service.project(project.id)
    assert stored is not None
    assert (stored.gateway_request_id, stored.gateway_key_id) == (gateway_api.request_id, gateway_api.key_id)
    database_session.expire_all()
    saved_runs = database_session.exec(select(Benchmark)).all()
    assert len(saved_runs) == 3
    provision_run = database_session.get(Benchmark, provision_run_id)
    assert provision_run is not None
    assert provision_run.arguments.contract.secrets == supplied_secrets
    assert provision_run.arguments.selected_project_gateway_secret_ref is None
    assert all(run.arguments.contract.secrets == expected_secrets for run in saved_runs if run.id != provision_run_id)
    assert all(
        run.arguments.selected_project_gateway_secret_ref == reference
        for run in saved_runs
        if run.id != provision_run_id
    )
    assert all("selected_project_gateway_secret_ref" not in run.model_dump_json() for run in saved_runs)
    assert len(mock_launcher.queued_calls) == 3
    for payload in mock_launcher.queued_calls[1:]:
        secrets = payload["execution_context_json"]["start_benchmark_request"]["contract"]["secrets"]
        assert secrets == expected_secrets
        assert "project-gateway-key" not in str(payload)


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.description(
    "A project whose key Tracker collected hands Tracker's copy over once, and a key with no Tracker copy gets the 409."
)
def test_collected_project_hands_its_key_to_the_project_service(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    gateway_api: GatewayAPI,
    vals_org: Org,
    project_service_api: ProjectServiceAPI,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    created = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert created.status_code == 200, created.text
    (project,) = project_service.projects()
    project_service.rows[str(project.id)]["gateway_key_id"] = str(gateway_api.key_id)
    project_service_api.held = True

    for _ in range(2):
        response = client.post("/start-benchmark", json=_start_request(contract, "blog"))
        assert response.status_code == 200, response.text

    assert project_service_api.hand_overs == [{"gateway_key_id": str(gateway_api.key_id), "secret": "mgwk_held"}]
    reference = f"valkyrie/tenants/{TEST_ORG_ID}/projects/gateway-keys/{gateway_api.key_id}"
    secrets = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]["contract"]["secrets"]
    assert (secrets["MODEL_GATEWAY_URL"], secrets["MODEL_GATEWAY_API_KEY"]) == (reference, reference)
    assert "mgwk_held" not in str(mock_launcher.queued_calls)
    assert gateway_api.collections == []
    project_service_api.held, project_service_api.refuse_hand_over = True, True
    refused = client.post("/start-benchmark", json=_start_request(contract, "blog"))
    assert refused.status_code == 409, refused.text
    assert "Secret is not for the project's Gateway key for project 'blog'" in refused.text
    project_service.rows[str(project.id)]["gateway_key_id"] = str(uuid4())
    project_service_api.held, project_service_api.refuse_hand_over = True, False
    uncopied = client.post("/start-benchmark", json=_start_request(contract, "blog"))
    assert uncopied.status_code == 409, uncopied.text
    assert "Gateway key was collected elsewhere for project 'blog'" in uncopied.text


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.description(
    "A collected project whose key ID write failed gets its key ID from the Gateway request and hands its copy over."
)
def test_collected_project_without_a_key_id_recovers_it_from_the_gateway_request(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    gateway_api: GatewayAPI,
    vals_org: Org,
    project_service_api: ProjectServiceAPI,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    created = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert created.status_code == 200, created.text
    project_service_api.held = True

    response = client.post("/start-benchmark", json=_start_request(contract, "blog"))

    assert response.status_code == 200, response.text
    assert project_service_api.hand_overs == [{"gateway_key_id": str(gateway_api.key_id), "secret": "mgwk_held"}]
    (project,) = project_service.projects()
    assert project.gateway_key_id == gateway_api.key_id


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.description(
    "A run started with `own` model keys skips the project Gateway key and keeps the caller's secrets, and the choice is saved on the run."
)
def test_own_model_keys_skip_the_project_gateway_key(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    gateway_api: GatewayAPI,
    vals_org: Org,
    project_service_api: ProjectServiceAPI,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    created = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert created.status_code == 200, created.text
    supplied = {"ANTHROPIC_API_KEY": "ANTHROPIC_API_KEY"}

    response = client.post(
        "/start-benchmark",
        json={**_start_request(contract.model_copy(update={"secrets": supplied}), "blog"), "model_keys": "own"},
    )

    assert response.status_code == 200, response.text
    assert project_service_api.mints == []
    (call,) = mock_launcher.queued_calls
    assert call["execution_context_json"]["start_benchmark_request"]["contract"]["secrets"] == supplied
    (run,) = database_session.exec(select(Benchmark)).all()
    assert run.arguments.model_keys == "own"
    assert run.arguments.selected_project_gateway_secret_ref is None


@pytest.mark.description("An org that must use the Gateway cannot start a run with `own` model keys.")
def test_own_model_keys_are_refused_for_a_gateway_only_org(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    vals_org: Org,
) -> None:
    monkeypatch.setattr("tracker.services.gateway.tokens.PASSKEY_ORGS", frozenset({"vals.ai"}))

    response = client.post("/start-benchmark", json={**_start_request(contract, None), "model_keys": "own"})

    assert response.status_code == 400, response.text
    assert response.json()["detail"] == "Runs in vals.ai must use Vals-provided model keys"
    assert database_session.exec(select(Benchmark)).all() == []
    assert mock_launcher.queued_calls == []


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.description(
    "A project service that cannot be reached on the mint answers 503 and frees the project row, and the next start mints and binds the key."
)
def test_project_service_drop_is_503_and_the_next_start_mints(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    gateway_api: GatewayAPI,
    vals_org: Org,
    project_service_api: ProjectServiceAPI,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    created = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert created.status_code == 200, created.text
    project_service_api.failures["POST"] = 1

    response = client.post("/start-benchmark", json=_start_request(contract, "blog"))

    assert response.status_code == 503, response.text
    assert "Project service unavailable for project 'blog', try again" in response.text
    assert (project_service_api.mints, mock_launcher.queued_calls) == ([], [])
    (project,) = project_service.projects()
    assert project.gateway_key_id is None

    response = client.post("/start-benchmark", json=_start_request(contract, "blog"))
    assert response.status_code == 200, response.text
    assert len(project_service_api.mints) == 1
    (project,) = project_service.projects()
    assert project.gateway_key_id == gateway_api.key_id
    assert len(mock_launcher.queued_calls) == 1


@pytest.mark.description(
    "A non-Vals org gets an automatic project Gateway key in `automatic` mode and keeps supplied references in `manual` mode."
)
@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.parametrize("mode", ["automatic", "manual"])
def test_other_org_project_creation_and_run_follow_gateway_mode(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    gateway_api: GatewayAPI,
    project_service: MockProjectRoutes,
    project_service_api: Any,
    mode: str,
) -> None:
    from tracker.aws.secrets import SecretsManagerStore

    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", mode)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    supplied = {"MODEL_GATEWAY_URL": "caller-url", "MODEL_GATEWAY_API_KEY": "caller-key"}

    if mode == "manual":

        async def no_gateway_storage(
            _self: SecretsManagerStore, _name: str, _value: str, *, tags: dict[str, str]
        ) -> None:
            raise AssertionError("manual mode must not store a Gateway key")

        monkeypatch.delenv("MODEL_GATEWAY_URL")
        monkeypatch.delenv("MODEL_GATEWAY_MACHINE_API_KEY")
        monkeypatch.setattr(SecretsManagerStore, "put", no_gateway_storage)
        created = client.post("/projects", json=_BLOG)
        assert created.status_code == 200, created.text
        (project,) = project_service.projects()
        assert (project.gateway_request_id, project.gateway_key_id) == (None, None)

        response = client.post(
            "/start-benchmark",
            json=_start_request(contract.model_copy(update={"secrets": supplied}), "blog"),
        )

        assert response.status_code == 200, response.text
        assert gateway_api.paths == []
        assert len(mock_launcher.queued_calls) == 1
        assert (
            mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]["contract"]["secrets"]
            == supplied
        )
        stored = project_service.project(project.id)
        assert stored is not None and (stored.gateway_request_id, stored.gateway_key_id) == (None, None)
        return

    created = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert created.status_code == 200, created.text
    (project,) = project_service.projects()
    assert project.gateway_request_id == gateway_api.request_id

    response = client.post(
        "/start-benchmark",
        json=_start_request(contract.model_copy(update={"secrets": supplied}), "blog"),
    )

    assert response.status_code == 200, response.text
    assert len(project_service_api.mints) == 1
    stored = project_service.project(project.id)
    assert stored is not None and stored.gateway_key_id == gateway_api.key_id
    assert len(mock_launcher.queued_calls) == 1


@pytest.mark.usefixtures("active_executor_release")
def test_pending_gateway_approval_does_not_start_a_selected_project(
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    gateway_api: GatewayAPI,
    vals_org: Org,
) -> None:
    gateway_api.status = "pending"
    created = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert created.status_code == 200, created.text
    response = client.post("/start-benchmark", json=_start_request(contract, "blog"))
    assert response.status_code == 409, response.text
    assert response.json()["detail"] == "Gateway key request is pending for project 'blog'"
    assert database_session.exec(select(Benchmark)).all() == []
    assert database_session.exec(select(Task)).all() == []
    assert mock_launcher.queued_calls == []
    assert gateway_api.collections == []


@pytest.mark.description("An existing project without a gateway binding needs one set explicitly.")
def test_unbound_existing_project_requires_explicit_gateway_binding(
    database_session: Session,
    contract: AgentContractRequest,
    vals_org: Org,
    project_service: MockProjectRoutes,
) -> None:
    project = Project(
        org_id=TEST_ORG_ID,
        handle="old-project",
        name="Old Project",
        spend_type=SpendType.INTERNAL,
        subcategory="blog",
    )
    project_service.seed(project)

    response = client.post("/start-benchmark", json=_start_request(contract, "old-project"))

    assert response.status_code == 409, response.text
    assert response.json()["detail"] == (
        "Project 'old-project' has no Gateway key request; configure its Gateway binding before starting a run"
    )
    assert database_session.exec(select(Benchmark)).all() == []


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.parametrize("final_status", [BenchmarkStatus.ERROR, BenchmarkStatus.STOPPED])
async def test_start_links_the_project_and_the_link_is_unchanged_when_the_run_status_becomes_error_or_stopped(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    google_report: Project,
    final_status: BenchmarkStatus,
) -> None:
    starter = RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"), email="alice@vals.ai")
    monkeypatch.setitem(app.dependency_overrides, get_current_runner, lambda: starter)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

    response = client.post("/start-benchmark", json=_start_request(contract, " google-report-xyz "))

    assert response.status_code == 200, response.text
    assert {key: response.json()["project"][key] for key in _CUSTOMER_PROJECT} == _CUSTOMER_PROJECT
    run_id = UUID(response.json()["benchmark_id"])
    benchmark = database_session.get(Benchmark, run_id)
    assert benchmark is not None
    benchmark.status = final_status
    database_session.add(benchmark)
    database_session.commit()

    (row,) = _link_rows(database_session, run_id)
    assert row.project_id == google_report.id
    assert row.created_by_email == benchmark.started_by_email == "alice@vals.ai"
    metadata = client.get(f"/fetch-benchmark-metadata/{run_id}").json()
    assert {key: metadata["project"][key] for key in _CUSTOMER_PROJECT} == _CUSTOMER_PROJECT


@pytest.mark.usefixtures("active_executor_release")
async def test_start_whose_project_link_cannot_be_inserted_saves_no_run_and_no_tasks(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    router_bench: Project,
) -> None:
    original_add = Session.add

    def refuse_run_project(self: Session, instance: object, *args: Any, **kwargs: Any) -> None:
        if isinstance(instance, RunProject):
            raise RuntimeError("project link cannot be inserted")
        original_add(self, instance, *args, **kwargs)

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    monkeypatch.setattr(Session, "add", refuse_run_project)

    response = client.post("/start-benchmark", json=_start_request(contract, "router-bench"))

    assert response.status_code == 500
    assert database_session.exec(select(Benchmark)).all() == []
    assert database_session.exec(select(Task)).all() == []
    assert database_session.exec(select(RunProject)).all() == []


@pytest.mark.description(
    "Starting a run in an unknown project lists the existing handles and the create flags, and saves no run."
)
def test_start_in_an_unknown_project_is_refused_with_the_handles_that_exist(
    database_session: Session, contract: AgentContractRequest, router_bench: Project, google_report: Project
) -> None:
    response = client.post("/start-benchmark", json=_start_request(contract, "router-bnech"))

    assert response.status_code == 422
    assert response.json()["detail"] == (
        "Project 'router-bnech' does not exist. Existing projects: google-report-xyz, router-bench. "
        "Create it with: valkyrie project create router-bnech --name NAME "
        "--spend-type development|internal|customer --subcategory SUBCATEGORY --budget AMOUNT --budget-reason REASON"
    )
    assert database_session.exec(select(Benchmark)).all() == []


@pytest.mark.description("A start cannot use another org's project.")
def test_start_cannot_use_another_orgs_project(
    database_session: Session, contract: AgentContractRequest, project_service: MockProjectRoutes
) -> None:
    project_service.seed(
        Project(
            org_id=_other_org(database_session).id,
            handle="theirs",
            name="Theirs",
            spend_type=SpendType.INTERNAL,
            subcategory="blog",
        )
    )

    response = client.post("/start-benchmark", json=_start_request(contract, "theirs"))

    assert response.status_code == 422
    assert "Existing projects: none." in response.text
    assert database_session.exec(select(Benchmark)).all() == []


@pytest.mark.usefixtures("active_executor_release")
async def test_runs_started_without_a_project_share_the_organizations_default_project(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

    first = client.post("/start-benchmark", json=_start_request(contract, None))
    second = client.post("/start-benchmark", json=_start_request(contract, None))

    assert first.status_code == 200, first.text
    assert [response.json()["project"]["handle"] for response in (first, second)] == ["default", "default"]

    defaults = [project for project in project_service.projects() if project.handle == "default"]
    assert [(project.spend_type, project.subcategory) for project in defaults] == [
        (SpendType.DEVELOPMENT, "new_benchmark_generation")
    ]

    run_id = UUID(first.json()["benchmark_id"])
    assert [link.project_id for link in _link_rows(database_session, run_id)] == [defaults[0].id]
    assert client.get(f"/fetch-benchmark-metadata/{run_id}").json()["project"]["handle"] == "default"


@pytest.mark.description(
    "Explicitly selecting an implicitly created `default` project in `automatic` mode keeps caller-supplied Gateway secrets."
)
@pytest.mark.usefixtures("active_executor_release")
async def test_selecting_implicit_default_project_keeps_supplied_gateway_secrets_in_automatic_mode(
    monkeypatch: MonkeyPatch,
    contract: AgentContractRequest,
    mock_launcher: Any,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    supplied = {"MODEL_GATEWAY_URL": "caller-url", "MODEL_GATEWAY_API_KEY": "caller-key"}

    implicit = client.post(
        "/start-benchmark",
        json=_start_request(contract.model_copy(update={"secrets": supplied}), None),
    )
    explicit = client.post(
        "/start-benchmark",
        json=_start_request(contract.model_copy(update={"secrets": supplied}), "default"),
    )

    assert implicit.status_code == 200, implicit.text
    assert explicit.status_code == 200, explicit.text
    assert explicit.json()["project"]["handle"] == "default"
    assert (
        mock_launcher.queued_calls[-1]["execution_context_json"]["start_benchmark_request"]["contract"]["secrets"]
        == supplied
    )
    assert [p.gateway_request_id for p in project_service.projects() if p.handle == "default"] == [None]


@pytest.mark.description("A held org gets HTTP 402 and does not mint a project Gateway key when starting a run.")
@pytest.mark.usefixtures("active_executor_release")
def test_held_org_does_not_mint_project_gateway_key(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    gateway_api: GatewayAPI,
    project_service: MockProjectRoutes,
    project_service_api: Any,
) -> None:
    from tracker.repositories.run_hold import RunHoldRepository

    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    created = client.post("/projects", json={**_BLOG, **_BUDGET})
    assert created.status_code == 200, created.text
    (project,) = project_service.projects()
    RunHoldRepository(database_session).hold(TEST_ORG_ID, "Add funds.", datetime.now(UTC))

    response = client.post("/start-benchmark", json=_start_request(contract, "blog"))

    assert response.status_code == 402, response.text
    assert response.json()["detail"] == "Add funds."
    stored = project_service.project(project.id)
    assert stored is not None and stored.gateway_key_id is None
    assert mock_launcher.queued_calls == []


_PROJECT_REQUIRED_DETAIL = (
    "This organization requires a project for every run. Pass --project HANDLE (or project= in the SDK); "
    "create one with: valkyrie project create HANDLE --name NAME "
    "--spend-type development|internal|customer --subcategory SUBCATEGORY"
)


@pytest.fixture
def project_required_org(monkeypatch: MonkeyPatch, database_session: Session) -> Org:
    org = database_session.get(Org, TEST_ORG_ID)
    assert org is not None
    org.requires_project = True
    database_session.add(org)
    database_session.commit()
    identity = RequestIdentity(org=org, email="alice@vals.ai")
    monkeypatch.setitem(app.dependency_overrides, get_current_runner, lambda: identity)
    return org


@pytest.mark.usefixtures("project_required_org")
def test_start_without_a_project_in_an_org_that_requires_one_is_refused_and_saves_no_run(
    database_session: Session, contract: AgentContractRequest
) -> None:
    response = client.post("/start-benchmark", json=_start_request(contract, None))

    assert response.status_code == 422
    assert response.json()["detail"] == _PROJECT_REQUIRED_DETAIL
    assert database_session.exec(select(Benchmark)).all() == []
    assert database_session.exec(select(Task)).all() == []


@pytest.mark.usefixtures("active_executor_release", "project_required_org")
async def test_start_with_a_project_in_an_org_that_requires_one_links_the_project(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    router_bench: Project,
) -> None:
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

    response = client.post("/start-benchmark", json=_start_request(contract, "router-bench"))

    assert response.status_code == 200, response.text
    run_id = UUID(response.json()["benchmark_id"])
    assert [link.project_id for link in _link_rows(database_session, run_id)] == [router_bench.id]


@pytest.mark.description("Retagging a finished run adds a link, and metadata returns the newest one.")
def test_retag_of_a_finished_run_adds_a_link_and_metadata_returns_the_newest(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    router_bench: Project,
    google_report: Project,
) -> None:
    benchmark = _saved_run(database_session, contract)
    database_session.add(
        RunProject(
            benchmark_id=benchmark.id,
            project_id=router_bench.id,
            created_at=datetime.now(UTC) - timedelta(hours=1),
            created_by_email="alice@vals.ai",
        )
    )
    database_session.commit()
    retagger = RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"), email="bob@vals.ai")
    monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: retagger)

    response = client.post(f"/benchmarks/{benchmark.id}/project", json={"project": "google-report-xyz"})

    assert response.status_code == 200, response.text
    assert {key: response.json()[key] for key in _CUSTOMER_PROJECT} == _CUSTOMER_PROJECT
    old, new = _link_rows(database_session, benchmark.id)
    assert (old.project_id, old.created_by_email) == (router_bench.id, "alice@vals.ai")
    assert (new.project_id, new.created_by_email) == (google_report.id, "bob@vals.ai")
    metadata = client.get(f"/fetch-benchmark-metadata/{benchmark.id}").json()
    assert (metadata["project"]["handle"], metadata["project"]["name"]) == ("google-report-xyz", "Google Report XYZ")


@pytest.mark.description("When two project links share a timestamp, the one added last is the run's current project.")
def test_the_last_link_appended_is_the_current_project_when_timestamps_tie(
    database_session: Session, contract: AgentContractRequest, router_bench: Project, google_report: Project
) -> None:
    moved_at = datetime.now(UTC)
    runs = {
        "google-report-xyz": (_saved_run(database_session, contract), [router_bench, google_report]),
        "router-bench": (_saved_run(database_session, contract), [google_report, router_bench]),
    }
    for run, projects in runs.values():
        database_session.add_all(
            RunProject(benchmark_id=run.id, project_id=project.id, created_at=moved_at) for project in projects
        )
    database_session.commit()

    current = {handle: ProjectRepository(database_session).get_for_run(run.id) for handle, (run, _) in runs.items()}

    assert {handle: project.handle if project else None for handle, project in current.items()} == {
        handle: handle for handle in runs
    }


@pytest.mark.description("Retagging into an unknown project is refused and adds no link.")
def test_retag_into_an_unknown_project_is_refused_without_a_link(
    database_session: Session, contract: AgentContractRequest, router_bench: Project
) -> None:
    benchmark = _saved_run(database_session, contract)

    response = client.post(f"/benchmarks/{benchmark.id}/project", json={"project": "router-bnech"})

    assert response.status_code == 422
    assert "Existing projects: router-bench." in response.text
    assert _link_rows(database_session, benchmark.id) == []


@pytest.mark.description("Retagging a missing or other org's run returns 404.")
def test_retag_hides_missing_and_other_org_runs(
    database_session: Session, contract: AgentContractRequest, router_bench: Project
) -> None:
    other_run = _saved_run(database_session, contract, org_id=_other_org(database_session).id)

    for run_id in (uuid4(), other_run.id):
        response = client.post(f"/benchmarks/{run_id}/project", json={"project": "router-bench"})
        assert response.status_code == 404
    assert database_session.exec(select(RunProject)).all() == []


@pytest.mark.description(
    "An archived run leaves the default run list, shows under `archived` and refuses resume until restored."
)
def test_archived_runs_leave_the_default_list_until_restored(
    monkeypatch: MonkeyPatch, database_session: Session, contract: AgentContractRequest
) -> None:
    benchmark = _saved_run(database_session, contract)
    archiver = RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"), email="bob@vals.ai")
    monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: archiver)

    def listed(archived: bool) -> list[str]:
        response = client.get("/fetch-benchmarks", params={"archived": archived})
        assert response.status_code == 200, response.text
        return [row["id"] for row in response.json()["benchmarks"]]

    archived = client.post(f"/benchmarks/{benchmark.id}/archive")
    assert archived.status_code == 200, archived.text
    assert archived.json()["archived_at"] is not None
    assert archived.json()["archived_at"].endswith(("Z", "+00:00"))
    assert (listed(False), listed(True)) == ([], [str(benchmark.id)])

    resumed = client.post(f"/retry-or-resume-benchmark/{benchmark.id}", json={})
    assert resumed.status_code == 409, resumed.text

    restored = client.post(f"/benchmarks/{benchmark.id}/restore")
    assert restored.status_code == 200, restored.text
    assert restored.json()["archived_at"] is None
    assert (listed(False), listed(True)) == ([str(benchmark.id)], [])


@pytest.mark.description("Archiving an active run is refused with 409, and a missing or other org's run returns 404.")
def test_archive_refuses_active_runs_and_hides_other_org_runs(
    database_session: Session, contract: AgentContractRequest
) -> None:
    active = _saved_run(database_session, contract)
    active.status = BenchmarkStatus.IN_PROGRESS
    active.finished_at = None
    database_session.commit()
    other_run = _saved_run(database_session, contract, org_id=_other_org(database_session).id)

    assert client.post(f"/benchmarks/{active.id}/archive").status_code == 409
    for run_id in (uuid4(), other_run.id):
        assert client.post(f"/benchmarks/{run_id}/archive").status_code == 404
        assert client.post(f"/benchmarks/{run_id}/restore").status_code == 404


_ARCHIVED_DETAIL = "Project 'router-bench' is archived, so new runs can't use it; unarchive it first"


@pytest.mark.description("Archiving keeps the project and its run links but hides it from the default list.")
def test_archive_keeps_the_project_and_its_run_links_and_hides_it_from_the_default_list(
    database_session: Session,
    contract: AgentContractRequest,
    router_bench: Project,
    google_report: Project,
    gateway_api: GatewayAPI,
    project_service: MockProjectRoutes,
) -> None:
    running = _saved_run(database_session, contract)
    running.status = BenchmarkStatus.IN_PROGRESS
    request_id, key_id = uuid4(), uuid4()
    router_bench.gateway_request_id, router_bench.gateway_key_id = request_id, key_id
    project_service.seed(router_bench)
    database_session.add(running)
    database_session.add(RunProject(benchmark_id=running.id, project_id=router_bench.id))
    database_session.commit()

    response = client.post("/projects/router-bench/archive")

    assert response.status_code == 200, response.text
    assert response.json()["handle"] == "router-bench"
    assert response.json()["archived_at"] is not None
    assert [project["handle"] for project in client.get("/projects").json()["projects"]] == ["google-report-xyz"]
    archived_list = client.get("/projects", params={"include_archived": True}).json()["projects"]
    assert [(project["handle"], project["archived_at"] is not None) for project in archived_list] == [
        ("google-report-xyz", False),
        ("router-bench", True),
    ]
    (link,) = _link_rows(database_session, running.id)
    assert link.project_id == router_bench.id
    stored = database_session.get(Benchmark, running.id)
    assert stored is not None and stored.status == BenchmarkStatus.IN_PROGRESS
    project = project_service.project(router_bench.id)
    assert project is not None and (project.gateway_request_id, project.gateway_key_id) == (request_id, key_id)
    assert gateway_api.paths == []


@pytest.mark.description("Unarchiving lists the project again.")
def test_unarchive_lists_the_project_again(database_session: Session, router_bench: Project) -> None:
    assert client.post("/projects/router-bench/archive").status_code == 200

    response = client.post("/projects/router-bench/unarchive")

    assert response.status_code == 200, response.text
    assert response.json()["archived_at"] is None
    assert [project["handle"] for project in client.get("/projects").json()["projects"]] == ["router-bench"]


@pytest.mark.description("Repeated archive and unarchive calls return the project unchanged.")
def test_archive_and_unarchive_return_the_project_as_it_is_when_repeated(
    database_session: Session, router_bench: Project
) -> None:
    first = client.post("/projects/router-bench/archive").json()["archived_at"]

    assert client.post("/projects/router-bench/archive").json()["archived_at"] == first
    assert client.post("/projects/router-bench/unarchive").json()["archived_at"] is None
    assert client.post("/projects/router-bench/unarchive").json()["archived_at"] is None


@pytest.mark.description("Archive and unarchive return 404 for unknown and other org projects.")
@pytest.mark.parametrize("action", ["archive", "unarchive"])
def test_archive_and_unarchive_hide_unknown_and_other_org_projects(
    database_session: Session, action: str, project_service: MockProjectRoutes
) -> None:
    other = Project(
        org_id=_other_org(database_session).id,
        handle="theirs",
        name="Theirs",
        spend_type=SpendType.INTERNAL,
        subcategory="blog",
    )
    project_service.seed(other)

    for handle in ("missing", "theirs"):
        response = client.post(f"/projects/{handle}/{action}")
        assert response.status_code == 404
    stored = project_service.project(other.id)
    assert stored is not None and stored.archived_at is None


@pytest.mark.usefixtures("active_executor_release")
async def test_start_in_an_archived_project_is_refused_with_its_handle_and_accepted_after_unarchive(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    router_bench: Project,
) -> None:
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    assert client.post("/projects/router-bench/archive").status_code == 200

    refused = client.post("/start-benchmark", json=_start_request(contract, "router-bench"))

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"] == _ARCHIVED_DETAIL
    assert database_session.exec(select(Benchmark)).all() == []
    assert database_session.exec(select(RunProject)).all() == []

    assert client.post("/projects/router-bench/unarchive").status_code == 200
    accepted = client.post("/start-benchmark", json=_start_request(contract, "router-bench"))

    assert accepted.status_code == 200, accepted.text
    (link,) = _link_rows(database_session, UUID(accepted.json()["benchmark_id"]))
    assert link.project_id == router_bench.id


@pytest.mark.description("Suggestions for an unknown project leave out archived handles.")
def test_start_in_an_unknown_project_leaves_archived_handles_out_of_the_suggestions(
    database_session: Session, contract: AgentContractRequest, router_bench: Project, google_report: Project
) -> None:
    assert client.post("/projects/router-bench/archive").status_code == 200

    response = client.post("/start-benchmark", json=_start_request(contract, "router-bnech"))

    assert response.status_code == 422
    assert "Existing projects: google-report-xyz. " in response.json()["detail"]


@pytest.mark.description("Retagging into an archived project is refused and adds no link.")
def test_retag_into_an_archived_project_is_refused_without_a_link(
    database_session: Session, contract: AgentContractRequest, router_bench: Project
) -> None:
    benchmark = _saved_run(database_session, contract)
    assert client.post("/projects/router-bench/archive").status_code == 200

    response = client.post(f"/benchmarks/{benchmark.id}/project", json={"project": "router-bench"})

    assert response.status_code == 409, response.text
    assert response.json()["detail"] == _ARCHIVED_DETAIL
    assert _link_rows(database_session, benchmark.id) == []


@pytest.mark.description("Retrying or resuming a run in an archived project is refused and leaves the run unchanged.")
@pytest.mark.parametrize("query", ["", "?retry=true"])
def test_retry_or_resume_of_a_run_in_an_archived_project_is_refused_without_changing_the_run(
    database_session: Session, contract: AgentContractRequest, router_bench: Project, query: str
) -> None:
    benchmark = _saved_run(database_session, contract)
    benchmark.status = BenchmarkStatus.STOPPED
    database_session.add(benchmark)
    database_session.add(RunProject(benchmark_id=benchmark.id, project_id=router_bench.id))
    database_session.commit()
    assert client.post("/projects/router-bench/archive").status_code == 200

    response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}{query}")

    assert response.status_code == 409, response.text
    assert response.json()["detail"] == _ARCHIVED_DETAIL
    database_session.expire_all()
    stored = database_session.get(Benchmark, benchmark.id)
    assert stored is not None and stored.status == BenchmarkStatus.STOPPED


def _record_service_calls_and_admission_locks(monkeypatch: MonkeyPatch, project: Project) -> list[str]:
    events: list[str] = []
    row = project.model_dump(mode="json", exclude={"org_id"})

    def handle(request: httpx.Request) -> httpx.Response:
        events.append("service")
        if request.url.path.endswith("/projects"):
            return httpx.Response(200, json={"projects": [row]})
        return httpx.Response(200, json=row)

    reader = ProjectServiceClient(httpx.Client(base_url="http://projects", transport=httpx.MockTransport(handle)))
    monkeypatch.setattr(project_repository, "project_service", lambda: reader)
    admission = ExecutorReleaseRepository.admission

    def locked_admission(self: ExecutorReleaseRepository, *, for_update: bool = False, for_share: bool = False) -> Any:
        if for_update or for_share:
            events.append("lock")
        return admission(self, for_update=for_update, for_share=for_share)

    monkeypatch.setattr(ExecutorReleaseRepository, "admission", locked_admission)
    return events


def _no_service_call_under_the_lock(events: list[str]) -> bool:
    return "service" in events and "lock" in events and "service" not in events[events.index("lock") :]


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.description(
    "With reads on, a retry or resume reads its project from the service inside recovery before it takes the run admission lock."
)
@pytest.mark.parametrize("query", ["", "?retry=true"])
def test_retry_or_resume_reads_the_project_service_before_the_admission_lock(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    router_bench: Project,
    query: str,
) -> None:
    benchmark = _saved_run(database_session, contract)
    benchmark.status = BenchmarkStatus.STOPPED
    benchmark.arguments = benchmark.arguments.model_copy(update={"sandbox_provider_secret_name": "provider-secret"})
    database_session.add(benchmark)
    database_session.add(RunProject(benchmark_id=benchmark.id, project_id=router_bench.id))
    database_session.commit()
    monkeypatch.setattr(main_module, "reset_to_in_progress_status", lambda *_args, **_kwargs: ["task_0"])
    events = _record_service_calls_and_admission_locks(monkeypatch, router_bench)
    apply_recovery = main_module._apply_recovery

    def recorded_recovery(*args: Any, **kwargs: Any) -> Any:
        events.append("recovery")
        return apply_recovery(*args, **kwargs)

    monkeypatch.setattr(main_module, "_apply_recovery", recorded_recovery)

    response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}{query}")

    assert response.status_code == 200, response.text
    assert _no_service_call_under_the_lock(events[events.index("recovery") :]), events


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.description(
    "With reads on, an admitted start reads its project from the service before it takes the run admission lock."
)
def test_admitted_start_reads_the_project_service_before_the_admission_lock(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    router_bench: Project,
) -> None:
    events = _record_service_calls_and_admission_locks(monkeypatch, router_bench)
    lock_admission = BenchmarkRepository.lock_admission

    def record_run_lock(repository: BenchmarkRepository, benchmark_id: UUID) -> None:
        events.append("lock")
        lock_admission(repository, benchmark_id)

    monkeypatch.setattr(BenchmarkRepository, "lock_admission", record_run_lock)
    request = RunExecutionRequest.model_validate(_start_request(contract, None) | {"admission_id": str(uuid4())})
    benchmark = Benchmark(
        org_id=TEST_ORG_ID, name="swebench", arguments=AWSBenchmarkArguments(contract=contract, concurrency=1)
    )

    _ = main_module._commit_start(
        bind=database_session.get_bind(),
        benchmark_json=benchmark.model_dump_json(),
        request=request.model_copy(update={"priority": 0}),
        dispatch_id=uuid4(),
        task_ids=["task_0"],
        queue_pool_id=None,
        telemetry_context={"request_id": "admitted-start", "trace_headers": {}},
        issued_keys=(),
        project_id=router_bench.id,
        selected_project_gateway_root=False,
    )

    assert _no_service_call_under_the_lock(events), events
    database_session.expire_all()
    link = database_session.exec(select(RunProject).where(RunProject.benchmark_id == benchmark.id)).one()
    assert link.project_id == router_bench.id


@pytest.mark.description(
    "Retrying or resuming a run whose linked project the service answers 404 for raises `LookupError` and leaves the run unchanged."
)
@pytest.mark.parametrize("query", ["", "?retry=true"])
def test_retry_or_resume_of_a_run_whose_project_the_service_lost_fails_without_changing_the_run(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    router_bench: Project,
    query: str,
) -> None:
    benchmark = _saved_run(database_session, contract)
    benchmark.status = BenchmarkStatus.STOPPED
    database_session.add(benchmark)
    database_session.add(RunProject(benchmark_id=benchmark.id, project_id=router_bench.id))
    database_session.commit()
    service = ProjectServiceClient(
        httpx.Client(base_url="http://projects", transport=httpx.MockTransport(lambda _request: httpx.Response(404)))
    )
    monkeypatch.setattr(project_repository_module, "project_service", lambda: service)

    with pytest.raises(LookupError, match=str(router_bench.id)):
        _ = client.post(f"/retry-or-resume-benchmark/{benchmark.id}{query}")

    database_session.expire_all()
    stored = database_session.get(Benchmark, benchmark.id)
    assert stored is not None and stored.status == BenchmarkStatus.STOPPED


def _archive_in_the_background(project_service: MockProjectRoutes, project: Project) -> None:
    project_service.rows[str(project.id)]["archived_at"] = datetime.now(UTC).isoformat()


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.description(
    "A completed lookup does not hide a recreated project during admission or automatic Gateway key preparation."
)
@pytest.mark.parametrize("mode", ["provision", "automatic"])
async def test_recreated_project_starts_after_a_completed_lookup(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    router_bench: Project,
    project_service: MockProjectRoutes,
    vals_org: Org,
    gateway_api: GatewayAPI,
    project_service_api: ProjectServiceAPI,
    mode: str,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", mode)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    minted = f"valkyrie/tenants/{TEST_ORG_ID}/projects/gateway-keys/{gateway_api.key_id}"
    stored = {
        minted: json.dumps({"MODEL_GATEWAY_API_KEY": "project-gateway-key"}),
        "provider-secret": json.dumps(
            {
                "DAYTONA_API_KEY": "test-key",
                "DAYTONA_API_URL": "https://app.daytona.io/api",
                "DAYTONA_ORGANIZATION_ID": "test-organization",
                "DAYTONA_TARGET": "us",
            }
        ),
    }

    async def put_secret(_self: SecretsManagerStore, name: str, value: str, *, tags: dict[str, str]) -> None:
        stored[name] = value

    async def get_secret(_self: SecretsManagerStore, name: str) -> Any:
        if name not in stored:
            raise SecretNotFoundError(name)
        return json.loads(stored[name])

    monkeypatch.setattr(SecretsManagerStore, "put", put_secret)
    monkeypatch.setattr(SecretsManagerStore, "get", get_secret)
    cached = await main_module.preliminary_projects.get(
        ProjectRepository(database_session), vals_org.id, router_bench.handle
    )
    assert cached.id == router_bench.id
    del project_service.rows[str(router_bench.id)]
    replacement = router_bench.model_copy(update={"id": uuid4(), "gateway_request_id": gateway_api.request_id})
    project_service.seed(replacement)

    response = client.post("/start-benchmark", json=_start_request(contract, router_bench.handle))

    assert response.status_code == 200, response.text
    links = database_session.exec(select(RunProject)).all()
    assert [link.project_id for link in links] == [replacement.id]
    assert gateway_api.collections == []
    assert len(project_service_api.mints) == (1 if mode == "automatic" else 0)


@pytest.mark.usefixtures("active_executor_release")
@pytest.mark.description("Admission refuses a project archived after its preliminary lookup and saves no run.")
async def test_start_whose_project_is_archived_after_the_lookup_is_refused_and_saves_nothing(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    router_bench: Project,
    project_service: MockProjectRoutes,
) -> None:
    looked_up = main_module.find_project

    def archive_after_lookup(repository: ProjectRepository, org_id: UUID, handle: str) -> Project:
        project = looked_up(repository, org_id, handle)
        _archive_in_the_background(project_service, router_bench)
        return project

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    monkeypatch.setattr("tracker.api.projects.find_project", archive_after_lookup)

    response = client.post("/start-benchmark", json=_start_request(contract, "router-bench"))

    assert response.status_code == 409, response.text
    assert response.json()["detail"] == _ARCHIVED_DETAIL
    assert database_session.exec(select(Benchmark)).all() == []
    assert database_session.exec(select(Task)).all() == []
    assert database_session.exec(select(RunProject)).all() == []


@pytest.mark.description("A retry whose project is archived mid request is refused and leaves the run unchanged.")
async def test_retry_whose_project_is_archived_after_the_first_check_is_refused_without_changing_the_run(
    monkeypatch: MonkeyPatch,
    database_session: Session,
    contract: AgentContractRequest,
    mock_launcher: Any,
    router_bench: Project,
    project_service: MockProjectRoutes,
) -> None:
    benchmark = _saved_run(database_session, contract)
    benchmark.status = BenchmarkStatus.STOPPED
    database_session.add(benchmark)
    database_session.add(RunProject(benchmark_id=benchmark.id, project_id=router_bench.id))
    database_session.commit()

    def archive_after_check(project: Project) -> Project:
        checked = reject_archived_project(project)
        _archive_in_the_background(project_service, router_bench)
        return checked

    monkeypatch.setattr(main_module, "reject_archived_project", archive_after_check)
    monkeypatch.setattr(main_module, "reset_to_in_progress_status", lambda *_args, **_kwargs: ["task_0"])

    response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}?retry=true")

    assert response.status_code == 409, response.text
    assert response.json()["detail"] == _ARCHIVED_DETAIL
    database_session.expire_all()
    stored = database_session.get(Benchmark, benchmark.id)
    assert stored is not None and stored.status == BenchmarkStatus.STOPPED


@pytest.mark.description("Runs without a project get their own default project whatever names other projects hold.")
@pytest.mark.parametrize(
    ("taken", "expected"),
    [
        (["Default"], "Default (default)"),
        (["Default", "Default (default)"], "Default (default 2)"),
    ],
)
def test_runs_without_a_project_get_their_own_default_project_whatever_names_others_hold(
    database_session: Session,
    taken: list[str],
    expected: str,
    project_service: MockProjectRoutes,
) -> None:
    others = [
        Project(
            org_id=TEST_ORG_ID,
            handle=f"team-{index}",
            name=name,
            spend_type=SpendType.DEVELOPMENT,
            subcategory="new_benchmark_generation",
        )
        for index, name in enumerate(taken)
    ]
    project_service.seed(*others)

    project = ProjectRepository(database_session).get_or_create_default(TEST_ORG_ID, "alice@vals.ai")

    assert (project.handle, project.name) == ("default", expected)
    assert ProjectRepository(database_session).get_or_create_default(TEST_ORG_ID, None).id == project.id


@pytest.mark.description(
    "The project service keeps the first Gateway key ID Tracker's hand-over path sets and returns that ID."
)
def test_the_project_service_keeps_the_first_gateway_key_id(project_service: MockProjectRoutes) -> None:
    project = Project(org_id=TEST_ORG_ID, handle="keyed", name="keyed", spend_type=SpendType.DEVELOPMENT)
    project_service.seed(project)
    first, second = uuid4(), uuid4()

    assert project_repository.project_service().set_gateway_key(TEST_ORG_ID, project.id, first) == first
    assert project_repository.project_service().set_gateway_key(TEST_ORG_ID, project.id, second) == first
    stored = project_service.project(project.id)
    assert stored is not None and stored.gateway_key_id == first
