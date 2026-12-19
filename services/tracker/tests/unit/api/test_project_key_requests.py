import json
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import HTTPException
from pytest import MonkeyPatch
from sqlmodel import Session

import tracker.repositories.project as project_repository
from tests.project_service import MockProjectRoutes
from tests.unit.api.test_project_limit_requests import HUMAN, client
from tests.unit.api.test_project_limit_requests import descope as descope
from tests.unit.api.test_project_limit_requests import project as project
from tests.utils import TEST_ORG_ID
from tracker.api import projects as projects_api
from tracker.auth.identity import RequestIdentity
from tracker.clients.projects import ProjectServiceClient
from tracker.database.models import Org, Project
from tracker.types import NewProjectRequest

RECORD = {
    "id": str(uuid4()),
    "limit_dollars": "300",
    "reason": "3 runs",
    "status": "pending",
    "requested_by_email": "alice@vals.ai",
    "decided_by_email": None,
    "created_at": "2026-11-27T12:00:00Z",
    "decided_at": None,
}
REQUESTER = {"requested_by_email": "alice@vals.ai"}


class KeyRequestRoutes:
    def __init__(self, routes: MockProjectRoutes) -> None:
        self.routes = routes
        self.sent: list[httpx.Request] = []
        self.status = 200
        self.queue: list[dict[str, object]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        if "/key-requests" not in request.url.path:
            return self.routes.handle(request)
        self.sent.append(request)
        if request.url.path == "/key-requests":
            return httpx.Response(200, json=self.queue)
        return httpx.Response(self.status, json=RECORD | {"project_id": request.url.path.split("/")[4]})


@pytest.fixture
def key_requests(monkeypatch: MonkeyPatch, project_service: MockProjectRoutes) -> KeyRequestRoutes:
    routes = KeyRequestRoutes(project_service)
    service = ProjectServiceClient(
        httpx.Client(base_url="http://projects", transport=httpx.MockTransport(routes.handle))
    )
    monkeypatch.setattr(project_repository, "project_service", lambda: service)
    return routes


def _make_platform_admin(descope: MagicMock) -> None:
    descope.mgmt.user.load_by_user_id.return_value["user"]["roleNames"] = ["platform-operator"]


@pytest.mark.parametrize(("owner", "reason"), [("projects", "3 runs"), ("projects", None), ("gateway", "3 runs")])
@pytest.mark.description(
    "Project creation files with one key request owner. Only the Gateway path sets the project limit before approval."
)
def test_project_create_files_its_key_request_with_one_owner(
    database_session: Session,
    project_service: MockProjectRoutes,
    key_requests: KeyRequestRoutes,
    monkeypatch: MonkeyPatch,
    owner: str,
    reason: str | None,
) -> None:
    if reason is None:
        database_session.get_one(Org, TEST_ORG_ID).name = "external"
    gateway_request_id = uuid4()
    gateway_calls: list[object] = []

    async def request_from_gateway(*call: object) -> UUID:
        gateway_calls.append(call)
        return gateway_request_id

    def requests_key(_: Org) -> bool:
        return True

    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", owner)
    monkeypatch.setattr(projects_api, "requests_project_gateway_key", requests_key)
    monkeypatch.setattr(projects_api, "request_project_gateway_key", request_from_gateway)
    key_requests.status = 201

    created = projects_api.create_project(
        NewProjectRequest.model_validate(
            {"handle": "blog", "name": "Blog", "spend_type": "internal", "subcategory": "blog"}
            | {"budget": "2000", "budget_reason": reason}
        ),
        project_repository.ProjectRepository(database_session),
        RequestIdentity(org=database_session.get_one(Org, TEST_ORG_ID), email="alice@vals.ai"),
    )

    filed = [(sent.method, sent.url.path, json.loads(sent.content)) for sent in key_requests.sent]
    held = project_service.rows[str(created.id)].get("gateway_request_id")
    if owner == "projects":
        body = {
            "limit_dollars": "2000",
            "reason": reason or "Project blog initial budget",
            "requested_by_email": "alice@vals.ai",
        }
        assert filed == [("POST", f"/orgs/{TEST_ORG_ID}/projects/{created.id}/key-requests", body)]
        assert str(created.id) not in project_service.limits
        assert f"/orgs/{TEST_ORG_ID}/projects/{created.id}/limit" not in project_service.requests
        assert (len(gateway_calls), held) == (0, None)
    else:
        saved = project_service.limits[str(created.id)]
        assert (saved["limit_dollars"], saved["reason"]) == ("2000", reason)
        assert (filed, len(gateway_calls), held) == ([], 1, str(gateway_request_id))


@pytest.mark.usefixtures("database_session")
@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.description(
    "Only a platform admin decides a key request. Their decision reaches the project service with their email, "
    "and anyone else gets 403 with nothing sent."
)
def test_only_a_platform_admin_decides_a_key_request(
    project: Project, descope: MagicMock, key_requests: KeyRequestRoutes, admin: bool
) -> None:
    if admin:
        _make_platform_admin(descope)
    request_id = uuid4()

    response = client.post(f"/projects/by-id/{project.id}/key-requests/{request_id}/approve", headers=HUMAN)

    sent = [(item.url.path, json.loads(item.content)) for item in key_requests.sent]
    if admin:
        path = f"/orgs/{TEST_ORG_ID}/projects/{project.id}/key-requests/{request_id}/approve"
        assert (response.status_code, sent) == (200, [(path, {"decided_by_email": "alice@vals.ai"})])
        assert response.json()["id"] == RECORD["id"]
    else:
        assert (response.status_code, sent) == (403, [])


@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.description(
    "Only a platform admin lists every org's key requests, each with its organization's name and the status filter."
)
def test_only_a_platform_admin_lists_key_requests(
    database_session: Session, project: Project, descope: MagicMock, key_requests: KeyRequestRoutes, admin: bool
) -> None:
    if admin:
        _make_platform_admin(descope)
    key_requests.queue = [
        RECORD
        | {
            "project_id": str(project.id),
            "org_id": str(TEST_ORG_ID),
            "project_name": project.name,
            "project_archived": False,
            "key_id": None,
            "has_project_limit": False,
        }
    ]

    response = client.get("/key-requests", params={"status": "pending"}, headers=HUMAN)

    sent = [(item.url.path, item.url.params.get("status")) for item in key_requests.sent]
    if admin:
        assert (response.status_code, sent) == (200, [("/key-requests", "pending")])
        assert [(item["id"], item["organization"]) for item in response.json()] == [
            (RECORD["id"], database_session.get_one(Org, TEST_ORG_ID).name)
        ]
    else:
        assert (response.status_code, sent) == (403, [])


@pytest.mark.parametrize("owner", ["projects", "gateway"])
@pytest.mark.description(
    "A key request that fails at project create leaves the project saved with no key, under either owner. "
    "The project service's failure answers 503 and names the route that files it again."
)
def test_a_failed_key_request_at_create_keeps_the_project_without_a_key(
    database_session: Session,
    project_service: MockProjectRoutes,
    key_requests: KeyRequestRoutes,
    monkeypatch: MonkeyPatch,
    owner: str,
) -> None:
    async def gateway_down(*_: object) -> UUID:
        raise httpx.ConnectError("down")

    def requests_key(_: Org) -> bool:
        return True

    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", owner)
    monkeypatch.setattr(projects_api, "requests_project_gateway_key", requests_key)
    monkeypatch.setattr(projects_api, "request_project_gateway_key", gateway_down)
    key_requests.status = 503

    with pytest.raises((httpx.HTTPError, HTTPException)) as failure:
        _ = projects_api.create_project(
            NewProjectRequest.model_validate(
                {"handle": "blog", "name": "Blog", "spend_type": "internal", "subcategory": "blog"}
                | {"budget": "300", "budget_reason": "3 runs"}
            ),
            project_repository.ProjectRepository(database_session),
            RequestIdentity(org=database_session.get_one(Org, TEST_ORG_ID), email="alice@vals.ai"),
        )

    (row,) = [row for row in project_service.rows.values() if row["handle"] == "blog"]
    assert (row.get("gateway_key_id"), row.get("gateway_request_id")) == (None, None)
    assert len(key_requests.sent) == (1 if owner == "projects" else 0)
    if owner == "projects":
        assert row["id"] not in project_service.limits
        assert isinstance(failure.value, HTTPException)
        assert failure.value.status_code == 503
        assert f"POST /projects/by-id/{row['id']}/key-requests" in failure.value.detail


@pytest.mark.description(
    "A member retries a keyless project's request with their email, even if a legacy Gateway request remains."
)
def test_a_member_files_the_key_request_again(
    database_session: Session,
    project: Project,
    descope: MagicMock,
    key_requests: KeyRequestRoutes,
    monkeypatch: MonkeyPatch,
    project_service: MockProjectRoutes,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")
    monkeypatch.setattr(projects_api, "requests_project_gateway_key", lambda _: True)
    project_service.rows[str(project.id)]["gateway_request_id"] = str(uuid4())
    key_requests.status = 201
    body = {"limit_dollars": "300", "reason": "3 runs"}

    response = client.post(f"/projects/by-id/{project.id}/key-requests", json=body, headers=HUMAN)

    assert (response.status_code, response.json()["id"]) == (201, RECORD["id"]), response.text
    assert [(sent.method, sent.url.path, json.loads(sent.content)) for sent in key_requests.sent] == [
        ("POST", f"/orgs/{TEST_ORG_ID}/projects/{project.id}/key-requests", body | REQUESTER)
    ]


@pytest.mark.parametrize(
    "held_by",
    ["the Gateway owning key requests", "an org that gets no project keys"],
)
@pytest.mark.description(
    "Filing returns 409 while Gateway owns requests or the organization does not receive project keys."
)
def test_filing_again_never_adds_a_second_owner(
    database_session: Session,
    project: Project,
    descope: MagicMock,
    key_requests: KeyRequestRoutes,
    monkeypatch: MonkeyPatch,
    held_by: str,
) -> None:
    monkeypatch.setattr(
        projects_api, "requests_project_gateway_key", lambda _: held_by != "an org that gets no project keys"
    )
    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")
    if held_by == "the Gateway owning key requests":
        monkeypatch.delenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER")

    response = client.post(
        f"/projects/by-id/{project.id}/key-requests", json={"limit_dollars": "300", "reason": "3 runs"}, headers=HUMAN
    )

    assert (response.status_code, key_requests.sent) == (409, []), response.text


@pytest.mark.description(
    "A member of another org only gets 404 filing a key request for this org's project, and nothing is sent."
)
def test_a_member_of_another_org_cannot_file_a_key_request(
    database_session: Session,
    project: Project,
    descope: MagicMock,
    key_requests: KeyRequestRoutes,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")
    monkeypatch.setattr(projects_api, "requests_project_gateway_key", lambda _: True)
    database_session.add(Org(name="org-b"))
    database_session.commit()
    descope.mgmt.user.load_by_user_id.return_value["user"]["userTenants"] = [{"tenantId": "org-b"}]

    response = client.post(
        f"/projects/by-id/{project.id}/key-requests", json={"limit_dollars": "300", "reason": "3 runs"}, headers=HUMAN
    )

    assert (response.status_code, response.json()["detail"]) == (404, f"Project '{project.id}' not found")
    assert key_requests.sent == []
