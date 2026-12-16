import json
from unittest.mock import MagicMock
from uuid import uuid4

import httpx
import pytest
from pytest import MonkeyPatch
from sqlmodel import Session

import tracker.repositories.project as project_repository
from tracker import audit
from tests.project_service import MockProjectRoutes
from tests.unit.api.test_project_limit_requests import HUMAN, _make_platform_admin, client
from tests.unit.api.test_project_limit_requests import descope as descope
from tests.unit.api.test_project_limit_requests import project as project
from tests.utils import TEST_ORG_ID
from tracker.clients.projects import ProjectServiceClient
from tracker.database.models import Project

LINK = {"provider": "openai", "account": "main", "key_id": "key_1"}


class KeyRoutes:
    def __init__(self, routes: MockProjectRoutes) -> None:
        self.routes = routes
        self.sent: list[httpx.Request] = []
        self.status = 200

    def handle(self, request: httpx.Request) -> httpx.Response:
        if not request.url.path.endswith("/raw-key-links"):
            return self.routes.handle(request)
        self.sent.append(request)
        if self.status == 0:
            raise httpx.ConnectError("project service unreachable", request=request)
        if self.status == 404:
            handle = json.loads(request.content)["project_handle"]
            return httpx.Response(404, json={"detail": f"Project '{handle}' not found"})
        if request.method == "DELETE":
            return httpx.Response(204)
        if request.method == "PUT":
            body = json.loads(request.content)
            if body["project_handle"] == "no-such-project":
                return httpx.Response(404, json={"detail": "Project 'no-such-project' not found"})
            return httpx.Response(200, json=LINK | {"project_id": str(uuid4()), "handle": body["project_handle"]})
        return httpx.Response(200, json=[LINK | {"project_id": str(uuid4()), "handle": "router-bench"}])


@pytest.fixture
def key_routes(monkeypatch: MonkeyPatch, project_service: MockProjectRoutes) -> KeyRoutes:
    routes = KeyRoutes(project_service)
    service = ProjectServiceClient(
        httpx.Client(base_url="http://projects", transport=httpx.MockTransport(routes.handle))
    )
    monkeypatch.setattr(project_repository, "project_service", lambda: service)
    return routes


def _sent(routes: KeyRoutes) -> list[tuple[str, str, str]]:
    return [(item.method, item.url.path, str(item.url.query, "ascii")) for item in routes.sent]


@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.description("Only a platform admin lists the org's raw key links, each named by its project's handle.")
def test_only_a_platform_admin_lists_raw_key_links(
    database_session: Session, project: Project, descope: MagicMock, key_routes: KeyRoutes, admin: bool
) -> None:
    if admin:
        _make_platform_admin(descope)

    response = client.get("/raw-key-links", headers=HUMAN)

    if admin:
        assert (response.status_code, response.json()) == (200, [LINK | {"project_handle": "router-bench"}])
        assert _sent(key_routes) == [("GET", f"/orgs/{TEST_ORG_ID}/raw-key-links", "")]
    else:
        assert (response.status_code, key_routes.sent) == (403, [])


@pytest.mark.description("Tracker forwards the supplied project handle to Projects for a raw key link.")
def test_a_raw_key_link_is_saved_by_project_handle(
    database_session: Session, project: Project, descope: MagicMock, key_routes: KeyRoutes
) -> None:
    _make_platform_admin(descope)
    body = LINK | {"project_handle": project.handle}

    response = client.put("/raw-key-links", json=body, headers=HUMAN)
    missing = client.put("/raw-key-links", json=body | {"project_handle": "no-such-project"}, headers=HUMAN)

    assert (response.status_code, response.json()) == (200, body)
    assert [json.loads(item.content) for item in key_routes.sent] == [
        body,
        LINK | {"project_handle": "no-such-project"},
    ]
    assert missing.status_code == 404


@pytest.mark.description("A service 404 on a raw key link save stays a 404 with the service's detail, not a 5xx.")
def test_a_raw_key_link_passes_the_service_404_through(
    database_session: Session, project: Project, descope: MagicMock, key_routes: KeyRoutes
) -> None:
    _make_platform_admin(descope)
    key_routes.status = 404

    response = client.put("/raw-key-links", json=LINK | {"project_handle": project.handle}, headers=HUMAN)

    detail = f"Project '{project.handle}' not found"
    assert (response.status_code, response.json()["detail"], len(key_routes.sent)) == (404, detail, 1)


@pytest.mark.parametrize("method", ["GET", "PUT", "DELETE"])
@pytest.mark.description("An unreachable project service answers 503 on every raw key link route, not a bare 500.")
def test_a_raw_key_link_answers_503_when_the_service_is_unreachable(
    database_session: Session, project: Project, descope: MagicMock, key_routes: KeyRoutes, method: str
) -> None:
    _make_platform_admin(descope)
    key_routes.status = 0
    body = LINK | {"project_handle": project.handle}

    response = client.request(
        method,
        "/raw-key-links",
        json=body if method == "PUT" else None,
        params=LINK if method == "DELETE" else None,
        headers=HUMAN,
    )

    assert (response.status_code, len(key_routes.sent)) == (503, 1)


@pytest.mark.description("Unlinking a raw key sends the key as query parameters and answers 204.")
def test_a_raw_key_link_is_removed_by_key(
    database_session: Session, project: Project, descope: MagicMock, key_routes: KeyRoutes
) -> None:
    _make_platform_admin(descope)

    response = client.delete("/raw-key-links", params=LINK, headers=HUMAN)

    assert response.status_code == 204
    path = f"/orgs/{TEST_ORG_ID}/raw-key-links"
    assert _sent(key_routes) == [("DELETE", path, "provider=openai&account=main&key_id=key_1")]


@pytest.mark.parametrize("method", ["PUT", "DELETE"])
@pytest.mark.description(
    "A caller who is not a platform admin gets 403 linking or unlinking a raw key, and nothing is sent."
)
def test_only_a_platform_admin_changes_raw_key_links(
    database_session: Session, project: Project, descope: MagicMock, key_routes: KeyRoutes, method: str
) -> None:
    if method == "PUT":
        response = client.put("/raw-key-links", json=LINK | {"project_handle": project.handle}, headers=HUMAN)
    else:
        response = client.delete("/raw-key-links", params=LINK, headers=HUMAN)

    assert (response.status_code, key_routes.sent) == (403, [])


@pytest.mark.parametrize(("method", "action"), [("PUT", "raw_key_link.set"), ("DELETE", "raw_key_link.delete")])
@pytest.mark.description("Linking and unlinking a raw key mark the request log with their audit action.")
def test_raw_key_link_changes_are_audited(
    database_session: Session,
    project: Project,
    descope: MagicMock,
    key_routes: KeyRoutes,
    monkeypatch: MonkeyPatch,
    method: str,
    action: str,
) -> None:
    _make_platform_admin(descope)
    fields: list[dict[str, object]] = []

    def record(**item: object) -> None:
        fields.append(item)

    monkeypatch.setattr(audit, "add_request_fields", record)

    response = client.request(
        method,
        "/raw-key-links",
        json=LINK | {"project_handle": project.handle} if method == "PUT" else None,
        params=LINK if method == "DELETE" else None,
        headers=HUMAN,
    )

    assert (response.status_code in (200, 204), fields) == (True, [{"action": action}])
