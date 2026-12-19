import json
from unittest.mock import MagicMock, patch
from uuid import UUID

import httpx
import pytest
from pytest import MonkeyPatch
from sqlmodel import Session

import tracker.repositories.project as project_repository
from tests.project_service import MockProjectRoutes
from tests.unit.api import test_project_limit_requests
from tests.unit.api.test_project_limit_requests import ACME, HUMAN, _make_platform_admin, client
from tracker.clients.projects import ProjectServiceClient
from tracker.database.models import Project
from tracker.middleware import request_context

descope = test_project_limit_requests.descope
project = test_project_limit_requests.project
acme_project = test_project_limit_requests.acme_project
KEY_ID = UUID("00000000-0000-0000-0000-00000000d001")
SERVICE_ID = "00000000-0000-0000-0000-00000000c001"
SECRET = "mgwk_once"
NAMES = {"display_name": "runner key", "description": "nightly runs"}
KEY = {
    "id": str(KEY_ID),
    "kind": "service",
    "service_id": SERVICE_ID,
    "status": "pending_collection",
    "revision": 1,
    "created_at": "2026-12-04T12:00:00Z",
} | NAMES
ROUTES = ["", f"/{KEY_ID}/collect", f"/{KEY_ID}/rotate"]


class ServiceKeyRoutes:
    def __init__(self, routes: MockProjectRoutes) -> None:
        self.routes = routes
        self.sent: list[httpx.Request] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if "/keys" not in path and "/service-keys" not in path:
            return self.routes.handle(request)
        self.sent.append(request)
        _, _, org_id, _, project_id, *_ = path.split("/")
        if self.routes.orgs.get(project_id) != org_id:
            return httpx.Response(404, json={"detail": "Project not found"})
        key = KEY | {"project_id": project_id}
        if path.endswith(("/collect", "/rotate")):
            return httpx.Response(200, json={"key": key | {"status": "active", "revision": 2}, "secret": SECRET})
        if path.endswith("/revoke"):
            return httpx.Response(204)
        return httpx.Response(201, json=key)


@pytest.fixture
def key_routes(monkeypatch: MonkeyPatch, project_service: MockProjectRoutes) -> ServiceKeyRoutes:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")
    routes = ServiceKeyRoutes(project_service)
    service = ProjectServiceClient(
        httpx.Client(base_url="http://projects", transport=httpx.MockTransport(routes.handle))
    )
    monkeypatch.setattr(project_repository, "project_service", lambda: service)
    return routes


class TestServiceKeyRoutes:
    @pytest.mark.description("A lost Projects connection returns 503 to an admin issuing a service key.")
    def test_projects_connection_failure(
        self,
        database_session: Session,
        project: Project,
        descope: MagicMock,
        project_service: MockProjectRoutes,
        monkeypatch: MonkeyPatch,
    ) -> None:
        _make_platform_admin(descope)
        monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
        monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")

        def disconnected(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/service-keys"):
                raise httpx.ConnectError("Projects unavailable", request=request)
            return project_service.handle(request)

        with httpx.Client(base_url="http://projects", transport=httpx.MockTransport(disconnected)) as upstream:
            monkeypatch.setattr(project_repository, "project_service", lambda: ProjectServiceClient(upstream))
            response = client.post(
                f"/projects/by-id/{project.id}/service-keys", json={"service_id": SERVICE_ID} | NAMES, headers=HUMAN
            )
        assert response.status_code == 503

    @pytest.mark.usefixtures("acme_project")
    @pytest.mark.description("An admin selecting another tenant cannot collect this project's key.")
    def test_service_key_in_another_tenant_stays_not_found(
        self, database_session: Session, project: Project, descope: MagicMock, key_routes: ServiceKeyRoutes
    ) -> None:
        _make_platform_admin(descope)

        response = client.post(
            f"/projects/by-id/{project.id}/service-keys/{KEY_ID}/collect", json={"expected_revision": 1}, headers=ACME
        )

        assert (response.status_code, response.json()["detail"]) == (404, "Project not found")


@pytest.mark.description(
    "Service key requests, collection, rotation and revocation have distinct audit events without the secret."
)
def test_service_key_routes_log_control_actions(
    database_session: Session, project: Project, descope: MagicMock, key_routes: ServiceKeyRoutes
) -> None:
    _make_platform_admin(descope)
    base = f"/projects/by-id/{project.id}"
    with patch.object(request_context.logger, "info") as log:
        issued = client.post(
            f"{base}/service-keys",
            json={"service_id": SERVICE_ID, "key_limit": {"limit_dollars": "9", "period": "weekly"}} | NAMES,
            headers=HUMAN,
        )
        assert issued.status_code == 201
        for action in ("collect", "rotate"):
            response = client.post(
                f"{base}/service-keys/{KEY_ID}/{action}", json={"expected_revision": 1}, headers=HUMAN
            )
            assert response.status_code == 200
        assert client.post(f"{base}/keys/{KEY_ID}/revoke", headers=HUMAN).status_code == 204

    events = [call.kwargs["extra"] for call in log.call_args_list if call.kwargs["extra"].get("action")]
    assert [event["action"] for event in events] == [
        "project.request_service_key",
        "project.collect_service_key",
        "project.rotate_service_key",
        "project.revoke_key",
    ]
    assert SECRET not in repr(events)
    assert json.loads(key_routes.sent[0].content)["key_limit"] == {"limit_dollars": "9", "period": "weekly"}


class TestServiceKeyIsolation:
    @pytest.mark.description("Only a platform admin can request, collect or rotate service keys.")
    @pytest.mark.parametrize("path", ROUTES)
    def test_service_key_routes_are_isolated(
        self,
        database_session: Session,
        project: Project,
        descope: MagicMock,
        key_routes: ServiceKeyRoutes,
        path: str,
    ) -> None:
        body = {"expected_revision": 1} if path else {"service_id": SERVICE_ID} | NAMES

        response = client.post(f"/projects/by-id/{project.id}/service-keys{path}", json=body, headers=HUMAN)

        assert (response.status_code, key_routes.sent) == (403, [])
