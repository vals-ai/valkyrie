from unittest.mock import MagicMock
from uuid import uuid4

import httpx
import pytest
from pytest import MonkeyPatch
from sqlmodel import Session

import tracker.repositories.project as project_repository
from tests.project_service import MockProjectRoutes
from tests.unit.api.test_project_limit_requests import HUMAN, _make_platform_admin, client
from tests.unit.api.test_project_limit_requests import descope as descope
from tests.unit.api.test_project_limit_requests import project as project
from tests.utils import TEST_ORG_ID
from tracker.clients.projects import ProjectServiceClient
from tracker.database.models import Org, Project

KEY_ID = uuid4()
CAP_CONFLICT = "The key cap revision changed"
SERVICE_KEY = {
    "id": str(KEY_ID),
    "kind": "service",
    "verifier_hash": "a" * 64,
    "status": "pending_collection",
    "revision": 1,
    "created_at": "2026-12-01T12:00:00Z",
    "service_id": str(uuid4()),
}


class KeyRoutes:
    def __init__(self, routes: MockProjectRoutes) -> None:
        self.routes = routes
        self.sent: list[httpx.Request] = []
        self.status = 200

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if "/key-limits" in path:
            self.sent.append(request)
            if self.status == 409:
                return httpx.Response(409, json={"detail": CAP_CONFLICT})
            return httpx.Response(404, json={"detail": f"Project key '{KEY_ID}' not found"})
        if "/keys" not in path:
            return self.routes.handle(request)
        self.sent.append(request)
        if self.status == 0:
            raise httpx.ConnectError("project service unreachable", request=request)
        if self.status == 404:
            return httpx.Response(404, json={"detail": f"Project key '{KEY_ID}' not found"})
        if path.endswith("/revoke"):
            return httpx.Response(204)
        return httpx.Response(
            200,
            json={
                "project_name": "Router",
                "project_archived": False,
                "project_approved": False,
                "project_ready": False,
                "owner_mode": False,
                "personal_key_issuer": None,
                "project_limit_dollars": None,
                "key_requests": [],
                "keys": [
                    SERVICE_KEY
                    | {
                        "project_id": path.split("/")[4],
                        "owner_issuer": None,
                        "service_name": "Runner",
                        "rotation_ready": False,
                        "revoke_pending": False,
                    }
                ],
            },
        )


@pytest.fixture
def key_routes(monkeypatch: MonkeyPatch, project_service: MockProjectRoutes) -> KeyRoutes:
    routes = KeyRoutes(project_service)
    service = ProjectServiceClient(
        httpx.Client(base_url="http://projects", transport=httpx.MockTransport(routes.handle))
    )
    monkeypatch.setattr(project_repository, "project_service", lambda: service)
    return routes


def _sent(routes: KeyRoutes) -> list[tuple[str, str]]:
    return [(item.method, item.url.path) for item in routes.sent]


@pytest.mark.description("A member lists the project's keys, service keys included, without their verifier hashes.")
def test_a_member_lists_project_keys(
    database_session: Session, project: Project, descope: MagicMock, key_routes: KeyRoutes
) -> None:
    response = client.get(f"/projects/by-id/{project.id}/keys", headers=HUMAN)

    assert response.status_code == 200
    (key,) = response.json()["keys"]
    assert key["kind"] == "service"
    assert key["service_id"] == SERVICE_KEY["service_id"]
    assert key["status"] == "pending_collection"
    assert "verifier_hash" not in key
    assert _sent(key_routes) == [("GET", f"/orgs/{TEST_ORG_ID}/projects/{project.id}/keys")]


@pytest.mark.parametrize(("status", "expected"), [(404, 404), (0, 503)], ids=["missing", "unreachable"])
@pytest.mark.description("Reading a missing key returns 404, distinct from a Projects outage.")
def test_a_member_reads_one_project_key(
    database_session: Session,
    project: Project,
    descope: MagicMock,
    key_routes: KeyRoutes,
    status: int,
    expected: int,
) -> None:
    key_routes.status = status

    response = client.get(f"/projects/by-id/{project.id}/keys/{KEY_ID}", headers=HUMAN)
    assert response.status_code == expected
    if status == 404:
        assert response.json()["detail"] == f"Project key '{KEY_ID}' not found"


@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.description("Only a platform admin revokes a project key, and anyone else gets 403 with nothing sent.")
def test_only_a_platform_admin_revokes_a_project_key(
    database_session: Session,
    project: Project,
    descope: MagicMock,
    key_routes: KeyRoutes,
    monkeypatch: MonkeyPatch,
    admin: bool,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")
    if admin:
        _make_platform_admin(descope)

    response = client.post(f"/projects/by-id/{project.id}/keys/{KEY_ID}/revoke", headers=HUMAN)

    if admin:
        path = f"/orgs/{TEST_ORG_ID}/projects/{project.id}/keys/{KEY_ID}/revoke"
        assert (response.status_code, _sent(key_routes)) == (204, [("POST", path)])
    else:
        assert (response.status_code, key_routes.sent) == (403, [])


@pytest.mark.description(
    "A member of another org cannot list the project's key caps, and nothing is sent to the cap service."
)
def test_key_limits_for_another_orgs_project_are_not_found(
    database_session: Session,
    project: Project,
    descope: MagicMock,
    key_routes: KeyRoutes,
    monkeypatch: MonkeyPatch,
) -> None:
    database_session.add(Org(name="org-b"))
    database_session.commit()
    monkeypatch.setattr("tracker.auth.descope.validate_bearer", lambda _: {"sub": "U-alice", "tenants": {"org-b": {}}})
    descope.mgmt.user.load_by_user_id.return_value["user"]["userTenants"] = [{"tenantId": "org-b"}]
    project_id = project.id

    response = client.get(f"/projects/by-id/{project_id}/key-limits", headers=HUMAN)

    assert (response.status_code, response.json()["detail"]) == (404, f"Project '{project_id}' not found")
    assert key_routes.sent == []


@pytest.mark.parametrize("status", [404, 409])
@pytest.mark.description("A missing key or stale cap revision is not reported as a Projects outage.")
def test_a_key_limit_conflict_reaches_the_caller(
    database_session: Session, project: Project, descope: MagicMock, key_routes: KeyRoutes, status: int
) -> None:
    _make_platform_admin(descope)
    key_routes.status = status

    response = client.put(
        f"/projects/by-id/{project.id}/key-limits/{KEY_ID}",
        params={"org_id": str(project.org_id)},
        json={"limit_dollars": "2", "period": "monthly", "expected_revision": None},
        headers=HUMAN,
    )

    assert response.status_code == status
    if status == 409:
        assert response.json()["detail"] == CAP_CONFLICT
