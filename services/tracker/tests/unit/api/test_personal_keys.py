import json
from unittest.mock import MagicMock, patch
from uuid import uuid4

import httpx
import pytest
from pytest import MonkeyPatch
from sqlmodel import Session

import tracker.repositories.project as project_repository
from tests.project_service import MockProjectRoutes
from tests.unit.api import test_project_limit_requests
from tests.unit.api.test_project_limit_requests import HUMAN, _make_platform_admin, client
from tests.utils import TEST_ORG_ID
from tracker.clients.projects import ProjectServiceClient
from tracker.database.models import Project
from tracker.middleware import request_context

descope = test_project_limit_requests.descope
project = test_project_limit_requests.project
KEY_ID = uuid4()
SECRET = "mgwk_once"
KEY = {
    "id": str(KEY_ID),
    "project_id": "",
    "kind": "personal",
    "owner_subject": "U-alice",
    "status": "pending_collection",
    "gateway_sync_pending": False,
    "revision": 1,
    "display_name": "alice laptop",
    "description": "local evals",
    "created_at": "2026-12-04T12:00:00Z",
}
NAMES = {"display_name": "alice laptop", "description": "local evals"}


class PersonalKeyRoutes:
    def __init__(self, routes: MockProjectRoutes) -> None:
        self.routes = routes
        self.sent: list[httpx.Request] = []
        self.status = 200

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if "/keys" not in path and "/personal-keys" not in path:
            return self.routes.handle(request)
        self.sent.append(request)
        if self.status != 200:
            return httpx.Response(self.status, json={"detail": "Key owner required"})
        key = KEY | {"project_id": path.split("/")[4]}
        if path.endswith("/revoke") and "/personal-keys/" not in path:
            return httpx.Response(204)
        if path.endswith(("/collect", "/rotate")):
            active = key | {"status": "active", "revision": 2, "gateway_sync_pending": True}

            return httpx.Response(200, json={"key": active, "secret": SECRET})
        if path.endswith("/revoke"):
            return httpx.Response(200, json=key | {"status": "revoked", "revision": 2})
        return httpx.Response(201, json=key)


@pytest.fixture
def key_routes(monkeypatch: MonkeyPatch, project_service: MockProjectRoutes, descope: MagicMock) -> PersonalKeyRoutes:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")
    monkeypatch.setattr("tracker.services.gateway.keys.automatic_project_gateway", lambda _: True)
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    monkeypatch.setenv("DESCOPE_ORGANIZATION_ID", "default")
    monkeypatch.setenv("DESCOPE_EXPECTED_ISSUER", "company-login")
    descope.mgmt.user.load_by_user_id.return_value["user"]["status"] = "enabled"
    monkeypatch.setattr("tracker.auth.descope.validate_bearer", lambda _: {"sub": "U-alice", "iss": "company-login"})
    routes = PersonalKeyRoutes(project_service)
    service = ProjectServiceClient(
        httpx.Client(base_url="http://projects", transport=httpx.MockTransport(routes.handle))
    )
    monkeypatch.setattr(project_repository, "project_service", lambda: service)
    return routes


def _bodies(routes: PersonalKeyRoutes) -> list[tuple[str, dict[str, object]]]:
    return [(item.url.path, json.loads(item.content) if item.content else {}) for item in routes.sent]


@pytest.mark.description("Personal revocation needs Projects authority but not the other issuance settings.")
@pytest.mark.parametrize(
    ("setting", "revoke_status"),
    [
        ("MODEL_GATEWAY_KEY_REQUESTS_OWNER", 503),
        ("MODEL_GATEWAY_PROJECT_KEYS_MODE", 200),
        ("MODEL_GATEWAY_LEGACY_RETIRED", 503),
        ("DESCOPE_ORGANIZATION_ID", 200),
    ],
)
def test_personal_keys_are_dark(
    project: Project,
    descope: MagicMock,
    key_routes: PersonalKeyRoutes,
    monkeypatch: MonkeyPatch,
    setting: str,
    revoke_status: int,
) -> None:
    monkeypatch.delenv(setting)
    path = f"/projects/by-id/{project.id}/personal-keys"
    issued = client.post(path, json=NAMES, headers=HUMAN)

    assert issued.status_code == 503
    assert key_routes.sent == []
    revoked = client.post(f"{path}/{KEY_ID}/revoke", json={"expected_revision": 1}, headers=HUMAN)
    assert revoked.status_code == revoke_status


@pytest.mark.description("Only an enabled login with a matching subject and issuer can manage personal keys.")
@pytest.mark.parametrize(
    "invalid", ["missing-status", "wrong-subject", "wrong-issuer", "missing-issuer", "unconfigured"]
)
def test_personal_login_must_be_confirmed(
    project: Project, descope: MagicMock, key_routes: PersonalKeyRoutes, monkeypatch: MonkeyPatch, invalid: str
) -> None:
    user = descope.mgmt.user.load_by_user_id.return_value["user"]
    if invalid == "missing-status":
        del user["status"]
    if invalid == "wrong-subject":
        user["userId"] = "U-bob"
    if invalid == "wrong-issuer":
        monkeypatch.setenv("DESCOPE_EXPECTED_ISSUER", "foreign")
    if invalid == "missing-issuer":
        monkeypatch.setattr("tracker.auth.descope.validate_bearer", lambda _: {"sub": "U-alice"})
    if invalid == "unconfigured":
        monkeypatch.delenv("DESCOPE_EXPECTED_ISSUER")
    expected = 503 if invalid == "unconfigured" else 403
    path = f"/projects/by-id/{project.id}/personal-keys"
    response = client.post(path, json=NAMES, headers=HUMAN)

    assert response.status_code == expected
    assert key_routes.sent == []


class TestPersonalKeyRoutes:
    @pytest.mark.description("A project member outside the company may revoke but cannot obtain a personal credential.")
    def test_company_membership_required(
        self, project: Project, descope: MagicMock, key_routes: PersonalKeyRoutes, monkeypatch: MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DESCOPE_ORGANIZATION_ID", "company")
        _make_platform_admin(descope)
        path = f"/projects/by-id/{project.id}/personal-keys"
        turn = {"expected_revision": 1}
        assert client.post(path, json=NAMES, headers=HUMAN).status_code == 403
        for action in ("collect", "rotate"):
            assert client.post(f"{path}/{KEY_ID}/{action}", json=turn, headers=HUMAN).status_code == 403
        assert not key_routes.sent
        assert client.post(f"{path}/{KEY_ID}/revoke", json=turn, headers=HUMAN).status_code == 200
        descope.mgmt.user.load_by_user_id.return_value["user"]["userTenants"].append({"tenantId": "company"})
        headers = HUMAN | {"X-Valkyrie-Tenant": "default"}
        assert client.post(path, json=NAMES, headers=headers).status_code == 201

    @pytest.mark.description(
        "Request, collect, rotate and revoke each log their own control action, and no secret is in the events."
    )
    def test_personal_key_routes_log_control_actions(
        self, database_session: Session, project: Project, descope: MagicMock, key_routes: PersonalKeyRoutes
    ) -> None:
        path = f"/projects/by-id/{project.id}/personal-keys"
        with patch.object(request_context.logger, "info") as log:
            assert client.post(path, json=NAMES, headers=HUMAN).status_code == 201
            for action, revision in (("collect", 1), ("rotate", 2)):
                response = client.post(f"{path}/{KEY_ID}/{action}", json={"expected_revision": revision}, headers=HUMAN)
                assert response.status_code == 200
            assert (
                client.post(f"{path}/{KEY_ID}/revoke", json={"expected_revision": 1}, headers=HUMAN).status_code == 200
            )

        events = [call.kwargs["extra"] for call in log.call_args_list if call.kwargs["extra"].get("action")]
        assert [(event["action"], event["status"]) for event in events] == [
            ("project.request_personal_key", 201),
            ("project.collect_personal_key", 200),
            ("project.rotate_personal_key", 200),
            ("project.revoke_personal_key", 200),
        ]
        assert SECRET not in repr(events)

    @pytest.mark.description(
        "A member requests a personal key with a zero cap under their signed-in identity. "
        "A request that names an owner is refused."
    )
    @pytest.mark.parametrize("spoofed", [False, True])
    def test_parity_request_issues_an_owned_key(
        self,
        database_session: Session,
        project: Project,
        descope: MagicMock,
        key_routes: PersonalKeyRoutes,
        spoofed: bool,
    ) -> None:
        body = NAMES | {"key_limit": {"limit_dollars": "0", "period": "daily"}}
        if spoofed:
            body = body | {"owner_subject": "U-bob"}

        response = client.post(f"/projects/by-id/{project.id}/personal-keys", json=body, headers=HUMAN)

        if spoofed:
            assert (response.status_code, key_routes.sent) == (422, [])
            return
        assert response.status_code == 201, response.text
        assert (response.json()["owner_subject"], response.json()["display_name"]) == ("U-alice", "alice laptop")
        assert _bodies(key_routes) == [
            (
                f"/orgs/{TEST_ORG_ID}/projects/{project.id}/personal-keys",
                body | {"owner_subject": "U-alice", "owner_issuer": "company-login"},
            )
        ]

    @pytest.mark.description(
        "Collect, rotate and revoke act as the signed-in person at the caller's revision, and a body that names "
        "an owner is rejected with nothing sent."
    )
    @pytest.mark.parametrize("action", ["collect", "rotate", "revoke"])
    @pytest.mark.parametrize("spoofed", [False, True])
    def test_owner_actions_take_the_owner_from_the_session(
        self,
        database_session: Session,
        project: Project,
        descope: MagicMock,
        key_routes: PersonalKeyRoutes,
        action: str,
        spoofed: bool,
    ) -> None:
        body: dict[str, object] = {"expected_revision": 1} | ({"owner_subject": "U-bob"} if spoofed else {})

        response = client.post(
            f"/projects/by-id/{project.id}/personal-keys/{KEY_ID}/{action}", json=body, headers=HUMAN
        )

        if spoofed:
            assert (response.status_code, key_routes.sent) == (422, [])
            return
        path = f"/orgs/{TEST_ORG_ID}/projects/{project.id}/personal-keys/{KEY_ID}/{action}"
        assert response.status_code == 200, response.text
        assert _bodies(key_routes) == [
            (path, {"owner_subject": "U-alice", "owner_issuer": "company-login", "expected_revision": 1})
        ]
        if action != "revoke":
            assert response.json()["secret"] == SECRET
            assert response.json()["key"]["gateway_sync_pending"] is True

    @pytest.mark.description("An owner mismatch or stale revision keeps the project service's refusal.")
    @pytest.mark.parametrize("status", [403, 409])
    def test_collect_preserves_the_project_service_refusal(
        self,
        database_session: Session,
        project: Project,
        descope: MagicMock,
        key_routes: PersonalKeyRoutes,
        status: int,
    ) -> None:
        key_routes.status = status

        response = client.post(
            f"/projects/by-id/{project.id}/personal-keys/{KEY_ID}/collect",
            json={"expected_revision": 1},
            headers=HUMAN,
        )

        assert response.status_code == status


class TestPersonalKeyMembership:
    @pytest.mark.description("A disabled or invited login cannot manage a personal key.")
    @pytest.mark.parametrize("status", ["disabled", "invited"])
    def test_ineligible_login_refuses_personal_key(
        self,
        database_session: Session,
        project: Project,
        descope: MagicMock,
        key_routes: PersonalKeyRoutes,
        status: str,
    ) -> None:
        descope.mgmt.user.load_by_user_id.return_value["user"]["status"] = status
        response = client.post(f"/projects/by-id/{project.id}/personal-keys", json=NAMES, headers=HUMAN)
        assert (response.status_code, key_routes.sent) == (403, [])

    @pytest.mark.description("Only a member of the project's org or a platform admin may request a personal key.")
    @pytest.mark.parametrize("caller", ["non-member", "admin"])
    def test_parity_request_needs_member_or_admin(
        self,
        database_session: Session,
        project: Project,
        descope: MagicMock,
        key_routes: PersonalKeyRoutes,
        caller: str,
        monkeypatch: MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DESCOPE_ORGANIZATION_ID", "elsewhere")
        descope.mgmt.user.load_by_user_id.return_value["user"]["userTenants"] = [{"tenantId": "elsewhere"}]
        if caller == "admin":
            _make_platform_admin(descope)

        response = client.post(
            f"/projects/by-id/{project.id}/personal-keys",
            json=NAMES,
            headers=HUMAN | {"x-valkyrie-tenant": str(TEST_ORG_ID)},
        )

        if caller == "non-member":
            assert (response.status_code, key_routes.sent) == (403, [])
        else:
            assert response.status_code == 201, response.text
