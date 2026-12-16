from datetime import UTC, datetime
from typing import cast
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlmodel import Session

import tracker.clients.model_gateway.tenant as gateway_tenant
import tracker.services.gateway.sessions as gateway_sessions
from main import app
from tests.project_service import MockProjectRoutes
from tests.utils import TEST_ORG_ID
from tracker.auth.identity import RequestIdentity, get_current_runner
from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.database.models import Org, Project, SpendType
from tracker.repositories.run_hold import RunHoldRepository


_CLIENT = TestClient(app)
_GATEWAY_URL = "https://gateway.example.test"
_PROJECT_KEY = "mgwk_project_secret"
_SECRET_REF = f"valkyrie/tenants/{TEST_ORG_ID}/projects/gateway-keys/{uuid4()}"


class MockSecretStore:
    async def get(self, name: str) -> dict[str, str]:
        assert name == _SECRET_REF

        return {MODEL_GATEWAY_URL: _GATEWAY_URL, MODEL_GATEWAY_API_KEY: _PROJECT_KEY}


def _identity(
    *, org_name: str = "passkey-org", passkey: bool = True, access_key_id: str | None = None
) -> RequestIdentity:
    return RequestIdentity(
        org=Org(id=TEST_ORG_ID, name=org_name),
        email="alice@vals.ai",
        user_id="U-alice",
        passkey=passkey,
        access_key_id=access_key_id,
    )


@pytest.fixture
def project(project_service: MockProjectRoutes) -> Project:
    row = Project(
        org_id=TEST_ORG_ID, handle="red-team", name="Red Team", spend_type=SpendType.INTERNAL, gateway_key_id=uuid4()
    )
    project_service.seed(row)

    return row


@pytest.fixture
def gateway_env(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(gateway_sessions, "PASSKEY_ORGS", frozenset({"passkey-org"}))
    monkeypatch.setattr(gateway_sessions, "selects_project_gateway_key", lambda _org: True)
    monkeypatch.setattr(
        gateway_sessions,
        "prepare_project_gateway_key",
        lambda _bind, _project, _org, _store: {MODEL_GATEWAY_URL: _SECRET_REF, MODEL_GATEWAY_API_KEY: _SECRET_REF},
    )
    monkeypatch.setattr(gateway_sessions, "validate_gateway_destination", lambda url, **_kwargs: url)
    monkeypatch.setattr(gateway_sessions, "secret_store", lambda _org: MockSecretStore())
    monkeypatch.setitem(app.dependency_overrides, get_current_runner, _identity)
    gateway_tenant._registry_cache.clear()


@pytest.mark.description(
    "A passkey caller mints a 12-hour pass-through lease backed by the project key with registry provider models."
)
@pytest.mark.usefixtures("database_session", "gateway_env")
def test_create_gateway_session_mints_scoped_passthrough_lease(monkeypatch: MonkeyPatch, project: Project) -> None:
    sent: list[dict[str, object]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == f"Bearer {_PROJECT_KEY}"
        if request.url.path == "/service-auth":
            sent.append(cast(dict[str, object], httpx.Response(200, content=request.content).json()))
            return httpx.Response(
                200, json={"token": "vgt_secret", "lease_id": "lease-1", "expires_at": 1_800_000_000.0}
            )
        return httpx.Response(
            200,
            json={
                "models": {
                    "anthropic/claude-sonnet-4-5": {
                        "provider_name": "anthropic",
                        "full_key": "anthropic/claude-sonnet-4-5",
                        "provider_endpoint": "models/claude-sonnet-4-5-20250929",
                        "properties": {},
                        "metadata": {"deprecated": False},
                    }
                }
            },
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(gateway_tenant, "_http_client", lambda _url: client)

    response = _CLIENT.post(
        f"/projects/{project.handle}/gateway-session",
        json={"models": [" anthropic/claude-sonnet-4-5 ", "anthropic/claude-sonnet-4-5"]},
    )

    assert response.status_code == 200, response.text
    assert response.json() == {
        "gateway_url": _GATEWAY_URL,
        "token": "vgt_secret",
        "lease_id": "lease-1",
        "expires_at": 1_800_000_000.0,
        "provider_models": {"anthropic/claude-sonnet-4-5": "claude-sonnet-4-5-20250929"},
    }

    (mint_payload,) = sent
    assert str(mint_payload["run_id"]).startswith("session:")
    assert mint_payload["task_id"] == "interactive"
    assert mint_payload["allowed_models"] == ["anthropic/claude-sonnet-4-5"]
    assert mint_payload["identity"] == {"email": "alice@vals.ai", "agent_name": "interactive"}
    assert mint_payload["allowed_operations"] == ["passthrough"]
    assert mint_payload["ttl_seconds"] == 12 * 60 * 60
    assert "allow_provider_tools" not in mint_payload


@pytest.mark.description("Ineligible callers and projects are rejected before contacting the Model Gateway.")
@pytest.mark.parametrize(
    ("identity", "handle", "archived", "auto_keys", "expected_status"),
    [
        (_identity(org_name="other-org"), "red-team", False, True, 403),
        (_identity(passkey=False), "red-team", False, True, 403),
        (_identity(access_key_id="AK-1"), "red-team", False, True, 403),
        (_identity(), "missing-project", False, True, 404),
        (_identity(), "red-team", True, True, 409),
        (_identity(), "red-team", False, False, 409),
    ],
)
@pytest.mark.usefixtures("database_session", "gateway_env")
def test_create_gateway_session_rejects_ineligible_requests(
    monkeypatch: MonkeyPatch,
    project: Project,
    project_service: MockProjectRoutes,
    identity: RequestIdentity,
    handle: str,
    archived: bool,
    auto_keys: bool,
    expected_status: int,
) -> None:
    if archived:
        project.archived_at = datetime.now(UTC)
        project_service.seed(project)
    monkeypatch.setattr(gateway_sessions, "selects_project_gateway_key", lambda _org: auto_keys)
    monkeypatch.setitem(app.dependency_overrides, get_current_runner, lambda: identity)

    response = _CLIENT.post(f"/projects/{handle}/gateway-session", json={"models": ["anthropic/claude-sonnet-4-5"]})

    assert response.status_code == expected_status


@pytest.mark.description("An org run hold blocks new gateway sessions before contacting the Model Gateway.")
@pytest.mark.usefixtures("gateway_env")
def test_create_gateway_session_rejects_held_org(database_session: Session, project: Project) -> None:
    RunHoldRepository(database_session).hold(TEST_ORG_ID, "wallet empty", datetime.now(UTC))

    response = _CLIENT.post(
        f"/projects/{project.handle}/gateway-session", json={"models": ["anthropic/claude-sonnet-4-5"]}
    )

    assert response.status_code == 409
    assert "wallet empty" in response.json()["detail"]
