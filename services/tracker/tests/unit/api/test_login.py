from __future__ import annotations

import time
from typing import Any
from unittest.mock import MagicMock

import pytest
from descope.exceptions import AuthException
from fastapi.testclient import TestClient

from main import app
from tests.utils import TEST_ORG_ID, FakeAccessKeys
from tracker.auth.identity import RequestIdentity, get_current_starter
from tracker.database.models import Org

_client = TestClient(app, headers={"Authorization": "Bearer session"})
_ORG = Org(id=TEST_ORG_ID, name="acme", storage_key="test-bucket")


class _LoadableAccessKeys(FakeAccessKeys):
    def __init__(self) -> None:
        super().__init__()
        self.stored: dict[str, dict[str, Any]] = {}
        self.missing_status = 404

    def create(self, name: str, expire_time: int = 0, **kwargs: Any) -> dict[str, Any]:
        response = super().create(name, expire_time, **kwargs)
        key_id = response["key"]["id"]
        tenants = [{"tenantId": tenant.tenant_id, "roleNames": []} for tenant in kwargs["key_tenants"]]
        self.stored[key_id] = {"id": key_id, "keyTenants": tenants, "customClaims": kwargs["custom_claims"]}
        return response

    def load(self, id: str) -> dict[str, Any]:
        if id not in self.stored:
            raise AuthException(self.missing_status, "E", "not found")
        return {"key": self.stored[id]}


@pytest.fixture
def access_keys(monkeypatch: pytest.MonkeyPatch) -> _LoadableAccessKeys:
    fake = _LoadableAccessKeys()
    user = {"email": "alice@example.com", "verifiedEmail": True, "userTenants": [{"tenantId": "acme"}]}
    management = MagicMock(access_key=fake)
    management.user.load_by_user_id.return_value = {"user": user}
    monkeypatch.setattr("tracker.auth.descope.user_client", MagicMock(mgmt=management))
    monkeypatch.setattr("tracker.auth.descope.descope_management", lambda: management)
    monkeypatch.setattr("tracker.auth.descope.validate_bearer", MagicMock(return_value={"sub": "U-alice"}))
    return fake


@pytest.mark.description("Login settings need a configured CLI client.")
def test_login_settings_need_a_cli_client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("tracker.api.login.AUTH_REQUIRED", True)
    monkeypatch.setattr("tracker.api.login.DESCOPE_PROJECT_ID", "P123")
    monkeypatch.setattr("tracker.api.login.DESCOPE_CLI_CLIENT_ID", "")
    assert _client.get("/auth/cli").status_code == 404

    monkeypatch.setattr("tracker.api.login.DESCOPE_CLI_CLIENT_ID", "client-1")
    response = _client.get("/auth/cli")

    assert response.status_code == 200
    assert response.json() == {
        "device_url": "https://api.descope.com/oauth2/v1/P123/device",
        "token_url": "https://api.descope.com/oauth2/v1/P123/token",
        "client_id": "client-1",
        "project_id": "P123",
        "refresh_url": "https://api.descope.com/v1/auth/refresh",
    }


@pytest.mark.description(
    "`whoami` reports the credential, project requirement, and whether automatic project Gateway and own model keys are enabled."
)
@pytest.mark.parametrize("requires_project", [False, True])
@pytest.mark.parametrize(
    ("mode", "project_gateway_enabled"),
    [("manual", False), ("provision", False), ("automatic", True)],
)
@pytest.mark.parametrize(
    ("identity", "credential"),
    [({}, "login"), ({"access_key_id": "K1"}, "access_key")],
)
def test_whoami_reports_the_credential(
    monkeypatch: pytest.MonkeyPatch,
    identity: dict[str, Any],
    credential: str,
    requires_project: bool,
    mode: str,
    project_gateway_enabled: bool,
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", mode)
    starter = RequestIdentity(
        org=_ORG.model_copy(update={"requires_project": requires_project}),
        email="alice@example.com",
        name="Alice",
        user_id="U-alice",
        **identity,
    )
    monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: starter)

    response = _client.get("/auth/me")

    assert response.status_code == 200
    assert response.json() == {
        "organization": "acme",
        "requires_project": requires_project,
        "project_gateway_enabled": project_gateway_enabled,
        "own_model_keys": project_gateway_enabled,
        "email": "alice@example.com",
        "name": "Alice",
        "credential": credential,
    }


@pytest.mark.description("Logged in users create expiring keys scoped to their org.")
def test_logged_in_users_create_org_scoped_expiring_keys(access_keys: _LoadableAccessKeys) -> None:
    response = _client.post("/access-keys", json={"name": "ci", "expires_in_days": 7})

    assert response.status_code == 200, response.text
    assert response.json()["key"] == "run-secret-K1"
    [created] = access_keys.created
    assert [tenant.tenant_id for tenant in created["key_tenants"]] == ["acme"]
    assert "user_id" not in created
    assert created["custom_claims"] == {"user_id": "U-alice", "valkyrie_user_key": True, "email": "alice@example.com"}
    assert created["expire_time"] == pytest.approx(time.time() + 7 * 86400, abs=60)


@pytest.mark.description("Passing `expires_in_days` as null creates a non-expiring access key.")
def test_null_expiry_creates_never_expiring_key(access_keys: _LoadableAccessKeys) -> None:
    response = _client.post("/access-keys", json={"name": "long-lived", "expires_in_days": None})

    assert response.status_code == 200, response.text
    assert response.json()["expires_at"] is None
    [created] = access_keys.created
    assert created["expire_time"] == 0


@pytest.mark.description("Out-of-range `expires_in_days` values are rejected with 422.")
@pytest.mark.parametrize("expires_in_days", [0, -1, 91])
def test_out_of_range_expiry_is_rejected(access_keys: _LoadableAccessKeys, expires_in_days: int) -> None:
    response = _client.post("/access-keys", json={"name": "bad-expiry", "expires_in_days": expires_in_days})

    assert response.status_code == 422
    assert access_keys.created == []


@pytest.mark.description("A key created read-only carries the read-only claim.")
def test_read_only_keys_carry_the_read_only_claim(access_keys: _LoadableAccessKeys) -> None:
    response = _client.post("/access-keys", json={"name": "dashboard", "read_only": True})

    assert response.status_code == 200, response.text
    [created] = access_keys.created
    assert created["custom_claims"] == {
        "user_id": "U-alice",
        "valkyrie_user_key": True,
        "email": "alice@example.com",
        "valkyrie_read_only": True,
    }


@pytest.mark.description(
    "Deleting another user's or a missing access key fails, and deleting one's own key returns 204."
)
@pytest.mark.parametrize("descope_status", [404, 503])
def test_users_revoke_only_their_own_keys(access_keys: _LoadableAccessKeys, descope_status: int) -> None:
    access_keys.missing_status = descope_status
    _client.post("/access-keys", json={"name": "mine"})
    access_keys.stored["K-other"] = {
        "id": "K-other",
        "keyTenants": [{"tenantId": "acme"}],
        "customClaims": {"user_id": "U-bob"},
    }
    access_keys.stored["K-elsewhere"] = {
        "id": "K-elsewhere",
        "keyTenants": [{"tenantId": "other-org"}],
        "customClaims": {"user_id": "U-alice"},
    }

    assert _client.delete("/access-keys/K-other").status_code == 404
    assert _client.delete("/access-keys/K-elsewhere").status_code == 404
    assert _client.delete("/access-keys/K-missing").status_code == descope_status
    assert _client.delete("/access-keys/K1").status_code == 204
    assert access_keys.deleted == ["K1"]


@pytest.mark.description("`whoami` reports no own model keys for an org that must use the Gateway.")
def test_whoami_reports_no_own_model_keys_for_a_gateway_only_org(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
    monkeypatch.setattr("tracker.services.gateway.tokens.PASSKEY_ORGS", frozenset({"acme"}))
    starter = RequestIdentity(org=_ORG, email="alice@example.com", name="Alice", user_id="U-alice")
    monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: starter)

    response = _client.get("/auth/me")

    assert response.status_code == 200
    assert response.json()["project_gateway_enabled"] is True
    assert response.json()["own_model_keys"] is False
