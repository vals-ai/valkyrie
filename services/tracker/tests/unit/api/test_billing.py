from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from main import app
from tests.utils import TEST_ORG_ID
import tracker.auth.descope as descope
import tracker.auth.identity as auth_identity
from tracker.auth.identity import RequestIdentity, get_current_identity
from tracker.database.models import Org

ORG = Org(id=TEST_ORG_ID, name="acme.example", storage_key="test-bucket")


class FakeFga:
    def __init__(self, platform_admin: bool) -> None:
        self.platform_admin = platform_admin
        self.checks: list[dict[str, str]] = []

    def check(self, relations: list[dict[str, str]]) -> list[dict[str, Any]]:
        self.checks += relations
        return [{"allowed": self.platform_admin}]


def _login(
    monkeypatch: pytest.MonkeyPatch,
    *roles: str,
    user_id: str | None = "U1",
    platform_admin: bool = False,
    access_key_id: str | None = None,
) -> FakeFga:
    async def membership_roles(_user_id: str) -> dict[str, tuple[str, ...]]:
        return {ORG.name: roles}

    fga = FakeFga(platform_admin)
    monkeypatch.setattr(descope, "descope_management", lambda: SimpleNamespace(fga=fga))
    monkeypatch.setattr(descope, "_cached_membership_roles", membership_roles)
    identity = RequestIdentity(org=ORG, access_key_id=access_key_id, user_id=user_id)
    monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: identity)
    return fga


_client = TestClient(app)


@pytest.mark.description(
    "The billing org route names the caller's org and whether they may change its billing.\n"
    "\n"
    "Test cases:\n"
    "- An org member without an admin role gets `billing_admin` false.\n"
    "- A Valkyrie Admin gets `billing_admin` true.\n"
    "- A platform admin of the org gets `billing_admin` true, checked against the org's name.\n"
    "- POST answers the same as GET."
)
@pytest.mark.parametrize(
    ("roles", "platform_admin", "admin"),
    [((), False, False), (("Valkyrie Admin",), False, True), ((), True, True)],
)
def test_billing_org(
    monkeypatch: pytest.MonkeyPatch, roles: tuple[str, ...], platform_admin: bool, admin: bool
) -> None:
    fga = _login(monkeypatch, *roles, platform_admin=platform_admin)

    read = _client.get("/billing/org")
    change = _client.post("/billing/org")

    assert read.status_code == 200
    assert (
        read.json()
        == change.json()
        == {"org_id": str(TEST_ORG_ID), "billing_admin": admin, "org_console": True, "user_id": "U1"}
    )
    if platform_admin:
        assert fga.checks[0]["resource"] == ORG.name


@pytest.mark.description("An org admin's API key can identify its billing org but cannot authorize a billing change.")
def test_admin_access_key_cannot_authorize_billing_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    _login(monkeypatch, "Valkyrie Admin", access_key_id="K1")

    response = _client.post("/billing/org")

    assert response.status_code == 200
    assert response.json()["org_id"] == str(TEST_ORG_ID)
    assert response.json()["billing_admin"] is False


@pytest.mark.description(
    "A bearer token exchanged from an API key never authorizes a billing change.\n"
    "\n"
    "Test cases:\n"
    "- An admin's login session token gets `billing_admin` true.\n"
    "- A token for a key bound to an admin gets `billing_admin` false.\n"
    "- A token for a key with no bound user gets `billing_admin` false."
)
@pytest.mark.parametrize(
    ("claims", "admin"),
    [({"sub": "U1"}, True), ({"sub": "K1", "user_id": "U1"}, False), ({"sub": "K1"}, False)],
)
def test_exchanged_key_bearer_cannot_authorize_billing_changes(
    monkeypatch: pytest.MonkeyPatch, claims: dict[str, str], admin: bool
) -> None:
    async def membership_roles(user_id: str) -> dict[str, tuple[str, ...]]:
        return {"default": ("Valkyrie Admin",)} if user_id == "U1" else {}

    monkeypatch.setattr(auth_identity, "AUTH_REQUIRED", True)
    monkeypatch.setattr(descope, "validate_bearer", lambda _token: claims | {"tenants": {"default": {}}})
    monkeypatch.setattr(descope, "descope_management", lambda: SimpleNamespace(fga=FakeFga(False)))
    monkeypatch.setattr(descope, "_cached_membership_roles", membership_roles)

    response = _client.post("/billing/org", headers={"authorization": "Bearer token"})

    assert response.status_code == 200
    assert response.json()["billing_admin"] is admin


@pytest.mark.description(
    "When the org console is closed, staff access resolves the caller's email from their Descope profile "
    "if the session token omits email."
)
@pytest.mark.parametrize(("profile_email", "expected"), [("motti@vals.ai", True), ("user@gmail.com", False)])
def test_billing_org_closed_console_resolves_profile_email(
    monkeypatch: pytest.MonkeyPatch, profile_email: str, expected: bool
) -> None:
    from tracker import config

    _login(monkeypatch, "Valkyrie Admin", user_id="U1")
    monkeypatch.setattr(config, "ORG_CONSOLE_ENABLED", False)
    monkeypatch.setattr(
        descope, "load_user_profile", lambda _uid: descope.DescopeUserProfile(email=profile_email, name=None)
    )

    response = _client.get("/billing/org")

    assert response.status_code == 200
    assert response.json()["org_console"] is expected
