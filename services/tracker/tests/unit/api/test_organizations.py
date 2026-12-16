from __future__ import annotations

import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
import jwt
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from descope.exceptions import AuthException
from fastapi.testclient import TestClient
from httpx import ConnectError, Request, Response
from sqlalchemy.exc import OperationalError
from sqlmodel import Session, select

from main import app
import tracker.auth.descope as auth_descope
import tracker.clients.payments as payments_client
from tracker.api import organizations
from tracker.api.usage_tokens import optional_usage_token_issuer
from tracker.auth.identity import NO_ORGANIZATION, NOT_A_MEMBER, SEVERAL_ORGANIZATIONS, LoginIdentity, get_current_login
from tracker.database.models import AccessKeyRevocation, Org, OrganizationInvite, OrgBillingContact, OrgRunHold
from tracker.repositories.organization_invite import OrganizationInviteRepository
from tracker.services.usage_tokens import UsageTokenIssuer

_client = TestClient(app)
ADMIN = "Valkyrie Admin"
BOB = "bob@gmail.com"


class _Tenants:
    def __init__(self) -> None:
        self.tenants: dict[str, dict[str, Any]] = {}
        self.fail_delete = False
        self.unavailable = False

    def create(self, name: str, id: str) -> None:
        self.tenants[id] = {"id": id, "name": name}

    def delete(self, id: str) -> None:
        if self.fail_delete:
            raise RuntimeError("Descope is unavailable")
        self.tenants.pop(id)

    def search_all(self, ids: list[str] | None = None, names: list[str] | None = None) -> dict[str, Any]:
        if self.unavailable:
            raise ConnectionError("Descope is unavailable")
        found = [
            t
            for t in self.tenants.values()
            if (ids is None or t["id"] in ids) and (names is None or t["name"] in names)
        ]
        return {"tenants": found}


class _AccessKeys:
    def __init__(self) -> None:
        self.keys: dict[str, dict[str, Any]] = {}

    def search_all_access_keys(self, tenant_ids: list[str]) -> dict[str, Any]:
        found = [k for k in self.keys.values() if {t["tenantId"] for t in k["keyTenants"]} & set(tenant_ids)]
        return {"keys": found}

    def delete(self, id: str) -> None:
        del self.keys[id]


class _Users:
    def __init__(self) -> None:
        self.users: dict[str, dict[str, Any]] = {}
        self.logged_out: list[str] = []
        self.fail_remove_tenant = False

    def logout_user_by_user_id(self, user_id: str) -> None:
        self.logged_out.append(user_id)

    def add(self, user_id: str, login_id: str, email: str) -> None:
        self.users[login_id] = {
            "userId": user_id,
            "loginIds": [login_id],
            "email": email,
            "name": None,
            "userTenants": [],
        }

    def create(self, login_id: str, email: str | None = None) -> None:
        self.add(f"U-{login_id}", login_id, email or login_id)

    def load_by_user_id(self, user_id: str) -> dict[str, Any]:
        return {"user": next(user for user in self.users.values() if user["userId"] == user_id)}

    def _tenants(self, login_id: str) -> list[dict[str, Any]]:
        return self.users[login_id]["userTenants"]

    def add_tenant(self, login_id: str, tenant_id: str) -> None:
        if any(tenant["tenantId"] == tenant_id for tenant in self._tenants(login_id)):
            raise AuthException(400, "E112104", json.dumps({"errorDescription": "User already in tenant"}))
        self._tenants(login_id).append({"tenantId": tenant_id, "roleNames": []})

    def add_tenant_roles(self, login_id: str, tenant_id: str, role_names: list[str]) -> None:
        if not set(role_names) <= {ADMIN}:
            raise AuthException(400, "E024213", json.dumps({"errorDescription": "Role not found"}))
        for tenant in self._tenants(login_id):
            if tenant["tenantId"] == tenant_id:
                tenant["roleNames"] = [*tenant["roleNames"], *role_names]

    def remove_tenant_roles(self, login_id: str, tenant_id: str, role_names: list[str]) -> None:
        for tenant in self._tenants(login_id):
            if tenant["tenantId"] == tenant_id:
                tenant["roleNames"] = [role for role in tenant["roleNames"] if role not in role_names]

    def remove_tenant(self, login_id: str, tenant_id: str) -> None:
        if self.fail_remove_tenant:
            raise ConnectionError("Descope is unavailable")
        self.users[login_id]["userTenants"] = [t for t in self._tenants(login_id) if t["tenantId"] != tenant_id]

    def search_all(
        self,
        emails: list[str] | None = None,
        tenant_ids: list[str] | None = None,
        limit: int = 0,
        page: int = 0,
    ) -> dict[str, Any]:
        users = [
            user
            for user in self.users.values()
            if (emails is None or user["email"] in emails)
            and (tenant_ids is None or any(t["tenantId"] in tenant_ids for t in user["userTenants"]))
        ]
        return {"users": users[page * limit : (page + 1) * limit] if limit else users}


@pytest.fixture
def descope(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    management = SimpleNamespace(tenant=_Tenants(), user=_Users(), access_key=_AccessKeys())
    management.user.add("U-alice", "google-alice", "alice@acme.com")
    monkeypatch.setattr(organizations, "descope_management", lambda: management)
    return management


@pytest.fixture
def self_serve(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("tracker.config.SELF_SERVE_ORGS_ENABLED", True)


@pytest.fixture
def bob(descope: SimpleNamespace) -> None:
    descope.user.add("U-bob", BOB, BOB)


@pytest.fixture
def logs(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    monkeypatch.setattr("tracker.auth.descope.logger.handlers", [caplog.handler])
    return caplog


def _as(
    monkeypatch: pytest.MonkeyPatch,
    organizations: dict[str, tuple[str, ...]],
    current: str | None,
    *,
    email: str = "alice@acme.com",
    verified: bool = True,
    user_id: str = "U-alice",
    login_id: str = "google-alice",
) -> None:
    login = LoginIdentity(user_id, login_id, email if verified else None, organizations, current)
    monkeypatch.setitem(app.dependency_overrides, get_current_login, lambda: login)


def _as_bob(
    monkeypatch: pytest.MonkeyPatch, organizations: dict[str, tuple[str, ...]] | None = None, *, verified: bool = True
) -> None:
    _as(monkeypatch, organizations or {}, None, email=BOB, verified=verified, user_id="U-bob", login_id=BOB)


def _invite(database_session: Session, email: str, organization: str = "acme", age: timedelta = timedelta()) -> None:
    created_at = datetime.now(UTC) - age
    database_session.add(
        OrganizationInvite(organization=organization, email=email, invited_by="U-alice", created_at=created_at)
    )
    database_session.commit()


@pytest.mark.description("Creating an organization makes the creator its admin and records their email for billing.")
@pytest.mark.parametrize("organization", ["acme", "interview"])
@pytest.mark.usefixtures("self_serve")
def test_creating_an_organization_makes_the_creator_its_admin(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session, organization: str
) -> None:
    _as(monkeypatch, {}, None)

    response = _client.post("/orgs", json={"id": organization, "name": "Acme"})

    assert response.status_code == 201, response.text
    assert response.json() == {"id": organization, "name": "Acme"}
    assert descope.user.users["google-alice"]["userTenants"] == [{"tenantId": organization, "roleNames": [ADMIN]}]
    org = database_session.exec(select(Org).where(Org.name == organization)).one()
    contact = database_session.get(OrgBillingContact, org.id)
    assert contact is not None and contact.email == "alice@acme.com"


@pytest.mark.asyncio
@pytest.mark.description(
    "Creating or joining an organization invalidates run-owner data and the next login sees membership."
)
@pytest.mark.parametrize("action", ["create", "accept"])
@pytest.mark.usefixtures("self_serve")
async def test_membership_write_is_visible_immediately(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session, action: str
) -> None:
    def load(_user_id: str) -> dict[str, Any]:
        user = deepcopy(descope.user.users["google-alice"])
        user["verifiedEmail"] = True
        return {"user": user}

    client = MagicMock()
    client.mgmt.user.load_by_user_id.side_effect = load
    monkeypatch.setattr(auth_descope, "user_client", client)
    monkeypatch.setattr(auth_descope, "descope_management", lambda: descope)
    monkeypatch.setattr(auth_descope, "validate_bearer", lambda _token: {"sub": "U-alice"})
    monkeypatch.delitem(app.dependency_overrides, get_current_login, raising=False)
    headers = {"Authorization": "Bearer login"}
    assert (await auth_descope.cached_run_owner_user("U-alice"))["userTenants"] == []
    if action == "accept":
        descope.tenant.create("Acme", "acme")
        _invite(database_session, "alice@acme.com")
        response = _client.post("/orgs/invitations/acme/accept", headers=headers)
    else:
        response = _client.post("/orgs", json={"id": "acme"}, headers=headers)

    assert response.status_code in (201, 204), response.text
    assert not any(key[2] == "U-alice" for key in auth_descope._live_user_cache)
    assert (await auth_descope.cached_run_owner_user("U-alice"))["userTenants"][0]["tenantId"] == "acme"

    response = _client.get("/orgs", headers={**headers, "x-valkyrie-tenant": "acme"})

    assert response.status_code == 200, response.text
    assert response.json()["organizations"][0]["id"] == "acme"


@pytest.mark.description(
    "Listing organizations with none makes the login admin of a new current organization named from its email."
)
@pytest.mark.parametrize(
    ("email", "taken", "organization"),
    [
        ("alice@acme.com", (), "alice-acme-com"),
        ("alice@acme.com", ("alice-acme-com",), "alice-acme-com-2"),
        ("Vals.Team+x@acme.com", (), "org-vals-team-x-acme-com"),
    ],
)
@pytest.mark.usefixtures("self_serve")
def test_a_login_without_organizations_gets_one_from_its_email(
    monkeypatch: pytest.MonkeyPatch,
    descope: SimpleNamespace,
    database_session: Session,
    email: str,
    taken: tuple[str, ...],
    organization: str,
) -> None:
    for tenant in taken:
        descope.tenant.create(name=tenant, id=tenant)
    _as(monkeypatch, {}, None, email=email)

    listed = _client.get("/orgs")

    assert listed.status_code == 200, listed.text
    assert listed.json()["organizations"] == [{"id": organization, "admin": True, "current": True}]
    assert descope.user.users["google-alice"]["userTenants"] == [{"tenantId": organization, "roleNames": [ADMIN]}]
    org = database_session.exec(select(Org).where(Org.name == organization)).one()
    contact = database_session.get(OrgBillingContact, org.id)
    assert contact is not None and contact.email == email


@pytest.mark.description(
    "A login whose membership another request already created gets that organization, not a second one."
)
@pytest.mark.usefixtures("self_serve")
def test_a_first_organization_is_created_once(monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace) -> None:
    descope.tenant.create(name="alice-acme-com", id="alice-acme-com")
    descope.user.add_tenant("google-alice", "alice-acme-com")
    descope.user.add_tenant_roles("google-alice", "alice-acme-com", [ADMIN])
    _as(monkeypatch, {}, None)

    listed = _client.get("/orgs")

    assert listed.json()["organizations"] == [{"id": "alice-acme-com", "admin": True, "current": True}]
    assert set(descope.tenant.tenants) == {"alice-acme-com"}


@pytest.mark.description(
    "A first organization whose billing contact can't be saved is removed, and the next listing creates it."
)
@pytest.mark.usefixtures("self_serve")
def test_a_first_organization_without_billing_is_rolled_back(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    def unavailable(*_args: object) -> None:
        raise OperationalError("INSERT", {}, Exception("database is unavailable"))

    _as(monkeypatch, {}, None)
    with monkeypatch.context() as patched:
        patched.setattr(Session, "merge", unavailable)
        failed = _client.get("/orgs")

    assert failed.status_code == 503
    assert descope.tenant.tenants == {}
    assert _client.get("/orgs").json()["organizations"] == [{"id": "alice-acme-com", "admin": True, "current": True}]
    org = database_session.exec(select(Org).where(Org.name == "alice-acme-com")).one()
    assert database_session.get(OrgBillingContact, org.id) is not None


@pytest.mark.description(
    "No organization is created for an unverified login or on a Tracker without self-serve organizations."
)
@pytest.mark.parametrize(("enabled", "verified"), [(False, True), (True, False)], ids=["not-self-serve", "unverified"])
def test_no_first_organization_without_self_serve_or_a_verified_email(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, enabled: bool, verified: bool
) -> None:
    monkeypatch.setattr("tracker.config.SELF_SERVE_ORGS_ENABLED", enabled)
    _as(monkeypatch, {}, None, verified=verified)

    listed = _client.get("/orgs")

    assert listed.json()["organizations"] == []
    assert descope.tenant.tenants == {}


@pytest.mark.description(
    "First login with live pending invitations auto-accepts them, creates a personal org with its signup credit, and selects the invited org.\n"
    "\n"
    "Test cases:\n"
    "- A live invitation is accepted alongside the personal org, marked current, and still grants the personal org credit.\n"
    "- Accepting an already-joined organization returns 204 so CLI acceptance stays idempotent.\n"
    "- An expired invitation creates only the personal org as current.\n"
    "- A live invitation to a deleted org is dropped and creates only the personal org as current."
)
@pytest.mark.usefixtures("self_serve")
def test_pending_invitations_auto_accept_on_first_login(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    monkeypatch.setattr(organizations.config, "USAGE_EXPORT_TOKEN", "export-secret")
    monkeypatch.setattr(organizations.config, "PAYMENT_SERVICE_URL", "http://payments.local:8000")
    credit_calls: list[dict[str, Any]] = []

    def fake_post(url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: Any) -> Response:
        credit_calls.append({"url": url, "headers": headers, "json": json})

        return Response(200, json={"granted": True, "amount_usd": "25.00"}, request=Request("POST", url))

    monkeypatch.setattr(payments_client.httpx, "post", fake_post)
    descope.tenant.create(name="Acme", id="acme")
    _invite(database_session, "alice@acme.com", "acme")
    _as(monkeypatch, {}, None)

    listed_with_invite = _client.get("/orgs")

    assert listed_with_invite.status_code == 200, listed_with_invite.text
    assert listed_with_invite.json()["organizations"] == [
        {"id": "acme", "admin": False, "current": True},
        {"id": "alice-acme-com", "admin": True, "current": False},
    ]
    assert listed_with_invite.json()["invitations"] == []
    assert set(descope.tenant.tenants) == {"acme", "alice-acme-com"}
    assert descope.user.users["google-alice"]["userTenants"] == [
        {"tenantId": "alice-acme-com", "roleNames": [ADMIN]},
        {"tenantId": "acme", "roleNames": []},
    ]
    assert database_session.exec(select(OrganizationInvite)).all() == []
    assert len(credit_calls) == 1

    _as(monkeypatch, {"acme": (), "alice-acme-com": (ADMIN,)}, "acme")
    assert _client.post("/orgs/invitations/acme/accept").status_code == 204

    descope.user.add("U-carol", "carol-sso", "carol@other.com")
    _invite(database_session, "carol@other.com", "acme", age=timedelta(days=15))
    _as(monkeypatch, {}, None, email="carol@other.com", user_id="U-carol", login_id="carol-sso")

    listed_with_expired = _client.get("/orgs")

    assert listed_with_expired.status_code == 200, listed_with_expired.text
    assert listed_with_expired.json()["organizations"] == [{"id": "carol-other-com", "admin": True, "current": True}]
    assert listed_with_expired.json()["invitations"] == []
    assert len(credit_calls) == 2

    descope.user.add("U-dave", "dave-sso", "dave@other.com")
    _invite(database_session, "dave@other.com", "ghost-org")
    _as(monkeypatch, {}, None, email="dave@other.com", user_id="U-dave", login_id="dave-sso")

    listed_with_deleted_org = _client.get("/orgs")

    assert listed_with_deleted_org.status_code == 200, listed_with_deleted_org.text
    assert listed_with_deleted_org.json()["organizations"] == [{"id": "dave-other-com", "admin": True, "current": True}]
    assert listed_with_deleted_org.json()["invitations"] == []
    assert len(credit_calls) == 3


@pytest.mark.description("Only verified logins on self serve Trackers can create organizations.")
@pytest.mark.parametrize(("enabled", "verified"), [(False, True), (True, False)], ids=["not-self-serve", "unverified"])
def test_organizations_are_created_only_by_verified_logins_on_self_serve_trackers(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, enabled: bool, verified: bool
) -> None:
    monkeypatch.setattr("tracker.config.SELF_SERVE_ORGS_ENABLED", enabled)
    _as(monkeypatch, {}, None, verified=verified)

    response = cast(Response, _client.post("/orgs", json={"id": "acme"}))

    assert response.status_code == 403
    if not enabled:
        assert response.json()["detail"] == (
            "Organization creation is disabled. Ask an organization admin to run `valkyrie org invite EMAIL`."
        )
    assert descope.tenant.tenants == {}


@pytest.mark.parametrize(
    "organization", ["default", "valkyrie-ci", "partner-evil", "legacy-team", "interview-candidate"]
)
@pytest.mark.usefixtures("self_serve")
def test_existing_and_reserved_organizations_cannot_be_taken_over(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session, organization: str
) -> None:
    monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "vals.ai,partner*")
    database_session.add(Org(name="legacy-team"))
    database_session.commit()
    _as(monkeypatch, {}, None)

    response = _client.post("/orgs", json={"id": organization})

    assert response.status_code == 409
    assert descope.tenant.tenants == {}


@pytest.mark.description(
    "Self-serve creation refuses the `DEFAULT_AGENTS_ORG` ID, so a customer cannot publish agents into every new org."
)
@pytest.mark.usefixtures("self_serve")
def test_default_agents_org_cannot_be_claimed(monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace) -> None:
    monkeypatch.setattr("tracker.config.DEFAULT_AGENTS_ORG", "starter-agents")
    _as(monkeypatch, {}, None)

    response = _client.post("/orgs", json={"id": "starter-agents"})

    assert response.status_code == 409
    assert descope.tenant.tenants == {}


@pytest.mark.usefixtures("self_serve")
def test_existing_tenants_and_names_are_refused(monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace) -> None:
    descope.tenant.create(name="Acme", id="acme")
    _as(monkeypatch, {}, None)

    taken = _client.post("/orgs", json={"id": "acme"})
    named = _client.post("/orgs", json={"id": "acme-three", "name": "Acme"})

    assert (taken.status_code, named.status_code) == (409, 409)
    assert set(descope.tenant.tenants) == {"acme"}


@pytest.mark.description("A login can create its tenth admin organization but not an eleventh.")
@pytest.mark.parametrize(("admin_count", "status"), [(9, 201), (10, 403)])
@pytest.mark.usefixtures("self_serve")
def test_org_creation_counts_only_admin_roles(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, admin_count: int, status: int
) -> None:
    _as(monkeypatch, {f"org-{n}": (ADMIN,) for n in range(admin_count)} | {"member-only": ()}, "org-0")

    response = _client.post("/orgs", json={"id": "acme"})

    assert response.status_code == status
    assert ("acme" in descope.tenant.tenants) == (status == 201)


@pytest.mark.parametrize(
    ("unavailable", "fail_delete"), [(True, False), (False, False), (False, True)], ids=["outage", "role", "rollback"]
)
@pytest.mark.usefixtures("self_serve")
def test_a_failed_create_is_rolled_back(
    monkeypatch: pytest.MonkeyPatch,
    descope: SimpleNamespace,
    logs: pytest.LogCaptureFixture,
    unavailable: bool,
    fail_delete: bool,
) -> None:
    monkeypatch.setattr(organizations, "DESCOPE_ORG_ADMIN_ROLE", "Missing Role")
    descope.tenant.unavailable = unavailable
    descope.tenant.fail_delete = fail_delete
    _as(monkeypatch, {}, None)

    assert _client.post("/orgs", json={"id": "acme"}).status_code == 503
    assert ("acme" in descope.tenant.tenants) is fail_delete
    failure = "ConnectionError" if unavailable else "AuthException 400 Role not found"
    assert f"Descope failed to create the organization: {failure}" in logs.text


@pytest.mark.description("An invite takes effect only after the invitee accepts it.")
def test_invites_need_the_invitees_acceptance(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    descope.tenant.create(name="Acme", id="acme")
    descope.user.add("U-carol", "carol-sso", "carol@other.com")
    _as(monkeypatch, {"acme": (ADMIN,)}, "acme")

    new = _client.post("/orgs/members", json={"email": "Bob@Gmail.com"})
    existing = _client.post("/orgs/members", json={"email": "carol@other.com"})
    invalid = _client.post("/orgs/members", json={"email": "bob"})

    assert new.json() == {"organization": "acme", "email": "bob@gmail.com"}
    assert existing.json() == {"organization": "acme", "email": "carol@other.com"}
    assert invalid.status_code == 422
    assert descope.user.users["bob@gmail.com"]["userTenants"] == []
    assert descope.user.users["carol-sso"]["userTenants"] == []
    assert len(descope.user.users) == 3

    _as(monkeypatch, {}, None, email="carol@other.com", user_id="U-carol", login_id="carol-sso")
    assert _client.get("/orgs").json()["invitations"] == ["acme"]
    accepted = _client.post("/orgs/invitations/acme/accept")

    assert accepted.status_code == 204, accepted.text
    assert accepted.content == b""
    assert descope.user.users["carol-sso"]["userTenants"] == [{"tenantId": "acme", "roleNames": []}]
    remaining = database_session.exec(select(OrganizationInvite.email)).all()
    assert remaining == ["bob@gmail.com"]


@pytest.mark.description(
    "An invite emails the invitee a link to the web app when the Tracker has a sender.\n"
    "\n"
    "Test cases:\n"
    "- No email is sent without a sender.\n"
    "- The email names the inviter and organization and sets no reply address.\n"
    "- The HTML body links to the web app and shows the Valkyrie logo.\n"
    "- A send that fails still saves the invitation."
)
def test_invites_are_emailed_when_a_sender_is_configured(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    ses = MagicMock()
    monkeypatch.setattr("tracker.clients.email._ses_client", lambda: ses)
    descope.tenant.create(name="Acme", id="acme")
    _as(monkeypatch, {"acme": (ADMIN,)}, "acme")

    assert _client.post("/orgs/members", json={"email": BOB}).status_code == 200
    ses.send_email.assert_not_called()

    monkeypatch.setattr("tracker.config.INVITE_EMAIL_SENDER", "noreply@example.com")
    monkeypatch.setattr("tracker.config.PLATFORM_URL", "https://app.example.com")
    assert _client.post("/orgs/members", json={"email": BOB}).status_code == 200

    sent = ses.send_email.call_args.kwargs
    assert sent["FromEmailAddress"] == "Valkyrie <noreply@example.com>"
    assert sent["Destination"] == {"ToAddresses": [BOB]}
    assert "ReplyToAddresses" not in sent

    content = sent["Content"]["Simple"]
    assert content["Subject"] == {"Data": "alice@acme.com invited you to join acme on Valkyrie", "Charset": "UTF-8"}
    assert content["Body"]["Text"]["Charset"] == "UTF-8"
    assert content["Body"]["Html"]["Charset"] == "UTF-8"
    assert "https://app.example.com/?invitation=acme\n" in content["Body"]["Text"]["Data"]
    assert "valkyrie org accept acme" in content["Body"]["Text"]["Data"]
    assert 'href="https://app.example.com/?invitation=acme"' in content["Body"]["Html"]["Data"]
    assert 'src="https://valkyrie.vals.ai/email/valkyrie-logo.png"' in content["Body"]["Html"]["Data"]
    assert "Attachments" not in content

    ses.send_email.side_effect = ClientError({"Error": {"Code": "MessageRejected", "Message": "rejected"}}, "SendEmail")

    assert _client.post("/orgs/members", json={"email": "carol@other.com"}).status_code == 200
    assert set(database_session.exec(select(OrganizationInvite.email))) == {BOB, "carol@other.com"}


@pytest.mark.description(
    "Invitation rate limits reject bursts with 429 before creating Descope users or sending email.\n"
    "\n"
    "Test cases:\n"
    "- Per-user hourly cap blocks further invites even after earlier invites are cancelled.\n"
    "- Per-org hourly cap blocks invites across multiple admins.\n"
    "- Stage-wide daily cap blocks invites across separate organizations.\n"
    "- Pending-invite cap blocks new invitees while allowing resends to existing invitees."
)
def test_invite_member_enforces_rate_and_pending_limits(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    monkeypatch.setattr(organizations, "_MAX_INVITES_PER_USER_PER_HOUR", 2)
    monkeypatch.setattr(organizations, "_MAX_INVITES_PER_ORG_PER_HOUR", 3)
    monkeypatch.setattr(organizations, "_MAX_INVITES_GLOBAL_PER_DAY", 4)
    monkeypatch.setattr(organizations, "_MAX_PENDING_INVITES_PER_ORG", 2)
    descope.tenant.create(name="Acme", id="acme")
    descope.tenant.create(name="Beta", id="beta")
    _as(monkeypatch, {"acme": (ADMIN,)}, "acme", user_id="U-alice")

    assert _client.post("/orgs/members", json={"email": "a@example.com"}).status_code == 200
    assert _client.delete("/orgs/members/a@example.com").status_code == 204
    assert _client.post("/orgs/members", json={"email": "b@example.com"}).status_code == 200
    blocked_user = _client.post("/orgs/members", json={"email": "c@example.com"})
    assert blocked_user.status_code == 429
    assert "c@example.com" not in descope.user.users

    _as(monkeypatch, {"acme": (ADMIN,)}, "acme", email="admin2@acme.com", user_id="U-admin2", login_id="admin2")
    assert _client.post("/orgs/members", json={"email": "c@example.com"}).status_code == 200
    blocked_org = _client.post("/orgs/members", json={"email": "d@example.com"})
    assert blocked_org.status_code == 429
    assert "d@example.com" not in descope.user.users

    _as(monkeypatch, {"beta": (ADMIN,)}, "beta", email="admin3@beta.com", user_id="U-admin3", login_id="admin3")
    assert _client.post("/orgs/members", json={"email": "d@example.com"}).status_code == 200
    blocked_global = _client.post("/orgs/members", json={"email": "e@example.com"})
    assert blocked_global.status_code == 429
    assert "e@example.com" not in descope.user.users

    monkeypatch.setattr(organizations, "_MAX_INVITES_PER_USER_PER_HOUR", 10)
    monkeypatch.setattr(organizations, "_MAX_INVITES_PER_ORG_PER_HOUR", 10)
    monkeypatch.setattr(organizations, "_MAX_INVITES_GLOBAL_PER_DAY", 10)
    _as(monkeypatch, {"acme": (ADMIN,)}, "acme", email="admin4@acme.com", user_id="U-admin4", login_id="admin4")
    blocked_pending = _client.post("/orgs/members", json={"email": "f@example.com"})
    assert blocked_pending.status_code == 429
    assert "f@example.com" not in descope.user.users
    resend_existing = _client.post("/orgs/members", json={"email": "b@example.com"})
    assert resend_existing.status_code == 200


@pytest.mark.usefixtures("bob")
def test_operator_created_interview_organization_can_be_joined_and_selected(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    organization = "interview-candidate"
    descope.tenant.create(name="Interview Candidate", id=organization)
    descope.user.add_tenant("google-alice", organization)
    descope.user.add_tenant_roles("google-alice", organization, [ADMIN])
    _as(monkeypatch, {organization: (ADMIN,)}, organization)

    invited = _client.post("/orgs/members", json={"email": BOB})
    assert (invited.status_code, invited.json()) == (200, {"organization": organization, "email": BOB})

    _as_bob(monkeypatch)
    assert _client.get("/orgs").json()["invitations"] == [organization]
    accepted = _client.post(f"/orgs/invitations/{organization}/accept")
    assert accepted.status_code == 204, accepted.text
    assert descope.user.users[BOB]["userTenants"] == [{"tenantId": organization, "roleNames": []}]

    _as(monkeypatch, {organization: ()}, organization, email=BOB, user_id="U-bob", login_id=BOB)
    listed = _client.get("/orgs")
    members = _client.get("/orgs/members")
    assert listed.status_code == 200
    assert listed.json()["organizations"] == [{"id": organization, "admin": False, "current": True}]
    assert members.status_code == 200
    assert members.json()["organization"] == organization


@pytest.mark.usefixtures("bob")
def test_invitations_go_only_to_the_verified_invitee(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    _invite(database_session, BOB)

    _as(monkeypatch, {}, None, email="mallory@gmail.com", user_id="U-mallory", login_id="mallory")
    assert _client.post("/orgs/invitations/acme/accept").status_code == 404
    _as_bob(monkeypatch, verified=False)
    assert _client.post("/orgs/invitations/acme/accept").status_code == 403
    _as_bob(monkeypatch)
    assert _client.delete("/orgs/invitations/acme").status_code == 204

    assert database_session.exec(select(OrganizationInvite)).all() == []
    assert descope.user.users[BOB]["userTenants"] == []


@pytest.mark.description(
    "Inviting or removing members as a non-admin of the selected org is refused, while listing orgs still works."
)
@pytest.mark.parametrize(
    ("memberships", "current", "status", "detail"),
    [
        ({}, None, 400, NO_ORGANIZATION),
        ({"acme": (ADMIN,), "beta": ()}, None, 400, SEVERAL_ORGANIZATIONS),
        ({"beta": (ADMIN,)}, "acme", 403, NOT_A_MEMBER),
        ({"acme": ()}, "acme", 403, "Only organization admins can manage members"),
    ],
    ids=["none", "several", "removed", "member"],
)
def test_only_admins_of_the_chosen_organization_manage_members(
    monkeypatch: pytest.MonkeyPatch,
    descope: SimpleNamespace,
    memberships: dict[str, tuple[str, ...]],
    current: str | None,
    status: int,
    detail: str,
) -> None:
    _as(monkeypatch, memberships, current)

    responses = [
        _client.post("/orgs/members", json={"email": BOB}),
        _client.patch(f"/orgs/members/{BOB}", json={"admin": True}),
        _client.delete(f"/orgs/members/{BOB}"),
    ]

    assert {(response.status_code, response.json()["detail"]) for response in responses} == {(status, detail)}
    assert _client.get("/orgs").status_code == 200


@pytest.mark.description("Removing a member revokes only their keys in that organization.")
def test_members_and_invitations_are_listed_and_removed(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    descope.user.add_tenant("google-alice", "acme")
    descope.user.add_tenant_roles("google-alice", "acme", [ADMIN])
    descope.user.add("U-carol", "carol-sso", "carol@other.com")
    descope.user.add_tenant("carol-sso", "acme")
    descope.access_key.keys = {
        key_id: {"id": key_id, "keyTenants": [{"tenantId": tenant}], "customClaims": {"user_id": user_id}}
        for key_id, tenant, user_id in [
            ("K-carol-acme", "acme", "U-carol"),
            ("K-carol-ci", "acme", "U-carol"),
            ("K-carol-beta", "beta", "U-carol"),
            ("K-alice-acme", "acme", "U-alice"),
        ]
    }
    descope.access_key.keys["K-carol-shared"] = {
        "id": "K-carol-shared",
        "keyTenants": [{"tenantId": "acme"}, {"tenantId": "beta"}],
        "customClaims": {"user_id": "U-carol"},
    }
    _invite(database_session, BOB)
    _as(monkeypatch, {"acme": (ADMIN,)}, "acme")

    listed = _client.get("/orgs/members").json()
    reinvited = _client.post("/orgs/members", json={"email": "carol@other.com"})
    removed = _client.delete("/orgs/members/carol@other.com")
    cancelled = _client.delete("/orgs/members/bob@gmail.com")
    yourself = _client.delete("/orgs/members/alice@acme.com")
    stranger = _client.delete("/orgs/members/nobody@acme.com")

    assert listed == {
        "organization": "acme",
        "members": [
            {"email": "alice@acme.com", "name": None, "admin": True, "status": "active"},
            {"email": "carol@other.com", "name": None, "admin": False, "status": "active"},
            {"email": "bob@gmail.com", "name": None, "admin": False, "status": "invited"},
        ],
    }
    assert reinvited.status_code == 409
    assert "already a member" in reinvited.json()["detail"]
    assert [r.status_code for r in (removed, cancelled, yourself, stranger)] == [204, 204, 400, 404]
    assert descope.user.users["carol-sso"]["userTenants"] == []
    assert set(descope.access_key.keys) == {"K-carol-beta", "K-alice-acme", "K-carol-shared"}
    assert set(database_session.exec(select(AccessKeyRevocation.key_id))) == {"K-carol-acme", "K-carol-ci"}
    assert descope.user.logged_out == ["U-carol"]
    assert database_session.exec(select(OrganizationInvite)).all() == []


@pytest.mark.description(
    "An org admin can grant and revoke admin for another active member, and self or non-member updates are refused."
)
def test_org_admins_can_assign_and_remove_admin_role(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    descope.user.add_tenant("google-alice", "acme")
    descope.user.add_tenant_roles("google-alice", "acme", [ADMIN])
    descope.user.add("U-carol", "carol-sso", "carol@other.com")
    descope.user.add_tenant("carol-sso", "acme")
    _invite(database_session, BOB)
    invalidated: list[str] = []
    monkeypatch.setattr(organizations, "invalidate_user_cache", invalidated.append)
    _as(monkeypatch, {"acme": (ADMIN,)}, "acme")

    promoted = _client.patch("/orgs/members/carol@other.com", json={"admin": True})
    promoted_again = _client.patch("/orgs/members/carol@other.com", json={"admin": True})
    demoted = _client.patch("/orgs/members/carol@other.com", json={"admin": False})
    demoted_again = _client.patch("/orgs/members/carol@other.com", json={"admin": False})
    yourself = _client.patch("/orgs/members/alice@acme.com", json={"admin": False})
    invited = _client.patch(f"/orgs/members/{BOB}", json={"admin": True})
    stranger = _client.patch("/orgs/members/nobody@acme.com", json={"admin": True})

    assert promoted.status_code == 200
    assert promoted.json() == {"email": "carol@other.com", "name": None, "admin": True, "status": "active"}
    assert promoted_again.status_code == 200
    assert demoted.status_code == 200
    assert demoted.json() == {"email": "carol@other.com", "name": None, "admin": False, "status": "active"}
    assert demoted_again.status_code == 200
    assert [r.status_code for r in (yourself, invited, stranger)] == [400, 404, 404]
    assert descope.user.users["carol-sso"]["userTenants"] == [{"tenantId": "acme", "roleNames": []}]
    assert invalidated == ["U-carol", "U-carol"]


def _carol_in_acme_with_a_key_and_an_invite(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    descope.user.add("U-carol", "carol-sso", "carol@other.com")
    descope.user.add_tenant("carol-sso", "acme")
    descope.access_key.keys = {
        "K-carol-acme": {
            "id": "K-carol-acme",
            "keyTenants": [{"tenantId": "acme"}],
            "customClaims": {"user_id": "U-carol"},
        }
    }
    _invite(database_session, "carol@other.com")
    _as(monkeypatch, {"acme": (ADMIN,)}, "acme")


@pytest.mark.description("A removal that Descope fails partway leaves the member removable, and repeating it finishes.")
def test_a_partial_removal_is_finished_by_repeating_it(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    _carol_in_acme_with_a_key_and_an_invite(monkeypatch, descope, database_session)
    descope.user.fail_remove_tenant = True

    failed = _client.delete("/orgs/members/carol@other.com")
    descope.user.fail_remove_tenant = False
    repeated = _client.delete("/orgs/members/carol@other.com")

    assert [failed.status_code, repeated.status_code] == [503, 204]
    assert descope.user.users["carol-sso"]["userTenants"] == []
    assert descope.access_key.keys == {}
    assert database_session.exec(select(OrganizationInvite)).all() == []


@pytest.mark.description("A removal whose invitation delete fails to commit leaves the member in Descope untouched.")
def test_a_failed_invitation_commit_leaves_descope_untouched(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    _carol_in_acme_with_a_key_and_an_invite(monkeypatch, descope, database_session)

    def fail_commit(self: OrganizationInviteRepository) -> None:
        raise OperationalError("COMMIT", None, ConnectionError("database is unavailable"))

    monkeypatch.setattr(OrganizationInviteRepository, "commit", fail_commit)

    response = TestClient(app, raise_server_exceptions=False).delete("/orgs/members/carol@other.com")

    assert response.status_code == 500
    assert descope.user.users["carol-sso"]["userTenants"] == [{"tenantId": "acme", "roleNames": []}]
    assert set(descope.access_key.keys) == {"K-carol-acme"}
    assert descope.user.logged_out == []
    assert [invite.email for invite in database_session.exec(select(OrganizationInvite))] == ["carol@other.com"]


@pytest.mark.usefixtures("bob")
def test_invitations_expire_after_two_weeks(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    descope.tenant.create(name="Acme", id="acme")
    _invite(database_session, BOB, age=timedelta(days=15))
    _as_bob(monkeypatch)

    assert _client.get("/orgs").json()["invitations"] == []
    assert _client.post("/orgs/invitations/acme/accept").status_code == 404
    assert descope.user.users[BOB]["userTenants"] == []

    _as(monkeypatch, {"acme": (ADMIN,)}, "acme")
    assert _client.post("/orgs/members", json={"email": BOB}).status_code == 200
    _as_bob(monkeypatch)
    assert _client.get("/orgs").json()["invitations"] == ["acme"]


@pytest.mark.usefixtures("bob")
def test_an_invitation_to_a_deleted_organization_is_dropped(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, database_session: Session
) -> None:
    _invite(database_session, BOB)
    _as_bob(monkeypatch)

    response = _client.post("/orgs/invitations/acme/accept")

    assert response.status_code == 404
    assert "does not exist" in response.json()["detail"]
    assert database_session.exec(select(OrganizationInvite)).all() == []
    assert descope.user.users[BOB]["userTenants"] == []


@pytest.mark.description("The member list follows every directory page and returns all members in order.")
def test_members_are_listed_across_pages(monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace) -> None:
    monkeypatch.setattr(organizations, "_MEMBERS_PAGE_SIZE", 2)
    for n in range(5):
        descope.user.add(f"U-{n}", f"user-{n}", f"user-{n}@acme.com")
        descope.user.add_tenant(f"user-{n}", "acme")
    _as(monkeypatch, {"acme": ()}, "acme")

    members = _client.get("/orgs/members").json()["members"]

    assert [member["email"] for member in members] == [f"user-{n}@acme.com" for n in range(5)]


class _LocalSigningKey:
    def __init__(self, *, fail: bool = False) -> None:
        self._private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self._fail = fail
        self.calls = 0

    def public_key(self) -> RSAPublicKey:
        return self._private.public_key()

    def sign(self, message: bytes) -> bytes:
        self.calls += 1
        if self._fail:
            raise RuntimeError("KMS unavailable")
        return self._private.sign(message, padding.PKCS1v15(), hashes.SHA256())


@pytest.mark.description(
    "`GET /orgs?include_usage_token=true` returns a usage token for the current organization and omits it by default."
)
def test_list_organizations_includes_usage_token_only_when_requested(
    monkeypatch: pytest.MonkeyPatch, database_session: Session
) -> None:
    org = Org(name="acme")
    database_session.add(org)
    database_session.commit()
    database_session.refresh(org)
    key = _LocalSigningKey()
    issuer = UsageTokenIssuer(url="https://tracker.test", env="dev", key=key)
    monkeypatch.setitem(app.dependency_overrides, optional_usage_token_issuer, lambda: issuer)
    _as(monkeypatch, {"acme": (ADMIN,), "beta": ()}, "acme")

    default_response = _client.get("/orgs")
    with_token = _client.get("/orgs", params={"include_usage_token": "true"})

    assert default_response.status_code == 200
    assert default_response.json()["usage_token"] is None
    assert key.calls == 1
    assert with_token.status_code == 200
    usage_token = with_token.json()["usage_token"]
    assert usage_token is not None
    claims = jwt.decode(
        usage_token["token"], key.public_key(), algorithms=["RS256"], audience="usage", issuer="https://tracker.test"
    )
    assert (claims["sub"], claims["org_id"], claims["env"], claims["scope"]) == (
        "U-alice",
        str(org.id),
        "dev",
        "usage:read usage:admin",
    )
    assert datetime.fromisoformat(usage_token["expires_at"]).timestamp() == claims["exp"]
    _as(monkeypatch, {"acme": (), "beta": ()}, "acme")
    member_claims = jwt.decode(
        _client.get("/orgs", params={"include_usage_token": "true"}).json()["usage_token"]["token"],
        key.public_key(),
        algorithms=["RS256"],
        audience="usage",
        issuer="https://tracker.test",
    )
    assert member_claims["scope"] == "usage:read"


@pytest.mark.description(
    "`GET /orgs?include_usage_token=true` still succeeds with no usage token when the issuer, current org, or signing fails."
)
@pytest.mark.parametrize("case", ["no-issuer", "no-current", "missing-org", "signing-error"])
def test_list_organizations_usage_token_degrades_gracefully(
    monkeypatch: pytest.MonkeyPatch, database_session: Session, case: str
) -> None:
    if case != "missing-org":
        database_session.add(Org(name="acme"))
        database_session.commit()
    issuer = (
        None
        if case == "no-issuer"
        else UsageTokenIssuer(url="https://tracker.test", env="dev", key=_LocalSigningKey(fail=case == "signing-error"))
    )
    monkeypatch.setitem(app.dependency_overrides, optional_usage_token_issuer, lambda: issuer)
    _as(monkeypatch, {"acme": (ADMIN,), "beta": ()}, None if case == "no-current" else "acme")

    response = _client.get("/orgs", params={"include_usage_token": "true"})

    assert response.status_code == 200
    assert response.json()["usage_token"] is None
    assert [entry["id"] for entry in response.json()["organizations"]] == ["acme", "beta"]


@pytest.mark.description("An organization ID that matches a platform URL path is refused before anything is created.")
@pytest.mark.parametrize("organization", ["assets", "fonts", "tracker", "payments", "usage"])
@pytest.mark.usefixtures("self_serve")
def test_platform_paths_are_refused_as_organization_ids(
    monkeypatch: pytest.MonkeyPatch, descope: SimpleNamespace, organization: str
) -> None:
    _as(monkeypatch, {}, None)

    response = _client.post("/orgs", json={"id": organization})

    assert response.status_code == 409
    assert response.json()["detail"] == (
        f"Organization ID {organization!r} is reserved because Valkyrie uses /{organization}/ for its own URLs. "
        "Choose another ID."
    )
    assert descope.tenant.tenants == {}


@pytest.mark.description(
    "Org creation calls payments for an instant signup credit, releases the initial hold when granted, and keeps it otherwise."
)
@pytest.mark.parametrize(
    ("method", "payments_result", "expect_hold"),
    [
        ("post", {"granted": True, "amount_usd": "25.00"}, False),
        ("get", {"granted": True, "amount_usd": "25.00"}, False),
        ("post", {"granted": False, "amount_usd": "0.00"}, True),
        ("post", "error", True),
    ],
)
@pytest.mark.usefixtures("self_serve", "descope")
def test_instant_signup_credit_releases_or_keeps_initial_hold(
    monkeypatch: pytest.MonkeyPatch,
    database_session: Session,
    method: str,
    payments_result: dict[str, Any] | str,
    expect_hold: bool,
) -> None:
    monkeypatch.setattr(organizations.config, "USAGE_EXPORT_TOKEN", "export-secret")
    monkeypatch.setattr(organizations.config, "PAYMENT_SERVICE_URL", "http://payments.local:8000")
    calls: list[dict[str, Any]] = []

    def fake_post(url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: Any) -> Response:
        calls.append({"url": url, "headers": headers, "json": json})
        if payments_result == "error":
            raise ConnectError("unreachable", request=Request("POST", url))
        return Response(200, json=payments_result, request=Request("POST", url))

    monkeypatch.setattr(payments_client.httpx, "post", fake_post)
    _as(monkeypatch, {}, None, email="founder@fresh.io")

    if method == "post":
        response = _client.post("/orgs", json={"id": "fresh-org"})
        assert response.status_code == 201
        org_name = "fresh-org"
    else:
        response = _client.get("/orgs")
        assert response.status_code == 200
        org_name = response.json()["organizations"][0]["id"]

    org = database_session.exec(select(Org).where(Org.name == org_name)).one()
    assert len(calls) == 1
    assert calls[0]["url"] == "http://payments.local:8000/internal/signup-credits"
    assert calls[0]["headers"] == {"Authorization": "Bearer export-secret"}
    assert (
        calls[0]["json"]["org_id"],
        calls[0]["json"]["name"],
        calls[0]["json"]["email"],
        calls[0]["json"]["internal"],
    ) == (
        str(org.id),
        org_name,
        "founder@fresh.io",
        False,
    )
    assert (database_session.get(OrgRunHold, org.id) is not None) is expect_hold
