import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlmodel import Session

import tracker.api.secrets as secrets_api
from tracker import config
from tracker.aws.secrets import ListedSecret, SecretBeingDeletedError, SecretsManagerStore
from main import app
from tests.utils import TEST_ORG_ID
from tracker.auth.identity import RequestIdentity, get_current_org, get_current_starter
import tracker.auth.descope as auth_descope
import tracker.auth.identity as auth_identity
from tracker.database.models import Org, OrgProviderSecret
from tracker.exceptions import SecretAccessDeniedError, SecretDecryptionError, SecretNotFoundError, SecretsError
from tracker.local import config as local_config
from tracker.local.resources import LocalResources

_client = TestClient(app)
_PREFIX = f"valkyrie/tenants/{TEST_ORG_ID}/"
_POOL_SECRET = {
    "VALS_SANDBOX_API_URL": "https://sandbox.example.com",
    "VALS_SANDBOX_API_KEY": "key",
    "VALS_SANDBOX_BACKEND": "hostpool",
}


@pytest.mark.description(
    "Secret writes check org-admin authorization before resolving the organization and preserve member denials."
)
@pytest.mark.parametrize("admin", [False, True], ids=["member", "admin"])
def test_secret_writes_authorize_before_resolving_org(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch, admin: bool
) -> None:
    user_id = f"U-secret-{int(admin)}"
    client = MagicMock()
    client.mgmt.user.load_by_user_id.return_value = {
        "user": {
            "userTenants": [{"tenantId": "acme.example", "roleNames": [config.DESCOPE_ORG_ADMIN_ROLE] if admin else []}]
        }
    }
    client.mgmt.fga.check.return_value = [{"allowed": False}]
    monkeypatch.setattr(auth_identity, "AUTH_REQUIRED", True)
    monkeypatch.setattr(auth_descope, "DESCOPE_MANAGEMENT_KEY", "local-fake")
    monkeypatch.setattr(auth_descope, "client", client)
    monkeypatch.setattr(auth_descope, "user_client", client)
    monkeypatch.setattr(
        auth_descope, "validate_bearer", lambda _token: {"sub": user_id, "tenants": {"acme.example": {}}}
    )
    monkeypatch.delitem(app.dependency_overrides, auth_identity._get_credentials, raising=False)
    visits = 0

    def organization() -> Org:
        nonlocal visits
        visits += 1
        assert client.mgmt.user.load_by_user_id.call_count >= 1
        return Org(id=TEST_ORG_ID, name="acme.example", storage_key="test-bucket")

    monkeypatch.setitem(app.dependency_overrides, get_current_org, organization)
    headers = {"Authorization": "Bearer local-fake"}

    saved = _client.put("/secrets/daytona", headers=headers, json={"value": "local-value"})
    removed = _client.delete("/secrets/daytona", headers=headers)

    assert saved.status_code == removed.status_code == (200 if admin else 403)
    assert visits == (2 if admin else 0)
    assert store.put.await_count == store.delete.await_count == int(admin)


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    secret_store = MagicMock(spec=SecretsManagerStore)
    secret_store.list_secrets.return_value = []
    secret_store.delete.return_value = True
    monkeypatch.setattr(secrets_api, "resolve_org_aws_runtime", lambda _org: MagicMock())
    monkeypatch.setattr(secrets_api, "SecretsManagerStore", lambda _clients: secret_store)
    return secret_store


@pytest.mark.description(
    "Secret ownership checks preserve missing and denied behavior while decryption faults propagate."
)
@pytest.mark.parametrize(
    "error", [None, SecretNotFoundError("missing"), SecretAccessDeniedError("denied"), SecretDecryptionError("decrypt")]
)
async def test_require_own_secret_lookup_errors(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch, error: SecretsError | None
) -> None:
    monkeypatch.setattr(secrets_api, "AUTH_REQUIRED", True)
    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "")
    store.get.side_effect = error
    org = Org(id=TEST_ORG_ID, name="acme.example", storage_key="test-bucket")
    if isinstance(error, SecretDecryptionError):
        with pytest.raises(SecretDecryptionError) as captured:
            await secrets_api.require_own_secret("daytona", org)
        assert captured.value is error
    elif error is not None:
        with pytest.raises(HTTPException) as captured_http:
            await secrets_api.require_own_secret("daytona", org)
        assert captured_http.value.status_code == 404
        assert (
            captured_http.value.detail
            == "Secret 'daytona' does not exist; create it with `valkyrie secret set daytona`"
        )
    else:
        await secrets_api.require_own_secret("daytona", org)
    store.get.assert_awaited_once_with(f"{_PREFIX}daytona")


@pytest.mark.description("Setting a secret stores it under the org prefix with its tags.")
def test_set_stores_the_secret_under_the_org_prefix_with_its_tags(store: MagicMock) -> None:
    response = _client.put("/secrets/daytona", json={"value": '{"api_key": "x"}'})

    assert response.status_code == 200
    assert response.json() == {
        "name": "daytona",
        "reference": f"{_PREFIX}daytona",
        "created_at": None,
        "updated_at": None,
        "created_by": None,
    }
    store.put.assert_awaited_once_with(
        f"{_PREFIX}daytona", '{"api_key": "x"}', tags={"valkyrie:org-id": str(TEST_ORG_ID)}, created_by=None
    )


@pytest.mark.description("Setting a secret with an invalid name is rejected.")
@pytest.mark.parametrize("name", ["bad name", "a$b", "x" * 129])
def test_set_rejects_invalid_names(store: MagicMock, name: str) -> None:
    response = _client.put(f"/secrets/{name}", json={"value": "value"})

    assert response.status_code == 422
    store.put.assert_not_awaited()


@pytest.mark.description("A bad secret value is rejected without echoing it.")
@pytest.mark.parametrize(
    "value",
    ["", "s3cret-" * 10000, "s3cret-\ud800", "s3cret-" + "é" * 40000],
    ids=["empty", "long", "surrogate", "bytes"],
)
def test_set_rejects_bad_values_without_echoing_them(store: MagicMock, value: str) -> None:
    response = _client.put(
        "/secrets/daytona", content=json.dumps({"value": value}), headers={"Content-Type": "application/json"}
    )

    assert response.status_code == 400
    assert "s3cret" not in response.text
    store.put.assert_not_awaited()


@pytest.mark.description("A malformed body is rejected without echoing it.")
@pytest.mark.parametrize(
    "body",
    [{"value": {"token": "s3cret"}}, {"value": ["s3cret"]}, {"token": "s3cret"}, "s3cret"],
    ids=["object", "list", "missing", "string"],
)
def test_set_rejects_malformed_bodies_without_echoing_them(store: MagicMock, body: object) -> None:
    response = _client.put("/secrets/daytona", json=body)

    assert response.status_code == 422
    assert "s3cret" not in response.text
    store.put.assert_not_awaited()


@pytest.mark.description("Listing secrets returns names, references, dates and creators but no values.")
def test_list_returns_names_and_references_without_values(store: MagicMock) -> None:
    created, changed = datetime(2026, 1, 2, tzinfo=UTC), datetime(2026, 3, 4, tzinfo=UTC)
    store.list_secrets.return_value = [
        ListedSecret(f"{_PREFIX}daytona", created_at=created, updated_at=changed, created_by="ada@example.com"),
        ListedSecret(f"{_PREFIX}modal"),
    ]

    response = _client.get("/secrets")

    assert response.status_code == 200
    assert response.json() == {
        "secrets": [
            {
                "name": "daytona",
                "reference": f"{_PREFIX}daytona",
                "created_at": "2026-01-02T00:00:00Z",
                "updated_at": "2026-03-04T00:00:00Z",
                "created_by": "ada@example.com",
            },
            {
                "name": "modal",
                "reference": f"{_PREFIX}modal",
                "created_at": None,
                "updated_at": None,
                "created_by": None,
            },
        ]
    }
    store.list_secrets.assert_awaited_once_with(_PREFIX)


@pytest.mark.description("Listing secrets hides managed Gateway keys while keeping user-managed secrets.")
def test_list_hides_managed_gateway_secrets(store: MagicMock) -> None:
    store.list_secrets.return_value = [
        ListedSecret(f"{_PREFIX}daytona"),
        ListedSecret(f"{_PREFIX}model-gateway-00000000-0000-0000-0000-0000000000aa"),
        ListedSecret(f"{_PREFIX}projects/gateway-keys/00000000-0000-0000-0000-0000000000aa"),
        ListedSecret(f"{_PREFIX}model-gateway-custom"),
    ]

    response = _client.get("/secrets")

    assert response.status_code == 200
    assert [entry["name"] for entry in response.json()["secrets"]] == ["daytona", "model-gateway-custom"]


@pytest.mark.description("Setting or deleting a managed Gateway secret name is rejected without touching storage.")
def test_set_and_remove_reject_managed_gateway_secrets(store: MagicMock) -> None:
    managed = "model-gateway-00000000-0000-0000-0000-0000000000aa"

    saved = _client.put(f"/secrets/{managed}", json={"value": "value"})
    removed = _client.delete(f"/secrets/{managed}")

    assert saved.status_code == 400
    assert removed.status_code == 400
    assert "managed Gateway credential" in saved.json()["detail"]
    assert "managed Gateway credential" in removed.json()["detail"]
    store.put.assert_not_awaited()
    store.delete.assert_not_awaited()


@pytest.mark.description("Removing a missing secret reports that it does not exist.")
@pytest.mark.parametrize(("deleted", "status"), [(True, 200), (False, 404)])
def test_remove_reports_a_missing_secret_as_not_existing(store: MagicMock, deleted: bool, status: int) -> None:
    store.delete.return_value = deleted

    response = _client.delete("/secrets/daytona")

    assert response.status_code == status
    store.delete.assert_awaited_once_with(f"{_PREFIX}daytona")
    if not deleted:
        assert response.json()["detail"] == "Secret 'daytona' does not exist"


@pytest.mark.description("Local Trackers have no secret storage.")
def test_local_runs_have_no_secret_storage(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path))

    response = TestClient(app, base_url="http://localhost").get("/secrets")

    assert (response.status_code, response.json()["detail"]) == (
        400,
        "This Valkyrie server reads secrets from its secrets file",
    )


@pytest.mark.description("A local Tracker backed by Secrets Manager lists its secrets.")
def test_local_secrets_manager_tracker_lists_its_secrets(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, store: MagicMock
) -> None:
    monkeypatch.setattr(
        local_config, "resources", LocalResources(data_root=tmp_path, secrets_manager_region="us-east-1")
    )

    response = TestClient(app, base_url="http://localhost").get("/secrets")

    assert response.status_code == 200, response.text
    store.list_secrets.assert_called_once()


@pytest.mark.description("Setting a secret keeps provider endpoints off internal hosts.")
@pytest.mark.parametrize("url_field", ["DAYTONA_API_URL", "VALS_SANDBOX_API_URL"])
@pytest.mark.parametrize(
    ("url", "shared_tenants", "status"),
    [
        ("http://169.254.170.2/v2/credentials", "", 400),
        ("http://10.0.0.5/api", "", 400),
        ("https://daytona.internal/api", "", 400),
        ("https://app.daytona.io/api", "", 200),
        ("http://10.0.0.5/api", "default", 200),
    ],
    ids=["ecs-credentials", "private", "internal-name", "public", "trusted-tenant"],
)
def test_set_keeps_provider_endpoints_off_internal_hosts(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch, url: str, shared_tenants: str, status: int, url_field: str
) -> None:
    monkeypatch.setattr(secrets_api, "AUTH_REQUIRED", True)
    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", shared_tenants)
    value = json.dumps({"DAYTONA_API_KEY": "k", url_field: url, "DAYTONA_TARGET": "us"})

    response = _client.put("/secrets/daytona", json={"value": value})

    assert response.status_code == status
    assert store.put.await_count == (status == 200)


@pytest.mark.description("Setting a secret whose name is still being deleted reports that.")
def test_set_reports_a_name_still_being_deleted(store: MagicMock) -> None:
    store.put.side_effect = SecretBeingDeletedError("still being deleted")

    response = _client.put("/secrets/daytona", json={"value": "value"})

    assert response.status_code == 409


@pytest.mark.description(
    "On a hosted Tracker, setting and listing a secret return its name with the store reference runs use."
)
@pytest.mark.parametrize(
    ("shared_tenants", "reference"),
    [("internal.example", "daytona"), ("default", f"{_PREFIX}daytona")],
    ids=["customer", "shared-tenant"],
)
def test_hosted_set_and_list_report_the_name_runs_use(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch, shared_tenants: str, reference: str
) -> None:
    monkeypatch.setattr(secrets_api, "AUTH_REQUIRED", True)
    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", shared_tenants)
    store.list_secrets.return_value = [ListedSecret(f"{_PREFIX}daytona")]

    saved = _client.put("/secrets/daytona", json={"value": "v"})
    listed = _client.get("/secrets")

    empty = {"created_at": None, "updated_at": None, "created_by": None}
    assert saved.json() == {"name": "daytona", "reference": reference, **empty}
    assert listed.json() == {"secrets": [{"name": "daytona", "reference": reference, **empty}]}


@pytest.mark.description(
    "Authenticated secret writes require an org admin on every stage, while no-auth and self-hosted Trackers stay open.\n"
    "\n"
    "Test cases:\n"
    "- A Descope tenant admin or platform org admin can write with a session or user-bound access key.\n"
    "- Members, admins of another organization, non-admin keys, and unbound keys receive 403 without writing.\n"
    "- No-auth and self-hosted Trackers allow secret writes."
)
@pytest.mark.parametrize(
    ("credentials", "roles", "platform_admin", "allowed"),
    [
        (auth_identity._Credentials("acme", user_id="U-1"), {"acme": ("Valkyrie Admin",)}, False, True),
        (auth_identity._Credentials("acme", user_id="U-1"), {"acme": ()}, True, True),
        (auth_identity._Credentials("acme", user_id="U-1"), {"acme": ()}, False, False),
        (auth_identity._Credentials("acme", user_id="U-1"), {"other": ("Valkyrie Admin",), "acme": ()}, False, False),
        (
            auth_identity._Credentials("acme", access_key_id="K-1", user_id="U-1"),
            {"acme": ("Valkyrie Admin",)},
            False,
            True,
        ),
        (auth_identity._Credentials("acme", access_key_id="K-1", user_id="U-1"), {"acme": ()}, True, True),
        (auth_identity._Credentials("acme", access_key_id="K-1", user_id="U-1"), {"acme": ()}, False, False),
        (
            auth_identity._Credentials("acme", access_key_id="K-1", user_id=None),
            {"acme": ("Valkyrie Admin",)},
            True,
            False,
        ),
        (None, {}, False, True),
        (auth_identity._Credentials("acme", self_hosted=True), {}, False, True),
    ],
    ids=[
        "admin-role",
        "platform-org-admin",
        "member",
        "other-org-admin",
        "admin-access-key",
        "platform-admin-access-key",
        "member-access-key",
        "unbound-access-key",
        "no-auth",
        "self-hosted",
    ],
)
def test_only_org_admins_change_secrets(
    store: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    credentials: auth_identity._Credentials | None,
    roles: dict[str, tuple[str, ...]],
    platform_admin: bool,
    allowed: bool,
) -> None:
    org = Org(id=TEST_ORG_ID, name="acme", storage_key="test-bucket")
    monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: org)
    monkeypatch.setitem(app.dependency_overrides, auth_identity._get_credentials, lambda: credentials)
    monkeypatch.setattr(auth_descope, "DESCOPE_MANAGEMENT_KEY", "local-fake")
    monkeypatch.setattr(auth_descope, "client", MagicMock())
    monkeypatch.setattr(auth_descope, "_cached_membership_roles", AsyncMock(return_value=roles))
    monkeypatch.setattr(auth_descope, "_check_platform_org_admin", lambda _m, _u, _o: platform_admin)

    saved = _client.put("/secrets/daytona", json={"value": "v"})
    removed = _client.delete("/secrets/daytona")

    expected = 200 if allowed else 403
    assert (saved.status_code, removed.status_code) == (expected, expected)
    assert store.put.await_count == store.delete.await_count == int(allowed)
    if not allowed:
        assert "Only Valkyrie Admins of acme can change its secrets" in saved.json()["detail"]
        assert "Only Valkyrie Admins of acme can change its secrets" in removed.json()["detail"]


@pytest.mark.description("A save passes the saver's email as the creator, and a save without an email passes none.")
@pytest.mark.parametrize("email", ["ada@example.com", None])
def test_set_passes_the_creator_email_when_known(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch, email: str | None
) -> None:
    monkeypatch.setitem(
        app.dependency_overrides,
        get_current_starter,
        lambda: RequestIdentity(org=Org(id=TEST_ORG_ID, name="default", storage_key="test-bucket"), email=email),
    )

    response = _client.put("/secrets/daytona", json={"value": "v"})

    assert response.status_code == 200, response.text
    store.put.assert_awaited_once_with(
        f"{_PREFIX}daytona", "v", tags={"valkyrie:org-id": str(TEST_ORG_ID)}, created_by=email
    )


@pytest.mark.description(
    "A save from a session without an email claim resolves the creator email from the user profile."
)
def test_set_resolves_creator_email_from_profile_when_session_lacks_email(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = MagicMock()
    client.mgmt.user.load_by_user_id.return_value = {"user": {"email": "Ada@Example.com"}}
    monkeypatch.setattr(auth_identity, "AUTH_REQUIRED", True)
    monkeypatch.setattr(auth_descope, "client", client)
    monkeypatch.setattr(auth_descope, "validate_bearer", lambda _token: {"sub": "U-ada", "tenants": {"default": {}}})
    monkeypatch.setattr(auth_descope, "is_member", AsyncMock(return_value=True))
    monkeypatch.setattr(secrets_api, "is_org_admin", AsyncMock(return_value=True))
    monkeypatch.delitem(app.dependency_overrides, get_current_starter, raising=False)
    monkeypatch.setattr(
        auth_identity,
        "_require_org",
        lambda _name, _session: Org(id=TEST_ORG_ID, name="default", storage_key="test-bucket"),
    )

    response = _client.put("/secrets/daytona", headers={"Authorization": "Bearer session-token"}, json={"value": "v"})

    assert response.status_code == 200, response.text
    client.mgmt.user.load_by_user_id.assert_called_once_with("U-ada")
    store.put.assert_awaited_once_with(
        f"{_PREFIX}daytona", "v", tags={"valkyrie:org-id": str(TEST_ORG_ID)}, created_by="ada@example.com"
    )


@pytest.mark.description("Saving a secret validates `MODEL_GATEWAY_URL` against HTTPS and public-IP destination rules.")
@pytest.mark.parametrize(
    ("self_hosted_url", "url", "expected_status"),
    [
        ("", "https://gateway.example.com", 200),
        ("", "http://gateway.example.com", 400),
        ("", "https://169.254.169.254", 400),
        ("http://gateway.internal:8080", "http://gateway.internal:8080", 200),
    ],
)
def test_set_validates_model_gateway_url(
    store: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    self_hosted_url: str,
    url: str,
    expected_status: int,
) -> None:
    monkeypatch.setattr("tracker.services.gateway.tokens.AUTH_REQUIRED", True)
    monkeypatch.setattr("tracker.config.SELF_HOSTED_MODEL_GATEWAY_URL", self_hosted_url)
    monkeypatch.setattr(
        "tracker.outbound_security.socket.getaddrinfo",
        lambda host, port, type=0: [(2, 1, 6, "", ("93.184.216.34", 443))],
    )

    response = _client.put("/secrets/model-gateway", json={"value": json.dumps({"MODEL_GATEWAY_URL": url})})

    assert response.status_code == expected_status, response.text
    if expected_status == 200:
        store.put.assert_awaited_once()
    else:
        store.put.assert_not_awaited()


@pytest.mark.description(
    "Updating a secret mapped to a sandbox provider rejects malformed provider values with HTTP 400."
)
@pytest.mark.parametrize(
    ("provider", "mapped_name", "value", "expected_status", "expected_detail"),
    [
        ("daytona_v2", "provider-secret", "not-json", 400, "JSON object"),
        ("daytona_v2", "provider-secret", json.dumps({"DAYTONA_API_KEY": "wrong-key"}), 400, "DAYTONA_V2_API_KEY"),
        (
            "modal",
            f"{_PREFIX}provider-secret",
            json.dumps({"MODAL_TOKEN_ID": "bad-id", "MODAL_TOKEN_SECRET": "as-ok"}),
            400,
            "ak-",
        ),
        (
            "modal",
            "provider-secret",
            json.dumps({"MODAL_TOKEN_ID": "ak-ok", "MODAL_TOKEN_SECRET": "bad-secret"}),
            400,
            "as-",
        ),
        ("modal", "provider-secret", json.dumps({"MODAL_TOKEN_ID": "ak-ok", "MODAL_TOKEN_SECRET": "as-ok"}), 200, ""),
        ("vals_sandbox_pool", "provider-secret", json.dumps(_POOL_SECRET), 200, ""),
        (
            "vals_sandbox_pool",
            "provider-secret",
            json.dumps({**_POOL_SECRET, "VALS_SANDBOX_BACKEND": None}),
            400,
            "VALS_SANDBOX_BACKEND",
        ),
        (None, "provider-secret", "plain-api-key", 200, ""),
    ],
    ids=[
        "non-json",
        "missing-daytona-v2-key",
        "qualified-bad-modal-id",
        "bad-modal-secret",
        "valid-modal",
        "valid-pool",
        "pool-without-backend",
        "unmapped",
    ],
)
def test_set_validates_mapped_sandbox_provider_secrets(
    store: MagicMock,
    database_session: Session,
    provider: str | None,
    mapped_name: str,
    value: str,
    expected_status: int,
    expected_detail: str,
) -> None:
    if provider is not None:
        database_session.add(OrgProviderSecret(org_id=TEST_ORG_ID, provider=provider, secret_name=mapped_name))
        database_session.commit()

    response = _client.put("/secrets/provider-secret", json={"value": value})

    assert response.status_code == expected_status, response.text
    if expected_status == 200:
        store.put.assert_awaited_once()
    else:
        assert expected_detail in response.json()["detail"]
        store.put.assert_not_awaited()
