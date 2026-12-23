from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import httpx
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlmodel import Session

import main as tracker_main
import tracker.api.providers as providers_api
import tracker.api.secrets as secrets_api
import tracker.auth.descope as auth_descope
import tracker.auth.identity as auth_identity
from main import app
from tests.utils import TEST_ORG_ID
from tracker import config
from tracker.auth.identity import get_current_org
from tracker.aws.secrets import SecretsManagerStore
from tracker.database.models import Org, OrgProviderSecret
from tracker.exceptions import SecretConfigurationError, SecretNotFoundError
from tracker.sandbox_cost import DaytonaUsageAccessError
from tracker.secret_access import runs_on_own_sandbox_account
from tracker.services.runs.providers import validate_provider_destination
from tracker.types import AgentContractRequest, RunSettingsResponse, StartBenchmarkRequest

_client = TestClient(app)
_PREFIX = f"valkyrie/tenants/{TEST_ORG_ID}/"
_OTHER_ORG_ID = UUID("00000000-0000-0000-0000-000000000002")


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    secret_store = MagicMock(spec=SecretsManagerStore)
    _stored(secret_store)
    monkeypatch.setattr(secrets_api, "secret_store", MagicMock(return_value=secret_store))
    monkeypatch.setattr(secrets_api, "AUTH_REQUIRED", True)
    monkeypatch.setattr(providers_api, "check_daytona_usage_access", AsyncMock())
    return secret_store


_VALID_PROVIDER_SECRET = {
    "DAYTONA_API_KEY": "key",
    "DAYTONA_API_URL": "https://app.daytona.io/api",
    "DAYTONA_TARGET": "us",
    "DAYTONA_V2_API_KEY": "key",
    "MODAL_TOKEN_ID": "ak-test",
    "MODAL_TOKEN_SECRET": "as-test",
    "VALS_SANDBOX_API_KEY": "key",
}


def _stored(store: MagicMock, *names: str, values: dict[str, object] | None = None) -> None:
    stored_values = {f"{_PREFIX}{name}": _VALID_PROVIDER_SECRET for name in names}
    if values:
        stored_values.update({f"{_PREFIX}{name}": value for name, value in values.items()})

    def get(reference: str) -> object:
        if reference not in stored_values:
            raise SecretNotFoundError(f"Secret '{reference}' does not exist")
        return stored_values[reference]

    store.get.side_effect = get


@pytest.mark.description(
    "A provider maps only to a secret that exists in the store, and removing an unmapped provider returns 404."
)
def test_members_map_a_provider_to_an_existing_secret(store: MagicMock) -> None:
    _stored(store, "thissecret", "thatsecret")

    mapped = _client.put("/sandbox-providers/daytona", json={"secret_name": "thissecret"})
    replaced = _client.put("/sandbox-providers/daytona", json={"secret_name": "thatsecret"})
    listed = _client.get("/sandbox-providers")
    removed = _client.delete("/sandbox-providers/daytona")
    removed_again = _client.delete("/sandbox-providers/daytona")

    assert mapped.json() == {"providers": {"daytona": "thissecret"}}
    assert replaced.json() == {"providers": {"daytona": "thatsecret"}}
    assert listed.json() == {"providers": {"daytona": "thatsecret"}}
    assert removed.json() == {"providers": {}}
    assert removed_again.status_code == 404
    assert removed_again.json()["detail"] == "Provider 'daytona' has no secret"
    store.get.assert_awaited_with(f"{_PREFIX}thatsecret")


@pytest.mark.description("Mapping a secret outside the organization's store is refused.")
@pytest.mark.parametrize(
    ("secret_name", "looked_up"),
    [
        ("nope", [f"{_PREFIX}nope"]),
        (f"valkyrie/tenants/{_OTHER_ORG_ID}/other", []),
        ("valkyrie/daytona", [f"{_PREFIX}valkyrie/daytona"]),
    ],
    ids=["missing", "other-organization", "shared"],
)
def test_mapping_a_secret_outside_the_organizations_store_is_refused(
    store: MagicMock, secret_name: str, looked_up: list[str]
) -> None:
    response = _client.put("/sandbox-providers/daytona", json={"secret_name": secret_name})

    assert response.status_code == 404
    assert response.json()["detail"] == (
        f"Secret '{secret_name}' does not exist; create it with `valkyrie secret set {secret_name}`"
    )
    assert [awaited.args[0] for awaited in store.get.await_args_list] == looked_up
    assert _client.get("/sandbox-providers").json() == {"providers": {}}


@pytest.mark.description(
    "Shared secret tenants can map a provider to a `valkyrie/` secret name without a secret store read."
)
def test_shared_secret_tenants_map_shared_names_without_a_store_check(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "default")

    response = _client.put("/sandbox-providers/daytona", json={"secret_name": "valkyrie/daytona"})

    assert response.json() == {"providers": {"daytona": "valkyrie/daytona"}}
    store.get.assert_not_awaited()


@pytest.mark.description("An organization sees only its own provider mappings.")
def test_an_organization_only_sees_its_own_mappings(store: MagicMock, database_session: Session) -> None:
    database_session.add(Org(id=_OTHER_ORG_ID, name="other", storage_key="other-bucket"))
    database_session.add(OrgProviderSecret(org_id=_OTHER_ORG_ID, provider="modal", secret_name="theirs"))
    database_session.commit()
    _stored(store, "mine")

    _client.put("/sandbox-providers/daytona", json={"secret_name": "mine"})

    assert _client.get("/sandbox-providers").json() == {"providers": {"daytona": "mine"}}
    assert _client.delete("/sandbox-providers/modal").status_code == 404


@pytest.mark.description("A provider name with an underscore, such as `daytona_v2`, maps like any other.")
def test_underscored_provider_names_map(store: MagicMock) -> None:
    _stored(store, "v2secret")

    assert _client.put("/sandbox-providers/daytona_v2", json={"secret_name": "v2secret"}).status_code == 200
    assert _client.get("/sandbox-providers").json() == {"providers": {"daytona_v2": "v2secret"}}


@pytest.mark.description("Authenticated users cannot map an organization secret to a local or unapproved provider.")
@pytest.mark.parametrize("provider", ["vals_sandbox", "docker", "untrusted"])
def test_unsupported_provider_mapping(provider: str, store: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    _stored(store, "mine")

    response = _client.put(f"/sandbox-providers/{provider}", json={"secret_name": "mine"})

    assert response.status_code == 400
    assert _client.get("/sandbox-providers").json() == {"providers": {}}


@pytest.mark.description(
    "An organization on the shared-secret list maps a Vals Sandbox server but no other unapproved provider."
)
def test_operator_approved_organization_maps_vals_sandbox(store: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "default")

    assert _client.put("/sandbox-providers/vals_sandbox", json={"secret_name": "mine"}).status_code == 200
    assert _client.put("/sandbox-providers/docker", json={"secret_name": "mine"}).status_code == 400
    assert _client.get("/sandbox-providers").json() == {"providers": {"vals_sandbox": "mine"}}


@pytest.mark.description("The pool provider maps only a Vals Sandbox secret that selects the host pool.")
def test_pool_provider_mapping(store: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "default")
    url = "https://sandbox.example.com"
    secret = {"VALS_SANDBOX_API_URL": url, "VALS_SANDBOX_API_KEY": "key"}
    _stored(store, values={"default": secret, "pool": {**secret, "VALS_SANDBOX_BACKEND": "hostpool"}})

    refused = _client.put("/sandbox-providers/vals_sandbox_pool", json={"secret_name": f"{_PREFIX}default"})
    mapped = _client.put("/sandbox-providers/vals_sandbox_pool", json={"secret_name": f"{_PREFIX}pool"})

    assert refused.status_code == 400
    assert "VALS_SANDBOX_BACKEND" in refused.json()["detail"]
    assert mapped.status_code == 200, mapped.text
    assert mapped.json() == {"providers": {"vals_sandbox_pool": f"{_PREFIX}pool"}}


@pytest.mark.description("A runner can map its existing Vals Sandbox key but cannot select a different credential.")
async def test_managed_sandbox_mapping(store: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(
        config, "MANAGED_VALS_SANDBOX_SECRETS", {f"valkyrie/tenants/{TEST_ORG_ID}/vals-sandbox-valsmith-dev"}
    )
    monkeypatch.setattr(config, "MANAGED_VALS_SANDBOX_URL", "https://1.1.1.1")
    _stored(store, "vals-sandbox-valsmith-dev", "other")

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
        mapped = await client.put("/sandbox-providers/vals_sandbox", json={"secret_name": "vals-sandbox-valsmith-dev"})
        denied = await client.put("/sandbox-providers/vals_sandbox", json={"secret_name": "other"})
        providers = await client.get("/sandbox-providers")

    assert mapped.status_code == 200
    assert denied.status_code == 400
    assert providers.json()["providers"] == {"vals_sandbox": "vals-sandbox-valsmith-dev"}


@pytest.mark.description("An invalid provider or secret name returns 422 and saves no mapping.")
@pytest.mark.parametrize(
    ("provider", "body"),
    [
        ("Daytona", {"secret_name": "mine"}),
        ("-daytona", {"secret_name": "mine"}),
        ("x" * 65, {"secret_name": "mine"}),
        ("daytona", {"secret_name": ""}),
        ("daytona", {"secret_name": "bad name"}),
        ("daytona", {"secret_name": "x" * 513}),
        ("daytona", {}),
    ],
)
def test_invalid_providers_and_secret_names_are_rejected(provider: str, body: dict[str, str]) -> None:
    assert _client.put(f"/sandbox-providers/{provider}", json=body).status_code == 422
    assert _client.get("/sandbox-providers").json() == {"providers": {}}


@pytest.mark.description("Only org admins can map or remove sandbox providers on authenticated Trackers.")
@pytest.mark.parametrize(
    ("credentials", "roles", "platform_admin", "status"),
    [
        (auth_identity._Credentials("acme", user_id="U-1"), (), False, 403),
        (auth_identity._Credentials("acme", user_id="U-1"), ("Valkyrie Admin",), False, 200),
        (auth_identity._Credentials("acme", user_id="U-1"), (), True, 200),
        (auth_identity._Credentials("acme", access_key_id="K-1", user_id="U-1"), ("Valkyrie Admin",), False, 200),
        (auth_identity._Credentials("acme", access_key_id="K-1", user_id=None), ("Valkyrie Admin",), True, 403),
    ],
    ids=["member", "admin-role", "platform-org-admin", "admin-access-key", "unbound-access-key"],
)
def test_only_org_admins_change_providers(
    monkeypatch: pytest.MonkeyPatch,
    credentials: auth_identity._Credentials,
    roles: tuple[str, ...],
    platform_admin: bool,
    status: int,
) -> None:
    monkeypatch.setattr(providers_api, "check_daytona_usage_access", AsyncMock())
    monkeypatch.setattr(auth_descope, "DESCOPE_MANAGEMENT_KEY", "local-fake")
    monkeypatch.setattr(auth_descope, "client", MagicMock())
    monkeypatch.setattr(auth_descope, "_cached_membership_roles", AsyncMock(return_value={"acme": roles}))
    monkeypatch.setattr(auth_descope, "_check_platform_org_admin", lambda _m, _u, _o: platform_admin)
    acting = Org(id=TEST_ORG_ID, name="acme", storage_key="test-bucket")
    monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: acting)
    monkeypatch.setitem(app.dependency_overrides, auth_identity._get_credentials, lambda: credentials)

    put = _client.put("/sandbox-providers/daytona", json={"secret_name": "mine"})
    deleted = _client.delete("/sandbox-providers/daytona")

    assert (put.status_code, deleted.status_code) == (status, status), (put.text, deleted.text)
    assert _client.get("/sandbox-providers").json() == {"providers": {}}


@pytest.mark.description(
    "A Daytona secret that cannot read sandbox costs is refused with the fix, and a failed check still maps it."
)
@pytest.mark.parametrize(
    ("failure", "status"),
    [(DaytonaUsageAccessError("Add DAYTONA_ORGANIZATION_ID to the secret."), 400), (TimeoutError(), 200)],
    ids=["unusable", "unavailable"],
)
def test_daytona_secrets_must_read_sandbox_costs(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch, failure: Exception, status: int
) -> None:
    _stored(store, "daytona-credentials")
    check = AsyncMock(side_effect=failure)
    monkeypatch.setattr(providers_api, "check_daytona_usage_access", check)

    response = _client.put("/sandbox-providers/daytona", json={"secret_name": "daytona-credentials"})

    assert response.status_code == status
    mapped = {"daytona": "daytona-credentials"} if status == 200 else {}
    assert _client.get("/sandbox-providers").json() == {"providers": mapped}
    assert check.await_args is not None
    assert check.await_args.args[1] == "daytona-credentials"
    if status == 400:
        assert response.json()["detail"] == "Add DAYTONA_ORGANIZATION_ID to the secret."


@pytest.mark.description(
    "A configured platform default provider is listed until overridden by an organization secret and restored on delete."
)
def test_platform_default_provider_listing_override_and_restore(
    store: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER", "daytona_v2")
    monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER_SECRET_NAME", "valkyrie/default-sandbox-provider")
    _stored(store, "org-v2")

    assert _client.get("/sandbox-providers").json() == {
        "providers": {"daytona_v2": config.PLATFORM_DEFAULT_PROVIDER_SECRET_LABEL}
    }
    assert _client.delete("/sandbox-providers/daytona_v2").status_code == 404

    overridden = _client.put("/sandbox-providers/daytona_v2", json={"secret_name": "org-v2"})
    restored = _client.delete("/sandbox-providers/daytona_v2")

    assert overridden.json() == {"providers": {"daytona_v2": "org-v2"}}
    assert restored.json() == {"providers": {"daytona_v2": config.PLATFORM_DEFAULT_PROVIDER_SECRET_LABEL}}


@pytest.mark.description(
    "Platform default provider credentials are authorized only as the sandbox provider secret and billed to Valkyrie."
)
def test_platform_default_provider_authorization_and_billing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER", "daytona_v2")
    monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER_SECRET_NAME", "valkyrie/default-sandbox-provider")
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(tracker_main, "AUTH_REQUIRED", True)
    org = Org(id=TEST_ORG_ID, name="acme", storage_key="acme-bucket")

    request = StartBenchmarkRequest(
        benchmark_name="swebench",
        contract=AgentContractRequest(name="agent", run="echo hi"),
    )
    request.use_settings(
        RunSettingsResponse(default_provider=None, benchmark_services={}),
        {"daytona_v2": "valkyrie/default-sandbox-provider"},
    )
    assert request.sandbox_provider == "daytona_v2"
    assert request.sandbox_provider_secret_name == "valkyrie/default-sandbox-provider"

    authorized = tracker_main._authorize_secret_names(request, org)
    assert authorized.sandbox_provider_secret_name == "valkyrie/default-sandbox-provider"
    assert not runs_on_own_sandbox_account(
        {"sandbox_provider_secret_name": "valkyrie/default-sandbox-provider"}, org_id=org.id, org_name=org.name
    )
    assert not runs_on_own_sandbox_account(
        {"sandbox_provider_secret_name": "valkyrie/previous-default-provider", "uses_default_sandbox_provider": True},
        org_id=org.id,
        org_name=org.name,
    )
    assert runs_on_own_sandbox_account({"sandbox_provider_secret_name": "org-v2"}, org_id=org.id, org_name=org.name)

    stolen = StartBenchmarkRequest(
        benchmark_name="swebench",
        contract=AgentContractRequest(
            name="agent",
            run="echo hi",
            secrets={"DAYTONA_V2_API_KEY": "valkyrie/default-sandbox-provider"},
        ),
        sandbox_provider="daytona_v2",
        sandbox_provider_secret_name="valkyrie/default-sandbox-provider",
    )
    assert (
        tracker_main._authorize_secret_names(stolen, org).contract.secrets["DAYTONA_V2_API_KEY"]
        == f"{_PREFIX}valkyrie/default-sandbox-provider"
    )

    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "acme")
    with pytest.raises(HTTPException) as shared_exc_info:
        tracker_main._authorize_secret_names(stolen, org)
    assert shared_exc_info.value.status_code == 404

    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "")
    with pytest.raises(SecretConfigurationError, match="connect your own secret"):
        validate_provider_destination(authorized, tracker_main.BenchmarkServiceDestination.CUSTOM, org.name)
    validate_provider_destination(authorized, tracker_main.BenchmarkServiceDestination.HOSTED, org.name)


@pytest.mark.description("Mapping a provider to a malformed secret returns HTTP 400 and saves no mapping.")
@pytest.mark.parametrize(
    ("provider", "secret_name", "secret_value", "shared_tenant", "expected"),
    [
        ("daytona_v2", "bad-secret", "not-json", False, "JSON object"),
        ("daytona_v2", "bad-secret", None, False, "JSON object"),
        ("daytona_v2", "bad-secret", {"DAYTONA_API_KEY": "wrong-key"}, False, "DAYTONA_V2_API_KEY"),
        ("modal", "bad-secret", {"MODAL_TOKEN_ID": "bad-token", "MODAL_TOKEN_SECRET": "as-valid"}, False, "ak-"),
        ("modal", "bad-secret", {"MODAL_TOKEN_ID": "ak-valid", "MODAL_TOKEN_SECRET": "bad-secret"}, False, "as-"),
        ("modal", "bad-secret", {"MODAL_TOKEN_ID": "ak-valid ", "MODAL_TOKEN_SECRET": "as-valid"}, False, "whitespace"),
        (
            "modal",
            f"{_PREFIX}bad-secret",
            {"MODAL_TOKEN_ID": "bad-token", "MODAL_TOKEN_SECRET": "as-valid"},
            True,
            "ak-",
        ),
    ],
    ids=[
        "non-json",
        "json-null",
        "missing-daytona-v2-key",
        "bad-modal-id",
        "bad-modal-secret",
        "whitespace-modal-id",
        "shared-tenant-explicit-ref",
    ],
)
def test_mapping_a_provider_to_a_malformed_secret_is_refused(
    store: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    provider: str,
    secret_name: str,
    secret_value: object,
    shared_tenant: bool,
    expected: str,
) -> None:
    if shared_tenant:
        monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "default")
    _stored(store, values={"bad-secret": secret_value})

    response = _client.put(f"/sandbox-providers/{provider}", json={"secret_name": secret_name})

    assert response.status_code == 400
    assert expected in response.json()["detail"]
    assert _client.get("/sandbox-providers").json() == {"providers": {}}
