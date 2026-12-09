from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

import tracker.api.providers as providers_api
import tracker.api.secrets as secrets_api
import tracker.auth.identity as auth_identity
from main import app
from tests.utils import TEST_ORG_ID
from tracker import config
from tracker.auth.identity import LoginIdentity, get_current_org
from tracker.aws.secrets import SecretsManagerStore
from tracker.database.models import Org, OrgProviderSecret
from tracker.exceptions import SecretNotFoundError
from tracker.sandbox_cost import DaytonaUsageAccessError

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


def _stored(store: MagicMock, *names: str) -> None:

    def get(reference: str) -> dict[str, str]:
        if reference not in {f"{_PREFIX}{name}" for name in names}:
            raise SecretNotFoundError(f"Secret '{reference}' does not exist")
        return {}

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


@pytest.mark.description("An unknown provider or invalid secret name returns 422 and saves no mapping.")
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


@pytest.mark.description("On bench, only admins change the vals-ai provider mappings.")
@pytest.mark.parametrize(
    ("roles", "status"),
    [
        ((), 403),
        (("Valkyrie Admin",), 200),
    ],
    ids=["member", "admin"],
)
def test_only_admins_change_vals_ai_providers_on_bench(
    monkeypatch: pytest.MonkeyPatch, roles: tuple[str, ...], status: int
) -> None:
    monkeypatch.setattr(secrets_api, "VALKYRIE_STAGE", "bench")
    monkeypatch.setattr(providers_api, "check_daytona_usage_access", AsyncMock())
    acting = Org(id=TEST_ORG_ID, name="vals.ai", storage_key="test-bucket")
    monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: acting)
    monkeypatch.setitem(
        app.dependency_overrides, auth_identity._get_credentials, lambda: auth_identity._Credentials(acting.name)
    )
    login = LoginIdentity(
        user_id="U", login_id="U", email=None, organizations={"vals.ai": roles}, organization="vals.ai"
    )
    monkeypatch.setattr(secrets_api, "get_current_login", AsyncMock(return_value=login))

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
