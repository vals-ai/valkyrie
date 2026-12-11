import asyncio
import threading
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from tests.utils import TEST_ORG_ID
from tracker import config
from tracker.api import providers as providers_api
from tracker.aws.secrets import SecretsManagerStore
from tracker.database.models import Org
from tracker.exceptions import SecretNotFoundError
from tracker.repositories.provider_secret import ProviderSecretRepository
from tracker.runtime.secrets import SecretValue

_DEFAULT_SECRET = "valkyrie/default-sandbox-provider"
_PREFIX = f"valkyrie/tenants/{TEST_ORG_ID}/"
_HEADERS = {"X-Api-Key": "fake"}


@pytest.fixture
def secret_read(monkeypatch: pytest.MonkeyPatch, client: TestClient) -> AsyncMock:
    monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER", "daytona_v2")
    monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER_SECRET_NAME", _DEFAULT_SECRET)
    read = AsyncMock(return_value={"DAYTONA_V2_REGION": "us", "DAYTONA_V2_API_KEY": "private-test-key"})
    monkeypatch.setattr(SecretsManagerStore, "get", read)
    return read


@pytest.mark.description("Region reads follow provider overrides and preserve mappings without returning credentials.")
def test_provider_region_override_and_restore(
    client: TestClient, database_session: Session, secret_read: AsyncMock
) -> None:
    assert client.get("/sandbox-providers", headers=_HEADERS).json() == {
        "providers": {"daytona_v2": "Valkyrie default"}
    }
    secret_read.assert_not_awaited()
    listed = client.get("/sandbox-providers?include_regions=true", headers=_HEADERS)
    assert listed.status_code == 200
    assert listed.json() == {"providers": {"daytona_v2": "Valkyrie default"}, "regions": {"daytona_v2": "us"}}
    assert "private-test-key" not in listed.text
    assert _DEFAULT_SECRET not in listed.text
    secret_read.assert_awaited_once_with(_DEFAULT_SECRET)

    repository = ProviderSecretRepository(database_session)
    repository.set(TEST_ORG_ID, "daytona_v2", "own-daytona")
    repository.set(TEST_ORG_ID, "modal", "own-modal")
    secret_read.return_value = {"DAYTONA_V2_REGION": "eu", "MODAL_TOKEN_SECRET": "another-private-key"}
    overridden = client.get("/sandbox-providers?include_regions=true", headers=_HEADERS)
    assert overridden.json() == {
        "providers": {"daytona_v2": "own-daytona", "modal": "own-modal"},
        "regions": {"daytona_v2": "eu", "modal": None},
    }
    secret_read.assert_awaited_with(f"{_PREFIX}own-daytona")
    assert "another-private-key" not in overridden.text

    repository.delete(TEST_ORG_ID, "daytona_v2")
    secret_read.return_value = {"DAYTONA_V2_API_KEY": "private-test-key"}
    restored = client.get("/sandbox-providers?include_regions=true", headers=_HEADERS)
    assert restored.json()["regions"] == {"daytona_v2": None, "modal": None}
    secret_read.assert_awaited_with(_DEFAULT_SECRET)


@pytest.mark.description("Region metadata exposes only the supported region field and omits malformed configurations.")
@pytest.mark.parametrize(
    ("provider", "value", "expected"),
    [
        ("daytona", {"DAYTONA_TARGET": "us", "DAYTONA_API_KEY": "private"}, {"daytona": "us"}),
        ("daytona", {}, {}),
        ("daytona_v2", {"DAYTONA_V2_REGION": " eu "}, {"daytona_v2": "eu"}),
        ("daytona_v2", {"DAYTONA_V2_REGION": ""}, {"daytona_v2": None}),
        ("daytona_v2", {"DAYTONA_V2_REGION": {"token": "private"}}, {}),
        ("daytona_v2", "private", {}),
        ("custom", {"region": "private"}, {}),
    ],
)
def test_provider_region_projection(
    client: TestClient,
    secret_read: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
    provider: str,
    value: SecretValue,
    expected: dict[str, str | None],
) -> None:
    monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER", provider)
    secret_read.return_value = value
    response = client.get("/sandbox-providers?include_regions=true", headers=_HEADERS)
    assert response.status_code == 200
    assert response.json() == {"providers": {provider: "Valkyrie default"}, "regions": expected}
    assert "private" not in response.text


@pytest.mark.description(
    "A missing secret or region timeout leaves the provider listed and keeps other region metadata available."
)
@pytest.mark.parametrize("timeout", [False, True], ids=["missing-secret", "timeout"])
def test_provider_region_read_failure(
    client: TestClient,
    database_session: Session,
    secret_read: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
    timeout: bool,
) -> None:
    ProviderSecretRepository(database_session).set(TEST_ORG_ID, "modal", "own-modal")
    if timeout:
        monkeypatch.setattr(providers_api, "_REGION_LOOKUP_TIMEOUT", 0.01)

        async def stalled(_name: str) -> None:
            await asyncio.Event().wait()

        secret_read.side_effect = stalled
    else:
        secret_read.side_effect = SecretNotFoundError("private-error")
    response = client.get("/sandbox-providers?include_regions=true", headers=_HEADERS)
    assert response.status_code == 200
    assert response.json() == {
        "providers": {"daytona_v2": "Valkyrie default", "modal": "own-modal"},
        "regions": {"modal": None},
    }
    assert "private-error" not in response.text


@pytest.mark.description("Region lookup refuses another organization's secret without reading its value.")
def test_provider_regions_are_scoped_to_the_organization(
    client: TestClient,
    database_session: Session,
    secret_read: AsyncMock,
) -> None:
    other_org = UUID("00000000-0000-0000-0000-000000000002")
    repository = ProviderSecretRepository(database_session)
    repository.set(TEST_ORG_ID, "daytona_v2", f"valkyrie/tenants/{other_org}/private")
    response = client.get("/sandbox-providers?include_regions=true", headers=_HEADERS)
    assert response.status_code == 200
    assert response.json()["regions"] == {}
    secret_read.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.description("Provider listing lets its event loop progress during a database read.")
@pytest.mark.parametrize("include_regions", [False, True])
async def test_provider_listing_does_not_block_loop(
    client: TestClient,
    database_session: Session,
    secret_read: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
    include_regions: bool,
) -> None:
    loop = asyncio.get_running_loop()
    progressed = threading.Event()
    list_all = ProviderSecretRepository.list_all

    def read(repository: ProviderSecretRepository, org_id: UUID) -> dict[str, str]:
        loop.call_soon_threadsafe(progressed.set)
        assert progressed.wait(timeout=1), "Provider reads blocked the event loop"
        return list_all(repository, org_id)

    monkeypatch.setattr(ProviderSecretRepository, "list_all", read)
    org = database_session.get(Org, TEST_ORG_ID)
    assert org is not None
    response = await providers_api.list_providers(
        ProviderSecretRepository(database_session), org, include_regions=include_regions
    )
    assert response.providers == {"daytona_v2": "Valkyrie default"}
