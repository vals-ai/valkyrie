from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from descope.exceptions import AuthException
from fastapi.testclient import TestClient

from main import app
from tests.utils import TEST_ORG_ID, FakeAccessKeys
from tests.factories import make_benchmark
from tracker.types import AgentContractRequest
from tracker.database.models import Org
from tracker.repositories.access_key_listing import AccessKeyListingRepository
from tracker.repositories.access_key_usage import AccessKeyUsageRepository
from sqlalchemy.exc import OperationalError
from sqlmodel import Session

_client = TestClient(app, headers={"Authorization": "Bearer session"})
_ORG = Org(id=TEST_ORG_ID, name="acme", storage_key="test-bucket")


class _LoadableAccessKeys(FakeAccessKeys):
    def __init__(self) -> None:
        super().__init__()
        self.stored: dict[str, dict[str, Any]] = {}
        self.missing_status = 404
        self.searches = 0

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

    def search_all_access_keys(self, tenant_ids: list[str]) -> dict[str, Any]:
        assert tenant_ids == ["acme"]
        self.searches += 1
        return {"keys": [{"name": key_id, **key} for key_id, key in self.stored.items()]}

    def delete(self, id: str) -> None:
        super().delete(id)
        self.stored.pop(id, None)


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


_PREFIX = f"valkyrie/tenants/{TEST_ORG_ID}/"


@pytest.mark.description(
    "A key list returns only the login's user keys in this organization, with metadata but no secrets."
)
def test_list_keys_uses_provider_metadata_and_recorded_activity(
    access_keys: _LoadableAccessKeys, database_session: Session
) -> None:
    _client.post("/access-keys", json={"name": "mine", "read_only": True})
    access_keys.stored["K1"].update(
        name="mine", createdTime=1_700_000_000, expireTime=1_800_000_000, cleartext="private"
    )
    access_keys.stored.update(
        {
            "other-user": {
                **access_keys.stored["K1"],
                "id": "other-user",
                "customClaims": {"user_id": "U-bob", "valkyrie_user_key": True},
            },
            "other-org": {**access_keys.stored["K1"], "id": "other-org", "keyTenants": [{"tenantId": "elsewhere"}]},
            "multi-tenant": {
                **access_keys.stored["K1"],
                "id": "multi-tenant",
                "keyTenants": [{"tenantId": "acme"}, {"tenantId": "elsewhere"}],
            },
            "run-key": {
                **access_keys.stored["K1"],
                "id": "run-key",
                "customClaims": {"user_id": "U-alice", "valkyrie_run_key": True},
            },
        }
    )
    AccessKeyUsageRepository(database_session).record_batch({("acme", "K1"): datetime(2026, 12, 6, tzinfo=UTC)})

    response = _client.get("/access-keys")

    assert response.status_code == 200
    assert response.json() == {
        "keys": [
            {
                "key_id": "K1",
                "name": "mine",
                "created_by": "alice@example.com",
                "created_at": "2023-11-14T22:13:20Z",
                "expires_at": "2027-01-15T08:00:00Z",
                "last_used_at": "2026-12-06T00:00:00",
                "read_only": True,
            }
        ]
    }
    assert "private" not in response.text


@pytest.mark.description(
    "A key list leaves missing creation and activity timestamps empty instead of inventing values."
)
def test_list_keys_keeps_unknown_timestamps_empty(access_keys: _LoadableAccessKeys) -> None:
    _client.post("/access-keys", json={"name": "legacy"})
    access_keys.stored["K1"]["name"] = "legacy"

    response = _client.get("/access-keys")

    assert response.status_code == 200
    [key] = response.json()["keys"]
    assert key["created_at"] is key["last_used_at"] is key["expires_at"] is None


def _listed_ids() -> list[str]:
    response = _client.get("/access-keys")
    assert response.status_code == 200
    return [key["key_id"] for key in response.json()["keys"]]


@pytest.mark.description(
    "A saved key list answers without Descope until it is stale, then a background refresh picks up outside changes."
)
def test_list_keys_serves_the_saved_listing_and_refreshes_it_when_stale(
    access_keys: _LoadableAccessKeys, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client.post("/access-keys", json={"name": "mine"})
    assert _listed_ids() == ["K1"]
    access_keys.stored["console"] = {**access_keys.stored["K1"], "id": "console", "createdTime": 1_700_000_000}

    assert _listed_ids() == ["K1"]
    assert access_keys.searches == 1

    monkeypatch.setattr("tracker.services.access_keys.LISTING_REFRESH_AFTER", timedelta(0))
    assert _listed_ids() == ["K1"]
    assert access_keys.searches == 2
    assert _listed_ids() == ["console", "K1"]


@pytest.mark.description("Creating or revoking a key through Valkyrie shows up in the very next key list.")
def test_key_changes_reach_the_next_list(access_keys: _LoadableAccessKeys) -> None:
    _client.post("/access-keys", json={"name": "first"})
    assert _listed_ids() == ["K1"]

    assert _client.delete("/access-keys/K1").status_code == 204
    assert _listed_ids() == []

    _client.post("/access-keys", json={"name": "second"})
    assert _listed_ids() == ["K2"]


@pytest.mark.description(
    "A key Descope created is returned with its secret even when the saved key list cannot be cleared."
)
def test_create_key_survives_a_failed_listing_invalidation(
    access_keys: _LoadableAccessKeys, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(self: AccessKeyListingRepository, organization: str) -> None:
        raise OperationalError("UPDATE access_key_listing", {}, Exception("database is down"))

    monkeypatch.setattr(AccessKeyListingRepository, "invalidate", fail)
    response = _client.post("/access-keys", json={"name": "mine"})
    assert response.status_code == 200
    assert response.json()["key_id"] == "K1"
    assert response.json()["key"]


@pytest.mark.description(
    "Secret usage deduplicates recorded agent references and excludes other orgs and managed Gateway keys."
)
def test_usage_comes_from_org_run_contracts(database_session: Session) -> None:
    contract = AgentContractRequest(
        name="agent-a",
        secrets={
            "API_KEY": "api-key",
            "OTHER_KEY": f"{_PREFIX}api-key",
            "MODEL_GATEWAY_API_KEY": f"{_PREFIX}projects/gateway-keys/00000000-0000-0000-0000-0000000000aa",
            "MODEL_GATEWAY_URL": f"{_PREFIX}model-gateway-00000000-0000-0000-0000-0000000000aa",
        },
    )
    database_session.add_all(
        [
            make_benchmark(contract=contract),
            make_benchmark(contract=contract),
            make_benchmark(contract=AgentContractRequest(name="agent-b", secrets={"TOKEN": "api-key"})),
            make_benchmark(
                org_id=uuid4(), contract=AgentContractRequest(name="private-agent", secrets={"PRIVATE": "api-key"})
            ),
        ]
    )
    database_session.commit()

    response = _client.get("/secrets/usage")

    assert response.status_code == 200
    assert response.json() == {
        "secrets": {
            "api-key": [
                {"agent": "agent-a", "env": "API_KEY"},
                {"agent": "agent-a", "env": "OTHER_KEY"},
                {"agent": "agent-b", "env": "TOKEN"},
            ]
        }
    }
