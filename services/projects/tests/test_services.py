from uuid import UUID

import pytest
import httpx
from fastapi.testclient import TestClient
from projects import migrate_gateway_keys
from projects.gateway import GatewayClient
from projects.main import app
from projects.models import Service
from sqlalchemy import select
from sqlalchemy.orm import Session
from tests.test_key_lifecycle import GatewayCalls

from tests import test_key_lifecycle
from tests.conftest import TOKEN

gateway_calls = test_key_lifecycle.gateway_calls
ADMIN = "U-admin"
UNKNOWN = UUID("00000000-0000-0000-0000-00000000c404")


@pytest.mark.description(
    "The legacy service import preserves IDs and names, is repeatable, and rolls back a collision."
)
def test_import_legacy_service_registry(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [{"id": str(UUID(int=i)), "name": "legacy-worker"} for i in (1, 3)]
    monkeypatch.setenv("VALKYRIE_STAGE", "dev")

    def receive(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/admin/managed-auth/machine/keys/revoked":
            return httpx.Response(200, json={})
        assert request.url.path == "/admin/managed-auth/machine/services"
        assert request.headers["Authorization"] == "Bearer test-project-key"
        return httpx.Response(200, json=rows)

    with httpx.Client(base_url="https://gateway.test", transport=httpx.MockTransport(receive)) as transport:
        transport.headers["Authorization"] = "Bearer test-project-key"
        gateway = GatewayClient("https://gateway.test", "test-project-key")
        monkeypatch.setattr(gateway, "_client", transport)
        monkeypatch.setattr(migrate_gateway_keys, "registry_gateway", lambda: gateway)
        monkeypatch.setattr(migrate_gateway_keys, "get_active_gateway_keys", list)
        monkeypatch.setattr(migrate_gateway_keys, "engine", lambda: app.state.bound)

        for _ in range(2):
            migrate_gateway_keys.main()
            assert client.get("/services", headers=TOKEN).json() == rows

        rows.append(rows[0])
        with pytest.raises(SystemExit, match="duplicate service IDs"):
            migrate_gateway_keys.main()

        rows[:] = [
            {"id": str(UUID(int=2)), "name": "new-worker"},
            {"id": str(UUID(int=3)), "name": "changed"},
        ]
        with pytest.raises(SystemExit, match="conflicts with the Projects registry"):
            migrate_gateway_keys.main()
        assert len(client.get("/services", headers=TOKEN).json()) == 2


def _register(client: TestClient, name: str) -> dict[str, str]:
    response = client.post("/services", json={"name": name, "created_by_subject": ADMIN}, headers=TOKEN)
    assert response.status_code == 201, response.text
    return response.json()


class TestServiceRegistration:
    @pytest.fixture(autouse=True)
    def owner_mode(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")

    @pytest.mark.description(
        "Services list by name, retain their creator and remain readable by ID despite equal names."
    )
    def test_registration_keeps_distinct_service_ids(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        runner = _register(client, "runner")
        canary = _register(client, "canary")
        another_runner = _register(client, " runner ")

        listed = client.get("/services", headers=TOKEN).json()

        assert runner["id"] != another_runner["id"]
        assert runner["name"] == another_runner["name"] == "runner"
        assert listed[0] == canary
        assert {service["id"] for service in listed[1:]} == {runner["id"], another_runner["id"]}
        for service in (runner, another_runner):
            assert client.get(f"/services/{service['id']}", headers=TOKEN).json() == service
        with Session(app.state.bound) as session:
            assert set(session.scalars(select(Service.created_by_subject))) == {ADMIN}
        assert gateway_calls[0] == []

    @pytest.mark.description("An unknown service ID answers 404.")
    def test_parity_unknown_service_is_not_found(self, client: TestClient) -> None:
        response = client.get(f"/services/{UNKNOWN}", headers=TOKEN)

        assert (response.status_code, response.json()["detail"]) == (404, "Service not found")

    @pytest.mark.description("Registration rejects a blank name or a caller-supplied service ID.")
    @pytest.mark.parametrize(
        "body",
        [
            {"name": "   ", "created_by_subject": ADMIN},
            {"name": "runner", "created_by_subject": ADMIN, "id": str(UNKNOWN)},
        ],
    )
    def test_registration_refuses_invalid_input(self, client: TestClient, body: dict[str, str]) -> None:
        response = client.post("/services", json=body, headers=TOKEN)

        assert response.status_code == 422
        assert client.get("/services", headers=TOKEN).json() == []

    @pytest.mark.description("Service routes need the project service token, and a refused write saves nothing.")
    @pytest.mark.parametrize(
        ("method", "path"), [("GET", "/services"), ("GET", f"/services/{UNKNOWN}"), ("POST", "/services")]
    )
    def test_service_routes_need_the_token(self, client: TestClient, method: str, path: str) -> None:
        response = client.request(method, path, json={"name": "runner", "created_by_subject": ADMIN})

        assert response.status_code == 401
        assert client.get("/services", headers=TOKEN).json() == []
