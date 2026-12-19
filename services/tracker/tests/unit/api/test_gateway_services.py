import json
from unittest.mock import MagicMock

import httpx
import pytest
from pytest import MonkeyPatch
from sqlmodel import Session

import tracker.repositories.project as project_repository
from tests.unit.api import test_project_limit_requests
from tests.unit.api.test_project_limit_requests import HUMAN, _make_platform_admin, client
from tracker.clients.projects import ProjectServiceClient

descope = test_project_limit_requests.descope
SERVICE = {"id": "00000000-0000-0000-0000-00000000c001", "name": "canary"}


class ServiceRoutes:
    def __init__(self) -> None:
        self.sent: list[httpx.Request] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.sent.append(request)
        return httpx.Response(201, json=SERVICE)


@pytest.fixture
def service_routes(monkeypatch: MonkeyPatch) -> ServiceRoutes:
    routes = ServiceRoutes()
    service = ProjectServiceClient(
        httpx.Client(base_url="http://projects", transport=httpx.MockTransport(routes.handle))
    )
    monkeypatch.setattr(project_repository, "project_service", lambda: service)
    return routes


class TestGatewayServices:
    @pytest.mark.description("A signed-in person who is not a platform admin cannot list, read or register services.")
    @pytest.mark.parametrize(("method", "path"), [("get", ""), ("get", f"/{SERVICE['id']}"), ("post", "")])
    def test_non_admin_is_refused(
        self, database_session: Session, descope: MagicMock, service_routes: ServiceRoutes, method: str, path: str
    ) -> None:
        response = client.request(method, f"/gateway-services{path}", json={"name": "canary"}, headers=HUMAN)

        assert (response.status_code, service_routes.sent) == (403, [])

    @pytest.mark.description("Service registration records the platform admin's sign-in as the creator.")
    def test_parity_platform_admin_registers_a_service(
        self, database_session: Session, descope: MagicMock, service_routes: ServiceRoutes, monkeypatch: MonkeyPatch
    ) -> None:
        _make_platform_admin(descope)
        monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
        monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")

        response = client.post("/gateway-services", json={"name": "canary"}, headers=HUMAN)

        assert response.status_code == 201
        (sent,) = service_routes.sent
        assert json.loads(sent.content) == {"name": "canary", "created_by_subject": "U-alice"}

    @pytest.mark.description("A whitespace-only service name is refused before registration.")
    def test_blank_service_name_is_refused(
        self, database_session: Session, descope: MagicMock, service_routes: ServiceRoutes
    ) -> None:
        _make_platform_admin(descope)

        response = client.post("/gateway-services", json={"name": "   "}, headers=HUMAN)

        assert (response.status_code, service_routes.sent) == (422, [])

    @pytest.mark.description("An anonymous caller cannot register a service.")
    def test_service_registration_needs_a_sign_in(
        self, database_session: Session, descope: MagicMock, service_routes: ServiceRoutes
    ) -> None:
        response = client.post("/gateway-services", json={"name": "canary"})

        assert (response.status_code, service_routes.sent) == (401, [])
