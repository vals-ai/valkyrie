import asyncio
import os
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from uuid import UUID

import httpx
import pytest
from fastapi.testclient import TestClient
from projects import gateway, key_sync, main
from projects.database import engine
from projects.main import app
from projects.models import Base, GatewayKeyOperation, ProjectKey, ProjectKeyStatus
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

ORG = UUID("00000000-0000-0000-0000-0000000000a1")
TOKEN = {"Authorization": "Bearer project-token"}
ROUTER_BENCH = {
    "handle": "router-bench",
    "name": "Router Bench",
    "spend_type": "customer",
    "subcategory": "new_benchmark_generation",
    "customer": "acme",
    "extra_tags": {"engagement": "q4"},
    "gateway_request_id": "00000000-0000-0000-0000-0000000000b1",
    "gateway_key_id": "00000000-0000-0000-0000-0000000000b2",
    "created_at": "2026-11-01T12:00:00Z",
    "created_by_email": "owner@vals.ai",
    "archived_at": None,
}


@pytest.fixture
def run_sweep_startup(monkeypatch: pytest.MonkeyPatch, missing: str | None) -> Iterator[Callable[[], list[object]]]:
    monkeypatch.setenv("PROJECT_SERVICE_TOKEN", "configured")
    for name in main.SWEEP_SETTINGS:
        monkeypatch.setenv(name, "configured")
    if missing is not None:
        monkeypatch.delenv(missing, raising=False)
    main.project_service_token.cache_clear()
    jobs: list[object] = []

    async def run(job: object, _label: str, interval: int = main.PUSH_INTERVAL_SECONDS) -> None:
        jobs.append((getattr(job, "__func__", job), interval))

    async def cycle() -> None:
        async with main.lifespan(app):
            await asyncio.sleep(0)

    def start() -> list[object]:
        asyncio.run(cycle())
        return jobs

    monkeypatch.setattr(main, "run_periodic_job", run)
    try:
        yield start
    finally:
        main.project_service_token.cache_clear()


def add_confirmed_root(session: Session, project_id: UUID, key_id: UUID) -> None:
    now = datetime.now(UTC)
    session.add(
        ProjectKey(
            id=key_id,
            project_id=project_id,
            status=ProjectKeyStatus.ACTIVE,
            created_at=now,
            verifier_hash=key_id.hex * 2,
            gateway_operation=GatewayKeyOperation.ACTIVATE,
            gateway_changed_at_us=int(now.timestamp() * 1_000_000),
        )
    )


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("PROJECT_SERVICE_TOKEN", "project-token")
    bound = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(bound)
    monkeypatch.setitem(app.dependency_overrides, engine, lambda: bound)
    app.state.bound = bound
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def pg_client(monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("PROJECT_SERVICE_TOKEN", "project-token")
    bound = create_engine(postgres_url())
    assert bound.dialect.name == "postgresql"
    monkeypatch.setitem(app.dependency_overrides, engine, lambda: bound)
    app.state.bound = bound
    try:
        yield TestClient(app, raise_server_exceptions=False)
    finally:
        bound.dispose()


def postgres_url() -> str:
    url = os.environ.get("PROJECTS_TEST_POSTGRES_URL")
    if url:
        return url
    if os.environ.get("CI") == "true":
        pytest.fail("CI must set PROJECTS_TEST_POSTGRES_URL to a PostgreSQL database migrated to head")
    pytest.skip("Set PROJECTS_TEST_POSTGRES_URL to a disposable PostgreSQL database migrated to head")


def project_auth_gateway(
    monkeypatch: pytest.MonkeyPatch, receive: Callable[[httpx.Request], httpx.Response]
) -> gateway.GatewayClient:
    monkeypatch.setenv("MODEL_GATEWAY_URL", "http://gateway.test")
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "local-project-auth")
    gateway.registry_gateway.cache_clear()
    outbound = gateway.registry_gateway()
    gateway.registry_gateway.cache_clear()
    built: httpx.Client = getattr(outbound, "_client")
    answered = httpx.Client(
        base_url=built.base_url, headers=built.headers, timeout=built.timeout, transport=httpx.MockTransport(receive)
    )
    monkeypatch.setattr(outbound, "_client", answered)
    monkeypatch.setattr(key_sync, "registry_gateway", lambda: outbound)
    return outbound
