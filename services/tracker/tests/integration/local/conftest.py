import base64
import importlib
import json
from collections.abc import Callable, Generator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from typing import cast
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlmodel import Session, select

import main as main_module
import tracker.auth.descope as auth_descope
import tracker.auth.identity as auth_identity
import tracker.config as config_module
from main import app
from tests.factories import make_benchmark, make_task
from tests.utils import TEST_ORG_ID
from tracker.auth.identity import get_current_org
from tracker.clients import model_budget as budget_client
from tracker.database.models import DEFAULT_ORG_NAME, ExecutorDispatch, Org, Task
from tracker.database.session import get_session
from tracker.executor.control_tasks import TaskControl
from tracker.executor.release_control import lock_executor_admission
from tracker.services.model_budgets import policy as budget_policy
from tracker.types import ModelBudgetBinding, ModelBudgetDispatchScope


@dataclass
class BudgetPolicyServer:
    available: bool = True
    before_resolve: Callable[[], None] | None = None
    locks_were_free: bool | None = None


@pytest.fixture
def budget_scope() -> ModelBudgetDispatchScope:
    return ModelBudgetDispatchScope(
        selected_model="test-model",
        agent_model=None,
        inference_settings_attested=True,
        binding=ModelBudgetBinding(
            model_key="test-model",
            workload_key="test-workload",
            gateway_source="dev",
            gateway_minter_id=uuid4(),
            managed=True,
        ),
    )


@pytest.fixture
def budget_task(
    control_postgres_session: Session,
    bound_controls: Callable[..., dict[str, object]],
    budget_scope: ModelBudgetDispatchScope,
) -> tuple[Task, TaskControl]:
    benchmark = make_benchmark(concurrency=5)
    benchmark.arguments = benchmark.arguments.model_copy(
        update={"sandbox_provider": "docker", "use_default_concurrency": True}
    )
    task = make_task(benchmark, "task")
    control_postgres_session.add_all([benchmark, task])
    control = cast(TaskControl, bound_controls(benchmark, session=control_postgres_session)["task_control"])
    dispatch = control_postgres_session.get(ExecutorDispatch, control.ref.dispatch_id)
    assert dispatch is not None
    dispatch.model_budget_scope = budget_scope
    control_postgres_session.commit()
    control_postgres_session.refresh(task)
    return task, control


@pytest.fixture
def budget_policy_server(monkeypatch: pytest.MonkeyPatch) -> Generator[BudgetPolicyServer, None, None]:
    policy = BudgetPolicyServer()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            if self.path != "/v1/policies/resolve":
                self.send_error(404)
                return
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if policy.before_resolve is not None:
                try:
                    policy.before_resolve()
                except SQLAlchemyError:
                    policy.locks_were_free = False
                    self.send_error(503)
                    return
                policy.locks_were_free = True
            if not policy.available:
                self.send_error(503)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"enabled": True, "quota_members": [body["model_key"]]}).encode())

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        monkeypatch.setattr(budget_client, "TRACKER_ID", "tracker")
        monkeypatch.setattr(budget_client, "BUDGET_URL", f"http://127.0.0.1:{server.server_port}")
        monkeypatch.setattr(budget_client, "BUDGET_SERVICE_TOKEN", "test-token")
        monkeypatch.setattr(budget_policy, "_policy_cache", {})
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield policy
        finally:
            server.shutdown()
            thread.join()


@pytest.fixture
def probe_budget_locks(control_postgres_engine: Engine) -> Callable[[UUID], None]:
    def probe(task_id: UUID) -> None:
        with Session(control_postgres_engine) as session:
            session.connection().exec_driver_sql("SET LOCAL lock_timeout = '100ms'")
            lock_executor_admission(session)
            session.exec(select(Task).where(Task.id == task_id).with_for_update(nowait=True)).one()

    return probe


@pytest.fixture(autouse=True)
def local_executor_payload_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("EXECUTOR_LAUNCHER", "local")
    monkeypatch.setenv("EXECUTOR_PAYLOAD_LOCAL_KEY", base64.b64encode(b"k" * 32).decode())
    monkeypatch.delenv("EXECUTOR_PAYLOAD_KMS_KEY_ID", raising=False)


@pytest.fixture(autouse=True)
def setup_app_dependencies(
    tracker_database: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def get_test_session() -> Generator[Session, None, None]:
        yield tracker_database

    monkeypatch.setitem(app.dependency_overrides, get_session, get_test_session)
    test_org = Org(id=TEST_ORG_ID, name=DEFAULT_ORG_NAME, storage_key="test-bucket")
    monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: test_org)


@pytest.fixture
def local_app(
    monkeypatch: pytest.MonkeyPatch,
    database_session: Session,
) -> Generator[FastAPI, None, None]:
    try:
        with monkeypatch.context() as mp:
            mp.setattr(config_module, "AUTH_REQUIRED", True)
            mp.setattr(config_module, "DESCOPE_PROJECT_ID", "P_fake")

            importlib.reload(auth_descope)
            importlib.reload(auth_identity)
            importlib.reload(main_module)

            for key, value in {
                "AWS_DEPLOYMENT_ACCOUNT_ID": "123456789012",
                "AWS_DEPLOYMENT_REGION": "us-east-1",
                "AWS_DEPLOYMENT_S3_BUCKET": "test-bucket",
                "AWS_DEPLOYMENT_LOG_GROUP": "test-log-group",
                "AWS_DEPLOYMENT_LOG_RETENTION_DAYS": "30",
            }.items():
                mp.setattr(config_module, key, value)

            def get_test_session() -> Generator[Session, None, None]:
                yield database_session

            main_module.app.dependency_overrides[get_session] = get_test_session
            mp.setattr("tracker.database.session.engine", database_session.bind)

            try:
                yield main_module.app
            finally:
                main_module.app.dependency_overrides.clear()
    finally:
        importlib.reload(auth_descope)
        importlib.reload(auth_identity)
        importlib.reload(main_module)


@pytest.fixture
def access_key_auth(local_app: FastAPI) -> Generator[None, None, None]:
    with patch.object(auth_descope, "client") as mock_client:
        mock_client.exchange_access_key.return_value = {
            "tenants": {"default": {}},
            "keyId": "K_caller",
            "sub": "K_caller",
            "userId": "U_caller",
            "user_id": "U_caller",
            "email": "caller@example.com",
        }
        with patch.object(auth_descope, "user_client", mock_client):
            yield


@pytest.fixture
def session_client(local_app: FastAPI) -> Generator[TestClient, None, None]:
    with patch.object(auth_descope, "client") as mock_client:
        mock_client.validate_session.return_value = {"tenants": {"default": {}}}
        with patch.object(auth_descope, "user_client", mock_client), TestClient(local_app) as test_client:
            yield test_client


@pytest.fixture
def access_key_client(access_key_auth: None, local_app: FastAPI) -> Generator[TestClient, None, None]:
    with TestClient(local_app) as test_client:
        yield test_client


@pytest.fixture
def client(access_key_client: TestClient) -> Generator[TestClient, None, None]:
    yield access_key_client
