from collections.abc import Callable, Generator, Mapping
from time import monotonic
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from benchmark_service.client import BenchmarkServiceClient
from benchmark_service.schemas import VerifyTaskIdsResponse, VersionResponse
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlmodel import Session, col, select
from testcontainers.postgres import PostgresContainer

import main as tracker_main
import tracker.remote_grader_crypt as grader_crypt
from tests.utils import create_schema_template, database_from_schema_template
from tracker.api.remote_grader import router as remote_grader_router
from tracker.auth.identity import RequestIdentity
from tracker.aws.runtime import AWSRuntime
from tracker.clients import model_budget as budget_client
from tracker.database.models import Benchmark, ExecutorAdmission, ExecutorDispatch, Org
from tracker.database.session import get_session
from tracker.services.model_budgets import binding as budget_bindings
from tracker.types import ModelBudgetBinding

BudgetCycle = Callable[[Callable[[Mapping[str, object]], Mapping[str, object]]], None]


@pytest.fixture(scope="session")
def postgres_container() -> Generator[PostgresContainer, None, None]:
    with PostgresContainer("postgres:16-alpine") as postgres:
        create_schema_template(postgres.get_connection_url())
        yield postgres


@pytest.fixture
def postgres_engine(postgres_container: PostgresContainer) -> Generator[Engine, None, None]:
    with database_from_schema_template(postgres_container.get_connection_url()) as engine:
        with Session(engine) as session:
            session.add(ExecutorAdmission())
            session.commit()
        yield engine


@pytest.fixture
def postgres_session(postgres_engine: Engine) -> Generator[Session, None, None]:
    with Session(postgres_engine, expire_on_commit=False) as session:
        yield session


@pytest.fixture
def http_admission_client(
    postgres_engine: Engine, aws_runtime: AWSRuntime, monkeypatch: pytest.MonkeyPatch
) -> Callable[[Org], httpx.AsyncClient]:
    def request_session() -> Generator[Session, None, None]:
        with Session(postgres_engine) as session:
            yield session

    async def verify_task_ids(*_args: object, task_ids: list[str], **_kwargs: object) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=task_ids)

    monkeypatch.setattr(tracker_main, "check_database_connection", lambda: True)
    monkeypatch.setattr(tracker_main, "SANDBOX_QUEUE_ENABLED", False)
    monkeypatch.setattr(tracker_main, "resolve_run_aws_runtime", lambda **_: aws_runtime)
    monkeypatch.setattr(tracker_main, "resolve_start_aws_runtime", lambda *_: aws_runtime)
    monkeypatch.setattr(BenchmarkServiceClient, "health_check", AsyncMock(return_value=object()))
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)
    monkeypatch.setattr(
        BenchmarkServiceClient, "version", AsyncMock(return_value=VersionResponse(framework_version="test"))
    )
    monkeypatch.setattr(BenchmarkServiceClient, "close", AsyncMock(return_value=None))
    monkeypatch.setattr(tracker_main, "copy_agent_to_benchmark", AsyncMock(return_value=None))
    monkeypatch.setattr("tracker.aws.s3.S3ObjectStore.exists", AsyncMock(return_value=True))
    monkeypatch.setattr(
        "tracker.aws.secrets.SecretsManagerStore.get",
        AsyncMock(
            return_value={
                "DAYTONA_API_KEY": "test-key",
                "DAYTONA_API_URL": "https://app.daytona.io/api",
                "DAYTONA_TARGET": "us",
            }
        ),
    )
    monkeypatch.setattr(tracker_main, "_launch_executor_dispatch", AsyncMock(return_value=None))

    def client(org: Org) -> httpx.AsyncClient:
        monkeypatch.setitem(tracker_main.app.dependency_overrides, tracker_main.get_session, request_session)
        monkeypatch.setitem(tracker_main.app.dependency_overrides, tracker_main.get_current_org, lambda: org)
        monkeypatch.setitem(
            tracker_main.app.dependency_overrides, tracker_main.get_current_runner, lambda: RequestIdentity(org=org)
        )

        return httpx.AsyncClient(transport=httpx.ASGITransport(app=tracker_main.app), base_url="http://test")

    return client


@pytest.fixture
def remote_grader_app(postgres_engine: Engine) -> FastAPI:
    app = FastAPI()
    app.include_router(remote_grader_router)

    def request_session() -> Generator[Session, None, None]:
        with Session(postgres_engine) as session:
            yield session

    app.dependency_overrides[get_session] = request_session

    return app


@pytest.fixture
def kms_grader_tokens(monkeypatch: pytest.MonkeyPatch) -> None:
    ciphertexts: dict[bytes, tuple[bytes, dict[str, str]]] = {}

    class KmsClient:
        def encrypt(self, *, KeyId: str, Plaintext: bytes, EncryptionContext: dict[str, str]) -> dict[str, bytes]:
            assert KeyId == "test-grader-key"
            assert len(EncryptionContext) == 1
            assert next(iter(EncryptionContext)) in {"remote_grader_grant_id", "remote_grader_registration_id"}
            ciphertext = uuid4().bytes
            ciphertexts[ciphertext] = (Plaintext, EncryptionContext)
            return {"CiphertextBlob": ciphertext}

        def decrypt(self, *, KeyId: str, CiphertextBlob: bytes, EncryptionContext: dict[str, str]) -> dict[str, bytes]:
            assert KeyId == "test-grader-key"
            plaintext, context = ciphertexts[CiphertextBlob]
            assert EncryptionContext == context
            return {"Plaintext": plaintext}

    monkeypatch.setenv("REMOTE_GRADER_KMS_KEY_ID", "test-grader-key")

    def kms_client(service: str, **kwargs: object) -> KmsClient:
        assert service == "kms"
        return KmsClient()

    monkeypatch.setattr(grader_crypt, "boto3", SimpleNamespace(client=kms_client))


@pytest.fixture
def wait_for_database_lock(postgres_engine: Engine) -> Callable[[], None]:
    def wait() -> None:
        deadline = monotonic() + 5
        with Session(postgres_engine) as observer:
            while monotonic() < deadline:
                blocked = (
                    observer.connection()
                    .execute(
                        text(
                            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                            "WHERE datname = current_database() AND wait_event_type = 'Lock' "
                            "AND pid <> pg_backend_pid())"
                        )
                    )
                    .scalar_one()
                )
                if blocked:
                    return
                observer.rollback()
        raise AssertionError("the second transaction never waited on a PostgreSQL lock")

    return wait


@pytest.fixture
def budget_service(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(budget_client, "TRACKER_ID", "tracker")
    monkeypatch.setattr(budget_client, "BUDGET_URL", "http://budget.test")
    monkeypatch.setattr(budget_client, "BUDGET_SERVICE_TOKEN", "test-budget-token")
    monkeypatch.setattr(budget_client, "GATEWAY_SOURCE", "dev")


@pytest.fixture
def budget_cycle(monkeypatch: pytest.MonkeyPatch) -> BudgetCycle:
    def configure(decide: Callable[[Mapping[str, object]], Mapping[str, object]]) -> None:
        sequence = 0

        def post(path: str, body: Mapping[str, object]) -> httpx.Response:
            nonlocal sequence
            if path == "/v1/claim-sequence":
                sequence += 1
                return httpx.Response(200, json=sequence)
            if path == "/v1/reserve":
                return httpx.Response(200, json={"quota_key": body["model_key"], **decide(body)})
            if path == "/v1/renew":
                return httpx.Response(200, json={"sequence": body["sequence"], "policies": {}})
            pytest.fail(f"Unexpected Model Budget request: {path}")

        monkeypatch.setattr(budget_client, "post_tracker", post)

    return configure


def budget_binding(model: str) -> ModelBudgetBinding:
    return ModelBudgetBinding(
        model_key=model, workload_key="test-workload", gateway_source="dev", gateway_minter_id=uuid4(), managed=True
    )


def bind_budget_dispatch(session: Session, run: Benchmark, model: str = "test-model") -> ExecutorDispatch:
    dispatch = session.exec(select(ExecutorDispatch).where(col(ExecutorDispatch.benchmark_id) == run.id)).one()
    dispatch.model_budget_scope = budget_bindings.dispatch_scope(
        run.arguments.contract.model_copy(update={"model": model, "inference_settings_attested": True}),
        budget_binding(model),
    )

    return dispatch
