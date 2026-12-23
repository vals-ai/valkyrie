import asyncio
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import anyio
import pytest
from benchmark_service import SandboxNotFoundError, SandboxProvider, SandboxQuery
from benchmark_service.client import BenchmarkServiceClient
from benchmark_service.sandbox import DaytonaProviderConfig
from benchmark_service.schemas import FinalScoreResponse, RetrieveTaskResponse, VerifyTaskIdsResponse
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import event
from sqlmodel import Session, col, select

import main as main_module
import tracker.services.runs.stop as run_control_module
import tracker.services.sandboxes as sandbox_teardown_module
from executor_protocol import SUPPORTED_PROTOCOL_VERSION, ExecutorDispatchStatus
from main import app
from tests.factories import make_benchmark, make_error_result, make_evaluation_result
from tests.project_service import MockProjectRoutes
from tests.unit.services.task_execution_support import (
    MockLauncher,
    make_retrieve_task_response,
)
from tests.utils import TEST_ORG_ID, FakeAccessKeys
from tracker import config
from tracker.auth.identity import RequestIdentity, get_current_org
from tracker.aws.resolver import deployment_aws_runtime
from tracker.aws.runtime import AWSResources, AWSRuntime
from tracker.aws.services import CloudRuntimeFactory
from tracker.clients import model_budget as budget_client
from tracker.clients.benchmark_service import create_benchmark_service_client
from tracker.clients.model_budget import PolicyResolution
from tracker.clients.model_gateway.tenant import GatewayRegistry
from tracker.database.models import (
    Benchmark,
    ErrorResult,
    EvaluationResult,
    ExecutorAdmission,
    ExecutorDispatch,
    ExecutorDispatchPayload,
    ExecutorRelease,
    FinalEvaluation,
    Org,
    Project,
    RunAccessKey,
    RunProject,
    SandboxBuildReservation,
    SandboxRecord,
    Task,
    TaskBreakdown,
)
from tracker.database.session import get_session
from tracker.domain import (
    AgentCausedExitReason,
    BenchmarkStatus,
    ExecutorDispatchKind,
    ExecutorReleaseStatus,
    FailureCategory,
    RetryMode,
    SpendType,
    TaskStatus,
)
from tracker.exceptions import ExecutionAuthorityRevoked, LambdaError, S3Error
from tracker.executor.control_protocol import FinishDispatchRequest, FinishDispatchResponse, TaskRef
from tracker.executor.control_queue import queue_pool_id, reserved_queue_pool_id
from tracker.executor.control_tasks import TaskControl, TaskFailure, TaskFailureRequest, TaskMutationRequest
from tracker.executor.dispatch_payload import SealedPayload, open_payload
from tracker.executor.release_control import ReleaseControlError, lock_executor_admission, promote_release
from tracker.runtime.services import RuntimeServices
from tracker.secret_access import PROJECT_SERVICE_GATEWAY_SECRET_PREFIX, tenant_secret_prefix
from tracker.services.benchmarks import fetch_benchmark_row, start_benchmark_request_to_benchmark
from tracker.services.runs.retry import RetryState, prepare_retry_state, reset_to_in_progress_status
from tracker.services.runs.start import process_benchmark
from tracker.services.runs.stop import initiate_stop_benchmark
from tracker.services.sandboxes import force_stop_sandboxes, stop_sandbox
from tracker.services.tasks.execute import (
    ResizableLimiter,
    TaskMonitor,
    TrackedTask,
    TrackedTaskStatus,
    process_task,
    task_attempt_id,
)
from tracker.types import (
    AgentContractRequest,
    ManagedExecutionContext,
    ModelBudgetBinding,
    OrgContext,
    RunExecutionRequest,
    StartBenchmarkRequest,
)

UTC = ZoneInfo("UTC")
_NEVER_RELEASED = 1_000_000
_RESOURCES = AWSResources(
    region="us-east-1",
    s3_bucket="test-bucket",
    log_group="test-log-group",
    log_retention_days=30,
)

_ORIGINAL_ATTEMPT_AT = datetime(2026, 7, 8)
_RESUMED_ATTEMPT_AT = datetime(2026, 7, 9)
client = TestClient(app)


def _example_benchmark_object(contract: AgentContractRequest, database_session: Session) -> Benchmark:
    release = ExecutorRelease(
        id="test-release",
        artifact_uri="source:///test-release",
        artifact_digest="a" * 64,
        protocol_version=SUPPORTED_PROTOCOL_VERSION,
    )
    database_session.add(release)
    database_session.commit()
    promote_release(database_session, release.id)
    database_session.commit()

    benchmark = make_benchmark(contract=contract, concurrency=5)
    benchmark.executor_release_id = release.id
    benchmark.current_execution_release_id = release.id
    benchmark.executor_artifact_uri = release.artifact_uri
    benchmark.executor_artifact_digest = release.artifact_digest
    benchmark.executor_protocol_version = release.protocol_version
    return benchmark


@pytest.fixture
def example_benchmark_object(contract: AgentContractRequest, database_session: Session) -> Benchmark:
    return _example_benchmark_object(contract, database_session)


@pytest.fixture
def example_benchmark_postgres_object(contract: AgentContractRequest, control_postgres_session: Session) -> Benchmark:
    return _example_benchmark_object(contract, control_postgres_session)


def _created_at(day: int) -> datetime:
    return datetime(2026, 6, day, tzinfo=UTC)


def _running_dispatch(benchmark: Benchmark, session: Session) -> ExecutorDispatch:
    assert benchmark.current_execution_release_id is not None
    assert benchmark.executor_artifact_uri is not None
    assert benchmark.executor_artifact_digest is not None
    assert benchmark.executor_protocol_version is not None
    dispatch = ExecutorDispatch(
        benchmark_id=benchmark.id,
        kind=ExecutorDispatchKind.START,
        status=ExecutorDispatchStatus.RUNNING,
        executor_release_id=benchmark.current_execution_release_id,
        executor_artifact_uri=benchmark.executor_artifact_uri,
        executor_artifact_digest=benchmark.executor_artifact_digest,
        executor_protocol_version=benchmark.executor_protocol_version,
        started_at=datetime.now(UTC),
        lease_expires_at=datetime.now(UTC) + timedelta(hours=1),
    )
    session.add(dispatch)
    session.commit()
    return dispatch


def _bind_tracker_api(session: Session, monkeypatch: MonkeyPatch, launcher: MockLauncher) -> None:
    def route_session():
        with Session(session.get_bind(), expire_on_commit=False) as request_session:
            yield request_session
        session.expire_all()

    async def launch(dispatch: ExecutorDispatch) -> None:
        with Session(session.get_bind()) as launch_session:
            row = launch_session.get(ExecutorDispatchPayload, dispatch.id)
            assert row is not None
            payload = open_payload(dispatch.id, SealedPayload(row.ciphertext, row.encrypted_data_key, row.nonce))
            payload.update(
                executor_dispatch_id=str(dispatch.id),
                executor_release_id=dispatch.executor_release_id,
                executor_artifact_uri=dispatch.executor_artifact_uri,
                executor_artifact_digest=dispatch.executor_artifact_digest,
                executor_protocol_version=dispatch.executor_protocol_version,
            )
            launcher.record(payload)

    monkeypatch.setitem(app.dependency_overrides, get_session, route_session)
    monkeypatch.setattr("main.launch_dispatch", launch)


@asynccontextmanager
async def _counted_sandbox(counter: list[int]) -> AsyncGenerator[AsyncMock, None]:
    counter[0] += 1
    mock_sandbox = AsyncMock()
    mock_sandbox.id = f"mock-sandbox-id-{counter[0]}"
    yield mock_sandbox


class MockSubsetSandboxProvider:
    def __init__(self, task_ids: list[str]) -> None:
        self.sandboxes_by_task: dict[str, Mock] = {}
        self.deleted_sandbox_ids: list[str] = []
        for task_id in task_ids:
            sandbox = Mock()
            sandbox.id = f"sandbox-{task_id}"
            sandbox.name = task_id
            sandbox.labels = {"Task": task_id}
            self.sandboxes_by_task[task_id] = sandbox

    async def list_sandboxes(self, query: SandboxQuery) -> AsyncGenerator[Mock, None]:
        task_id = query.labels.get("Task")
        if task_id is not None and task_id in self.sandboxes_by_task:
            yield self.sandboxes_by_task[task_id]

    async def delete_sandbox(self, sandbox_id: str) -> None:
        self.deleted_sandbox_ids.append(sandbox_id)

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> "MockSubsetSandboxProvider":
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()


class MockLabelDeletingSandboxProvider(MockSubsetSandboxProvider):
    async def delete_sandboxes(self, labels: dict[str, str]) -> None:
        async for sandbox in self.list_sandboxes(SandboxQuery(labels=labels)):
            await self.delete_sandbox(sandbox.id)


class MockReleasingSandboxProvider:
    sandbox_id = "sandbox-task_0"

    def __init__(self, release_after_polls: int) -> None:
        self.list_calls = 0
        self.deleted_sandbox_ids: list[str] = []
        self.deleted_labels: list[dict[str, str]] = []
        self._release_after_polls = release_after_polls

    async def list_sandboxes(self, _query: SandboxQuery) -> AsyncGenerator[Mock, None]:
        self.list_calls += 1
        if self.list_calls > self._release_after_polls:
            return
        sandbox = Mock()
        sandbox.id = self.sandbox_id
        sandbox.name = "task_0"
        yield sandbox

    async def delete_sandbox(self, sandbox_id: str) -> None:
        self.deleted_sandbox_ids.append(sandbox_id)

    async def delete_sandboxes(self, labels: dict[str, str]) -> None:
        self.deleted_labels.append(dict(labels))

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> "MockReleasingSandboxProvider":
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()


@pytest.mark.description("Benchmark stop, retry, resume, and stale-worker recovery.")
class TestRunRecovery:
    _test_org = Org(id=TEST_ORG_ID, name="default", storage_key="test-bucket")
    _test_starter = RequestIdentity(org=_test_org)

    @staticmethod
    def _context(request: RunExecutionRequest, benchmark_id: UUID, task_ids: list[str]) -> dict[str, Any]:
        return ManagedExecutionContext(
            version=3,
            benchmark_id=benchmark_id,
            verified_task_ids=task_ids,
            start_benchmark_request=request,
        ).model_dump(mode="json")

    def _locked_retry_state(
        self,
        benchmark: Benchmark,
        session: Session,
        *,
        retry: bool,
        rerun_task_ids: list[str],
    ) -> RetryState:
        with session.no_autoflush:
            lock_executor_admission(session)
        benchmark_row = fetch_benchmark_row(benchmark.id, session, self._test_org, for_update=True)
        return prepare_retry_state(benchmark_row, session, retry, rerun_task_ids, self._test_org, for_update=True)

    @pytest.mark.description(
        "A manually retried task returns to `PENDING` with a later `started_at` than its previous attempt."
    )
    async def test_manual_retry_always_advances_attempt_timestamp(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        request = StartBenchmarkRequest(
            benchmark_name="swebench",
            contract=contract,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )
        benchmark = start_benchmark_request_to_benchmark(request, self._test_starter)
        benchmark.status = BenchmarkStatus.STOPPED
        task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_0",
            benchmark=benchmark.id,
            status=TaskStatus.STOPPED,
            started_at=_ORIGINAL_ATTEMPT_AT,
        )
        database_session.add_all([benchmark, task])
        database_session.commit()

        def unchanged_attempt_time(_timezone: object) -> datetime:
            return _ORIGINAL_ATTEMPT_AT

        monkeypatch.setattr(
            "tracker.services.runs.retry.datetime",
            SimpleNamespace(now=unchanged_attempt_time),
        )

        reset_to_in_progress_status(
            benchmark_row=benchmark,
            session=database_session,
            current_state=self._locked_retry_state(benchmark, database_session, retry=False, rerun_task_ids=[]),
            verified_task_ids=["task_0"],
            retry_mode=RetryMode.AUTO,
            org=self._test_org,
        )

        database_session.flush()
        database_session.refresh(task)
        assert task.status == TaskStatus.PENDING
        assert task.started_at > _ORIGINAL_ATTEMPT_AT

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_process_benchmark_uses_persisted_and_refreshed_concurrency(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        bound_controls: Any,
    ) -> None:
        database_session = control_postgres_session
        task_ids = ["task_0", "task_1"]
        request = StartBenchmarkRequest(
            benchmark_name="swebench",
            contract=contract,
            concurrency=7,
            task_ids=task_ids,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )
        benchmark_row = start_benchmark_request_to_benchmark(request, self._test_starter)
        benchmark_row.arguments = benchmark_row.arguments.model_copy(update={"concurrency": 1})
        database_session.add(benchmark_row)
        database_session.commit()
        admitted_task_ids: list[str] = []
        first_admitted = asyncio.Event()
        release_first = asyncio.Event()
        second_admitted = asyncio.Event()
        sandbox_count = [0]

        def unique_sandbox(*_args: Any, **_kwargs: Any) -> AbstractAsyncContextManager[AsyncMock]:
            return _counted_sandbox(sandbox_count)

        async def controlled_retrieve_task(*_args: Any, task_id: str, **_kwargs: Any) -> RetrieveTaskResponse:
            admitted_task_ids.append(task_id)
            if len(admitted_task_ids) == 1:
                first_admitted.set()
                await release_first.wait()
            else:
                second_admitted.set()
            return make_retrieve_task_response()

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", controlled_retrieve_task)
        monkeypatch.setattr("tracker.services.tasks.execute.create_sandbox", unique_sandbox)
        controls = bound_controls(benchmark_row, session=database_session)

        context = self._context(
            RunExecutionRequest.model_validate(request.model_dump(mode="python")), benchmark_row.id, task_ids
        )
        context["start_benchmark_request"]["concurrency"] = 2**63
        process_future = asyncio.create_task(process_benchmark(execution_context_json=context, **controls))

        def set_concurrency() -> None:
            with Session(bind=database_session.bind) as session:
                persisted_benchmark = session.get(Benchmark, benchmark_row.id)
                assert persisted_benchmark is not None
                persisted_benchmark.arguments = persisted_benchmark.arguments.model_copy(update={"concurrency": 2})
                session.commit()

        try:
            await asyncio.wait_for(first_admitted.wait(), timeout=2)
            await anyio.to_thread.run_sync(set_concurrency)
            await asyncio.wait_for(second_admitted.wait(), timeout=2)
        finally:
            release_first.set()
            await asyncio.wait_for(process_future, timeout=5)

        assert admitted_task_ids == task_ids

    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize("task_ids", [["pending", "evaluating"], ["evaluating", "pending"]])
    async def test_direct_resume_completes_evaluation_and_pending_work(
        self,
        task_ids: list[str],
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        bound_controls: Any,
    ) -> None:
        database_session = control_postgres_session
        request = StartBenchmarkRequest(
            benchmark_name="swebench",
            contract=contract,
            concurrency=1,
            task_ids=task_ids,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="test-daytona-secret",
            properties=deployment_aws_runtime(self._test_org).resources,
        )
        benchmark = start_benchmark_request_to_benchmark(request, self._test_starter)
        pending = Task(org_id=TEST_ORG_ID, benchmark=benchmark.id, task_id="pending")
        evaluating = Task(
            org_id=TEST_ORG_ID,
            benchmark=benchmark.id,
            task_id="evaluating",
            status=TaskStatus.EVALUATING,
            eval_resume_state={"cursor": "durable-evaluation"},
        )
        database_session.add_all([benchmark, pending, evaluating])
        database_session.commit()
        controls = bound_controls(benchmark, session=database_session)

        async def resume_evaluation(
            _self: BenchmarkServiceClient,
            task_id: str,
            *,
            eval_resume_state: dict[str, Any],
            **_kwargs: Any,
        ) -> dict[str, Any]:
            assert task_id == "evaluating"
            assert eval_resume_state == {"cursor": "durable-evaluation"}

            return {"score": 0.5}

        async def retrieve_task(*_args: Any, task_id: str, **_kwargs: Any) -> RetrieveTaskResponse:
            assert task_id == "pending"

            return make_retrieve_task_response()

        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", resume_evaluation)
        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", retrieve_task)

        await asyncio.wait_for(
            process_benchmark(
                execution_context_json=self._context(
                    RunExecutionRequest.model_validate(request.model_dump(mode="python")),
                    benchmark.id,
                    task_ids,
                ),
                **controls,
            ),
            timeout=5,
        )

        database_session.expire_all()
        assert benchmark.status == BenchmarkStatus.FINISHED, benchmark.error_message
        assert pending.status == evaluating.status == TaskStatus.FINISHED

        results = {result.task: result.result for result in database_session.exec(select(EvaluationResult)).all()}
        assert results[evaluating.id] == {"score": 0.5}
        assert results[pending.id] == {"status": "success", "score": 1.0}

    @pytest.mark.description(
        (
            "Apply selected stops and reject invalid selections without affecting other work.\n"
            "\n"
            "Test cases:\n"
            "- Graceful stop changes only the selected tasks.\n"
            "- Force stop deletes only the selected task sandbox.\n"
            "- Empty and out-of-run selections are rejected.\n"
            "- Unselected work and benchmark status remain unchanged."
        )
    )
    async def test_stop_selected_tasks_scopes_graceful_and_force(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        foreign_benchmark = Benchmark(
            id=UUID("123e4567-e89b-12d3-a456-426614174001"),
            org_id=TEST_ORG_ID,
            name="other-benchmark",
            arguments=benchmark_row.arguments,
        )
        foreign_task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_not_in_run",
            benchmark=foreign_benchmark.id,
            status=TaskStatus.PENDING,
        )
        database_session.add(benchmark_row)
        database_session.add(foreign_benchmark)
        database_session.add(foreign_task)
        database_session.add_all(
            [
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="task_pending",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.PENDING,
                ),
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="task_evaluating",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.EVALUATING,
                ),
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="task_force_selected",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.IN_PROGRESS,
                ),
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="task_unselected",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.IN_PROGRESS,
                ),
            ]
        )
        database_session.commit()
        dispatch = _running_dispatch(benchmark_row, database_session)
        provider = MockSubsetSandboxProvider(["task_force_selected", "task_unselected"])

        async def reject_task_verification(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            raise AssertionError("stopping existing tasks must not call the benchmark service")

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", reject_task_verification)

        def get_sandbox_provider(*_args: object, **_kwargs: object) -> MockSubsetSandboxProvider:
            return provider

        monkeypatch.setattr(DaytonaProviderConfig, "create_provider", get_sandbox_provider)

        graceful_response = client.post(
            f"/stop-benchmark/{benchmark_row.id}?force=false",
            json={"task_ids": ["task_pending", "task_evaluating"]},
        )

        force_response = client.post(
            f"/stop-benchmark/{benchmark_row.id}?force=true",
            json={"task_ids": ["task_force_selected"]},
        )

        empty_response = client.post(
            f"/stop-benchmark/{benchmark_row.id}",
            json={"task_ids": []},
        )

        missing_response = client.post(
            f"/stop-benchmark/{benchmark_row.id}",
            json={"task_ids": ["task_not_in_run"]},
        )

        assert graceful_response.status_code == 200, graceful_response.text
        assert force_response.status_code == 200, force_response.text
        assert empty_response.status_code == 400
        assert missing_response.status_code == 400
        assert "not part of run" in missing_response.text

        task_statuses = {
            task.task_id: task.status
            for task in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        }
        assert task_statuses == {
            "task_pending": TaskStatus.STOPPED,
            "task_evaluating": TaskStatus.STOPPED,
            "task_force_selected": TaskStatus.STOPPED,
            "task_unselected": TaskStatus.IN_PROGRESS,
        }
        assert provider.deleted_sandbox_ids == ["sandbox-task_force_selected"]

        database_session.refresh(foreign_task)
        assert foreign_task.status == TaskStatus.PENDING

        database_session.refresh(benchmark_row)
        database_session.refresh(dispatch)
        assert benchmark_row.status == BenchmarkStatus.IN_PROGRESS
        assert dispatch is not None
        assert dispatch.status == ExecutorDispatchStatus.RUNNING

    @pytest.mark.description(
        (
            "Keep an old worker from continuing after force stop and immediate resume.\n"
            "\n"
            "Test cases:\n"
            "- Force stop occurs while task retrieval is in flight.\n"
            "- The task is immediately resumed with a new attempt token.\n"
            "- A stale early-exit write cannot stop the resumed attempt.\n"
            "- The stale worker cannot enter BUILDING or create a sandbox."
        )
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_stale_worker_cannot_continue_after_force_stop_resume(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        bound_controls: Any,
        runtime_services: RuntimeServices,
        mock_launcher: MockLauncher,
    ) -> None:
        database_session = control_postgres_session
        _bind_tracker_api(database_session, monkeypatch, mock_launcher)
        database_session.add(
            ExecutorRelease(
                id="test-release",
                artifact_uri="source:///test-release",
                artifact_digest="a" * 64,
                protocol_version=SUPPORTED_PROTOCOL_VERSION,
            )
        )
        database_session.commit()
        promote_release(database_session, "test-release")
        database_session.commit()
        start_request = StartBenchmarkRequest(
            benchmark_name="swebench",
            contract=contract,
            concurrency=1,
            task_ids=["task_selected"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )
        benchmark_row = start_benchmark_request_to_benchmark(
            start_request,
            self._test_starter,
        )
        benchmark_row.executor_release_id = "test-release"
        benchmark_row.current_execution_release_id = "test-release"
        benchmark_row.executor_artifact_uri = "source:///test-release"
        benchmark_row.executor_artifact_digest = "a" * 64
        benchmark_row.executor_protocol_version = SUPPORTED_PROTOCOL_VERSION
        selected_task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_selected",
            benchmark=benchmark_row.id,
            status=TaskStatus.PENDING,
            started_at=_ORIGINAL_ATTEMPT_AT,
        )

        database_session.add(benchmark_row)
        database_session.add(selected_task)
        database_session.commit()
        controls = bound_controls(benchmark_row, session=database_session)
        task_control = cast(TaskControl, controls["task_control"])
        database_session.expire_all()
        selected_task = database_session.exec(
            select(Task).where(Task.benchmark == benchmark_row.id).where(Task.task_id == "task_selected")
        ).one()
        original_started_at = selected_task.started_at

        retrieval_started = asyncio.Event()
        continue_retrieval = asyncio.Event()

        async def delayed_retrieve_task(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            retrieval_started.set()
            await continue_retrieval.wait()

            return make_retrieve_task_response()

        create_sandbox = Mock(side_effect=AssertionError("stopped task attempted to create a sandbox"))

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", delayed_retrieve_task)
        monkeypatch.setattr("tracker.services.tasks.execute.create_sandbox", create_sandbox)

        def get_sandbox_provider(*_args: object, **_kwargs: object) -> MockSubsetSandboxProvider:
            return MockSubsetSandboxProvider([])

        def resumed_attempt_time(_timezone: object) -> datetime:
            return _RESUMED_ATTEMPT_AT

        monkeypatch.setattr(DaytonaProviderConfig, "create_provider", get_sandbox_provider)
        monkeypatch.setattr(
            "tracker.services.runs.retry.datetime",
            SimpleNamespace(now=resumed_attempt_time),
        )

        benchmark_service = benchmark_row.benchmark_service()
        task_state = (
            await task_control.read(
                TaskRef(org_id=TEST_ORG_ID, task_row_id=selected_task.id, task_id=selected_task.task_id)
            )
        ).task
        process_future = asyncio.create_task(
            process_task(
                task_state,
                start_request,
                benchmark_service,
                benchmark_row.id,
                selected_task.task_id,
                runtime_services,
                OrgContext(id=self._test_org.id, name=self._test_org.name, storage_key=self._test_org.storage_key),
                sandbox_provider_config=DaytonaProviderConfig(
                    DAYTONA_API_KEY="key",
                    DAYTONA_API_URL="https://app.daytona.io/api",
                    DAYTONA_TARGET="target",
                ),
                sandbox_provider=cast(SandboxProvider, MockSubsetSandboxProvider([])),
                creation_semaphore=asyncio.Semaphore(1),
                control=task_control,
                started_by_email=benchmark_row.started_by_email,
            )
        )

        await asyncio.wait_for(retrieval_started.wait(), timeout=2)
        stop_response = client.post(
            f"/stop-benchmark/{benchmark_row.id}?force=true",
            json={"task_ids": [selected_task.task_id]},
        )
        resume_response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={"task_ids": [selected_task.task_id]},
        )
        continue_retrieval.set()

        assert stop_response.status_code == 200, stop_response.text
        assert resume_response.status_code == 200, resume_response.text

        try:
            result = await asyncio.wait_for(process_future, timeout=5)
        finally:
            await benchmark_service.close()

        database_session.refresh(selected_task)
        database_session.refresh(benchmark_row)
        assert result == {selected_task.task_id: None}
        assert selected_task.status == TaskStatus.PENDING
        assert original_started_at == _ORIGINAL_ATTEMPT_AT
        assert selected_task.started_at == _RESUMED_ATTEMPT_AT
        assert benchmark_row.status == BenchmarkStatus.IN_PROGRESS
        create_sandbox.assert_not_called()

        selected_task.status = TaskStatus.IN_PROGRESS
        selected_task.started_at = _ORIGINAL_ATTEMPT_AT
        benchmark_row.status = BenchmarkStatus.STOPPING
        database_session.add_all([selected_task, benchmark_row])
        database_session.commit()
        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.commit()
        late_resume_response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={"task_ids": [selected_task.task_id]},
        )
        with pytest.raises(ExecutionAuthorityRevoked):
            await task_control.transition(
                TaskMutationRequest(
                    ref=task_control.ref,
                    attempt=task_state.ref,
                    to_status=TaskStatus.STOPPED,
                    expected_status=TaskStatus.IN_PROGRESS,
                )
            )

        assert late_resume_response.status_code == 200, late_resume_response.text

        database_session.refresh(selected_task)
        assert selected_task.status == TaskStatus.PENDING
        assert selected_task.started_at == _RESUMED_ATTEMPT_AT

    @pytest.mark.description(
        (
            "Resuming a stopped run reruns only its stopped tasks, and every task ends with a result.\n"
            "\n"
            "Test cases:\n"
            "- Start benchmark with 5 tasks.\n"
            "- 2 tasks are completed (finished), 3 are still pending.\n"
            "- Stop benchmark - 3 tasks are stopped (pending -> stopped).\n"
            "- Resume benchmark - only the 3 tasks that are stopped should be resumed.\n"
            "- Retry or resume benchmark - all 5 tasks should have evaluation results after completion.\n"
            "- The finalization lambda receives the persisted benchmark name."
        )
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_stop_and_resume(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        bound_controls: Any,
    ) -> None:
        database_session = control_postgres_session
        task_ids: list[str] = [
            "astropy__astropy-12907",
            "astropy__astropy-13033",
            "django__django-11066",
            "django__django-12325",
            "django__django-12858",
        ]
        captured_lambda_payloads: list[dict[str, Any]] = []

        async def _capture_lambda_payload(
            _client: Any,
            _function_name: str,
            payload: dict[str, Any],
            **_kwargs: Any,
        ) -> None:
            captured_lambda_payloads.append(payload)

        monkeypatch.setattr("tracker.aws.services.invoke_lambda", _capture_lambda_payload)

        start_benchmark_request = StartBenchmarkRequest(
            benchmark_name="swebench",
            contract=contract,
            concurrency=2,
            task_ids=task_ids,
            lambda_function="vals-format-lambda",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )

        benchmark_row = start_benchmark_request_to_benchmark(
            start_benchmark_request,
            self._test_starter,
        )
        database_session.add(benchmark_row)
        database_session.commit()

        finished_task_ids = task_ids[:2]
        pending_task_ids = task_ids[2:]

        for task_id in finished_task_ids:
            task_row = Task(org_id=TEST_ORG_ID, task_id=task_id, benchmark=benchmark_row.id, status=TaskStatus.FINISHED)
            database_session.add(task_row)
            database_session.flush()
            database_session.add(
                EvaluationResult(
                    org_id=TEST_ORG_ID,
                    task=task_row.id,
                    instance_id=f"existing-{task_id}",
                    result={"status": "success", "score": 1.0},
                )
            )

        for task_id in pending_task_ids:
            task_row = Task(org_id=TEST_ORG_ID, task_id=task_id, benchmark=benchmark_row.id, status=TaskStatus.PENDING)
            database_session.add(task_row)

        database_session.commit()

        await initiate_stop_benchmark(benchmark_row, database_session, force=False, org=self._test_org)

        finished_count = len(
            database_session.exec(
                select(Task).where(Task.benchmark == benchmark_row.id).where(Task.status == TaskStatus.FINISHED)
            ).all()
        )
        stopped_count = len(
            database_session.exec(
                select(Task).where(Task.benchmark == benchmark_row.id).where(Task.status == TaskStatus.STOPPED)
            ).all()
        )
        assert finished_count == 2
        assert stopped_count == 3

        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.commit()

        verified_task_ids = reset_to_in_progress_status(
            benchmark_row=benchmark_row,
            session=database_session,
            current_state=self._locked_retry_state(benchmark_row, database_session, retry=False, rerun_task_ids=[]),
            verified_task_ids=pending_task_ids,
            retry_mode=RetryMode.AUTO,
            org=self._test_org,
        )
        database_session.commit()
        assert len(verified_task_ids) == 3
        assert set(verified_task_ids) == set(pending_task_ids)

        controls = bound_controls(benchmark_row, session=database_session)
        await process_benchmark(
            execution_context_json=self._context(
                benchmark_row.managed_start_benchmark_request(),
                benchmark_row.id,
                verified_task_ids,
            ),
            **controls,
        )

        database_session.refresh(benchmark_row)
        assert benchmark_row.status == BenchmarkStatus.FINISHED, benchmark_row.error_message
        assert len(captured_lambda_payloads) == 1
        assert captured_lambda_payloads[0]["benchmark_name"] == "swebench"

    @pytest.mark.description("A reset task keeps or clears `eval_resume_state` according to the retry mode.")
    @pytest.mark.parametrize(
        ("retry_mode", "eval_resume_state", "expected_status", "expected_state"),
        [
            (
                RetryMode.AUTO,
                {"artifact_prefix": "s3://bucket/run"},
                TaskStatus.EVALUATING,
                {"artifact_prefix": "s3://bucket/run"},
            ),
            (RetryMode.AUTO, None, TaskStatus.PENDING, None),
            (RetryMode.FROM_SCRATCH, {"artifact_prefix": "s3://bucket/run"}, TaskStatus.PENDING, None),
        ],
    )
    async def test_reset_handles_eval_resume_state(
        self,
        retry_mode: RetryMode,
        eval_resume_state: dict[str, str] | None,
        expected_status: TaskStatus,
        expected_state: dict[str, str] | None,
        example_benchmark_object: Benchmark,
        database_session: Session,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        task_row = Task(
            org_id=TEST_ORG_ID,
            task_id="task_0",
            benchmark=benchmark_row.id,
            status=TaskStatus.STOPPED,
            eval_resume_state=eval_resume_state,
        )
        database_session.add(benchmark_row)
        database_session.add(task_row)
        database_session.commit()

        verified_task_ids = reset_to_in_progress_status(
            benchmark_row=benchmark_row,
            session=database_session,
            current_state=self._locked_retry_state(benchmark_row, database_session, retry=False, rerun_task_ids=[]),
            verified_task_ids=[task_row.task_id],
            retry_mode=retry_mode,
            org=self._test_org,
        )
        database_session.commit()

        database_session.refresh(task_row)
        assert verified_task_ids == [task_row.task_id]
        assert task_row.status == expected_status
        assert task_row.eval_resume_state == expected_state

    @pytest.mark.description(
        (
            "Retried tasks should keep prior attempts visible in exported results.\n"
            "\n"
            "Test cases:\n"
            "- Previous error messages are saved before retry clears the task row.\n"
            "- Previous evaluation results are saved and history exports newest first."
        )
    )
    async def test_retry_preserves_previous_task_history_for_export(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)

        task_error = Task(
            org_id=TEST_ORG_ID,
            task_id="task_error",
            benchmark=benchmark_row.id,
            status=TaskStatus.ERROR,
        )
        task_result = Task(
            org_id=TEST_ORG_ID,
            task_id="task_result",
            benchmark=benchmark_row.id,
            status=TaskStatus.FINISHED,
        )
        previous = TaskBreakdown(agent_caused_exit_reason=AgentCausedExitReason.OS_KILLED)
        database_session.add(previous)
        database_session.flush()
        task_result.task_breakdown = previous.id
        database_session.add_all([task_error, task_result])
        database_session.flush()
        for result_row in (
            make_evaluation_result(task_error, "older-task-error-result", {"score": 0.25}, _created_at(1)),
            make_error_result(task_error, "retry failed before", _created_at(2)),
            make_error_result(
                task_error,
                "scheduled retry",
                _created_at(3),
                producer="sandbox_provider",
                operation="setup",
                error_type="SandboxSetupError",
                retry_scheduled=True,
                failed_attempt_number=1,
            ),
            make_evaluation_result(task_result, "previous-task-result", {"score": 0.5}, _created_at(1)),
        ):
            database_session.add(result_row)
        database_session.commit()

        verified_task_ids = reset_to_in_progress_status(
            benchmark_row=benchmark_row,
            session=database_session,
            current_state=self._locked_retry_state(
                benchmark_row, database_session, retry=True, rerun_task_ids=["task_error", "task_result"]
            ),
            verified_task_ids=["task_error", "task_result"],
            retry_mode=RetryMode.AUTO,
            org=self._test_org,
        )

        assert verified_task_ids == ["task_error", "task_result"]
        assert task_result.task_breakdown is None

        task_breakdown = TaskBreakdown(
            sandbox_build_duration=1.0,
            agent_run_duration=2.0,
            evaluation_run_duration=3.0,
            sandbox_run_duration=4.0,
        )
        database_session.add(task_breakdown)
        database_session.flush()
        task_result.task_breakdown = task_breakdown.id
        for task in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all():
            task.status = TaskStatus.FINISHED
            database_session.add(task)
            database_session.add(
                make_evaluation_result(
                    task,
                    f"current-{task.task_id}",
                    {"score": 1.0},
                    _created_at(4),
                    exit_reason=AgentCausedExitReason.TIMEOUT,
                )
            )
        database_session.commit()

        statements: list[str] = []
        bind = database_session.get_bind()

        def record_statement(
            _connection: Any,
            _cursor: Any,
            statement: str,
            _parameters: Any,
            _context: Any,
            _executemany: bool,
        ) -> None:
            statements.append(statement)

        event.listen(bind, "before_cursor_execute", record_statement)
        try:
            response = client.get(
                "/retrieve-results",
                params={"benchmark_id": str(benchmark_row.id)},
            )
        finally:
            event.remove(bind, "before_cursor_execute", record_statement)

        assert response.status_code == 200
        evaluation_queries = [
            statement
            for statement in statements
            if statement.lstrip().upper().startswith("SELECT") and "evaluationresult" in statement.lower()
        ]
        assert len(evaluation_queries) == 1
        evaluation_results = response.json()["evaluation_results"]
        task_breakdown = evaluation_results["task_result"].pop("task_breakdown")
        assert {
            key: task_breakdown[key]
            for key in (
                "sandbox_build_duration",
                "agent_run_duration",
                "evaluation_run_duration",
                "sandbox_run_duration",
            )
        } == {
            "sandbox_build_duration": 1.0,
            "agent_run_duration": 2.0,
            "evaluation_run_duration": 3.0,
            "sandbox_run_duration": 4.0,
        }
        assert evaluation_results == {
            "task_error": {
                "score": 1.0,
                "agent_caused_exit_reason": "TIMEOUT",
                "attempts": 3,
                "history": [
                    {
                        "created_at": _created_at(2).replace(tzinfo=None).isoformat(),
                        "error_message": "retry failed before",
                        "failure_category": None,
                    },
                    {
                        "created_at": _created_at(1).replace(tzinfo=None).isoformat(),
                        "result": {"score": 0.25},
                    },
                ],
            },
            "task_result": {
                "score": 1.0,
                "agent_caused_exit_reason": "TIMEOUT",
                "attempts": 2,
                "history": [
                    {
                        "created_at": _created_at(1).replace(tzinfo=None).isoformat(),
                        "result": {"score": 0.5},
                    },
                ],
            },
        }

    @pytest.mark.description("Result history ties break by result ID and stay scoped to the org.")
    async def test_result_history_ties_use_result_id_and_remain_org_scoped(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
    ) -> None:
        benchmark_row = example_benchmark_object
        other_org = Org(name="other-result-history-org")
        task_row = Task(
            org_id=TEST_ORG_ID,
            task_id="task_with_tied_results",
            benchmark=benchmark_row.id,
            status=TaskStatus.FINISHED,
        )
        foreign_task = Task(
            org_id=other_org.id,
            task_id="foreign_task",
            benchmark=benchmark_row.id,
            status=TaskStatus.FINISHED,
        )
        database_session.add_all([benchmark_row, other_org, task_row, foreign_task])
        database_session.flush()

        created_at = _created_at(1)
        previous_result = make_evaluation_result(task_row, "previous-result", {"score": 0.5}, created_at)
        previous_result.id = UUID(int=1)
        current_result = make_evaluation_result(task_row, "current-result", {"score": 1.0}, created_at)
        current_result.id = UUID(int=2)
        other_org_result = make_evaluation_result(task_row, "other-org-result", {"score": 2.0}, created_at)
        other_org_result.id = UUID(int=3)
        other_org_result.org_id = other_org.id
        foreign_task_result = make_evaluation_result(foreign_task, "foreign-task-result", {"score": 3.0}, created_at)
        database_session.add_all([previous_result, current_result, other_org_result, foreign_task_result])
        database_session.commit()

        evaluation_results = benchmark_row.fetch_evaluation_results(database_session)

        assert set(evaluation_results) == {task_row.task_id}
        assert "foreign_task" not in evaluation_results
        task_result = evaluation_results[task_row.task_id]
        assert task_result["score"] == 1.0
        assert task_result["attempts"] == 2
        assert [entry["result"] for entry in task_result["history"]] == [{"score": 0.5}]

    @pytest.mark.description("Resuming a stopped run creates pending rows for task IDs without a stored row.")
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_reset_lazily_creates_rows_for_unregistered_task_ids(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.add(
            Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id, status=TaskStatus.STOPPED),
        )
        database_session.commit()

        verified_task_ids = reset_to_in_progress_status(
            benchmark_row=benchmark_row,
            session=database_session,
            current_state=self._locked_retry_state(
                benchmark_row, database_session, retry=False, rerun_task_ids=["task_1", "task_2"]
            ),
            verified_task_ids=["task_0", "task_1", "task_2"],
            retry_mode=RetryMode.AUTO,
            org=self._test_org,
        )

        task_statuses = {
            task.task_id: task.status
            for task in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        }

        assert set(verified_task_ids) == {"task_0", "task_1", "task_2"}
        assert task_statuses == {
            "task_0": TaskStatus.PENDING,
            "task_1": TaskStatus.PENDING,
            "task_2": TaskStatus.PENDING,
        }

    @pytest.mark.description(
        (
            "Retrying an errored run by task ID resets only the requested tasks.\n"
            "\n"
            "Test cases:\n"
            "- Terminal ERROR retry with --task-ids resets only the requested error task.\n"
            "- Other ERROR rows stay ERROR for a later full retry."
        )
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_error_retry_with_task_ids_only_resets_requested_tasks(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.ERROR
        database_session.add(benchmark_row)
        database_session.add_all(
            [
                Task(org_id=TEST_ORG_ID, task_id="task_requested", benchmark=benchmark_row.id, status=TaskStatus.ERROR),
                Task(org_id=TEST_ORG_ID, task_id="task_other", benchmark=benchmark_row.id, status=TaskStatus.ERROR),
            ]
        )
        database_session.commit()

        verified_task_ids = reset_to_in_progress_status(
            benchmark_row=benchmark_row,
            session=database_session,
            current_state=self._locked_retry_state(
                benchmark_row, database_session, retry=True, rerun_task_ids=["task_requested"]
            ),
            verified_task_ids=["task_requested"],
            retry_mode=RetryMode.AUTO,
            org=self._test_org,
        )

        task_statuses = {
            task.task_id: task.status
            for task in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        }
        assert verified_task_ids == ["task_requested"]
        assert task_statuses == {"task_requested": TaskStatus.PENDING, "task_other": TaskStatus.ERROR}

    @pytest.mark.description(
        (
            "Resuming a finished run clears its old score and scores all completed tasks after the new work finishes.\n"
            "\n"
            "Test cases:\n"
            "- Reset removes the stale final evaluation while new work is pending.\n"
            "- Finalization scores the existing and newly completed tasks together."
        )
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_resume_runs_lazily_added_task_and_recomputes_final_score(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        bound_controls: Any,
    ) -> None:
        database_session = control_postgres_session
        existing_task_ids = ["task_0", "task_1"]
        new_task_id = "task_2"

        start_benchmark_request = StartBenchmarkRequest(
            benchmark_name="swebench",
            contract=contract,
            concurrency=1,
            task_ids=existing_task_ids,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )
        benchmark_row = start_benchmark_request_to_benchmark(
            start_benchmark_request,
            self._test_starter,
        )
        benchmark_row.status = BenchmarkStatus.FINISHED
        benchmark_row.finished_at = datetime.now(ZoneInfo("UTC"))
        database_session.add(benchmark_row)
        database_session.flush()
        database_session.add(FinalEvaluation(org_id=TEST_ORG_ID, benchmark=benchmark_row.id, final_score=2.0))

        for task_id in existing_task_ids:
            task = Task(
                org_id=TEST_ORG_ID,
                task_id=task_id,
                benchmark=benchmark_row.id,
                status=TaskStatus.FINISHED,
                finished_at=datetime.now(ZoneInfo("UTC")),
            )
            database_session.add(task)
            database_session.flush()
            database_session.add(
                EvaluationResult(org_id=TEST_ORG_ID, task=task.id, result={"resolved": True, "score": 1.0})
            )
        database_session.commit()

        async def score_completed_tasks(
            *_args: Any, evaluation_results: dict[str, Any], **_kwargs: Any
        ) -> FinalScoreResponse:
            tasks_evaluated = list(evaluation_results.keys())

            return FinalScoreResponse(
                tasks_evaluated=tasks_evaluated,
                final_score=len(tasks_evaluated),
                metadata={"resolved_tasks": tasks_evaluated, "unresolved_tasks": []},
            )

        monkeypatch.setattr(BenchmarkServiceClient, "final_score", score_completed_tasks)

        verified_task_ids = reset_to_in_progress_status(
            benchmark_row=benchmark_row,
            session=database_session,
            current_state=self._locked_retry_state(
                benchmark_row, database_session, retry=False, rerun_task_ids=[new_task_id]
            ),
            verified_task_ids=[new_task_id],
            retry_mode=RetryMode.AUTO,
            org=self._test_org,
        )
        database_session.commit()
        assert verified_task_ids == [new_task_id]

        stale_final_evaluation = database_session.exec(
            select(FinalEvaluation).where(FinalEvaluation.benchmark == benchmark_row.id)
        ).first()
        assert stale_final_evaluation is None

        controls = bound_controls(benchmark_row, session=database_session)
        await process_benchmark(
            execution_context_json=self._context(
                benchmark_row.managed_start_benchmark_request(),
                benchmark_row.id,
                verified_task_ids,
            ),
            **controls,
        )

        database_session.refresh(benchmark_row)
        assert benchmark_row.status == BenchmarkStatus.FINISHED, benchmark_row.error_message

        task_statuses = {
            task.task_id: task.status
            for task in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        }
        assert task_statuses[new_task_id] == TaskStatus.FINISHED

        assert benchmark_row.final_evaluation is not None
        assert benchmark_row.final_evaluation.final_score == 3.0
        assert set(benchmark_row.final_evaluation.properties["resolved_tasks"]) == {*existing_task_ids, new_task_id}

    @pytest.mark.description("A resumed evaluation success replaces a duplicate error.")
    async def test_resumed_evaluation_success_supersedes_duplicate_error(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        bound_controls: Any,
        runtime_services: RuntimeServices,
    ) -> None:
        database_session = control_postgres_session
        request = StartBenchmarkRequest(
            benchmark_name="vcb",
            contract=contract,
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )
        benchmark_row = start_benchmark_request_to_benchmark(
            request,
            self._test_starter,
        )
        database_session.add(benchmark_row)
        database_session.commit()

        task_row = Task(
            org_id=TEST_ORG_ID,
            task_id="task_0",
            benchmark=benchmark_row.id,
            status=TaskStatus.EVALUATING,
            eval_resume_state={"artifact_prefix": "s3://bucket/run"},
        )
        database_session.add(task_row)
        database_session.commit()
        controls = bound_controls(benchmark_row, session=database_session)
        control = cast(TaskControl, controls["task_control"])
        task_state = (
            await control.read(TaskRef(org_id=TEST_ORG_ID, task_row_id=task_row.id, task_id=task_row.task_id))
        ).task

        create_sandbox = Mock(side_effect=AssertionError("eval resume should not create a sandbox"))

        sandbox_provider_config = DaytonaProviderConfig(
            DAYTONA_API_KEY="key",
            DAYTONA_API_URL="https://app.daytona.io/api",
            DAYTONA_TARGET="target",
        )

        async def _mock_resume_evaluation(
            _self: BenchmarkServiceClient,
            task_id: str,
            *_args: Any,
            eval_resume_state: dict[str, Any],
            on_eval_resume_state: Any,
            sandbox_provider: DaytonaProviderConfig,
            **_kwargs: Any,
        ) -> dict[str, Any]:
            assert task_id == "task_0"
            assert eval_resume_state == {"artifact_prefix": "s3://bucket/run"}
            assert sandbox_provider is sandbox_provider_config
            await on_eval_resume_state({"artifact_prefix": "s3://bucket/run", "job_id": "job-1"})
            assert await control.fail(
                TaskFailureRequest(
                    ref=control.ref,
                    attempt=task_state.ref,
                    failure=TaskFailure(
                        message="duplicate evaluation failed",
                        producer="tracker",
                        operation="process_task",
                        error_type="RuntimeError",
                        category=FailureCategory.UNKNOWN,
                        cause_code=None,
                        phase=None,
                        transient=None,
                    ),
                    expected_status=TaskStatus.EVALUATING,
                    retry_scheduled=False,
                    failed_attempt_number=None,
                )
            )
            return {"score": 1.0}

        monkeypatch.setattr("tracker.services.tasks.execute.TaskLogBuffer.buffer_logs", Mock())
        monkeypatch.setattr("tracker.services.tasks.execute.create_sandbox", create_sandbox)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        benchmark_service = request.benchmark_service
        try:
            result = await process_task(
                task_state,
                request,
                benchmark_service,
                benchmark_row.id,
                task_row.task_id,
                runtime_services,
                OrgContext(id=self._test_org.id, name=self._test_org.name, storage_key=self._test_org.storage_key),
                sandbox_provider_config=sandbox_provider_config,
                sandbox_provider=cast(SandboxProvider, MockSubsetSandboxProvider([])),
                creation_semaphore=asyncio.Semaphore(1),
                control=control,
                started_by_email=benchmark_row.started_by_email,
            )
        finally:
            await benchmark_service.close()

        database_session.refresh(task_row)
        evaluation = database_session.exec(select(EvaluationResult).where(EvaluationResult.task == task_row.id)).one()
        error = database_session.exec(select(ErrorResult).where(ErrorResult.task == task_row.id)).one()
        assert result == {"task_0": {"score": 1.0}}
        create_sandbox.assert_not_called()
        assert task_row.status == TaskStatus.FINISHED
        assert task_row.eval_resume_state == {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}
        assert evaluation.instance_id is None
        assert error.error_message == "duplicate evaluation failed"

    @pytest.mark.description("A stopped eval resume task stays stopped.")
    async def test_process_task_keeps_stopped_eval_resume_task_stopped(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        bound_controls: Any,
        runtime_services: RuntimeServices,
    ) -> None:
        database_session = control_postgres_session
        request = StartBenchmarkRequest(
            benchmark_name="vcb",
            contract=contract,
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )
        benchmark_row = start_benchmark_request_to_benchmark(
            request,
            self._test_starter,
        )
        database_session.add(benchmark_row)
        database_session.commit()

        task_row = Task(
            org_id=TEST_ORG_ID,
            task_id="task_0",
            benchmark=benchmark_row.id,
            status=TaskStatus.EVALUATING,
            eval_resume_state={"artifact_prefix": "s3://bucket/run"},
        )
        database_session.add(task_row)
        database_session.commit()
        controls = bound_controls(benchmark_row, session=database_session)
        control = cast(TaskControl, controls["task_control"])
        task_state = (
            await control.read(TaskRef(org_id=TEST_ORG_ID, task_row_id=task_row.id, task_id=task_row.task_id))
        ).task

        async def _mock_resume_evaluation(
            _self: BenchmarkServiceClient,
            task_id: str,
            *_args: Any,
            eval_resume_state: dict[str, Any],
            **_kwargs: Any,
        ) -> dict[str, Any]:
            assert task_id == "task_0"
            assert eval_resume_state == {"artifact_prefix": "s3://bucket/run"}
            assert await control.transition(
                TaskMutationRequest(
                    ref=control.ref,
                    attempt=task_state.ref,
                    to_status=TaskStatus.STOPPED,
                    expected_status=TaskStatus.EVALUATING,
                )
            )
            raise RuntimeError("evaluation interrupted")

        monkeypatch.setattr("tracker.services.tasks.execute.TaskLogBuffer.buffer_logs", Mock())
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        benchmark_service = request.benchmark_service
        try:
            result = await process_task(
                task_state,
                request,
                benchmark_service,
                benchmark_row.id,
                task_row.task_id,
                runtime_services,
                OrgContext(id=self._test_org.id, name=self._test_org.name, storage_key=self._test_org.storage_key),
                sandbox_provider_config=DaytonaProviderConfig(
                    DAYTONA_API_KEY="key",
                    DAYTONA_API_URL="https://app.daytona.io/api",
                    DAYTONA_TARGET="target",
                ),
                sandbox_provider=cast(SandboxProvider, MockSubsetSandboxProvider([])),
                creation_semaphore=asyncio.Semaphore(1),
                control=control,
                started_by_email=benchmark_row.started_by_email,
            )
        finally:
            await benchmark_service.close()

        database_session.refresh(task_row)
        evaluations = database_session.exec(select(EvaluationResult).where(EvaluationResult.task == task_row.id)).all()
        assert result == {"task_0": None}
        assert task_row.status == TaskStatus.STOPPED
        assert evaluations == []

    @pytest.mark.description("A stale evaluation phase stays EVALUATING with its saved state and no external resume.")
    async def test_stale_evaluation_phase_skips_external_evaluation(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        bound_controls: Any,
        runtime_services: RuntimeServices,
    ) -> None:
        database_session = control_postgres_session
        request = StartBenchmarkRequest(
            benchmark_name="vcb",
            contract=contract,
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )
        benchmark_row = start_benchmark_request_to_benchmark(request, self._test_starter)
        database_session.add(benchmark_row)
        database_session.commit()
        task_row = Task(
            org_id=TEST_ORG_ID,
            task_id="task_0",
            benchmark=benchmark_row.id,
            status=TaskStatus.EVALUATING,
            eval_resume_state={"job_id": "stale-job"},
        )
        database_session.add(task_row)
        database_session.commit()
        prior_controls = bound_controls(benchmark_row, session=database_session)
        prior_control = cast(TaskControl, prior_controls["task_control"])
        prior_task = (
            await prior_control.read(TaskRef(org_id=TEST_ORG_ID, task_row_id=task_row.id, task_id=task_row.task_id))
        ).task
        prior_phase = await prior_control.evaluation(prior_task.ref)
        assert prior_phase.phase is not None
        controls = bound_controls(benchmark_row, session=database_session)
        control = cast(TaskControl, controls["task_control"])
        task_state = (
            await control.read(TaskRef(org_id=TEST_ORG_ID, task_row_id=task_row.id, task_id=task_row.task_id))
        ).task
        assert task_state.evaluation_phase == prior_phase.phase

        service = AsyncMock(spec=BenchmarkServiceClient)

        async def run_recovery(*_args: Any, operation: Any, **_kwargs: Any) -> Any:
            return await operation(Mock())

        service.run_with_sandbox_recovery.side_effect = run_recovery
        monkeypatch.setattr("tracker.services.tasks.execute.TaskLogBuffer.buffer_logs", Mock())

        assert await process_task(
            task_state,
            request,
            cast(BenchmarkServiceClient, service),
            benchmark_row.id,
            task_row.task_id,
            runtime_services,
            OrgContext(id=self._test_org.id, name=self._test_org.name, storage_key=self._test_org.storage_key),
            sandbox_provider_config=cast(DaytonaProviderConfig, object()),
            sandbox_provider=cast(SandboxProvider, object()),
            creation_semaphore=asyncio.Semaphore(1),
            control=control,
            started_by_email=benchmark_row.started_by_email,
        ) == {task_row.task_id: None}

        service.resume_evaluation.assert_not_awaited()
        database_session.refresh(task_row)
        assert task_row.status == TaskStatus.EVALUATING
        assert task_row.eval_resume_state == {"job_id": "stale-job"}
        assert database_session.exec(select(ErrorResult).where(ErrorResult.task == task_row.id)).all() == []

    @pytest.mark.description(
        (
            "Each attempt's benchmark-service requests carry the same attempt identity the sandbox gets as\n"
            "`ATTEMPT_ID`. A rerun gets a new one."
        )
    )
    async def test_process_task_names_its_execution_attempt_to_the_benchmark_service(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        request = StartBenchmarkRequest(
            benchmark_name="vcb",
            contract=contract,
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            properties=_RESOURCES,
        )
        benchmark_row = start_benchmark_request_to_benchmark(request, self._test_starter)
        control_postgres_session.add(benchmark_row)
        control_postgres_session.commit()
        task_row = Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id, status=TaskStatus.PENDING)
        control_postgres_session.add(task_row)
        control_postgres_session.commit()
        control = cast(TaskControl, bound_controls(benchmark_row, session=control_postgres_session)["task_control"])
        response = await control.read(
            TaskRef(org_id=task_row.org_id, task_row_id=task_row.id, task_id=task_row.task_id)
        )

        service = AsyncMock(spec=BenchmarkServiceClient)

        async def run_recovery(*_args: Any, **_kwargs: Any) -> Any:
            return {"task_0": None}

        service.run_with_sandbox_recovery.side_effect = run_recovery
        monkeypatch.setattr("tracker.services.tasks.execute.TaskLogBuffer.buffer_logs", Mock())

        await process_task(
            response.task,
            request,
            cast(BenchmarkServiceClient, service),
            benchmark_row.id,
            task_row.task_id,
            runtime_services,
            OrgContext(id=self._test_org.id, name=self._test_org.name, storage_key=self._test_org.storage_key),
            sandbox_provider_config=cast(DaytonaProviderConfig, object()),
            sandbox_provider=cast(SandboxProvider, object()),
            creation_semaphore=asyncio.Semaphore(1),
            control=control,
            started_by_email="starter@example.com",
        )

        recovery_kwargs = service.run_with_sandbox_recovery.await_args.kwargs
        assert recovery_kwargs["run_id"] == str(benchmark_row.id)
        assert recovery_kwargs["attempt_id"] == task_attempt_id(task_row.id, task_row.started_at)
        assert recovery_kwargs["email"] == "starter@example.com"

    @pytest.mark.description("Retry or resume is blocked for a saved internal destination reached from outside.")
    async def test_retry_or_resume_blocks_external_persisted_internal_destination(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        benchmark_row.custom_benchmark_service = "https://benchmarks-dev.vals.ai"
        database_session.add(benchmark_row)
        database_session.commit()
        monkeypatch.setattr(main_module, "AUTH_REQUIRED", True)

        copy = AsyncMock()
        monkeypatch.setattr(main_module.S3ObjectStore, "copy", copy)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?update_agent=true",
            json={"task_ids": [], "service_headers": {}},
        )

        copy.assert_not_awaited()
        assert response.status_code == 403
        assert response.json() == {"detail": "Custom benchmark destination is not allowed"}

    @pytest.mark.description(
        "Retry and resume send the Tracker API key as `X-Descope-Api-Key` to the hosted service and save it in the queued request."
    )
    async def test_retry_or_resume_forwards_tracker_api_key_to_benchmark_service(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        benchmark_row.arguments = benchmark_row.arguments.model_copy(
            update={
                "priority": 0,
                "sandbox_provider": "daytona",
                "sandbox_provider_secret_name": "DaytonaSecrets",
            }
        )
        database_session.add(benchmark_row)
        database_session.commit()

        observed_headers: dict[str, str] = {}

        async def verify(benchmark_service: BenchmarkServiceClient, **_kwargs: Any) -> VerifyTaskIdsResponse:
            observed_headers.update(getattr(benchmark_service, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={"task_ids": ["task_0"], "service_headers": {}},
            headers={"X-Api-Key": "tracker-api-key"},
        )

        assert response.status_code == 200
        assert observed_headers["X-Descope-Api-Key"] == "tracker-api-key"

        queued_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued_request["service_headers"]["X-Descope-Api-Key"] == "tracker-api-key"

    @pytest.mark.description("Retry and resume never send `X-Descope-Api-Key` to a custom benchmark service.")
    async def test_retry_or_resume_does_not_forward_tracker_key_to_custom_service(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        benchmark_row.custom_benchmark_service = "https://team.example"
        database_session.add(benchmark_row)
        database_session.commit()

        observed_headers: dict[str, str] = {}

        async def verify(benchmark_service: BenchmarkServiceClient, **_kwargs: Any) -> VerifyTaskIdsResponse:
            observed_headers.update(getattr(benchmark_service, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={"task_ids": ["task_0"], "service_headers": {}},
            headers={"X-Api-Key": "tracker-api-key"},
        )

        assert response.status_code == 200
        assert "X-Descope-Api-Key" not in observed_headers
        admitted_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert "X-Descope-Api-Key" not in admitted_request["service_headers"]

    @pytest.mark.description("A force stop deletes sandboxes with the provider and secret saved on the run.")
    async def test_force_stop_uses_stored_provider_secret(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        benchmark_row.arguments = benchmark_row.arguments.model_copy(
            update={"sandbox_provider": "modal", "sandbox_provider_secret_name": "ModalSecrets"}
        )
        database_session.add_all(
            [
                benchmark_row,
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="evaluating-task",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.EVALUATING,
                ),
            ]
        )
        database_session.commit()

        captured: dict[str, object] = {}

        async def _mock_force_stop_sandboxes(
            _benchmark_row: Benchmark,
            runtime: RuntimeServices,
            _org: Org,
            *,
            task_ids: list[str] | None = None,
        ) -> None:
            captured["sandbox_provider_secret_name"] = runtime.sandbox_provider_secret_name
            captured["sandbox_provider"] = runtime.sandbox_provider
            captured["task_ids"] = task_ids

        monkeypatch.setattr("main.force_stop_sandboxes", _mock_force_stop_sandboxes)

        response = client.post(
            f"/stop-benchmark/{benchmark_row.id}?force=true",
        )

        assert response.status_code == 200
        assert captured == {
            "sandbox_provider_secret_name": "ModalSecrets",
            "sandbox_provider": "modal",
            "task_ids": None,
        }

    @pytest.mark.description(
        "A blocked provider prevents a force stop or shed before changing a run or contacting its provider."
    )
    @pytest.mark.parametrize("action", ["stop", "shed"])
    def test_unsupported_force_stop_provider(
        self, action: str, example_benchmark_object: Benchmark, database_session: Session, monkeypatch: MonkeyPatch
    ) -> None:
        run = example_benchmark_object
        run.status = BenchmarkStatus.IN_PROGRESS
        run.arguments = run.arguments.model_copy(
            update={"sandbox_provider": "vals_sandbox", "sandbox_provider_secret_name": "legacy", "concurrency": 5}
        )
        database_session.add(run)
        database_session.commit()
        monkeypatch.setattr(config, "AUTH_REQUIRED", True)
        force_stop = AsyncMock()
        monkeypatch.setattr("main.force_stop_sandboxes", force_stop)

        if action == "stop":
            response = client.post(f"/stop-benchmark/{run.id}?force=true")
        else:
            response = client.post(f"/benchmarks/{run.id}/shed", json={"concurrency": 1})

        assert response.status_code == 400
        assert "contact an operator" in response.json()["detail"]
        force_stop.assert_not_awaited()
        database_session.refresh(run)
        assert run.status == BenchmarkStatus.IN_PROGRESS
        assert run.arguments.concurrency == 5

    @pytest.mark.description("Reject an invalid managed force stop without changing run state.")
    async def test_force_stop_missing_provider_secret_does_not_mutate_run(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        benchmark_row.arguments = benchmark_row.arguments.model_copy(update={"sandbox_provider_secret_name": ""})
        pending_task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_0",
            benchmark=benchmark_row.id,
            status=TaskStatus.PENDING,
        )
        database_session.add_all([benchmark_row, pending_task])
        database_session.commit()

        monkeypatch.setattr(config, "AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
        monkeypatch.setattr(config, "AWS_DEPLOYMENT_REGION", "deployment-region")
        monkeypatch.setattr(config, "AWS_DEPLOYMENT_S3_BUCKET", "deployment-bucket")
        monkeypatch.setattr(config, "AWS_DEPLOYMENT_LOG_GROUP", "deployment-log-group")
        monkeypatch.setattr(config, "AWS_DEPLOYMENT_LOG_RETENTION_DAYS", "30")
        force_stop = AsyncMock()
        monkeypatch.setattr("main.force_stop_sandboxes", force_stop)

        response = client.post(
            f"/stop-benchmark/{benchmark_row.id}?force=true",
        )

        assert response.status_code == 400
        detail = response.json()["detail"]
        assert "sandbox provider secret name" in detail
        assert "x-harness-sandbox-provider-secret-name" not in detail
        database_session.expire_all()
        stored_benchmark = database_session.get(Benchmark, benchmark_row.id)
        stored_task = database_session.get(Task, pending_task.id)
        assert stored_benchmark is not None
        assert stored_benchmark.status == BenchmarkStatus.IN_PROGRESS
        assert stored_task is not None
        assert stored_task.status == TaskStatus.PENDING
        force_stop.assert_not_awaited()

    @pytest.mark.description("Retry and resume upload the agent bundle before queueing and keep the saved contract.")
    @pytest.mark.parametrize("agent_exists", [True, False])
    @pytest.mark.parametrize("org_id", [TEST_ORG_ID, UUID("00000000-0000-0000-0000-000000000002")])
    @pytest.mark.usefixtures("verify_requested_task_ids")
    async def test_retry_or_resume_updates_agent_before_dispatch(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
        agent_exists: bool,
        org_id: UUID,
    ) -> None:
        benchmark_row = example_benchmark_object
        org = database_session.get(Org, org_id) or Org(id=org_id, name="second", storage_key="second-bucket")
        database_session.add(org)
        benchmark_row.org_id = org_id
        monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: org)
        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.commit()
        saved_contract = benchmark_row.arguments.contract.model_dump(mode="json")
        own_key = main_module.agent_bundle_key(saved_contract["name"])
        objects: dict[str, bytes] = {}
        if agent_exists:
            objects[own_key] = str(org_id).encode()

        async def alias_exists(key: str) -> bool:
            return key in objects

        exists = AsyncMock(side_effect=alias_exists)

        async def copy_bundle(source_key: str, destination_key: str) -> None:
            objects[destination_key] = objects[source_key]
            assert not mock_launcher.queued_calls
            with Session(database_session.get_bind()) as session:
                stored_benchmark = session.get(Benchmark, benchmark_row.id)
                assert stored_benchmark is not None
                assert stored_benchmark.status == BenchmarkStatus.IN_PROGRESS

        copy = AsyncMock(side_effect=copy_bundle)
        monkeypatch.setattr(main_module.S3ObjectStore, "exists", exists)
        monkeypatch.setattr(main_module.S3ObjectStore, "copy", copy)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?update_agent=true",
            json={"task_ids": ["task_0"]},
        )

        exists.assert_awaited_once_with(main_module.agent_bundle_key(saved_contract["name"]))
        if not agent_exists:
            assert response.status_code == 404
            assert "Push the agent" in response.json()["detail"]
            copy.assert_not_awaited()
            assert not mock_launcher.queued_calls
            database_session.refresh(benchmark_row)
            assert benchmark_row.status == BenchmarkStatus.STOPPED
            return

        assert response.status_code == 200
        copy.assert_awaited_once_with(
            main_module.agent_bundle_key(saved_contract["name"]),
            main_module.benchmark_agent_bundle_key(str(benchmark_row.id), saved_contract["name"]),
        )
        frozen_key = main_module.benchmark_agent_bundle_key(str(benchmark_row.id), saved_contract["name"])
        assert objects[frozen_key] == str(org_id).encode()
        admitted_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert admitted_request["contract"] == saved_contract

    @pytest.mark.description(
        (
            "An in-progress run keeps its bundle, because its running tasks would otherwise mix agents.\n"
            "\n"
            "Test cases:\n"
            "- A plain resume only updates stored arguments.\n"
            "- A concurrency change only updates the running dispatch.\n"
            "- A retry of failed tasks would admit a dispatch beside the running one."
        )
    )
    @pytest.mark.parametrize("query", ["", "&concurrency=3", "&retry=true"])
    async def test_retry_or_resume_rejects_agent_update_on_an_in_progress_run(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
        query: str,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add_all(
            [
                benchmark_row,
                Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id, status=TaskStatus.ERROR),
            ]
        )
        database_session.commit()
        copy = AsyncMock()
        monkeypatch.setattr(
            BenchmarkServiceClient,
            "verify_task_ids",
            AsyncMock(return_value=VerifyTaskIdsResponse(task_ids=["task_0"])),
        )
        monkeypatch.setattr(main_module.S3ObjectStore, "exists", AsyncMock(return_value=True))
        monkeypatch.setattr(main_module.S3ObjectStore, "copy", copy)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?update_agent=true{query}",
            json={},
        )

        assert response.status_code == 409, response.text
        assert "stopping the run first" in response.json()["detail"]
        copy.assert_not_awaited()
        assert not mock_launcher.queued_calls
        database_session.refresh(benchmark_row)
        assert benchmark_row.status == BenchmarkStatus.IN_PROGRESS
        assert benchmark_row.arguments.concurrency == 5

    @pytest.mark.description("A recovery rejected at admission leaves the run's agent bundle unchanged.")
    async def test_retry_or_resume_keeps_agent_when_a_concurrent_stop_rejects_recovery(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.commit()

        async def stop_during_verification(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            with Session(database_session.get_bind()) as session:
                stored_benchmark = session.get(Benchmark, benchmark_row.id)
                assert stored_benchmark is not None
                stored_benchmark.status = BenchmarkStatus.STOPPING
                session.add(stored_benchmark)
                session.commit()
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        copy = AsyncMock()
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", stop_during_verification)
        monkeypatch.setattr(main_module.S3ObjectStore, "exists", AsyncMock(return_value=True))
        monkeypatch.setattr(main_module.S3ObjectStore, "copy", copy)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?update_agent=true",
            json={"task_ids": ["task_0"]},
        )

        assert response.status_code == 400, response.text
        assert "stopping" in response.json()["detail"]
        copy.assert_not_awaited()
        assert not mock_launcher.queued_calls

    @pytest.mark.description(
        "A failed bundle copy after admission fails the dispatch instead of running the old agent."
    )
    @pytest.mark.usefixtures("verify_requested_task_ids")
    async def test_retry_or_resume_fails_the_admitted_dispatch_when_agent_refresh_fails(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.commit()
        monkeypatch.setattr(main_module.S3ObjectStore, "exists", AsyncMock(return_value=True))
        monkeypatch.setattr(main_module.S3ObjectStore, "copy", AsyncMock(side_effect=S3Error("copy failed")))

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?update_agent=true",
            json={"task_ids": ["task_0"]},
        )

        assert response.status_code == 503, response.text
        assert "use Retry" in response.json()["detail"]["message"]
        assert not mock_launcher.queued_calls
        database_session.expire_all()
        dispatch = database_session.exec(
            select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == benchmark_row.id)
        ).one()
        assert dispatch.status == ExecutorDispatchStatus.FAILED
        stored_benchmark = database_session.get(Benchmark, benchmark_row.id)
        assert stored_benchmark is not None
        assert stored_benchmark.status == BenchmarkStatus.ERROR

    @pytest.mark.description(
        (
            "Resume secrets should update the contract used by resumed tasks.\n"
            "\n"
            "Test cases:\n"
            "- Existing env var mappings are replaced by resume overrides.\n"
            "- New env var mappings are added to the stored contract before enqueue."
        )
    )
    async def test_retry_or_resume_applies_secrets_to_stored_contract(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        benchmark_row.arguments.contract.secrets = {
            "ANTHROPIC_API_KEY": "old-secret",
            "OPENAI_API_KEY": "openai-secret",
        }
        database_session.add(benchmark_row)
        database_session.add(
            Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id, status=TaskStatus.STOPPED)
        )
        database_session.commit()

        monkeypatch.setattr(
            BenchmarkServiceClient,
            "verify_task_ids",
            AsyncMock(return_value=VerifyTaskIdsResponse(task_ids=["task_0"])),
        )

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={
                "task_ids": [],
                "service_headers": {},
                "secrets": {
                    "ANTHROPIC_API_KEY": "new-secret",
                    "GEMINI_API_KEY": "gemini-secret",
                },
            },
        )

        assert response.status_code == 200

        admitted_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert admitted_request["contract"]["secrets"] == {
            "ANTHROPIC_API_KEY": "new-secret",
            "OPENAI_API_KEY": "openai-secret",
            "GEMINI_API_KEY": "gemini-secret",
        }
        database_session.refresh(benchmark_row)
        assert benchmark_row.arguments.contract.secrets == admitted_request["contract"]["secrets"]

    @pytest.mark.description(
        "Retry and resume use the retagged project's key and keep managed attempts bound to the verified primary model."
    )
    @pytest.mark.parametrize(
        ("saved_gateway", "recovery"),
        [
            ("none", "agent"),
            ("none", "running-no-tasks"),
            ("unmanaged", "agent"),
            ("unmanaged", "running-no-tasks"),
            ("managed", "agent"),
            ("managed", "checkpoint"),
            ("managed-disabled", "agent"),
        ],
    )
    @pytest.mark.parametrize("retry", [True, False], ids=["retry", "resume"])
    async def test_recovery_rebinds_project_gateway_key_after_retag(
        self,
        saved_gateway: str,
        recovery: str,
        retry: bool,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
        project_service: MockProjectRoutes,
    ) -> None:
        monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
        active_without_tasks = recovery == "running-no-tasks"
        model = "provider/model"
        gateway_url = "https://gateway.test"
        gateway_token = "mgwk_retagged"
        prefix = tenant_secret_prefix(TEST_ORG_ID) + PROJECT_SERVICE_GATEWAY_SECRET_PREFIX
        original_minter, current_minter = uuid4(), uuid4()
        original_ref, current_ref = f"{prefix}{original_minter}", f"{prefix}{current_minter}"
        managed = saved_gateway == "managed"
        policy = Mock(return_value=PolicyResolution(enabled=managed, quota_members=()))
        org = database_session.get(Org, TEST_ORG_ID)
        assert org is not None
        org.name = "vals.ai"
        benchmark = example_benchmark_object
        benchmark.status = BenchmarkStatus.IN_PROGRESS if active_without_tasks else BenchmarkStatus.STOPPED
        saved_secrets = {"EXISTING_API_KEY": "existing-secret"}
        if saved_gateway != "none":
            benchmark.arguments.selected_project_gateway_secret_ref = original_ref
            saved_secrets.update(MODEL_GATEWAY_URL=original_ref, MODEL_GATEWAY_API_KEY=original_ref)
        if managed or saved_gateway == "managed-disabled":
            monkeypatch.setattr(budget_client, "lookup_policy", policy)
            monkeypatch.setattr(budget_client, "budget_configured", lambda: True)
            monkeypatch.setattr(budget_client, "TRUSTED_GATEWAY_URL", gateway_url)
            monkeypatch.setattr(budget_client, "GATEWAY_SOURCE", "dev")
            benchmark.arguments.contract.model = model
            benchmark.arguments.contract.inference_settings_attested = True
            benchmark.model_budget_binding = ModelBudgetBinding(
                model_key=model,
                workload_key="saved-workload",
                gateway_source="dev",
                gateway_minter_id=original_minter,
                managed=True,
            )
        benchmark.arguments.contract.secrets = saved_secrets
        original_project = Project(org_id=org.id, handle="original", name="Original", spend_type=SpendType.INTERNAL)
        current_project = Project(org_id=org.id, handle="retagged", name="Retagged", spend_type=SpendType.INTERNAL)
        project_service.seed(original_project, current_project)
        database_session.add_all([org, benchmark])
        database_session.flush()
        if not active_without_tasks:
            database_session.add(
                Task(
                    org_id=org.id,
                    benchmark=benchmark.id,
                    task_id="task_0",
                    status=TaskStatus.STOPPED,
                    eval_resume_state={"job_id": "saved-checkpoint"} if recovery == "checkpoint" else None,
                )
            )
        database_session.add_all(
            [
                RunProject(benchmark_id=benchmark.id, project_id=original_project.id),
                RunProject(benchmark_id=benchmark.id, project_id=current_project.id),
            ]
        )
        database_session.commit()
        admission_locks: list[ExecutorAdmission] = []
        lock_admission = main_module.lock_executor_admission

        def record_lock(session: Session) -> ExecutorAdmission:
            admission_locks.append(lock_admission(session))
            return admission_locks[-1]

        def collect_key(_bind: object, project: Project, _org: Org, _store: object) -> dict[str, str]:
            assert admission_locks == [], "collected the Gateway key under the admission lock"
            ref = current_ref if project.id == current_project.id else original_ref

            return {"MODEL_GATEWAY_URL": ref, "MODEL_GATEWAY_API_KEY": ref}

        monkeypatch.setattr(main_module, "prepare_project_gateway_key", collect_key)
        monkeypatch.setattr(main_module, "lock_executor_admission", record_lock)
        store = Mock(
            get=AsyncMock(return_value={"MODEL_GATEWAY_URL": gateway_url, "MODEL_GATEWAY_API_KEY": gateway_token})
        )
        monkeypatch.setattr(main_module, "secret_store", Mock(return_value=store))
        registry_response = GatewayRegistry.model_validate(
            {
                "models": {
                    model: {
                        "provider_name": "provider",
                        "full_key": model,
                        "properties": {},
                        "metadata": {"deprecated": False},
                    }
                }
            }
        )

        async def read_registry(url: str, token: str, *, fresh: bool = False) -> GatewayRegistry | None:
            assert admission_locks == [], "verified the Gateway model under the admission lock"
            if saved_gateway == "managed" and (url, token, fresh) == (gateway_url, gateway_token, True):
                return registry_response

            return None

        monkeypatch.setattr("tracker.services.gateway.tokens.gateway_registry", read_registry)
        monkeypatch.setattr(
            BenchmarkServiceClient,
            "verify_task_ids",
            AsyncMock(return_value=VerifyTaskIdsResponse(task_ids=["task_0"])),
        )
        if recovery == "checkpoint":
            monkeypatch.setattr(
                main_module.SchedulerRepository, "try_task_evaluation_transaction_lock", lambda *_: True
            )

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark.id}?retry={str(retry).lower()}",
            json={
                "secrets": {
                    "MODEL_GATEWAY_URL": "other-tenant/foreign-url",
                    "MODEL_GATEWAY_API_KEY": "other-tenant/foreign-key",
                    **({} if managed else {"EXISTING_API_KEY": "rotated-secret"}),
                }
            }
            if retry
            else {},
        )

        assert response.status_code == 200, response.text
        expected_secrets = saved_secrets | ({"EXISTING_API_KEY": "rotated-secret"} if retry and not managed else {})
        rebound = saved_gateway != "none" and not active_without_tasks
        if rebound:
            expected_secrets |= {"MODEL_GATEWAY_URL": current_ref, "MODEL_GATEWAY_API_KEY": current_ref}
        database_session.expire_all()
        stored = database_session.get(Benchmark, benchmark.id)
        assert stored is not None
        assert stored.arguments.contract.secrets == expected_secrets
        assert stored.arguments.selected_project_gateway_secret_ref == expected_secrets.get("MODEL_GATEWAY_API_KEY")
        if active_without_tasks:
            assert mock_launcher.queued_calls == []
        else:
            queued_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
            assert queued_request["contract"]["secrets"] == expected_secrets
            if recovery == "checkpoint":
                stored_task = database_session.exec(select(Task).where(Task.benchmark == benchmark.id)).one()
                assert stored_task.status == TaskStatus.EVALUATING
                assert stored.model_budget_binding is not None
                assert stored.model_budget_binding.gateway_minter_id is None
            if managed and recovery == "agent":
                dispatch_id = UUID(mock_launcher.queued_calls[0]["executor_dispatch_id"])
                dispatch = database_session.get(ExecutorDispatch, dispatch_id)
                assert dispatch is not None and dispatch.model_budget_scope is not None
                expected_binding = ModelBudgetBinding(
                    model_key=model,
                    workload_key="saved-workload",
                    gateway_source="dev",
                    gateway_minter_id=current_minter,
                    managed=True,
                )
                assert stored.model_budget_binding == dispatch.model_budget_scope.binding == expected_binding
                stored_task = database_session.exec(select(Task).where(Task.benchmark == benchmark.id)).one()
                assert stored_task.model_budget_dispatch_id == dispatch_id

    @pytest.mark.description(
        "Recovery refuses with 409 when a retag commits after it collected the key and before it locks the run."
    )
    async def test_recovery_refuses_retag_committed_after_key_collection(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
        project_service: MockProjectRoutes,
    ) -> None:
        monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
        org = database_session.get(Org, TEST_ORG_ID)
        assert org is not None
        org.name = "vals.ai"
        benchmark = example_benchmark_object
        benchmark.status = BenchmarkStatus.STOPPED
        prefix = tenant_secret_prefix(TEST_ORG_ID) + PROJECT_SERVICE_GATEWAY_SECRET_PREFIX
        original_ref = f"{prefix}{uuid4()}"
        benchmark.arguments.contract.secrets = {
            "MODEL_GATEWAY_URL": original_ref,
            "MODEL_GATEWAY_API_KEY": original_ref,
        }
        benchmark.arguments.selected_project_gateway_secret_ref = original_ref
        first = Project(org_id=org.id, handle="first", name="First", spend_type=SpendType.INTERNAL)
        second = Project(org_id=org.id, handle="second", name="Second", spend_type=SpendType.INTERNAL)
        project_service.seed(first, second)
        database_session.add_all([org, benchmark])
        database_session.flush()
        database_session.add(RunProject(benchmark_id=benchmark.id, project_id=first.id))
        task = Task(org_id=org.id, benchmark=benchmark.id, task_id="task_0", status=TaskStatus.STOPPED)
        database_session.add(task)
        database_session.commit()
        database_session.refresh(task)
        task_row_id, started_at = task.id, task.started_at
        new_ref = f"{prefix}{uuid4()}"
        prepare = Mock(return_value={"MODEL_GATEWAY_URL": new_ref, "MODEL_GATEWAY_API_KEY": new_ref})
        lock_admission = main_module.lock_executor_admission
        run_id = benchmark.id

        def retag_before_lock(session: Session) -> ExecutorAdmission:
            response = client.post(f"/benchmarks/{run_id}/project", json={"project": second.handle})
            assert response.status_code == 200, response.text

            return lock_admission(session)

        monkeypatch.setitem(app.dependency_overrides, main_module.get_current_starter, lambda: RequestIdentity(org=org))
        monkeypatch.setattr(main_module, "prepare_project_gateway_key", prepare)
        monkeypatch.setattr(main_module, "lock_executor_admission", retag_before_lock)
        monkeypatch.setattr("tracker.aws.s3.S3ObjectStore.delete", AsyncMock())
        monkeypatch.setattr(
            BenchmarkServiceClient,
            "verify_task_ids",
            AsyncMock(return_value=VerifyTaskIdsResponse(task_ids=["task_0"])),
        )

        response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}?retry=true")

        assert response.status_code == 409, response.text
        assert response.json()["detail"] == "Run changed project during recovery; retry the request."
        database_session.expire_all()
        stored = database_session.get(Benchmark, benchmark.id)
        assert stored is not None
        assert stored.status == BenchmarkStatus.STOPPED
        assert stored.arguments.contract.secrets["MODEL_GATEWAY_API_KEY"] == original_ref
        assert stored.arguments.selected_project_gateway_secret_ref == original_ref
        stored_task = database_session.get(Task, task_row_id)
        assert stored_task is not None
        assert (stored_task.status, stored_task.started_at) == (TaskStatus.STOPPED, started_at)
        assert [call.args[1].id for call in prepare.call_args_list] == [first.id]
        assert mock_launcher.queued_calls == []

    @pytest.mark.description(
        "Resizing a running retagged run keeps its saved Gateway key and never collects the new project's key."
    )
    async def test_running_resize_after_retag_keeps_gateway_key(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
        project_service: MockProjectRoutes,
    ) -> None:
        monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", "automatic")
        org = database_session.get(Org, TEST_ORG_ID)
        assert org is not None
        org.name = "vals.ai"
        benchmark = example_benchmark_object
        benchmark.status = BenchmarkStatus.IN_PROGRESS
        original_ref = f"{tenant_secret_prefix(TEST_ORG_ID)}{PROJECT_SERVICE_GATEWAY_SECRET_PREFIX}{uuid4()}"
        benchmark.arguments.contract.secrets = {
            "MODEL_GATEWAY_URL": original_ref,
            "MODEL_GATEWAY_API_KEY": original_ref,
        }
        benchmark.arguments.selected_project_gateway_secret_ref = original_ref
        project = Project(org_id=org.id, handle="retagged", name="Retagged", spend_type=SpendType.INTERNAL)
        project_service.seed(project)
        database_session.add_all([org, benchmark])
        database_session.flush()
        database_session.add(RunProject(benchmark_id=benchmark.id, project_id=project.id))
        database_session.commit()
        monkeypatch.setattr(
            main_module,
            "prepare_project_gateway_key",
            Mock(side_effect=AssertionError("collected a Gateway key for a resize")),
        )

        response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}?concurrency=3")

        assert response.status_code == 200, response.text
        database_session.expire_all()
        stored = database_session.get(Benchmark, benchmark.id)
        assert stored is not None
        assert stored.arguments.concurrency == 3
        assert stored.arguments.selected_project_gateway_secret_ref == original_ref
        assert mock_launcher.queued_calls == []

    @pytest.mark.description(
        "Recovery and regrade withhold current and former default credentials from custom services."
    )
    @pytest.mark.parametrize("action", ["retry", "resume", "regrade"])
    def test_default_provider_cannot_move_to_a_custom_service(
        self,
        action: str,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        run = example_benchmark_object
        url = "https://8.8.8.8"
        monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER", "daytona")
        monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER_SECRET_NAME", run.arguments.sandbox_provider_secret_name)
        if action == "regrade":
            run.custom_benchmark_service = url
            run.status = BenchmarkStatus.FINISHED
            run.arguments.uses_default_sandbox_provider = True
            monkeypatch.setattr(config, "DEFAULT_SANDBOX_PROVIDER_SECRET_NAME", "rotated")
        if action == "retry":
            run.status = BenchmarkStatus.STOPPED
        task = Task(
            org_id=TEST_ORG_ID, task_id="task", benchmark=run.id, status=TaskStatus.FINISHED, eval_resume_state={"a": 1}
        )
        database_session.add_all([run, task])
        database_session.commit()

        response = (
            client.post(f"/regrade-benchmark/{run.id}", json={"dataset": "new"})
            if action == "regrade"
            else client.post(
                f"/retry-or-resume-benchmark/{run.id}", params={"retry": action == "retry"}, json={"benchmark_url": url}
            )
        )

        assert response.status_code == 400, response.text
        assert "connect your own secret" in response.json()["detail"]
        database_session.refresh(run)
        assert run.custom_benchmark_service == (url if action == "regrade" else None)
        assert mock_launcher.queued_calls == []

    @pytest.mark.description(
        (
            "A retry URL override should be validated, normalized, and persisted.\n"
            "\n"
            "Test cases:\n"
            "- Invalid overrides fail before task state changes.\n"
            "- Task verification uses the normalized replacement benchmark URL.\n"
            "- The queued request and stored run retain the replacement URL.\n"
            "- An active resume stores a URL override without queueing duplicate work.\n"
            "- Secret overrides on an active resume are rejected. Retry=true is required.\n"
            "- An active retry with no retryable tasks still stores all request overrides."
        )
    )
    async def test_retry_or_resume_replaces_benchmark_url(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        benchmark_row.custom_benchmark_service = "https://old.example"
        benchmark_row.arguments.contract.secrets = {"EXISTING_API_KEY": "existing-secret"}
        task_row = Task(
            org_id=TEST_ORG_ID,
            task_id="task_0",
            benchmark=benchmark_row.id,
            status=TaskStatus.STOPPED,
        )
        database_session.add_all([benchmark_row, task_row])
        database_session.commit()
        verified_urls: list[str] = []
        verified_headers: list[dict[str, str]] = []
        original_create_benchmark_service_client = create_benchmark_service_client

        def _create_benchmark_service_client(
            url: str,
            service_headers: dict[str, str] | None = None,
            dataset_version: object | None = None,
            sandbox_provider: str | None = None,
            *,
            pin_public_ips: bool = False,
        ) -> BenchmarkServiceClient:
            verified_urls.append(url)
            assert dataset_version is None
            return original_create_benchmark_service_client(
                url,
                service_headers,
                sandbox_provider=sandbox_provider,
                pin_public_ips=pin_public_ips,
            )

        async def _verify_task_ids(
            benchmark_service: BenchmarkServiceClient,
            *,
            task_ids: list[str],
            slice_str: str | None,
            dataset: str | None,
        ) -> VerifyTaskIdsResponse:
            verified_headers.append(dict(getattr(benchmark_service, "_headers")))

            return VerifyTaskIdsResponse(task_ids=task_ids)

        monkeypatch.setattr(main_module, "create_benchmark_service_client", _create_benchmark_service_client)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_task_ids)

        invalid_response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={
                "task_ids": [],
                "service_headers": {},
                "benchmark_url": "",
            },
        )

        assert invalid_response.status_code == 400
        assert invalid_response.json() == {"detail": "Invalid benchmark service URL"}
        assert mock_launcher.queued_calls == []
        database_session.refresh(benchmark_row)
        database_session.refresh(task_row)
        assert benchmark_row.custom_benchmark_service == "https://old.example"
        assert task_row.status == TaskStatus.STOPPED

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={
                "task_ids": [],
                "service_headers": {},
                "benchmark_url": "https://new.example/",
            },
            headers={"X-Api-Key": "tracker-api-key"},
        )

        assert response.status_code == 200
        assert verified_urls == ["https://new.example"]
        assert "X-Descope-Api-Key" not in verified_headers[0]
        assert verified_headers[0]["X-Vals-Sandbox-Provider"] == benchmark_row.arguments.sandbox_provider

        queued_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued_request["custom_benchmark_service"] == "https://new.example"
        assert "X-Descope-Api-Key" not in queued_request["service_headers"]

        database_session.refresh(benchmark_row)
        assert benchmark_row.custom_benchmark_service == "https://new.example"

        active_response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={
                "task_ids": [],
                "service_headers": {},
                "benchmark_url": "https://active.example/",
            },
        )

        assert active_response.status_code == 200
        assert len(mock_launcher.queued_calls) == 1
        database_session.refresh(benchmark_row)
        assert benchmark_row.custom_benchmark_service == "https://active.example"
        assert benchmark_row.arguments.contract.secrets == {"EXISTING_API_KEY": "existing-secret"}

        active_secret_response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={
                "task_ids": [],
                "service_headers": {},
                "secrets": {"ACTIVE_API_KEY": "active-secret"},
            },
        )

        assert active_secret_response.status_code == 409
        database_session.refresh(benchmark_row)
        assert benchmark_row.arguments.contract.secrets == {"EXISTING_API_KEY": "existing-secret"}

        active_retry_response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true&concurrency=10",
            json={
                "task_ids": [],
                "service_headers": {},
                "secrets": {"ACTIVE_API_KEY": "active-retry-secret"},
                "benchmark_url": "https://active-retry.example/",
            },
        )

        assert active_retry_response.status_code == 200
        assert len(mock_launcher.queued_calls) == 1
        database_session.refresh(benchmark_row)
        assert benchmark_row.custom_benchmark_service == "https://active-retry.example"
        assert benchmark_row.arguments.concurrency == 10
        assert benchmark_row.arguments.contract.secrets == {
            "EXISTING_API_KEY": "existing-secret",
            "ACTIVE_API_KEY": "active-retry-secret",
        }

    @pytest.mark.description("The secret merge on retry or resume keeps a concurrent concurrency update.")
    async def test_retry_or_resume_secret_merge_preserves_concurrent_concurrency_update(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        benchmark_row.arguments.contract.secrets = {"ANTHROPIC_API_KEY": "old-secret"}
        database_session.add(benchmark_row)
        database_session.commit()

        async def concurrent_verify(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            with Session(bind=database_session.get_bind()) as control_session:
                persisted = control_session.get(Benchmark, benchmark_row.id)
                assert persisted is not None
                persisted.arguments = persisted.arguments.model_copy(update={"concurrency": 9})
                control_session.add(persisted)
                control_session.commit()
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", concurrent_verify)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={
                "task_ids": ["task_0"],
                "service_headers": {},
                "secrets": {"ANTHROPIC_API_KEY": "new-secret"},
            },
        )

        assert response.status_code == 200
        admitted_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert admitted_request["concurrency"] == 9
        assert admitted_request["contract"]["secrets"] == {"ANTHROPIC_API_KEY": "new-secret"}

        database_session.expire_all()
        persisted = database_session.get(Benchmark, benchmark_row.id)
        assert persisted is not None
        assert persisted.arguments.concurrency == 9
        assert persisted.arguments.contract.secrets == {"ANTHROPIC_API_KEY": "new-secret"}

    @pytest.mark.description(
        "A running retry with no retryable tasks preserves final scoring authority while saving request overrides."
    )
    async def test_running_retry_noops_without_error_tasks(
        self,
        example_benchmark_postgres_object: Benchmark,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
        bound_controls: Any,
    ) -> None:
        database_session = control_postgres_session
        _bind_tracker_api(database_session, monkeypatch, mock_launcher)
        benchmark_row = example_benchmark_postgres_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        benchmark_row.arguments = benchmark_row.arguments.model_copy(update={"concurrency": 1})
        database_session.add(benchmark_row)
        database_session.flush()
        task = Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id, status=TaskStatus.FINISHED)
        database_session.add(task)
        database_session.flush()
        database_session.add(
            EvaluationResult(
                org_id=TEST_ORG_ID,
                task=task.id,
                instance_id=f"scored-{task.id}",
                result={"score": 1.0},
            )
        )
        database_session.commit()

        controls = bound_controls(benchmark_row, session=database_session)
        run_control = controls["run_control"]
        decision = await run_control.prepare_finalization()
        assert decision.kind == "score"
        inputs = decision.inputs
        assert inputs is not None

        database_session.refresh(benchmark_row)
        phase_owner = benchmark_row.publication_phase_dispatch_id
        assert phase_owner is not None
        assert benchmark_row.publication_phase_token == inputs.phase.token
        assert benchmark_row.publication_phase_fingerprint == inputs.fingerprint

        async def unexpected_launch(_dispatch: ExecutorDispatch) -> None:
            raise AssertionError("running retry without error tasks should not launch work")

        monkeypatch.setattr("main.launch_dispatch", unexpected_launch)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true&concurrency=3",
            json={"secrets": {"MODEL_API_KEY": "rotated-secret"}},
        )

        assert response.status_code == 200
        assert response.json() == {"status": "success"}
        assert mock_launcher.queued_calls == []

        database_session.expire_all()
        persisted = database_session.get(Benchmark, benchmark_row.id)
        assert persisted is not None
        assert persisted.status == BenchmarkStatus.IN_PROGRESS
        assert persisted.publication_phase_dispatch_id == phase_owner
        assert persisted.publication_phase_token == inputs.phase.token
        assert persisted.publication_phase_fingerprint == inputs.fingerprint
        assert persisted.arguments.concurrency == 3
        assert persisted.arguments.contract.secrets == {"MODEL_API_KEY": "rotated-secret"}

        claim = await run_control.commit_final_score(inputs.phase, inputs.fingerprint, 1.0, {})
        assert claim.committed
        assert claim.status == BenchmarkStatus.FINISHED

        for effect in ("upload_before", "upload_after", "callback_before", "callback_after"):
            assert (await run_control.publish_final_view(inputs.phase, effect)).allowed

        finished = await run_control.client.call(
            "finish_dispatch",
            FinishDispatchRequest(ref=run_control.ref, succeeded=True),
            FinishDispatchResponse,
        )
        assert finished.finished

        database_session.expire_all()
        persisted = database_session.get(Benchmark, benchmark_row.id)
        assert persisted is not None
        assert persisted.status == BenchmarkStatus.FINISHED
        assert persisted.final_evaluation is not None
        assert persisted.final_evaluation.final_score == 1.0
        assert persisted.publication_status == "CALLBACK_COMPLETED"
        assert persisted.error_message is None

    @pytest.mark.description(
        "A `lambda_function` override sent to a running run is saved even when recovery starts no new dispatch."
    )
    @pytest.mark.parametrize("query", ["", "?concurrency=8", "?retry=true"])
    async def test_running_no_dispatch_recovery_persists_lambda_override(
        self,
        query: str,
        example_benchmark_object: Benchmark,
        database_session: Session,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.add(
            Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id, status=TaskStatus.PENDING)
        )
        database_session.commit()

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}{query}",
            json={"lambda_function": "vals-format-lambda"},
        )

        assert response.status_code == 200
        assert response.json() == {"status": "success"}
        assert mock_launcher.queued_calls == []
        database_session.expire_all()
        persisted = database_session.get(Benchmark, benchmark_row.id)
        assert persisted is not None
        assert persisted.arguments.lambda_function == "vals-format-lambda"

    @pytest.mark.description(
        "A `lambda_function` override that fails the Lambda preflight returns 400 and is not saved on the run."
    )
    @pytest.mark.parametrize("query", ["", "?concurrency=8", "?retry=true"])
    async def test_running_no_dispatch_recovery_rejects_missing_lambda(
        self,
        query: str,
        example_benchmark_object: Benchmark,
        database_session: Session,
        mock_launcher: MockLauncher,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.add(
            Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id, status=TaskStatus.PENDING)
        )
        database_session.commit()
        monkeypatch.setattr("main.dry_run_lambda", AsyncMock(side_effect=LambdaError("function not found")))

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}{query}",
            json={"lambda_function": "missing-lambda"},
        )

        assert response.status_code == 400
        assert response.json() == {"detail": "Lambda error: function not found"}
        assert mock_launcher.queued_calls == []
        database_session.expire_all()
        persisted = database_session.get(Benchmark, benchmark_row.id)
        assert persisted is not None
        assert persisted.arguments.lambda_function is None

    @pytest.mark.description("Resuming a direct running run does nothing.")
    async def test_direct_running_resume_noops(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.add(
            Task(org_id=TEST_ORG_ID, task_id="task_error", benchmark=benchmark_row.id, status=TaskStatus.ERROR)
        )
        database_session.commit()

        async def _unexpected_verify_task_ids(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            raise AssertionError("running resume should not verify retry tasks")

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _unexpected_verify_task_ids)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
        )

        assert response.status_code == 200
        assert response.json() == {"status": "success"}
        assert mock_launcher.queued_calls == []

        task_row = database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).one()
        assert task_row.status == TaskStatus.ERROR

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={"secrets": {"MODEL_API_KEY": "rotated-secret"}},
        )

        assert response.status_code == 409
        assert response.json()["detail"] == "Secret overrides require retry=true while a run is in progress."

    @pytest.mark.description("Resuming a queued running run dispatches a safe scheduler context.")
    @pytest.mark.parametrize(
        ("task_specs", "expected_status", "expected_task_ids", "unaccepted_grant"),
        [
            pytest.param(
                [
                    ("pending", TaskStatus.PENDING, None, 1),
                    ("building", TaskStatus.BUILDING, None, 2),
                    ("resumable-evaluation", TaskStatus.EVALUATING, {"job_id": "evaluation-job"}, 3),
                    ("finished", TaskStatus.FINISHED, None, 4),
                ],
                200,
                ["pending", "building", "resumable-evaluation"],
                False,
                id="recoverable",
            ),
            pytest.param(
                [("building", TaskStatus.BUILDING, None, 1)],
                200,
                ["building"],
                True,
                id="unaccepted-grant",
            ),
            pytest.param(
                [
                    ("in-progress", TaskStatus.IN_PROGRESS, None, 1),
                    ("unresumable-evaluation", TaskStatus.EVALUATING, None, 2),
                ],
                409,
                None,
                False,
                id="unsafe-active",
            ),
            pytest.param(
                [
                    ("finished", TaskStatus.FINISHED, None, 1),
                    ("error", TaskStatus.ERROR, None, 2),
                ],
                200,
                [],
                False,
                id="finalization-only",
            ),
        ],
    )
    async def test_queued_running_resume_dispatches_safe_scheduler_context(
        self,
        example_benchmark_postgres_object: Benchmark,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
        task_specs: list[tuple[str, TaskStatus, dict[str, str] | None, int]],
        expected_status: int,
        expected_task_ids: list[str] | None,
        unaccepted_grant: bool,
    ) -> None:
        database_session = control_postgres_session
        _bind_tracker_api(database_session, monkeypatch, mock_launcher)
        benchmark_row = example_benchmark_postgres_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        benchmark_row.arguments = benchmark_row.arguments.model_copy(
            update={"queue_pool_id": reserved_queue_pool_id(queue_pool_id("pool-recovery"))}
        )
        task_rows = [
            Task(
                id=UUID(int=task_index),
                org_id=TEST_ORG_ID,
                task_id=task_id,
                benchmark=benchmark_row.id,
                status=status,
                eval_resume_state=eval_resume_state,
                started_at=_created_at(start_day),
            )
            for task_index, (task_id, status, eval_resume_state, start_day) in enumerate(task_specs, start=1)
        ]
        database_session.add(benchmark_row)
        database_session.add_all(task_rows)
        if unaccepted_grant:
            task = task_rows[0]
            database_session.flush()
            database_session.add(
                SandboxBuildReservation(
                    task_row_id=task.id,
                    attempt_started_at=task.started_at,
                    pool_id=str(benchmark_row.arguments.queue_pool_id),
                    target_id="target",
                    sandbox_class="sysbox",
                    requested_vcpu=1,
                    requested_memory=1,
                    requested_disk=1,
                    requested_gpu=0,
                )
            )
        database_session.commit()
        database_session.expire_all()
        original_states = {
            task_row.task_id: (task_row.status, task_row.started_at)
            for task_row in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        }

        def _unexpected_reset(*_args: Any, **_kwargs: Any) -> list[str]:
            raise AssertionError("queued recovery should not reset task attempts")

        monkeypatch.setattr("main.reset_to_in_progress_status", _unexpected_reset)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
            json={"task_ids": ["finished"]},
        )

        assert response.status_code == expected_status
        if expected_task_ids is None:
            assert response.json() == {
                "detail": "Run has active tasks that cannot be resumed safely; stop the run before resuming"
            }
            assert mock_launcher.queued_calls == []
        else:
            assert response.json() == {"status": "success"}
            assert mock_launcher.queued_calls[0]["execution_context_json"]["verified_task_ids"] == expected_task_ids

        database_session.expire_all()
        persisted_tasks = database_session.exec(
            select(Task).where(Task.benchmark == benchmark_row.id).order_by(col(Task.started_at), col(Task.id))
        ).all()
        persisted_states = {task_row.task_id: (task_row.status, task_row.started_at) for task_row in persisted_tasks}
        if expected_status == 409:
            assert persisted_states == original_states
        else:
            dispatch = database_session.exec(
                select(ExecutorDispatch)
                .where(ExecutorDispatch.benchmark_id == benchmark_row.id)
                .order_by(col(ExecutorDispatch.created_at).desc())
            ).first()
            assert dispatch is not None
            for task_row in persisted_tasks:
                if task_row.status == TaskStatus.EVALUATING and task_row.eval_resume_state is not None:
                    assert task_row.started_at == dispatch.created_at
                elif unaccepted_grant:
                    old_started_at = original_states[task_row.task_id][1]
                    assert task_row.status == TaskStatus.PENDING
                    assert task_row.started_at > old_started_at
                    prior_grant = database_session.get(SandboxBuildReservation, (task_row.id, old_started_at))
                    assert prior_grant is not None and prior_grant.released_at is not None
                else:
                    assert persisted_states[task_row.task_id] == original_states[task_row.task_id]

    @pytest.mark.description("Resuming a queued running run rejects an unmarked legacy pool.")
    async def test_queued_running_resume_rejects_unmarked_legacy_pool(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark = example_benchmark_object
        benchmark.status = BenchmarkStatus.IN_PROGRESS
        benchmark.arguments = benchmark.arguments.model_copy(update={"queue_pool_id": "pool-recovery"})
        task = Task(org_id=TEST_ORG_ID, task_id="pending", benchmark=benchmark.id, status=TaskStatus.PENDING)
        database_session.add(benchmark)
        database_session.add(task)
        database_session.commit()

        response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}")

        assert response.status_code == 409
        assert response.json() == {
            "detail": "Legacy queued runs cannot use shared pool admission; start a new queued run"
        }
        assert mock_launcher.queued_calls == []
        database_session.refresh(task)
        assert task.status == TaskStatus.PENDING

    @pytest.mark.description("Resuming a running run updates concurrency without enqueuing work.")
    async def test_running_resume_updates_concurrency_without_enqueuing_work(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.commit()

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?concurrency=8",
        )

        assert response.status_code == 200
        assert response.json() == {"status": "success"}
        assert mock_launcher.queued_calls == []
        database_session.expire_all()
        persisted = database_session.get(Benchmark, benchmark_row.id)
        assert persisted is not None
        assert persisted.arguments.concurrency == 8

    @pytest.mark.description("Retrying a running run resets only error tasks.")
    async def test_running_retry_only_resets_error_tasks(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.add_all(
            [
                Task(org_id=TEST_ORG_ID, task_id="task_error", benchmark=benchmark_row.id, status=TaskStatus.ERROR),
                Task(org_id=TEST_ORG_ID, task_id="task_pending", benchmark=benchmark_row.id, status=TaskStatus.PENDING),
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="task_finished",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.FINISHED,
                ),
            ]
        )
        database_session.commit()
        database_session.add_all(
            [
                ExecutorRelease(
                    id="new-release",
                    artifact_uri="source:///new-release",
                    artifact_digest="b" * 64,
                    protocol_version=SUPPORTED_PROTOCOL_VERSION,
                ),
                ExecutorRelease(
                    id="latest-release",
                    artifact_uri="source:///latest-release",
                    artifact_digest="c" * 64,
                    protocol_version=SUPPORTED_PROTOCOL_VERSION,
                ),
            ]
        )
        database_session.commit()
        promote_release(database_session, "new-release")
        database_session.commit()

        async def _mock_request_verify_task_ids(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            promote_release(database_session, "latest-release")
            database_session.commit()
            return VerifyTaskIdsResponse(task_ids=["task_error"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_request_verify_task_ids)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true",
            json={"lambda_function": "vals-format-lambda"},
        )

        assert response.status_code == 200
        admitted_payload = mock_launcher.queued_calls[0]
        assert benchmark_row.arguments.lambda_function == "vals-format-lambda"
        assert (
            admitted_payload["execution_context_json"]["start_benchmark_request"]["lambda_function"]
            == "vals-format-lambda"
        )
        assert admitted_payload["execution_context_json"]["verified_task_ids"] == ["task_error"]
        dispatch_id = UUID(admitted_payload["executor_dispatch_id"])
        dispatch = database_session.get(ExecutorDispatch, dispatch_id)
        assert dispatch is not None
        assert dispatch.benchmark_id == benchmark_row.id
        assert dispatch.kind == ExecutorDispatchKind.RETRY
        assert dispatch.status == ExecutorDispatchStatus.QUEUED
        retried_task = database_session.exec(
            select(Task).where(Task.benchmark == benchmark_row.id).where(Task.task_id == "task_error")
        ).one()
        assert retried_task.started_at <= dispatch.created_at
        assert dispatch.executor_release_id == "test-release"
        assert benchmark_row.executor_release_id == "test-release"
        assert benchmark_row.current_execution_release_id == "test-release"
        assert benchmark_row.executor_artifact_digest == "a" * 64

        task_statuses = {
            task.task_id: task.status
            for task in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        }
        assert task_statuses == {
            "task_error": TaskStatus.PENDING,
            "task_pending": TaskStatus.PENDING,
            "task_finished": TaskStatus.FINISHED,
        }

    @pytest.mark.description(
        "Per-task stops leave the run IN_PROGRESS. Those STOPPED tasks must be retryable in place."
    )
    async def test_running_retry_resets_stopped_tasks(
        self,
        example_benchmark_postgres_object: Benchmark,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        database_session = control_postgres_session
        _bind_tracker_api(database_session, monkeypatch, mock_launcher)
        benchmark_row = example_benchmark_postgres_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.add_all(
            [
                Task(org_id=TEST_ORG_ID, task_id="task_stopped", benchmark=benchmark_row.id, status=TaskStatus.STOPPED),
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="task_stopped_graded",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.STOPPED,
                    eval_resume_state={"artifacts": "s3://bucket/prefix"},
                ),
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="task_running",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.IN_PROGRESS,
                ),
                Task(
                    org_id=TEST_ORG_ID, task_id="task_finished", benchmark=benchmark_row.id, status=TaskStatus.FINISHED
                ),
            ]
        )
        database_session.commit()

        async def _mock_request_verify_task_ids(*_args: Any, **kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=list(kwargs["task_ids"]))

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_request_verify_task_ids)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true",
            json={"task_ids": ["task_stopped", "task_stopped_graded"]},
        )

        assert response.status_code == 200, response.text
        admitted_payload = mock_launcher.queued_calls[0]
        assert sorted(admitted_payload["execution_context_json"]["verified_task_ids"]) == [
            "task_stopped",
            "task_stopped_graded",
        ]

        database_session.expire_all()
        task_statuses = {
            task.task_id: task.status
            for task in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        }
        assert task_statuses == {
            "task_stopped": TaskStatus.PENDING,
            "task_stopped_graded": TaskStatus.EVALUATING,
            "task_running": TaskStatus.IN_PROGRESS,
            "task_finished": TaskStatus.FINISHED,
        }

    @pytest.mark.description("Retrying a running run without a current owner is rejected and changes nothing.")
    async def test_running_retry_rejects_missing_current_owner_without_mutation(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        benchmark_row.current_execution_release_id = None
        task = Task(org_id=TEST_ORG_ID, task_id="task_error", benchmark=benchmark_row.id, status=TaskStatus.ERROR)
        database_session.add(benchmark_row)
        database_session.add(task)
        database_session.commit()

        async def _verify_error_task(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=[task.task_id])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_error_task)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true",
        )

        assert response.status_code == 409
        assert "no current executor release" in response.json()["detail"]
        with Session(bind=database_session.get_bind()) as fresh_session:
            persisted_task = fresh_session.get(Task, task.id)
            assert persisted_task is not None
            assert persisted_task.status == TaskStatus.ERROR
            assert fresh_session.exec(select(ExecutorDispatch)).all() == []

    @pytest.mark.description(
        "When no executor release can be chosen, a retry keeps the old final evaluation and creates no dispatch."
    )
    async def test_release_resolution_failure_rolls_back_retry_mutation(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        task = Task(org_id=TEST_ORG_ID, task_id="task_error", benchmark=benchmark_row.id, status=TaskStatus.ERROR)
        old_evaluation = FinalEvaluation(org_id=TEST_ORG_ID, benchmark=benchmark_row.id, final_score=0.5)
        database_session.add(benchmark_row)
        database_session.add(task)
        database_session.add(old_evaluation)
        database_session.commit()
        old_evaluation_id = old_evaluation.id

        async def _verify_error_task(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=[task.task_id])

        def _fail_release_resolution(*_args: Any, **_kwargs: Any) -> ExecutorRelease:
            raise ReleaseControlError("current release unavailable")

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_error_task)
        monkeypatch.setattr(
            "tracker.executor.dispatch_control.resolve_current_execution_release",
            _fail_release_resolution,
        )

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true",
        )

        assert response.status_code == 409
        with Session(bind=database_session.get_bind()) as fresh_session:
            persisted_benchmark = fresh_session.get(Benchmark, benchmark_row.id)
            persisted_task = fresh_session.get(Task, task.id)
            assert persisted_benchmark is not None
            assert persisted_benchmark.status == BenchmarkStatus.IN_PROGRESS
            assert persisted_benchmark.current_execution_release_id == "test-release"
            assert persisted_task is not None
            assert persisted_task.status == TaskStatus.ERROR
            assert fresh_session.get(FinalEvaluation, old_evaluation_id) is not None
            assert persisted_benchmark.final_evaluation is not None
            assert persisted_benchmark.final_evaluation.id == old_evaluation_id
            assert fresh_session.exec(select(ExecutorDispatch)).all() == []

    @pytest.mark.description("Recovery clears the old final evaluation and queues a new dispatch of the matching kind.")
    @pytest.mark.parametrize(
        ("retry", "task_status", "dispatch_kind"),
        [
            (False, TaskStatus.STOPPED, ExecutorDispatchKind.RESUME),
            (True, TaskStatus.ERROR, ExecutorDispatchKind.RETRY),
        ],
    )
    async def test_recovery_removes_prior_final_evaluation_before_admitting_dispatch(
        self,
        retry: bool,
        task_status: TaskStatus,
        dispatch_kind: ExecutorDispatchKind,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        task = Task(org_id=TEST_ORG_ID, task_id="recoverable-task", benchmark=benchmark_row.id, status=task_status)
        old_evaluation = FinalEvaluation(org_id=TEST_ORG_ID, benchmark=benchmark_row.id, final_score=0.5)
        database_session.add(benchmark_row)
        database_session.add(task)
        database_session.add(old_evaluation)
        database_session.commit()
        old_evaluation_id = old_evaluation.id

        async def _verify_recoverable_task(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=[task.task_id])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_recoverable_task)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true"
            if retry
            else f"/retry-or-resume-benchmark/{benchmark_row.id}",
        )

        assert response.status_code == 200

        dispatch_id = UUID(mock_launcher.queued_calls[0]["executor_dispatch_id"])

        with Session(bind=database_session.get_bind()) as fresh_session:
            persisted_benchmark = fresh_session.get(Benchmark, benchmark_row.id)
            dispatch = fresh_session.get(ExecutorDispatch, dispatch_id)

            assert persisted_benchmark is not None
            assert persisted_benchmark.final_evaluation is None
            assert fresh_session.get(FinalEvaluation, old_evaluation_id) is None
            assert dispatch is not None
            assert dispatch.status == ExecutorDispatchStatus.QUEUED
            assert dispatch.kind == dispatch_kind

    @pytest.mark.description("Resuming a finished run without tasks resets the run lifecycle.")
    async def test_terminal_resume_without_tasks_resets_benchmark_lifecycle(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.ERROR
        benchmark_row.finished_at = datetime.now(ZoneInfo("UTC"))
        task = Task(
            org_id=TEST_ORG_ID,
            task_id="finished-task",
            benchmark=benchmark_row.id,
            status=TaskStatus.FINISHED,
            finished_at=datetime.now(ZoneInfo("UTC")),
        )
        old_evaluation = FinalEvaluation(org_id=TEST_ORG_ID, benchmark=benchmark_row.id, final_score=0.5)
        database_session.add_all([benchmark_row, task, old_evaluation])
        database_session.commit()

        async def _unexpected_verify_task_ids(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            raise AssertionError("resume without tasks should not verify task ids")

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _unexpected_verify_task_ids)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
        )

        assert response.status_code == 200
        assert mock_launcher.queued_calls[0]["execution_context_json"]["verified_task_ids"] == []

        database_session.expire_all()
        persisted_benchmark = database_session.get(Benchmark, benchmark_row.id)
        assert persisted_benchmark is not None
        assert persisted_benchmark.status == BenchmarkStatus.IN_PROGRESS
        assert persisted_benchmark.finished_at is None
        assert persisted_benchmark.final_evaluation is None

        persisted_task = database_session.get(Task, task.id)
        assert persisted_task is not None
        assert persisted_task.status == TaskStatus.FINISHED

    @pytest.mark.description("Resuming a finished run without an active release returns 503 and changes nothing.")
    async def test_terminal_resume_without_active_release_returns_503_without_mutation(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_stopped",
            benchmark=benchmark_row.id,
            status=TaskStatus.STOPPED,
            started_at=_ORIGINAL_ATTEMPT_AT,
            finished_at=_RESUMED_ATTEMPT_AT,
        )
        database_session.add(benchmark_row)
        database_session.add(task)
        database_session.commit()
        release = database_session.get(ExecutorRelease, "test-release")
        assert release is not None
        release.status = ExecutorReleaseStatus.DRAINING
        database_session.add(release)
        database_session.commit()

        async def _verify_stopped_task(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=[task.task_id])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_stopped_task)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
        )

        assert response.status_code == 503
        assert response.json()["detail"] == "No active executor release is configured"
        with Session(bind=database_session.get_bind()) as fresh_session:
            persisted_benchmark = fresh_session.get(Benchmark, benchmark_row.id)
            persisted_task = fresh_session.get(Task, task.id)
            assert persisted_benchmark is not None
            assert persisted_benchmark.status == BenchmarkStatus.STOPPED
            assert persisted_benchmark.current_execution_release_id == "test-release"
            assert persisted_task is not None
            assert persisted_task.status == TaskStatus.STOPPED
            assert persisted_task.started_at == _ORIGINAL_ATTEMPT_AT
            assert persisted_task.finished_at == _RESUMED_ATTEMPT_AT
            assert fresh_session.exec(select(ExecutorDispatch)).all() == []

    @pytest.mark.description("Resuming a finished run moves it to the active execution release.")
    async def test_terminal_resume_hands_current_execution_release_to_active(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.add(
            Task(org_id=TEST_ORG_ID, task_id="task_stopped", benchmark=benchmark_row.id, status=TaskStatus.STOPPED)
        )
        release = ExecutorRelease(
            id="recovery-release",
            artifact_uri="source:///recovery-release",
            artifact_digest="d" * 64,
            protocol_version=SUPPORTED_PROTOCOL_VERSION,
        )
        database_session.add(release)
        database_session.commit()
        promote_release(database_session, release.id)
        database_session.commit()

        async def _verify_stopped_task(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=["task_stopped"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_stopped_task)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
        )

        assert response.status_code == 200
        database_session.refresh(benchmark_row)
        assert benchmark_row.executor_release_id == "test-release"
        assert benchmark_row.current_execution_release_id == release.id
        first_payload = mock_launcher.queued_calls[0]
        dispatch = database_session.get(ExecutorDispatch, UUID(first_payload["executor_dispatch_id"]))
        assert dispatch is not None
        assert dispatch.kind == ExecutorDispatchKind.RESUME
        assert dispatch.executor_release_id == release.id

        latest_release = ExecutorRelease(
            id="latest-release",
            artifact_uri="source:///latest-release",
            artifact_digest="c" * 64,
            protocol_version=SUPPORTED_PROTOCOL_VERSION,
        )
        database_session.add(latest_release)
        database_session.commit()
        promote_release(database_session, latest_release.id)
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        task = database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).one()
        task.status = TaskStatus.ERROR
        database_session.add(benchmark_row)
        database_session.add(task)
        database_session.commit()

        retry_response = client.post(f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true")

        assert retry_response.status_code == 200
        database_session.refresh(benchmark_row)
        assert benchmark_row.current_execution_release_id == release.id
        second_dispatch = database_session.get(
            ExecutorDispatch,
            UUID(mock_launcher.queued_calls[1]["executor_dispatch_id"]),
        )
        assert second_dispatch is not None
        assert second_dispatch.executor_release_id == release.id

        benchmark_row.status = BenchmarkStatus.STOPPED
        task.status = TaskStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.add(task)
        database_session.commit()

        second_resume = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}",
        )

        assert second_resume.status_code == 200
        database_session.refresh(benchmark_row)
        assert benchmark_row.executor_release_id == "test-release"
        assert benchmark_row.current_execution_release_id == latest_release.id
        dispatches = [
            database_session.get(ExecutorDispatch, UUID(payload["executor_dispatch_id"]))
            for payload in mock_launcher.queued_calls
        ]
        assert all(dispatch is not None for dispatch in dispatches)
        assert [dispatch.executor_release_id for dispatch in dispatches if dispatch is not None] == [
            release.id,
            release.id,
            latest_release.id,
        ]

    @pytest.mark.description("A retry succeeds after its intent is saved, even without launcher access.")
    async def test_retry_succeeds_after_durable_intent_without_launcher_access(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.add(
            Task(org_id=TEST_ORG_ID, task_id="task_error", benchmark=benchmark_row.id, status=TaskStatus.ERROR)
        )
        database_session.add(
            ExecutorRelease(
                id="new-release",
                artifact_uri="source:///new-release",
                artifact_digest="b" * 64,
                protocol_version=SUPPORTED_PROTOCOL_VERSION,
            )
        )
        database_session.commit()
        promote_release(database_session, "new-release")
        database_session.commit()

        async def _verify_error_task(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=["task_error"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_error_task)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true",
        )

        assert response.status_code == 200
        dispatches = database_session.exec(select(ExecutorDispatch)).all()
        assert len(dispatches) == 1
        assert dispatches[0].kind == ExecutorDispatchKind.RETRY
        assert dispatches[0].status == ExecutorDispatchStatus.QUEUED
        assert dispatches[0].executor_release_id == "test-release"
        assert mock_launcher.queued_calls[0]["execution_context_json"]["verified_task_ids"] == ["task_error"]

    @pytest.mark.description("Force retry resets a selected finished task mid-run while still rejecting active tasks.")
    async def test_force_retry_mid_run_resets_selected_finished_task(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        finished_task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_finished",
            benchmark=benchmark_row.id,
            status=TaskStatus.FINISHED,
            eval_resume_state={"checkpoint": "saved"},
            evaluation_result={"score": 1.0},
            final_output="done",
        )
        active_task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_active",
            benchmark=benchmark_row.id,
            status=TaskStatus.IN_PROGRESS,
        )
        database_session.add_all([benchmark_row, finished_task, active_task])
        database_session.commit()

        async def _verify_task_ids(*_args: Any, **kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=list(kwargs.get("task_ids", [])))

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_task_ids)
        monkeypatch.setattr(
            main_module.SchedulerRepository, "try_task_evaluation_transaction_lock", lambda *_args: True
        )

        without_force = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true",
            json={"task_ids": ["task_finished"]},
        )
        assert without_force.status_code == 400
        assert "ERROR or STOPPED status" in without_force.json()["detail"]

        active_force = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true&force=true",
            json={"task_ids": ["task_active"]},
        )
        assert active_force.status_code == 400
        assert "ERROR, STOPPED, or FINISHED status" in active_force.json()["detail"]

        forced_auto = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true&force=true",
            json={"task_ids": ["task_finished"]},
        )
        assert forced_auto.status_code == 200
        database_session.expire_all()
        refreshed_finished = database_session.get(Task, finished_task.id)
        refreshed_active = database_session.get(Task, active_task.id)
        assert refreshed_finished is not None
        assert refreshed_finished.status == TaskStatus.EVALUATING
        assert refreshed_finished.eval_resume_state == {"checkpoint": "saved"}
        assert refreshed_active is not None
        assert refreshed_active.status == TaskStatus.IN_PROGRESS
        assert mock_launcher.queued_calls[0]["execution_context_json"]["verified_task_ids"] == ["task_finished"]

        refreshed_finished.status = TaskStatus.FINISHED
        database_session.add(refreshed_finished)
        database_session.commit()

        forced_scratch = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true&force=true&retry_mode=from_scratch",
            json={"task_ids": ["task_finished"]},
        )
        assert forced_scratch.status_code == 200
        database_session.expire_all()
        refreshed_finished = database_session.get(Task, finished_task.id)
        assert refreshed_finished is not None
        assert refreshed_finished.status == TaskStatus.PENDING
        assert refreshed_finished.eval_resume_state is None

    @pytest.mark.description("Force retry rejects resume calls and requests without explicit task IDs.")
    async def test_force_retry_rejects_missing_retry_or_task_ids(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.commit()

        resume_force = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=false&force=true",
            json={"task_ids": ["task_finished"]},
        )
        assert resume_force.status_code == 400
        assert resume_force.json()["detail"] == "Force retry requires retry=true."

        missing_ids = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true&force=true",
            json={"task_ids": []},
        )
        assert missing_ids.status_code == 400
        assert missing_ids.json()["detail"] == "Force retry requires explicit task_ids."

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_running_retry_repairs_error_and_later_finalizes_same_run(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        mock_launcher: MockLauncher,
        bound_controls: Any,
    ) -> None:
        database_session = control_postgres_session
        _bind_tracker_api(database_session, monkeypatch, mock_launcher)
        release = ExecutorRelease(
            id="test-release",
            artifact_uri="source:///test-release",
            artifact_digest="a" * 64,
            protocol_version=SUPPORTED_PROTOCOL_VERSION,
        )
        database_session.add(release)
        database_session.commit()
        promote_release(database_session, release.id)
        database_session.commit()
        benchmark_row = make_benchmark(contract=contract, concurrency=5)
        benchmark_row.executor_release_id = release.id
        benchmark_row.current_execution_release_id = release.id
        benchmark_row.executor_artifact_uri = release.artifact_uri
        benchmark_row.executor_artifact_digest = release.artifact_digest
        benchmark_row.executor_protocol_version = release.protocol_version
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        benchmark_row.arguments.task_ids = ["task_retry", "task_original"]
        database_session.add(benchmark_row)
        database_session.add_all(
            [
                Task(org_id=TEST_ORG_ID, task_id="task_retry", benchmark=benchmark_row.id, status=TaskStatus.ERROR),
                Task(
                    org_id=TEST_ORG_ID, task_id="task_original", benchmark=benchmark_row.id, status=TaskStatus.PENDING
                ),
            ]
        )
        database_session.commit()
        original_controls = bound_controls(benchmark_row, session=database_session)
        database_session.add(
            ExecutorRelease(
                id="new-release",
                artifact_uri="source:///new-release",
                artifact_digest="b" * 64,
                protocol_version=SUPPORTED_PROTOCOL_VERSION,
            )
        )
        database_session.commit()
        promote_release(database_session, "new-release")
        database_session.commit()

        async def _mock_verify_task_ids(*_args: Any, task_ids: list[str], **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=task_ids)

        final_score_inputs: list[dict[str, Any]] = []
        sandbox_count = [0]

        def _mock_create_sandbox(*_args: Any, **_kwargs: Any) -> AbstractAsyncContextManager[AsyncMock]:
            return _counted_sandbox(sandbox_count)

        async def _mock_final_score(
            *_args: Any, evaluation_results: dict[str, Any], **_kwargs: Any
        ) -> FinalScoreResponse:
            final_score_inputs.append(evaluation_results)
            return FinalScoreResponse(
                tasks_evaluated=list(evaluation_results),
                final_score=1.0,
                metadata={"tasks_evaluated": list(evaluation_results)},
            )

        request = StartBenchmarkRequest(
            benchmark_name="swebench",
            contract=contract,
            concurrency=2,
            task_ids=["task_retry", "task_original"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name=benchmark_row.arguments.sandbox_provider_secret_name,
            properties=_RESOURCES,
        )

        monkeypatch.setattr("tracker.services.tasks.execute.create_sandbox", _mock_create_sandbox)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)
        monkeypatch.setattr(BenchmarkServiceClient, "final_score", _mock_final_score)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true",
        )

        assert response.status_code == 200

        queued_task_ids = mock_launcher.queued_calls[0]["execution_context_json"]["verified_task_ids"]
        assert queued_task_ids == ["task_retry"]
        database_session.refresh(benchmark_row)
        retry_dispatch = database_session.exec(
            select(ExecutorDispatch)
            .where(ExecutorDispatch.benchmark_id == benchmark_row.id)
            .where(ExecutorDispatch.kind == ExecutorDispatchKind.RETRY)
        ).one()
        retry_controls = bound_controls(benchmark_row, session=database_session, dispatch_id=retry_dispatch.id)

        await process_benchmark(
            execution_context_json=self._context(
                RunExecutionRequest.model_validate(request.model_dump(mode="python")),
                benchmark_row.id,
                queued_task_ids,
            ),
            **retry_controls,
        )

        database_session.refresh(benchmark_row)
        assert benchmark_row.status == BenchmarkStatus.IN_PROGRESS
        assert benchmark_row.final_evaluation is None
        assert final_score_inputs == []

        await process_benchmark(
            execution_context_json=self._context(
                RunExecutionRequest.model_validate(request.model_dump(mode="python")),
                benchmark_row.id,
                ["task_original"],
            ),
            **original_controls,
        )

        database_session.refresh(benchmark_row)
        assert benchmark_row.status == BenchmarkStatus.FINISHED, benchmark_row.error_message
        assert final_score_inputs
        assert set(final_score_inputs[-1]) == {"task_retry", "task_original"}
        assert benchmark_row.final_evaluation is not None

    @pytest.mark.description("A launch failure on a running retry keeps the original execution active.")
    async def test_running_retry_launch_failure_keeps_original_execution_active(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        retry_task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_retry",
            benchmark=benchmark_row.id,
            status=TaskStatus.ERROR,
        )
        original_task = Task(
            org_id=TEST_ORG_ID,
            task_id="task_original",
            benchmark=benchmark_row.id,
            status=TaskStatus.PENDING,
        )
        database_session.add(benchmark_row)
        database_session.add(retry_task)
        database_session.add(original_task)
        database_session.commit()
        _running_dispatch(benchmark_row, database_session)

        async def _mock_verify_task_ids(*_args: Any, task_ids: list[str], **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=task_ids)

        async def fail_launch(_dispatch: ExecutorDispatch) -> None:
            raise RuntimeError("ECS unavailable")

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)
        monkeypatch.setattr("main.launch_dispatch", fail_launch)

        response = client.post(
            f"/retry-or-resume-benchmark/{benchmark_row.id}?retry=true",
        )

        assert response.status_code == 503
        database_session.refresh(benchmark_row)
        database_session.refresh(retry_task)
        database_session.refresh(original_task)
        dispatches = database_session.exec(
            select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == benchmark_row.id)
        ).all()
        assert benchmark_row.status == BenchmarkStatus.IN_PROGRESS
        assert retry_task.status == TaskStatus.PENDING
        assert original_task.status == TaskStatus.PENDING
        assert {dispatch.status for dispatch in dispatches} == {
            ExecutorDispatchStatus.FAILED,
            ExecutorDispatchStatus.RUNNING,
        }

    @pytest.mark.description("The task monitor cancels a stopped task that is waiting.")
    async def test_task_monitor_cancels_waiting_stopped_task(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
    ) -> None:
        database_session = control_postgres_session
        benchmark_row = make_benchmark(contract=contract, concurrency=1)
        database_session.add(benchmark_row)
        database_session.commit()
        controls = bound_controls(benchmark_row, session=database_session)
        control = cast(TaskControl, controls["task_control"])

        task_row = Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id, status=TaskStatus.STOPPED)
        database_session.add(task_row)
        database_session.commit()

        tracked_task = TrackedTask(
            asyncio.sleep(0),
            control=control,
            started_at=task_row.started_at,
        )
        setattr(tracked_task, "_status", TrackedTaskStatus.WAITING)

        cancel_mock = Mock()

        def _cancel(*_args: Any, **_kwargs: Any) -> None:
            setattr(tracked_task, "_status", TrackedTaskStatus.DONE)

        cancel_mock.side_effect = _cancel
        setattr(tracked_task, "_task", Mock(cancel=cancel_mock, done=lambda: False))

        monitor = TaskMonitor(
            {task_row.task_id: tracked_task},
            limiter=ResizableLimiter(limit=1),
            control=control,
        )
        setattr(monitor, "_TRACK_INTERVAL", 0)

        await monitor.track_tasks()

        cancel_mock.assert_called_once()
        assert getattr(monitor, "_task_tracking") == {}
        getattr(tracked_task, "_coro").close()

    @pytest.mark.description("The task monitor cancels a running task once whole run recovery revokes its dispatch.")
    async def test_task_monitor_cancels_task_after_whole_run_recovery_revokes_dispatch(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
    ) -> None:
        database_session = control_postgres_session
        benchmark_row = make_benchmark(contract=contract, concurrency=1)
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.commit()
        task_row = Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark_row.id)
        database_session.add(task_row)
        database_session.commit()

        controls = bound_controls(benchmark_row, session=database_session)
        control = cast(TaskControl, controls["task_control"])
        dispatch_id = UUID(cast(str, controls["executor_dispatch_id"]))
        dispatch = database_session.get(ExecutorDispatch, dispatch_id)
        assert dispatch is not None
        dispatch.status = ExecutorDispatchStatus.FAILED
        dispatch.finished_at = datetime.now(UTC)
        database_session.add(dispatch)
        database_session.commit()

        tracked_task = TrackedTask(
            asyncio.sleep(0),
            control=control,
            started_at=task_row.started_at,
        )
        setattr(tracked_task, "_status", TrackedTaskStatus.WAITING)
        cancel_mock = Mock()

        def _cancel(*_args: Any, **_kwargs: Any) -> None:
            setattr(tracked_task, "_status", TrackedTaskStatus.DONE)

        cancel_mock.side_effect = _cancel
        setattr(tracked_task, "_task", Mock(cancel=cancel_mock, done=lambda: False))
        monitor = TaskMonitor(
            {task_row.task_id: tracked_task},
            limiter=ResizableLimiter(limit=1),
            control=control,
        )
        setattr(monitor, "_TRACK_INTERVAL", 0)

        await monitor.track_tasks()

        cancel_mock.assert_called_once()
        getattr(tracked_task, "_coro").close()

    @pytest.mark.description("A graceful run stop keeps the running dispatch until finalization.")
    async def test_graceful_whole_run_stop_preserves_running_dispatch_until_finalization(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        pending_task = Task(
            org_id=TEST_ORG_ID,
            task_id="pending-task",
            benchmark=benchmark_row.id,
            status=TaskStatus.PENDING,
        )
        running_task = Task(
            org_id=TEST_ORG_ID,
            task_id="running-task",
            benchmark=benchmark_row.id,
            status=TaskStatus.IN_PROGRESS,
        )
        database_session.add_all([pending_task, running_task])
        database_session.commit()
        active_dispatch = _running_dispatch(benchmark_row, database_session)

        await initiate_stop_benchmark(benchmark_row, database_session, force=False, org=self._test_org)

        database_session.refresh(benchmark_row)
        database_session.refresh(pending_task)
        database_session.refresh(running_task)
        dispatch = database_session.get(ExecutorDispatch, active_dispatch.id)
        assert benchmark_row.status == BenchmarkStatus.STOPPING
        assert pending_task.status == TaskStatus.STOPPED
        assert running_task.status == TaskStatus.IN_PROGRESS
        assert dispatch is not None
        assert dispatch.status == ExecutorDispatchStatus.RUNNING

    @pytest.mark.description(
        "Stopping an unclaimed run revokes its dispatch, removes its payload, and stops its ECS task."
    )
    async def test_whole_run_stop_revokes_unclaimed_executor_and_payload(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark = example_benchmark_object
        benchmark.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark)
        task = Task(org_id=TEST_ORG_ID, task_id="pending", benchmark=benchmark.id, status=TaskStatus.PENDING)
        database_session.add(task)
        database_session.commit()
        dispatch = _running_dispatch(benchmark, database_session)
        dispatch.status = ExecutorDispatchStatus.QUEUED
        dispatch.started_at = None
        dispatch.ecs_task_arn = "arn:aws:ecs:us-east-1:123456789012:task/cluster/task"
        database_session.add(dispatch)
        database_session.add(
            ExecutorDispatchPayload(
                dispatch_id=dispatch.id, ciphertext=b"secret", encrypted_data_key=b"key", nonce=b"nonce"
            )
        )
        database_session.commit()
        monkeypatch.setenv("EXECUTOR_RUNNER_CLUSTER", "cluster")
        ecs = Mock()
        monkeypatch.setattr(run_control_module.boto3, "client", lambda *_args, **_kwargs: ecs)

        await initiate_stop_benchmark(benchmark, database_session, force=False, org=self._test_org)

        database_session.refresh(benchmark)
        database_session.refresh(task)
        database_session.refresh(dispatch)
        assert benchmark.status == BenchmarkStatus.STOPPED
        assert benchmark.finished_at is not None
        assert task.status == TaskStatus.STOPPED
        assert dispatch.status == ExecutorDispatchStatus.FAILED
        assert dispatch.failure_reason == "STOPPED_BEFORE_CLAIM"
        assert database_session.get(ExecutorDispatchPayload, dispatch.id) is None
        ecs.stop_task.assert_called_once_with(
            cluster="cluster", task=dispatch.ecs_task_arn, reason="Benchmark stopped before runner claim"
        )

    @pytest.mark.description("Force stop finalizes Valkyrie's run state without waiting for provider teardown.")
    async def test_force_stop_finalizes_database_immediately(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.add_all(
            [
                Task(org_id=TEST_ORG_ID, task_id="pending", benchmark=benchmark_row.id, status=TaskStatus.PENDING),
                Task(
                    org_id=TEST_ORG_ID,
                    task_id="running",
                    benchmark=benchmark_row.id,
                    status=TaskStatus.IN_PROGRESS,
                ),
                Task(org_id=TEST_ORG_ID, task_id="finished", benchmark=benchmark_row.id, status=TaskStatus.FINISHED),
            ]
        )
        database_session.commit()
        active_dispatch = _running_dispatch(benchmark_row, database_session)

        await initiate_stop_benchmark(benchmark_row, database_session, force=True, org=self._test_org)

        database_session.refresh(benchmark_row)
        dispatch = database_session.get(ExecutorDispatch, active_dispatch.id)
        statuses = {
            task.task_id: task.status
            for task in database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        }
        assert benchmark_row.status == BenchmarkStatus.STOPPED
        assert benchmark_row.finished_at is not None
        assert statuses == {
            "pending": TaskStatus.STOPPED,
            "running": TaskStatus.STOPPED,
            "finished": TaskStatus.FINISHED,
        }
        assert dispatch is not None
        assert dispatch.status == ExecutorDispatchStatus.FAILED

    @pytest.mark.description("Provider signaling deletes immediately and does not own the database transition.")
    async def test_force_stop_sends_provider_signal_without_waiting(
        self,
        example_benchmark_postgres_object: Benchmark,
        aws_runtime: AWSRuntime,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        database_session = control_postgres_session
        monkeypatch.setattr(sandbox_teardown_module, "engine", database_session.bind)
        benchmark_row = example_benchmark_postgres_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.commit()
        provider = MockReleasingSandboxProvider(_NEVER_RELEASED)
        monkeypatch.setattr(DaytonaProviderConfig, "create_provider", Mock(return_value=provider))

        await force_stop_sandboxes(
            benchmark_row,
            CloudRuntimeFactory.create_runtime(
                aws_runtime,
                sandbox_provider_secret_name="provider-secret",
            ),
            self._test_org,
        )

        assert provider.list_calls == 1
        assert provider.deleted_sandbox_ids == [MockReleasingSandboxProvider.sandbox_id]
        database_session.refresh(benchmark_row)
        assert benchmark_row.status == BenchmarkStatus.IN_PROGRESS

    @pytest.mark.description(
        "An unguarded force stop deletes the task's sandboxes by label, and a guarded one deletes only captured sandboxes."
    )
    @pytest.mark.parametrize("guarded", [False, True])
    async def test_force_stop_deletes_by_label_only_without_captured_sandboxes(
        self,
        example_benchmark_postgres_object: Benchmark,
        aws_runtime: AWSRuntime,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        guarded: bool,
    ) -> None:
        monkeypatch.setattr(sandbox_teardown_module, "engine", control_postgres_session.bind)
        benchmark_row = example_benchmark_postgres_object
        provider = MockReleasingSandboxProvider(_NEVER_RELEASED)
        monkeypatch.setattr(DaytonaProviderConfig, "create_provider", Mock(return_value=provider))
        captured = Mock(id="captured-1")

        await force_stop_sandboxes(
            benchmark_row,
            CloudRuntimeFactory.create_runtime(aws_runtime, sandbox_provider_secret_name="provider-secret"),
            self._test_org,
            task_ids=["task_0"],
            sandboxes=[captured] if guarded else None,
        )

        labels = {"Benchmark": benchmark_row.name, "Id": str(benchmark_row.id), "Task": "task_0"}
        assert provider.deleted_labels == ([] if guarded else [labels])
        assert provider.deleted_sandbox_ids == (
            ["captured-1"] if guarded else [MockReleasingSandboxProvider.sandbox_id]
        )

    @pytest.mark.description("A whole-run force stop also deletes CBS graders, found by their announced ids.")
    @pytest.mark.parametrize(
        ("task_ids", "deleted"),
        [
            (None, [MockReleasingSandboxProvider.sandbox_id, "grader-1"]),
            (["task_0"], [MockReleasingSandboxProvider.sandbox_id]),
        ],
    )
    async def test_force_stop_deletes_recorded_sandboxes_the_label_query_misses(
        self,
        example_benchmark_postgres_object: Benchmark,
        aws_runtime: AWSRuntime,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
        task_ids: list[str] | None,
        deleted: list[str],
    ) -> None:
        database_session = control_postgres_session
        monkeypatch.setattr(sandbox_teardown_module, "engine", database_session.bind)
        benchmark_row = example_benchmark_postgres_object
        database_session.add(benchmark_row)
        for sandbox_id in (MockReleasingSandboxProvider.sandbox_id, "grader-1", "gone-1"):
            database_session.add(
                SandboxRecord(provider="daytona", sandbox_id=sandbox_id, benchmark_id=benchmark_row.id)
            )
        database_session.add(
            SandboxRecord(provider="modal", sandbox_id="other-provider", benchmark_id=benchmark_row.id)
        )
        database_session.commit()
        provider = MockReleasingSandboxProvider(_NEVER_RELEASED)

        async def get_sandbox(sandbox_id: str) -> Mock:
            if sandbox_id != "grader-1":
                raise SandboxNotFoundError(sandbox_id)
            return Mock(id=sandbox_id)

        provider.get_sandbox = get_sandbox  # type: ignore[attr-defined]
        monkeypatch.setattr(DaytonaProviderConfig, "create_provider", Mock(return_value=provider))

        await force_stop_sandboxes(
            benchmark_row,
            CloudRuntimeFactory.create_runtime(aws_runtime, sandbox_provider_secret_name="provider-secret"),
            self._test_org,
            task_ids=task_ids,
        )

        assert provider.deleted_sandbox_ids == deleted

    @pytest.mark.description(
        "A recorded sandbox that fails to delete is reported to Sentry, and the other sandboxes are still deleted."
    )
    async def test_bad_recorded_sandbox_does_not_cancel_other_deletes(
        self,
        example_benchmark_postgres_object: Benchmark,
        aws_runtime: AWSRuntime,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        database_session = control_postgres_session
        monkeypatch.setattr(sandbox_teardown_module, "engine", database_session.bind)
        benchmark_row = example_benchmark_postgres_object
        database_session.add(benchmark_row)
        for sandbox_id in ("bad-1", "grader-1"):
            database_session.add(
                SandboxRecord(provider="daytona", sandbox_id=sandbox_id, benchmark_id=benchmark_row.id)
            )
        database_session.commit()
        provider = MockReleasingSandboxProvider(_NEVER_RELEASED)

        async def get_sandbox(sandbox_id: str) -> Mock:
            if sandbox_id == "bad-1":
                raise RuntimeError("provider lookup failed")
            return Mock(id=sandbox_id)

        provider.get_sandbox = get_sandbox  # type: ignore[attr-defined]
        monkeypatch.setattr(DaytonaProviderConfig, "create_provider", Mock(return_value=provider))
        capture = Mock()
        monkeypatch.setattr(sandbox_teardown_module.sentry_sdk, "capture_message", capture)

        await force_stop_sandboxes(
            benchmark_row,
            CloudRuntimeFactory.create_runtime(aws_runtime, sandbox_provider_secret_name="provider-secret"),
            self._test_org,
        )

        assert provider.deleted_sandbox_ids == [MockReleasingSandboxProvider.sandbox_id, "grader-1"]
        capture.assert_called_once()

    @pytest.mark.description(
        "When listing sandboxes by label fails, force stop still deletes the recorded sandboxes and reports the error."
    )
    async def test_failed_label_listing_still_deletes_recorded_sandboxes(
        self,
        example_benchmark_postgres_object: Benchmark,
        aws_runtime: AWSRuntime,
        control_postgres_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        database_session = control_postgres_session
        monkeypatch.setattr(sandbox_teardown_module, "engine", database_session.bind)
        benchmark_row = example_benchmark_postgres_object
        database_session.add(benchmark_row)
        for sandbox_id in (MockReleasingSandboxProvider.sandbox_id, "grader-1"):
            database_session.add(
                SandboxRecord(provider="daytona", sandbox_id=sandbox_id, benchmark_id=benchmark_row.id)
            )
        database_session.commit()
        provider = MockReleasingSandboxProvider(_NEVER_RELEASED)

        async def list_then_fail(_query: SandboxQuery) -> AsyncGenerator[Mock, None]:
            yield Mock(id=MockReleasingSandboxProvider.sandbox_id, name="task_0")
            raise RuntimeError("provider listing failed")

        async def get_sandbox(sandbox_id: str) -> Mock:
            return Mock(id=sandbox_id, name=sandbox_id)

        provider.list_sandboxes = list_then_fail  # type: ignore[method-assign]
        provider.get_sandbox = get_sandbox  # type: ignore[attr-defined]
        monkeypatch.setattr(DaytonaProviderConfig, "create_provider", Mock(return_value=provider))
        capture = Mock()
        monkeypatch.setattr(sandbox_teardown_module.sentry_sdk, "capture_message", capture)

        await force_stop_sandboxes(
            benchmark_row,
            CloudRuntimeFactory.create_runtime(aws_runtime, sandbox_provider_secret_name="provider-secret"),
            self._test_org,
        )

        assert provider.deleted_sandbox_ids == [MockReleasingSandboxProvider.sandbox_id, "grader-1"]
        capture.assert_called_once_with(
            f"Force stop could not list sandboxes for benchmark {benchmark_row.id}", level="error"
        )

    @pytest.mark.description("A provider failure is logged after the database force stop has already committed.")
    async def test_force_stop_provider_failure_does_not_change_database_result(
        self,
        example_benchmark_object: Benchmark,
        aws_runtime: AWSRuntime,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark_row)
        database_session.commit()
        provider = MockReleasingSandboxProvider(_NEVER_RELEASED)
        monkeypatch.setattr(DaytonaProviderConfig, "create_provider", Mock(return_value=provider))
        monkeypatch.setattr(
            sandbox_teardown_module, "delete_sandbox", AsyncMock(side_effect=RuntimeError("unavailable"))
        )
        monkeypatch.setattr(sandbox_teardown_module, "FORCE_STOP_RETRY_DELAY_S", 0)

        await force_stop_sandboxes(
            benchmark_row,
            CloudRuntimeFactory.create_runtime(
                aws_runtime,
                sandbox_provider_secret_name="provider-secret",
            ),
            self._test_org,
        )

        assert provider.list_calls == 1
        database_session.refresh(benchmark_row)
        assert benchmark_row.status == BenchmarkStatus.IN_PROGRESS

    @pytest.mark.description("Forced stop identifies itself and its org on every sandbox deletion.")
    async def test_stop_sandbox_audits_forced_stop_deletion(self, monkeypatch: MonkeyPatch) -> None:
        delete_mock = AsyncMock()
        monkeypatch.setattr("tracker.services.sandboxes.delete_sandbox", delete_mock)

        sandbox = Mock()
        provider = Mock()

        result = await stop_sandbox(sandbox, provider, self._test_org)

        assert result is None
        delete_mock.assert_awaited_once_with(sandbox, provider, initiated_by="force_stop", org_id=str(TEST_ORG_ID))

    @pytest.mark.description("A failed delete is retried, and one that never succeeds goes to Sentry.")
    @pytest.mark.parametrize(
        ("outcomes", "alerted"),
        [
            ([RuntimeError("unavailable"), False, True], False),
            ([RuntimeError("unavailable"), False, RuntimeError("still unavailable")], True),
        ],
    )
    async def test_stop_sandbox_retries_and_alerts_when_the_sandbox_survives(
        self, monkeypatch: MonkeyPatch, outcomes: list[object], alerted: bool
    ) -> None:
        delete_mock = AsyncMock(side_effect=outcomes)
        capture = Mock()
        monkeypatch.setattr(sandbox_teardown_module, "delete_sandbox", delete_mock)
        monkeypatch.setattr(sandbox_teardown_module, "FORCE_STOP_RETRY_DELAY_S", 0)
        monkeypatch.setattr(sandbox_teardown_module.sentry_sdk, "capture_message", capture)
        sandbox = Mock(id="sandbox-1", labels={"Id": "run-1", "Task": "task-1"})

        await stop_sandbox(sandbox, Mock(), self._test_org)

        assert delete_mock.await_count == sandbox_teardown_module.FORCE_STOP_DELETE_ATTEMPTS
        assert capture.called is alerted


@pytest.fixture
def managed_recovery_run(
    example_benchmark_object: Benchmark,
    database_session: Session,
    monkeypatch: MonkeyPatch,
) -> Benchmark:
    benchmark = example_benchmark_object
    benchmark.status = BenchmarkStatus.STOPPED
    benchmark.arguments = benchmark.arguments.model_copy(
        update={"properties": None, "sandbox_provider": "daytona", "sandbox_provider_secret_name": "provider-secret"}
    )
    database_session.add(benchmark)
    database_session.add(
        Task(org_id=benchmark.org_id, benchmark=benchmark.id, task_id="task-1", status=TaskStatus.STOPPED)
    )
    database_session.commit()
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_REGION", "us-east-1")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_S3_BUCKET", "legacy-bucket")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_LOG_GROUP", "legacy-logs")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_LOG_RETENTION_DAYS", "30")
    monkeypatch.setattr(
        BenchmarkServiceClient,
        "verify_task_ids",
        AsyncMock(return_value=VerifyTaskIdsResponse(task_ids=["task-1"])),
    )
    return benchmark


@pytest.mark.description(
    "Resuming a legacy run uses the requested concurrency or the normal default for an oversized saved limit."
)
@pytest.mark.parametrize(("params", "expected"), [({"concurrency": 3}, 3), ({}, 5)])
def test_resume_legacy_concurrency(
    managed_recovery_run: Benchmark,
    database_session: Session,
    mock_launcher: MockLauncher,
    params: dict[str, int],
    expected: int,
) -> None:
    run = managed_recovery_run
    run.arguments = run.arguments.model_copy(update={"concurrency": 2**63})
    database_session.commit()

    response = client.post(f"/retry-or-resume-benchmark/{run.id}", params=params)

    assert response.status_code == 200, response.text
    assert mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]["concurrency"] == expected
    database_session.refresh(run)
    assert run.arguments.concurrency == expected


@pytest.mark.description("A saved zero limit keeps work stopped until the user supplies a positive override.")
def test_resume_zero_concurrency(
    managed_recovery_run: Benchmark,
    database_session: Session,
    mock_launcher: MockLauncher,
) -> None:
    run = managed_recovery_run
    run.arguments = run.arguments.model_copy(update={"concurrency": 0})
    database_session.commit()
    path = f"/retry-or-resume-benchmark/{run.id}"

    assert client.post(path).status_code == 400
    assert not mock_launcher.queued_calls
    assert client.post(path, params={"concurrency": 2}).status_code == 200
    assert mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]["concurrency"] == 2


@pytest.mark.description("A resume records a new run access key and does not delete the earlier one.")
def test_resume_sends_a_new_run_key_and_keeps_the_earlier_one(
    managed_recovery_run: Benchmark,
    database_session: Session,
    monkeypatch: MonkeyPatch,
    fake_access_keys: FakeAccessKeys,
) -> None:
    benchmark = managed_recovery_run
    monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", "benchmarks.vals.ai")
    database_session.add(RunAccessKey(key_id="K-original", benchmark_id=benchmark.id))
    database_session.commit()
    enqueue = AsyncMock()
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)

    response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}", headers={"X-Api-Key": "caller-key"})

    assert response.status_code == 200, response.text
    assert len(fake_access_keys.created) == 1
    dispatch = enqueue.call_args.args[0]
    sealed = database_session.get(ExecutorDispatchPayload, dispatch.id)
    assert sealed is not None
    context = open_payload(dispatch.id, SealedPayload(sealed.ciphertext, sealed.encrypted_data_key, sealed.nonce))
    request = RunExecutionRequest.model_validate(context["execution_context_json"]["start_benchmark_request"])
    assert request.service_headers["X-Descope-Api-Key"] == "run-secret-K1"
    recorded = database_session.exec(select(RunAccessKey).where(RunAccessKey.benchmark_id == benchmark.id)).all()
    assert {key.key_id for key in recorded} == {"K-original", "K1"}
    assert fake_access_keys.deleted == []


@pytest.mark.description(
    "A retry that overrides a secret outside the org prefix leaves the run's arguments unchanged and queues nothing."
)
def test_retry_rejects_secret_overrides_outside_the_org_prefix(
    managed_recovery_run: Benchmark,
    database_session: Session,
    monkeypatch: MonkeyPatch,
) -> None:
    benchmark = managed_recovery_run
    benchmark.arguments = benchmark.arguments.model_copy(
        update={"sandbox_provider_secret_name": f"valkyrie/tenants/{TEST_ORG_ID}/daytona"}
    )
    database_session.add(benchmark)
    database_session.commit()
    original_arguments = benchmark.arguments.model_dump(mode="json")
    monkeypatch.setattr(main_module, "AUTH_REQUIRED", True)
    enqueue = AsyncMock()
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)

    response = client.post(
        f"/retry-or-resume-benchmark/{benchmark.id}?retry=true",
        json={"secrets": {"MODEL_KEY": "valkyrie/tenants/00000000-0000-4000-8000-000000000002/keys"}},
    )

    assert response.status_code == 404, response.text
    assert response.json()["detail"] == "Secret 'keys' does not exist"
    database_session.refresh(benchmark)
    assert benchmark.arguments.model_dump(mode="json") == original_arguments
    enqueue.assert_not_awaited()


@pytest.mark.description("Recovery saves the run's AWS resources, and execution builds its runtime from them.")
@pytest.mark.parametrize("legacy_null", [False, True])
async def test_recovery_pins_resources_under_lock_and_execution_uses_saved_bucket(
    legacy_null: bool,
    managed_recovery_run: Benchmark,
    database_session: Session,
    monkeypatch: MonkeyPatch,
) -> None:
    benchmark = managed_recovery_run
    org = database_session.get(Org, benchmark.org_id)
    assert org is not None
    resources = deployment_aws_runtime(org).resources
    if not legacy_null:
        benchmark.arguments = benchmark.arguments.model_copy(update={"properties": resources})
        database_session.add(benchmark)
        database_session.commit()
        monkeypatch.setattr(config, "AWS_DEPLOYMENT_S3_BUCKET", "changed-default")
        monkeypatch.setattr(config, "AWS_DEPLOYMENT_LOG_GROUP", "changed-logs")

    metadata = client.get(f"/fetch-benchmark-metadata/{benchmark.id}")
    assert metadata.status_code == 200, metadata.text
    assert metadata.json()["storage_bucket"] == "test-bucket"
    database_session.refresh(benchmark)
    assert benchmark.arguments.properties == (None if legacy_null else resources)

    locks: list[UUID] = []
    original_fetch = main_module.fetch_benchmark_row
    original_payload = main_module._process_benchmark_kwargs  # pyright: ignore[reportPrivateUsage]

    def fetch_locked(*args: Any, **kwargs: Any) -> Benchmark:
        row = original_fetch(*args, **kwargs)
        if kwargs.get("for_update"):
            locks.append(row.id)
        return row

    def build_payload(row: Benchmark, request: StartBenchmarkRequest, task_ids: list[str]) -> dict[str, Any]:
        assert row.id in locks
        assert row.arguments.properties == resources
        assert request.properties == resources
        return original_payload(row, request, task_ids)

    enqueue = AsyncMock()
    monkeypatch.setattr(main_module, "fetch_benchmark_row", fetch_locked)
    monkeypatch.setattr(main_module, "_process_benchmark_kwargs", build_payload)
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)

    response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}")

    assert response.status_code == 200, response.text
    database_session.refresh(benchmark)
    assert benchmark.arguments.properties == resources
    dispatch = enqueue.call_args.args[0]
    sealed = database_session.get(ExecutorDispatchPayload, dispatch.id)
    assert sealed is not None
    context = open_payload(dispatch.id, SealedPayload(sealed.ciphertext, sealed.encrypted_data_key, sealed.nonce))[
        "execution_context_json"
    ]
    assert context["version"] == 3
    request = RunExecutionRequest.model_validate(context["start_benchmark_request"])
    assert request.properties == resources
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_S3_BUCKET", "another-default")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_LOG_GROUP", "another-logs")
    metadata_after_recovery = client.get(f"/fetch-benchmark-metadata/{benchmark.id}")
    assert metadata_after_recovery.status_code == 200, metadata_after_recovery.text
    assert metadata_after_recovery.json()["storage_bucket"] == "test-bucket"
    runtime = Mock(spec=RuntimeServices)
    create_runtime = Mock(return_value=runtime)
    monkeypatch.setattr(CloudRuntimeFactory, "create_runtime", create_runtime)

    assert isinstance(benchmark.arguments.properties, AWSResources)
    await CloudRuntimeFactory.create_execution_runtime(
        request, org, benchmark.id, properties=benchmark.arguments.properties
    )

    assert create_runtime.call_args.args[0].resources == resources
    runtime.prepare_execution.assert_called_once()


@pytest.mark.description("Recovery keeps resources that changed during verification.")
def test_recovery_does_not_overwrite_resources_changed_during_verification(
    managed_recovery_run: Benchmark,
    database_session: Session,
    monkeypatch: MonkeyPatch,
) -> None:
    benchmark = managed_recovery_run
    org = database_session.get(Org, benchmark.org_id)
    assert org is not None
    resources = deployment_aws_runtime(org).resources

    async def change_saved_resources(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        with Session(database_session.get_bind()) as concurrent_session:
            row = concurrent_session.get(Benchmark, benchmark.id)
            assert row is not None
            row.arguments = row.arguments.model_copy(update={"properties": resources})
            concurrent_session.add(row)
            concurrent_session.commit()
        return VerifyTaskIdsResponse(task_ids=["task-1"])

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", change_saved_resources)
    enqueue = AsyncMock()
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)

    response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}")

    assert response.status_code == 409
    database_session.refresh(benchmark)
    assert benchmark.status == BenchmarkStatus.STOPPED
    assert benchmark.arguments.properties == resources
    enqueue.assert_not_awaited()


@pytest.mark.description("A retry that loses to a concurrent change deletes the attempt records it wrote.")
def test_retry_losing_to_concurrent_change_deletes_its_attempt_records(
    managed_recovery_run: Benchmark,
    database_session: Session,
    monkeypatch: MonkeyPatch,
    record_prior_attempts: AsyncMock,
) -> None:
    benchmark = managed_recovery_run

    async def retry_concurrently(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        with Session(database_session.get_bind()) as concurrent_session:
            row = concurrent_session.exec(select(Task).where(Task.benchmark == benchmark.id)).one()
            row.status = TaskStatus.PENDING
            concurrent_session.add(row)
            concurrent_session.commit()
        return VerifyTaskIdsResponse(task_ids=["task-1"])

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", retry_concurrently)
    record_prior_attempts.return_value = ["recorded/attempt.json"]
    delete = AsyncMock()
    monkeypatch.setattr(main_module.S3ObjectStore, "delete", delete)
    enqueue = AsyncMock()
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)

    response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}", params={"retry": True})

    assert response.status_code == 409
    record_prior_attempts.assert_awaited_once()
    delete.assert_awaited_once_with("recorded/attempt.json")
    enqueue.assert_not_awaited()


@pytest.mark.description(
    "A retry records replaced attempts before it resets their tasks, and a failed record leaves the run unchanged."
)
def test_retry_records_attempts_before_reset_and_blocks_when_record_fails(
    managed_recovery_run: Benchmark,
    database_session: Session,
    monkeypatch: MonkeyPatch,
    record_prior_attempts: AsyncMock,
) -> None:
    benchmark = managed_recovery_run
    statuses: list[TaskStatus] = []

    async def failed_record(_store: object, _run_id: str, attempts: Any) -> None:
        with Session(database_session.get_bind()) as checked:
            statuses.append(checked.exec(select(Task).where(Task.benchmark == benchmark.id)).one().status)
        assert [attempt.task_id for attempt in attempts] == ["task-1"]
        raise S3Error("record failed")

    record_prior_attempts.side_effect = failed_record
    enqueue = AsyncMock()
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)

    response = client.post(f"/retry-or-resume-benchmark/{benchmark.id}", params={"retry": True})

    assert response.status_code == 502, response.text
    assert statuses == [TaskStatus.STOPPED]
    database_session.expire_all()
    assert database_session.exec(select(Task).where(Task.benchmark == benchmark.id)).one().status == TaskStatus.STOPPED
    enqueue.assert_not_awaited()


@pytest.mark.description("Recovery of an in progress v2 run keeps its release and arguments.")
def test_in_progress_v2_recovery_keeps_release_and_arguments(
    managed_recovery_run: Benchmark,
    database_session: Session,
    monkeypatch: MonkeyPatch,
) -> None:
    benchmark = managed_recovery_run
    old_release = ExecutorRelease(
        id="old-v2-release",
        artifact_uri="source:///old-v2-release",
        artifact_digest="b" * 64,
        protocol_version="2",
        status=ExecutorReleaseStatus.DRAINING,
    )
    database_session.add(old_release)
    benchmark.status = BenchmarkStatus.IN_PROGRESS
    benchmark.current_execution_release_id = old_release.id
    benchmark.executor_release_id = old_release.id
    benchmark.executor_protocol_version = "2"
    benchmark.executor_artifact_uri = old_release.artifact_uri
    benchmark.executor_artifact_digest = old_release.artifact_digest
    task = database_session.exec(select(Task).where(Task.benchmark == benchmark.id)).one()
    task.status = TaskStatus.ERROR
    database_session.add_all([benchmark, task])
    database_session.commit()
    original_arguments = benchmark.arguments.model_dump(mode="json")
    enqueue = AsyncMock()
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)

    response = client.post(
        f"/retry-or-resume-benchmark/{benchmark.id}?retry=true", json={"secrets": {"TOKEN": "new-secret"}}
    )

    assert response.status_code == 409
    assert "supports managed runs" in response.json()["detail"]
    database_session.refresh(benchmark)
    database_session.refresh(task)
    assert benchmark.current_execution_release_id == old_release.id
    assert benchmark.executor_protocol_version == "2"
    assert benchmark.arguments.model_dump(mode="json") == original_arguments
    assert task.status == TaskStatus.ERROR
    assert (
        database_session.exec(select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == benchmark.id)).all() == []
    )
    enqueue.assert_not_awaited()


@pytest.mark.description("A stop attempt guard is checked before any state or provider change.")
@pytest.mark.parametrize("stale", [False, True])
def test_stop_attempt_guard_checks_before_state_and_provider_side_effects(
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
    stale: bool,
) -> None:
    benchmark = example_benchmark_object
    benchmark.status = BenchmarkStatus.IN_PROGRESS
    task = Task(org_id=benchmark.org_id, benchmark=benchmark.id, task_id="guarded", status=TaskStatus.IN_PROGRESS)
    database_session.add_all([benchmark, task])
    database_session.commit()
    captured = [Mock(id="original-sandbox")]
    runtime = Mock()
    capture = AsyncMock(return_value=captured)
    stop = AsyncMock()
    monkeypatch.setattr(main_module, "_force_stop_runtime", lambda *_args: runtime)
    monkeypatch.setattr(main_module, "capture_stop_sandboxes", capture)
    monkeypatch.setattr(main_module, "force_stop_sandboxes", stop)
    expected = task_attempt_id(task.id, task.started_at)
    if stale:
        task.started_at = datetime.now(UTC)
        database_session.add(task)
        database_session.commit()

    response = client.post(
        f"/stop-benchmark/{benchmark.id}?force=true",
        json={"task_ids": [task.task_id], "expected_attempt_ids": {task.task_id: expected}},
    )
    database_session.refresh(task)
    database_session.refresh(benchmark)
    if stale:
        assert response.status_code == 409
        assert task.status == TaskStatus.IN_PROGRESS
        assert benchmark.status == BenchmarkStatus.IN_PROGRESS
        capture.assert_not_awaited()
        stop.assert_not_awaited()
    else:
        assert response.status_code == 200, response.text
        assert task.status == TaskStatus.STOPPED
        capture.assert_awaited_once()
        stop.assert_awaited_once()
        assert stop.call_args.kwargs["sandboxes"] == captured


@pytest.mark.description("A force stop with a malformed attempt guard body returns 422 and stops nothing.")
@pytest.mark.parametrize(
    "body",
    [
        {"expected_attempt_ids": {"guarded": "attempt"}},
        {"task_ids": [], "expected_attempt_ids": {}},
        {"task_ids": ["guarded"], "expected_attempt_ids": {}},
        {"task_ids": ["guarded"], "expected_attempt_ids": {"other": "attempt"}},
        {"task_ids": ["guarded"], "expected_attempt_ids": {"guarded": " "}},
        {"task_ids": ["guarded"], "expected_attempt_ids": {"guarded": None}},
    ],
)
def test_stop_rejects_malformed_attempt_guards(
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
    body: dict[str, object],
) -> None:
    benchmark = example_benchmark_object
    benchmark.status = BenchmarkStatus.IN_PROGRESS
    database_session.add(benchmark)
    database_session.commit()
    dispatch = Mock()
    monkeypatch.setattr(main_module, "commit_stop_benchmark", dispatch)
    response = client.post(f"/stop-benchmark/{benchmark.id}?force=true", json=body)
    assert response.status_code == 422
    dispatch.assert_not_called()


@pytest.mark.description("A guarded force stop keeps a replacement sandbox.")
async def test_guarded_force_stop_preserves_replacement_sandbox(
    example_benchmark_object: Benchmark,
) -> None:
    benchmark = example_benchmark_object
    provider = MockLabelDeletingSandboxProvider(["task"])
    original = provider.sandboxes_by_task["task"]
    runtime = cast(
        RuntimeServices,
        SimpleNamespace(
            get_sandbox_provider_config=AsyncMock(
                return_value=SimpleNamespace(type="daytona", create_provider=lambda: provider)
            )
        ),
    )
    captured = await sandbox_teardown_module.capture_stop_sandboxes(benchmark, runtime, ["task"])
    replacement = Mock(id="new-attempt-sandbox", labels={"Task": "task"})
    replacement.name = "task"
    provider.sandboxes_by_task["task"] = replacement
    org = Org(id=benchmark.org_id, name="default")

    await force_stop_sandboxes(benchmark, runtime, org, task_ids=["task"], sandboxes=captured)

    assert provider.deleted_sandbox_ids == [original.id]
    assert captured == [original]


@pytest.mark.description("A monitor stop receipt needs every task sandbox to be gone.")
def test_monitor_stop_receipt_requires_every_task_sandbox_absent(
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
) -> None:
    benchmark = example_benchmark_object
    task = Task(org_id=benchmark.org_id, benchmark=benchmark.id, task_id="guarded", status=TaskStatus.STOPPED)
    database_session.add_all([benchmark, task])
    database_session.commit()
    attempt_id = task_attempt_id(task.id, task.started_at)
    sandboxes = [SimpleNamespace(id="original", labels={})]

    class Provider:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def list_sandboxes(self, query: SandboxQuery):
            assert query.labels == {"Benchmark": benchmark.name, "Id": str(benchmark.id), "Task": task.task_id}
            for sandbox in sandboxes:
                yield sandbox

    runtime = SimpleNamespace(
        get_sandbox_provider_config=AsyncMock(return_value=SimpleNamespace(create_provider=Provider))
    )
    monkeypatch.setattr(main_module, "_force_stop_runtime", lambda *_args: runtime)
    url = f"/benchmarks/{benchmark.id}/monitor/stop-receipt"
    params = {"task_id": task.task_id, "expected_attempt_id": attempt_id}
    assert client.get(url, params=params).json() == {"state": "tracked_sandboxes_present"}
    sandboxes.clear()
    assert client.get(url, params=params).json() == {"state": "tracked_sandboxes_absent"}
    sandboxes.append(SimpleNamespace(id="earlier-attempt", labels={}))
    assert client.get(url, params=params).json() == {"state": "tracked_sandboxes_present"}

    class ReplacingProvider(Provider):
        async def list_sandboxes(self, query: SandboxQuery):
            task.started_at = datetime.now(UTC)
            database_session.add(task)
            database_session.commit()
            yield SimpleNamespace(id="old", labels={})

    runtime.get_sandbox_provider_config = AsyncMock(return_value=SimpleNamespace(create_provider=ReplacingProvider))
    assert client.get(url, params=params).status_code == 409
    assert client.get(url, params=params).status_code == 409


@pytest.mark.description("A provider failure on a guarded stop can retry the same attempt.")
@pytest.mark.parametrize("failed_phase", ["capture", "delete"])
def test_guarded_stop_provider_failure_can_retry_same_attempt(
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
    failed_phase: str,
) -> None:
    benchmark = example_benchmark_object
    benchmark.status = BenchmarkStatus.IN_PROGRESS
    task = Task(org_id=benchmark.org_id, benchmark=benchmark.id, task_id="guarded", status=TaskStatus.IN_PROGRESS)
    database_session.add_all([benchmark, task])
    database_session.commit()
    captured = [Mock(id="original-sandbox")]
    capture = AsyncMock(return_value=captured)
    stop = AsyncMock()
    failure = sandbox_teardown_module.ForceStopError("sensitive provider diagnostic")
    if failed_phase == "capture":
        capture.side_effect = [failure, captured]
    else:
        stop.side_effect = [failure, None]
    monkeypatch.setattr(main_module, "_force_stop_runtime", lambda *_args: Mock())
    monkeypatch.setattr(main_module, "capture_stop_sandboxes", capture)
    monkeypatch.setattr(main_module, "force_stop_sandboxes", stop)
    body = {
        "task_ids": [task.task_id],
        "expected_attempt_ids": {task.task_id: task_attempt_id(task.id, task.started_at)},
    }
    url = f"/stop-benchmark/{benchmark.id}?force=true"

    first = client.post(url, json=body)
    assert first.status_code == 503
    assert "sensitive" not in first.text
    database_session.refresh(task)
    database_session.refresh(benchmark)
    expected_status = TaskStatus.IN_PROGRESS if failed_phase == "capture" else TaskStatus.STOPPED
    assert task.status == expected_status
    if failed_phase == "capture":
        assert benchmark.status == BenchmarkStatus.IN_PROGRESS
        stop.assert_not_awaited()
    else:
        assert benchmark.status == BenchmarkStatus.STOPPED
    second = client.post(url, json=body)
    assert second.status_code == 200, second.text
    assert capture.call_args.kwargs["strict"] is True
    assert stop.call_args.kwargs["strict"] is True
    database_session.refresh(task)
    assert task.status == TaskStatus.STOPPED

    task.started_at = datetime.now(UTC)
    task.status = TaskStatus.IN_PROGRESS
    database_session.add(task)
    database_session.commit()
    capture.reset_mock()
    stop.reset_mock()
    assert client.post(url, json=body).status_code == 409
    capture.assert_not_awaited()
    stop.assert_not_awaited()


@pytest.mark.description("A strict force stop needs the provider to acknowledge the delete.")
@pytest.mark.parametrize("accepted", [False, True])
async def test_strict_force_stop_requires_provider_delete_acknowledgment(
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
    accepted: bool,
) -> None:
    benchmark = example_benchmark_object
    provider = MockSubsetSandboxProvider(["task"])
    runtime = cast(
        RuntimeServices,
        SimpleNamespace(
            get_sandbox_provider_config=AsyncMock(
                return_value=SimpleNamespace(type="daytona", create_provider=lambda: provider)
            )
        ),
    )
    if not accepted:

        async def refuse_delete(_sandbox_id: str) -> None:
            raise RuntimeError("provider refused deletion")

        monkeypatch.setattr(provider, "delete_sandbox", refuse_delete)
    monkeypatch.setattr(sandbox_teardown_module, "FORCE_STOP_RETRY_DELAY_S", 0)
    org = Org(id=benchmark.org_id, name="default")
    if accepted:
        await force_stop_sandboxes(
            benchmark, runtime, org, sandboxes=list(provider.sandboxes_by_task.values()), strict=True
        )
    else:
        with pytest.raises(sandbox_teardown_module.ForceStopError):
            await force_stop_sandboxes(
                benchmark, runtime, org, sandboxes=list(provider.sandboxes_by_task.values()), strict=True
            )


@pytest.mark.description("A shed checks recorded sandboxes even when the provider listing hides them during deletion.")
@pytest.mark.parametrize("state", ["creating", "destroying", "destroyed", "v2_destroying"])
async def test_shed_checks_recorded_sandbox_state(
    example_benchmark_postgres_object: Benchmark,
    control_postgres_session: Session,
    monkeypatch: MonkeyPatch,
    state: str,
) -> None:
    benchmark = example_benchmark_postgres_object
    control_postgres_session.add(benchmark)
    provider_type = "daytona_v2" if state == "v2_destroying" else "daytona"

    control_postgres_session.add(
        SandboxRecord(provider=provider_type, sandbox_id="replacement", benchmark_id=benchmark.id, attempt_id="new")
    )
    control_postgres_session.commit()
    monkeypatch.setattr(sandbox_teardown_module, "engine", control_postgres_session.bind)
    monkeypatch.setattr(sandbox_teardown_module, "FORCE_STOP_RETRY_DELAY_S", 0)
    provider = MockReleasingSandboxProvider(0)
    lookup = AsyncMock(
        return_value=Mock(id="shed", state="destroyed" if state == "creating" else state, has_ended=False)
    )
    if state == "v2_destroying":
        lookup.side_effect = [lookup.return_value, *[SandboxNotFoundError("state=destroying")] * 3]

        async def terminate_sandbox(sandbox_id: str) -> None:
            await lookup(sandbox_id)
            await provider.delete_sandbox(sandbox_id)
            await lookup(sandbox_id)

        monkeypatch.setattr(provider, "terminate_sandbox", terminate_sandbox, raising=False)
    monkeypatch.setattr(provider, "get_sandbox", lookup, raising=False)
    runtime = cast(
        RuntimeServices,
        SimpleNamespace(
            get_sandbox_provider_config=AsyncMock(
                return_value=SimpleNamespace(type=provider_type, create_provider=lambda: provider)
            )
        ),
    )
    org = Org(id=benchmark.org_id, name="default")
    if state == "creating":
        with pytest.raises(sandbox_teardown_module.ForceStopError):
            await force_stop_sandboxes(benchmark, runtime, org, strict=True, attempts={"task": "old"})

    control_postgres_session.add(
        SandboxRecord(provider=provider_type, sandbox_id="shed", benchmark_id=benchmark.id, attempt_id="old")
    )
    control_postgres_session.commit()

    if state in ("destroying", "v2_destroying"):
        with pytest.raises(sandbox_teardown_module.ForceStopError):
            await force_stop_sandboxes(benchmark, runtime, org, strict=True, attempts={"task": "old"})
    else:
        await force_stop_sandboxes(benchmark, runtime, org, strict=True, attempts={"task": "old"})
    assert provider.deleted_sandbox_ids == ["shed"]


@pytest.mark.description("A strict capture raises a provider failure.")
async def test_strict_capture_surfaces_provider_failure(
    example_benchmark_object: Benchmark,
) -> None:
    runtime = cast(
        RuntimeServices, SimpleNamespace(get_sandbox_provider_config=AsyncMock(side_effect=RuntimeError("private")))
    )
    with pytest.raises(sandbox_teardown_module.ForceStopError, match="Unable to capture"):
        await sandbox_teardown_module.capture_stop_sandboxes(example_benchmark_object, runtime, ["task"], strict=True)
