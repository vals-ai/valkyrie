import asyncio
import json
import threading
from collections.abc import AsyncGenerator
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from benchmark_service.client import BenchmarkServiceClient
from benchmark_service.schemas import VerifyTaskIdsResponse
from fastapi import Depends, HTTPException
from sqlmodel import Session, select

import main as main_module
from executor_protocol import SUPPORTED_PROTOCOL_VERSION
from tests.factories import make_benchmark
from tests.unit.services.task_execution_support import MockLauncher
from tests.utils import TEST_ORG_ID
from tracker.auth.identity import get_current_org
from tracker.database.models import (
    Benchmark,
    ExecutorDispatch,
    ExecutorRelease,
    Org,
    Task,
)
from tracker.domain import BenchmarkStatus, ExecutorDispatchKind, TaskStatus
from tracker.executor.release_control import promote_release
from tracker.logging import benchmark_id_var
from tracker.repositories.executor_release import ExecutorReleaseRepository
import tracker.services.runs.limits as run_limits_module
from tracker.services.runs.limits import OrgRunLimitsCache
from tracker import config
from tracker.types import StartBenchmarkRequest


pytestmark = pytest.mark.usefixtures("mapped_providers")


@pytest.fixture
def recovery_run(database_session: Session, example_benchmark_object: Benchmark) -> tuple[Benchmark, Task]:
    release = ExecutorRelease(
        id="barrier-release",
        artifact_uri="source:///barrier-release",
        artifact_digest="a" * 64,
        protocol_version=SUPPORTED_PROTOCOL_VERSION,
    )
    database_session.add(release)
    database_session.commit()
    promote_release(database_session, release.id)
    benchmark = example_benchmark_object
    benchmark.status = BenchmarkStatus.STOPPED
    benchmark.executor_release_id = release.id
    benchmark.current_execution_release_id = release.id
    benchmark.executor_artifact_uri = release.artifact_uri
    benchmark.executor_artifact_digest = release.artifact_digest
    benchmark.executor_protocol_version = release.protocol_version
    task = Task(org_id=TEST_ORG_ID, benchmark=benchmark.id, task_id="task_0", status=TaskStatus.STOPPED)
    database_session.add_all([benchmark, task])
    database_session.commit()
    return benchmark, task


@pytest.fixture
def observed_sessions(database_session: Session, monkeypatch: pytest.MonkeyPatch) -> list[tuple[Session, int]]:
    sessions: list[tuple[Session, int]] = []

    class ObservedSession(Session):
        def __enter__(self) -> "ObservedSession":
            sessions.append((self, threading.get_ident()))
            return super().__enter__()

    async def request_session() -> AsyncGenerator[Session, None]:
        with ObservedSession(database_session.get_bind()) as session:
            yield session

    async def current_org(session: Session = Depends(main_module.get_session)) -> Org:
        org = session.get(Org, TEST_ORG_ID)
        assert org is not None
        return org

    monkeypatch.setattr(main_module, "Session", ObservedSession)
    monkeypatch.setitem(main_module.app.dependency_overrides, main_module.get_session, request_session)
    monkeypatch.setitem(main_module.app.dependency_overrides, get_current_org, current_org)
    monkeypatch.setattr(main_module, "check_database_connection", lambda: True)
    return sessions


def _start_body(benchmark: Benchmark) -> dict[str, Any]:
    return StartBenchmarkRequest(
        benchmark_name=benchmark.name,
        contract=benchmark.arguments.contract,
        task_ids=["task_0"],
        sandbox_provider="daytona",
        sandbox_provider_secret_name="test-daytona-secret",
    ).model_dump(mode="json")


@pytest.fixture(autouse=True)
def managed_deployment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_REGION", "us-east-1")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_S3_BUCKET", "test-bucket")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_LOG_GROUP", "test-log-group")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_LOG_RETENTION_DAYS", "30")
    monkeypatch.setattr("tracker.aws.s3.S3ObjectStore.exists", AsyncMock(return_value=True))


@pytest.mark.description("Verification releases its transaction and admission so other requests proceed.")
@pytest.mark.parametrize("contender", ["retry", "start"])
async def test_verification_releases_transactions_and_admission_for_other_requests(
    contender: str,
    recovery_run: tuple[Benchmark, Task],
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
    mock_launcher: MockLauncher,
) -> None:
    benchmark, _ = recovery_run
    url = f"/retry-or-resume-benchmark/{benchmark.id}"
    entered, release = asyncio.Event(), asyncio.Event()
    loop_thread = threading.get_ident()
    admission_lock = Mock(wraps=main_module.lock_executor_admission)
    monkeypatch.setattr(main_module, "lock_executor_admission", admission_lock)

    async def verify(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        if not entered.is_set():
            entered.set()
            await release.wait()
        return VerifyTaskIdsResponse(task_ids=["task_0"])

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        first = asyncio.create_task(client.post(url, json={}))
        try:
            await asyncio.wait_for(entered.wait(), timeout=2)
            assert len(observed_sessions) == 2
            assert all(not session.in_transaction() for session, _ in observed_sessions)
            assert observed_sessions[0][1] == loop_thread
            assert observed_sessions[1][1] != loop_thread
            admission_lock.assert_not_called()
            assert (await asyncio.wait_for(client.get("/health"), timeout=2)).status_code == 200
            second_url = url if contender == "retry" else "/start-benchmark"
            body = {} if contender == "retry" else _start_body(benchmark)
            second = await asyncio.wait_for(client.post(second_url, json=body), timeout=2)
            assert second.status_code == 200, second.text
            assert not first.done()
        finally:
            release.set()
            responses = await asyncio.wait_for(asyncio.gather(first, return_exceptions=True), timeout=2)
        response = responses[0]
        assert isinstance(response, httpx.Response)
        assert response.status_code == (409 if contender == "retry" else 200), response.text
        assert len(mock_launcher.queued_calls) == (1 if contender == "retry" else 2)
        assert all(not session.in_transaction() for session, _ in observed_sessions)


@pytest.mark.description("The health route returns 200 while admission waits, and no database transaction stays open.")
@pytest.mark.parametrize("operation", ["retry", "start", "shed"])
async def test_blocking_admission_wait_does_not_block_health(
    operation: str,
    recovery_run: tuple[Benchmark, Task],
    database_session: Session,
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
    mock_launcher: MockLauncher,
) -> None:
    benchmark, _ = recovery_run
    if operation == "shed":
        benchmark.status = BenchmarkStatus.IN_PROGRESS
        database_session.add(benchmark)
        database_session.commit()
    entered, release = threading.Event(), threading.Event()
    lock_threads: list[int] = []
    loop_thread = threading.get_ident()
    get_admission = ExecutorReleaseRepository.admission

    def blocked_lock(
        repository: ExecutorReleaseRepository, *, for_update: bool = False, for_share: bool = False
    ) -> Any:
        if for_update or for_share:
            lock_threads.append(threading.get_ident())
            entered.set()
            assert release.wait(timeout=5), "admission blocked the request event loop"
        return get_admission(repository, for_update=for_update, for_share=for_share)

    async def verify(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=["task_0"])

    monkeypatch.setattr(ExecutorReleaseRepository, "admission", blocked_lock)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify)
    url, body = {
        "retry": (f"/retry-or-resume-benchmark/{benchmark.id}", {}),
        "start": ("/start-benchmark", _start_body(benchmark)),
        "shed": (f"/benchmarks/{benchmark.id}/shed", {"concurrency": 1, "dry_run": True}),
    }[operation]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        request = asyncio.create_task(client.post(url, json=body))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            assert (await asyncio.wait_for(client.get("/health"), timeout=2)).status_code == 200
            assert not request.done()
            assert lock_threads and all(thread != loop_thread for thread in lock_threads)
        finally:
            release.set()
            responses = await asyncio.wait_for(asyncio.gather(request, return_exceptions=True), timeout=2)
        response = responses[0]
        assert isinstance(response, httpx.Response)
        assert response.status_code == 200, response.text
        assert len(mock_launcher.queued_calls) == (0 if operation == "shed" else 1)
        assert all(not session.in_transaction() for session, _ in observed_sessions)


@pytest.mark.description("Cancellation during commit waits for the outcome before it propagates.")
@pytest.mark.parametrize("operation", ["retry", "start"])
@pytest.mark.parametrize("commit_error", [False, True])
async def test_cancellation_during_commit_observes_outcome_before_propagating(
    operation: str,
    commit_error: bool,
    recovery_run: tuple[Benchmark, Task],
    database_session: Session,
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark, _ = recovery_run
    commit_entered = threading.Event()
    release_commit = threading.Event()
    commit_completed = threading.Event()
    enqueued_dispatch_ids: list[object] = []
    commit_name = "_commit_recovery" if operation == "retry" else "_commit_start"
    original_commit = getattr(main_module, commit_name)
    cleanup_failed_start = AsyncMock(wraps=main_module._rollback_failed_start_admission)

    def blocked_commit(*args: Any, **kwargs: Any) -> Any:
        commit_entered.set()
        try:
            assert release_commit.wait(timeout=5), "cancelled admission did not release the commit barrier"
            if commit_error:
                raise RuntimeError("admission failed")
            return original_commit(*args, **kwargs)
        finally:
            commit_completed.set()

    async def enqueue(dispatch: ExecutorDispatch, **_kwargs: Any) -> None:
        with Session(database_session.get_bind()) as checked:
            assert checked.get(ExecutorDispatch, dispatch.id) is not None
        if operation == "start":
            assert benchmark_id_var.get() == str(dispatch.benchmark_id)
        enqueued_dispatch_ids.append(dispatch.id)

    async def verify(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=["task_0"])

    monkeypatch.setattr(main_module, commit_name, blocked_commit)
    monkeypatch.setattr(main_module, "_rollback_failed_start_admission", cleanup_failed_start)
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify)
    url = f"/retry-or-resume-benchmark/{benchmark.id}" if operation == "retry" else "/start-benchmark"
    body = {} if operation == "retry" else _start_body(benchmark)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        request = asyncio.create_task(client.post(url, json=body))
        assert await asyncio.to_thread(commit_entered.wait, 2)
        request.cancel()
        await asyncio.sleep(0)
        assert not request.done()
        assert not commit_completed.is_set()
        release_commit.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(request, timeout=2)
        assert commit_completed.is_set()

    assert len(enqueued_dispatch_ids) == (0 if commit_error else 1)
    if operation == "start" and commit_error:
        cleanup_failed_start.assert_awaited_once()
    else:
        cleanup_failed_start.assert_not_awaited()
    assert all(not session.in_transaction() for session, _ in observed_sessions)


@pytest.mark.description("A cancelled start still enqueues after a bind failure and chains the cause.")
@pytest.mark.parametrize("enqueue_error", [False, True])
async def test_start_cancellation_enqueues_after_bind_failure_and_chains_cause(
    enqueue_error: bool,
    recovery_run: tuple[Benchmark, Task],
    database_session: Session,
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark, _ = recovery_run
    commit_entered = threading.Event()
    release_commit = threading.Event()
    original_commit = main_module._commit_start
    bind_error = RuntimeError("failed to bind benchmark context")
    enqueue_failure = HTTPException(status_code=503, detail="resolved enqueue failure")
    enqueued_dispatch_ids: list[object] = []
    bind_failure_log = Mock()

    def blocked_commit(*args: Any, **kwargs: Any) -> Any:
        commit_entered.set()
        assert release_commit.wait(timeout=5), "cancelled admission did not release the commit barrier"
        return original_commit(*args, **kwargs)

    async def fail_bind(_benchmark_id: object) -> None:
        raise bind_error

    async def enqueue(dispatch: ExecutorDispatch, **_kwargs: Any) -> None:
        with Session(database_session.get_bind()) as checked:
            assert checked.get(ExecutorDispatch, dispatch.id) is not None
        enqueued_dispatch_ids.append(dispatch.id)
        if enqueue_error:
            raise enqueue_failure

    async def verify(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=["task_0"])

    monkeypatch.setattr(main_module, "_commit_start", blocked_commit)
    monkeypatch.setattr(main_module, "bind_benchmark_id", fail_bind)
    monkeypatch.setattr(main_module.logger, "exception", bind_failure_log)
    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify)
    body = _start_body(benchmark)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        request = asyncio.create_task(client.post("/start-benchmark", json=body))
        assert await asyncio.to_thread(commit_entered.wait, 2)
        request.cancel()
        await asyncio.sleep(0)
        assert not request.done()
        release_commit.set()
        with pytest.raises(asyncio.CancelledError) as cancellation:
            await asyncio.wait_for(request, timeout=2)

    assert len(enqueued_dispatch_ids) == 1
    expected_cause = enqueue_failure if enqueue_error else bind_error
    assert cancellation.value.__cause__ is expected_cause
    bind_failure_log.assert_called_once()
    assert all(not session.in_transaction() for session, _ in observed_sessions)


@pytest.mark.description("Cancellation during enqueue waits for the enqueue to finish.")
@pytest.mark.parametrize("operation", ["retry", "start"])
@pytest.mark.parametrize("enqueue_error", [False, True])
async def test_cancellation_during_enqueue_waits_for_completion(
    operation: str,
    enqueue_error: bool,
    recovery_run: tuple[Benchmark, Task],
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark, _ = recovery_run
    enqueue_entered = asyncio.Event()
    release_enqueue = asyncio.Event()
    enqueue_finished = asyncio.Event()

    async def enqueue(*_args: Any, **_kwargs: Any) -> None:
        enqueue_entered.set()
        await release_enqueue.wait()
        enqueue_finished.set()
        if enqueue_error:
            raise HTTPException(status_code=503, detail="resolved enqueue failure")

    async def verify(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=["task_0"])

    monkeypatch.setattr(main_module, "_launch_executor_dispatch", enqueue)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify)
    url = f"/retry-or-resume-benchmark/{benchmark.id}" if operation == "retry" else "/start-benchmark"
    body = {} if operation == "retry" else _start_body(benchmark)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        request = asyncio.create_task(client.post(url, json=body))
        await asyncio.wait_for(enqueue_entered.wait(), timeout=2)
        request.cancel()
        assert not request.done()
        release_enqueue.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(request, timeout=2)

    assert enqueue_finished.is_set()
    assert all(not session.in_transaction() for session, _ in observed_sessions)


@pytest.mark.description("Recovery checks the verified state again before it changes or dispatches anything.")
@pytest.mark.parametrize(
    "change", ["execution", "status", "attempt", "selection", "dataset", "destination", "stopping", "unrelated"]
)
async def test_recovery_rechecks_verified_state_before_mutating_or_dispatching(
    change: str,
    recovery_run: tuple[Benchmark, Task],
    database_session: Session,
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
    mock_launcher: MockLauncher,
) -> None:
    benchmark, task = recovery_run
    benchmark_id, task_id = benchmark.id, task.id
    entered, release = asyncio.Event(), asyncio.Event()

    async def verify(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        entered.set()
        await release.wait()
        return VerifyTaskIdsResponse(task_ids=["task_0"])

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        request = asyncio.create_task(
            client.post(
                f"/retry-or-resume-benchmark/{benchmark_id}",
                json={"secrets": {"REQUEST_SECRET": "new"}},
            )
        )
        try:
            await asyncio.wait_for(entered.wait(), timeout=2)
            assert all(not session.in_transaction() for session, _ in observed_sessions)
            with Session(database_session.get_bind(), expire_on_commit=False) as concurrent:
                fresh_run = concurrent.get(Benchmark, benchmark_id)
                fresh_task = concurrent.get(Task, task_id)
                assert fresh_run is not None and fresh_task is not None
                if change == "execution":
                    concurrent.add(
                        ExecutorDispatch(
                            benchmark_id=benchmark_id,
                            kind=ExecutorDispatchKind.RESUME,
                            executor_release_id="barrier-release",
                            executor_artifact_uri="source:///barrier-release",
                            executor_artifact_digest="a" * 64,
                            executor_protocol_version=SUPPORTED_PROTOCOL_VERSION,
                        )
                    )
                elif change == "status":
                    fresh_run.status = BenchmarkStatus.ERROR
                elif change == "attempt":
                    fresh_task.started_at += timedelta(microseconds=1)
                elif change == "selection":
                    fresh_task.status = TaskStatus.FINISHED
                elif change == "dataset":
                    fresh_run.arguments = fresh_run.arguments.model_copy(update={"dataset": "changed-dataset"})
                elif change == "destination":
                    fresh_run.custom_benchmark_service = "https://changed.example"
                elif change == "stopping":
                    fresh_run.status = BenchmarkStatus.STOPPING
                else:
                    contract = fresh_run.arguments.contract.model_copy(
                        update={"secrets": {"CONCURRENT_SECRET": "keep"}}
                    )
                    fresh_run.arguments = fresh_run.arguments.model_copy(
                        update={"concurrency": 9, "contract": contract}
                    )
                    fresh_run.label = "concurrent-label"
                concurrent.add_all([fresh_run, fresh_task])
                concurrent.commit()
                concurrent.refresh(fresh_run)
                concurrent.refresh(fresh_task)
                expected_run = fresh_run.model_dump(mode="json")
                expected_task = fresh_task.model_dump(mode="json")
                expected_dispatches = [
                    row.model_dump(mode="json") for row in concurrent.exec(select(ExecutorDispatch)).all()
                ]
        finally:
            release.set()
            responses = await asyncio.wait_for(asyncio.gather(request, return_exceptions=True), timeout=2)
        response = responses[0]
        assert isinstance(response, httpx.Response)
        expected_status = 200 if change == "unrelated" else 400 if change == "stopping" else 409
        assert response.status_code == expected_status, response.text
        with Session(database_session.get_bind()) as checked:
            persisted_run = checked.get(Benchmark, benchmark_id)
            persisted_task = checked.get(Task, task_id)
            assert persisted_run is not None and persisted_task is not None
            if change == "unrelated":
                assert persisted_run.arguments.concurrency == 9
                assert persisted_run.arguments.contract.secrets == {
                    "CONCURRENT_SECRET": "keep",
                    "REQUEST_SECRET": "new",
                }
                assert persisted_run.label == "concurrent-label"
                payload = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
                assert payload["concurrency"] == 9
                assert payload["contract"]["secrets"] == persisted_run.arguments.contract.secrets
                assert len(mock_launcher.queued_calls) == 1
            else:
                assert persisted_run.model_dump(mode="json") == expected_run
                assert persisted_task.model_dump(mode="json") == expected_task
                assert [
                    row.model_dump(mode="json") for row in checked.exec(select(ExecutorDispatch)).all()
                ] == expected_dispatches
                assert mock_launcher.queued_calls == []


def _limit_runs(monkeypatch: pytest.MonkeyPatch, limits: dict[str, Any]) -> None:
    cache = OrgRunLimitsCache(read=lambda: json.dumps(limits))
    cache.refresh()
    monkeypatch.setattr(run_limits_module, "run_limits", cache)


@pytest.mark.description(
    "Start and resume return 429 with rate-limit headers when the org's active runs reach its limit."
)
@pytest.mark.parametrize("operation", ["retry", "start"])
@pytest.mark.parametrize(
    ("other_status", "expected_status"),
    [
        (BenchmarkStatus.IN_PROGRESS, 429),
        (BenchmarkStatus.STOPPING, 429),
        (BenchmarkStatus.FINISHED, 200),
    ],
)
async def test_run_limit_rejects_admission_at_capacity(
    operation: str,
    other_status: BenchmarkStatus,
    expected_status: int,
    recovery_run: tuple[Benchmark, Task],
    database_session: Session,
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
    mock_launcher: MockLauncher,
) -> None:
    benchmark, _ = recovery_run
    database_session.add(make_benchmark(status=other_status))
    database_session.commit()
    _limit_runs(monkeypatch, {"default": 1})
    monkeypatch.setattr(
        BenchmarkServiceClient, "verify_task_ids", AsyncMock(return_value=VerifyTaskIdsResponse(task_ids=["task_0"]))
    )
    url, body = {
        "retry": (f"/retry-or-resume-benchmark/{benchmark.id}", {}),
        "start": ("/start-benchmark", _start_body(benchmark)),
    }[operation]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        response = await client.post(url, json=body)

    assert response.status_code == expected_status, response.text
    database_session.refresh(benchmark)
    if expected_status == 429:
        assert response.headers["Retry-After"] == "60"
        assert response.headers["X-RateLimit-Limit"] == "1"
        assert response.headers["X-RateLimit-Remaining"] == "0"
        assert "1 active runs and may run at most 1" in response.json()["detail"]
        assert mock_launcher.queued_calls == []
        assert benchmark.status == BenchmarkStatus.STOPPED
        assert len(database_session.exec(select(Benchmark)).all()) == 2
    else:
        assert len(mock_launcher.queued_calls) == 1


@pytest.mark.description("Retrying a run that is already active succeeds while the org is over its limit.")
async def test_run_limit_allows_recovery_of_active_run(
    recovery_run: tuple[Benchmark, Task],
    database_session: Session,
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
    mock_launcher: MockLauncher,
) -> None:
    benchmark, _ = recovery_run
    benchmark.status = BenchmarkStatus.IN_PROGRESS
    database_session.add_all([benchmark, make_benchmark(status=BenchmarkStatus.IN_PROGRESS)])
    database_session.commit()
    _limit_runs(monkeypatch, {"default": 1})
    monkeypatch.setattr(
        BenchmarkServiceClient, "verify_task_ids", AsyncMock(return_value=VerifyTaskIdsResponse(task_ids=["task_0"]))
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        response = await client.post(f"/retry-or-resume-benchmark/{benchmark.id}", json={})

    assert response.status_code == 200, response.text


@pytest.mark.description("An exempt org starts past the default run limit.")
async def test_run_limit_skips_exempt_org(
    recovery_run: tuple[Benchmark, Task],
    database_session: Session,
    observed_sessions: list[tuple[Session, int]],
    monkeypatch: pytest.MonkeyPatch,
    mock_launcher: MockLauncher,
) -> None:
    benchmark, _ = recovery_run
    database_session.add(make_benchmark(status=BenchmarkStatus.IN_PROGRESS))
    database_session.commit()
    org = database_session.get(Org, TEST_ORG_ID)
    assert org is not None
    _limit_runs(monkeypatch, {"default": 1, "exempt": [org.name]})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_module.app), base_url="http://test") as client:
        response = await client.post("/start-benchmark", json=_start_body(benchmark))

    assert response.status_code == 200, response.text
    assert len(mock_launcher.queued_calls) == 1
