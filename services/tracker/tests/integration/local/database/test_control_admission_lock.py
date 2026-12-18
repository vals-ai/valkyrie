import threading
import time
from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlmodel import Session

from tests.factories import make_benchmark, make_task
from tracker.clients import model_budget as budget_client
from tracker.database.models import (
    ExecutorDispatch,
    ExecutorDispatchKind,
    ExecutorDispatchStatus,
    ExecutorRelease,
    Org,
    Task,
)
from tracker.database.session import get_session
from tracker.domain import TaskStatus
from tracker.executor import dispatch_recovery
from tracker.executor.control_app import app as control_app
from tracker.executor.control_store import invocation_digest
from tracker.executor.release_control import (
    create_executor_dispatch,
    get_executor_admission,
    pin_benchmark_to_release,
    register_release,
    share_executor_admission,
)
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.repositories.scheduler import SchedulerRepository
from tracker.scheduler import coordinator
from tracker.types import AgentContractRequest, ModelBudgetBinding, ModelBudgetDispatchScope


@pytest.fixture
def control_client(postgres_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> Generator[TestClient, None, None]:
    def server_session() -> Generator[Session, None, None]:
        with Session(postgres_engine) as session:
            yield session

    monkeypatch.setitem(control_app.dependency_overrides, get_session, server_session)
    with TestClient(control_app) as client:
        yield client


def _running_dispatches(session: Session, count: int, *, pool_id: str | None = None) -> list[tuple[str, str, str]]:
    org = Org(id=uuid4(), name=f"admission-lock-{uuid4()}")
    release = ExecutorRelease(
        id=f"admission-lock-{uuid4()}",
        artifact_uri="source:///admission-lock",
        artifact_digest="a" * 64,
        protocol_version="1",
    )
    session.add(org)
    session.flush()
    register_release(session, release)
    refs = []
    for index in range(count):
        benchmark = make_benchmark(
            name=f"admission-lock-{index}",
            org_id=org.id,
            contract=AgentContractRequest(name="agent", install_cmd="true", run_cmd="true"),
        )
        benchmark.arguments.queue_pool_id = pool_id
        pin_benchmark_to_release(benchmark, release)
        dispatch = create_executor_dispatch(
            benchmark.id, release, ExecutorDispatchKind.START, dispatch_id=uuid4(), task_ids=["task-1"]
        )
        dispatch.status = ExecutorDispatchStatus.RUNNING
        dispatch.ecs_task_arn = f"arn:aws:ecs:us-east-1:123456789012:task/cluster/{index}"
        dispatch.invocation_key_digest = invocation_digest(f"key-{index}")
        session.add_all([benchmark, dispatch, make_task(benchmark, "task-1")])
        refs.append((str(benchmark.id), str(dispatch.id), f"key-{index}"))
    session.commit()
    return refs


def _call(client: TestClient, ref: tuple[str, str, str], operation: str) -> int:
    benchmark_id, dispatch_id, key = ref
    identity = {"benchmark_id": benchmark_id, "dispatch_id": dispatch_id}
    body: dict[str, object] = {"ref": identity}
    if operation == "read_run_state":
        body |= {"tracked_task_ids": [], "create_missing_tasks": False}
    elif operation in ("monitor_tasks", "sweep_exit"):
        body |= {"task_ids": ["task-1"]}
    elif operation == "finish_dispatch":
        body |= {"succeeded": True}
    response = client.post(
        f"/executor-control/v1/{operation}",
        headers={"X-Executor-Dispatch-ID": dispatch_id, "Authorization": f"Bearer {key}"},
        json=identity if operation == "queue-exit" else body,
    )
    return response.status_code


@pytest.mark.parametrize(
    "operation", ["ack_dispatch", "renew_dispatch", "finish_dispatch", "read_run_state", "monitor_tasks", "queue-exit"]
)
@pytest.mark.description("A wrong key or another run ID is rejected while maintenance and dispatch locks are held.")
def test_invalid_invocations_do_not_wait_on_control_locks(
    postgres_engine: Engine, postgres_session: Session, control_client: TestClient, operation: str
) -> None:
    (run_id, dispatch_id, key), (other_run_id, _, _) = _running_dispatches(postgres_session, 2)
    with Session(postgres_engine) as writer, ThreadPoolExecutor(max_workers=1) as pool:
        get_executor_admission(writer, for_update=True)
        BenchmarkRepository(writer).lock_by_id(UUID(other_run_id))
        ExecutorDispatchRepository(writer).lock(UUID(dispatch_id))
        try:
            for ref in [(run_id, dispatch_id, "wrong"), (other_run_id, dispatch_id, key)]:
                assert pool.submit(_call, control_client, ref, operation).result(timeout=5) == 403
        finally:
            writer.rollback()


@pytest.mark.description("An executor can claim orphans only in its own pool and never waits on another pool's locks.")
def test_queue_owner_is_checked_before_pool_locks(
    postgres_engine: Engine, postgres_session: Session, control_client: TestClient
) -> None:
    [(run_id, dispatch_id, key)] = _running_dispatches(postgres_session, 1, pool_id="a")
    [(other_run_id, _, _)] = _running_dispatches(postgres_session, 1, pool_id="b")

    def claim(pool_id: str) -> int:
        return control_client.post(
            "/executor-control/v1/queue-orphans",
            headers={"X-Executor-Dispatch-ID": dispatch_id, "Authorization": f"Bearer {key}"},
            json={"ref": {"benchmark_id": run_id, "dispatch_id": dispatch_id}, "pool_id": pool_id},
        ).status_code

    with Session(postgres_engine) as writer, ThreadPoolExecutor(max_workers=1) as pool:
        BenchmarkRepository(writer).lock_by_id(UUID(other_run_id))
        try:
            assert pool.submit(claim, "b").result(timeout=5) == 403
            assert claim("a") == 200
        finally:
            writer.rollback()


@pytest.mark.parametrize("operation", ["read_run_state", "renew_dispatch", "finish_dispatch"])
@pytest.mark.description("A dispatch key revoked while a control request waits for maintenance loses access.")
def test_dispatch_key_is_rechecked_after_admission(
    postgres_engine: Engine,
    postgres_session: Session,
    control_client: TestClient,
    wait_for_database_lock: Callable[[], None],
    operation: str,
) -> None:
    (ref,) = _running_dispatches(postgres_session, 1)
    with Session(postgres_engine) as writer, ThreadPoolExecutor(max_workers=1) as pool:
        get_executor_admission(writer, for_update=True)
        call = pool.submit(_call, control_client, ref, operation)
        try:
            wait_for_database_lock()
            dispatch = ExecutorDispatchRepository(writer).lock(UUID(ref[1]))
            assert dispatch is not None
            dispatch.invocation_key_digest = None
        finally:
            writer.commit()
        assert call.result(timeout=5) == 403


@pytest.mark.description("A busy dispatch reveals no status to a key replaced while renewal waits for admission.")
def test_renewal_rechecks_replaced_key_when_dispatch_is_locked(
    postgres_engine: Engine,
    postgres_session: Session,
    control_client: TestClient,
    wait_for_database_lock: Callable[[], None],
) -> None:
    (ref,) = _running_dispatches(postgres_session, 1)
    with Session(postgres_engine) as writer, ThreadPoolExecutor(max_workers=1) as pool:
        get_executor_admission(writer, for_update=True)
        call = pool.submit(_call, control_client, ref, "renew_dispatch")
        try:
            wait_for_database_lock()
            repository = ExecutorDispatchRepository(postgres_session)
            dispatch = repository.lock(UUID(ref[1]))
            assert dispatch is not None
            dispatch.invocation_key_digest = invocation_digest("replacement")
            postgres_session.commit()
            repository.lock(dispatch.id)
            writer.commit()
            assert call.result(timeout=5) == 403
        finally:
            writer.rollback()
            postgres_session.rollback()


@pytest.mark.description(
    "Control requests from different runs proceed while another control request holds the admission fence."
)
def test_ordinary_control_requests_do_not_serialize_on_the_admission_row(
    postgres_engine: Engine, postgres_session: Session, control_client: TestClient
) -> None:
    refs = _running_dispatches(postgres_session, 4)
    with Session(postgres_engine) as in_flight, ThreadPoolExecutor(max_workers=8) as pool:
        share_executor_admission(in_flight)
        calls = [
            pool.submit(_call, control_client, ref, operation)
            for ref in refs
            for operation in ("read_run_state", "monitor_tasks")
        ]
        try:
            assert [call.result(timeout=10) for call in calls] == [200] * len(calls)
        finally:
            in_flight.rollback()


@pytest.mark.description("A maintenance writer holding the admission row blocks control requests until it commits.")
def test_maintenance_writer_still_fences_control_requests(
    postgres_engine: Engine,
    postgres_session: Session,
    control_client: TestClient,
    wait_for_database_lock: Callable[[], None],
) -> None:
    (ref,) = _running_dispatches(postgres_session, 1)
    with Session(postgres_engine) as maintenance, ThreadPoolExecutor(max_workers=1) as pool:
        get_executor_admission(maintenance, for_update=True)
        call = pool.submit(_call, control_client, ref, "read_run_state")
        try:
            wait_for_database_lock()
            assert not call.done()
        finally:
            maintenance.commit()
        assert call.result(timeout=10) == 200


@pytest.mark.description(
    "Run-state policy lookup leaves maintenance, run, and dispatch locks free before task creation."
)
def test_run_state_policy_fetch_does_not_hold_control_locks(
    postgres_session: Session, postgres_engine: Engine, control_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    ((benchmark_id, dispatch_id, key),) = _running_dispatches(postgres_session, 1)
    benchmark = BenchmarkRepository(postgres_session).lock_by_id(UUID(benchmark_id))
    dispatch = ExecutorDispatchRepository(postgres_session).lock(UUID(dispatch_id))
    assert dispatch is not None
    model_key = f"model-{dispatch_id}"
    benchmark.arguments = benchmark.arguments.model_copy(update={"use_default_concurrency": True, "concurrency": 7})
    dispatch.model_budget_scope = ModelBudgetDispatchScope(
        selected_model=model_key,
        agent_model=None,
        inference_settings_attested=True,
        binding=ModelBudgetBinding(
            model_key=model_key, workload_key="workload", gateway_source="dev", gateway_minter_id=uuid4(), managed=True
        ),
    )
    postgres_session.commit()
    monkeypatch.setattr(budget_client, "budget_configured", lambda: True)
    lookups: list[str] = []

    def policy(requested_key: str) -> budget_client.PolicyResolution:
        with Session(postgres_engine) as policy_observer:
            policy_observer.connection().execute(text("SET LOCAL lock_timeout = '200ms'"))
            get_executor_admission(policy_observer, for_update=True)
            BenchmarkRepository(policy_observer).lock_by_id(UUID(benchmark_id))
            ExecutorDispatchRepository(policy_observer).lock(UUID(dispatch_id))
        lookups.append(requested_key)
        return budget_client.PolicyResolution(enabled=True, quota_members=(model_key,), policy_revision=1)

    monkeypatch.setattr(budget_client, "lookup_policy", policy)

    response = control_client.post(
        "/executor-control/v1/read_run_state",
        headers={"X-Executor-Dispatch-ID": dispatch_id, "Authorization": f"Bearer {key}"},
        json={
            "ref": {"benchmark_id": benchmark_id, "dispatch_id": dispatch_id},
            "tracked_task_ids": ["task-2"],
            "create_missing_tasks": True,
        },
    )

    assert response.status_code == 200
    snapshot = response.json()
    assert lookups == [model_key]
    assert snapshot["concurrency"] == max(1, len(snapshot["tasks"]))


@pytest.mark.description("A sibling policy lookup during exit cleanup leaves the run and admission locks free.")
def test_sweep_exit_preflights_sibling_policy(
    postgres_session: Session, postgres_engine: Engine, control_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    ((benchmark_id, dispatch_id, key),) = _running_dispatches(postgres_session, 1)
    repository = ExecutorDispatchRepository(postgres_session)
    dispatch = repository.get(UUID(dispatch_id))
    assert dispatch is not None
    benchmark = BenchmarkRepository(postgres_session).lock_by_id(UUID(benchmark_id))
    (task,) = BenchmarkRepository(postgres_session).list_tasks(benchmark.org_id, benchmark.id)
    task.started_at = dispatch.created_at
    task.status = TaskStatus.BUILDING
    task_row_id = task.id
    release = postgres_session.get(ExecutorRelease, dispatch.executor_release_id)
    assert release is not None
    sibling = create_executor_dispatch(UUID(benchmark_id), release, ExecutorDispatchKind.START, dispatch_id=uuid4())
    model_key = f"model-{sibling.id}"
    sibling.model_budget_scope = ModelBudgetDispatchScope(
        selected_model=model_key,
        agent_model=None,
        inference_settings_attested=True,
        binding=ModelBudgetBinding(
            model_key=model_key, workload_key="workload", gateway_source="dev", gateway_minter_id=uuid4(), managed=True
        ),
    )
    postgres_session.add(sibling)
    postgres_session.commit()
    monkeypatch.setattr(budget_client, "BUDGET_URL", "https://budget.test")
    monkeypatch.setattr(budget_client, "BUDGET_SERVICE_TOKEN", "test-token")
    monkeypatch.setattr(budget_client, "TRACKER_ID", "test-tracker")

    def policy(requested_key: str) -> budget_client.PolicyResolution:
        with Session(postgres_engine) as observer:
            observer.connection().execute(text("SET LOCAL lock_timeout = '200ms'"))
            get_executor_admission(observer, for_update=True)
            BenchmarkRepository(observer).lock_by_id(UUID(benchmark_id))

        return budget_client.PolicyResolution(enabled=True, quota_members=(requested_key,), policy_revision=1)

    monkeypatch.setattr(budget_client, "lookup_policy", policy)

    status = _call(control_client, (benchmark_id, dispatch_id, key), "sweep_exit")

    assert status == 200
    task = postgres_session.get(Task, task_row_id, populate_existing=True)
    assert task is not None and task.status == TaskStatus.ERROR


@pytest.mark.description("An in-flight control request blocks a maintenance writer until the request finishes.")
def test_in_flight_control_request_blocks_maintenance_writer(
    postgres_engine: Engine, wait_for_database_lock: Callable[[], None]
) -> None:
    with Session(postgres_engine) as in_flight, ThreadPoolExecutor(max_workers=1) as pool:
        share_executor_admission(in_flight)

        def write() -> None:
            with Session(postgres_engine) as maintenance:
                get_executor_admission(maintenance, for_update=True)
                maintenance.commit()

        writer = pool.submit(write)
        try:
            wait_for_database_lock()
            assert not writer.done()
        finally:
            in_flight.commit()
        writer.result(timeout=10)


@pytest.mark.description(
    "Read-only control polls return while another transaction holds the run and dispatch rows, and task creation waits."
)
def test_read_only_control_polls_do_not_wait_on_run_row_locks(
    postgres_engine: Engine,
    postgres_session: Session,
    control_client: TestClient,
    wait_for_database_lock: Callable[[], None],
) -> None:
    (ref,) = _running_dispatches(postgres_session, 1)
    benchmark_id, dispatch_id, key = ref
    with Session(postgres_engine) as writer, ThreadPoolExecutor(max_workers=3) as pool:
        BenchmarkRepository(writer).lock_by_id(UUID(benchmark_id))
        ExecutorDispatchRepository(writer).lock(UUID(dispatch_id))
        reads = [
            pool.submit(_call, control_client, ref, operation) for operation in ("read_run_state", "monitor_tasks")
        ]
        create = pool.submit(
            control_client.post,
            "/executor-control/v1/read_run_state",
            headers={"X-Executor-Dispatch-ID": dispatch_id, "Authorization": f"Bearer {key}"},
            json={
                "ref": {"benchmark_id": benchmark_id, "dispatch_id": dispatch_id},
                "tracked_task_ids": ["task-2"],
                "create_missing_tasks": True,
            },
        )
        try:
            assert [read.result(timeout=10) for read in reads] == [200, 200]
            wait_for_database_lock()
            assert not create.done()
        finally:
            writer.commit()
        assert create.result(timeout=10).status_code == 200


def _wait_for_lock_waiters(engine: Engine, count: int) -> None:
    deadline = time.monotonic() + 5
    with engine.connect() as connection:
        while time.monotonic() < deadline:
            waiting = connection.execute(
                text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                )
            ).scalar_one()
            connection.rollback()
            if waiting >= count:
                return
            time.sleep(0.02)
    raise AssertionError(f"expected {count} sessions waiting on a lock")


@pytest.mark.description(
    "A control request that arrives while maintenance waits for the admission fence queues behind maintenance."
)
def test_waiting_admission_writer_is_not_overtaken_by_new_control_requests(
    postgres_engine: Engine, postgres_session: Session
) -> None:
    _running_dispatches(postgres_session, 1)

    def hold(session: Session, take: Callable[[Session], object]) -> None:
        take(session)
        session.commit()

    with (
        Session(postgres_engine) as in_flight,
        Session(postgres_engine) as writer,
        Session(postgres_engine) as late,
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        share_executor_admission(in_flight)
        writing = pool.submit(hold, writer, lambda session: get_executor_admission(session, for_update=True))
        _wait_for_lock_waiters(postgres_engine, 1)
        late_read = pool.submit(hold, late, share_executor_admission)
        try:
            _wait_for_lock_waiters(postgres_engine, 2)
            assert not writing.done() and not late_read.done()
        finally:
            in_flight.rollback()
        writing.result(timeout=10)
        late_read.result(timeout=10)


@pytest.mark.description(
    "Dispatch recovery holds no admission lock while it waits on ECS `DescribeTasks` or `RunTask`."
)
def test_dispatch_recovery_releases_admission_before_calling_ecs(
    postgres_engine: Engine, postgres_session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    [(_, dispatch_id, _)] = _running_dispatches(postgres_session, 1)
    dispatch = postgres_session.get(ExecutorDispatch, UUID(dispatch_id))
    assert dispatch is not None and dispatch.ecs_task_arn is not None
    dispatch.status = ExecutorDispatchStatus.QUEUED
    stopped_task_arn = dispatch.ecs_task_arn
    postgres_session.commit()
    calls: list[str] = []

    def maintenance_can_close_admission(call: str) -> None:
        with Session(postgres_engine) as maintenance:
            maintenance.execute(text("SET LOCAL lock_timeout = '1s'"))
            get_executor_admission(maintenance, for_update=True)
            maintenance.rollback()
        calls.append(call)

    def describe(task_arns: list[str]) -> dict[str, list[dict[str, str]]]:
        maintenance_can_close_admission("describe")
        return {
            "tasks": [
                {
                    "taskArn": arn,
                    "lastStatus": "STOPPED",
                    "stopCode": "TaskFailedToStart",
                    "stoppedReason": "CannotPullContainerError: image not found",
                }
                for arn in task_arns
            ],
            "failures": [],
        }

    def relaunch(_dispatch: ExecutorDispatch) -> str:
        maintenance_can_close_admission("relaunch")
        return f"{stopped_task_arn}-replacement"

    monkeypatch.setattr(dispatch_recovery, "describe_executor_tasks", describe)
    monkeypatch.setattr(dispatch_recovery, "relaunch_dispatch", relaunch)
    with Session(postgres_engine) as session:
        share_executor_admission(session)
        assert dispatch_recovery._reconcile_stopped_tasks(session) == 1

    assert calls == ["describe", "relaunch"]


@pytest.mark.description(
    "Control requests proceed while a scheduler cycle holds the admission fence, and maintenance still waits for it."
)
def test_scheduler_cycle_shares_the_admission_fence_with_control(
    postgres_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    finish = threading.Event()

    def held_cycle(_repository: SchedulerRepository, _pool_id: str) -> dict[UUID, str]:
        entered.set()
        assert finish.wait(10)
        return {}

    monkeypatch.setattr(SchedulerRepository, "pending_owned_ecs_task_arns", held_cycle)
    context = SimpleNamespace(engine=postgres_engine, pool_id="admission-pool")

    def take_for_maintenance(session: Session) -> None:
        get_executor_admission(session, for_update=True)
        session.rollback()

    with (
        Session(postgres_engine) as control,
        Session(postgres_engine) as maintenance,
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        cycle = pool.submit(coordinator._pending_recovery_tasks, context)
        try:
            assert entered.wait(10)
            control.execute(text("SET LOCAL lock_timeout = '2s'"))
            share_executor_admission(control)
            control.rollback()
            writing = pool.submit(take_for_maintenance, maintenance)
            _wait_for_lock_waiters(postgres_engine, 1)
            assert not writing.done()
        finally:
            finish.set()
        assert cycle.result(timeout=10) == {}
        writing.result(timeout=10)


def _deadline_call(client: TestClient, ref: tuple[str, str, str], task: Task) -> int:
    benchmark_id, dispatch_id, key = ref
    response = client.post(
        "/executor-control/v1/ensure_task_deadline",
        headers={"X-Executor-Dispatch-ID": dispatch_id, "Authorization": f"Bearer {key}"},
        json={
            "ref": {"benchmark_id": benchmark_id, "dispatch_id": dispatch_id},
            "attempt": {
                "org_id": str(task.org_id),
                "task_row_id": str(task.id),
                "task_id": task.task_id,
                "started_at": task.started_at.isoformat(),
            },
        },
    )
    return response.status_code


def _started_tasks(session: Session, benchmark_id: str, count: int) -> list[Task]:
    benchmark = BenchmarkRepository(session).get_by_id(UUID(benchmark_id))
    assert benchmark is not None
    tasks = [
        make_task(benchmark, f"started-{index}", status=TaskStatus.IN_PROGRESS, started_at=datetime.now(UTC))
        for index in range(count)
    ]
    session.add_all(tasks)
    session.commit()
    for task in tasks:
        session.refresh(task)
    return tasks


@pytest.mark.description(
    "A task-scoped control write proceeds while another task write in the same run holds the run and dispatch rows."
)
def test_task_scoped_writes_in_one_run_do_not_serialize(
    postgres_engine: Engine, postgres_session: Session, control_client: TestClient
) -> None:
    (ref,) = _running_dispatches(postgres_session, 1)
    benchmark_id, dispatch_id, _ = ref
    (task,) = _started_tasks(postgres_session, benchmark_id, 1)
    with Session(postgres_engine) as in_flight, ThreadPoolExecutor(max_workers=1) as pool:
        in_flight.execute(text("SET LOCAL lock_timeout = '5s'"))
        BenchmarkRepository(in_flight).get_by_id(UUID(benchmark_id), for_share=True)
        ExecutorDispatchRepository(in_flight).lock(UUID(dispatch_id), shared=True)
        call = pool.submit(_deadline_call, control_client, ref, task)
        try:
            assert call.result(timeout=10) == 200
        finally:
            in_flight.rollback()


@pytest.mark.description("A run-row writer blocks task-scoped control writes until it commits.")
def test_run_row_writer_still_fences_task_scoped_writes(
    postgres_engine: Engine,
    postgres_session: Session,
    control_client: TestClient,
    wait_for_database_lock: Callable[[], None],
) -> None:
    (ref,) = _running_dispatches(postgres_session, 1)
    benchmark_id, _, _ = ref
    (task,) = _started_tasks(postgres_session, benchmark_id, 1)
    with Session(postgres_engine) as writer, ThreadPoolExecutor(max_workers=1) as pool:
        BenchmarkRepository(writer).lock_by_id(UUID(benchmark_id))
        call = pool.submit(_deadline_call, control_client, ref, task)
        try:
            wait_for_database_lock()
            assert not call.done()
        finally:
            writer.commit()
        assert call.result(timeout=10) == 200
