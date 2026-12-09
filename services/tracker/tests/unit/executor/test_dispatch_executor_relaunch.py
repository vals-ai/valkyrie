import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pytest import MonkeyPatch
from sqlmodel import Session, col, select

from executor_protocol import ExecutorDispatchStatus
from tracker.database.models import (
    Benchmark,
    ErrorResult,
    ExecutorDispatch,
    ExecutorDispatchPayload,
    ExecutorRelease,
    SandboxBuildReservation,
    Task,
)
from tracker.domain import BenchmarkStatus, ExecutorDispatchKind, FailureCategory, FailurePhase, TaskStatus
from tracker.executor import dispatch_control, dispatch_recovery
from tracker.executor.control_runs import RunControl, RunFailure
from tracker.executor.release_control import create_executor_dispatch, pin_benchmark_to_release, register_release
from tracker.services.failures import AUTO_RETRY_LIMIT

PRIOR_MIXED_CAUSES = [
    (FailurePhase.SETUP, "sandbox_setup_failed"),
    (FailurePhase.AGENT, "sandbox_not_found"),
    (FailurePhase.EVALUATION, "grader_error"),
]


def _running_dispatch(
    session: Session, benchmark: Benchmark, monkeypatch: MonkeyPatch, prior_retries: int
) -> tuple[ExecutorDispatch, Task]:
    release = ExecutorRelease(
        id=f"relaunch-{uuid4()}", artifact_uri="source:///local", artifact_digest="a" * 64, protocol_version="5"
    )
    register_release(session, release)
    pin_benchmark_to_release(benchmark, release)
    dispatch = create_executor_dispatch(
        benchmark.id, release, ExecutorDispatchKind.START, dispatch_id=uuid4(), task_ids=["jax-speedrun-gpu"]
    )
    dispatch.status = ExecutorDispatchStatus.RUNNING
    dispatch.started_at = datetime.now(UTC) - timedelta(minutes=10)
    task = Task(
        org_id=benchmark.org_id,
        benchmark=benchmark.id,
        task_id="jax-speedrun-gpu",
        status=TaskStatus.IN_PROGRESS,
        started_at=dispatch.started_at,
    )
    session.add_all([benchmark, dispatch, task])
    session.commit()
    for phase, cause in PRIOR_MIXED_CAUSES[:prior_retries]:
        session.add(
            ErrorResult(
                org_id=task.org_id,
                task=task.id,
                error_message=f"earlier {cause}",
                cause_code=cause,
                phase=phase,
                category=FailureCategory.INFRASTRUCTURE,
                retry_scheduled=True,
            )
        )
    session.commit()
    monkeypatch.setattr(dispatch_recovery, "engine", session.get_bind())
    return dispatch, task


def _errors(session: Session, task: Task) -> list[ErrorResult]:
    return list(
        session.exec(select(ErrorResult).where(col(ErrorResult.task) == task.id).order_by(col(ErrorResult.created_at)))
    )


STOPPED_ARN = "arn:aws:ecs:us-east-1:123456789012:task/cluster/stopped"
REPLACEMENT_ARN = "arn:aws:ecs:us-east-1:123456789012:task/cluster/replacement"


def _stopped_ecs_dispatch(
    session: Session, benchmark: Benchmark, monkeypatch: MonkeyPatch, prior_retries: int, relaunch_count: int = 0
) -> tuple[ExecutorDispatch, Task, Mock]:
    dispatch, task = _running_dispatch(session, benchmark, monkeypatch, prior_retries)
    dispatch.ecs_task_arn = STOPPED_ARN
    dispatch.relaunch_count = relaunch_count
    session.add(dispatch)
    session.add(ExecutorDispatchPayload(dispatch_id=dispatch.id, ciphertext=b"c", encrypted_data_key=b"k", nonce=b"n"))
    session.commit()
    monkeypatch.setenv("EXECUTOR_LAUNCHER", "ecs")
    monkeypatch.setattr(
        dispatch_recovery,
        "describe_executor_tasks",
        lambda arns: {
            "tasks": [
                {"taskArn": arn, "lastStatus": "STOPPED", "stopCode": "EssentialContainerExited"}
                if arn == STOPPED_ARN
                else {"taskArn": arn, "lastStatus": "RUNNING"}
                for arn in arns
            ],
            "failures": [],
        },
    )
    relaunch = Mock(return_value=REPLACEMENT_ARN)
    monkeypatch.setattr(dispatch_recovery, "relaunch_dispatch", relaunch)
    return dispatch, task, relaunch


@pytest.mark.description(
    "A running executor whose ECS task stops gets one replacement on the same dispatch, and its task is requeued."
)
def test_stopped_executor_is_replaced_and_its_task_requeued(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, 0)
    close_attempt = Mock()
    monkeypatch.setattr(dispatch_control.RemoteGraderRepository, "close_attempt", close_attempt)
    reservation = SandboxBuildReservation(
        task_row_id=task.id,
        attempt_started_at=task.started_at,
        phase_dispatch_id=dispatch.id,
        phase_token=uuid4(),
        executor_dispatch_id=dispatch.id,
        accepted_at=task.started_at,
        pool_id="local",
        target_id="local",
        sandbox_class="docker",
        requested_vcpu=1,
        requested_memory=1,
        requested_disk=1,
        requested_gpu=0,
    )
    session.add(reservation)
    session.commit()
    first_attempt = task.started_at.replace(tzinfo=None)

    assert dispatch_recovery.reconcile_dispatches_once() == 1

    session.expire_all()
    relaunch.assert_called_once()
    close_attempt.assert_called_once()
    assert task.started_at > first_attempt
    assert task.started_at == dispatch.created_at
    assert dispatch.status == ExecutorDispatchStatus.QUEUED
    assert dispatch.ecs_task_arn == REPLACEMENT_ARN
    assert dispatch.relaunch_count == 1
    assert reservation.phase_dispatch_id is None
    assert dispatch.invocation_key_digest is None
    assert session.get(ExecutorDispatchPayload, dispatch.id) is not None
    assert task.status == TaskStatus.PENDING
    [error] = _errors(session, task)
    assert error.retry_scheduled is True
    assert error.cause_code == "ECS_TASK_STOPPED"


@pytest.mark.description(
    "A relaunch keeps only the tasks its dispatch still owns, and a task already retried on a newer executor stays there."
)
def test_relaunch_drops_tasks_retried_on_a_newer_executor(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, _relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, 0)
    retried_at = datetime.now(UTC) - timedelta(minutes=1)
    retried = Task(
        org_id=task.org_id,
        benchmark=task.benchmark,
        task_id="retried-elsewhere",
        status=TaskStatus.IN_PROGRESS,
        started_at=retried_at,
    )
    dispatch.created_at = task.started_at
    dispatch.assigned_task_ids = [task.task_id, retried.task_id]
    session.add_all([dispatch, retried])
    session.commit()
    newer = ExecutorDispatch.model_validate(
        dispatch.model_dump(exclude={"id", "ecs_task_arn", "relaunch_count"})
        | {"assigned_task_ids": [retried.task_id], "created_at": retried_at}
    )
    assert dispatch_control._runs_attempt(dispatch, retried) is False

    assert dispatch_recovery.reconcile_dispatches_once() == 1

    session.expire_all()
    assert dispatch.assigned_task_ids == [task.task_id]
    assert dispatch.created_at > retried_at.replace(tzinfo=None)
    assert dispatch_control._runs_attempt(dispatch, retried) is False
    assert dispatch_control._runs_attempt(newer, retried) is True
    assert retried.status == TaskStatus.IN_PROGRESS
    assert _errors(session, retried) == []


@pytest.mark.description(
    "A stopped executor whose task already used its 3 retries ends the task in ERROR with no relaunch."
)
def test_stopped_executor_at_the_cap_is_not_replaced(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, AUTO_RETRY_LIMIT)

    assert dispatch_recovery.reconcile_dispatches_once() == 1

    session.expire_all()
    relaunch.assert_not_called()
    assert dispatch.status == ExecutorDispatchStatus.FAILED
    assert task.status == TaskStatus.ERROR
    assert _errors(session, task)[-1].retry_scheduled is False


@pytest.mark.description(
    "A dispatch already relaunched 3 times is not relaunched again: its started and never-started tasks end in ERROR."
)
def test_dispatch_at_its_relaunch_cap_fails_every_task(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(
        session, example_benchmark_object, monkeypatch, 0, relaunch_count=AUTO_RETRY_LIMIT
    )
    never_started = Task(
        org_id=task.org_id,
        benchmark=task.benchmark,
        task_id="never-started",
        status=TaskStatus.PENDING,
        started_at=task.started_at,
    )
    dispatch.assigned_task_ids = [task.task_id, never_started.task_id]
    session.add_all([dispatch, never_started])
    session.commit()

    assert dispatch_recovery.reconcile_dispatches_once() == 1

    session.expire_all()
    relaunch.assert_not_called()
    assert dispatch.status == ExecutorDispatchStatus.FAILED
    assert task.status == TaskStatus.ERROR
    assert never_started.status == TaskStatus.ERROR
    assert example_benchmark_object.status == BenchmarkStatus.ERROR
    assert session.get(ExecutorDispatchPayload, dispatch.id) is None


@pytest.mark.description(
    "A replacement ECS never starts leaves the dispatch unclaimable, and the claim window ends the run."
)
def test_replacement_that_never_launches_ends_at_the_claim_window(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, 0)
    relaunch.side_effect = RuntimeError("ECS throttled")

    assert dispatch_recovery.reconcile_dispatches_once() == 0
    assert dispatch_recovery.reconcile_dispatches_once() == 0

    session.expire_all()
    assert relaunch.call_count == 2
    assert dispatch.status == ExecutorDispatchStatus.QUEUED
    assert dispatch.ecs_task_arn is None
    assert dispatch.claim_deadline_at is not None
    assert task.status == TaskStatus.PENDING

    dispatch.claim_deadline_at = datetime.now(UTC) - timedelta(seconds=1)
    session.add(dispatch)
    session.commit()
    dispatch_recovery.reconcile_dispatches_once()

    session.expire_all()
    assert dispatch.status == ExecutorDispatchStatus.FAILED
    assert task.status == TaskStatus.ERROR
    assert example_benchmark_object.status == BenchmarkStatus.ERROR
    assert session.get(ExecutorDispatchPayload, dispatch.id) is None


@pytest.mark.description(
    "A replacement launch that fails, or whose task is not recorded, is retried on the next pass until it is recorded."
)
def test_failed_replacement_launch_is_retried_next_pass(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, 0)
    relaunch.side_effect = [RuntimeError("ECS throttled"), REPLACEMENT_ARN]

    assert dispatch_recovery.reconcile_dispatches_once() == 0
    assert dispatch_recovery.reconcile_dispatches_once() == 1

    session.expire_all()
    assert relaunch.call_count == 2
    assert dispatch.status == ExecutorDispatchStatus.QUEUED
    assert dispatch.ecs_task_arn == REPLACEMENT_ARN
    assert dispatch.relaunch_count == 1
    assert task.status == TaskStatus.PENDING
    assert [error.retry_scheduled for error in _errors(session, task)] == [True]


@pytest.mark.description(
    "An executor that stops after every task finished but before the run is scored is replaced, so the replacement scores the run instead of failing it."
)
def test_executor_stopped_after_its_tasks_finished_is_replaced_to_score_the_run(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, 0)
    task.status = TaskStatus.FINISHED
    task.finished_at = datetime.now(UTC)
    session.add(task)
    session.commit()

    assert dispatch_recovery.reconcile_dispatches_once() == 1

    session.expire_all()
    benchmark = session.get(Benchmark, example_benchmark_object.id)
    relaunch.assert_called_once()
    assert dispatch.status == ExecutorDispatchStatus.QUEUED
    assert dispatch.ecs_task_arn == REPLACEMENT_ARN
    assert dispatch.assigned_task_ids == ["jax-speedrun-gpu"]
    assert benchmark is not None and benchmark.status == BenchmarkStatus.IN_PROGRESS
    assert task.status == TaskStatus.FINISHED
    assert _errors(session, task) == []


@pytest.mark.description(
    "An executor claimed before relaunch shipped has no saved payload, so it is not replaced and its task ends in ERROR at once."
)
def test_executor_without_a_saved_payload_is_not_replaced(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, 0)
    payload = session.get(ExecutorDispatchPayload, dispatch.id)
    assert payload is not None
    session.delete(payload)
    session.commit()

    assert dispatch_recovery.reconcile_dispatches_once() == 1

    session.expire_all()
    benchmark = session.get(Benchmark, example_benchmark_object.id)
    relaunch.assert_not_called()
    assert dispatch.status == ExecutorDispatchStatus.FAILED
    assert task.status == TaskStatus.ERROR
    assert benchmark is not None and benchmark.status == BenchmarkStatus.ERROR
    [error] = _errors(session, task)
    assert error.retry_scheduled is False


@pytest.mark.description(
    "Two Tracker servers that see the same stopped executor at once launch one replacement, and the run stays in progress."
)
def test_two_trackers_seeing_one_stopped_executor_launch_one_replacement(
    control_postgres_session: Session, example_benchmark_object: Benchmark, monkeypatch: MonkeyPatch
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, 0)
    describe = dispatch_recovery.describe_executor_tasks
    other_tracker_ran = []

    def describe_after_the_other_tracker_acts(arns: list[str]) -> dict[str, object]:
        if not other_tracker_ran:
            other_tracker_ran.append(True)
            assert dispatch_recovery.reconcile_dispatches_once() == 1
        return describe(arns)

    monkeypatch.setattr(dispatch_recovery, "describe_executor_tasks", describe_after_the_other_tracker_acts)

    dispatch_recovery.reconcile_dispatches_once()

    session.expire_all()
    benchmark = session.get(Benchmark, example_benchmark_object.id)
    relaunch.assert_called_once()
    assert dispatch.status == ExecutorDispatchStatus.QUEUED
    assert dispatch.ecs_task_arn == REPLACEMENT_ARN
    assert dispatch.relaunch_count == 1
    assert benchmark is not None and benchmark.status == BenchmarkStatus.IN_PROGRESS
    assert task.status == TaskStatus.PENDING
    assert len(_errors(session, task)) == 1


def _interrupted(task_ids: list[str]) -> RunFailure:
    return RunFailure(
        error_message="Run was interrupted",
        producer="tracker",
        operation="process_benchmark",
        error_type=asyncio.CancelledError.__name__,
        category=FailureCategory.CANCELLED,
        cause_code=None,
        task_ids=task_ids,
        fingerprint=None,
    )


@pytest.mark.description(
    "An executor stopped through AWS reports its interruption without failing the run, so the stopped task is relaunched."
)
@pytest.mark.parametrize("report", ["run_error", "cancellation"])
@pytest.mark.asyncio
async def test_aws_stopped_executor_leaves_its_run_for_the_relaunch(
    control_postgres_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
    bound_controls: Callable[..., dict[str, object]],
    report: str,
) -> None:
    session = control_postgres_session
    dispatch, task, relaunch = _stopped_ecs_dispatch(session, example_benchmark_object, monkeypatch, 0)
    run_control = bound_controls(example_benchmark_object, session=session, dispatch_id=dispatch.id)["run_control"]
    assert isinstance(run_control, RunControl)

    if report == "run_error":
        decision = await run_control.commit_run_error(_interrupted([task.task_id]))
    else:
        session.refresh(task)
        assert task.started_at is not None
        decision = await run_control.record_cancellation({task.id: task.started_at}, [task.task_id])

    assert decision.committed is False
    session.expire_all()
    assert example_benchmark_object.status == BenchmarkStatus.IN_PROGRESS
    assert task.status == TaskStatus.IN_PROGRESS
    assert dispatch.status == ExecutorDispatchStatus.RUNNING
    assert session.get(ExecutorDispatchPayload, dispatch.id) is not None

    assert dispatch_recovery.reconcile_dispatches_once() == 1

    session.expire_all()
    relaunch.assert_called_once()
    assert task.status == TaskStatus.PENDING
    assert dispatch.ecs_task_arn == REPLACEMENT_ARN
    assert dispatch.relaunch_count == 1


@pytest.mark.description(
    "An interruption still fails the run when no relaunch can follow: a user stop, a local executor, or the cap."
)
@pytest.mark.parametrize("case", ["user_stop", "local_executor", "relaunch_cap"])
@pytest.mark.asyncio
async def test_interruption_without_a_possible_relaunch_is_recorded(
    control_postgres_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
    bound_controls: Callable[..., dict[str, object]],
    case: str,
) -> None:
    session = control_postgres_session
    dispatch, task, _relaunch = _stopped_ecs_dispatch(
        session,
        example_benchmark_object,
        monkeypatch,
        0,
        relaunch_count=AUTO_RETRY_LIMIT if case == "relaunch_cap" else 0,
    )
    if case == "user_stop":
        example_benchmark_object.status = BenchmarkStatus.STOPPING
    if case == "local_executor":
        dispatch.ecs_task_arn = None
    session.add_all([example_benchmark_object, dispatch])
    session.commit()
    run_control = bound_controls(example_benchmark_object, session=session, dispatch_id=dispatch.id)["run_control"]
    assert isinstance(run_control, RunControl)

    decision = await run_control.commit_run_error(_interrupted([task.task_id]))

    assert decision.committed is True
    session.expire_all()
    assert dispatch.status == ExecutorDispatchStatus.FAILED
    assert task.status == TaskStatus.ERROR
