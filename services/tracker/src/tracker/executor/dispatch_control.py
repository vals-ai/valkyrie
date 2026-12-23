from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlmodel import Session

from executor_protocol import (
    DATASET_VERSION_PROTOCOL_VERSION,
    DEFAULT_EXECUTOR_DISPATCH_CLAIM_TIMEOUT_SECONDS,
    EXACT_AGENT_PROTOCOL_VERSION,
    MANAGED_EXECUTION_PROTOCOL_VERSION,
    MODEL_BUDGET_PROTOCOL_VERSION,
    RESERVED_QUEUE_PROTOCOL_VERSION,
    SHARED_POOL_QUEUE_PROTOCOL_VERSION,
    ExecutorDispatchStatus,
)
from tracker.clients.model_budget import budget_configured
from tracker.database.models import (
    Benchmark,
    ErrorResult,
    ExecutorDispatch,
    ExecutorRelease,
    Task,
)
from tracker.domain import BenchmarkStatus, ExecutorDispatchKind, FailureCategory, TaskStatus
from tracker.exceptions import ExecutionAuthorityRevoked, TrackerServiceError
from tracker.executor.control_queue import is_reserved_queue_pool_id, reserved_queue_pool_id, task_attempt_id
from tracker.executor.release_control import (
    ReleaseControlError,
    create_executor_dispatch,
    lock_executor_admission,
    pin_benchmark_to_release,
    resolve_current_execution_release,
    select_active_release,
)
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.repositories.remote_grader import RemoteGraderRepository
from tracker.services.failures import AUTO_RETRY_LIMIT
from tracker.services.model_budgets.delivery import reset_attempt_budget, retire_unaccepted_grant
from tracker.services.model_budgets.policy import (
    BudgetState,
    dispatch_budget_keys,
    preflight_after_rollback,
    snapshot_scope_budget_state,
)

REQUEUED_AWAITING_LAUNCH = "ExecutorRequeued"
DISPATCH_CLAIM_WINDOW = timedelta(seconds=DEFAULT_EXECUTOR_DISPATCH_CLAIM_TIMEOUT_SECONDS)
_ACTIVE_DISPATCH_STATUSES = (
    ExecutorDispatchStatus.QUEUED,
    ExecutorDispatchStatus.RUNNING,
)


class EnqueueFailureResolution(str, Enum):
    FAILED = "FAILED"
    DELIVERED = "DELIVERED"
    SUPERSEDED = "SUPERSEDED"


def _require_managed_execution_release(release: ExecutorRelease) -> None:
    if release.protocol_version not in {
        MANAGED_EXECUTION_PROTOCOL_VERSION,
        DATASET_VERSION_PROTOCOL_VERSION,
        RESERVED_QUEUE_PROTOCOL_VERSION,
        SHARED_POOL_QUEUE_PROTOCOL_VERSION,
        EXACT_AGENT_PROTOCOL_VERSION,
        MODEL_BUDGET_PROTOCOL_VERSION,
    }:
        raise ReleaseControlError("Activate an executor release that supports managed runs")


def _require_shared_pool_release(release: ExecutorRelease) -> None:
    if release.protocol_version not in {
        SHARED_POOL_QUEUE_PROTOCOL_VERSION,
        EXACT_AGENT_PROTOCOL_VERSION,
        MODEL_BUDGET_PROTOCOL_VERSION,
    }:
        raise ReleaseControlError("Activate an executor release that supports shared pool admission")


def _require_compatible_release(benchmark: Benchmark, release: ExecutorRelease) -> None:
    if benchmark.arguments.contract.agent_release is not None and release.protocol_version not in {
        EXACT_AGENT_PROTOCOL_VERSION,
        MODEL_BUDGET_PROTOCOL_VERSION,
    }:
        raise ReleaseControlError("Activate an executor release that supports exact agent selections")
    if benchmark.arguments.dataset_version is not None and release.protocol_version not in {
        DATASET_VERSION_PROTOCOL_VERSION,
        RESERVED_QUEUE_PROTOCOL_VERSION,
        SHARED_POOL_QUEUE_PROTOCOL_VERSION,
        EXACT_AGENT_PROTOCOL_VERSION,
        MODEL_BUDGET_PROTOCOL_VERSION,
    }:
        raise ReleaseControlError("Activate an executor release that supports pinned dataset versions")
    if benchmark.arguments.environment == "aws":
        _require_managed_execution_release(release)
    queue_pool_id = benchmark.arguments.queue_pool_id
    if queue_pool_id is not None:
        _require_shared_pool_release(release)
    binding = benchmark.model_budget_binding
    if (
        queue_pool_id is None
        and binding is not None
        and binding.managed
        and release.protocol_version != MODEL_BUDGET_PROTOCOL_VERSION
    ):
        raise ReleaseControlError("Activate an executor release that supports Model Budget admission")


def validate_managed_execution_release(session: Session) -> None:
    _require_managed_execution_release(select_active_release(session))


def admit_start_dispatch(
    session: Session,
    *,
    benchmark: Benchmark,
    dispatch_id: UUID,
    task_ids: list[str] | None = None,
) -> ExecutorDispatch:
    with session.no_autoflush:
        release = select_active_release(session, for_share=True)
    _require_compatible_release(benchmark, release)
    queue_pool_id = benchmark.arguments.queue_pool_id
    if queue_pool_id is not None:
        benchmark.arguments = benchmark.arguments.model_copy(
            update={"queue_pool_id": reserved_queue_pool_id(queue_pool_id)}
        )
    pin_benchmark_to_release(benchmark, release)
    dispatch = create_executor_dispatch(
        benchmark.id,
        release,
        ExecutorDispatchKind.START,
        dispatch_id=dispatch_id,
        task_ids=task_ids,
    )
    ExecutorDispatchRepository(session).save(benchmark, dispatch)
    session.flush()
    return dispatch


def admit_recovery_dispatch(
    session: Session,
    *,
    benchmark: Benchmark,
    pre_action_status: BenchmarkStatus,
    dispatch_id: UUID,
    kind: ExecutorDispatchKind,
    task_ids: list[str] | None = None,
) -> ExecutorDispatch:
    with session.no_autoflush:
        lock_executor_admission(session)
        if pre_action_status == BenchmarkStatus.IN_PROGRESS:
            release = resolve_current_execution_release(session, benchmark, for_update=True)
        else:
            release = select_active_release(session, for_update=True)
    _require_compatible_release(benchmark, release)
    stored_pool_id = benchmark.arguments.queue_pool_id
    if stored_pool_id is not None and not is_reserved_queue_pool_id(stored_pool_id):
        raise ReleaseControlError("Legacy queued runs cannot use shared pool admission; start a new queued run")
    if pre_action_status != BenchmarkStatus.IN_PROGRESS:
        benchmark.current_execution_release_id = release.id
        benchmark.finished_at = None
        terminalize_active_dispatches(session, benchmark.id)

    dispatch = create_executor_dispatch(
        benchmark.id,
        release,
        kind,
        dispatch_id=dispatch_id,
        task_ids=task_ids,
    )
    ExecutorDispatchRepository(session).save(benchmark, dispatch)
    session.flush()
    return dispatch


def terminalize_active_dispatches(
    session: Session,
    benchmark_id: UUID,
    *,
    except_dispatch_id: UUID | None = None,
) -> list[str]:
    return ExecutorDispatchRepository(session).terminalize_active(
        benchmark_id, datetime.now(ZoneInfo("UTC")), except_dispatch_id=except_dispatch_id
    )


def dispatch_now(session: Session) -> datetime:
    return ExecutorDispatchRepository(session).now()


@dataclass(frozen=True)
class _DispatchError:
    error_message: str
    producer: str
    operation: str
    error_type: str
    category: FailureCategory
    cause_code: str | None = None


def stop_unclaimed_dispatches(session: Session, benchmark: Benchmark) -> tuple[bool, list[str]]:
    repository = ExecutorDispatchRepository(session)
    dispatches = repository.lock_queued(benchmark.id)
    arns = []
    for dispatch in dispatches:
        dispatch.status = ExecutorDispatchStatus.FAILED
        dispatch.finished_at = datetime.now(ZoneInfo("UTC"))
        dispatch.failure_reason = "STOPPED_BEFORE_CLAIM"
        repository.delete_payload(dispatch.id)
        if dispatch.ecs_task_arn is not None:
            arns.append(dispatch.ecs_task_arn)
    return bool(dispatches), arns


def _as_utc_naive(value: datetime) -> datetime:
    return value if value.tzinfo is None else value.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)


def _lists(dispatch: ExecutorDispatch, task: Task) -> bool:
    return dispatch.assigned_task_ids is None or task.task_id in dispatch.assigned_task_ids


def _runs_attempt(dispatch: ExecutorDispatch, task: Task) -> bool:
    if dispatch.assigned_task_ids is None:
        return True
    return task.task_id in dispatch.assigned_task_ids and _as_utc_naive(dispatch.created_at) >= _as_utc_naive(
        task.started_at
    )


def task_attempt_dispatch_id(task: Task) -> UUID | None:
    if task.status == TaskStatus.EVALUATING and task.evaluation_phase_dispatch_id is not None:
        return task.evaluation_phase_dispatch_id
    return task.model_budget_dispatch_id


def owns_task_attempt(dispatch_id: UUID, task: Task) -> bool:
    return task_attempt_dispatch_id(task) in (None, dispatch_id)


def owns_legacy_build_phase(dispatch_id: UUID, task: Task) -> bool:
    return (
        task.status == TaskStatus.BUILDING
        and task.build_phase_dispatch_id == dispatch_id
        and task.build_phase_token is not None
    )


def require_task_attempt_owner(dispatch_id: UUID, task: Task) -> None:
    if not owns_task_attempt(dispatch_id, task):
        raise ExecutionAuthorityRevoked("Task attempt authority changed")


def task_failure_dispatch_id(task: Task) -> UUID | None:
    owner_id = task_attempt_dispatch_id(task)
    if owner_id is None and task.status in (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING):
        return task.build_phase_dispatch_id
    return owner_id


def dispatch_can_grant_attempt(
    dispatch: ExecutorDispatch,
    task: Task,
    *,
    budget_state: BudgetState,
) -> bool:
    if not owns_task_attempt(dispatch.id, task):
        return False
    if not budget_configured() or budget_state is not BudgetState.ON:
        return True
    if task.model_budget_dispatch_id not in (None, dispatch.id):
        return False
    return task.model_budget_dispatch_id is not None or (
        task.status == TaskStatus.PENDING and _runs_attempt(dispatch, task)
    )


def preflight_dispatch_policies(session: Session, benchmark_ids: Collection[UUID]) -> dict[str, BudgetState]:
    if not budget_configured() or not benchmark_ids:
        return {}
    return preflight_after_rollback(
        dispatch_budget_keys(ExecutorDispatchRepository(session).active_budget_scopes(benchmark_ids)), session
    )


def unowned_pending_task_ids(session: Session, benchmark: Benchmark, states: Mapping[str, BudgetState]) -> list[str]:
    if benchmark.status != BenchmarkStatus.IN_PROGRESS:
        return []
    pending = BenchmarkRepository(session).pending_tasks(benchmark)
    if not pending:
        return []
    dispatches = ExecutorDispatchRepository(session).list_for_benchmark(benchmark.id)
    if not dispatches:
        return []
    unowned: list[str] = []
    active_dispatches = {
        dispatch.id: dispatch for dispatch in dispatches if dispatch.status in _ACTIVE_DISPATCH_STATUSES
    }
    for task in pending:
        assigned = task_attempt_dispatch_id(task)
        if assigned is not None:
            if assigned not in active_dispatches:
                unowned.append(task.task_id)
            continue
        runners = [dispatch for dispatch in dispatches if _runs_attempt(dispatch, task)]
        owners = runners or [dispatch for dispatch in dispatches if _lists(dispatch, task)]
        if not any(
            owner.id in active_dispatches
            and dispatch_can_grant_attempt(
                owner, task, budget_state=snapshot_scope_budget_state(owner.model_budget_scope, states)
            )
            for owner in owners
        ):
            unowned.append(task.task_id)
    return unowned


def _unlisted(session: Session, benchmark: Benchmark, tasks: Sequence[Task]) -> list[Task]:
    dispatches = ExecutorDispatchRepository(session).list_for_benchmark(benchmark.id)
    active = [dispatch for dispatch in dispatches if dispatch.status in _ACTIVE_DISPATCH_STATUSES]
    return [task for task in tasks if dispatches and not any(_lists(dispatch, task) for dispatch in active)]


def fail_unlisted_pending_tasks(session: Session, benchmark: Benchmark) -> list[str]:
    repository = BenchmarkRepository(session)
    unlisted = _unlisted(session, benchmark, repository.pending_tasks(benchmark))
    if not unlisted or repository.lock_by_id(benchmark.id).status != BenchmarkStatus.IN_PROGRESS:
        return []
    now = datetime.now(ZoneInfo("UTC"))
    failed = _unlisted(
        session,
        benchmark,
        repository.lock_tasks(
            benchmark.org_id, benchmark.id, task_ids=[task.task_id for task in unlisted], statuses=[TaskStatus.PENDING]
        ),
    )
    for task in failed:
        attempt_id = task_attempt_id(task.id, task.started_at)
        repository.save(
            ErrorResult(
                org_id=task.org_id,
                task=task.id,
                attempt_id=attempt_id,
                error_message="No active executor dispatch lists this task",
                producer="executor_dispatch",
                operation="dispatch_reconciliation",
                error_type="ExecutorDispatchMissing",
                category=FailureCategory.INFRASTRUCTURE,
                cause_code="NO_ACTIVE_DISPATCH",
                retry_scheduled=False,
            )
        )
        RemoteGraderRepository(session).close_attempt(task.id, attempt_id)
        retire_unaccepted_grant(session, task)
        task.status = TaskStatus.ERROR
        task.finished_at = now
    return [task.task_id for task in failed]


def _terminalize_dispatch_tasks(
    session: Session,
    *,
    benchmark: Benchmark,
    dispatch: ExecutorDispatch,
    task_ids: list[str],
    error: _DispatchError,
    finished_at: datetime,
    states: Mapping[str, BudgetState],
    auto_retry: bool = False,
    retry_attempt_at: datetime | None = None,
) -> tuple[bool, bool]:
    siblings = ExecutorDispatchRepository(session).list_active_siblings(benchmark.id, dispatch.id)
    running_sibling_ids = {sibling.id for sibling in siblings if sibling.status == ExecutorDispatchStatus.RUNNING}
    created_at = _as_utc_naive(dispatch.created_at)
    repository = BenchmarkRepository(session)
    requeued = False
    for task, reservation_owner in repository.lock_runnable_tasks(
        benchmark, task_ids, dispatch, enforce_model_budget=budget_configured()
    ):
        owner = task_failure_dispatch_id(task)
        if owner is not None and (task.status == TaskStatus.IN_PROGRESS or task_attempt_dispatch_id(task) is not None):
            if owner != dispatch.id:
                continue
        else:
            if (owner or reservation_owner) in running_sibling_ids:
                continue
            owned_evaluation = task.status == TaskStatus.EVALUATING and _as_utc_naive(task.started_at) == created_at
            if not owned_evaluation and any(
                _runs_attempt(sibling, task)
                and (
                    task.status not in (TaskStatus.PENDING, TaskStatus.BUILDING)
                    or dispatch_can_grant_attempt(
                        sibling, task, budget_state=snapshot_scope_budget_state(sibling.model_budget_scope, states)
                    )
                )
                for sibling in siblings
            ):
                continue
        if auto_retry and task.status == TaskStatus.PENDING:
            requeued = True
            continue
        prior_retries = repository.count_auto_retries(task.id) if auto_retry else 0
        retry = auto_retry and prior_retries < AUTO_RETRY_LIMIT
        message = error.error_message
        if auto_retry and not retry:
            message = f"Automatic retry limit ({AUTO_RETRY_LIMIT}) exhausted. {message}"
        repository.save(
            ErrorResult(
                org_id=task.org_id,
                task=task.id,
                attempt_id=task_attempt_id(task.id, task.started_at),
                error_message=message,
                producer=error.producer,
                operation=error.operation,
                error_type=error.error_type,
                category=error.category,
                cause_code=error.cause_code,
                retry_scheduled=retry,
                failed_attempt_number=prior_retries + 1 if auto_retry else None,
            )
        )
        RemoteGraderRepository(session).close_attempt(task.id, task_attempt_id(task.id, task.started_at))
        if retry:
            assert retry_attempt_at is not None
            if task.status != TaskStatus.EVALUATING or task.eval_resume_state is None:
                if not retire_unaccepted_grant(session, task):
                    reset_attempt_budget(session, task, task.started_at)
                task.status = TaskStatus.PENDING
                task.task_breakdown = None
            task.started_at = retry_attempt_at
            task.last_log_at = None
            task.build_phase_dispatch_id = None
            task.build_phase_token = None
            task.evaluation_phase_dispatch_id = None
            task.evaluation_phase_token = None
            requeued = True
            continue
        retire_unaccepted_grant(session, task)
        task.status = TaskStatus.ERROR
        task.finished_at = finished_at
    return bool(siblings), requeued


def record_dispatch_failure(
    session: Session,
    *,
    benchmark_id: UUID,
    dispatch_id: UUID,
    task_ids: list[str],
    error_message: str,
    producer: str,
    operation: str,
    error_type: str,
    category: FailureCategory,
    states: Mapping[str, BudgetState],
    cause_code: str | None = None,
    failure_reason: str | None = None,
    dispatch_status: ExecutorDispatchStatus = ExecutorDispatchStatus.RUNNING,
    expired_before: datetime | None = None,
    ecs_task_arn: str | None = None,
    claim_expired_before: datetime | None = None,
    auto_retry: bool = False,
) -> bool:
    return (
        _record_dispatch_stop(
            session,
            benchmark_id=benchmark_id,
            dispatch_id=dispatch_id,
            task_ids=task_ids,
            states=states,
            error=_DispatchError(error_message, producer, operation, error_type, category, cause_code),
            failure_reason=failure_reason,
            dispatch_status=dispatch_status,
            expired_before=expired_before,
            ecs_task_arn=ecs_task_arn,
            claim_expired_before=claim_expired_before,
            auto_retry=auto_retry,
            relaunch=False,
        )
        is not DispatchStop.UNCHANGED
    )


def awaits_relaunch(session: Session, benchmark: Benchmark, dispatch_id: UUID) -> bool:
    if benchmark.status != BenchmarkStatus.IN_PROGRESS:
        return False
    dispatch = ExecutorDispatchRepository(session).lock(
        dispatch_id, benchmark_id=benchmark.id, status=ExecutorDispatchStatus.RUNNING
    )
    return (
        dispatch is not None
        and dispatch.ecs_task_arn is not None
        and dispatch.relaunch_count < AUTO_RETRY_LIMIT
        and ExecutorDispatchRepository(session).payload(dispatch.id) is not None
    )


class DispatchStop(Enum):
    UNCHANGED = "unchanged"
    FAILED = "failed"
    RELAUNCH = "relaunch"


def requeue_stopped_dispatch(
    session: Session,
    *,
    benchmark_id: UUID,
    dispatch_id: UUID,
    task_ids: list[str],
    stopped_task_arn: str,
    error_message: str,
    error_type: str,
    states: Mapping[str, BudgetState],
) -> DispatchStop:
    return _record_dispatch_stop(
        session,
        benchmark_id=benchmark_id,
        dispatch_id=dispatch_id,
        task_ids=task_ids,
        states=states,
        error=_DispatchError(
            error_message,
            "executor_dispatch",
            "dispatch_reconciliation",
            error_type,
            FailureCategory.INFRASTRUCTURE,
            "ECS_TASK_STOPPED",
        ),
        failure_reason="ECS_TASK_STOPPED",
        dispatch_status=ExecutorDispatchStatus.RUNNING,
        expired_before=None,
        ecs_task_arn=stopped_task_arn,
        claim_expired_before=None,
        auto_retry=True,
        relaunch=True,
    )


def _record_dispatch_stop(
    session: Session,
    *,
    benchmark_id: UUID,
    dispatch_id: UUID,
    task_ids: list[str],
    error: _DispatchError,
    states: Mapping[str, BudgetState],
    failure_reason: str | None,
    dispatch_status: ExecutorDispatchStatus,
    expired_before: datetime | None,
    ecs_task_arn: str | None,
    claim_expired_before: datetime | None,
    auto_retry: bool,
    relaunch: bool,
) -> DispatchStop:
    benchmark = BenchmarkRepository(session).lock_by_id(benchmark_id)
    dispatch = ExecutorDispatchRepository(session).lock(
        dispatch_id,
        benchmark_id=benchmark_id,
        status=dispatch_status,
        expired_before=expired_before,
        claim_expired_before=claim_expired_before,
        ecs_task_arn=ecs_task_arn,
    )
    if dispatch is None:
        return DispatchStop.UNCHANGED
    if relaunch and ExecutorDispatchRepository(session).payload(dispatch.id) is None:
        relaunch = False
        auto_retry = False

    now = datetime.now(ZoneInfo("UTC"))
    retry_attempt_at = max(_as_utc_naive(now), _as_utc_naive(dispatch.created_at) + timedelta(microseconds=1))
    unfinished = bool(
        BenchmarkRepository(session).lock_runnable_tasks(
            benchmark, task_ids, dispatch, enforce_model_budget=budget_configured()
        )
    )
    sibling_active, requeued = _terminalize_dispatch_tasks(
        session,
        benchmark=benchmark,
        dispatch=dispatch,
        task_ids=task_ids,
        error=error,
        finished_at=now,
        states=states,
        auto_retry=auto_retry
        and benchmark.status == BenchmarkStatus.IN_PROGRESS
        and (not relaunch or dispatch.relaunch_count < AUTO_RETRY_LIMIT),
        retry_attempt_at=retry_attempt_at,
    )
    finalize_only = (
        relaunch
        and not unfinished
        and not sibling_active
        and benchmark.status == BenchmarkStatus.IN_PROGRESS
        and dispatch.relaunch_count < AUTO_RETRY_LIMIT
    )
    if relaunch and (requeued or finalize_only):
        from tracker.repositories.scheduler import SchedulerRepository

        SchedulerRepository(session).handoff_dispatch_phases(dispatch.id)
        if dispatch.assigned_task_ids is not None:
            created_at = _as_utc_naive(dispatch.created_at)
            moved = {
                task.task_id
                for task in BenchmarkRepository(session).list_tasks_by_id_for_benchmark(
                    benchmark.id, dispatch.assigned_task_ids
                )
                if created_at < _as_utc_naive(task.started_at) != retry_attempt_at
            }
            dispatch.assigned_task_ids = [task_id for task_id in dispatch.assigned_task_ids if task_id not in moved]
        dispatch.created_at = retry_attempt_at
        dispatch.last_relaunch_reason = REQUEUED_AWAITING_LAUNCH
        dispatch.status = ExecutorDispatchStatus.QUEUED
        dispatch.ecs_task_arn = None
        dispatch.invocation_key_digest = None
        dispatch.claim_receipt_at = None
        dispatch.lease_expires_at = None
        dispatch.claim_deadline_at = now + DISPATCH_CLAIM_WINDOW
        return DispatchStop.RELAUNCH
    dispatch.status = ExecutorDispatchStatus.FAILED
    dispatch.finished_at = now
    if failure_reason is not None:
        dispatch.failure_reason = failure_reason
    ExecutorDispatchRepository(session).delete_payload(dispatch.id)
    if not sibling_active and not requeued:
        if benchmark.status == BenchmarkStatus.IN_PROGRESS:
            benchmark.status = BenchmarkStatus.ERROR
            benchmark.finished_at = now
            benchmark.error_message = error.error_message
        elif benchmark.status == BenchmarkStatus.STOPPING:
            benchmark.status = BenchmarkStatus.STOPPED
            benchmark.finished_at = now
    return DispatchStop.FAILED


def resolve_enqueue_failure(
    session: Session,
    *,
    benchmark_id: UUID,
    dispatch_id: UUID,
    task_ids: list[str],
    states: Mapping[str, BudgetState],
    error_message: str = "Executor dispatch enqueue failed",
) -> EnqueueFailureResolution:
    benchmark = BenchmarkRepository(session).lock_by_id(benchmark_id)
    dispatch = ExecutorDispatchRepository(session).lock(dispatch_id, benchmark_id=benchmark_id)
    if dispatch is None:
        raise TrackerServiceError(f"Executor dispatch {dispatch_id} not found")

    if dispatch.status != ExecutorDispatchStatus.QUEUED:
        session.rollback()
        if dispatch.started_at is not None or dispatch.status == ExecutorDispatchStatus.FINISHED:
            return EnqueueFailureResolution.DELIVERED
        return EnqueueFailureResolution.SUPERSEDED

    now = datetime.now(ZoneInfo("UTC"))
    error = _DispatchError(
        error_message,
        "executor_dispatch",
        "enqueue",
        "ExecutorDispatchEnqueueError",
        FailureCategory.INFRASTRUCTURE,
    )
    dispatch.status = ExecutorDispatchStatus.FAILED
    dispatch.finished_at = now
    dispatch.failure_reason = error_message
    ExecutorDispatchRepository(session).delete_payload(dispatch.id)
    sibling_active, _requeued = _terminalize_dispatch_tasks(
        session, benchmark=benchmark, dispatch=dispatch, task_ids=task_ids, error=error, finished_at=now, states=states
    )
    if benchmark.status == BenchmarkStatus.IN_PROGRESS and not sibling_active:
        benchmark.status = BenchmarkStatus.ERROR
        benchmark.finished_at = now
        benchmark.error_message = error.error_message
    session.commit()
    return EnqueueFailureResolution.FAILED
