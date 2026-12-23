import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from benchmark_service.client import BenchmarkServiceError
from sqlmodel import Session

from tracker.database.models import (
    Benchmark,
    BenchmarkStatus,
    Org,
    RetryMode,
    Task,
    TaskStatus,
)
from tracker.exceptions import InvalidRetryRequestError, TrackerServiceError
from tracker.executor.control_queue import is_reserved_queue_pool_id
from tracker.executor.dispatch_control import task_attempt_dispatch_id
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.repositories.sandbox_build_reservation import SandboxBuildReservationRepository
from tracker.repositories.scheduler import SchedulerRepository
from tracker.services.model_budgets.binding import has_managed_binding
from tracker.services.model_budgets.delivery import grant_proven_unaccepted, retire_attempt_authority
from tracker.services.runs.attempts import PriorAttempt, prior_attempts


class ShedTeardownPending(TrackerServiceError):
    pass


@dataclass(frozen=True)
class RetryState:
    task_ids: tuple[str, ...]
    version: str
    checkpoint_task_count: int
    held_build_task_ids: frozenset[str] = field(compare=False)
    attempts: tuple[PriorAttempt, ...] = field(default=(), compare=False)
    locked_tasks: tuple[Task, ...] = field(default=(), compare=False, repr=False)
    new_task_ids: tuple[str, ...] = field(default=(), compare=False, repr=False)

    @property
    def dispatch_task_ids(self) -> tuple[str, ...]:
        return tuple(task_id for task_id in self.task_ids if task_id not in self.held_build_task_ids)

    def needs_agent(self, retry_mode: RetryMode, *, queued_recovery: bool) -> bool:
        if not queued_recovery and retry_mode == RetryMode.FROM_SCRATCH:
            return bool(self.task_ids)
        return self.checkpoint_task_count != len(self.dispatch_task_ids)


def _retry_candidates(
    benchmark_row: Benchmark,
    session: Session,
    retry: bool,
    rerun_task_ids: list[str],
    org: Org,
    *,
    force: bool = False,
    for_update: bool = False,
) -> tuple[list[Task], list[str]]:
    existing_rows = BenchmarkRepository(session).retry_candidates(
        benchmark_row, retry, rerun_task_ids, force=force, for_update=for_update
    )
    if benchmark_row.arguments.regraded_from_run_id is not None and not rerun_task_ids:
        existing_rows = [task for task in existing_rows if task.eval_resume_state is not None]
    if any(
        binding.shed_stop_pending for task in existing_rows if (binding := task.model_budget_grant_binding) is not None
    ):
        raise ShedTeardownPending(
            "A task is awaiting sandbox teardown. Repeat the shed or force-stop before retrying the task."
        )
    existing_ids = {task.task_id for task in existing_rows}
    new_task_ids = [task_id for task_id in rerun_task_ids if task_id not in existing_ids]
    if benchmark_row.status == BenchmarkStatus.IN_PROGRESS and new_task_ids:
        raise InvalidRetryRequestError(
            f"{', '.join(new_task_ids)} cannot be retried while run {benchmark_row.id} is in progress because they are not in "
            + (
                "ERROR, STOPPED, or FINISHED status. Stop active tasks first before retrying them."
                if force
                else "ERROR or STOPPED status. Pass --force with --task-ids to retry FINISHED tasks, or stop active tasks first."
            )
        )
    return existing_rows, new_task_ids


def regrade_rerun_error(
    benchmark_row: Benchmark,
    session: Session,
    retry: bool,
    rerun_task_ids: list[str],
    org: Org,
    retry_mode: RetryMode,
    *,
    force: bool = False,
) -> str | None:
    if benchmark_row.arguments.regraded_from_run_id is None:
        return None
    if retry_mode == RetryMode.FROM_SCRATCH:
        return f"Run {benchmark_row.id} is a regrade run; retry_mode from_scratch would rerun the agent."
    rows, new_task_ids = _retry_candidates(benchmark_row, session, retry, rerun_task_ids, org, force=force)
    stateless = sorted([*new_task_ids, *(row.task_id for row in rows if row.eval_resume_state is None)])
    if stateless:
        return (
            f"Run {benchmark_row.id} is a regrade run with no saved evaluation state for {', '.join(stateless)}; "
            "only its regraded tasks can be retried."
        )
    return None


def _held_queued_builds(reservations: SandboxBuildReservationRepository, rows: list[Task]) -> frozenset[str]:
    builds = {(row.id, row.started_at): row.task_id for row in rows if row.status == TaskStatus.BUILDING}
    if not builds:
        return frozenset()
    owners = reservations.active_owners_for_tasks([row_id for row_id, _ in builds])

    return frozenset(
        builds[owner.task_row_id, owner.attempt_started_at]
        for owner in owners
        if (owner.task_row_id, owner.attempt_started_at) in builds
        and owner.accepted_at is not None
        and owner.phase_dispatch_id is not None
        and owner.phase_token is not None
    )


def prepare_retry_state(
    benchmark_row: Benchmark,
    session: Session,
    retry: bool,
    rerun_task_ids: list[str],
    org: Org,
    *,
    force: bool = False,
    queued_recovery: bool = False,
    for_update: bool = False,
) -> RetryState:
    if queued_recovery:
        rows = BenchmarkRepository(session).list_tasks_by_start(
            org.id,
            benchmark_row.id,
            [TaskStatus.PENDING, TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING],
            for_update=for_update,
        )
        new_task_ids: list[str] = []
        attempts: tuple[PriorAttempt, ...] = ()
    else:
        rows, new_task_ids = _retry_candidates(
            benchmark_row, session, retry, rerun_task_ids, org, force=force, for_update=for_update
        )
        attempts = prior_attempts(session, org, rows) if retry else ()
    version = json.dumps(
        {
            "dispatch": ExecutorDispatchRepository(session).latest_id(benchmark_row.id),
            "status": benchmark_row.status,
            "started_at": benchmark_row.started_at,
            "finished_at": benchmark_row.finished_at,
            "release": benchmark_row.current_execution_release_id,
            "name": benchmark_row.name,
            "destination": benchmark_row.custom_benchmark_service,
            "dataset": benchmark_row.arguments.dataset,
            "dataset_version": benchmark_row.arguments.dataset_version.model_dump()
            if benchmark_row.arguments.dataset_version
            else None,
            "queue_pool_id": benchmark_row.arguments.queue_pool_id,
            "properties": benchmark_row.arguments.model_dump(mode="json")["properties"],
            "project_gateway_secret_ref": benchmark_row.arguments.selected_project_gateway_secret_ref,
            "model_budget": benchmark_row.model_budget_binding.model_dump(mode="json")
            if benchmark_row.model_budget_binding is not None
            else None,
            "tasks": [(row.id, row.task_id, row.status, row.started_at, row.eval_resume_state) for row in rows],
        },
        default=str,
        sort_keys=True,
    )
    return RetryState(
        tuple([row.task_id for row in rows] + new_task_ids),
        version,
        checkpoint_task_count=sum(
            1
            for row in rows
            if row.eval_resume_state is not None and (not queued_recovery or row.status == TaskStatus.EVALUATING)
        ),
        held_build_task_ids=_held_queued_builds(SandboxBuildReservationRepository(session), rows)
        if queued_recovery
        else frozenset(),
        attempts=attempts,
        locked_tasks=tuple(rows) if for_update else (),
        new_task_ids=tuple(new_task_ids) if for_update else (),
    )


def retire_task_attempt(
    session: Session, benchmark: Benchmark, task: Task, *, preserve_budget: bool = False, unaccepted: bool = False
) -> None:
    started_at = task.started_at
    pool_id = benchmark.arguments.queue_pool_id
    if pool_id is not None and is_reserved_queue_pool_id(pool_id):
        SchedulerRepository(session).discard_admission_candidate(task.id, started_at)
    retire_attempt_authority(session, task, started_at, preserve_budget=preserve_budget, unaccepted=unaccepted)


def replace_task_attempt(
    session: Session, benchmark: Benchmark, task: Task, *, preserve_budget: bool = False, unaccepted: bool = False
) -> None:
    retire_task_attempt(session, benchmark, task, preserve_budget=preserve_budget, unaccepted=unaccepted)
    started_at = task.started_at
    now = datetime.now(UTC).replace(tzinfo=None) if started_at.tzinfo is None else datetime.now(started_at.tzinfo)
    task.started_at = max(now, started_at + timedelta(microseconds=1))


def handoff_queued_attempts(session: Session, benchmark: Benchmark, tasks: tuple[Task, ...]) -> None:
    dispatches = ExecutorDispatchRepository(session)
    scheduler = SchedulerRepository(session)
    reservations = SandboxBuildReservationRepository(session)
    for task in tasks:
        if task.status == TaskStatus.BUILDING:
            reservation = reservations.lock_active(task.id, task.started_at)
            unaccepted = grant_proven_unaccepted(task, reservation)
            if reservation is not None and reservation.accepted_at is None:
                reservation.released_at = scheduler.database_now().astimezone(UTC).replace(tzinfo=None)
                reservations.save(reservation)
            if unaccepted or (reservation is not None and reservation.accepted_at is None):
                replace_task_attempt(session, benchmark, task, unaccepted=unaccepted)
                task.status = TaskStatus.PENDING
                task.last_log_at = None
            continue
        if task.status == TaskStatus.EVALUATING:
            retire_task_attempt(session, benchmark, task, preserve_budget=task.model_budget_grant_binding is not None)
            continue
        if task.status != TaskStatus.PENDING:
            continue
        owner_id = task_attempt_dispatch_id(task)
        if owner_id is None:
            continue
        owner = dispatches.get(owner_id)
        assert owner is not None and owner.model_budget_scope is not None
        scope = owner.model_budget_scope
        if has_managed_binding(scope) and scope.binding != benchmark.model_budget_binding:
            replace_task_attempt(session, benchmark, task)
        else:
            scheduler.clear_admission_candidate(task.id, task.started_at, owner_id)


def reset_to_in_progress_status(
    benchmark_row: Benchmark,
    session: Session,
    current_state: RetryState,
    retry_mode: RetryMode,
    org: Org,
    verified_task_ids: list[str],
) -> list[str]:
    try:
        repository = BenchmarkRepository(session)
        existing_rows, new_task_ids = current_state.locked_tasks, current_state.new_task_ids
        if existing_rows or new_task_ids or benchmark_row.status != BenchmarkStatus.IN_PROGRESS:
            benchmark_row.publication_phase_dispatch_id = None
            benchmark_row.publication_phase_token = None
            benchmark_row.publication_phase_fingerprint = None
            benchmark_row.publication_status = None

        if not existing_rows and not new_task_ids:
            if benchmark_row.status != BenchmarkStatus.IN_PROGRESS:
                repository.delete_final_evaluation(benchmark_row)
                benchmark_row.status = BenchmarkStatus.IN_PROGRESS
                benchmark_row.finished_at = None
                repository.save(benchmark_row)
            return []

        repository.delete_final_evaluation(benchmark_row)

        if benchmark_row.status != BenchmarkStatus.IN_PROGRESS:
            benchmark_row.status = BenchmarkStatus.IN_PROGRESS
            benchmark_row.error_message = None
        benchmark_row.finished_at = None
        repository.save(benchmark_row)

        for task in existing_rows:
            resume_evaluation = retry_mode == RetryMode.AUTO and task.eval_resume_state is not None
            replace_task_attempt(
                session, benchmark_row, task, preserve_budget=resume_evaluation and task.status == TaskStatus.EVALUATING
            )
            task.status = TaskStatus.EVALUATING if resume_evaluation else TaskStatus.PENDING
            if task.status == TaskStatus.PENDING:
                task.credited_wall_deadline_at = None
                task.task_breakdown = None
            task.auto_retries_counted_from = task.started_at
            task.finished_at = None
            task.last_log_at = None
            task.build_phase_dispatch_id = None
            task.build_phase_token = None
            task.evaluation_phase_dispatch_id = None
            task.evaluation_phase_token = None
            if retry_mode == RetryMode.FROM_SCRATCH:
                task.eval_resume_state = None
            repository.save(task)

        repository.add_tasks(org.id, benchmark_row.id, new_task_ids)

        return verified_task_ids
    except (TrackerServiceError, BenchmarkServiceError):
        raise
    except Exception as e:
        raise TrackerServiceError(f"Unexpected error resuming run {benchmark_row.id}: {str(e)}") from e
