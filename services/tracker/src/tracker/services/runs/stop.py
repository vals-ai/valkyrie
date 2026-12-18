import asyncio
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID
from zoneinfo import ZoneInfo

import boto3
from botocore.config import Config
from sqlalchemy.engine import Connection, Engine
from sqlmodel import Session

from tracker.database.models import (
    Benchmark,
    BenchmarkStatus,
    Org,
    Task,
    TaskStatus,
)
from tracker.database.session import database_call
from tracker.exceptions import TrackerServiceError
from tracker.executor.control_queue import task_attempt_id
from tracker.executor.dispatch_control import (
    stop_unclaimed_dispatches,
    terminalize_active_dispatches,
)
from tracker.logging import get_logger
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.cost import CostRepository
from tracker.repositories.egress_policy import EgressPolicyRepository
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.repositories.remote_grader import RemoteGraderRepository
from tracker.services.benchmarks import explicit_concurrency_update, fetch_benchmark_row
from tracker.services.model_budgets.delivery import retire_never_started_shed_grant, retire_unaccepted_grant
from tracker.types import ModelBudgetGrantBinding

logger = get_logger(__name__)
_STOPPABLE_TASKS = [TaskStatus.PENDING, TaskStatus.BUILDING, TaskStatus.EVALUATING]
_FORCE_STOPPABLE_TASKS = [*_STOPPABLE_TASKS, TaskStatus.IN_PROGRESS]


@dataclass(frozen=True)
class PendingStop:
    execution_id: str
    required_id: str
    attempt_ids: set[str]
    replacement_pending: bool


@dataclass(frozen=True)
class ForceStopTargets:
    legacy_task_ids: list[str] | None
    pending: dict[str, PendingStop]
    legacy_inventory: tuple[set[str], set[str]] | None


def has_managed_stop_target(task: Task) -> bool:
    binding = task.model_budget_grant_binding
    return binding is not None and (task.status in _FORCE_STOPPABLE_TASKS or binding.shed_stop_pending)


def _retain_stopped_grant(session: Session, task: Task, binding: ModelBudgetGrantBinding) -> bool:
    if retire_never_started_shed_grant(session, task, binding) or retire_unaccepted_grant(session, task):
        return False
    task.model_budget_grant_binding = binding.model_copy(update={"shed_stop_pending": True})
    return True


def apply_stop_benchmark(
    benchmark_row: Benchmark,
    session: Session,
    force: bool,
    org: Org,
    task_ids: list[str] | None = None,
    *,
    managed_attempts: dict[str, str] | None = None,
) -> list[str]:
    fetch_benchmark_row(benchmark_row.id, session, org, for_update=True)
    stopped_unclaimed, task_arns = (
        stop_unclaimed_dispatches(session, benchmark_row) if task_ids is None else (False, [])
    )

    stoppable_statuses = _FORCE_STOPPABLE_TASKS if force else _STOPPABLE_TASKS

    repository = BenchmarkRepository(session)
    stopped = repository.stop_tasks(org.id, benchmark_row.id, stoppable_statuses, task_ids)
    for task in stopped:
        if managed_attempts is not None and (binding := task.model_budget_grant_binding) is not None:
            managed_attempts[task.task_id] = task_attempt_id(task.id, task.started_at)
            _retain_stopped_grant(session, task, binding)
        else:
            retire_unaccepted_grant(session, task)
    RemoteGraderRepository(session).close_stopped_tasks(benchmark_row.id)

    if force:
        stopped_attempts = None
        if task_ids:
            stopped_attempts = [
                task_attempt_id(task.id, task.started_at)
                for task in repository.list_tasks(org.id, benchmark_row.id, task_ids=task_ids)
            ]
        EgressPolicyRepository(session).revoke_attempts(benchmark_row.id, stopped_attempts)
        active_tasks = repository.count_tasks(
            org.id,
            benchmark_row.id,
            [TaskStatus.PENDING, TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING],
        )
        if active_tasks == 0:
            benchmark_row.status = BenchmarkStatus.STOPPED
            benchmark_row.finished_at = datetime.now(ZoneInfo("UTC"))
            task_arns.extend(terminalize_active_dispatches(session, benchmark_row.id))
            repository.save(benchmark_row)
    elif task_ids is None and (
        stopped
        or stopped_unclaimed
        or (
            benchmark_row.status == BenchmarkStatus.IN_PROGRESS
            and repository.count_tasks(org.id, benchmark_row.id, [TaskStatus.IN_PROGRESS]) > 0
        )
    ):
        if stopped_unclaimed and not ExecutorDispatchRepository(session).has_active(benchmark_row.id):
            benchmark_row.status = BenchmarkStatus.STOPPED
            benchmark_row.finished_at = datetime.now(ZoneInfo("UTC"))
        else:
            benchmark_row.status = BenchmarkStatus.STOPPING
        repository.save(benchmark_row)
    return task_arns


def apply_shed_benchmark(
    benchmark_row: Benchmark,
    concurrency: int,
    session: Session,
    org: Org,
    *,
    retired_without_sandbox: set[str] | None = None,
) -> list[str]:
    repository = BenchmarkRepository(session)
    active_count = repository.count_tasks(
        org.id, benchmark_row.id, [TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING]
    )
    shed_tasks = repository.lock_newest_tasks(
        org.id, benchmark_row.id, [TaskStatus.BUILDING, TaskStatus.IN_PROGRESS], max(active_count - concurrency, 0)
    )

    for task in shed_tasks:
        task.status = TaskStatus.STOPPED
        task.active_native_output = None
        RemoteGraderRepository(session).close_attempt(task.id, task_attempt_id(task.id, task.started_at))
        if (binding := task.model_budget_grant_binding) is not None:
            if not _retain_stopped_grant(session, task, binding) and retired_without_sandbox is not None:
                retired_without_sandbox.add(task.task_id)
    EgressPolicyRepository(session).revoke_attempts(
        benchmark_row.id, [task_attempt_id(task.id, task.started_at) for task in shed_tasks]
    )
    benchmark_row.arguments = benchmark_row.arguments.model_copy(update=explicit_concurrency_update(concurrency))
    repository.clear_capped_budget_waits(benchmark_row)
    repository.save(benchmark_row)
    return [task.task_id for task in shed_tasks]


def pending_shed_attempts(
    session: Session, org_id: UUID, benchmark_id: UUID, task_ids: list[str] | None = None
) -> dict[str, PendingStop]:
    pending = {}
    recorded = None
    for task in BenchmarkRepository(session).lock_tasks(
        org_id, benchmark_id, task_ids=task_ids, shed_stop_pending=True
    ):
        binding = task.model_budget_grant_binding
        assert binding is not None
        execution_id = task_attempt_id(task.id, task.started_at)
        required_id = execution_id if task.evaluation_phase_token is not None else binding.attempt_id
        attempt_ids = {binding.attempt_id, required_id}
        if binding.attempt_id != execution_id:
            if recorded is None:
                recorded = CostRepository(session).recorded_attempt_ids(benchmark_id)
            attempt_ids.update(
                key for key in recorded if key.startswith(f"{task.id.hex}-") and binding.attempt_id < key < execution_id
            )
        pending[task.task_id] = PendingStop(
            execution_id=execution_id,
            required_id=required_id,
            attempt_ids=attempt_ids,
            replacement_pending=binding.pending_replacement is not None,
        )
    return pending


def confirm_shed_stops(
    bind: Engine | Connection, org_id: UUID, benchmark_id: UUID, attempts: Mapping[str, str]
) -> None:
    with Session(bind) as session:
        for task in BenchmarkRepository(session).lock_tasks(
            org_id, benchmark_id, task_ids=list(attempts), shed_stop_pending=True
        ):
            if attempts[task.task_id] != task_attempt_id(task.id, task.started_at):
                continue
            binding = task.model_budget_grant_binding
            assert binding is not None
            task.model_budget_grant_binding = binding.model_copy(update={"shed_stop_pending": False})
        session.commit()


def commit_stop_benchmark(
    benchmark_row: Benchmark,
    session: Session,
    force: bool,
    org: Org,
    task_ids: list[str] | None,
    plan_force_stop: bool,
) -> tuple[list[str], ForceStopTargets]:
    try:
        managed_attempts: dict[str, str] = {}
        task_arns = apply_stop_benchmark(
            benchmark_row, session, force, org, task_ids, managed_attempts=managed_attempts if plan_force_stop else None
        )
        legacy_task_ids = task_ids
        pending = {}
        legacy_inventory = None
        if plan_force_stop:
            pending = pending_shed_attempts(session, org.id, benchmark_row.id, task_ids)
            managed_attempts.update({task_id: stop.execution_id for task_id, stop in pending.items()})
            if task_ids is not None:
                legacy_task_ids = [task_id for task_id in task_ids if task_id not in managed_attempts]
            elif managed_attempts:
                provider = benchmark_row.arguments.sandbox_provider
                costs = CostRepository(session)
                sandbox_ids = set(costs.sandbox_ids(benchmark_row.id, provider))
                managed_ids = set(managed_attempts.values())
                for stop in pending.values():
                    managed_ids.update(stop.attempt_ids)
                sandbox_ids.difference_update(costs.sandbox_ids(benchmark_row.id, provider, attempt_ids=managed_ids))
                attempt_ids = {
                    task_attempt_id(row_id, started_at)
                    for row_id, task_id, started_at, _ in BenchmarkRepository(session).task_attempts(
                        org.id, benchmark_row.id
                    )
                    if task_id not in managed_attempts
                }
                legacy_inventory = sandbox_ids, attempt_ids
        session.commit()
        return task_arns, ForceStopTargets(legacy_task_ids, pending, legacy_inventory)
    except Exception as e:
        raise TrackerServiceError(f"Unexpected error stopping run {benchmark_row.id}: {str(e)}") from e


async def stop_executor_tasks(task_arns: list[str]) -> None:
    if task_arns:
        ecs = boto3.client("ecs", config=Config(connect_timeout=3, read_timeout=8, retries={"max_attempts": 1}))
        for task_arn in task_arns:
            try:
                await asyncio.to_thread(
                    ecs.stop_task,
                    cluster=os.environ["EXECUTOR_RUNNER_CLUSTER"],
                    task=task_arn,
                    reason="Benchmark stopped before runner claim",
                )
            except Exception:
                logger.exception("Failed to stop unclaimed executor task %s", task_arn)


async def initiate_stop_benchmark(
    benchmark_row: Benchmark,
    session: Session,
    force: bool,
    org: Org,
    task_ids: list[str] | None = None,
) -> None:
    task_arns, _ = await database_call(
        lambda: commit_stop_benchmark(benchmark_row, session, force, org, task_ids, False)
    )
    await stop_executor_tasks(task_arns)
