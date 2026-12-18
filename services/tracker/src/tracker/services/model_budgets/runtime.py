from uuid import UUID

from executor_protocol import ExecutorDispatchStatus
from tracker.clients.model_budget import budget_configured
from tracker.database.models import (
    Benchmark,
    ExecutorDispatch,
    Task,
    TaskStatus,
)
from tracker.executor.control_protocol import PhaseRef
from tracker.executor.control_queue import is_reserved_queue_pool_id, task_attempt_id
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.repositories.sandbox_build_reservation import SandboxBuildReservationRepository
from tracker.services.model_budgets.daytona import settle_daytona_first_create

_VERIFIED_PROVIDERS = frozenset({"daytona", "daytona_v2", "docker", "modal"})


def runtime_witness_requested(benchmark: Benchmark, task: Task) -> bool:
    binding = task.model_budget_grant_binding
    provider = benchmark.arguments.sandbox_provider
    pool_id = benchmark.arguments.queue_pool_id
    return (
        provider in _VERIFIED_PROVIDERS
        and (pool_id is None or is_reserved_queue_pool_id(pool_id))
        and task.status == TaskStatus.BUILDING
        and task.model_budget_grant_generation is not None
        and binding is not None
        and budget_configured()
        and binding.handoff.verified
        and binding.attempt_id == task_attempt_id(task.id, task.started_at)
    )


def record_build_sandbox(
    repository: ModelBudgetRepository,
    reservations: SandboxBuildReservationRepository,
    benchmark: Benchmark,
    dispatch: ExecutorDispatch,
    task_row_id: UUID,
    phase: PhaseRef,
    attempt_id: str,
    provider: str,
    sandbox_id: str,
) -> None:
    if provider != benchmark.arguments.sandbox_provider:
        return
    task = repository.lock_task_row(task_row_id)
    if (
        task is None
        or task.benchmark != benchmark.id
        or task.model_budget_dispatch_id != dispatch.id
        or (binding := task.model_budget_grant_binding) is None
        or binding.attempt_id != attempt_id
        or task_attempt_id(task.id, task.started_at) != attempt_id
        or task.model_budget_grant_generation is None
    ):
        return
    if binding.pending_replacement == phase.token:
        binding = binding.model_copy(update={"pending_replacement": None})
        task.model_budget_grant_binding = binding
    if not phase.runtime_witness or dispatch.status != ExecutorDispatchStatus.RUNNING:
        return
    if not runtime_witness_requested(benchmark, task):
        return
    pool_id = benchmark.arguments.queue_pool_id
    phase_dispatch_id = task.build_phase_dispatch_id
    current_phase_token = task.build_phase_token
    if pool_id is not None:
        reservation = reservations.lock_active(task.id, task.started_at)
        if reservation is None:
            return
        phase_dispatch_id = reservation.phase_dispatch_id
        current_phase_token = reservation.phase_token
    if phase_dispatch_id != dispatch.id or current_phase_token != phase.token:
        return
    generation = task.model_budget_grant_generation
    if provider == "daytona" and not settle_daytona_first_create(task, phase.token, sandbox_id):
        return
    if binding.runtime_witness_generation == generation:
        return
    task.model_budget_grant_binding = binding.model_copy(update={"runtime_witness_generation": generation})
