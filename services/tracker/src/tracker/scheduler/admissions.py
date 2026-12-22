from collections.abc import Callable, Iterator, Mapping
from datetime import datetime
from uuid import UUID

from benchmark_service import SandboxCapacity
from sqlmodel import Session

from tracker.clients.model_budget import budget_configured
from tracker.database.models import SandboxAdmissionCandidate, Task, TaskStatus
from tracker.domain import BudgetWaitReason
from tracker.executor.control_store import dispatch_is_live
from tracker.executor.dispatch_control import dispatch_can_grant_attempt
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.repositories.scheduler import SchedulerRepository
from tracker.services.model_budgets.admission import BudgetAttempt, BudgetHeadWait, attempt_identity, mark_budget_wait
from tracker.services.model_budgets.delivery import record_model_grant, retire_attempt_authority
from tracker.services.model_budgets.policy import (
    BudgetState,
    budget_controls_concurrency,
    budget_scope_wait,
    fence_budget_off,
    scope_budget_keys,
    scope_budget_state,
)
from tracker.types import ModelBudgetDispatchScope


def budget_policy_keys(repository: SchedulerRepository, pool_id: str, *, uncapped_only: bool = False) -> set[str]:
    if not budget_configured():
        return set()
    return {
        key
        for _, scope in repository.pool_budget_scopes(pool_id, uncapped_only=uncapped_only)
        for key in scope_budget_keys(scope)
    }


def uncapped_budget_runs(repository: SchedulerRepository, pool_id: str, states: Mapping[str, BudgetState]) -> set[UUID]:
    if not budget_configured():
        return set()
    rows = repository.default_concurrency_scopes(pool_id)
    return {
        run_id
        for run_id, scope in rows
        if scope_budget_state(scope, lambda key: states.get(key, BudgetState.UNREACHABLE)) is BudgetState.ON
    }


def retire_expired_grants(session: Session, pool_id: str) -> None:
    SchedulerRepository(session).expire_unaccepted_grants(
        pool_id,
        lambda task, previous: retire_attempt_authority(
            session, task, previous, preserve_dispatch=True, unaccepted=True
        ),
    )


def retire_abandoned_builds(session: Session, pool_id: str, now: datetime) -> None:
    SchedulerRepository(session).reset_abandoned_builds(
        pool_id, now, lambda task, previous: retire_attempt_authority(session, task, previous, preserve_dispatch=True)
    )


def grant_prepared_tasks(
    session: Session,
    pool_id: str,
    capacities: Mapping[tuple[str, str], SandboxCapacity],
    capacity_read_at: datetime,
    limit: int,
    reserve_permission: Callable[[Task, BudgetAttempt, UUID, Callable[[], Task | None]], datetime | str | None],
    states: Mapping[str, BudgetState],
    *,
    claim_limit: Callable[[], int],
    can_start: Callable[[int, bool], bool],
    waits: dict[UUID, BudgetHeadWait],
) -> int:
    if limit <= 0:
        return 0
    repository = SchedulerRepository(session)
    enforce = budget_configured()
    uncapped_runs = uncapped_budget_runs(repository, pool_id, states)
    statement = repository.admission_candidate_statement(pool_id, uncapped_runs)
    waited = False

    def state_for_key(key: str) -> BudgetState:
        return states.get(key, BudgetState.UNREACHABLE)

    def state_for(scope: ModelBudgetDispatchScope | None) -> BudgetState:
        return scope_budget_state(scope, state_for_key)

    def active_keys(scope: ModelBudgetDispatchScope | None) -> set[str]:
        return {key for key in scope_budget_keys(scope) if state_for_key(key) is not BudgetState.OFF}

    def packed(size: int) -> Iterator[SandboxAdmissionCandidate]:
        blocked_quotas: set[str] = set()

        def skip(candidate: SandboxAdmissionCandidate) -> bool:
            dispatch_id = candidate.executor_dispatch_id
            if blocked_quotas and any(quota in blocked_quotas for _, _, quota, _ in policies.get(dispatch_id, ())):
                return True
            wait = waits.get(dispatch_id)
            if wait is None or wait.task_id != candidate.task_row_id or wait.started_at != candidate.attempt_started_at:
                return False
            if wait.reason in (BudgetWaitReason.QUOTA, BudgetWaitReason.UNREACHABLE):
                blocked_quotas.update(quota for _, _, quota, _ in wait.policies)
            return True

        waiting = [(dispatch_id, wait.task_id, wait.started_at) for dispatch_id, wait in waits.items()]
        return repository.packed_admission_candidates(
            pool_id, capacities, capacity_read_at, size, statement, skip=skip, waiting=waiting
        )

    def attempt_key(candidate: SandboxAdmissionCandidate) -> tuple[UUID, datetime, UUID]:
        return candidate.task_row_id, candidate.attempt_started_at, candidate.executor_dispatch_id

    def lock_head(
        key: tuple[UUID, datetime, UUID],
    ) -> tuple[SandboxAdmissionCandidate, Task, ModelBudgetDispatchScope | None, BudgetState] | None:
        if claim_limit() <= 0:
            return None
        task_id, started_at, dispatch_id = key
        runs = repository.lock_admission_runs([task_id], refresh=True)
        dispatches, _ = repository.lock_admission_dispatches([dispatch_id], runs.keys(), load_scopes=True)
        dispatch = dispatches.get(dispatch_id)
        if dispatch is None:
            return None
        task = repository.lock_pending_admission_task(task_id, started_at)
        if task is None:
            return None
        candidate = next(packed(1), None)
        if candidate is None or attempt_key(candidate) != key:
            return None
        benchmark = runs[dispatch.benchmark_id]
        scope = dispatch.model_budget_scope
        state = state_for(scope)
        if state is BudgetState.ON and not dispatch_is_live(dispatch, repository.database_now):
            return None
        if not dispatch_can_grant_attempt(dispatch, task, budget_state=state):
            return None
        if benchmark.id in uncapped_runs and not budget_controls_concurrency(benchmark, state):
            return None
        return candidate, task, scope, state

    granted_count = processed = 0
    keys_by_dispatch = (
        {dispatch_id: active_keys(scope) for dispatch_id, scope in repository.pool_budget_scopes(pool_id)}
        if enforce
        else {}
    )
    off_dispatches = {dispatch_id for dispatch_id, keys in keys_by_dispatch.items() if not keys}
    model_keys = {key for keys in keys_by_dispatch.values() for key in keys}
    enabled = ModelBudgetRepository(session).enabled_quota_policies(model_keys) if model_keys else {}
    policies = {
        dispatch_id: frozenset((key, state_for_key(key), *enabled.get(key, (key, None))) for key in keys)
        for dispatch_id, keys in keys_by_dispatch.items()
    }

    for dispatch_id, cached in tuple(waits.items()):
        if cached.policies != policies.get(dispatch_id):
            del waits[dispatch_id]

    def defer(task: Task, dispatch_id: UUID, reason: str) -> None:
        nonlocal waited
        mark_budget_wait(task, reason)
        wait = BudgetHeadWait(task.id, task.started_at, policies[dispatch_id], reason)
        session.commit()
        waits[dispatch_id] = wait
        waited = True

    while processed < limit and can_start(processed, waited):
        remaining = limit - processed
        prefix: list[SandboxAdmissionCandidate] = []
        head = None
        for candidate in packed(remaining):
            if enforce and candidate.executor_dispatch_id not in off_dispatches:
                head = candidate
                break
            prefix.append(candidate)

        if prefix:
            available = min(remaining, claim_limit())
            if available <= 0:
                break
            runs = repository.lock_admission_runs([candidate.task_row_id for candidate in prefix], refresh=enforce)
            dispatches, locked_dispatches = repository.lock_admission_dispatches(
                [candidate.executor_dispatch_id for candidate in prefix], runs.keys(), load_scopes=enforce
            )
            if enforce:
                locked_dispatches = {
                    dispatch_id
                    for dispatch_id, dispatch in dispatches.items()
                    if state_for(dispatch.model_budget_scope) is BudgetState.OFF
                }
            selected = {(candidate.task_row_id, candidate.executor_dispatch_id) for candidate in prefix}
            eligible: list[SandboxAdmissionCandidate] = []
            for candidate in packed(available):
                if (
                    candidate.task_row_id,
                    candidate.executor_dispatch_id,
                ) not in selected or candidate.executor_dispatch_id not in locked_dispatches:
                    break
                eligible.append(candidate)
            if not eligible or not can_start(processed, waited):
                break
            claimed = repository.claim_pending_admissions(
                [(candidate.task_row_id, candidate.attempt_started_at) for candidate in eligible]
            )
            if not claimed:
                break
            granted = [
                candidate for candidate in eligible if (candidate.task_row_id, candidate.attempt_started_at) in claimed
            ]
            off_keys = (
                {
                    key
                    for dispatch_id in {candidate.executor_dispatch_id for candidate in granted}
                    for key in scope_budget_keys(dispatches[dispatch_id].model_budget_scope)
                }
                if enforce
                else set()
            )
            if not fence_budget_off(session, off_keys):
                session.rollback()
                break
            repository.record_build_reservations(pool_id, granted)
            processed += len(eligible)
            granted_count += len(granted)
            if head is None:
                break
            session.commit()
            continue

        if head is None:
            break
        key = attempt_key(head)
        task_id, started_at, dispatch_id = key
        if dispatch_id not in policies:
            break
        locked = lock_head(key)
        if locked is None:
            break
        candidate, task, scope, state = locked
        if wait := budget_scope_wait(state):
            defer(task, dispatch_id, wait)
            continue

        if not can_start(processed, waited):
            break
        processed += 1
        model_grant: tuple[BudgetAttempt, datetime] | None = None
        if state is BudgetState.ON:
            model_attempt = attempt_identity(scope, task, started_at)

            def lock_current_task() -> Task | None:
                nonlocal locked
                locked = lock_head(key)
                if locked is None:
                    return None
                _, current_task, current_scope, current_state = locked
                if (
                    current_state is not BudgetState.ON
                    or attempt_identity(current_scope, current_task, started_at) != model_attempt
                ):
                    locked = None
                    return None
                return current_task

            permission = reserve_permission(task, model_attempt, dispatch_id, lock_current_task)
            if locked is None:
                break
            candidate, task, _, _ = locked
            if permission is None:
                if task.status is TaskStatus.ERROR:
                    session.commit()
                    continue
                break
            if isinstance(permission, str):
                defer(task, dispatch_id, permission)
                processed -= 1
                continue
            model_grant = (model_attempt, permission)

        valid_until = model_grant[1] if model_grant is not None else None
        if not repository.claim_pending_admissions([(task_id, started_at)], valid_until=valid_until):
            if model_grant is None:
                break
            defer(task, dispatch_id, BudgetWaitReason.PENDING)
            processed -= 1
            continue
        if model_grant is None and not fence_budget_off(session, scope_budget_keys(scope)):
            session.rollback()
            break
        if model_grant is not None:
            model_attempt, valid_until = model_grant
            record_model_grant(task, model_attempt, dispatch_id=dispatch_id, valid_until=valid_until)
        repository.record_build_reservations(pool_id, [candidate])
        session.commit()
        granted_count += 1
    return granted_count
