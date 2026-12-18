from collections.abc import Callable
from datetime import UTC, datetime
from enum import Enum, auto
from typing import Literal
from uuid import UUID

from model_budget_wire import StartupHistoryFinish
from sqlalchemy import event
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import SessionTransaction
from sqlmodel import Session

from tracker.clients import model_budget as budget_client
from tracker.database.models import Benchmark, SandboxBuildReservation, Task, TaskStatus
from tracker.executor.control_protocol import PhaseRef
from tracker.executor.control_queue import task_attempt_id
from tracker.logging import get_logger
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.repositories.remote_grader import RemoteGraderRepository
from tracker.repositories.sandbox_build_reservation import SandboxBuildReservationRepository
from tracker.services.model_budgets.admission import (
    BudgetAttempt,
    bound_attempt,
    mark_budget_wait,
    next_grant_generation,
    reserve_permission,
)
from tracker.services.model_budgets.daytona import (
    begin_daytona_create,
    daytona_first_create_begun,
    offer_daytona_create,
    reopen_daytona_create,
    taint_daytona_create,
)
from tracker.services.model_budgets.policy import publish_policy_updates, report_quota_pauses
from tracker.services.model_budgets.runtime import runtime_witness_requested
from tracker.types import ModelBudgetDispatchScope, ModelBudgetGrantBinding, ModelBudgetGrantHandoff

logger = get_logger(__name__)


def record_model_grant(
    task: Task,
    attempt: BudgetAttempt,
    *,
    dispatch_id: UUID,
    valid_until: datetime,
) -> int:
    assert attempt.model_key is not None and attempt.workload_key is not None
    assert attempt.gateway_source is not None and attempt.gateway_minter_id is not None
    task.model_budget_dispatch_id = dispatch_id
    task.model_budget_grant_generation = next_grant_generation(task, attempt.attempt_id)
    task.model_budget_grant_binding = ModelBudgetGrantBinding(
        attempt_id=attempt.attempt_id,
        model_key=attempt.model_key,
        workload_key=attempt.workload_key,
        gateway_source=attempt.gateway_source,
        gateway_minter_id=attempt.gateway_minter_id,
        handoff=ModelBudgetGrantHandoff(
            dispatch_id=dispatch_id,
            valid_until=valid_until,
            verified=False,
            phase_delivery="open",
            first_build=task.model_budget_grant_generation == 1
            and task.credited_wall_deadline_at is None
            and task.model_budget_direct_grant_token is None
            and task.build_phase_token is None,
        ),
    )
    return task.model_budget_grant_generation


def record_direct_grant(
    task: Task,
    attempt: BudgetAttempt,
    dispatch_id: UUID,
    grant_token: UUID,
    valid_until: datetime,
    *,
    daytona: bool,
    first_phase: bool,
) -> int:
    generation = record_model_grant(task, attempt, dispatch_id=dispatch_id, valid_until=valid_until)
    if daytona:
        offer_daytona_create(task, first_phase=first_phase)
    mark_budget_wait(task, None)
    task.model_budget_direct_grant_token = grant_token
    task.build_phase_dispatch_id = dispatch_id
    task.build_phase_token = None
    return generation


def grant_handoff_pending(task: Task) -> bool:
    binding = task.model_budget_grant_binding
    return binding is not None and not binding.handoff.verified


def grant_proven_unaccepted(task: Task, reservation: SandboxBuildReservation | None) -> bool:
    binding = task.model_budget_grant_binding
    return (
        binding is not None
        and not binding.shed_stop_pending
        and binding.attempt_id == task_attempt_id(task.id, task.started_at)
        and task.model_budget_grant_generation == 1
        and not binding.handoff.verified
        and binding.handoff.phase_delivery == "open"
        and task.build_phase_token is None
        and (
            (reservation is not None and reservation.accepted_at is None and reservation.phase_token is None)
            or (reservation is None and task.model_budget_direct_grant_token is not None)
        )
    )


def retire_unaccepted_grant(session: Session, task: Task) -> bool:
    if task.model_budget_grant_binding is None:
        return False
    reservation = SandboxBuildReservationRepository(session).lock_active(task.id, task.started_at)
    if not grant_proven_unaccepted(task, reservation):
        return False
    if reservation is not None:
        reservation.released_at = datetime.now(UTC)
    reset_attempt_budget(session, task, task.started_at, unaccepted=True)
    return True


def model_budget_build_has_runtime(task: Task) -> bool:
    return (
        task.status == TaskStatus.BUILDING
        and (binding := task.model_budget_grant_binding) is not None
        and binding.handoff.verified
        and binding.attempt_id == task_attempt_id(task.id, task.started_at)
        and binding.runtime_witness_generation is not None
        and binding.runtime_witness_generation == task.model_budget_grant_generation
    )


def _confirm_delivery_deadline(
    session: Session,
    task: Task,
    binding: ModelBudgetGrantBinding,
    generation: int,
    valid_until: datetime,
    database_now: Callable[[], datetime],
    lock_current_task: Callable[[], Task | None],
) -> datetime | str | None:
    if database_now() <= valid_until:
        return valid_until
    return reserve_permission(
        session,
        task,
        bound_attempt(task, binding),
        binding.handoff.dispatch_id,
        database_now=database_now,
        lock_current_task=lock_current_task,
        reconfirm_generation=generation,
    )


def matching_grant_binding(task: Task, dispatch_id: UUID) -> ModelBudgetGrantBinding | None:
    binding = task.model_budget_grant_binding
    if (
        binding is not None
        and binding.handoff.dispatch_id == dispatch_id
        and binding.attempt_id == task_attempt_id(task.id, task.started_at)
    ):
        return binding
    return None


def _pristine_build(task: Task, binding: ModelBudgetGrantBinding) -> bool:
    return (
        binding.attempt_id == task_attempt_id(task.id, task.started_at)
        and binding.handoff.verified
        and binding.handoff.first_build
        and binding.runtime_witness_generation is None
    )


def _release_shed_build_reservation(session: Session, task: Task) -> None:
    reservation = SandboxBuildReservationRepository(session).lock_active(task.id, task.started_at)
    if reservation is not None:
        reservation.phase_dispatch_id = None
        reservation.phase_token = None
        reservation.released_at = datetime.now(UTC)


def retire_never_started_shed_grant(session: Session, task: Task, binding: ModelBudgetGrantBinding) -> bool:
    if not _pristine_build(task, binding) or binding.handoff.phase_delivery not in ("open", "unstarted"):
        return False
    _release_shed_build_reservation(session, task)
    return True


def record_unstarted_build(task: Task, dispatch_id: UUID) -> bool:
    binding = matching_grant_binding(task, dispatch_id)
    if (
        binding is None
        or not (_pristine_build(task, binding) or binding.pending_replacement is not None)
        or not isinstance(binding.handoff.phase_delivery, UUID)
        or not (task.status == TaskStatus.BUILDING or (task.status == TaskStatus.STOPPED and binding.shed_stop_pending))
    ):
        return False
    task.model_budget_grant_binding = binding.model_copy(
        update={
            "handoff": binding.handoff.model_copy(update={"phase_delivery": "unstarted"}),
            "pending_replacement": None,
            "shed_stop_pending": binding.shed_stop_pending and not binding.handoff.first_build,
        }
    )
    return True


def begin_unmanaged_direct_phase(
    task: Task, dispatch_id: UUID, token: UUID, delivery_id: UUID, new_phase: bool
) -> bool:
    binding = matching_grant_binding(task, dispatch_id)
    if binding is None:
        return False
    if new_phase:
        _record_delivery(task, binding, token, delivery_id, first_build=False)
        return True
    pending = binding.pending_replacement == token
    delivery = binding.handoff.phase_delivery
    if (pending or _pristine_build(task, binding)) and delivery not in (delivery_id, "sealed", "unstarted"):
        _set_phase_delivery(task, binding, "sealed")
    return pending


def verify_grant_handoff(
    session: Session,
    task: Task,
    dispatch_id: UUID,
    *,
    database_now: Callable[[], datetime],
    lock_current_task: Callable[[], Task | None],
) -> bool | None:
    binding = matching_grant_binding(task, dispatch_id)
    if binding is None:
        return False
    handoff = binding.handoff
    generation = task.model_budget_grant_generation
    assert generation is not None and not handoff.verified
    valid_until = _confirm_delivery_deadline(
        session, task, binding, generation, handoff.valid_until, database_now, lock_current_task
    )
    if valid_until is None:
        return None
    if isinstance(valid_until, str):
        mark_budget_wait(task, valid_until)
        return False
    mark_budget_wait(task, None)
    task.model_budget_grant_binding = binding.model_copy(
        update={"handoff": handoff.model_copy(update={"valid_until": valid_until, "verified": True})}
    )
    return True


class GrantDelivery(Enum):
    REVOKED = auto()
    WAIT = auto()
    CONFIRM_UNSTARTED = auto()


def stopped_replacement(task: Task, dispatch_id: UUID, delivery_id: UUID) -> bool:
    binding = matching_grant_binding(task, dispatch_id)
    return (
        task.status == TaskStatus.STOPPED
        and binding is not None
        and binding.shed_stop_pending
        and binding.handoff.phase_delivery == delivery_id
        and binding.pending_replacement is not None
    )


def record_interrupted_delivery(session: Session, task: Task, dispatch_id: UUID, delivery_id: UUID) -> bool:
    binding = matching_grant_binding(task, dispatch_id)
    if (
        binding is None
        or binding.handoff.phase_delivery != delivery_id
        or not record_unstarted_build(task, dispatch_id)
    ):
        return False
    _release_shed_build_reservation(session, task)
    return True


def _set_phase_delivery(task: Task, binding: ModelBudgetGrantBinding, delivery: Literal["open", "sealed"]) -> None:
    task.model_budget_grant_binding = binding.model_copy(
        update={
            "handoff": binding.handoff.model_copy(update={"phase_delivery": delivery}),
            "pending_replacement": None if delivery == "open" else binding.pending_replacement,
        }
    )


def _record_delivery(
    task: Task, binding: ModelBudgetGrantBinding, phase_token: UUID, owner: UUID, *, first_build: bool
) -> None:
    task.model_budget_grant_binding = binding.model_copy(
        update={
            "handoff": binding.handoff.model_copy(update={"phase_delivery": owner, "first_build": first_build}),
            "pending_replacement": None if first_build else phase_token,
        }
    )


def _claim_grant_delivery(
    session: Session, task: Task, phase_token: UUID, delivery_id: UUID, *, daytona_first_create: bool
) -> UUID:
    binding = task.model_budget_grant_binding
    assert binding is not None and binding.handoff.verified
    first_build = binding.handoff.first_build and binding.handoff.phase_delivery == "open"
    _record_delivery(task, binding, phase_token, delivery_id, first_build=first_build)
    ModelBudgetRepository(session).record_outcome(task.id, binding, adopted=True)
    if daytona_first_create:
        begin_daytona_create(task, phase_token, worker_supports_witness=True)
    return delivery_id


def finish_grant_delivery(
    session: Session,
    benchmark: Benchmark,
    task: Task,
    dispatch_id: UUID,
    generation: int,
    phase_token: UUID,
    *,
    delivery_id: UUID,
    new_phase: bool,
    daytona_first_create: bool,
    lock_current_task: Callable[[], Task | None],
    database_now: Callable[[], datetime],
) -> PhaseRef | GrantDelivery:
    daytona = benchmark.arguments.sandbox_provider == "daytona"
    daytona_first_create = daytona and daytona_first_create

    def phase(first_create: bool, handoff: ModelBudgetGrantHandoff) -> PhaseRef:
        return PhaseRef(
            token=phase_token,
            runtime_witness=first_create or (not daytona and runtime_witness_requested(benchmark, task)),
            replacement=not handoff.first_build,
        )

    current: Task | None = task
    owner = None
    if new_phase:
        owner = _claim_grant_delivery(
            session, task, phase_token, delivery_id, daytona_first_create=daytona_first_create
        )
        session.commit()
        current = lock_current_task()
    valid_until = None
    while current is not None:
        if stopped_replacement(current, dispatch_id, delivery_id):
            return GrantDelivery.CONFIRM_UNSTARTED
        binding = matching_grant_binding(current, dispatch_id)
        if (
            current.status == TaskStatus.STOPPED
            and owner is not None
            and binding is not None
            and binding.handoff.first_build
            and binding.handoff.phase_delivery == owner
            and current.model_budget_grant_generation == generation
            and record_unstarted_build(current, dispatch_id)
        ):
            _release_shed_build_reservation(session, current)
            session.commit()
            return GrantDelivery.REVOKED
        if (
            current.status not in (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)
            or binding is None
            or not binding.handoff.verified
            or binding.handoff.phase_delivery == "unstarted"
            or current.model_budget_grant_generation != generation
        ):
            break
        handoff = binding.handoff
        running = current.status != TaskStatus.BUILDING or model_budget_build_has_runtime(current)
        if not running:
            confirmation = _confirm_delivery_deadline(
                session,
                current,
                binding,
                generation,
                valid_until or handoff.valid_until,
                database_now,
                lock_current_task,
            )
            if confirmation is None:
                current = lock_current_task()
                continue
            if isinstance(confirmation, str):
                mark_budget_wait(current, confirmation)
                if handoff.phase_delivery == owner:
                    _set_phase_delivery(current, binding, "open")
                    reopen_daytona_create(current, phase_token)
                session.commit()
                return GrantDelivery.WAIT
            valid_until = confirmation
        refreshed = valid_until is not None and valid_until != handoff.valid_until
        if refreshed:
            handoff = handoff.model_copy(update={"valid_until": valid_until})
            binding = binding.model_copy(update={"handoff": handoff})
            current.model_budget_grant_binding = binding
        had_wait = refreshed or current.admission_wait_reason is not None
        mark_budget_wait(current, None)
        if handoff.phase_delivery == owner or (
            binding.pending_replacement == phase_token and handoff.phase_delivery == delivery_id
        ):
            first_create = not running and daytona_first_create and daytona_first_create_begun(current, phase_token)
            if had_wait:
                session.commit()
            return phase(first_create, handoff)
        if handoff.phase_delivery == "open" and not running:
            owner = _claim_grant_delivery(
                session, current, phase_token, delivery_id, daytona_first_create=daytona_first_create
            )
        else:
            tainted = taint_daytona_create(current, phase_token)
            if handoff.phase_delivery == "sealed" and not tainted:
                if had_wait:
                    session.commit()
                return phase(False, handoff)
            _set_phase_delivery(current, binding, "sealed")
        session.commit()
        current = lock_current_task()
    return GrantDelivery.REVOKED


def record_attempt_finish(
    session: Session, task: Task, started_at: datetime, benchmark_name: str, scope: ModelBudgetDispatchScope | None
) -> None:
    binding = task.model_budget_grant_binding
    if (binding is not None and binding.shed_stop_pending) or not budget_client.budget_configured():
        return
    attempt_id = task_attempt_id(task.id, started_at)
    if attempt_id != task_attempt_id(task.id, task.started_at):
        return
    if binding is not None:
        session.flush([task])
        assert task.phase_started_at is not None
        ModelBudgetRepository(session).record_finish(task.id, binding.attempt_id, task.phase_started_at)
        return
    eligible = scope.binding if scope is not None and scope.inference_settings_attested else None
    if (
        eligible is None
        or eligible.model_key is None
        or eligible.gateway_source is None
        or eligible.gateway_minter_id is None
        or not eligible.workload_key.startswith("workload:v1:")
        or scope is None
        or scope.selected_model != eligible.model_key
        or scope.agent_model not in (None, eligible.model_key)
    ):
        return
    session.flush([task])
    if task.finished_at is None:
        return
    try:
        with session.begin_nested():
            ModelBudgetRepository(session).record_finish(
                task.id,
                attempt_id,
                task.finished_at.replace(tzinfo=UTC) if task.finished_at.tzinfo is None else task.finished_at,
                StartupHistoryFinish(
                    model_key=eligible.model_key,
                    workload_key=eligible.workload_key,
                    benchmark_name=benchmark_name,
                    gateway_source=eligible.gateway_source,
                    gateway_minter_id=eligible.gateway_minter_id,
                    started_at=started_at.replace(tzinfo=UTC) if started_at.tzinfo is None else started_at,
                ),
            )
    except (SQLAlchemyError, ValueError):
        logger.exception("Could not record startup history for a finished attempt")


def reset_attempt_budget(
    session: Session, task: Task, started_at: datetime, *, preserve_dispatch: bool = False, unaccepted: bool = False
) -> None:
    binding = task.model_budget_grant_binding
    if (
        unaccepted
        and binding is not None
        and not binding.shed_stop_pending
        and task.model_budget_grant_generation == 1
        and binding.attempt_id == task_attempt_id(task.id, started_at) == task_attempt_id(task.id, task.started_at)
    ):
        ModelBudgetRepository(session).record_outcome(task.id, binding, adopted=False)
    task.model_budget_grant_generation = None
    task.model_budget_grant_binding = None
    task.model_budget_direct_grant_token = None
    if not preserve_dispatch:
        task.model_budget_dispatch_id = None
    task.admission_wait_reason = None


def retire_attempt_authority(
    session: Session,
    task: Task,
    started_at: datetime,
    *,
    preserve_budget: bool = False,
    preserve_dispatch: bool = False,
    unaccepted: bool = False,
) -> None:
    RemoteGraderRepository(session).close_attempt(task.id, task_attempt_id(task.id, started_at))
    if not preserve_budget:
        reset_attempt_budget(session, task, started_at, preserve_dispatch=preserve_dispatch, unaccepted=unaccepted)


def _publish_committed_policy_updates(session: Session) -> None:
    if not session.in_nested_transaction():
        publish_policy_updates(session)
        report_quota_pauses(session.info.pop("model_budget_quota_pauses", {}))


def _discard_uncommitted_policy_updates(session: Session, transaction: SessionTransaction) -> None:
    if transaction.parent is None:
        session.info.pop("model_budget_policy_updates", None)
        session.info.pop("model_budget_quota_pauses", None)


event.listen(Session, "after_commit", _publish_committed_policy_updates)
event.listen(Session, "after_transaction_end", _discard_uncommitted_policy_updates)
