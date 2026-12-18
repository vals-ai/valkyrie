from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from benchmark_service import SandboxReservationDemand
from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.exc import NoResultFound
from sqlmodel import Session

from executor_protocol import ExecutorDispatchStatus
from tracker.config import SANDBOX_BUILD_RATE_PER_MINUTE
from tracker.database.models import Benchmark, ExecutorAdmission, ExecutorDispatch, SandboxBuildReservation, Task
from tracker.database.session import get_session
from tracker.domain import BenchmarkStatus, TaskStatus
from tracker.exceptions import ExecutionAuthorityRevoked
from tracker.executor.control_protocol import AttemptRef, DispatchRef, PhaseRef
from tracker.executor.control_queue import (
    QueueAcceptRequest,
    QueueAttemptRequest,
    QueueBuildRequest,
    QueueBuildResponse,
    QueueClaimResponse,
    QueueEligibilityResponse,
    QueueOrphan,
    QueueOrphanResultRequest,
    QueueOrphansResponse,
    QueuePrepareRequest,
    QueueReadinessRequest,
    QueueReadinessResponse,
    QueueRequest,
    QueueRoundRequest,
    QueueRoundResponse,
    QueueStateResponse,
    QueueStatesRequest,
    QueueStatesResponse,
    QueueTimeResponse,
    is_reserved_queue_pool_id,
    queue_pool_lock_id,
    queued_sandbox_name,
)
from tracker.executor.control_store import (
    authenticated_invocation,
    complete_response,
    park_new_build_admission,
    require_dispatch_owner,
    require_task_phase_owner,
    verify_invocation,
)
from tracker.executor.dispatch_control import (
    dispatch_can_grant_attempt,
    owns_legacy_build_phase,
    owns_task_attempt,
    require_task_attempt_owner,
)
from tracker.executor.release_control import share_executor_admission
from tracker.repositories.advisory_lock import QueuePoolAdvisoryLock
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.repositories.sandbox_build_reservation import SandboxBuildReservationRepository
from tracker.repositories.scheduler import SchedulerRepository
from tracker.scheduler.admissions import budget_policy_keys, uncapped_budget_runs
from tracker.scheduler.store import GRANT_ACCEPTANCE_TIMEOUT
from tracker.services.model_budgets.admission import mark_budget_wait
from tracker.services.model_budgets.daytona import offer_daytona_create, taint_daytona_create
from tracker.services.model_budgets.delivery import (
    GrantDelivery,
    finish_grant_delivery,
    grant_handoff_pending,
    matching_grant_binding,
    record_unstarted_build,
    retire_attempt_authority,
    stopped_replacement,
    verify_grant_handoff,
)
from tracker.services.model_budgets.policy import (
    BudgetState,
    budget_scope_wait,
    preflight_after_rollback,
    preflight_dispatch,
    snapshot_scope_budget_state,
)

router = APIRouter(prefix="/executor-control/v1")
_RATE_WINDOW = timedelta(minutes=1)
_RETENTION = 2 * _RATE_WINDOW


def _utc_naive(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo is not None else value


def _owner(
    session: Session, request: Request, ref: DispatchRef, pool_id: str | None = None, *, lock: bool = True
) -> tuple[Benchmark, ExecutorDispatch, ExecutorAdmission]:
    invocation = authenticated_invocation(request)
    verify_invocation(session, invocation, ref, pool_id=pool_id)
    admission = share_executor_admission(session)
    if pool_id is None:
        benchmark = BenchmarkRepository(session).get_by_id(ref.benchmark_id, for_update=lock)
    else:
        benchmark = next(
            (row for row in BenchmarkRepository(session).lock_pool(pool_id) if row.id == ref.benchmark_id), None
        )
    if benchmark is None:
        raise HTTPException(status_code=403)
    dispatch = require_dispatch_owner(
        session, invocation.dispatch_id, invocation.invocation_key, lock=lock, require_live=True
    )
    if dispatch.benchmark_id != benchmark.id:
        raise HTTPException(status_code=403)
    return benchmark, dispatch, admission


def _cleanup_owner(session: Session, request: Request, ref: DispatchRef) -> Benchmark:
    invocation = authenticated_invocation(request)
    verify_invocation(session, invocation, ref)
    share_executor_admission(session)
    benchmark = BenchmarkRepository(session).lock_by_id(ref.benchmark_id)
    dispatch = require_dispatch_owner(
        session, invocation.dispatch_id, invocation.invocation_key, lock=True, require_live=False
    )
    if dispatch.benchmark_id != benchmark.id:
        raise HTTPException(status_code=403)
    return benchmark


def _queue_task(session: Session, attempt: AttemptRef, *, lock: bool = True) -> Task:
    repository = BenchmarkRepository(session)
    try:
        return (
            repository.lock_task_by_row_id(attempt.task_row_id)
            if lock
            else repository.task_by_row_id(attempt.task_row_id)
        )
    except NoResultFound as exc:
        raise HTTPException(status_code=404, detail="Task not found") from exc


def _require_attempt_identity(task: Task, attempt: AttemptRef, benchmark: Benchmark) -> None:
    if task.benchmark != benchmark.id or task.org_id != attempt.org_id or task.task_id != attempt.task_id:
        raise HTTPException(status_code=409, detail="Queue attempt identity differs")


def _attempt(session: Session, attempt: AttemptRef, benchmark: Benchmark, *, lock: bool = True) -> Task | None:
    task = _queue_task(session, attempt, lock=lock)
    _require_attempt_identity(task, attempt, benchmark)
    return task if task.started_at == attempt.started_at else None


def _pool(request: QueueRequest, benchmark: Benchmark) -> None:
    if benchmark.arguments.queue_pool_id != request.pool_id:
        raise ValueError("Queue pool differs from persisted execution")


def _budget(session: Session, request: QueueRequest) -> int | None:
    if not SANDBOX_BUILD_RATE_PER_MINUTE:
        return None
    repository = SchedulerRepository(session)
    return SANDBOX_BUILD_RATE_PER_MINUTE - repository.admissions_since(
        request.pool_id, repository.database_now() - _RATE_WINDOW
    )


def _waiting(session: Session, task: Task, benchmark: Benchmark) -> bool:
    return task.status == TaskStatus.PENDING and benchmark.status == BenchmarkStatus.IN_PROGRESS


def _claim_lock(session: Session, pool_id: str) -> None:
    QueuePoolAdvisoryLock(session).lock(pool_id)


def _preview_queue_owner(session: Session, request: Request, body: QueueRequest) -> ExecutorDispatch:
    invocation = authenticated_invocation(request)
    verify_invocation(session, invocation, body.ref, pool_id=body.pool_id)
    return require_dispatch_owner(
        session, invocation.dispatch_id, invocation.invocation_key, lock=False, require_live=True
    )


@router.post(
    "/queue-clock", response_model=QueueTimeResponse, description="Return the database clock for an owned queue pool."
)
def clock(body: QueueRequest, request: Request, session: Session = Depends(get_session)) -> QueueTimeResponse:
    benchmark, _, _ = _owner(session, request, body.ref, lock=False)
    _pool(body, benchmark)
    return complete_response(session, QueueTimeResponse(read_at=SchedulerRepository(session).database_now()))


@router.post(
    "/queue-eligibility",
    response_model=QueueEligibilityResponse,
    description="Return eligibility for an owned queued task attempt.",
)
def eligibility(
    body: QueueAttemptRequest, request: Request, session: Session = Depends(get_session)
) -> QueueEligibilityResponse:
    _preview_queue_owner(session, request, body)
    scheduler = SchedulerRepository(session)
    states = preflight_after_rollback(budget_policy_keys(scheduler, body.pool_id, uncapped_only=True), session)
    benchmark, _, _ = _owner(session, request, body.ref, lock=False)
    _pool(body, benchmark)
    task = _attempt(session, body.attempt, benchmark, lock=False)
    if task is None:
        return complete_response(session, QueueEligibilityResponse(eligible=None))
    eligible = scheduler.eligible_task_is(
        body.pool_id,
        task.id,
        body.attempt.started_at,
        limit=1,
        uncapped_runs=uncapped_budget_runs(scheduler, body.pool_id, states),
    )
    return complete_response(
        session,
        QueueEligibilityResponse(eligible=True if eligible else False if _waiting(session, task, benchmark) else None),
    )


@router.post(
    "/queue-round",
    response_model=QueueRoundResponse,
    description="Return the eligible waiters and admission budget for a queue pool.",
)
def round_waiters(
    body: QueueRoundRequest, request: Request, session: Session = Depends(get_session)
) -> QueueRoundResponse:
    scheduler = SchedulerRepository(session)
    states = {}
    if body.waiters:
        _preview_queue_owner(session, request, body)
        states = preflight_after_rollback(budget_policy_keys(scheduler, body.pool_id, uncapped_only=True), session)
    benchmark, _, _ = _owner(session, request, body.ref, lock=False)
    _pool(body, benchmark)
    waiting: list[UUID] = []
    for waiter in body.waiters:
        task = _attempt(session, waiter.attempt, benchmark, lock=False)
        if task is not None and _waiting(session, task, benchmark):
            waiting.append(task.id)
    eligible: set[UUID] = (
        scheduler.eligible_task_ids(
            body.pool_id, waiting, uncapped_runs=uncapped_budget_runs(scheduler, body.pool_id, states)
        )
        if waiting
        else set()
    )
    retries = (
        [
            waiter.attempt.task_row_id
            for waiter in body.waiters
            if not waiter.ready and waiter.attempt.task_row_id in eligible
        ]
        if body.retry_rejected
        else []
    )
    return complete_response(
        session,
        QueueRoundResponse(waiting=waiting, selected=list(eligible), retries=retries, budget=_budget(session, body)),
    )


@router.post(
    "/queue-prepare",
    response_model=QueueBuildResponse,
    description="Prepare a queued task attempt for sandbox admission.",
)
def prepare(body: QueuePrepareRequest, request: Request, session: Session = Depends(get_session)) -> QueueBuildResponse:
    states = preflight_dispatch(session, _preview_queue_owner(session, request, body))
    benchmark, dispatch, admission = _owner(session, request, body.ref)
    _pool(body, benchmark)
    park_new_build_admission(admission)
    task = _attempt(session, body.attempt, benchmark)
    state = snapshot_scope_budget_state(dispatch.model_budget_scope, states)
    if task is None or not dispatch_can_grant_attempt(dispatch, task, budget_state=state):
        return complete_response(session, QueueBuildResponse(started=False))
    if not _waiting(session, task, benchmark):
        return complete_response(session, QueueBuildResponse(started=False))
    demand = SandboxReservationDemand(**body.demand.model_dump())
    mark_budget_wait(task, budget_scope_wait(state))
    SchedulerRepository(session).prepare_admission_candidate(
        body.pool_id,
        task.id,
        task.started_at,
        body.ref.dispatch_id,
        demand,
        admission_ready=body.admission_ready,
        grading_demand=None
        if body.grading_demand is None
        else SandboxReservationDemand(**body.grading_demand.model_dump()),
    )
    session.commit()
    return complete_response(session, QueueBuildResponse(started=True))


@router.post(
    "/queue-state",
    response_model=QueueStateResponse,
    description="Return an owned queued attempt's task status and scheduler readiness request.",
)
def queue_state(
    body: QueueAttemptRequest, request: Request, session: Session = Depends(get_session)
) -> QueueStateResponse:
    benchmark, _, _ = _owner(session, request, body.ref, lock=False)
    _pool(body, benchmark)
    task = _attempt(session, body.attempt, benchmark, lock=False)
    if task is None or not owns_task_attempt(body.ref.dispatch_id, task):
        return complete_response(session, QueueStateResponse(status=None, readiness_requested_at=None))
    status, readiness_requested_at = SchedulerRepository(session).candidate_state(
        task.id, body.attempt.started_at, body.ref.dispatch_id
    )
    return complete_response(
        session,
        QueueStateResponse(
            status=status.value if status is not None else None, readiness_requested_at=readiness_requested_at
        ),
    )


@router.post(
    "/queue-states",
    response_model=QueueStatesResponse,
    description="Return the task status and scheduler readiness request for each owned queued attempt in request order.",
)
def queue_states(
    body: QueueStatesRequest, request: Request, session: Session = Depends(get_session)
) -> QueueStatesResponse:
    benchmark, _, _ = _owner(session, request, body.ref, lock=False)
    _pool(body, benchmark)
    tasks = {
        task.id: task
        for task in BenchmarkRepository(session).tasks_by_row_ids({attempt.task_row_id for attempt in body.attempts})
    }
    current: list[tuple[AttemptRef, Task | None]] = []
    for attempt in body.attempts:
        task = tasks.get(attempt.task_row_id)
        if task is None:
            raise HTTPException(status_code=404, detail="Task not found")
        _require_attempt_identity(task, attempt, benchmark)
        if task.started_at != attempt.started_at or not owns_task_attempt(body.ref.dispatch_id, task):
            current.append((attempt, None))
        else:
            current.append((attempt, task))
    attempts = {(task.id, task.started_at) for _, task in current if task is not None}
    scheduler = SchedulerRepository(session)
    readiness = scheduler.readiness_requests(attempts, body.ref.dispatch_id)
    unqueued = scheduler.unqueued_pending_task_row_ids(attempts, body.ref.dispatch_id)
    return complete_response(
        session,
        QueueStatesResponse(
            states=[
                QueueStateResponse(status=None, readiness_requested_at=None)
                if task is None
                else QueueStateResponse(
                    status=task.status.value,
                    readiness_requested_at=readiness.get((task.id, task.started_at)),
                    queued=task.id not in unqueued,
                )
                for _, task in current
            ]
        ),
    )


@router.post(
    "/queue-begin-readiness",
    response_model=QueueReadinessResponse,
    description="Acknowledge a scheduler readiness request before rechecking provider admission.",
)
def queue_begin_readiness(
    body: QueueReadinessRequest, request: Request, session: Session = Depends(get_session)
) -> QueueReadinessResponse:
    benchmark, _, admission = _owner(session, request, body.ref)
    _pool(body, benchmark)
    park_new_build_admission(admission)
    task = _attempt(session, body.attempt, benchmark)
    started = task is not None and SchedulerRepository(session).begin_readiness_check(
        task.id, task.started_at, body.ref.dispatch_id, body.requested_at
    )
    session.commit()
    return complete_response(session, QueueReadinessResponse(started=started))


def _owns_reserved_phase(reservation: SandboxBuildReservation, body: QueueAcceptRequest, token: UUID) -> bool:
    return (
        reservation.accepted_at is not None
        and reservation.executor_dispatch_id == body.ref.dispatch_id
        and reservation.pool_id == queue_pool_lock_id(body.pool_id)
        and reservation.phase_dispatch_id == body.ref.dispatch_id
        and reservation.phase_token == token
    )


def _reserved_phase(
    session: Session,
    request: Request,
    body: QueueAcceptRequest,
    benchmark: Benchmark,
    task: Task,
    reservation: SandboxBuildReservation,
    token: UUID,
    generation: int,
    *,
    new_phase: bool,
    states: dict[str, BudgetState],
) -> QueueClaimResponse:
    def lock_current_task() -> Task | None:
        current_benchmark, dispatch, _ = _owner(session, request, body.ref)
        current = _attempt(session, body.attempt, current_benchmark)
        if (
            current_benchmark.status != BenchmarkStatus.IN_PROGRESS
            or current is None
            or current.status not in (TaskStatus.BUILDING, TaskStatus.STOPPED)
            or not dispatch_can_grant_attempt(
                dispatch, current, budget_state=snapshot_scope_budget_state(dispatch.model_budget_scope, states)
            )
            or current.model_budget_grant_generation != generation
        ):
            return None
        session.expire(reservation)
        active = SandboxBuildReservationRepository(session).lock_active(current.id, current.started_at)
        return current if active is not None and _owns_reserved_phase(active, body, token) else None

    delivery = finish_grant_delivery(
        session,
        benchmark,
        task,
        body.ref.dispatch_id,
        generation,
        token,
        delivery_id=body.delivery_id,
        new_phase=new_phase,
        daytona_first_create=body.daytona_first_create_witness,
        lock_current_task=lock_current_task,
        database_now=SchedulerRepository(session).database_now,
    )
    return complete_response(
        session,
        QueueClaimResponse(
            phase=delivery if isinstance(delivery, PhaseRef) else None,
            waiting=delivery == GrantDelivery.WAIT,
            confirm_unstarted=delivery == GrantDelivery.CONFIRM_UNSTARTED,
        ),
    )


@router.post(
    "/queue-accept",
    response_model=QueueClaimResponse,
    description="Accept a live scheduler reservation after its grant is verified.",
)
def queue_accept(
    body: QueueAcceptRequest, request: Request, session: Session = Depends(get_session)
) -> QueueClaimResponse:
    states = preflight_dispatch(session, _preview_queue_owner(session, request, body))
    benchmark, dispatch, admission = _owner(session, request, body.ref)
    _pool(body, benchmark)
    if not is_reserved_queue_pool_id(body.pool_id):
        raise HTTPException(status_code=409, detail="Only reserved pools accept scheduler grants")
    task = _attempt(session, body.attempt, benchmark)
    if task is not None and stopped_replacement(task, dispatch.id, body.delivery_id):
        return complete_response(session, QueueClaimResponse(phase=None, waiting=False, confirm_unstarted=True))
    if task is None or not dispatch_can_grant_attempt(
        dispatch, task, budget_state=snapshot_scope_budget_state(dispatch.model_budget_scope, states)
    ):
        return complete_response(session, QueueClaimResponse(phase=None, waiting=False))
    reservations = SandboxBuildReservationRepository(session)
    generation = task.model_budget_grant_generation
    handoff_pending = grant_handoff_pending(task)
    reservation = reservations.lock_active(task.id, body.attempt.started_at)
    daytona = benchmark.arguments.sandbox_provider == "daytona"
    if (
        reservation is not None
        and not handoff_pending
        and reservation.phase_dispatch_id == body.ref.dispatch_id
        and reservation.phase_token is not None
    ):
        token = reservation.phase_token
        if generation is not None:
            if (
                benchmark.status != BenchmarkStatus.IN_PROGRESS
                or task.status != TaskStatus.BUILDING
                or not _owns_reserved_phase(reservation, body, token)
            ):
                return complete_response(session, QueueClaimResponse(phase=None, waiting=False))
            return _reserved_phase(
                session, request, body, benchmark, task, reservation, token, generation, new_phase=False, states=states
            )
        if daytona and taint_daytona_create(task, token):
            session.commit()
        return complete_response(session, QueueClaimResponse(phase=PhaseRef(token=token), waiting=False))
    park_new_build_admission(admission)
    scheduler = SchedulerRepository(session)
    if handoff_pending:
        if (
            benchmark.status != BenchmarkStatus.IN_PROGRESS
            or task.status != TaskStatus.BUILDING
            or reservation is None
            or reservation.executor_dispatch_id != dispatch.id
            or reservation.pool_id != queue_pool_lock_id(body.pool_id)
            or reservation.accepted_at is not None
        ):
            return complete_response(session, QueueClaimResponse(phase=None, waiting=False))
        if matching_grant_binding(task, dispatch.id) is None:
            return complete_response(session, QueueClaimResponse(phase=None, waiting=False))
        if (
            scheduler.reservation_instant(reservation.reserved_at)
            <= scheduler.database_now() - GRANT_ACCEPTANCE_TIMEOUT
        ):
            return complete_response(session, QueueClaimResponse(phase=None, waiting=False))

        reserved_at = reservation.reserved_at

        def lock_pending_task() -> Task | None:
            current_benchmark, current_dispatch, current_admission = _owner(session, request, body.ref)
            park_new_build_admission(current_admission)
            _pool(body, current_benchmark)
            current = _attempt(session, body.attempt, current_benchmark)
            if (
                current_benchmark.status != BenchmarkStatus.IN_PROGRESS
                or current is None
                or current.status != TaskStatus.BUILDING
                or current.model_budget_grant_generation != generation
                or not dispatch_can_grant_attempt(
                    current_dispatch,
                    current,
                    budget_state=snapshot_scope_budget_state(current_dispatch.model_budget_scope, states),
                )
            ):
                return None
            active = reservations.lock_active(current.id, current.started_at)
            if (
                active is None
                or active.executor_dispatch_id != current_dispatch.id
                or active.reserved_at != reserved_at
                or active.pool_id != queue_pool_lock_id(body.pool_id)
            ):
                return None
            if active.accepted_at is not None:
                return current
            if scheduler.reservation_instant(active.reserved_at) <= scheduler.database_now() - GRANT_ACCEPTANCE_TIMEOUT:
                return None
            return current

        verified = verify_grant_handoff(
            session, task, dispatch.id, database_now=scheduler.database_now, lock_current_task=lock_pending_task
        )
        if verified is None:
            return complete_response(session, QueueClaimResponse(phase=None, waiting=lock_pending_task() is not None))
        if not verified:
            session.commit()
            return complete_response(session, QueueClaimResponse(phase=None, waiting=True))
        session.flush()
        if daytona:
            offer_daytona_create(task, first_phase=True)
    if task.status != TaskStatus.BUILDING or not scheduler.accept_grant(task.id, task.started_at, body.ref.dispatch_id):
        return complete_response(session, QueueClaimResponse(phase=None, waiting=_waiting(session, task, benchmark)))
    assert reservation is not None
    token = uuid4()
    reservation.phase_dispatch_id = body.ref.dispatch_id
    reservation.phase_token = token
    reservations.save(reservation)
    if generation is not None:
        return _reserved_phase(
            session, request, body, benchmark, task, reservation, token, generation, new_phase=True, states=states
        )
    session.commit()
    return complete_response(session, QueueClaimResponse(phase=PhaseRef(token=token), waiting=False))


@router.post(
    "/queue-claim",
    response_model=QueueClaimResponse,
    description="Claim a legacy queue build phase for an eligible task attempt.",
)
def claim(body: QueueAttemptRequest, request: Request, session: Session = Depends(get_session)) -> QueueClaimResponse:
    _preview_queue_owner(session, request, body)
    if is_reserved_queue_pool_id(body.pool_id):
        raise HTTPException(status_code=409, detail="Reserved queues accept API scheduler grants")
    scheduler = SchedulerRepository(session)
    states = preflight_after_rollback(budget_policy_keys(scheduler, body.pool_id, uncapped_only=True), session)
    benchmark, dispatch, admission = _owner(session, request, body.ref)
    _pool(body, benchmark)
    _claim_lock(session, body.pool_id)
    task = _attempt(session, body.attempt, benchmark)
    if task is None:
        return complete_response(session, QueueClaimResponse(phase=None, waiting=False))
    if not owns_task_attempt(dispatch.id, task):
        raise ExecutionAuthorityRevoked("Task grant dispatch changed")
    if owns_legacy_build_phase(dispatch.id, task):
        assert task.build_phase_token is not None
        return complete_response(
            session, QueueClaimResponse(phase=PhaseRef(token=task.build_phase_token), waiting=False)
        )
    park_new_build_admission(admission)
    if not _waiting(session, task, benchmark):
        return complete_response(session, QueueClaimResponse(phase=None, waiting=False))
    if BenchmarkRepository(session).has_build_in_pool(body.pool_id) or scheduler.reserved_builds(body.pool_id):
        return complete_response(session, QueueClaimResponse(phase=None, waiting=True))
    if not scheduler.claim_eligible_task(
        body.pool_id,
        task.id,
        body.attempt.started_at,
        uncapped_runs=uncapped_budget_runs(scheduler, body.pool_id, states),
    ):
        return complete_response(session, QueueClaimResponse(phase=None, waiting=True))
    token = uuid4()
    task.build_phase_dispatch_id = body.ref.dispatch_id
    task.build_phase_token = token
    BenchmarkRepository(session).save(task)
    session.commit()
    return complete_response(session, QueueClaimResponse(phase=PhaseRef(token=token), waiting=False))


def _build(
    body: QueueBuildRequest, request: Request, session: Session, *, finish: bool, unstarted: bool = False
) -> QueueBuildResponse:
    benchmark = (
        _owner(session, request, body.ref)[0]
        if finish or not is_reserved_queue_pool_id(body.pool_id)
        else _cleanup_owner(session, request, body.ref)
    )
    _pool(body, benchmark)
    task = _queue_task(session, body.attempt)
    _require_attempt_identity(task, body.attempt, benchmark)
    stale_attempt = task.started_at != body.attempt.started_at
    reservation = None
    if is_reserved_queue_pool_id(body.pool_id):
        reservation = SandboxBuildReservationRepository(session).lock_active(task.id, body.attempt.started_at)
        if reservation is None:
            raise HTTPException(status_code=409, detail="Queue attempt identity differs")
        if not stale_attempt and grant_handoff_pending(task):
            raise ExecutionAuthorityRevoked("Reservation grant handoff is pending")
        if reservation.phase_dispatch_id != body.ref.dispatch_id or reservation.phase_token != body.phase.token:
            raise ExecutionAuthorityRevoked("Reservation phase authority changed")
    else:
        if stale_attempt:
            return QueueBuildResponse(started=False)
        require_task_phase_owner(body.ref.dispatch_id, body.phase, scope="build", task=task)
    if finish and (
        stale_attempt
        or task.status != TaskStatus.BUILDING
        or benchmark.status != BenchmarkStatus.IN_PROGRESS
        or not owns_task_attempt(body.ref.dispatch_id, task)
    ):
        return QueueBuildResponse(started=False)
    if reservation is not None:
        if finish:
            started = SchedulerRepository(session).start_building_task(task.id, body.attempt.started_at)
        else:
            started = False
            if unstarted and not stale_attempt:
                record_unstarted_build(task, body.ref.dispatch_id)
            taint_daytona_create(task, body.phase.token)
        reservation.phase_dispatch_id = None
        reservation.phase_token = None
        SandboxBuildReservationRepository(session).save(reservation)
        SchedulerRepository(session).release_reservation(task.id, body.attempt.started_at)
        if started:
            task.build_phase_dispatch_id = body.ref.dispatch_id
            BenchmarkRepository(session).save(task)
    else:
        if task.status != TaskStatus.BUILDING:
            task.build_phase_dispatch_id = None
        task.build_phase_token = None
        if finish:
            task.status = TaskStatus.IN_PROGRESS
        if not stale_attempt:
            BenchmarkRepository(session).save(task)
        started = finish
    session.commit()
    return QueueBuildResponse(started=started)


@router.post(
    "/queue-finish",
    response_model=QueueBuildResponse,
    description="Finish the build phase for an owned queued task attempt.",
)
def finish(body: QueueBuildRequest, request: Request, session: Session = Depends(get_session)) -> QueueBuildResponse:
    return complete_response(session, _build(body, request, session, finish=True))


@router.post(
    "/queue-abort",
    response_model=QueueBuildResponse,
    description="Abort the build phase for an owned queued task attempt.",
)
def abort(body: QueueBuildRequest, request: Request, session: Session = Depends(get_session)) -> QueueBuildResponse:
    return complete_response(session, _build(body, request, session, finish=False))


@router.post(
    "/queue-abort-unstarted",
    response_model=QueueBuildResponse,
    description="Abort an owned queued build phase before sandbox creation and settle it if shed.",
)
def abort_unstarted(
    body: QueueBuildRequest, request: Request, session: Session = Depends(get_session)
) -> QueueBuildResponse:
    return complete_response(session, _build(body, request, session, finish=False, unstarted=True))


@router.post(
    "/queue-abandon",
    response_model=QueueBuildResponse,
    description="Hand off a settled reserved build for scheduler cleanup or confirm its original phase is no longer owned.",
)
def abandon(body: QueueBuildRequest, request: Request, session: Session = Depends(get_session)) -> QueueBuildResponse:
    benchmark = _cleanup_owner(session, request, body.ref)
    _pool(body, benchmark)
    if not is_reserved_queue_pool_id(body.pool_id):
        raise HTTPException(status_code=409, detail="Only reserved builds can be handed off to the scheduler")
    task = _queue_task(session, body.attempt)
    _require_attempt_identity(task, body.attempt, benchmark)
    reservations = SandboxBuildReservationRepository(session)
    reservation = reservations.lock_attempt(task.id, body.attempt.started_at)
    if reservation is None:
        return complete_response(session, QueueBuildResponse(started=False))
    if reservation.accepted_at is None or reservation.pool_id != queue_pool_lock_id(body.pool_id):
        raise HTTPException(status_code=409, detail="Accepted reservation does not exist")
    if reservation.phase_dispatch_id == body.ref.dispatch_id and reservation.phase_token == body.phase.token:
        if reservation.released_at is not None:
            raise ExecutionAuthorityRevoked("Reservation phase authority changed")
        if task.started_at == body.attempt.started_at:
            taint_daytona_create(task, body.phase.token)
        reservation.phase_dispatch_id = None
        reservation.phase_token = None
        reservations.save(reservation)
        session.commit()
    elif reservation.executor_dispatch_id != body.ref.dispatch_id:
        raise ExecutionAuthorityRevoked("Reservation phase authority changed")
    return complete_response(session, QueueBuildResponse(started=False))


@router.post(
    "/queue-clear",
    response_model=QueueBuildResponse,
    description="Clear an admission candidate for an owned queued task attempt.",
)
def clear(body: QueueAttemptRequest, request: Request, session: Session = Depends(get_session)) -> QueueBuildResponse:
    benchmark = _cleanup_owner(session, request, body.ref)
    _pool(body, benchmark)
    _attempt(session, body.attempt, benchmark, lock=False)
    SchedulerRepository(session).clear_admission_candidate(
        body.attempt.task_row_id, body.attempt.started_at, body.ref.dispatch_id
    )
    session.commit()
    return complete_response(session, QueueBuildResponse(started=False))


@router.post(
    "/queue-release-grading",
    response_model=QueueBuildResponse,
    description="Release the capacity held for an owned task attempt's grading sandbox once that sandbox exists.",
)
def release_grading(
    body: QueueAttemptRequest, request: Request, session: Session = Depends(get_session)
) -> QueueBuildResponse:
    benchmark, _, _ = _owner(session, request, body.ref)
    _pool(body, benchmark)
    task = _attempt(session, body.attempt, benchmark)
    if task is not None and not grant_handoff_pending(task):
        require_task_attempt_owner(body.ref.dispatch_id, task)
        SchedulerRepository(session).release_grading_reservation(task.id, task.started_at)
    session.commit()
    return complete_response(session, QueueBuildResponse(started=False))


@router.post(
    "/queue-exit",
    response_model=QueueBuildResponse,
    description="Hand off accepted build phases after a local executor exits.",
)
def queue_exit(body: DispatchRef, request: Request, session: Session = Depends(get_session)) -> QueueBuildResponse:
    _cleanup_owner(session, request, body)
    SchedulerRepository(session).handoff_dispatch_phases(body.dispatch_id)
    session.commit()
    return complete_response(session, QueueBuildResponse(started=False))


@router.post(
    "/queue-orphans",
    response_model=QueueOrphansResponse,
    description="Claim orphaned build phases in an owned queue pool.",
)
def orphans(body: QueueRequest, request: Request, session: Session = Depends(get_session)) -> QueueOrphansResponse:
    benchmark, _, admission = _owner(session, request, body.ref, body.pool_id)
    _pool(body, benchmark)
    _claim_lock(session, body.pool_id)
    park_new_build_admission(admission)
    repository = SchedulerRepository(session)
    now = repository.database_now()
    repository.purge_stale_admission_candidates(body.pool_id)
    repository.purge_released_reservations(body.pool_id, now - _RETENTION)
    rows = SandboxBuildReservationRepository(session).lock_pool_orphans(body.pool_id)
    result: list[QueueOrphan] = []
    for task, _, reservation in rows:
        if reservation is not None and reservation.accepted_at is None:
            continue
        if reservation is not None:
            reservation = SandboxBuildReservationRepository(session).lock_active(
                task.id, reservation.attempt_started_at
            )
            assert reservation is not None
            if reservation.phase_dispatch_id is not None:
                continue
        legacy_phase_owner_id = task.build_phase_dispatch_id if task.build_phase_token is not None else None
        owner_id = reservation.phase_dispatch_id if reservation is not None else legacy_phase_owner_id
        owner = ExecutorDispatchRepository(session).get(owner_id) if owner_id is not None else None
        if (
            owner is not None
            and owner.status == ExecutorDispatchStatus.RUNNING
            and (
                owner.ecs_task_arn is not None
                or (owner.lease_expires_at is not None and owner.lease_expires_at > _utc_naive(now))
            )
        ):
            continue
        if reservation is None and grant_handoff_pending(task):
            task.build_phase_dispatch_id = None
            task.build_phase_token = None
            _requeue_orphan_task(session, task, _utc_naive(now))
            BenchmarkRepository(session).save(task)
            continue
        attempt_started_at = reservation.attempt_started_at if reservation is not None else task.started_at
        token = uuid4()
        if reservation is not None:
            reservation.phase_dispatch_id = body.ref.dispatch_id
            reservation.phase_token = token
            SandboxBuildReservationRepository(session).save(reservation)
        else:
            task.build_phase_dispatch_id = body.ref.dispatch_id
            task.build_phase_token = token
            BenchmarkRepository(session).save(task)
        result.append(
            QueueOrphan(
                attempt=AttemptRef(
                    org_id=task.org_id, task_row_id=task.id, task_id=task.task_id, started_at=attempt_started_at
                ),
                phase=PhaseRef(token=token),
                status=task.status.value,
                sandbox_name=queued_sandbox_name(task.id, attempt_started_at),
                reserved_at=reservation.reserved_at if reservation is not None else task.started_at,
            )
        )
    session.commit()
    return complete_response(session, QueueOrphansResponse(orphans=result, server_now=now))


def _requeue_orphan_task(session: Session, task: Task, now: datetime) -> None:
    retire_attempt_authority(session, task, task.started_at, preserve_dispatch=True)
    task.status = TaskStatus.PENDING
    task.started_at = max(task.started_at + timedelta(microseconds=1), now)
    task.last_log_at = None


@router.post(
    "/queue-reconcile",
    response_model=QueueBuildResponse,
    description="Reconcile an orphaned queued build after cleanup.",
)
def reconcile(
    body: QueueOrphanResultRequest, request: Request, session: Session = Depends(get_session)
) -> QueueBuildResponse:
    benchmark, _, _ = _owner(session, request, body.ref, body.pool_id)
    _pool(body, benchmark)
    task = _queue_task(session, body.attempt)
    owner_benchmark = BenchmarkRepository(session).get_by_id(task.benchmark)
    if owner_benchmark is None:
        raise HTTPException(status_code=409, detail="Queue attempt identity differs")
    _pool(body, owner_benchmark)
    _require_attempt_identity(task, body.attempt, owner_benchmark)
    reservation = SandboxBuildReservationRepository(session).lock_active(task.id, body.attempt.started_at)
    stale_attempt = task.started_at != body.attempt.started_at
    if reservation is not None:
        if not stale_attempt and grant_handoff_pending(task):
            raise ExecutionAuthorityRevoked("Reservation grant handoff is pending")
        if reservation.phase_dispatch_id != body.ref.dispatch_id or reservation.phase_token != body.phase.token:
            raise ExecutionAuthorityRevoked("Reservation phase authority changed")
    else:
        if stale_attempt:
            raise HTTPException(status_code=409, detail="Queue attempt identity differs")
        require_task_phase_owner(body.ref.dispatch_id, body.phase, scope="build", task=task)
    now = _utc_naive(SchedulerRepository(session).database_now())
    released = body.cleaned or reservation is None or reservation.reserved_at < now - timedelta(minutes=5)
    if reservation is not None:
        if not stale_attempt:
            taint_daytona_create(task, body.phase.token)
        if released:
            reservation.released_at = now
        reservation.phase_dispatch_id = None
        reservation.phase_token = None
        SandboxBuildReservationRepository(session).save(reservation)
    else:
        task.build_phase_dispatch_id = None
        task.build_phase_token = None
    if (
        released
        and not stale_attempt
        and task.status == TaskStatus.BUILDING
        and owner_benchmark.status == BenchmarkStatus.IN_PROGRESS
    ):
        _requeue_orphan_task(session, task, now)
    if not stale_attempt:
        BenchmarkRepository(session).save(task)
    session.commit()
    return complete_response(session, QueueBuildResponse(started=False))
