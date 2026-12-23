from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException
from sqlmodel import Session

from tracker.database.models import (
    Benchmark,
    EgressProxyPolicy,
    ErrorResult,
    EvaluationResult,
    ExecutorAdmission,
    ExecutorDispatch,
    SandboxCheckpointRecord,
    Task,
)
from tracker.database.session import get_session
from tracker.domain import AgentCausedExitReason, BenchmarkStatus, TaskStatus
from tracker.exceptions import ExecutionAuthorityRevoked
from tracker.executor.control_protocol import AttemptRef, DispatchRef, PhaseRef, TaskRef
from tracker.executor.control_queue import task_attempt_id
from tracker.executor.control_store import (
    Invocation,
    authenticated_invocation,
    complete_response,
    preview_dispatch_owner,
    require_dispatch_owner,
    require_task_phase_owner,
    verify_invocation,
)
from tracker.executor.control_tasks import (
    BenchmarkState,
    DirectAdmissionRequest,
    DirectAdmissionResponse,
    EgressGrantRequest,
    EgressGrantResponse,
    EgressRevokeRequest,
    NativeOutputRequest,
    RemoteGraderGrantRequest,
    RemoteGraderGrantResponse,
    SandboxCheckpointRequest,
    SandboxCostRequest,
    SandboxLinkRequest,
    SourceRejectionRequest,
    SourceRejectionResponse,
    TaskAccountingRequest,
    TaskBreakdownRequest,
    TaskBuildUnstartedRequest,
    TaskDeadlineResponse,
    TaskDecision,
    TaskDeliveryInterruptedRequest,
    TaskEvaluationRequest,
    TaskEvaluationResponse,
    TaskFailureRequest,
    TaskMonitorRequest,
    TaskMonitorResponse,
    TaskMutationRequest,
    TaskReadRequest,
    TaskReadResponse,
    TaskResultRequest,
    TaskResumeRequest,
    TaskSearchCostsRequest,
    TaskState,
)
from tracker.executor.dispatch_control import (
    dispatch_can_grant_attempt,
    owns_task_attempt,
    require_task_attempt_owner,
    task_failure_dispatch_id,
)
from tracker.executor.native_output import clear_native_output, publish_native_output
from tracker.executor.release_control import MaintenanceModeError, share_executor_admission
from tracker.remote_grader import issue_remote_grader_grant
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.cost import CostRepository
from tracker.repositories.egress_policy import EgressPolicyRepository
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.repositories.remote_grader import RemoteGraderRepository
from tracker.repositories.sandbox_build_reservation import SandboxBuildReservationRepository
from tracker.repositories.sandbox_checkpoint import SandboxCheckpointRepository
from tracker.repositories.scheduler import SchedulerRepository
from tracker.search_cost import search_cost_source_id
from tracker.secret_access import selected_project_gateway_reference
from tracker.services.gateway.tokens import GATEWAY_TOKEN_TTL_SECONDS
from tracker.services.model_budgets.admission import (
    attempt_identity,
    mark_budget_wait,
    reserve_permission,
)
from tracker.services.model_budgets.daytona import begin_daytona_create, taint_daytona_create
from tracker.services.model_budgets.delivery import (
    GrantDelivery,
    begin_unmanaged_direct_phase,
    finish_grant_delivery,
    grant_handoff_pending,
    matching_grant_binding,
    model_budget_build_has_runtime,
    record_attempt_finish,
    record_direct_grant,
    record_interrupted_delivery,
    record_unstarted_build,
    retire_unaccepted_grant,
    stopped_replacement,
    verify_grant_handoff,
)
from tracker.services.model_budgets.policy import (
    BudgetState,
    budget_controls_concurrency,
    budget_scope_wait,
    fence_budget_off,
    preflight_dispatch,
    scope_budget_keys,
    snapshot_scope_budget_state,
)
from tracker.services.model_budgets.runtime import record_build_sandbox, runtime_witness_requested

router = APIRouter(prefix="/executor-control/v1")
_TASK_WALL_SECONDS = GATEWAY_TOKEN_TTL_SECONDS - 2 * 60 * 60


def _owned_dispatch(
    session: Session,
    invocation: Invocation,
    ref: DispatchRef,
    *,
    live: bool,
    admission: bool,
    lock: bool = True,
    shared: bool = False,
) -> tuple[Benchmark, ExecutorAdmission, ExecutorDispatch]:
    verify_invocation(session, invocation, ref)
    state = share_executor_admission(session)
    if admission and state.maintenance_target_sha is not None:
        raise MaintenanceModeError("Executor maintenance is in progress")
    benchmark = BenchmarkRepository(session).get_by_id(ref.benchmark_id, for_update=lock, for_share=lock and shared)
    if benchmark is None:
        raise HTTPException(status_code=403)
    dispatch = require_dispatch_owner(
        session, ref.dispatch_id, invocation.invocation_key, lock=lock, require_live=live, shared=shared
    )
    if dispatch.benchmark_id != benchmark.id:
        raise HTTPException(status_code=403)
    return benchmark, state, dispatch


def _owner(
    session: Session,
    invocation: Invocation,
    ref: DispatchRef,
    *,
    live: bool = True,
    admission: bool = False,
    lock: bool = True,
    shared: bool = False,
) -> Benchmark:
    return _owned_dispatch(session, invocation, ref, live=live, admission=admission, lock=lock, shared=shared)[0]


def _task(session: Session, benchmark: Benchmark, ref: TaskRef) -> Task:
    task = BenchmarkRepository(session).lock_task_by_row_id(ref.task_row_id)
    if task.benchmark != benchmark.id or task.org_id != ref.org_id or task.task_id != ref.task_id:
        raise HTTPException(status_code=409, detail="Task identity changed")
    if isinstance(ref, AttemptRef) and task.started_at != ref.started_at:
        raise ExecutionAuthorityRevoked("Task attempt changed")
    return task


def _state(task: Task, *, runtime_started: bool) -> TaskState:
    binding = task.model_budget_grant_binding
    pending = grant_handoff_pending(task)
    awaiting_build = task.status == TaskStatus.BUILDING and binding is not None and not runtime_started
    hide_build_phase = pending or awaiting_build
    direct_predecessor = task.model_budget_direct_grant_token
    if pending or (awaiting_build and task.build_phase_token is not None):
        direct_predecessor = None
    elif task.build_phase_token is not None:
        direct_predecessor = task.build_phase_token
    return TaskState(
        id=task.id,
        org_id=task.org_id,
        task_id=task.task_id,
        benchmark=task.benchmark,
        started_at=task.started_at,
        status=TaskStatus.PENDING if awaiting_build and (pending or task.build_phase_token is None) else task.status,
        eval_resume_state=task.eval_resume_state,
        credited_wall_deadline_at=task.credited_wall_deadline_at,
        build_phase=PhaseRef(token=task.build_phase_token) if task.build_phase_token and not hide_build_phase else None,
        evaluation_phase=PhaseRef(token=task.evaluation_phase_token) if task.evaluation_phase_token else None,
        direct_grant_token=direct_predecessor,
        budget_attempt_id=binding.attempt_id if binding is not None and not pending else None,
    )


def _owns_direct_handoff(dispatch: ExecutorDispatch, task: Task) -> bool:
    return (
        task.build_phase_dispatch_id == dispatch.id
        and matching_grant_binding(task, dispatch.id) is not None
        and owns_task_attempt(dispatch.id, task)
    )


def _reported_concurrency(
    benchmark: Benchmark, dispatch: ExecutorDispatch, repository: BenchmarkRepository, states: dict[str, BudgetState]
) -> int:
    if not benchmark.arguments.use_default_concurrency:
        return benchmark.arguments.concurrency
    if budget_controls_concurrency(benchmark, snapshot_scope_budget_state(dispatch.model_budget_scope, states)):
        return max(1, repository.count_tasks(benchmark.org_id, benchmark.id))
    return benchmark.arguments.concurrency


def _preflight_default_concurrency(
    session: Session, invocation: Invocation, ref: DispatchRef, *, queued_only: bool = False
) -> dict[str, BudgetState]:
    dispatch = preview_dispatch_owner(session, invocation, ref)
    benchmark = BenchmarkRepository(session).get_by_id(ref.benchmark_id)
    if benchmark is None or not benchmark.arguments.use_default_concurrency:
        return {}
    if queued_only and benchmark.arguments.queue_pool_id is None:
        return {}
    return preflight_dispatch(session, dispatch)


@router.post(
    "/read_task",
    response_model=TaskReadResponse,
    description="Return a task attempt and its run state for an owned dispatch.",
)
def read_task(
    body: TaskReadRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskReadResponse:
    states = _preflight_default_concurrency(session, invocation, body.ref)
    benchmark, _, dispatch = _owned_dispatch(session, invocation, body.ref, live=True, admission=False, shared=True)
    task = _task(session, benchmark, body.task)
    repository = BenchmarkRepository(session)
    runtime_started = model_budget_build_has_runtime(task)
    response = TaskReadResponse(
        task=_state(task, runtime_started=runtime_started).model_copy(
            update={
                "auto_retries": repository.count_auto_retries(task.id),
                "last_run_causes": repository.last_run_failure_causes(benchmark, task.task_id),
            }
        ),
        pending_direct_grant_token=task.model_budget_direct_grant_token
        if task.status == TaskStatus.BUILDING
        and (grant_handoff_pending(task) or (task.build_phase_token is not None and not runtime_started))
        and _owns_direct_handoff(dispatch, task)
        else None,
        benchmark=BenchmarkState(
            name=benchmark.name,
            started_by_email=benchmark.started_by_email,
            selected_project_gateway_secret_ref=benchmark.arguments.selected_project_gateway_secret_ref,
            status=benchmark.status,
            concurrency=_reported_concurrency(benchmark, dispatch, repository, states),
            contract_name=benchmark.arguments.contract.name,
            started_by_id=benchmark.started_by_id,
        ),
    )
    return complete_response(session, response)


@router.post(
    "/monitor_tasks",
    response_model=TaskMonitorResponse,
    description="Return the current task states and run concurrency for an owned dispatch.",
)
def monitor_tasks(
    body: TaskMonitorRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskMonitorResponse:
    states = _preflight_default_concurrency(session, invocation, body.ref)
    benchmark, _, dispatch = _owned_dispatch(
        session, invocation, body.ref, live=True, admission=False, lock=bool(body.last_logs), shared=True
    )
    repository = BenchmarkRepository(session)
    if body.last_logs:
        assigned = None if dispatch.assigned_task_ids is None else set(dispatch.assigned_task_ids)
        reports = [entry for entry in body.last_logs if assigned is None or entry.attempt.task_id in assigned]
        locked = {
            task.id: task
            for task in repository.lock_tasks_by_row_id_for_benchmark(
                benchmark.id, {entry.attempt.task_row_id for entry in reports}
            )
        }
        for entry in reports:
            ref = entry.attempt
            task = locked.get(ref.task_row_id)
            if (
                task is None
                or (task.org_id, task.task_id, task.started_at) != (ref.org_id, ref.task_id, ref.started_at)
                or not owns_task_attempt(dispatch.id, task)
            ):
                continue
            if task.last_log_at is None or entry.last_log_at > task.last_log_at:
                task.last_log_at = entry.last_log_at
    tasks = repository.list_tasks_by_id_for_benchmark(benchmark.id, body.task_ids) if body.task_ids else []
    response = TaskMonitorResponse(
        benchmark_status=benchmark.status,
        concurrency=_reported_concurrency(benchmark, dispatch, repository, states),
        tasks={task.task_id: _state(task, runtime_started=model_budget_build_has_runtime(task)) for task in tasks},
    )
    if body.last_logs:
        session.commit()
        return response
    return complete_response(session, response)


def _begin_direct_phase(
    benchmark: Benchmark, task: Task, *, new_build_phase: bool, worker_supports_witness: bool
) -> PhaseRef:
    token = task.build_phase_token
    assert token is not None
    if benchmark.arguments.sandbox_provider != "daytona":
        runtime_witness = runtime_witness_requested(benchmark, task)
    elif benchmark.arguments.queue_pool_id is None and new_build_phase:
        runtime_witness = begin_daytona_create(task, token, worker_supports_witness=worker_supports_witness)
    else:
        taint_daytona_create(task, token)
        runtime_witness = False
    return PhaseRef(token=token, runtime_witness=runtime_witness)


def _finish_direct_handoff(
    session: Session,
    invocation: Invocation,
    body: DirectAdmissionRequest,
    benchmark: Benchmark,
    dispatch: ExecutorDispatch,
    task: Task,
    grant_token: UUID,
    generation: int,
) -> DirectAdmissionResponse:
    if benchmark.status != BenchmarkStatus.IN_PROGRESS:
        return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None))
    if (
        not _owns_direct_handoff(dispatch, task)
        or task.model_budget_direct_grant_token != grant_token
        or task.model_budget_grant_generation != generation
    ):
        raise ExecutionAuthorityRevoked("Task build phase authority changed")
    pending = grant_handoff_pending(task)
    token = task.build_phase_token

    def lock_current_task() -> Task | None:
        current_benchmark, _, current_dispatch = _owned_dispatch(
            session, invocation, body.ref, live=True, admission=False
        )
        current = _task(session, current_benchmark, body.attempt)
        if current_benchmark.status != BenchmarkStatus.IN_PROGRESS or (
            token is not None and current.build_phase_token is None
        ):
            return None
        if (
            not _owns_direct_handoff(current_dispatch, current)
            or current.model_budget_direct_grant_token != grant_token
            or current.model_budget_grant_generation != generation
            or (token is not None and current.build_phase_token != token)
        ):
            raise ExecutionAuthorityRevoked("Task build phase authority changed")
        return current

    if pending:
        if task.status != TaskStatus.BUILDING:
            return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None))

        verified = verify_grant_handoff(
            session,
            task,
            dispatch.id,
            database_now=SchedulerRepository(session).database_now,
            lock_current_task=lock_current_task,
        )
        if verified is None:
            current = lock_current_task()
            if current is None:
                return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None))
            pending = grant_handoff_pending(current)
            if pending:
                return complete_response(session, DirectAdmissionResponse(admitted=False, phase=None))
        elif not verified:
            session.commit()
            return complete_response(session, DirectAdmissionResponse(admitted=False, phase=None))
        else:
            task.build_phase_token = uuid4()
    token = task.build_phase_token
    if token is None:
        return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None))
    delivery = finish_grant_delivery(
        session,
        benchmark,
        task,
        body.ref.dispatch_id,
        generation,
        token,
        delivery_id=body.delivery_id,
        new_phase=pending,
        daytona_first_create=benchmark.arguments.queue_pool_id is None and body.daytona_first_create_witness,
        lock_current_task=lock_current_task,
        database_now=SchedulerRepository(session).database_now,
    )
    if isinstance(delivery, PhaseRef):
        return complete_response(session, DirectAdmissionResponse(admitted=True, phase=delivery))
    return complete_response(
        session,
        DirectAdmissionResponse(
            admitted=False if delivery == GrantDelivery.WAIT else None,
            phase=None,
            confirm_unstarted=delivery == GrantDelivery.CONFIRM_UNSTARTED,
        ),
    )


@router.post(
    "/admit_direct_task",
    response_model=DirectAdmissionResponse,
    description="Admit an owned direct task when run capacity and build admission allow it.",
)
def admit_direct_task(
    body: DirectAdmissionRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> DirectAdmissionResponse:
    states = preflight_dispatch(session, preview_dispatch_owner(session, invocation, body.ref))
    benchmark, _, dispatch = _owned_dispatch(session, invocation, body.ref, live=True, admission=True)
    task = _task(session, benchmark, body.attempt)
    if stopped_replacement(task, dispatch.id, body.delivery_id):
        return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None, confirm_unstarted=True))
    last_token = task.model_budget_direct_grant_token
    if grant_handoff_pending(task) or (
        last_token is not None and body.grant_token == last_token and task.build_phase_token is not None
    ):
        if last_token is None or body.grant_token != last_token:
            raise ExecutionAuthorityRevoked("Task build phase authority changed")
        generation = task.model_budget_grant_generation
        assert generation is not None
        return _finish_direct_handoff(session, invocation, body, benchmark, dispatch, task, last_token, generation)
    scope = dispatch.model_budget_scope
    state = snapshot_scope_budget_state(scope, states)
    fresh_retry = task.status in (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING) and (
        (last_token is None and task.build_phase_token is not None)
        or (last_token is not None and body.grant_token not in (None, last_token))
    )
    if (task.status == TaskStatus.PENDING or fresh_retry) and (reason := budget_scope_wait(state)):
        mark_budget_wait(task, reason)
        session.commit()
        return complete_response(session, DirectAdmissionResponse(admitted=False, phase=None))
    if not dispatch_can_grant_attempt(dispatch, task, budget_state=state):
        raise ExecutionAuthorityRevoked("Task grant dispatch changed")
    if task.status in (TaskStatus.STOPPED, TaskStatus.FINISHED, TaskStatus.ERROR):
        return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None))
    managed = state is BudgetState.ON
    if managed and benchmark.status != BenchmarkStatus.IN_PROGRESS:
        return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None))
    daytona = benchmark.arguments.sandbox_provider == "daytona"
    unpooled = benchmark.arguments.queue_pool_id is None
    if task.status != TaskStatus.EVALUATING and task.build_phase_dispatch_id not in (None, body.ref.dispatch_id):
        raise ExecutionAuthorityRevoked("Task build phase authority changed")
    grant_token = body.grant_token if managed else None

    def wait_for_slot() -> DirectAdmissionResponse:
        if task.admission_wait_reason is not None:
            mark_budget_wait(task, None)
            session.commit()
        return complete_response(session, DirectAdmissionResponse(admitted=False, phase=None))

    def at_capacity() -> bool:
        if task.status != TaskStatus.PENDING or budget_controls_concurrency(benchmark, state):
            return False
        return (
            BenchmarkRepository(session).count_tasks(
                task.org_id, benchmark.id, (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)
            )
            >= benchmark.arguments.concurrency
        )

    if managed and grant_token is None:
        if task.status == TaskStatus.PENDING:
            return wait_for_slot()
        return complete_response(session, DirectAdmissionResponse(admitted=False, phase=None))
    previous_token = body.previous_phase.token if body.previous_phase is not None else None
    predecessor = task.build_phase_token if managed and task.build_phase_token is not None else last_token
    if grant_token is not None:
        if last_token == grant_token:
            return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None))
        if predecessor != previous_token:
            raise ExecutionAuthorityRevoked("Task build phase authority changed")
    if at_capacity():
        return wait_for_slot()
    if grant_token is not None:
        attempt = attempt_identity(scope, task, body.attempt.started_at)

        def lock_current_task() -> Task | None:
            nonlocal benchmark, dispatch, task
            benchmark, _, dispatch = _owned_dispatch(session, invocation, body.ref, live=True, admission=True)
            task = _task(session, benchmark, body.attempt)
            if (
                benchmark.status != BenchmarkStatus.IN_PROGRESS
                or dispatch.model_budget_scope != scope
                or not dispatch_can_grant_attempt(dispatch, task, budget_state=state)
                or task.status in (TaskStatus.STOPPED, TaskStatus.FINISHED, TaskStatus.ERROR)
                or at_capacity()
            ):
                return None
            return task

        confirmation = reserve_permission(
            session,
            task,
            attempt,
            dispatch.id,
            database_now=SchedulerRepository(session).database_now,
            lock_current_task=lock_current_task,
        )
        if confirmation is None:
            if (
                benchmark.status == BenchmarkStatus.IN_PROGRESS
                and _owns_direct_handoff(dispatch, task)
                and task.model_budget_direct_grant_token == grant_token
            ):
                generation = task.model_budget_grant_generation
                assert generation is not None
                return _finish_direct_handoff(
                    session, invocation, body, benchmark, dispatch, task, grant_token, generation
                )
            admitted = (
                False if benchmark.status == BenchmarkStatus.IN_PROGRESS and task.status == TaskStatus.PENDING else None
            )
            session.commit()
            return complete_response(session, DirectAdmissionResponse(admitted=admitted, phase=None))
        if isinstance(confirmation, str):
            mark_budget_wait(task, confirmation)
            session.commit()
            return complete_response(session, DirectAdmissionResponse(admitted=False, phase=None))
        first_phase = (
            unpooled
            and task.status == TaskStatus.PENDING
            and task.build_phase_token is None
            and task.model_budget_direct_grant_token is None
        )
        if not SchedulerRepository(session).claim_direct_build(task.id, confirmation):
            return wait_for_slot()
        generation = record_direct_grant(
            task, attempt, dispatch.id, grant_token, confirmation, daytona=daytona, first_phase=first_phase
        )
        BenchmarkRepository(session).save(task)
        session.commit()
        benchmark, _, dispatch = _owned_dispatch(session, invocation, body.ref, live=True, admission=True)
        task = _task(session, benchmark, body.attempt)
        return _finish_direct_handoff(session, invocation, body, benchmark, dispatch, task, grant_token, generation)
    if state is BudgetState.OFF and not fence_budget_off(session, scope_budget_keys(scope)):
        return complete_response(session, DirectAdmissionResponse(admitted=False, phase=None))
    if task.status == TaskStatus.PENDING:
        mark_budget_wait(task, None)
    binding = task.model_budget_grant_binding
    new_build_phase = task.build_phase_token is None or (
        binding is not None and previous_token == task.build_phase_token
    )
    if not new_build_phase and binding is not None and binding.handoff.phase_delivery == "unstarted":
        return complete_response(session, DirectAdmissionResponse(admitted=None, phase=None))
    task.status = TaskStatus.BUILDING
    if new_build_phase:
        task.task_breakdown = None
        task.build_phase_token = uuid4()
        task.build_phase_dispatch_id = body.ref.dispatch_id
    phase = _begin_direct_phase(
        benchmark, task, new_build_phase=new_build_phase, worker_supports_witness=body.daytona_first_create_witness
    )
    phase.replacement = begin_unmanaged_direct_phase(task, dispatch.id, phase.token, body.delivery_id, new_build_phase)
    BenchmarkRepository(session).save(task)
    session.commit()
    return complete_response(session, DirectAdmissionResponse(admitted=True, phase=phase))


@router.post(
    "/report_build_unstarted",
    response_model=TaskDecision,
    description="Report that an interrupted build never entered sandbox creation.",
)
def report_build_unstarted(
    body: TaskBuildUnstartedRequest | TaskDeliveryInterruptedRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref, live=False)
    try:
        task = _task(session, benchmark, body.attempt)
    except ExecutionAuthorityRevoked:
        return complete_response(session, TaskDecision(accepted=False))
    if isinstance(body, TaskDeliveryInterruptedRequest):
        accepted = record_interrupted_delivery(session, task, body.ref.dispatch_id, body.delivery_id)
    else:
        accepted = (
            task.build_phase_dispatch_id == body.ref.dispatch_id
            and task.build_phase_token == body.phase.token
            and record_unstarted_build(task, body.ref.dispatch_id)
        )
    if accepted:
        session.commit()
    return complete_response(session, TaskDecision(accepted=accepted))


@router.post(
    "/transition_task",
    response_model=TaskDecision,
    description="Transition an owned task attempt when its expected status matches.",
)
def transition_task(
    body: TaskMutationRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark, _, dispatch = _owned_dispatch(session, invocation, body.ref, live=True, admission=False)
    task = _task(session, benchmark, body.attempt)
    require_task_attempt_owner(body.ref.dispatch_id, task)
    if grant_handoff_pending(task) and body.to_status != TaskStatus.STOPPED:
        return complete_response(session, TaskDecision(accepted=False))
    expected = body.expected_status
    allowed = (
        task.status in expected
        if isinstance(expected, list)
        else task.status == expected
        if expected is not None
        else task.status not in (TaskStatus.FINISHED, TaskStatus.ERROR, TaskStatus.STOPPED)
    )
    if not allowed:
        return complete_response(session, TaskDecision(accepted=False))
    terminal = body.to_status in (TaskStatus.FINISHED, TaskStatus.ERROR, TaskStatus.STOPPED)
    if terminal:
        RemoteGraderRepository(session).close_attempt(task.id, task_attempt_id(task.id, task.started_at))
    task.status = body.to_status
    if body.to_status in (TaskStatus.FINISHED, TaskStatus.ERROR):
        task.finished_at = datetime.now(UTC)
    if body.to_status == TaskStatus.FINISHED:
        record_attempt_finish(session, task, body.attempt.started_at, benchmark.name, dispatch.model_budget_scope)
    if body.to_status in (TaskStatus.PENDING, TaskStatus.EVALUATING, TaskStatus.STOPPED):
        task.build_phase_dispatch_id = None
        task.build_phase_token = None
    if body.to_status == TaskStatus.PENDING:
        task.task_breakdown = None
    if body.to_status in (TaskStatus.PENDING, TaskStatus.STOPPED):
        task.evaluation_phase_dispatch_id = None
        task.evaluation_phase_token = None
    BenchmarkRepository(session).save(task)
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/ensure_task_deadline",
    response_model=TaskDeadlineResponse,
    description="Return or create the credited wall deadline for an owned task attempt.",
)
def ensure_task_deadline(
    body: TaskEvaluationRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDeadlineResponse:
    benchmark = _owner(session, invocation, body.ref, shared=True)
    task = _task(session, benchmark, body.attempt)
    require_task_attempt_owner(body.ref.dispatch_id, task)
    if task.status == TaskStatus.STOPPED:
        raise ExecutionAuthorityRevoked("Task stopped")
    if task.credited_wall_deadline_at is None:
        task.credited_wall_deadline_at = datetime.now(UTC) + timedelta(seconds=_TASK_WALL_SECONDS)
        BenchmarkRepository(session).save(task)
        session.commit()
    return complete_response(session, TaskDeadlineResponse(deadline=task.credited_wall_deadline_at))


@router.post(
    "/read_source_rejection",
    response_model=SourceRejectionResponse,
    description="Return the provider's refusal of a sandbox source for another errored task in the run.",
)
def read_source_rejection(
    body: SourceRejectionRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> SourceRejectionResponse:
    benchmark = _owner(session, invocation, body.ref, shared=True, lock=False)
    message = BenchmarkRepository(session).source_rejection(benchmark.id, body.source)
    return complete_response(session, SourceRejectionResponse(message=message))


@router.post(
    "/save_task_resume",
    response_model=TaskDecision,
    description="Save the evaluation checkpoint for an owned task phase.",
)
def save_task_resume(
    body: TaskResumeRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref, shared=True)
    task = _task(session, benchmark, body.attempt)
    require_task_phase_owner(body.ref.dispatch_id, body.phase, scope="evaluation", task=task)
    if task.status != TaskStatus.EVALUATING:
        return complete_response(session, TaskDecision(accepted=False))
    task.eval_resume_state = body.state
    BenchmarkRepository(session).save(task)
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/claim_task_evaluation",
    response_model=TaskEvaluationResponse,
    description="Claim evaluation authority for an owned task attempt.",
)
def claim_task_evaluation(
    body: TaskEvaluationRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskEvaluationResponse:
    return _claim_task_evaluation(body, invocation, session, checkpoint_preclaim=False)


@router.post(
    "/try_claim_task_evaluation",
    response_model=TaskEvaluationResponse,
    description="Claim a queued evaluation checkpoint when the run has capacity.",
)
def try_claim_task_evaluation(
    body: TaskEvaluationRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskEvaluationResponse:
    return _claim_task_evaluation(body, invocation, session, checkpoint_preclaim=True)


def _claim_task_evaluation(
    body: TaskEvaluationRequest, invocation: Invocation, session: Session, *, checkpoint_preclaim: bool
) -> TaskEvaluationResponse:
    states = (
        _preflight_default_concurrency(session, invocation, body.ref, queued_only=True) if checkpoint_preclaim else {}
    )
    benchmark, _, dispatch = _owned_dispatch(
        session, invocation, body.ref, live=True, admission=False, shared=not checkpoint_preclaim
    )
    task = _task(session, benchmark, body.attempt)
    if task.status != TaskStatus.EVALUATING:
        return complete_response(session, TaskEvaluationResponse(phase=None, resume_state=None))
    require_task_attempt_owner(body.ref.dispatch_id, task)
    if checkpoint_preclaim and (
        benchmark.arguments.queue_pool_id is None
        or benchmark.status != BenchmarkStatus.IN_PROGRESS
        or task.eval_resume_state is None
    ):
        return complete_response(session, TaskEvaluationResponse(phase=None, resume_state=None))
    if task.evaluation_phase_token is None:
        repository = BenchmarkRepository(session)
        if checkpoint_preclaim:
            state = snapshot_scope_budget_state(dispatch.model_budget_scope, states)
            bound_during_outage = (
                state is BudgetState.UNREACHABLE
                and benchmark.arguments.use_default_concurrency
                and matching_grant_binding(task, dispatch.id) is not None
            )
            if (
                not budget_controls_concurrency(benchmark, state)
                and not bound_during_outage
                and repository.count_occupied_queued_slots(task.org_id, benchmark.id) >= benchmark.arguments.concurrency
            ):
                return complete_response(session, TaskEvaluationResponse(phase=None, resume_state=None))
        task.evaluation_phase_token = uuid4()
        task.evaluation_phase_dispatch_id = body.ref.dispatch_id
        task.build_phase_dispatch_id = None
        repository.save(task)
        session.commit()
    return complete_response(
        session,
        TaskEvaluationResponse(phase=PhaseRef(token=task.evaluation_phase_token), resume_state=task.eval_resume_state),
    )


@router.post(
    "/write_task_breakdown",
    response_model=TaskDecision,
    description="Record generation timing and exit reason before grading an owned task attempt.",
)
def write_task_breakdown(
    body: TaskBreakdownRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref, shared=True)
    task = _task(session, benchmark, body.attempt)
    require_task_attempt_owner(body.ref.dispatch_id, task)
    if task.status != TaskStatus.IN_PROGRESS:
        return complete_response(session, TaskDecision(accepted=False))
    repository = BenchmarkRepository(session)
    breakdown = repository.get_or_create_task_breakdown(task)
    breakdown.sandbox_build_duration = body.sandbox_build_duration
    breakdown.agent_run_duration = body.agent_run_duration
    breakdown.agent_caused_exit_reason = body.agent_caused_exit_reason
    task.status = TaskStatus.EVALUATING
    task.build_phase_token = None
    repository.save(task)
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/write_task_accounting",
    response_model=TaskDecision,
    description="Record generation accounting for an owned task attempt.",
)
def write_task_accounting(
    body: TaskAccountingRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref, shared=True)
    task = _task(session, benchmark, body.attempt)
    if task.status == TaskStatus.STOPPED:
        return complete_response(session, TaskDecision(accepted=False))
    repository = BenchmarkRepository(session)
    breakdown = repository.get_or_create_task_breakdown(task)
    summary = body.summary
    for key in (
        "accounting_id",
        "base_generation_allowance_seconds",
        "cumulative_time_credit_cap_seconds",
        "external_service_overhead_seconds",
        "external_service_credit_applied_seconds",
        "external_service_credit_revision",
        "generation_elapsed_seconds",
    ):
        setattr(breakdown, key, summary[key])
    repository.save(task)
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/write_task_search_costs",
    response_model=TaskDecision,
    description="Record search costs for an owned task attempt.",
)
def write_task_search_costs(
    body: TaskSearchCostsRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref, shared=True)
    task = _task(session, benchmark, body.attempt)
    attempt_id = task_attempt_id(task.id, task.started_at)
    if body.rollout:
        attempt_id = f"{attempt_id}:rollout-{body.rollout}"
    CostRepository(session).add_search_costs(
        benchmark_id=benchmark.id,
        attempt_id=search_cost_source_id(attempt_id, body.step_name),
        charges=body.charges,
        run_attempt_id=attempt_id,
    )
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/finish_task_evaluation",
    response_model=TaskDecision,
    description="Persist an evaluation result and finish its owned task attempt.",
)
def finish_task_evaluation(
    body: TaskResultRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark, _, dispatch = _owned_dispatch(session, invocation, body.ref, live=True, admission=False)
    task = _task(session, benchmark, body.attempt)
    require_task_phase_owner(body.ref.dispatch_id, body.phase, scope="evaluation", task=task)
    if task.status not in (TaskStatus.EVALUATING, TaskStatus.ERROR):
        return complete_response(session, TaskDecision(accepted=False))
    repository = BenchmarkRepository(session)
    breakdown = repository.get_task_breakdown(task.task_breakdown) if task.task_breakdown else None
    exit_reason = AgentCausedExitReason(body.agent_caused_exit_reason) if body.agent_caused_exit_reason else None
    if body.resumed and exit_reason is None and breakdown is not None:
        exit_reason = breakdown.agent_caused_exit_reason
    repository.save(
        EvaluationResult(
            org_id=task.org_id,
            task=task.id,
            instance_id=body.instance_id,
            agent_caused_exit_reason=exit_reason,
            result=body.result,
        )
    )
    if breakdown is not None:
        breakdown.evaluation_run_duration = body.evaluation_run_duration
        if body.sandbox_run_duration is not None:
            breakdown.sandbox_run_duration = body.sandbox_run_duration
        repository.save(breakdown)
    task.status = TaskStatus.FINISHED
    task.finished_at = datetime.now(UTC)
    task.evaluation_phase_dispatch_id = None
    task.evaluation_phase_token = None
    RemoteGraderRepository(session).close_attempt(task.id, task_attempt_id(task.id, task.started_at))
    record_attempt_finish(session, task, body.attempt.started_at, benchmark.name, dispatch.model_budget_scope)
    repository.save(task)
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/fail_task",
    response_model=TaskDecision,
    description="Record a failure for an owned task attempt and update its status.",
)
def fail_task(
    body: TaskFailureRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref)
    task = _task(session, benchmark, body.attempt)
    if task.status in (TaskStatus.STOPPED, TaskStatus.FINISHED, TaskStatus.ERROR) or (
        body.expected_status is not None and task.status != body.expected_status
    ):
        return complete_response(session, TaskDecision(accepted=False))
    owner_id = task_failure_dispatch_id(task)
    if owner_id is None and task.status == TaskStatus.BUILDING:
        reservation = SandboxBuildReservationRepository(session).lock_attempt(task.id, task.started_at)
        if reservation is not None:
            owner_id = reservation.executor_dispatch_id
    if owner_id not in (None, body.ref.dispatch_id):
        raise ExecutionAuthorityRevoked("Task attempt authority changed")
    retain_evaluation_phase = (
        task.status == TaskStatus.EVALUATING
        and task.evaluation_phase_dispatch_id == body.ref.dispatch_id
        and task.evaluation_phase_token is not None
    )
    failure = body.failure
    repository = BenchmarkRepository(session)
    if body.agent_caused_exit_reason is not None and task.status == TaskStatus.IN_PROGRESS:
        repository.get_or_create_task_breakdown(task).agent_caused_exit_reason = body.agent_caused_exit_reason
    repository.save(
        ErrorResult(
            org_id=task.org_id,
            task=task.id,
            error_message=failure.message,
            producer=failure.producer,
            operation=failure.operation,
            error_type=failure.error_type,
            category=failure.category,
            cause_code=failure.cause_code,
            phase=failure.phase,
            transient=failure.transient,
            sandbox_provider=failure.sandbox_provider,
            retry_scheduled=body.retry_scheduled,
            failed_attempt_number=body.failed_attempt_number,
            sandbox_source=failure.sandbox_source,
            attempt_id=task_attempt_id(task.id, task.started_at),
        )
    )
    if not body.retry_scheduled:
        retire_unaccepted_grant(session, task)
        task.status = TaskStatus.ERROR
        task.finished_at = datetime.now(UTC)
        task.build_phase_dispatch_id = None
        task.build_phase_token = None
        if not retain_evaluation_phase:
            task.evaluation_phase_dispatch_id = None
            task.evaluation_phase_token = None
        RemoteGraderRepository(session).close_attempt(task.id, task_attempt_id(task.id, task.started_at))
        repository.save(task)
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/publish_native_output",
    response_model=TaskDecision,
    description="Publish a native output descriptor for an owned active task attempt.",
)
def publish_output(
    body: NativeOutputRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref, shared=True)
    task = _task(session, benchmark, body.attempt)
    require_task_attempt_owner(body.ref.dispatch_id, task)
    if task.status not in (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS) or grant_handoff_pending(task):
        return complete_response(session, TaskDecision(accepted=False))
    publish_native_output(session, task, body.descriptor)
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/clear_native_output",
    response_model=TaskDecision,
    description="Clear a native output descriptor for an owned task attempt.",
)
def clear_output(
    body: NativeOutputRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref, live=False, shared=True)
    task = _task(session, benchmark, body.attempt)
    clear_native_output(session, task, body.descriptor)
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/record_sandbox_link", response_model=TaskDecision, description="Record a sandbox linked to an owned run."
)
def record_link(
    body: SandboxLinkRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    if body.benchmark_id != body.ref.benchmark_id:
        raise HTTPException(status_code=403)
    benchmark, _, dispatch = _owned_dispatch(session, invocation, body.ref, live=False, admission=False, shared=True)
    BenchmarkRepository(session).record_sandbox_link(
        body.provider, body.sandbox_id, body.benchmark_id, body.seen_at or datetime.now(UTC), body.attempt_id
    )
    if body.task_row_id is not None and body.build_phase is not None and body.attempt_id is not None:
        record_build_sandbox(
            ModelBudgetRepository(session),
            SandboxBuildReservationRepository(session),
            benchmark,
            dispatch,
            body.task_row_id,
            body.build_phase,
            body.attempt_id,
            body.provider,
            body.sandbox_id,
        )
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/record_sandbox_checkpoint",
    response_model=TaskDecision,
    description="Record a sandbox checkpoint taken for an attempt in an owned run.",
)
def record_checkpoint(
    body: SandboxCheckpointRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    if body.benchmark_id != body.ref.benchmark_id:
        raise HTTPException(status_code=403)
    _owned_dispatch(session, invocation, body.ref, live=False, admission=False, shared=True)
    SandboxCheckpointRepository(session).record(
        SandboxCheckpointRecord(
            provider=body.provider,
            ref=body.checkpoint_ref,
            benchmark_id=body.benchmark_id,
            attempt_id=body.attempt_id,
            sandbox_id=body.sandbox_id,
            kind=body.kind,
            reason=body.reason,
            created_at=body.created_at,
        )
    )
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/record_sandbox_cost",
    response_model=TaskDecision,
    description="Record the cost of a sandbox linked to an owned run.",
)
def record_cost(
    body: SandboxCostRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> TaskDecision:
    benchmark = _owner(session, invocation, body.ref, live=False, shared=True)
    if body.benchmark_id != benchmark.id:
        raise HTTPException(status_code=403)
    CostRepository(session).add_sandbox_cost(
        benchmark_id=body.benchmark_id,
        provider=body.provider,
        sandbox_id=body.sandbox_id,
        amount_usd=body.amount_usd,
        usage_end=body.usage_end,
    )
    session.commit()
    return complete_response(session, TaskDecision(accepted=True))


@router.post(
    "/issue_remote_grader_grant",
    response_model=RemoteGraderGrantResponse,
    description="Issue a remote grading grant for an assigned task attempt in an owned dispatch.",
)
def issue_remote_grader_grant_control(
    body: RemoteGraderGrantRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> RemoteGraderGrantResponse:
    benchmark, _, dispatch = _owned_dispatch(session, invocation, body.ref, live=True, admission=False)
    if dispatch.assigned_task_ids is None or body.attempt.task_id not in dispatch.assigned_task_ids:
        raise HTTPException(status_code=403)
    task = _task(session, benchmark, body.attempt)
    if grant_handoff_pending(task) or not (
        (
            task.build_phase_dispatch_id == dispatch.id
            and (task.status == TaskStatus.IN_PROGRESS or task.build_phase_token is not None)
        )
        or (task.evaluation_phase_dispatch_id == dispatch.id and task.evaluation_phase_token is not None)
    ):
        raise HTTPException(status_code=403)
    repository = RemoteGraderRepository(session)
    org = repository.get_org(benchmark.org_id)
    assert org is not None
    gateway_secret_ref = selected_project_gateway_reference(
        benchmark.arguments.contract.secrets,
        org,
        benchmark.arguments.selected_project_gateway_secret_ref,
        benchmark.name,
        benchmark.custom_benchmark_service,
    )
    if gateway_secret_ref is None:
        raise HTTPException(status_code=409, detail="Remote grading project binding is ineligible")
    token = issue_remote_grader_grant(
        session,
        benchmark_id=benchmark.id,
        task_row_id=task.id,
        attempt_id=task_attempt_id(task.id, task.started_at),
        worker_service=body.worker_service,
        gateway_secret_ref=gateway_secret_ref,
    )
    return complete_response(session, RemoteGraderGrantResponse(grant_token=token))


@router.post(
    "/grant_egress_policy",
    response_model=EgressGrantResponse,
    description="Grant an egress proxy policy for a task in an owned dispatch.",
)
def grant_egress_policy(
    body: EgressGrantRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> EgressGrantResponse:
    benchmark = _owner(session, invocation, body.ref)
    task = BenchmarkRepository(session).get_task_by_id(body.task_row_id)
    if task is not None and task.benchmark != benchmark.id:
        raise HTTPException(status_code=403)
    if task is not None and grant_handoff_pending(task):
        return complete_response(session, EgressGrantResponse(accepted=False))
    accepted = EgressPolicyRepository(session).grant(
        benchmark.id,
        body.task_row_id,
        EgressProxyPolicy(
            key_id=body.key_id,
            benchmark_id=benchmark.id,
            token_sha256=body.token_sha256,
            methods=body.methods,
            domains=body.domains,
            expires_at=body.expires_at,
            inspect_domains=body.inspect_domains,
            held_domains=body.held_domains,
            gateway_url=body.gateway_url,
        ),
    )
    session.commit()
    return complete_response(session, EgressGrantResponse(accepted=accepted))


@router.post(
    "/revoke_egress_policy",
    response_model=EgressGrantResponse,
    description="Revoke an egress proxy key within an owned dispatch benchmark.",
)
def revoke_egress_policy(
    body: EgressRevokeRequest,
    invocation: Invocation = Depends(authenticated_invocation),
    session: Session = Depends(get_session),
) -> EgressGrantResponse:
    benchmark, _, _ = _owned_dispatch(session, invocation, body.ref, live=False, admission=False)
    EgressPolicyRepository(session).revoke_owned(benchmark.id, body.task_row_id, body.key_id)
    session.commit()
    return complete_response(session, EgressGrantResponse(accepted=True))
