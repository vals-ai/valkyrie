import time
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field, replace
from uuid import UUID, uuid4

from benchmark_service import SandboxProviderConfig, SandboxCreatedData
from benchmark_service.schemas import EgressPolicy

from tracker.clients.benchmark_service import run_benchmark_service_websocket
from tracker.domain import AgentCausedExitReason, FailurePhase
from tracker.services.datasets.healthcheck import HealthcheckError
from tracker.services.datasets.retrieve_task import StepPlan, TaskFolderResponse
from tracker.clients.dataset_tasks import DatasetTaskService
from tracker.services.datasets.steps import StepOutcome, StepSetupError
from tracker.exceptions import AgentRunFailedError, OutputArtifactError
from tracker.external_service_gateway import (
    ExternalServiceDeadlineController,
    GenerationAccountingSummary,
    ScopedAccountingSnapshot,
    combine_accounting,
)
from tracker.logging import get_logger
from tracker.logging.events import LogEvent
from tracker.runtime.run_egress import ScopedGateway
from tracker.runtime.task_logs import TaskLogBuffer

logger = get_logger(__name__)

AccountingSink = Callable[[GenerationAccountingSummary], Awaitable[None]]
StepGeneration = Callable[
    [StepPlan, ExternalServiceDeadlineController, AccountingSink],
    Awaitable[tuple[AgentCausedExitReason | None, float]],
]


@dataclass
class StepRun:
    service: DatasetTaskService
    task: TaskFolderResponse
    task_id: str
    benchmark_id: UUID
    sandbox_id: str
    sandbox_name: str
    sandbox_provider: SandboxProviderConfig
    task_logs: TaskLogBuffer
    generate: StepGeneration
    persist_accounting: AccountingSink
    on_sandbox_created: Callable[[SandboxCreatedData], None]
    until_stream_ends: Callable[[Awaitable[StepOutcome]], Awaitable[StepOutcome]]
    set_phase: Callable[[FailurePhase], None]
    redact: Callable[[str], str]
    restrict_egress: Callable[[EgressPolicy | None, str, str], Awaitable[None]] | None
    grading_gateway: Callable[[str], AbstractAsyncContextManager[ScopedGateway | None]]


@dataclass
class StepsResult:
    outcomes: list[StepOutcome] = field(default_factory=list)
    abnormal_exit: AgentCausedExitReason | None = None
    agent_time: float = 0.0
    evaluation_time: float = 0.0
    agent_failure: Exception | None = None


async def run_steps(
    run: StepRun, controller: ExternalServiceDeadlineController, *, scope_gateway_credit: bool
) -> StepsResult:
    result = StepsResult()
    accounting: list[GenerationAccountingSummary] = []
    counter = controller.snapshot
    remaining_credit_seconds = controller.credit_cap_seconds
    task_credit_cap_seconds = controller.summary().cumulative_time_credit_cap_seconds
    log_output = run.task_logs.write

    scoped = scope_gateway_credit and len(run.task.steps) > 1

    for index, step in enumerate(run.task.steps):
        if run.restrict_egress is not None:
            await run.restrict_egress(run.task.egress.setup_task, step.name, "setup")
        run.set_phase(FailurePhase.SETUP if index == 0 else FailurePhase.EVALUATION)
        run.task_logs.last_log_time = time.monotonic()
        try:
            await run_benchmark_service_websocket(
                run.service.prepare_step(
                    run.task_id,
                    run.sandbox_id,
                    step.name,
                    on_message=log_output,
                    sandbox_provider=run.sandbox_provider,
                )
            )
        except (StepSetupError, HealthcheckError) as error:
            problem = run.redact(str(error))
            if index == 0:
                raise type(error)(problem) from None
            log_output(f"[WARNING] Step {step.name!r} could not start, so the task stops here: {problem}")
            result.outcomes.append(StepOutcome(step.name, None, problem=problem))
            break
        snapshot = counter
        if scoped and counter is not None:
            snapshot = ScopedAccountingSnapshot(
                accounting_id=f"{counter.accounting_id}.{uuid4().hex}",
                cumulative_neutral_overhead_ms=0,
                revision=0,
                task_snapshot=counter,
            )
        step_controller = replace(
            controller,
            base_allowance_seconds=step.agent_timeout,
            credit_cap_seconds=remaining_credit_seconds,
            snapshot=snapshot,
            baseline_overhead_ms=snapshot.cumulative_neutral_overhead_ms if snapshot is not None else 0,
        )

        async def persist_accounting(summary: GenerationAccountingSummary) -> None:
            observed = step_controller.snapshot
            await run.persist_accounting(
                combine_accounting(
                    [*accounting, summary],
                    task_credit_cap_seconds=task_credit_cap_seconds,
                    task_snapshot=observed.task_snapshot if isinstance(observed, ScopedAccountingSnapshot) else None,
                )
            )

        try:
            step_exit, step_run_time = await run.generate(step, step_controller, persist_accounting)
        except (AgentRunFailedError, OutputArtifactError) as error:
            if index == 0:
                raise
            log_output(f"[WARNING] Step {step.name!r} failed, so the task stops here: {error}")
            result.outcomes.append(StepOutcome(step.name, None, problem=str(error)))
            result.agent_failure = error
            result.agent_time += step_controller.active_elapsed_seconds
            break
        observed = step_controller.snapshot
        counter = observed.task_snapshot if isinstance(observed, ScopedAccountingSnapshot) else observed
        accounting.append(step_controller.summary())
        remaining_credit_seconds -= step_controller.applied_credit_seconds()
        result.agent_time += step_run_time
        result.abnormal_exit = result.abnormal_exit or step_exit
        run.set_phase(FailurePhase.EVALUATION)
        evaluation_started = time.perf_counter()
        logger.info(
            "task.evaluation.start",
            extra={
                "event": LogEvent.TASK_EVALUATION_START,
                "benchmark_id": str(run.benchmark_id),
                "task_id": run.task_id,
                "sandbox_id": run.sandbox_id,
                "sandbox_name": run.sandbox_name,
                "step": step.name,
            },
        )
        if run.restrict_egress is not None:
            await run.restrict_egress(step.egress_evaluation, step.name, "evaluation")
        run.task_logs.last_log_time = time.monotonic()
        async with run.grading_gateway(step.name) as gateway:
            outcome = await run.until_stream_ends(
                run_benchmark_service_websocket(
                    run.service.grade_step(
                        run.task_id,
                        run.sandbox_id,
                        step.name,
                        on_message=log_output,
                        on_sandbox_created=run.on_sandbox_created,
                        sandbox_provider=run.sandbox_provider,
                        grading_gateway=gateway,
                    )
                )
            )
        result.evaluation_time += time.perf_counter() - evaluation_started
        if outcome.problem is not None:
            outcome = outcome._replace(problem=run.redact(outcome.problem))
        result.outcomes.append(outcome)
        if outcome.problem is not None:
            log_output(f"[WARNING] Step {step.name!r} could not be graded, so the task stops here")
            break
        if outcome.stopped is not None:
            log_output(f"Step {step.name!r} stopped the task: {outcome.stopped}")
            break
    return result
