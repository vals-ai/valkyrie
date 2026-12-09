import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from benchmark_service import SandboxNotFoundError
from benchmark_service.client import BenchmarkServiceClient, BenchmarkServiceError, BenchmarkServiceStreamIdleError
from benchmark_service.schemas import (
    EvalSandboxSpec,
    GradingRequirementsResponse,
    RetrieveTaskResponse,
    SandboxRecoveryPolicy,
)
from sqlmodel import Session, col, select

from tests.unit.services.task_execution_support import (
    create_task_environment,
    finalize_agent_generation,
    make_retrieve_task_response,
    run_process_task,
)
from tests.utils import TEST_ORG_ID
from tracker.database.models import Benchmark, ErrorResult, EvaluationResult, Task
from tracker.domain import BenchmarkStatus, FailureCategory, FailurePhase, TaskStatus
from tracker.exceptions import SandboxSetupError
from tracker.runtime.services import RuntimeServices
from tracker.services.failures import AUTO_RETRY_LIMIT
from tracker.types import AgentContractRequest
import tracker.services.tasks.execute as task_execution_module

NEON_POST_START = "tornado.websocket.WebSocketClosedError: 500 Internal Server Error"
FAB_01_034 = (
    "Harbor verifier failed with exit code 1: Eval model google/gemini-3.8-flash failed for check: "
    "ProviderError: Model produced invalid structured output"
)
TB4_KS_SOLVER = "VerifierTimeoutError: Command execution exceeded timeout of 180.0s"
TB4_KS_SOLVER_RESULT = {
    "task_name": "ks-solver-cpp",
    "trial_name": "ks-solver-cpp-evaluation",
    "verifier_result": None,
    "exception_info": TB4_KS_SOLVER,
}
GRADER_RETRYABLE = [
    BenchmarkServiceError(FAB_01_034, status_code=500),
    BenchmarkServiceStreamIdleError(idle_s=3601.0, health_ok=True),
]
PRIOR_MIXED_CAUSES = [
    (FailurePhase.SETUP, "sandbox_setup_failed"),
    (FailurePhase.AGENT, "sandbox_not_found"),
    (FailurePhase.EVALUATION, "grader_error"),
]


def _seed_prior_retries(session: Session, task: Task, count: int) -> None:
    for phase, cause in PRIOR_MIXED_CAUSES[:count]:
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


def _add_last_run(
    session: Session,
    benchmark_id: Any,
    task: Task,
    *,
    error_type: str,
    cause_code: str | None,
    retried: bool,
    task_status: TaskStatus = TaskStatus.ERROR,
) -> None:
    current = session.get(Benchmark, benchmark_id)
    assert current is not None
    last_run = Benchmark.model_validate(
        current.model_dump(exclude={"id", "agent_name", "agent_model", "dataset", "queue_pool_id", "shown_dataset"})
        | {
            "status": BenchmarkStatus.FINISHED,
            "started_at": datetime.now(UTC) - timedelta(days=1),
            "finished_at": datetime.now(UTC) - timedelta(hours=20),
        }
    )
    session.add(last_run)
    session.commit()
    last_task = Task(
        org_id=TEST_ORG_ID,
        task_id=task.task_id,
        benchmark=last_run.id,
        status=task_status,
        started_at=datetime.now(UTC) - timedelta(hours=22),
    )
    session.add(last_task)
    session.commit()
    session.add(
        ErrorResult(
            org_id=TEST_ORG_ID,
            task=last_task.id,
            error_message="earlier failure",
            error_type=error_type,
            cause_code=cause_code,
            phase=FailurePhase.SETUP,
            category=FailureCategory.INFRASTRUCTURE,
            retry_scheduled=retried,
        )
    )
    session.commit()


def _errors(session: Session, task: Task) -> list[ErrorResult]:
    session.expire_all()
    return list(
        session.exec(select(ErrorResult).where(col(ErrorResult.task) == task.id).order_by(col(ErrorResult.created_at)))
    )


class _SlowResultStream:
    def __init__(self, silence_s: float) -> None:
        self._silence_s = silence_s
        self._sent = False

    def __aiter__(self) -> "_SlowResultStream":
        return self

    async def __anext__(self) -> str:
        if self._sent:
            raise StopAsyncIteration
        await asyncio.sleep(self._silence_s)
        self._sent = True
        return json.dumps({"type": "result", "data": {"status": "success", "score": 1.0}})


def _slow_ws(silence_s: float) -> AsyncMock:
    connection = AsyncMock()
    connection.__aenter__.return_value = connection
    connection.__aexit__.return_value = False
    connection.__aiter__.side_effect = lambda: _SlowResultStream(silence_s)
    connection.close_code = 1000
    connection.close_reason = ""
    return connection


SAVED_STATE = {"artifact_prefix": "s3://bucket/run"}


def _patch_grading_discovery(monkeypatch: pytest.MonkeyPatch, benchmark_name: str) -> None:
    monkeypatch.setattr(task_execution_module, "selected_project_gateway_reference", Mock(return_value="gateway"))
    monkeypatch.setitem(task_execution_module.WORKER_SERVICE_FOR_BENCHMARK, benchmark_name, "vcb")
    monkeypatch.setattr(
        BenchmarkServiceClient,
        "grading_requirements_response",
        AsyncMock(return_value=GradingRequirementsResponse(models=[])),
    )
    monkeypatch.setattr(BenchmarkServiceClient, "grading_requirements", AsyncMock(return_value=[]))
    monkeypatch.setattr(task_execution_module, "EGRESS_PROXY", None)
    monkeypatch.setattr(task_execution_module, "resolve_secrets", AsyncMock(return_value={}))


def _setup_error(cause_code: str) -> SandboxSetupError:
    error = SandboxSetupError("Daytona sandbox setup failed")
    error.cause_code = cause_code
    return error


def _patch_agent_run(
    monkeypatch: pytest.MonkeyPatch,
    agent_error: Exception | None,
    setup_errors: list[Exception] | None = None,
    agent_failures: int | None = None,
) -> dict[str, int]:
    counts = {"sandboxes": 0, "agent_runs": 0}
    pending_setup_errors = list(setup_errors or [])

    async def install_agent_dependencies(*_args: Any, **_kwargs: Any) -> None:
        if pending_setup_errors:
            raise pending_setup_errors.pop(0)

    @asynccontextmanager
    async def create_sandbox(*_args: Any, **_kwargs: Any) -> AsyncGenerator[AsyncMock, None]:
        counts["sandboxes"] += 1
        sandbox = AsyncMock()
        sandbox.id = sandbox.name = f"sandbox-{counts['sandboxes']}"
        yield sandbox

    async def run_agent(
        *_args: Any, deadline_controller: Any, on_external_service_finalized: Any, **_kwargs: Any
    ) -> tuple[None, float]:
        counts["agent_runs"] += 1
        if agent_error is not None and (agent_failures is None or counts["agent_runs"] <= agent_failures):
            raise agent_error
        await finalize_agent_generation(
            deadline_controller=deadline_controller, on_external_service_finalized=on_external_service_finalized
        )
        return None, 0.0

    async def retrieve_task(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
        return make_retrieve_task_response(problem_path="/tmp/problem.txt")

    monkeypatch.setattr(task_execution_module, "_SANDBOX_RETRY_DELAY_SECONDS", 0)
    monkeypatch.setattr(task_execution_module.TaskLogBuffer, "buffer_logs", Mock())
    monkeypatch.setattr(task_execution_module, "create_sandbox", create_sandbox)
    monkeypatch.setattr(task_execution_module, "install_agent_dependencies", install_agent_dependencies)
    monkeypatch.setattr(task_execution_module, "run_agent", run_agent)
    monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", retrieve_task)
    return counts


@pytest.mark.description("Automatic retries in the task runner for benchmarks#4588 and #4589.")
class TestTaskAutoRetry:
    @pytest.mark.description(
        "A sandbox lost after the agent starts reruns the agent on a fresh sandbox and scores, with one retry row."
    )
    async def test_infra_after_agent_start_reruns_on_a_fresh_sandbox(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        counts = _patch_agent_run(monkeypatch, SandboxNotFoundError(NEON_POST_START), agent_failures=1)
        monkeypatch.setattr(
            BenchmarkServiceClient, "evaluate_instance", AsyncMock(return_value={"status": "success", "score": 1.0})
        )

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == TaskStatus.FINISHED
        assert counts == {"sandboxes": 2, "agent_runs": 2}
        [error] = _errors(control_postgres_session, task)
        assert error.retry_scheduled is True
        assert error.phase == FailurePhase.AGENT
        assert error.error_type == "SandboxNotFoundError"
        assert error.failed_attempt_number == 1
        assert NEON_POST_START in error.error_message

    @pytest.mark.description(
        "The fourth failure ends in ERROR, counting setup, post-start and grader retries together."
    )
    async def test_fourth_failure_of_any_cause_ends_in_error(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        _seed_prior_retries(control_postgres_session, task, AUTO_RETRY_LIMIT)
        _patch_agent_run(monkeypatch, SandboxNotFoundError(NEON_POST_START))

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == TaskStatus.ERROR
        give_up = _errors(control_postgres_session, task)[-1]
        assert give_up.retry_scheduled is False
        assert give_up.error_type == "SandboxNotFoundError"
        assert give_up.failed_attempt_number == AUTO_RETRY_LIMIT + 1
        assert f"Automatic retry limit ({AUTO_RETRY_LIMIT}) exhausted" in give_up.error_message

    @pytest.mark.description(
        "A grader error with a saved checkpoint resumes grading once more and scores, and never starts the agent."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize("grader_error", GRADER_RETRYABLE)
    @pytest.mark.parametrize("prior_retries", [0, 2])
    async def test_grader_error_with_checkpoint_retries_grading_only(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        grader_error: Exception,
        prior_retries: int,
    ) -> None:
        task, saved_state, mocks = await self._run_resume(
            contract,
            control_postgres_session,
            bound_controls,
            monkeypatch,
            runtime_services,
            grader_error,
            prior_retries,
        )

        assert task.status == TaskStatus.FINISHED
        assert saved_state == SAVED_STATE
        mocks["create_sandbox"].assert_not_called()
        assert mocks["retrieve_task"].await_count <= 1
        latest = _errors(control_postgres_session, task)[-1]
        assert latest.retry_scheduled is True
        assert latest.phase == FailurePhase.EVALUATION
        assert str(grader_error) in latest.error_message

    @pytest.mark.description(
        "A grader error after a saved checkpoint is graded again from the checkpoint, and the agent starts only once."
    )
    async def test_grader_retry_scores_on_the_next_attempt_with_one_agent_start(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        contract = contract.model_copy(
            update={"secrets": {"MODEL_GATEWAY_URL": "gateway", "MODEL_GATEWAY_API_KEY": "gateway"}}
        )
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        counts = _patch_agent_run(monkeypatch, None)
        _patch_grading_discovery(monkeypatch, request.benchmark_name)

        async def evaluate_instance(*_args: Any, on_eval_resume_state: Any, **_kwargs: Any) -> dict[str, Any]:
            await on_eval_resume_state(SAVED_STATE)
            raise BenchmarkServiceError(FAB_01_034, status_code=500)

        resume = AsyncMock(return_value={"status": "success", "score": 1.0})
        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", evaluate_instance)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", resume)

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == TaskStatus.FINISHED
        assert counts["agent_runs"] == 1
        assert counts["sandboxes"] == 1
        resume.assert_awaited_once()
        assert control_postgres_session.exec(
            select(EvaluationResult).where(col(EvaluationResult.task) == task.id)
        ).all()
        [retry] = _errors(control_postgres_session, task)
        assert retry.retry_scheduled is True
        assert retry.phase == FailurePhase.EVALUATION
        assert retry.failed_attempt_number == 1

    @pytest.mark.description(
        "A grading stream silent past the idle default but within the task's grading time limit is scored, not cut off."
    )
    async def test_silent_grader_within_its_budget_is_scored(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        monkeypatch.setenv("BENCHMARK_SERVICE_WS_IDLE_TIMEOUT_S", "0.05")
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        counts = _patch_agent_run(monkeypatch, None)

        async def retrieve_task(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            return make_retrieve_task_response(problem_path="/tmp/problem.txt").model_copy(
                update={"eval_sandbox": EvalSandboxSpec(timeout_s=5.0)}
            )

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", retrieve_task)
        monkeypatch.setattr("benchmark_service.client._NoRedirectConnect", AsyncMock(return_value=_slow_ws(0.3)))

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == TaskStatus.FINISHED
        assert counts["agent_runs"] == 1
        assert _errors(control_postgres_session, task) == []

    @pytest.mark.description(
        "A resumed grading stream silent past the idle default but within the task's grading time limit is scored."
    )
    async def test_silent_resumed_grader_within_its_budget_is_scored(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        monkeypatch.setenv("BENCHMARK_SERVICE_WS_IDLE_TIMEOUT_S", "0.05")
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        counts = _patch_agent_run(monkeypatch, None)

        async def retrieve_task(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            return make_retrieve_task_response(problem_path="/tmp/problem.txt").model_copy(
                update={"eval_sandbox": EvalSandboxSpec(timeout_s=5.0)}
            )

        async def evaluate_instance(*_args: Any, on_eval_resume_state: Any, **_kwargs: Any) -> dict[str, Any]:
            await on_eval_resume_state(SAVED_STATE)
            raise BenchmarkServiceError(FAB_01_034, status_code=500)

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", retrieve_task)
        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", evaluate_instance)
        monkeypatch.setattr("benchmark_service.client._NoRedirectConnect", AsyncMock(return_value=_slow_ws(0.3)))

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == TaskStatus.FINISHED
        assert counts["agent_runs"] == 1
        assert [error.retry_scheduled for error in _errors(control_postgres_session, task)] == [True]

    @pytest.mark.description(
        "A grader error that keeps repeating after a checkpoint resume ends in ERROR at the cap, like FAB 08-085."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize("grader_error", GRADER_RETRYABLE)
    async def test_repeating_grader_error_gives_up_at_the_cap(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        grader_error: Exception,
    ) -> None:
        task, _saved_state, mocks = await self._run_resume(
            contract,
            control_postgres_session,
            bound_controls,
            monkeypatch,
            runtime_services,
            grader_error,
            AUTO_RETRY_LIMIT,
        )

        assert task.status == TaskStatus.ERROR
        mocks["create_sandbox"].assert_not_called()
        give_up = _errors(control_postgres_session, task)[-1]
        assert give_up.retry_scheduled is False
        assert f"Automatic retry limit ({AUTO_RETRY_LIMIT}) exhausted" in give_up.error_message

    @pytest.mark.description(
        "A verifier command that hits the task's own time budget, like TB4 ks-solver-cpp at 180 s, is not retried."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_verifier_command_timeout_is_not_retried(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        task, _saved_state, mocks = await self._run_resume(
            contract,
            control_postgres_session,
            bound_controls,
            monkeypatch,
            runtime_services,
            TB4_KS_SOLVER_RESULT,
            0,
        )

        assert task.status == TaskStatus.FINISHED
        mocks["create_sandbox"].assert_not_called()
        assert _errors(control_postgres_session, task) == []
        [result] = control_postgres_session.exec(
            select(EvaluationResult).where(col(EvaluationResult.task) == task.id)
        ).all()
        assert TB4_KS_SOLVER in str(result.model_dump())

    @pytest.mark.description(
        "A grader error with no checkpoint ends in ERROR with the reason logged, and the agent is not rerun."
    )
    async def test_grader_error_without_checkpoint_stops(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        counts = _patch_agent_run(monkeypatch, None)
        monkeypatch.setattr(
            BenchmarkServiceClient,
            "evaluate_instance",
            AsyncMock(side_effect=BenchmarkServiceError(FAB_01_034, status_code=500)),
        )

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == TaskStatus.ERROR
        assert counts["agent_runs"] == 1
        give_up = _errors(control_postgres_session, task)[-1]
        assert give_up.retry_scheduled is False
        assert "no checkpoint" in give_up.error_message

    @pytest.mark.description(
        "A task whose last run ended on the same cause is flagged for exporter review. A recovered or different cause retries."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize(
        ("last_run_cause", "last_run_retried", "last_task_status", "expected"),
        [
            ("daytona_snapshot_unavailable", False, TaskStatus.ERROR, TaskStatus.ERROR),
            ("daytona_snapshot_unavailable", True, TaskStatus.ERROR, TaskStatus.FINISHED),
            ("docker_not_ready", False, TaskStatus.ERROR, TaskStatus.FINISHED),
            ("daytona_snapshot_unavailable", False, TaskStatus.FINISHED, TaskStatus.FINISHED),
        ],
    )
    async def test_same_cause_as_last_run_stops_and_flags(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        last_run_cause: str,
        last_run_retried: bool,
        last_task_status: TaskStatus,
        expected: TaskStatus,
    ) -> None:
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        _add_last_run(
            control_postgres_session,
            benchmark_id,
            task,
            error_type="SandboxSetupError",
            cause_code=last_run_cause,
            retried=last_run_retried,
            task_status=last_task_status,
        )
        counts = _patch_agent_run(monkeypatch, None, [_setup_error("daytona_snapshot_unavailable")])

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == expected
        [first] = _errors(control_postgres_session, task)
        assert first.cause_code == "daytona_snapshot_unavailable"
        assert first.failed_attempt_number == 1
        if expected is TaskStatus.ERROR:
            assert first.retry_scheduled is False
            assert "exporter review" in first.error_message
            assert counts["sandboxes"] == 1
        else:
            assert first.retry_scheduled is True
            assert counts["sandboxes"] == 2

    @pytest.mark.description(
        "A checkpointed grader that keeps failing, with no earlier retries, is graded 4 times: retries 1-3, then ERROR."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_repeating_grader_error_from_an_empty_ledger_stops_after_three_retries(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        error = BenchmarkServiceError(FAB_01_034, status_code=500)
        task, _saved_state, mocks = await self._run_resume(
            contract,
            control_postgres_session,
            bound_controls,
            monkeypatch,
            runtime_services,
            error,
            0,
            resume_results=[error] * (AUTO_RETRY_LIMIT + 2),
        )

        assert task.status == TaskStatus.ERROR
        assert mocks["resume"].await_count == AUTO_RETRY_LIMIT + 1
        errors = _errors(control_postgres_session, task)
        assert [e.retry_scheduled for e in errors] == [True] * AUTO_RETRY_LIMIT + [False]
        assert [e.failed_attempt_number for e in errors] == list(range(1, AUTO_RETRY_LIMIT + 2))

    @pytest.mark.description(
        "A grader retry the Tracker refuses to record, because the task was stopped, is not started."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_refused_retry_row_starts_no_grading_retry(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        monkeypatch.setattr(task_execution_module, "_record_requeue_before_retry", AsyncMock(return_value=False))
        error = BenchmarkServiceError(FAB_01_034, status_code=503)

        _task, _saved_state, mocks = await self._run_resume(
            contract, control_postgres_session, bound_controls, monkeypatch, runtime_services, error, 0
        )

        mocks["resume"].assert_awaited_once()

    @pytest.mark.description(
        "A generic grader server error is retried even when the last run ended on a 429 or on a different grader 500."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize(("last_cause", "status"), [("http_429", 503), (None, 500)])
    async def test_last_run_grader_error_does_not_block_a_generic_server_error_retry(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        last_cause: str | None,
        status: int,
    ) -> None:
        def add_last_run(benchmark_id: Any, task: Task) -> None:
            _add_last_run(
                control_postgres_session,
                benchmark_id,
                task,
                error_type="BenchmarkServiceError",
                cause_code=last_cause,
                retried=False,
            )

        task, _saved_state, _mocks = await self._run_resume(
            contract,
            control_postgres_session,
            bound_controls,
            monkeypatch,
            runtime_services,
            BenchmarkServiceError(FAB_01_034, status_code=status),
            0,
            before_run=add_last_run,
        )

        assert task.status == TaskStatus.FINISHED
        [retry] = _errors(control_postgres_session, task)
        assert retry.retry_scheduled is True
        assert retry.cause_code is None

    @pytest.mark.description(
        "A task that starts from its grading checkpoint uses its own grading time limit from the first request, so a silent but healthy grader spends no retry."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_checkpoint_start_uses_the_task_grading_budget_from_the_first_request(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        monkeypatch.setenv("BENCHMARK_SERVICE_WS_IDLE_TIMEOUT_S", "0.05")
        contract = contract.model_copy(
            update={"secrets": {"MODEL_GATEWAY_URL": "gateway", "MODEL_GATEWAY_API_KEY": "gateway"}}
        )
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        task.status = TaskStatus.EVALUATING
        task.eval_resume_state = SAVED_STATE
        control_postgres_session.add(task)
        control_postgres_session.commit()
        _patch_grading_discovery(monkeypatch, request.benchmark_name)

        async def retrieve_task(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            return make_retrieve_task_response(problem_path="/tmp/problem.txt").model_copy(
                update={"eval_sandbox": EvalSandboxSpec(timeout_s=5.0)}
            )

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", retrieve_task)
        monkeypatch.setattr("benchmark_service.client._NoRedirectConnect", AsyncMock(return_value=_slow_ws(0.15)))
        monkeypatch.setattr(task_execution_module.TaskLogBuffer, "buffer_logs", Mock())

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == TaskStatus.FINISHED
        assert _errors(control_postgres_session, task) == []

    @pytest.mark.description(
        "A sandbox lost before the agent starts, on a benchmark that opts into sandbox recovery, shares the cap of 3, "
        "and is not retried when the same loss ended this task's last run."
    )
    @pytest.mark.parametrize(
        ("prior_retries", "last_run_lost_sandbox", "expected", "sandboxes"),
        [(0, False, TaskStatus.FINISHED, 2), (3, False, TaskStatus.ERROR, 1), (0, True, TaskStatus.ERROR, 1)],
    )
    async def test_opted_in_sandbox_loss_shares_the_retry_cap(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        prior_retries: int,
        last_run_lost_sandbox: bool,
        expected: TaskStatus,
        sandboxes: int,
    ) -> None:
        request, task, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        _seed_prior_retries(control_postgres_session, task, prior_retries)
        if last_run_lost_sandbox:
            _add_last_run(
                control_postgres_session,
                benchmark_id,
                task,
                error_type="SandboxNotFoundError",
                cause_code=None,
                retried=False,
            )
        counts = _patch_agent_run(monkeypatch, None, [SandboxNotFoundError("sandbox gone before agent start")])

        async def retrieve_task(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            response = make_retrieve_task_response(problem_path="/tmp/problem.txt")
            response.sandbox_recovery = SandboxRecoveryPolicy(max_sandbox_attempts=5)
            return response

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", retrieve_task)
        monkeypatch.setattr(
            BenchmarkServiceClient, "evaluate_instance", AsyncMock(return_value={"status": "success", "score": 1.0})
        )

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        control_postgres_session.refresh(task)
        assert task.status == expected
        assert counts["sandboxes"] == sandboxes
        latest = _errors(control_postgres_session, task)[-1]
        assert latest.error_type == "SandboxNotFoundError"
        assert latest.retry_scheduled is (expected is TaskStatus.FINISHED)

    async def _run_resume(
        self,
        contract: AgentContractRequest,
        session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        grader_error: Exception | dict[str, Any],
        prior_retries: int,
        resume_results: list[Any] | None = None,
        before_run: Any = None,
    ) -> tuple[Task, dict[str, str], dict[str, Mock]]:
        contract = contract.model_copy(
            update={"secrets": {"MODEL_GATEWAY_URL": "gateway", "MODEL_GATEWAY_API_KEY": "gateway"}}
        )
        request, task, benchmark_id, control = create_task_environment(contract, session, bound_controls)
        task.status = TaskStatus.EVALUATING
        task.eval_resume_state = SAVED_STATE
        session.add(task)
        session.commit()
        _seed_prior_retries(session, task, prior_retries)
        mocks: dict[str, Mock] = {
            "create_sandbox": Mock(),
            "retrieve_task": AsyncMock(return_value=make_retrieve_task_response(problem_path="/tmp/problem.txt")),
        }
        _patch_grading_discovery(monkeypatch, request.benchmark_name)
        if resume_results is not None:
            resume = AsyncMock(side_effect=resume_results)
        elif isinstance(grader_error, Exception):
            resume = AsyncMock(side_effect=[grader_error, {"status": "success", "score": 1.0}])
        else:
            resume = AsyncMock(return_value=grader_error)
        mocks["resume"] = resume
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", resume)
        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", mocks["retrieve_task"])
        monkeypatch.setattr(task_execution_module, "create_sandbox", mocks["create_sandbox"])
        if before_run is not None:
            before_run(benchmark_id, task)

        await run_process_task(request, task, benchmark_id, runtime_services, control)

        session.refresh(task)
        return task, SAVED_STATE, mocks
