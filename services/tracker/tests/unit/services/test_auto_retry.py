from itertools import product

import pytest
from benchmark_service.client import BenchmarkServiceError
from benchmark_service.sandbox import SandboxConnectionError as ProviderSandboxConnectionError
from benchmark_service.sandbox.types import SandboxNotFoundError

from tracker.domain import FailurePhase
from tracker.exceptions import AgentRunFailedError, OutputArtifactError, SandboxError, SandboxSetupError
from tracker.services.failures import AUTO_RETRY_LIMIT, Disposition, decide, describe_failure

INFRA_BEFORE_AGENT_START = [
    (SandboxSetupError("Daytona sandbox failed to start"), FailurePhase.SETUP),
    (ProviderSandboxConnectionError("Daytona snapshot metadata is unavailable"), FailurePhase.SANDBOX),
]
INFRA_AFTER_AGENT_START = [
    SandboxNotFoundError("sandbox not found"),
    SandboxError("502 Bad Gateway", transient=True),
]
GRADER = [SandboxError("evaluation stream dropped", transient=True)]
MODEL = [
    AgentRunFailedError("Agent command failed with exit code 1"),
    AgentRunFailedError(
        "400 invalid_request_error: tool_use ids were found without tool_result blocks immediately after"
    ),
    BenchmarkServiceError(
        "VerifierTimeoutError: Command execution exceeded timeout of 600.0s while running the submitted program",
        status_code=500,
    ),
    AgentRunFailedError(
        "400 invalid_request_error: Invalid tool call in messages: tool_calls[].function.arguments for function "
        "'bash' must be a JSON object string (or an object), got invalid JSON"
    ),
    BenchmarkServiceError(
        "VerifierEnvironmentError: Artifact /tmp/kafka-snapshot.tgz packs to more than the 536870912 byte "
        "transfer limit",
        status_code=500,
    ),
    OutputArtifactError("required output missing", missing=True),
]


def _decide(
    exc: Exception, phase: FailurePhase, prior_retries: int, *, same_cause_last_run: bool = False
) -> Disposition:
    return decide(
        describe_failure(exc, str(exc), phase=phase),
        prior_retries=prior_retries,
        same_cause_last_run=same_cause_last_run,
    )


@pytest.mark.description("A task gets at most 3 automatic retries.")
def test_limit_is_three() -> None:
    assert AUTO_RETRY_LIMIT == 3


@pytest.mark.description("Daytona setup failures before the agent starts recreate the sandbox while under the cap.")
@pytest.mark.parametrize(("exc", "phase"), INFRA_BEFORE_AGENT_START)
@pytest.mark.parametrize("prior_retries", [0, 1, 2])
def test_infra_before_agent_start_recreates_sandbox(exc: Exception, phase: FailurePhase, prior_retries: int) -> None:
    assert _decide(exc, phase, prior_retries) is Disposition.RECREATE_SANDBOX


@pytest.mark.description("A fourth setup failure ends the task.")
@pytest.mark.parametrize(("exc", "phase"), INFRA_BEFORE_AGENT_START)
def test_fourth_setup_failure_gives_up(exc: Exception, phase: FailurePhase) -> None:
    assert _decide(exc, phase, AUTO_RETRY_LIMIT) is Disposition.TERMINAL


@pytest.mark.description("A lost sandbox or 502 after the agent starts requeues the task while under the cap.")
@pytest.mark.parametrize("exc", INFRA_AFTER_AGENT_START)
@pytest.mark.parametrize("prior_retries", [0, 1, 2])
def test_infra_after_agent_start_requeues(exc: Exception, prior_retries: int) -> None:
    assert _decide(exc, FailurePhase.AGENT, prior_retries) is Disposition.REQUEUE


@pytest.mark.description("A fourth infra failure after the agent starts ends the task.")
@pytest.mark.parametrize("exc", INFRA_AFTER_AGENT_START)
def test_fourth_infra_failure_gives_up(exc: Exception) -> None:
    assert _decide(exc, FailurePhase.AGENT, AUTO_RETRY_LIMIT) is Disposition.TERMINAL


@pytest.mark.description("Grader errors retry grading only, never the agent.")
@pytest.mark.parametrize("exc", GRADER)
@pytest.mark.parametrize("prior_retries", [0, 1, 2])
def test_grader_error_retries_grading_only(exc: Exception, prior_retries: int) -> None:
    assert _decide(exc, FailurePhase.EVALUATION, prior_retries) is Disposition.RESUME_EVALUATION


@pytest.mark.description("Model errors are never retried.")
@pytest.mark.parametrize("exc", MODEL)
@pytest.mark.parametrize("phase", [FailurePhase.AGENT, FailurePhase.EVALUATION])
def test_model_errors_never_retry(exc: Exception, phase: FailurePhase) -> None:
    assert _decide(exc, phase, 0) is Disposition.TERMINAL


@pytest.mark.description("A task that failed the same way in the last run is not retried.")
@pytest.mark.parametrize(
    ("exc", "phase"),
    [
        *INFRA_BEFORE_AGENT_START,
        *((e, FailurePhase.AGENT) for e in INFRA_AFTER_AGENT_START),
        *((e, FailurePhase.EVALUATION) for e in GRADER),
    ],
)
def test_same_cause_as_last_run_does_not_retry(exc: Exception, phase: FailurePhase) -> None:
    assert _decide(exc, phase, 0, same_cause_last_run=True) is Disposition.TERMINAL


ALL_ERRORS = [e for e, _ in INFRA_BEFORE_AGENT_START] + INFRA_AFTER_AGENT_START + GRADER + MODEL


@pytest.mark.description("No error, phase or retry count breaks the retry rules.")
@pytest.mark.parametrize(
    ("exc", "phase", "prior_retries"),
    list(product(ALL_ERRORS, list(FailurePhase), range(AUTO_RETRY_LIMIT + 2))),
)
def test_retry_rule_invariants(exc: Exception, phase: FailurePhase, prior_retries: int) -> None:
    disposition = _decide(exc, phase, prior_retries)
    assert _decide(exc, phase, prior_retries, same_cause_last_run=True) is Disposition.TERMINAL, (
        "repeat across runs never retries"
    )
    if exc in MODEL:
        assert disposition is Disposition.TERMINAL, "model errors never retry"
    if prior_retries >= AUTO_RETRY_LIMIT:
        assert disposition is Disposition.TERMINAL, "no task gets more than 3 automatic retries"
    if phase is FailurePhase.EVALUATION:
        assert disposition is not Disposition.REQUEUE, "a grading failure never reruns the agent"


@pytest.mark.description("A 429 rate limit is handled by concurrency, never by a task retry.")
@pytest.mark.parametrize("phase", list(FailurePhase))
def test_rate_limit_is_not_a_task_retry(phase: FailurePhase) -> None:
    disposition = _decide(BenchmarkServiceError("Too Many Requests", status_code=429), phase, 0)
    assert disposition not in (Disposition.REQUEUE, Disposition.RECREATE_SANDBOX)
