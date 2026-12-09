import pytest
from benchmark_service.sandbox import SandboxConnectionError as ProviderSandboxConnectionError
from benchmark_service.sandbox import SandboxError as ProviderSandboxError
from benchmark_service.sandbox import SandboxRejectedError as ProviderSandboxRejectedError
from benchmark_service.client import (
    BenchmarkServiceError,
    BenchmarkServiceStreamError,
    BenchmarkServiceUnauthenticatedError,
)
from websockets.exceptions import ConnectionClosedError

from tracker.clients.dataset_tasks import InvalidTaskError
from tracker.domain import FailureCategory, FailurePhase
from tracker.exceptions import (
    AgentRunFailedError,
    EpisodeOrchestratorFailedError,
    ModelGatewayConfigurationError,
    OutputArtifactError,
    SandboxDNSResolutionError,
    SandboxError,
    SandboxSetupError,
    SecretAccessDeniedError,
    SecretDecryptionError,
    SecretNotFoundError,
)
from tracker.services.failures import Disposition, decide, describe_failure, is_agent_outcome


@pytest.mark.description("Failure handling picks the cheapest recovery.")
@pytest.mark.parametrize(
    ("exc", "phase", "expected"),
    [
        (SandboxSetupError("stream failed"), FailurePhase.AGENT, Disposition.RECREATE_SANDBOX),
        (SandboxError("409 conflict", transient=True), FailurePhase.SETUP, Disposition.RECREATE_SANDBOX),
        (SandboxError("409 conflict", transient=True), FailurePhase.EVALUATION, Disposition.RESUME_EVALUATION),
        (SandboxError("409 conflict", transient=True), FailurePhase.AGENT, Disposition.REQUEUE),
        (
            BenchmarkServiceError("docker daemon is not ready inside the sandbox"),
            FailurePhase.SETUP,
            Disposition.RECREATE_SANDBOX,
        ),
        (
            BenchmarkServiceError("docker daemon is not ready inside the sandbox"),
            FailurePhase.AGENT,
            Disposition.REQUEUE,
        ),
        (BenchmarkServiceStreamError("closed"), FailurePhase.SETUP, Disposition.RECREATE_SANDBOX),
        (BenchmarkServiceStreamError("closed"), FailurePhase.EVALUATION, Disposition.RESUME_EVALUATION),
        (ConnectionClosedError(None, None), FailurePhase.EVALUATION, Disposition.RESUME_EVALUATION),
        (SandboxError("exit code 1"), FailurePhase.SETUP, Disposition.TERMINAL),
        (
            ProviderSandboxConnectionError("Daytona snapshot metadata is unavailable"),
            FailurePhase.ADMISSION,
            Disposition.RECREATE_SANDBOX,
        ),
        (
            ProviderSandboxError("Daytona rejected the snapshot metadata request"),
            FailurePhase.ADMISSION,
            Disposition.TERMINAL,
        ),
        (ProviderSandboxRejectedError("snapshot not found"), FailurePhase.SANDBOX, Disposition.TERMINAL),
        (AgentRunFailedError("agent exited 1"), FailurePhase.AGENT, Disposition.TERMINAL),
        (SandboxDNSResolutionError("gateway"), FailurePhase.AGENT, Disposition.RECREATE_SANDBOX),
        (OutputArtifactError("missing"), FailurePhase.AGENT, Disposition.TERMINAL),
        (BenchmarkServiceError("bad request", status_code=400), FailurePhase.SETUP, Disposition.TERMINAL),
        (
            BenchmarkServiceUnauthenticatedError("bad key", status_code=401),
            FailurePhase.ADMISSION,
            Disposition.TERMINAL,
        ),
        (
            BenchmarkServiceError("Command failed: docker compose up"),
            FailurePhase.ADMISSION,
            Disposition.RECREATE_SANDBOX,
        ),
        (
            BenchmarkServiceError("Command failed: docker compose up"),
            FailurePhase.SANDBOX,
            Disposition.RECREATE_SANDBOX,
        ),
        (BenchmarkServiceError("Command failed: docker compose up"), FailurePhase.SETUP, Disposition.RECREATE_SANDBOX),
        (BenchmarkServiceError("Command failed: docker compose up"), FailurePhase.AGENT, Disposition.TERMINAL),
        (
            BenchmarkServiceError("Command failed: docker compose up"),
            FailurePhase.EVALUATION,
            Disposition.RESUME_EVALUATION,
        ),
        (RuntimeError("boom"), FailurePhase.SETUP, Disposition.TERMINAL),
        (ModelGatewayConfigurationError("Unknown model"), FailurePhase.SANDBOX, Disposition.TERMINAL),
    ],
)
def test_decide_picks_the_cheapest_recovery(exc: Exception, phase: FailurePhase, expected: Disposition) -> None:
    assert decide(describe_failure(exc, str(exc), phase=phase, idle_seconds=0)) is expected


def _setup_error_with_cause(cause_code: str) -> SandboxSetupError:
    exc = SandboxSetupError("x")
    exc.cause_code = cause_code
    return exc


@pytest.mark.description("A failure description includes where the failure came from.")
@pytest.mark.parametrize(
    ("exc", "category", "producer", "cause_code"),
    [
        (SandboxSetupError("x"), FailureCategory.INFRASTRUCTURE, "sandbox_provider", None),
        (
            _setup_error_with_cause("docker_not_ready"),
            FailureCategory.INFRASTRUCTURE,
            "sandbox_provider",
            "docker_not_ready",
        ),
        (AgentRunFailedError("x"), FailureCategory.AGENT, "tracker", None),
        (OutputArtifactError("x"), FailureCategory.INFRASTRUCTURE, "output_artifact", None),
        (InvalidTaskError("x"), FailureCategory.DATASET, "dataset_task", "invalid_task"),
        (
            BenchmarkServiceStreamError("x"),
            FailureCategory.BENCHMARK_SERVICE,
            "benchmark_service",
            "websocket_connection_closed",
        ),
        (
            BenchmarkServiceError("docker daemon is not ready inside the sandbox"),
            FailureCategory.BENCHMARK_SERVICE,
            "sandbox_provider",
            "docker_not_ready",
        ),
        (RuntimeError("x"), FailureCategory.UNKNOWN, "tracker", None),
        (SecretNotFoundError("x"), FailureCategory.UNKNOWN, "configuration", "secret_not_found"),
        (
            ModelGatewayConfigurationError("x"),
            FailureCategory.UNKNOWN,
            "configuration",
            "model_gateway_configuration",
        ),
        (SecretAccessDeniedError("x"), FailureCategory.INFRASTRUCTURE, "tracker", "secret_access_denied"),
        (SecretDecryptionError("x"), FailureCategory.INFRASTRUCTURE, "tracker", "secret_decryption_failed"),
    ],
)
def test_describe_failure_provenance(
    exc: Exception, category: FailureCategory, producer: str, cause_code: str | None
) -> None:
    failure = describe_failure(exc, str(exc), phase=FailurePhase.SETUP)
    assert (failure.category, failure.producer, failure.cause_code) == (category, producer, cause_code)


@pytest.mark.description("Rejected benchmark service requests are marked as not transient.")
@pytest.mark.parametrize(
    ("exc", "transient"),
    [
        (BenchmarkServiceError("not found", status_code=404), False),
        (BenchmarkServiceUnauthenticatedError("bad key", status_code=401), False),
        (BenchmarkServiceError("upstream down", status_code=503), None),
        (BenchmarkServiceError("slow down", status_code=429), None),
        (BenchmarkServiceError("Command failed: docker compose up"), None),
        (BenchmarkServiceError("docker daemon is not ready inside the sandbox", status_code=400), False),
    ],
)
def test_describe_failure_marks_rejected_benchmark_service_requests_not_transient(
    exc: BenchmarkServiceError, transient: bool | None
) -> None:
    assert describe_failure(exc, str(exc), phase=FailurePhase.SETUP).transient is transient


@pytest.mark.description(
    "Only an agent command failure is an agent outcome, not a crash of the benchmark's episode orchestrator."
)
@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (AgentRunFailedError("Agent command failed with exit code 1"), True),
        (EpisodeOrchestratorFailedError("Episode orchestrator command failed with exit code 1"), False),
        (SandboxSetupError("provider rejected the sandbox request"), False),
    ],
)
def test_is_agent_outcome(exc: Exception, expected: bool) -> None:
    assert is_agent_outcome(exc) is expected
