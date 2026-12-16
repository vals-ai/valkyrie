from tracker import config
from tracker.config import BenchmarkServiceDestination, is_default_sandbox_provider_secret
from tracker.exceptions import SecretConfigurationError
from tracker.runtime.secrets import is_vals_sandbox_credential
from tracker.secret_access import may_use_shared_secrets
from tracker.types import BenchmarkArguments, StartBenchmarkRequest


def restrict_default_provider(run: StartBenchmarkRequest | BenchmarkArguments, org_name: str) -> bool:
    was_default = not isinstance(run, StartBenchmarkRequest) and run.uses_default_sandbox_provider
    return not may_use_shared_secrets(org_name) and (
        was_default or is_default_sandbox_provider_secret(run.sandbox_provider_secret_name)
    )


def validate_provider_destination(
    run: StartBenchmarkRequest | BenchmarkArguments, destination: BenchmarkServiceDestination, org_name: str
) -> None:
    if destination != BenchmarkServiceDestination.CUSTOM:
        return
    if (
        config.AUTH_REQUIRED
        and run.environment == "aws"
        and run.sandbox_provider == "vals_sandbox"
        and (not may_use_shared_secrets(org_name) or is_vals_sandbox_credential(run.sandbox_provider_secret_name or ""))
    ):
        raise SecretConfigurationError("Custom benchmark services cannot use the managed Vals Sandbox credential.")
    if restrict_default_provider(run, org_name):
        raise SecretConfigurationError(
            f"Custom benchmark services cannot use the Valkyrie default {run.sandbox_provider} provider; "
            f"connect your own secret with `valkyrie provider set {run.sandbox_provider} SECRET` "
            "or choose another provider."
        )
