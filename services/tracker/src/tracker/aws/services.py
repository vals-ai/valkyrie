from dataclasses import dataclass
from uuid import UUID

from botocore.config import Config

from tracker import config
from tracker._lambda import dry_run_lambda, invoke_lambda, send_lambda_event
from tracker.aws.cloudwatch_logs import (
    CloudWatchBenchmarkLogLocations,
    CloudWatchBenchmarkLogSink,
    CloudWatchLogProvider,
)
from tracker.aws.resolver import deployment_aws_runtime
from tracker.aws.runtime import AWSResources, AWSRuntime
from tracker.aws.s3 import S3ArtifactLocations, S3ObjectStore
from tracker.aws.secrets import SecretsManagerStore
from tracker.exceptions import LambdaError, TrackerServiceError
from tracker.logging import get_logger
from tracker.runtime.services import RuntimeServices
from tracker.runtime.secrets import resolve_secrets
from tracker.secret_access import OrgSecretStore, may_use_shared_secrets
from tracker.types import FinalViewResponse, OrgContext, StartBenchmarkRequest


_COMPLETION_CALLBACK_CONFIG = Config(read_timeout=60, retries={"total_max_attempts": 1})
_CONVERSION_REQUEST_CONFIG = Config(connect_timeout=3, read_timeout=10, retries={"total_max_attempts": 1})

logger = get_logger(__name__)


@dataclass(kw_only=True)
class CloudRuntimeServices(RuntimeServices):
    aws_runtime: AWSRuntime
    org_name: str | None = None

    async def prepare_execution(self, request: StartBenchmarkRequest, benchmark_id: UUID) -> None:
        await self.logs.create_benchmark(
            str(benchmark_id), retention_days=self.aws_runtime.resources.log_retention_days
        )
        await resolve_secrets(request.contract.secrets, self.secrets)
        if request.lambda_function:
            await dry_run_lambda(self.aws_runtime.clients, request.lambda_function)

    async def run_completion_callback(self, final_view: FinalViewResponse) -> None:
        arguments = final_view.benchmark_arguments
        if not arguments.lambda_function:
            return
        if config.AUTH_REQUIRED and self.org_name is not None and not may_use_shared_secrets(self.org_name):
            raise LambdaError(f"Lambda function '{arguments.lambda_function}' is not allowed")

        payload = arguments.model_dump()
        payload["benchmark_id"] = str(final_view.benchmark_id)
        payload["benchmark_name"] = final_view.benchmark_name
        payload["bucket"] = self.aws_runtime.resources.s3_bucket
        await invoke_lambda(
            self.aws_runtime.clients,
            arguments.lambda_function,
            payload,
            config=_COMPLETION_CALLBACK_CONFIG,
        )

    async def request_trajectory_conversion(
        self, archive_key: str, agent: str, model: str | None, task_id: str, attempt_id: str
    ) -> None:
        if not config.TRAJECTORY_CONVERTER_FUNCTION or not model:
            return
        try:
            await send_lambda_event(
                self.aws_runtime.clients,
                config.TRAJECTORY_CONVERTER_FUNCTION,
                {
                    "bucket": self.aws_runtime.resources.s3_bucket,
                    "archive_key": archive_key,
                    "agent": agent,
                    "model": model,
                    "task_id": task_id,
                    "attempt_id": attempt_id,
                },
                config=_CONVERSION_REQUEST_CONFIG,
            )
        except Exception:
            logger.warning("Failed to request trajectory conversion", extra={"s3_key": archive_key}, exc_info=True)


class CloudRuntimeFactory:
    @staticmethod
    def create_runtime(
        runtime: AWSRuntime,
        *,
        sandbox_provider: str = "daytona",
        sandbox_provider_secret_name: str | None = None,
        org_name: str | None = None,
    ) -> RuntimeServices:
        clients = runtime.clients
        resources = runtime.resources
        secrets = SecretsManagerStore(clients)

        return CloudRuntimeServices(
            aws_runtime=runtime,
            org_name=org_name,
            objects=S3ObjectStore(runtime),
            secrets=secrets,
            logs=CloudWatchBenchmarkLogSink(clients, resources.log_group),
            log_reader=CloudWatchLogProvider(clients, resources.log_group),
            log_locations=CloudWatchBenchmarkLogLocations(resources),
            managed_org_id=runtime.org_id,
            artifacts=S3ArtifactLocations(resources),
            sandbox_provider=sandbox_provider,
            sandbox_provider_secret_name=sandbox_provider_secret_name,
            operator_approved_org=runtime.operator_approved_org,
        )

    @classmethod
    async def create_execution_runtime(
        cls,
        request: StartBenchmarkRequest,
        org: OrgContext,
        benchmark_id: UUID,
        *,
        properties: AWSResources | None = None,
    ) -> RuntimeServices:
        assert request.properties is None or isinstance(request.properties, AWSResources)
        if properties is not None and request.properties is not None and request.properties != properties:
            raise TrackerServiceError("Queued AWS resources differ from the saved run")

        properties = properties or request.properties
        aws_runtime = deployment_aws_runtime(org, properties)
        runtime = cls.create_runtime(
            aws_runtime,
            sandbox_provider=request.sandbox_provider,
            sandbox_provider_secret_name=request.sandbox_provider_secret_name,
            org_name=org.name,
        )
        if config.AUTH_REQUIRED:
            runtime.secrets = OrgSecretStore(
                runtime.secrets, request.contract.secrets.values(), org_id=org.id, org_name=org.name, auth_required=True
            )
        await runtime.prepare_execution(request, benchmark_id)
        return runtime
