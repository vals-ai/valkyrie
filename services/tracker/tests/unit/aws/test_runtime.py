import json
from typing import cast
from uuid import uuid4
from unittest.mock import AsyncMock, MagicMock

import pytest
from botocore.exceptions import ClientError
from benchmark_service.sandbox.modal import ModalProviderConfig

from tracker.aws.clients import AWSClientProvider
from tracker.aws.runtime import AWSResources, AWSRuntime
from tracker.aws.services import CloudRuntimeFactory
from tracker.exceptions import InvalidSandboxConfigurationError, SecretNotFoundError
from tracker.aws.secrets import SecretsManagerStore
from tracker.aws.cloudwatch_logs import CloudWatchBenchmarkLogSink
from tracker.types import AgentContractRequest, StartBenchmarkRequest


@pytest.mark.description("Read the persisted secret only when sandbox configuration is needed.")
async def test_runtime_resolves_provider_configuration_when_requested(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    resolve = AsyncMock(return_value={"MODAL_TOKEN_ID": "id", "MODAL_TOKEN_SECRET": "secret"})
    monkeypatch.setattr(SecretsManagerStore, "get", resolve)
    runtime = CloudRuntimeFactory.create_runtime(
        aws_runtime,
        sandbox_provider="modal",
        sandbox_provider_secret_name="provider-reference",
    )
    resolve.assert_not_awaited()

    config = await runtime.get_sandbox_provider_config()

    resolve.assert_awaited_once_with("provider-reference")
    assert isinstance(config, ModalProviderConfig)
    assert config.MODAL_TOKEN_ID == "id"
    assert config.MODAL_TOKEN_SECRET == "secret"


@pytest.mark.description("Artifact locations work without touching AWS or sandbox credentials.")
async def test_read_only_runtime_needs_no_provider_credentials() -> None:
    clients = MagicMock(spec=AWSClientProvider)
    aws_runtime = AWSRuntime(AWSResources("us-east-1", "bucket", "logs", 30), cast(AWSClientProvider, clients))
    runtime = CloudRuntimeFactory.create_runtime(aws_runtime)
    assert "bucket" in runtime.artifacts.object_location("result.json")
    with pytest.raises(InvalidSandboxConfigurationError, match="provider secret name"):
        await runtime.get_sandbox_provider_config()
    assert clients.mock_calls == []


@pytest.mark.description("A normal start still requires the agent credentials during cloud runtime preparation.")
async def test_start_still_requires_agent_secrets(monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime) -> None:
    monkeypatch.setattr(CloudWatchBenchmarkLogSink, "create_benchmark", AsyncMock())
    monkeypatch.setattr(SecretsManagerStore, "get", AsyncMock(side_effect=SecretNotFoundError("deleted-agent-key")))
    runtime = CloudRuntimeFactory.create_runtime(aws_runtime)
    request = StartBenchmarkRequest(
        benchmark_name="swe-bench",
        contract=AgentContractRequest(name="agent", secrets={"AGENT_KEY": "deleted-agent-key"}),
    )

    with pytest.raises(SecretNotFoundError, match="deleted-agent-key"):
        await runtime.prepare_execution(request, uuid4())


def _lambda_runtime(client: AsyncMock) -> AWSRuntime:
    client.__aenter__.return_value = client
    provider = MagicMock(spec=AWSClientProvider)
    provider.lambda_client.return_value = client

    return AWSRuntime(
        resources=AWSResources(region="us-east-1", s3_bucket="run-bucket", log_group="logs", log_retention_days=30),
        clients=cast(AWSClientProvider, provider),
    )


@pytest.mark.description(
    "A conversion request reaches the converter as an asynchronous event naming the archive and run context."
)
async def test_trajectory_conversion_request_sends_converter_event(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("tracker.config.TRAJECTORY_CONVERTER_FUNCTION", "atif-trajectory-converter")
    client = AsyncMock()
    runtime = CloudRuntimeFactory.create_runtime(_lambda_runtime(client))

    await runtime.request_trajectory_conversion(
        "benchmarks/run-1/task-1/agent_output.tar.gz", "terminus2", "anthropic/claude-test", "task-1", "attempt-2"
    )

    invocation = client.invoke.await_args.kwargs
    assert (invocation["FunctionName"], invocation["InvocationType"]) == ("atif-trajectory-converter", "Event")
    assert json.loads(invocation["Payload"]) == {
        "bucket": "run-bucket",
        "archive_key": "benchmarks/run-1/task-1/agent_output.tar.gz",
        "agent": "terminus2",
        "model": "anthropic/claude-test",
        "task_id": "task-1",
        "attempt_id": "attempt-2",
    }


@pytest.mark.description("A converter that cannot be invoked never fails the task that asked for conversion.")
async def test_trajectory_conversion_request_survives_converter_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("tracker.config.TRAJECTORY_CONVERTER_FUNCTION", "atif-trajectory-converter")
    client = AsyncMock()
    client.invoke.side_effect = ClientError({"Error": {"Code": "ServiceException", "Message": "down"}}, "Invoke")
    runtime = CloudRuntimeFactory.create_runtime(_lambda_runtime(client))

    await runtime.request_trajectory_conversion(
        "benchmarks/run-1/task-1/agent_output.tar.gz", "terminus2", "m", "task-1", "attempt-2"
    )

    client.invoke.assert_awaited_once()


@pytest.mark.description("No conversion is requested when the Tracker has no converter or the run names no model.")
@pytest.mark.parametrize(("function", "model"), [("", "anthropic/claude-test"), ("atif-trajectory-converter", None)])
async def test_trajectory_conversion_request_is_skipped_without_converter_or_model(
    monkeypatch: pytest.MonkeyPatch, function: str, model: str | None
) -> None:
    monkeypatch.setattr("tracker.config.TRAJECTORY_CONVERTER_FUNCTION", function)
    client = AsyncMock()
    runtime = CloudRuntimeFactory.create_runtime(_lambda_runtime(client))

    await runtime.request_trajectory_conversion(
        "benchmarks/run-1/task-1/agent_output.tar.gz", "terminus2", model, "task-1", "attempt-2"
    )

    client.invoke.assert_not_awaited()
