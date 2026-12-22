import json
from dataclasses import replace
import ssl
from typing import cast
from uuid import uuid4
from unittest.mock import AsyncMock, MagicMock

import httpcore
import httpx
import pytest
from botocore.exceptions import ClientError
from benchmark_service.sandbox.modal import ModalProviderConfig
from benchmark_service.sandbox import SandboxConnectionError
from benchmark_service.sandbox.vals_sandbox import ValsSandboxProvider, ValsSandboxProviderConfig

from tests.utils import TEST_ORG_ID
from tracker import config as tracker_config
from tracker.aws.clients import AWSClientProvider
from tracker.aws.resolver import deployment_aws_runtime
from tracker.aws.runtime import AWSResources, AWSRuntime
from tracker.aws.services import CloudRuntimeFactory
from tracker.exceptions import InvalidSandboxConfigurationError, SecretConfigurationError, SecretNotFoundError
from tracker.aws.secrets import SecretsManagerStore
from tracker.aws.cloudwatch_logs import CloudWatchBenchmarkLogSink
from tracker.types import AgentContractRequest, OrgContext, StartBenchmarkRequest


@pytest.mark.description("Read the persisted secret only when sandbox configuration is needed.")
async def test_runtime_resolves_provider_configuration_when_requested(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    monkeypatch.setattr("tracker.config.AUTH_REQUIRED", True)
    resolve = AsyncMock(
        return_value={
            "MODAL_TOKEN_ID": "ak-id",
            "MODAL_TOKEN_SECRET": "as-secret",
            "type": "vals_sandbox",
            "VALS_SANDBOX_API_URL": "http://internal",
        }
    )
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
    assert config.MODAL_TOKEN_ID == "ak-id"
    assert config.MODAL_TOKEN_SECRET == "as-secret"


@pytest.mark.description("Loading a historical run cannot turn a tenant secret into a sandbox server connection.")
async def test_runtime_refuses_a_tenant_sandbox_server(
    monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime
) -> None:
    monkeypatch.setattr("tracker.config.AUTH_REQUIRED", True)
    resolve = AsyncMock(return_value={"VALS_SANDBOX_API_URL": "http://internal", "VALS_SANDBOX_API_KEY": "key"})
    monkeypatch.setattr(SecretsManagerStore, "get", resolve)
    runtime = CloudRuntimeFactory.create_runtime(
        aws_runtime, sandbox_provider="vals_sandbox", sandbox_provider_secret_name="tenant-secret"
    )

    with pytest.raises(SecretConfigurationError, match="Sandbox provider secrets"):
        await runtime.get_sandbox_provider_config()

    resolve.assert_not_awaited()


@pytest.mark.description("An operator-approved organization keeps its Vals Sandbox server on authenticated Trackers.")
async def test_runtime_opens_an_operator_approved_sandbox_server(
    monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime
) -> None:
    monkeypatch.setattr("tracker.config.AUTH_REQUIRED", True)
    monkeypatch.setattr(
        SecretsManagerStore,
        "get",
        AsyncMock(return_value={"VALS_SANDBOX_API_URL": "http://internal", "VALS_SANDBOX_API_KEY": "key"}),
    )
    runtime = CloudRuntimeFactory.create_runtime(
        replace(aws_runtime, operator_approved_org=True),
        sandbox_provider="vals_sandbox",
        sandbox_provider_secret_name="operator-secret",
    )

    assert (await runtime.get_sandbox_provider_config()).type == "vals_sandbox"


@pytest.mark.description("Only organizations on the shared-secret list get an operator-approved AWS runtime.")
@pytest.mark.parametrize(
    ("org_name", "approved"),
    [("internal.example", True), ("customer.example", False), ("vals-smith-prod-gh-1", False)],
)
def test_deployment_runtime_marks_operator_approved_organizations(
    monkeypatch: pytest.MonkeyPatch, org_name: str, approved: bool
) -> None:
    monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "internal.example,vals-smith-*")
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_REGION", "us-east-1")
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_LOG_GROUP", "logs")
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_LOG_RETENTION_DAYS", 30)
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")

    runtime = deployment_aws_runtime(OrgContext(id=uuid4(), name=org_name, storage_key="bucket"))

    assert runtime.operator_approved_org is approved


@pytest.mark.description("Only the selected managed tenant can open its credential and rotations cannot redirect it.")
async def test_managed_sandbox_credential(monkeypatch: pytest.MonkeyPatch) -> None:
    stage = "dev"
    reference = f"valkyrie/tenants/{TEST_ORG_ID}/vals-sandbox-valsmith-{stage}"
    monkeypatch.setattr(tracker_config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(tracker_config, "MANAGED_VALS_SANDBOX_SECRETS", {reference})
    monkeypatch.setattr(tracker_config, "MANAGED_VALS_SANDBOX_URL", f"https://{stage}.example.com")
    secret = {"VALS_SANDBOX_API_KEY": "first", "VALS_SANDBOX_BACKEND": "hostpool"}
    resolve = AsyncMock(return_value=secret)
    monkeypatch.setattr(SecretsManagerStore, "get", resolve)
    org = OrgContext(id=TEST_ORG_ID, name="runner", storage_key="bucket")
    other = org.model_copy(update={"id": uuid4()})
    unauthorized = CloudRuntimeFactory.create_runtime(
        deployment_aws_runtime(other), sandbox_provider="vals_sandbox", sandbox_provider_secret_name=reference
    )

    with pytest.raises(SecretConfigurationError):
        await unauthorized.get_sandbox_provider_config()
    wrong_credential = CloudRuntimeFactory.create_runtime(
        deployment_aws_runtime(org),
        sandbox_provider="vals_sandbox",
        sandbox_provider_secret_name=f"valkyrie/tenants/{TEST_ORG_ID}/vals-sandbox-valsmith-prod",
    )
    with pytest.raises(SecretConfigurationError):
        await wrong_credential.get_sandbox_provider_config()
    resolve.assert_not_awaited()

    runtime = CloudRuntimeFactory.create_runtime(
        deployment_aws_runtime(org), sandbox_provider="vals_sandbox", sandbox_provider_secret_name=reference
    )
    provider = await runtime.get_sandbox_provider_config()

    assert isinstance(provider, ValsSandboxProviderConfig)
    assert provider.VALS_SANDBOX_API_URL == f"https://{stage}.example.com"
    assert provider.VALS_SANDBOX_BACKEND == "hostpool"

    secret["VALS_SANDBOX_API_URL"] = "https://sandbox.example.com@169.254.169.254"
    with pytest.raises(SecretConfigurationError, match="API URL"):
        await runtime.get_sandbox_provider_config()


@pytest.mark.description("Hosted Vals Sandbox API and relay clients reject private DNS answers before dialing.")
@pytest.mark.parametrize("managed", [True, False], ids=["deployment-managed", "operator-approved"])
@pytest.mark.parametrize("channel", ["api", "relay", "tls-relay"])
async def test_hosted_vals_sandbox_connections_reject_private_addresses(
    monkeypatch: pytest.MonkeyPatch, channel: str, managed: bool
) -> None:
    monkeypatch.setattr(tracker_config, "AUTH_REQUIRED", True)
    api_url = "https://sandbox.example.com"
    secret = {"VALS_SANDBOX_API_KEY": "key"}
    if managed:
        reference = f"valkyrie/tenants/{TEST_ORG_ID}/vals-sandbox-valsmith-dev"
        monkeypatch.setattr(tracker_config, "MANAGED_VALS_SANDBOX_SECRETS", {reference})
        monkeypatch.setattr(tracker_config, "MANAGED_VALS_SANDBOX_URL", api_url)
    else:
        reference = "internal-sandbox"
        monkeypatch.setattr(tracker_config, "AWS_SHARED_SECRET_TENANTS", "runner")
        secret["VALS_SANDBOX_API_URL"] = api_url
    monkeypatch.setattr(SecretsManagerStore, "get", AsyncMock(return_value=secret))
    monkeypatch.setattr("tracker.outbound_security._resolve_host_ips", MagicMock(return_value=("127.0.0.1",)))
    dial = AsyncMock(side_effect=AssertionError("A private address must not reach the socket"))
    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", dial)
    runtime = CloudRuntimeFactory.create_runtime(
        deployment_aws_runtime(OrgContext(id=TEST_ORG_ID, name="runner", storage_key="bucket")),
        sandbox_provider="vals_sandbox",
        sandbox_provider_secret_name=reference,
    )
    async with (await runtime.get_sandbox_provider_config()).create_provider() as provider:
        assert isinstance(provider, ValsSandboxProvider)
        if channel == "api":
            with pytest.raises(httpx.ConnectError, match="Custom benchmark destination is not allowed"):
                await provider.api.get("/v1/capacity")
        else:
            monkeypatch.setattr(ssl.SSLContext, "load_verify_locations", MagicMock())
            sandbox_id = "sbx-" + "a" * 32
            view: dict[str, object] = {
                "id": sandbox_id,
                "state": "running",
                "labels": {},
                "hourly_cost_usd": None,
                "error": None,
                "retryable": False,
                "created_at": "2026-01-01T00:00:00Z",
                "started_at": None,
            }
            api_request = AsyncMock(
                side_effect=[
                    httpx.Response(200, json=view),
                    httpx.Response(
                        200,
                        json={
                            "url": "https://relay.example.com",
                            "headers": {},
                            "tls_cert": "certificate" if channel == "tls-relay" else None,
                        },
                    ),
                    httpx.Response(200, json=view),
                ]
            )
            monkeypatch.setattr(provider.api, "request", api_request)
            sandbox = await provider.get_sandbox(sandbox_id)

            with pytest.raises(SandboxConnectionError, match="Custom benchmark destination is not allowed"):
                await sandbox.upload_file("/tmp/test", b"data")

    dial.assert_not_awaited()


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
