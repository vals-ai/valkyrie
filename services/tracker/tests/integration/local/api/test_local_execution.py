import asyncio
import io
import json
import tarfile
import threading
from collections.abc import AsyncIterable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
from benchmark_service import ResourceCapacity, SandboxCapacity
from benchmark_service.client import BenchmarkServiceClient
from benchmark_service.sandbox import DockerProviderConfig
from benchmark_service.schemas import VerifyTaskIdsResponse, VersionResponse
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from sqlmodel import Session, col, select

import main as main_module
import tracker.repositories.project as project_repository_module
import tracker.services.runs.limits as run_limits_module
from executor_protocol import SUPPORTED_PROTOCOL_VERSION, ExecutorDispatchStatus
from tests.factories import make_benchmark, make_error_result, make_task
from tests.integration.local.conftest import BudgetPolicyServer
from tests.project_service import MockProjectRoutes
from tests.unit.datasets.support import FakeSandbox, store_archive, zip_bytes
from tests.utils import TEST_ORG_ID
from tracker.api import dependencies as run_dependencies
from tracker.auth.identity import RequestIdentity
from tracker.aws import clients as aws_clients
from tracker.aws.clients import AWSClientProvider
from tracker.aws.runtime import AWSResources, AWSRuntime
from tracker.aws.secrets import SecretsManagerStore
from tracker.clients import model_budget as budget_client
from tracker.clients.dataset_tasks import DatasetTaskService
from tracker.clients.model_gateway import machine
from tracker.clients.projects import ProjectServiceClient
from tracker.database.models import (
    DEFAULT_ORG_NAME,
    Benchmark,
    ErrorResult,
    ExecutorAdmission,
    ExecutorDispatch,
    ExecutorDispatchPayload,
    ExecutorRelease,
    FinalEvaluation,
    Org,
    PhaseDuration,
    Project,
    RunCostReportToken,
    RunProject,
    Task,
)
from tracker.domain import BenchmarkStatus, ExecutorReleaseStatus, FailureCategory, FailurePhase, SpendType, TaskStatus
from tracker.exceptions import ExecutionAuthorityRevoked, GatewayUnavailableError, SecretsError
from tracker.executor import launcher
from tracker.executor.control_protocol import AttemptRef, PhaseRef
from tracker.executor.control_queue import QueueControl, QueueDemand, queue_pool_id, reserved_queue_pool_id
from tracker.executor.control_runs import RunControl
from tracker.executor.control_tasks import TaskBreakdownRequest, TaskControl, TaskFailure, TaskFailureRequest
from tracker.executor.dependencies import get_execution_runtime
from tracker.executor.dispatch_payload import SealedPayload, open_payload
from tracker.local import config as local_config
from tracker.local.resources import LocalResources
from tracker.local.runtime import LocalRuntimeFactory
from tracker.repositories.benchmark_definition import BenchmarkDefinitionRepository
from tracker.repositories.dataset import DatasetRepository
from tracker.repositories.dataset_version import DatasetVersionRepository
from tracker.repositories.executor_release import ExecutorReleaseRepository
from tracker.repositories.provider_secret import ProviderSecretRepository
from tracker.repositories.run_group import RunGroupRepository
from tracker.repositories.scheduler import SchedulerRepository
from tracker.scheduler.admissions import grant_prepared_tasks
from tracker.runtime.artifacts import task_artifact_key
from tracker.runtime.services import RuntimeServices
from tracker.secret_access import tenant_secret_prefix
from tracker.services.cost_reports import COST_REPORT_TOKEN_HEADER, cost_report_token_hash
from tracker.services.datasets.artifacts import SAVED_ARTIFACTS_RUN
from tracker.services.datasets.grading import REWARD_TEXT_PATH
from tracker.services.datasets.image_config import ImageConfig
from tracker.services.datasets.ref import HostedDataset
from tracker.services.datasets.source import ArchiveSource, LocalFolderSource
from tracker.services.runs import attempts as attempts_module
from tracker.services.runs.limits import OrgRunLimitsCache
from tracker.services.tasks.attempts import keep_replaced_attempts
from tracker.services.tasks.execute import task_attempt_id
from tracker.types import (
    AgentContractRequest,
    AWSBenchmarkArguments,
    ModelBudgetDispatchScope,
    NewRunGroupRequest,
    StartBenchmarkRequest,
)

ORG = Org(id=TEST_ORG_ID, name=DEFAULT_ORG_NAME)
PROVIDER_SETTINGS = {
    "daytona": "DAYTONA_API_KEY=daytona-key\nDAYTONA_API_URL=https://app.daytona.io/api\nDAYTONA_TARGET=us\n",
    "modal": "MODAL_TOKEN_ID=ak-modal-id\nMODAL_TOKEN_SECRET=as-modal-secret\n",
}


async def _version(*_args: Any, **_kwargs: Any) -> VersionResponse:
    return VersionResponse(framework_version="test")


@pytest.fixture
def local_tracker(control_postgres_session: Session, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    release = ExecutorRelease(
        id="local-release",
        artifact_uri="source:///local-release",
        artifact_digest="a" * 64,
        protocol_version=SUPPORTED_PROTOCOL_VERSION,
        status=ExecutorReleaseStatus.ACTIVE,
    )
    admission = control_postgres_session.get(ExecutorAdmission, 1)
    assert admission is not None
    control_postgres_session.add(release)
    control_postgres_session.flush()
    admission.release_id = release.id
    control_postgres_session.add(admission)
    control_postgres_session.commit()

    async def verify_task_ids(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=["task-1"])

    async def health_check(*_args: Any, **_kwargs: Any) -> object:
        return object()

    async def noop(*_args: Any, **_kwargs: Any) -> None:
        return None

    overrides = main_module.app.dependency_overrides
    monkeypatch.setitem(overrides, main_module.get_session, lambda: control_postgres_session)
    monkeypatch.setitem(overrides, main_module.get_current_org, lambda: ORG)
    monkeypatch.setitem(overrides, run_dependencies.get_current_org, lambda: ORG)
    monkeypatch.setitem(overrides, main_module.get_current_runner, lambda: RequestIdentity(org=ORG))
    monkeypatch.setattr(BenchmarkServiceClient, "health_check", health_check)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)
    monkeypatch.setattr(BenchmarkServiceClient, "version", _version)
    monkeypatch.setattr(BenchmarkServiceClient, "close", noop)
    monkeypatch.setattr(main_module, "copy_agent_to_benchmark", noop)
    monkeypatch.setattr(main_module, "launch_dispatch", noop)
    monkeypatch.setattr(main_module, "SANDBOX_QUEUE_ENABLED", False)
    return TestClient(main_module.app, base_url="http://localhost")


def _configure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, settings: str | None) -> None:
    secrets_file = None
    if settings is not None:
        secrets_file = tmp_path / "credentials.env"
        secrets_file.write_text(settings)
    resources = LocalResources(data_root=tmp_path / "data", secrets_file=secrets_file)
    monkeypatch.setattr(local_config, "resources", resources)


def _start(client: TestClient, provider: str, secrets: dict[str, str] | None = None) -> httpx.Response:
    contract = AgentContractRequest(name="agent", install_cmd="true", run_cmd="true", secrets=secrets or {})
    request = StartBenchmarkRequest(contract=contract, benchmark_name="hello", sandbox_provider=provider)
    return client.post("/start-benchmark", json=request.model_dump(mode="json"))


def _benchmark(session: Session, response: httpx.Response) -> Benchmark:
    assert response.status_code == 200, response.text
    session.expire_all()
    benchmark = session.get(Benchmark, UUID(response.json()["benchmark_id"]))
    assert benchmark is not None
    return benchmark


@pytest.mark.description("Dataset verifier output is listed and downloaded through the run artifact API after grading.")
async def test_dataset_verifier_output_download(
    local_tracker: TestClient, control_postgres_session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    monkeypatch.setitem(main_module.app.dependency_overrides, run_dependencies.get_current_org, lambda: ORG)
    benchmark = _benchmark(control_postgres_session, _start(local_tracker, "daytona"))
    assert isinstance(benchmark.arguments.properties, LocalResources)
    objects = LocalRuntimeFactory.create_runtime(benchmark.arguments.properties, TEST_ORG_ID).objects
    task = tmp_path / "dataset" / "task-1"
    (task / "tests").mkdir(parents=True)
    (task / "instruction.md").write_text("Produce an output.")
    (task / "task.toml").write_text(
        'artifacts = [{ source = "/workspace/output", destination = "verifier" }]\n'
        '[environment]\ndocker_image = "ubuntu:24.04"\nworkdir = "/app"'
    )
    (task / "tests" / "test.sh").write_text("#!/bin/bash\n")
    sandbox = FakeSandbox(
        files={"/workspace/output/audio.wav": b"original recording"},
        writes={REWARD_TEXT_PATH: b"1", "/logs/verifier/details.json": b"complete response"},
    )

    async def image_config(_image: str) -> ImageConfig:
        return ImageConfig(None, None)

    async def sink(task_id: str, name: str, chunks: AsyncIterable[bytes]) -> None:
        await objects.put_stream(task_artifact_key(str(benchmark.id), task_id, name), chunks)

    service = DatasetTaskService(LocalFolderSource(task.parent), artifact_sink=sink)
    monkeypatch.setattr("tracker.clients.dataset_tasks.image_config", image_config)
    monkeypatch.setattr(
        service, "get_sandbox_provider", lambda _config: SimpleNamespace(get_sandbox=AsyncMock(return_value=sandbox))
    )

    try:
        await service.evaluate_instance("task-1", sandbox.id, DockerProviderConfig(type="docker"))
    finally:
        await service.close()

    path = "task-1/verifier_output.tar.gz"
    listed = local_tracker.get(f"/benchmarks/{benchmark.id}/artifacts", params={"prefix": "task-1"})
    assert listed.status_code == 200, listed.text
    assert sorted(entry["path"] for entry in listed.json()["artifacts"]) == ["task-1/artifacts/verifier.tar.gz", path]

    link = local_tracker.get(f"/benchmarks/{benchmark.id}/artifacts/download-url", params={"path": path})
    assert link.status_code == 200, link.text
    downloaded = local_tracker.get(link.json()["download_url"])
    assert downloaded.status_code == 200, downloaded.text
    with tarfile.open(fileobj=io.BytesIO(downloaded.content)) as archive:
        assert cast(io.BufferedReader, archive.extractfile("verifier/details.json")).read() == b"complete response"

    recording = local_tracker.get(
        f"/benchmarks/{benchmark.id}/artifacts/download-url", params={"path": "task-1/artifacts/verifier.tar.gz"}
    )
    assert recording.status_code == 200, recording.text
    downloaded = local_tracker.get(recording.json()["download_url"])
    assert downloaded.status_code == 200, downloaded.text
    with tarfile.open(fileobj=io.BytesIO(downloaded.content)) as archive:
        assert cast(io.BufferedReader, archive.extractfile("output/audio.wav")).read() == b"original recording"

    outputs = local_tracker.get(f"/fetch-run-outputs/{benchmark.id}")
    assert outputs.status_code == 200, outputs.text
    with tarfile.open(fileobj=io.BytesIO(outputs.content)) as archive:
        assert sorted(archive.getnames()) == ["task-1/artifacts/verifier.tar.gz", path]
        with tarfile.open(fileobj=cast(io.BufferedReader, archive.extractfile(path))) as verifier:
            assert cast(io.BufferedReader, verifier.extractfile("verifier/details.json")).read() == b"complete response"


@pytest.mark.description(
    "Committed starts return before ECS completes and failed background launches remain retryable."
)
@pytest.mark.parametrize("outcome", ["success", "throttled-success", "throttled-failure", "definitive", "denied"])
@pytest.mark.usefixtures("ecs_runner_env")
async def test_background_ecs_admission(
    outcome: str,
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    session = control_postgres_session
    release = session.get(ExecutorRelease, "local-release")
    assert release is not None
    release.task_definition_arn = "arn:aws:ecs:us-east-1:123456789012:task-definition/runner:1"
    session.add(release)
    session.commit()
    entered, finish = threading.Event(), threading.Event()
    tokens: list[str] = []

    def run_task(**params: Any) -> dict[str, Any]:
        tokens.append(params["clientToken"])
        entered.set()
        assert finish.wait(timeout=5)
        if outcome == "throttled-failure" or outcome == "throttled-success" and len(tokens) == 1:
            raise ClientError({"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}}, "RunTask")
        if outcome == "denied":
            raise ClientError({"Error": {"Code": "AccessDeniedException", "Message": "Denied"}}, "RunTask")
        if outcome == "definitive":
            return {"tasks": [], "failures": [{"reason": "RESOURCE:CPU", "detail": "capacity unavailable"}]}
        return {"tasks": [{"taskArn": "arn:task:background"}], "failures": []}

    client = Mock(run_task=Mock(side_effect=run_task))
    client.get_paginator.return_value.paginate.return_value = [{"serviceArns": []}]
    client.generate_data_key.return_value = {"Plaintext": b"k" * 32, "CiphertextBlob": b"wrapped-key"}
    getattr(aws_clients, "_ecs_client").cache_clear()
    monkeypatch.setattr(aws_clients.boto3, "client", Mock(return_value=client))
    monkeypatch.setattr(launcher, "engine", session.get_bind())
    monkeypatch.setattr(launcher.random, "uniform", lambda _low, _high: 0)
    monkeypatch.setattr(main_module, "launch_dispatch", launcher.launch_dispatch)
    monkeypatch.setenv("EXECUTOR_LAUNCHER", "ecs")
    monkeypatch.delenv("EXECUTOR_PAYLOAD_LOCAL_KEY", raising=False)
    monkeypatch.setenv("EXECUTOR_PAYLOAD_KMS_KEY_ID", "arn:aws:kms:us-east-1:123456789012:key/test")
    body = StartBenchmarkRequest(
        contract=AgentContractRequest(name="agent", install_cmd="true", run_cmd="true"),
        benchmark_name="background",
        sandbox_provider="daytona",
    ).model_dump(mode="json")
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=main_module.app), base_url=str(local_tracker.base_url)
        ) as http:
            response = await asyncio.wait_for(http.post("/start-benchmark", json=body), timeout=3)
            run = _benchmark(session, response)
            assert run.status == BenchmarkStatus.IN_PROGRESS
            assert await asyncio.to_thread(entered.wait, 2)
            assert main_module._executor_launch_tasks
            dispatch = session.exec(select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == run.id)).one()
            assert dispatch.status == ExecutorDispatchStatus.QUEUED
            assert dispatch.ecs_task_arn is None

            finish.set()
            await asyncio.wait_for(
                asyncio.gather(*main_module._executor_launch_tasks, return_exceptions=True), timeout=5
            )
            session.expire_all()
            assert set(tokens) == {str(dispatch.id)}
            if outcome in {"success", "throttled-success"}:
                assert run.status == BenchmarkStatus.IN_PROGRESS
                assert dispatch.ecs_task_arn == "arn:task:background"
                assert len(tokens) == (2 if outcome == "throttled-success" else 1)
            else:
                assert run.status == BenchmarkStatus.ERROR
                assert dispatch.status == ExecutorDispatchStatus.FAILED
                expected = {
                    "throttled-failure": "ECS RunTask throttled for",
                    "definitive": "RESOURCE:CPU",
                    "denied": "AccessDeniedException",
                }[outcome]
                assert run.error_message is not None and expected in run.error_message
                assert dispatch.failure_reason == run.error_message
                client.run_task.side_effect = lambda **_params: {
                    "tasks": [{"taskArn": "arn:task:retried"}],
                    "failures": [],
                }

                retried = await http.post(f"/retry-or-resume-benchmark/{run.id}?retry=true", json={})
                assert retried.status_code == 200, retried.text
                await asyncio.wait_for(
                    asyncio.gather(*main_module._executor_launch_tasks, return_exceptions=True), timeout=5
                )
                session.expire_all()
                run = session.get(Benchmark, run.id)
                assert run is not None
                assert run.status == BenchmarkStatus.IN_PROGRESS
                attempts = session.exec(select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == run.id)).all()
                assert len(attempts) == 2
                assert any(attempt.ecs_task_arn == "arn:task:retried" for attempt in attempts)
    finally:
        finish.set()
        await asyncio.gather(*main_module._executor_launch_tasks, return_exceptions=True)
        await asyncio.gather(*launcher._run_task_calls, return_exceptions=True)
        getattr(aws_clients, "_ecs_client").cache_clear()


@pytest.mark.description(
    "A run keeps its provider and the executor rebuilds it from the file without persisting credentials."
)
@pytest.mark.parametrize("provider", ["daytona", "modal"])
async def test_executor_builds_saved_provider_from_secrets_file(
    provider: str,
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS[provider] + "MODEL_KEY=model-value\n")

    benchmark = _benchmark(control_postgres_session, _start(local_tracker, provider, {"MODEL_KEY": "model-key"}))
    runtime = await get_execution_runtime(
        benchmark.local_start_benchmark_request(service_headers={}),
        benchmark_id=benchmark.id,
        org_id=ORG.id,
        org_name=ORG.name,
        org_storage_key=ORG.storage_key,
        saved_environment=benchmark.arguments.environment,
        saved_properties=benchmark.arguments.properties,
        saved_sandbox_provider=benchmark.arguments.sandbox_provider,
        saved_sandbox_provider_secret_name=benchmark.arguments.sandbox_provider_secret_name,
        context_version=None,
    )

    assert benchmark.arguments.environment == "local"
    assert benchmark.arguments.sandbox_provider == provider
    assert (await runtime.get_sandbox_provider_config()).type == provider
    assert await runtime.secrets.get("model-key") == {"MODEL_KEY": "model-value"}
    stored = benchmark.model_dump_json()
    assert all(value not in stored for value in ("daytona-key", "modal-secret", "model-value"))


@pytest.mark.description("Start names the missing provider settings without echoing configured values.")
@pytest.mark.parametrize("queue_enabled", [False, True])
def test_start_rejects_incomplete_provider_settings(
    queue_enabled: bool,
    local_tracker: TestClient,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main_module, "SANDBOX_QUEUE_ENABLED", queue_enabled)
    _configure(monkeypatch, tmp_path, "DAYTONA_API_KEY=daytona-key\n")

    response = _start(local_tracker, "daytona")

    assert response.status_code == 400
    assert "DAYTONA_API_URL: Field required" in response.json()["detail"]
    assert "daytona-key" not in response.text


@pytest.mark.description("With the sandbox queue on, admission builds the Daytona provider from the local file.")
def test_queue_admission_reads_provider_from_secrets_file(
    local_tracker: TestClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(main_module, "SANDBOX_QUEUE_ENABLED", True)
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])

    response = _start(local_tracker, "daytona")

    assert response.status_code == 200, response.text


@pytest.mark.description("Starting a local run on a hosted provider needs a secrets file.")
def test_start_requires_secrets_file_for_hosted_provider(
    local_tracker: TestClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(monkeypatch, tmp_path, None)

    response = _start(local_tracker, "modal")

    assert response.status_code == 400
    assert "Local modal execution requires a secrets_file" in response.json()["detail"]


@pytest.mark.description("Dispatch refuses contract secrets that would expose the operator's provider credentials.")
@pytest.mark.parametrize("name", ["DAYTONA_API_KEY", "MODAL_TOKEN_SECRET"])
async def test_contract_cannot_read_provider_settings(
    name: str,
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"] + PROVIDER_SETTINGS["modal"])
    benchmark = _benchmark(control_postgres_session, _start(local_tracker, "daytona", {name: "provider"}))

    with pytest.raises(SecretsError, match=f"cannot read sandbox provider settings: {name}"):
        await get_execution_runtime(
            benchmark.local_start_benchmark_request(service_headers={}),
            benchmark_id=benchmark.id,
            org_id=ORG.id,
            org_name=ORG.name,
            org_storage_key=ORG.storage_key,
            saved_environment=benchmark.arguments.environment,
            saved_properties=benchmark.arguments.properties,
            saved_sandbox_provider=benchmark.arguments.sandbox_provider,
            saved_sandbox_provider_secret_name=benchmark.arguments.sandbox_provider_secret_name,
            context_version=None,
        )


@pytest.mark.description("Force-stop signals the run's own provider, configured from the original secrets file.")
async def test_force_stop_rebuilds_saved_provider(
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["modal"])
    benchmark = _benchmark(control_postgres_session, _start(local_tracker, "modal"))
    runtimes: list[RuntimeServices] = []

    async def force_stop_sandboxes(
        _benchmark: Benchmark, runtime: RuntimeServices, *_args: Any, **_kwargs: Any
    ) -> None:
        runtimes.append(runtime)

    monkeypatch.setattr(main_module, "force_stop_sandboxes", force_stop_sandboxes)
    (tmp_path / "other").mkdir()
    _configure(monkeypatch, tmp_path / "other", PROVIDER_SETTINGS["daytona"])

    response = local_tracker.post(f"/stop-benchmark/{benchmark.id}?force=true")

    assert response.status_code == 200, response.text
    assert (await runtimes[0].get_sandbox_provider_config()).type == "modal"


def _use_secrets_manager(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(
        local_config, "resources", LocalResources(data_root=tmp_path / "data", secrets_manager_region="us-east-1")
    )

    def provider_secrets(*_args: object) -> dict[str, str]:
        return {"daytona": "provider-secret"}

    async def get(_store: SecretsManagerStore, _name: str) -> dict[str, str]:
        return {
            "DAYTONA_API_KEY": "daytona-key",
            "DAYTONA_API_URL": "https://app.daytona.io/api",
            "DAYTONA_TARGET": "us",
        }

    monkeypatch.setattr(ProviderSecretRepository, "list_all", provider_secrets)
    monkeypatch.setattr(SecretsManagerStore, "get", get)


@pytest.mark.description(
    "A Secrets Manager-backed run keeps its provider secret, and force-stop rebuilds the same runtime."
)
async def test_secrets_manager_run_rebuilds_saved_provider_for_force_stop(
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _use_secrets_manager(monkeypatch, tmp_path)
    monkeypatch.setattr(main_module, "AUTH_REQUIRED", True)
    monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "")
    benchmark = _benchmark(control_postgres_session, _start(local_tracker, "daytona"))
    runtimes: list[RuntimeServices] = []

    async def force_stop_sandboxes(
        _benchmark: Benchmark, runtime: RuntimeServices, *_args: Any, **_kwargs: Any
    ) -> None:
        runtimes.append(runtime)

    monkeypatch.setattr(main_module, "force_stop_sandboxes", force_stop_sandboxes)

    response = local_tracker.post(f"/stop-benchmark/{benchmark.id}?force=true")

    assert response.status_code == 200, response.text
    assert benchmark.arguments.sandbox_provider_secret_name == f"{tenant_secret_prefix(TEST_ORG_ID)}provider-secret"
    assert isinstance(runtimes[0].secrets, SecretsManagerStore)
    assert (await runtimes[0].get_sandbox_provider_config()).type == "daytona"


@pytest.mark.description("Combinations the local runtime cannot serve are rejected before a run is created.")
@pytest.mark.parametrize(
    ("secrets_manager", "fields", "detail"),
    [
        (False, {"lambda_function": "callback-fn"}, "Lambda callbacks require S3 storage"),
        (False, {"sandbox_provider": "docker"}, "Docker sandbox provider requires a local benchmark service"),
        (True, {"lambda_function": "callback-fn"}, "Lambda callbacks require S3 storage"),
        (True, {}, "Sandbox access requires a provider secret name"),
        (True, {}, "Invalid daytona settings: DAYTONA_TARGET: Field required"),
    ],
    ids=["lambda", "docker-hosted-service", "lambda-secrets-manager", "no-provider-secret", "invalid-provider-secret"],
)
def test_start_rejects_incompatible_composition(
    secrets_manager: bool,
    fields: dict[str, str],
    detail: str,
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    if secrets_manager:
        _use_secrets_manager(monkeypatch, tmp_path)

        if "DAYTONA_TARGET" in detail:

            async def get(_store: SecretsManagerStore, _name: str) -> dict[str, str]:
                return {"DAYTONA_API_KEY": "daytona-key", "DAYTONA_API_URL": "https://app.daytona.io/api"}

            monkeypatch.setattr(SecretsManagerStore, "get", get)
        else:

            def no_provider_secrets(*_args: object) -> dict[str, str]:
                return {}

            monkeypatch.setattr(ProviderSecretRepository, "list_all", no_provider_secrets)
    contract = AgentContractRequest(name="agent", install_cmd="true", run_cmd="true")
    request = {"benchmark_name": "hello", "sandbox_provider": "daytona", **fields}

    response = local_tracker.post("/start-benchmark", json={**request, "contract": contract.model_dump(mode="json")})

    assert response.status_code == 400, response.text
    assert detail in response.json()["detail"]
    assert not control_postgres_session.exec(select(Benchmark)).all()


@pytest.mark.description("Resuming with a Lambda callback and exporting to S3 both need S3 storage.")
def test_filesystem_runs_reject_resume_callbacks_and_s3_export(
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    benchmark = _benchmark(control_postgres_session, _start(local_tracker, "daytona"))
    benchmark.status = BenchmarkStatus.STOPPED
    control_postgres_session.add(benchmark)
    control_postgres_session.commit()

    resume = local_tracker.post(
        f"/retry-or-resume-benchmark/{benchmark.id}",
        json={"task_ids": ["task-1"], "lambda_function": "callback-fn"},
    )
    export = local_tracker.get("/retrieve-results", params={"benchmark_id": str(benchmark.id), "s3": True})

    assert (resume.status_code, resume.json()["detail"]) == (400, "Lambda callbacks require S3 storage")
    assert (export.status_code, export.json()["detail"]) == (400, "S3 export requires S3 storage")


@pytest.mark.description("Resuming a Secrets Manager-backed run checks secret ownership like an AWS run.")
@pytest.mark.parametrize(
    ("secret_name", "expected_status"),
    [("ModelKey", 200), ("valkyrie/tenants/7f1c2a1e-0000-4000-8000-000000000000/ModelKey", 404)],
    ids=["own", "other-org"],
)
def test_secrets_manager_resume_limits_secret_names_to_the_organization(
    secret_name: str,
    expected_status: int,
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _use_secrets_manager(monkeypatch, tmp_path)
    benchmark = _benchmark(control_postgres_session, _start(local_tracker, "daytona"))
    benchmark.status = BenchmarkStatus.STOPPED
    control_postgres_session.add(benchmark)
    control_postgres_session.commit()
    monkeypatch.setattr(main_module, "AUTH_REQUIRED", True)
    monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "")

    response = local_tracker.post(
        f"/retry-or-resume-benchmark/{benchmark.id}",
        json={"task_ids": ["task-1"], "secrets": {"MODEL_KEY": secret_name}},
    )

    assert response.status_code == expected_status, response.text


@pytest.mark.description("Secret names from an uploaded agent are resolved for the organization.")
def test_secrets_manager_start_authorizes_uploaded_agent_secrets(
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _use_secrets_manager(monkeypatch, tmp_path)
    monkeypatch.setattr(main_module, "AUTH_REQUIRED", True)
    monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "")

    async def uploaded_contract(*_args: object) -> AgentContractRequest:
        return AgentContractRequest(name="agent", install_cmd="true", run_cmd="true", secrets={"MODEL_KEY": "AgentKey"})

    monkeypatch.setattr(main_module, "_resolve_contract_from_s3", uploaded_contract)
    response = local_tracker.post(
        "/start-benchmark",
        json={"benchmark_name": "hello", "sandbox_provider": "daytona", "contract": {"name": "agent"}},
    )

    benchmark = _benchmark(control_postgres_session, response)
    assert benchmark.arguments.contract.secrets == {"MODEL_KEY": f"{tenant_secret_prefix(TEST_ORG_ID)}AgentKey"}


def _finished_source(session: Session, response: httpx.Response) -> Benchmark:
    source = _benchmark(session, response)
    source.status = BenchmarkStatus.FINISHED
    source.arguments = source.arguments.model_copy(update={"lambda_function": "vals-format"})
    (task,) = session.exec(select(Task).where(Task.benchmark == source.id)).all()
    task.status, task.eval_resume_state = TaskStatus.FINISHED, {"job": "pass"}
    failed = Task(
        org_id=source.org_id,
        benchmark=source.id,
        task_id="task-2",
        status=TaskStatus.FINISHED,
        eval_resume_state={"job": "fail"},
    )
    stateless = Task(org_id=source.org_id, benchmark=source.id, task_id="task-3", status=TaskStatus.ERROR)
    session.add_all([source, task, failed, stateless])
    session.add(FinalEvaluation(org_id=source.org_id, benchmark=source.id, final_score=0.5))
    session.commit()
    return source


def _snapshot(session: Session, benchmark_id: UUID) -> list[dict[str, Any]]:
    session.expire_all()
    rows: list[Any] = [session.get(Benchmark, benchmark_id)]
    rows += session.exec(select(Task).where(Task.benchmark == benchmark_id).order_by(col(Task.task_id))).all()
    rows += session.exec(select(FinalEvaluation).where(FinalEvaluation.benchmark == benchmark_id)).all()
    return [row.model_dump(mode="json") for row in rows]


@pytest.mark.description("Customer retry and regrade reject historical hosted providers without changing saved state.")
@pytest.mark.parametrize("action", ["retry", "regrade"])
@pytest.mark.parametrize("scale_install", [False, True], ids=["single-node", "scale"])
def test_customer_rejects_restarting_historical_hosted_runs(
    action: str,
    scale_install: bool,
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _finished_source(control_postgres_session, _start(local_tracker, "daytona"))
    if action == "retry":
        source.arguments = source.arguments.model_copy(update={"lambda_function": None})
        control_postgres_session.add(source)
        control_postgres_session.commit()
    before = _snapshot(control_postgres_session, source.id)
    runs = control_postgres_session.exec(select(Benchmark.id)).all()
    monkeypatch.setattr("tracker.config.SELF_HOSTED_AUTH_FILE", "/customer/auth.json")
    if scale_install:
        monkeypatch.setenv("TRACKER_INSTALL_IDENTITY_REQUIRED", "true")
    else:
        monkeypatch.delenv("TRACKER_INSTALL_IDENTITY_REQUIRED", raising=False)
    provider_file = tmp_path / "sandbox-provider.json"
    provider_file.write_text(
        json.dumps(
            {
                "type": "vals_sandbox",
                "VALS_SANDBOX_API_URL": "https://sandbox.example",
                "VALS_SANDBOX_API_KEY": "test-key",
            }
        )
    )
    monkeypatch.setenv("SANDBOX_PROVIDER_FILE", str(provider_file))

    response = (
        local_tracker.post(
            f"/retry-or-resume-benchmark/{source.id}", params={"retry": True}, json={"task_ids": ["task-1"]}
        )
        if action == "retry"
        else local_tracker.post(f"/regrade-benchmark/{source.id}", json={"dataset": "target-dataset"})
    )

    assert response.status_code == 400
    assert "Requested sandbox provider does not match SANDBOX_PROVIDER_FILE" in response.json()["detail"]
    assert _snapshot(control_postgres_session, source.id) == before
    assert control_postgres_session.exec(select(Benchmark.id)).all() == runs


@pytest.mark.description(
    "Regrade copies a finished run's stateful tasks into a new run on the target dataset, reports the stateless "
    "ones, forwards the service headers, and leaves the source run and its evaluation unchanged."
)
def test_regrade_copies_saved_states_into_a_new_run(
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    project_service: MockProjectRoutes,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _finished_source(control_postgres_session, _start(local_tracker, "daytona"))
    project = Project(org_id=source.org_id, handle="regrade", name="Regrade", spend_type=SpendType.INTERNAL)
    project_service.seed(project)
    project_id = project.id
    control_postgres_session.add(RunProject(benchmark_id=source.id, project_id=project_id))
    control_postgres_session.commit()
    before = _snapshot(control_postgres_session, source.id)
    verified: list[tuple[list[str], str | None]] = []

    async def verify_task_ids(
        _client: BenchmarkServiceClient, *, task_ids: list[str], slice_str: str | None, dataset: str | None
    ) -> VerifyTaskIdsResponse:
        verified.append((task_ids, dataset))
        return VerifyTaskIdsResponse(task_ids=task_ids)

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)

    service_headers = {"Authorization": "service-credential"}
    response = local_tracker.post(
        f"/regrade-benchmark/{source.id}",
        json={"dataset": "target-dataset", "concurrency": 8, "service_headers": service_headers},
    )

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["regraded_from_run_id"] == str(source.id)
    assert (body["task_ids"], body["skipped_task_ids"]) == (["task-1", "task-2"], ["task-3"])
    assert verified == [(["task-1", "task-2"], "target-dataset")]
    assert _snapshot(control_postgres_session, source.id) == before
    run = control_postgres_session.get(Benchmark, UUID(body["benchmark_id"]))
    assert run is not None
    assert (run.status, run.name, run.arguments.regraded_from_run_id) == (
        BenchmarkStatus.IN_PROGRESS,
        source.name,
        source.id,
    )
    assert (run.arguments.dataset, run.arguments.lambda_function) == ("target-dataset", None)
    assert run.arguments.contract == source.arguments.contract
    assert source.arguments.agent_attempts == run.arguments.agent_attempts == []
    assert (source.arguments.concurrency, run.arguments.concurrency) == (5, 8)
    assert run.arguments.sandbox_provider == source.arguments.sandbox_provider
    dispatch = control_postgres_session.exec(
        select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == run.id)
    ).one()
    sealed = control_postgres_session.get(ExecutorDispatchPayload, dispatch.id)
    assert sealed is not None
    payload = open_payload(dispatch.id, SealedPayload(sealed.ciphertext, sealed.encrypted_data_key, sealed.nonce))
    sent_headers = payload["execution_context_json"]["start_benchmark_request"]["service_headers"]
    token = sent_headers.pop(COST_REPORT_TOKEN_HEADER)
    assert sent_headers == service_headers
    stored_tokens = control_postgres_session.exec(
        select(RunCostReportToken.benchmark_id).where(RunCostReportToken.token_hash == cost_report_token_hash(token))
    ).all()
    assert stored_tokens == [run.id]
    tasks = control_postgres_session.exec(
        select(Task).where(Task.benchmark == run.id).order_by(col(Task.task_id))
    ).all()
    assert [(task.task_id, task.status, task.eval_resume_state, task.started_at) for task in tasks] == [
        ("task-1", TaskStatus.EVALUATING, {"job": "pass"}, dispatch.created_at),
        ("task-2", TaskStatus.EVALUATING, {"job": "fail"}, dispatch.created_at),
        ("task-3", TaskStatus.ERROR, None, dispatch.created_at),
    ]
    (error,) = control_postgres_session.exec(select(ErrorResult).where(ErrorResult.task == tasks[2].id)).all()
    assert error.error_message == f"Source run {source.id} saved no eval_resume_state for this task."
    links = control_postgres_session.exec(select(RunProject).where(RunProject.benchmark_id == run.id)).all()
    assert [link.project_id for link in links] == [project_id]
    fetched = local_tracker.get("/fetch-benchmark", params={"benchmark_id": str(run.id)}).json()
    metadata = local_tracker.get(f"/fetch-benchmark-metadata/{run.id}").json()
    for payload in (fetched, metadata):
        assert (payload["regraded_from_run_id"], payload["regrade_skipped_task_ids"]) == (str(source.id), ["task-3"])


@pytest.mark.description(
    "A dataset run's regrade copies its graded tasks onto the pinned version and points them at the saved artifacts, "
    "keeps the source's Gateway key, and an ambiguous version is refused."
)
@pytest.mark.parametrize("source_status", [BenchmarkStatus.FINISHED, BenchmarkStatus.ERROR])
def test_a_dataset_run_regrade_points_graded_tasks_at_saved_artifacts(
    source_status: BenchmarkStatus,
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _benchmark(control_postgres_session, _start(local_tracker, "daytona"))
    (graded,) = control_postgres_session.exec(select(Task).where(Task.benchmark == source.id)).all()
    task_ids = [graded.task_id, "failed-grading", "failed-agent"]
    benchmark = BenchmarkDefinitionRepository(control_postgres_session).create(source.org_id, "ioi", "", None)
    dataset = DatasetRepository(control_postgres_session).create(benchmark.id, "2024", "", None)
    versions = DatasetVersionRepository(control_postgres_session)
    resources = local_config.resources
    assert resources is not None
    objects = LocalRuntimeFactory.create_runtime(resources, source.org_id).objects
    for revision in (1, 2):
        archive = zip_bytes(
            {
                "task.toml": "artifacts = [{source = '/workspace/output', destination = 'recording'}]\n"
                "[environment]\ndocker_image = 'ubuntu:24.04'\nworkdir = '/app'\n"
                "[verifier]\nenvironment_mode = 'separate'\n",
                "instruction.md": f"Revision {revision}.",
                "tests/test.sh": "#!/bin/sh\n",
            }
        )
        digest = asyncio.run(store_archive(objects, dataset.id, archive))
        versions.publish(dataset.id, {task_id: (digest, len(archive)) for task_id in task_ids}, [], None)
    source.status = source_status
    gateway_ref = f"{tenant_secret_prefix(source.org_id)}project-gateway"
    source.arguments = source.arguments.model_copy(
        update={
            "dataset_ref": HostedDataset(benchmark="ioi", dataset="2024", dataset_id=dataset.id, revision=1),
            "selected_project_gateway_secret_ref": gateway_ref,
        }
    )
    graded.status = TaskStatus.FINISHED
    control_postgres_session.add_all(
        [
            source,
            graded,
            Task(
                org_id=source.org_id,
                benchmark=source.id,
                task_id="failed-grading",
                status=TaskStatus.ERROR,
                evaluation_phase_token=uuid4(),
            ),
            Task(org_id=source.org_id, benchmark=source.id, task_id="failed-agent", status=TaskStatus.ERROR),
        ]
    )
    control_postgres_session.commit()

    for ambiguous in ({"dataset": "ioi/2024@1", "dataset_version": "2"}, {"dataset": "ioi/2024@"}):
        rejected = local_tracker.post(f"/regrade-benchmark/{source.id}", json=ambiguous)
        assert rejected.status_code == 400, rejected.text
    response = local_tracker.post(
        f"/regrade-benchmark/{source.id}", json={"dataset": "ioi/2024", "dataset_version": "2"}
    )

    assert response.status_code == 200, response.text
    body = response.json()
    assert (sorted(body["task_ids"]), body["skipped_task_ids"]) == (
        sorted([graded.task_id, "failed-grading"]),
        ["failed-agent"],
    )

    run = control_postgres_session.get(Benchmark, UUID(body["benchmark_id"]))
    assert run is not None
    assert (run.name, run.arguments.selected_project_gateway_secret_ref) == ("ioi", gateway_ref)
    assert run.arguments.dataset_ref == HostedDataset(
        benchmark="ioi", dataset="2024", ref="2", dataset_id=dataset.id, revision=2
    )
    tasks = {
        task.task_id: (task.status, task.eval_resume_state)
        for task in control_postgres_session.exec(select(Task).where(Task.benchmark == run.id)).all()
    }
    assert tasks == {
        graded.task_id: (TaskStatus.EVALUATING, {SAVED_ARTIFACTS_RUN: str(source.id)}),
        "failed-grading": (TaskStatus.EVALUATING, {SAVED_ARTIFACTS_RUN: str(source.id)}),
        "failed-agent": (TaskStatus.ERROR, None),
    }

    dispatch = control_postgres_session.exec(
        select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == run.id)
    ).one()
    sealed = control_postgres_session.get(ExecutorDispatchPayload, dispatch.id)
    assert sealed is not None
    payload = open_payload(dispatch.id, SealedPayload(sealed.ciphertext, sealed.encrypted_data_key, sealed.nonce))
    assert payload["execution_context_json"]["start_benchmark_request"]["dataset_ref"]["revision"] == 2

    legacy = io.BytesIO()
    with tarfile.open(fileobj=legacy, mode="w:gz") as archive:
        for name, content in {
            "workspace/output/audio.wav": b"original recording",
            "workspace/output/audio.json": b"original metadata",
            "workspace/unrelated.txt": b"not an input",
        }.items():
            member = tarfile.TarInfo(name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    asyncio.run(
        objects.put_bytes(task_artifact_key(str(source.id), graded.task_id, "agent_output.tar.gz"), legacy.getvalue())
    )
    verifier = FakeSandbox(writes={REWARD_TEXT_PATH: b"1"})
    provider = SimpleNamespace(
        create_sandbox=AsyncMock(return_value=verifier), delete_sandbox=AsyncMock(), get_sandbox=AsyncMock()
    )

    async def image_config(_image: str) -> ImageConfig:
        return ImageConfig(None, None)

    service = DatasetTaskService(ArchiveSource(objects, dataset.id, {graded.task_id: digest}))
    monkeypatch.setattr("tracker.clients.dataset_tasks.image_config", image_config)
    monkeypatch.setattr(service, "get_sandbox_provider", lambda _config: provider)

    async def regrade() -> Any:
        try:
            return await service.regrade(
                graded.task_id,
                tasks[graded.task_id][1] or {},
                objects=objects,
                labels={},
                sandbox_provider=DockerProviderConfig(type="docker"),
            )
        finally:
            await service.close()

    result = asyncio.run(regrade())

    assert result["rewards"] == {"reward": 1.0}
    provider.create_sandbox.assert_awaited_once()
    provider.get_sandbox.assert_not_awaited()
    provider.delete_sandbox.assert_awaited_once()
    (carried,) = [content for path, content in verifier.files.items() if path.endswith(".tar.gz")]
    with tarfile.open(fileobj=io.BytesIO(carried)) as archive:
        assert sorted(member.name for member in archive if member.isfile()) == ["output/audio.json", "output/audio.wav"]
        assert cast(io.BufferedReader, archive.extractfile("output/audio.wav")).read() == b"original recording"


@pytest.mark.description(
    "With reads on, a regrade reads its project from the service before it takes the run admission lock."
)
def test_regrade_reads_the_project_service_before_the_admission_lock(
    local_tracker: TestClient, control_postgres_session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _finished_source(control_postgres_session, _start(local_tracker, "daytona"))
    project = Project(org_id=source.org_id, handle="regrade", name="Regrade", spend_type=SpendType.INTERNAL)
    control_postgres_session.add(RunProject(benchmark_id=source.id, project_id=project.id))
    control_postgres_session.commit()
    row = project.model_dump(mode="json", exclude={"org_id"})
    events: list[str] = []

    def answer(_request: httpx.Request) -> httpx.Response:
        events.append("service")
        return httpx.Response(200, json=row)

    service = ProjectServiceClient(httpx.Client(base_url="http://projects", transport=httpx.MockTransport(answer)))
    monkeypatch.setattr(project_repository_module, "project_service", lambda: service)
    admission = ExecutorReleaseRepository.admission

    def locked_admission(
        self: ExecutorReleaseRepository, *, for_update: bool = False, for_share: bool = False
    ) -> ExecutorAdmission | None:
        if for_update or for_share:
            events.append("lock")
        return admission(self, for_update=for_update, for_share=for_share)

    monkeypatch.setattr(ExecutorReleaseRepository, "admission", locked_admission)

    async def verify_task_ids(
        _client: BenchmarkServiceClient, *, task_ids: list[str], slice_str: str | None, dataset: str | None
    ) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=task_ids)

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)

    response = local_tracker.post(f"/regrade-benchmark/{source.id}", json={"dataset": "target-dataset"})

    assert response.status_code == 200, response.text
    assert "service" in events and "lock" in events, events
    assert "service" not in events[events.index("lock") :], events
    links = control_postgres_session.exec(
        select(RunProject).where(RunProject.benchmark_id == UUID(response.json()["benchmark_id"]))
    ).all()
    assert [link.project_id for link in links] == [project.id]


@pytest.mark.description("Regrade returns 429 and creates no run when the org's run limit is reached.")
def test_regrade_at_run_limit_is_refused(
    local_tracker: TestClient, control_postgres_session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _finished_source(control_postgres_session, _start(local_tracker, "daytona"))
    limits = OrgRunLimitsCache(read=lambda: json.dumps({"default": 0}))
    limits.refresh()
    monkeypatch.setattr(run_limits_module, "run_limits", limits)

    async def verify_task_ids(
        _client: BenchmarkServiceClient, *, task_ids: list[str], slice_str: str | None, dataset: str | None
    ) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=task_ids)

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)
    runs_before = len(control_postgres_session.exec(select(Benchmark)).all())

    response = local_tracker.post(f"/regrade-benchmark/{source.id}", json={"dataset": "target-dataset"})

    assert response.status_code == 429, response.text
    assert (response.headers["Retry-After"], response.headers["X-RateLimit-Limit"]) == ("60", "0")
    control_postgres_session.expire_all()
    assert len(control_postgres_session.exec(select(Benchmark)).all()) == runs_before


@pytest.mark.description(
    "Regrade of a run whose linked project the service answers 404 for raises `LookupError` and commits no new run or link."
)
def test_regrade_of_a_run_whose_project_the_service_lost_creates_no_run(
    local_tracker: TestClient, control_postgres_session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _finished_source(control_postgres_session, _start(local_tracker, "daytona"))
    project = Project(org_id=source.org_id, handle="regrade", name="Regrade", spend_type=SpendType.INTERNAL)
    control_postgres_session.add(RunProject(benchmark_id=source.id, project_id=project.id))
    control_postgres_session.commit()
    source_status = source.status
    service = ProjectServiceClient(
        httpx.Client(base_url="http://projects", transport=httpx.MockTransport(lambda _request: httpx.Response(404)))
    )
    monkeypatch.setattr(project_repository_module, "project_service", lambda: service)

    async def verify_task_ids(
        _client: BenchmarkServiceClient, *, task_ids: list[str], slice_str: str | None, dataset: str | None
    ) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=task_ids)

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)
    runs_before = len(control_postgres_session.exec(select(Benchmark)).all())
    links_before = len(control_postgres_session.exec(select(RunProject)).all())

    with pytest.raises(LookupError, match=str(project.id)):
        _ = local_tracker.post(f"/regrade-benchmark/{source.id}", json={"dataset": "target-dataset"})

    control_postgres_session.expire_all()
    assert len(control_postgres_session.exec(select(Benchmark)).all()) == runs_before
    assert len(control_postgres_session.exec(select(RunProject)).all()) == links_before
    stored = control_postgres_session.get(Benchmark, source.id)
    assert stored is not None and stored.status == source_status


@pytest.mark.description(
    "Regrade onto the source run's own dataset works, so a run can be regraded as a noise control."
)
def test_regrade_onto_the_source_dataset(
    local_tracker: TestClient, control_postgres_session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _finished_source(control_postgres_session, _start(local_tracker, "daytona"))
    source.arguments = source.arguments.model_copy(update={"dataset": "terminal-bench-4.0"})
    control_postgres_session.add(source)
    control_postgres_session.commit()
    before = _snapshot(control_postgres_session, source.id)
    verified: list[tuple[list[str], str | None]] = []

    async def verify_task_ids(
        _client: BenchmarkServiceClient, *, task_ids: list[str], slice_str: str | None, dataset: str | None
    ) -> VerifyTaskIdsResponse:
        verified.append((task_ids, dataset))
        return VerifyTaskIdsResponse(task_ids=task_ids)

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)

    response = local_tracker.post(f"/regrade-benchmark/{source.id}", json={"dataset": "terminal-bench-4.0"})

    assert response.status_code == 200, response.text
    run = control_postgres_session.get(Benchmark, UUID(response.json()["benchmark_id"]))
    assert run is not None
    assert (run.arguments.dataset, run.arguments.regraded_from_run_id) == ("terminal-bench-4.0", source.id)
    assert verified == [(["task-1", "task-2"], "terminal-bench-4.0")]
    assert _snapshot(control_postgres_session, source.id) == before


@pytest.mark.description(
    "Regrade gives a source run from before managed AWS the organization's current start properties, so the new "
    "run passes the managed resource check, and leaves the source run's properties unchanged."
)
def test_regrade_gives_a_pre_migration_source_fresh_start_properties(
    local_tracker: TestClient, control_postgres_session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _finished_source(control_postgres_session, _start(local_tracker, "daytona"))
    legacy = AWSResources(
        region="us-east-1", s3_bucket="legacy-bucket", log_group="/valkyrie/benchmarks", log_retention_days=7
    )
    source.arguments = AWSBenchmarkArguments(
        **source.arguments.model_dump(exclude={"environment", "properties", "sandbox_provider_secret_name"}),
        sandbox_provider_secret_name=f"{tenant_secret_prefix(TEST_ORG_ID)}provider-secret",
        properties=legacy,
    )
    control_postgres_session.add(source)
    control_postgres_session.commit()
    before = _snapshot(control_postgres_session, source.id)
    fresh = AWSResources(
        region="us-east-1",
        s3_bucket="org-bucket",
        log_group=f"/valkyrie/benchmarks/tenants/{TEST_ORG_ID}",
        log_retention_days=30,
    )
    monkeypatch.setattr(main_module, "resolve_start_aws_runtime", Mock(return_value=SimpleNamespace(resources=fresh)))
    monkeypatch.setattr(
        run_dependencies,
        "resolve_run_aws_runtime",
        Mock(return_value=AWSRuntime(resources=fresh, clients=AWSClientProvider("us-east-1"))),
    )
    monkeypatch.setattr(
        SecretsManagerStore,
        "get",
        AsyncMock(
            return_value={
                "DAYTONA_API_KEY": "key",
                "DAYTONA_API_URL": "https://app.daytona.io/api",
                "DAYTONA_TARGET": "us",
            }
        ),
    )
    launched: list[UUID] = []

    async def launch(dispatch: ExecutorDispatch, **_kwargs: Any) -> None:
        launched.append(dispatch.benchmark_id)

    async def verify_task_ids(
        _client: BenchmarkServiceClient, *, task_ids: list[str], slice_str: str | None, dataset: str | None
    ) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=task_ids)

    monkeypatch.setattr(main_module, "_launch_executor_dispatch", launch)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)

    response = local_tracker.post(f"/regrade-benchmark/{source.id}", json={"dataset": "target-dataset"})

    assert response.status_code == 200, response.text
    run = control_postgres_session.get(Benchmark, UUID(response.json()["benchmark_id"]))
    assert run is not None
    assert (run.arguments.environment, run.arguments.properties, launched) == ("aws", fresh, [run.id])
    assert _snapshot(control_postgres_session, source.id) == before


@pytest.mark.description(
    (
        "Retry and resume on a regrade run refuse anything that would run the agent.\n"
        "\n"
        "Test cases:\n"
        "- from_scratch mode.\n"
        "- A skipped task ID.\n"
        "- A task ID outside the run.\n"
        "- Resume with a task ID outside the run."
    )
)
@pytest.mark.parametrize(
    ("params", "task_ids"),
    [
        ({"retry": "true", "retry_mode": "from_scratch"}, ["task-1"]),
        ({"retry": "true"}, ["task-3"]),
        ({"retry": "true"}, ["task-9"]),
        ({}, ["task-9"]),
    ],
    ids=["from-scratch", "skipped-task", "unknown-task", "resume-unknown-task"],
)
def test_regrade_run_refuses_agent_reruns(
    params: dict[str, str],
    task_ids: list[str],
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    source = _finished_source(control_postgres_session, _start(local_tracker, "daytona"))

    async def verify_task_ids(
        _client: BenchmarkServiceClient, *, task_ids: list[str], slice_str: str | None, dataset: str | None
    ) -> VerifyTaskIdsResponse:
        return VerifyTaskIdsResponse(task_ids=task_ids)

    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)
    response = local_tracker.post(f"/regrade-benchmark/{source.id}", json={"dataset": "target-dataset"})
    assert response.status_code == 200, response.text
    run = control_postgres_session.get(Benchmark, UUID(response.json()["benchmark_id"]))
    assert run is not None
    run.status, run.finished_at = BenchmarkStatus.FINISHED, run.started_at
    for task in control_postgres_session.exec(select(Task).where(Task.benchmark == run.id)).all():
        if task.status == TaskStatus.EVALUATING:
            task.status = TaskStatus.ERROR
            control_postgres_session.add(task)
    control_postgres_session.add(run)
    control_postgres_session.commit()
    before = _snapshot(control_postgres_session, run.id)

    response = local_tracker.post(f"/retry-or-resume-benchmark/{run.id}", params=params, json={"task_ids": task_ids})

    assert response.status_code == 400, response.text
    assert "regrade run" in response.json()["detail"]
    assert _snapshot(control_postgres_session, run.id) == before


@pytest.mark.description(
    (
        "Regrade refuses without creating a run.\n"
        "\n"
        "Test cases:\n"
        "- The source run is still in progress.\n"
        "- The source run was stopped.\n"
        "- The source run errored without saved evaluation state.\n"
        "- The target dataset lacks a copied task.\n"
        "- The source run's project is archived."
    )
)
@pytest.mark.parametrize(
    ("case", "status_code"),
    [
        ("unfinished", 409),
        ("stopped", 409),
        ("error-without-state", 400),
        ("missing-task", 400),
        ("archived-project", 409),
    ],
    ids=["unfinished", "stopped", "error-without-state", "missing-task", "archived-project"],
)
def test_regrade_refuses_without_creating_a_run(
    case: str,
    status_code: int,
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    project_service: MockProjectRoutes,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    response = _start(local_tracker, "daytona")
    source = (
        _benchmark(control_postgres_session, response)
        if case in ("unfinished", "error-without-state")
        else _finished_source(control_postgres_session, response)
    )
    if case in ("stopped", "error-without-state"):
        source.status = BenchmarkStatus.STOPPED if case == "stopped" else BenchmarkStatus.ERROR
        control_postgres_session.add(source)
        control_postgres_session.commit()
    if case == "archived-project":
        project = Project(
            org_id=source.org_id,
            handle="archived",
            name="Archived",
            spend_type=SpendType.INTERNAL,
            archived_at=datetime.now(UTC),
        )
        project_service.seed(project)
        control_postgres_session.add(RunProject(benchmark_id=source.id, project_id=project.id))
        control_postgres_session.commit()

        async def verify_task_ids(
            _client: BenchmarkServiceClient, *, task_ids: list[str], slice_str: str | None, dataset: str | None
        ) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=task_ids)

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)
    before = _snapshot(control_postgres_session, source.id)

    response = local_tracker.post(f"/regrade-benchmark/{source.id}", json={"dataset": "target-dataset"})

    assert response.status_code == status_code, response.text
    if case == "error-without-state":
        assert response.json()["detail"] == f"Run {source.id} has no tasks with saved evaluation state."
    if case == "stopped":
        assert response.json()["detail"].startswith(f"Run {source.id} is STOPPED;")
    assert _snapshot(control_postgres_session, source.id) == before
    assert len(control_postgres_session.exec(select(Benchmark)).all()) == 1


@pytest.mark.description(
    "After a retry, the replaced attempt's `vals_format/result.json` and error download from local storage."
)
async def test_retry_keeps_failed_attempt_result_and_error_in_local_storage(
    local_tracker: TestClient,
    control_postgres_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    monkeypatch.setattr(main_module, "record_prior_attempts", attempts_module.record_prior_attempts)
    monkeypatch.setitem(main_module.app.dependency_overrides, run_dependencies.get_current_org, lambda: ORG)
    benchmark = _benchmark(control_postgres_session, _start(local_tracker, "daytona"))
    benchmark.status = BenchmarkStatus.STOPPED
    task = control_postgres_session.exec(select(Task).where(Task.benchmark == benchmark.id)).one()
    task.status = TaskStatus.ERROR
    control_postgres_session.add_all([benchmark, task])
    control_postgres_session.flush()
    control_postgres_session.add(make_error_result(task, "agent crashed", task.started_at))
    control_postgres_session.commit()
    attempt = task_attempt_id(task.id, task.started_at)
    assert isinstance(benchmark.arguments.properties, LocalResources)
    objects = LocalRuntimeFactory.create_runtime(benchmark.arguments.properties, TEST_ORG_ID).objects
    await objects.put_bytes(f"benchmarks/{benchmark.id}/task-1/vals_format/result.json", b'{"score": 0}')

    retry = local_tracker.post(
        f"/retry-or-resume-benchmark/{benchmark.id}", params={"retry": True}, json={"task_ids": ["task-1"]}
    )
    assert retry.status_code == 200, retry.text
    await keep_replaced_attempts(objects, str(benchmark.id), "task-1", datetime.now(UTC))
    await objects.put_bytes(f"benchmarks/{benchmark.id}/task-1/vals_format/result.json", b'{"score": 1}')

    listed = local_tracker.get(f"/benchmarks/{benchmark.id}/artifacts", params={"prefix": "task-1", "attempts": True})
    assert listed.status_code == 200, listed.text
    assert [entry["path"] for entry in listed.json()["artifacts"]] == [
        f"task-1/{attempt}/attempt.json",
        f"task-1/{attempt}/vals_format/result.json",
    ]

    def download(path: str) -> bytes:
        link = local_tracker.get(
            f"/benchmarks/{benchmark.id}/artifacts/download-url", params={"path": path, "attempts": True}
        )
        assert link.status_code == 200, link.text
        content = local_tracker.get(link.json()["download_url"])
        assert content.status_code == 200, content.text
        return content.content

    assert download(f"task-1/{attempt}/vals_format/result.json") == b'{"score": 0}'
    assert json.loads(download(f"task-1/{attempt}/attempt.json"))["error"] == "agent crashed"
    current = local_tracker.get(f"/benchmarks/{benchmark.id}/artifacts", params={"prefix": "task-1"})
    assert [entry["path"] for entry in current.json()["artifacts"]] == ["task-1/vals_format/result.json"]


@dataclass(frozen=True)
class _QueuedTask:
    session: Session
    task: Task
    attempt: AttemptRef
    pool_id: str
    owner: dict[str, object]
    other: dict[str, object]

    @property
    def owner_queue(self) -> QueueControl:
        return cast(QueueControl, self.owner["queue_control"])

    def offer_grant(self) -> None:
        capacity = SandboxCapacity(
            cpu=ResourceCapacity(total=8, used=0),
            memory=ResourceCapacity(total=16, used=0),
            disk=ResourceCapacity(total=24, used=0),
        )
        scheduler = SchedulerRepository(self.session)
        assert (
            grant_prepared_tasks(
                self.session,
                self.pool_id,
                {("region-a", "sysbox"): capacity},
                scheduler.database_now(),
                1,
                lambda *_: pytest.fail(),
                {},
                claim_limit=lambda: 1,
                waits={},
                can_start=lambda *_: True,
            )
            == 1
        )
        self.session.commit()

    async def accept_grant(self) -> PhaseRef:
        phase = (await self.owner_queue.accept(self.pool_id, self.attempt)).phase
        assert phase is not None
        return phase

    async def fail(self, worker: dict[str, object], expected_status: TaskStatus | None) -> bool:
        control = cast(TaskControl, worker["task_control"])
        return await control.fail(
            TaskFailureRequest(
                ref=control.ref,
                attempt=self.attempt,
                failure=TaskFailure(
                    message="Task execution failed",
                    producer="tracker",
                    operation="execute_task",
                    error_type="RuntimeError",
                    category=FailureCategory.INFRASTRUCTURE,
                    cause_code=None,
                    phase=None,
                    transient=None,
                ),
                expected_status=expected_status,
                retry_scheduled=False,
                failed_attempt_number=None,
            )
        )

    async def cancel(self, worker: dict[str, object]) -> bool:
        control = cast(RunControl, worker["run_control"])
        response = await control.record_cancellation(
            {self.attempt.task_row_id: self.attempt.started_at}, [self.attempt.task_id]
        )
        return response.committed

    def assert_failed(self, category: FailureCategory) -> None:
        self.session.refresh(self.task)
        assert self.task.status == TaskStatus.ERROR
        result = self.session.exec(select(ErrorResult).where(ErrorResult.task == self.task.id)).one()
        assert result.category == category


@pytest.fixture
def queued_task_factory(
    control_postgres_session: Session,
    bound_controls: Callable[..., dict[str, object]],
) -> Callable[[str], _QueuedTask]:
    session = control_postgres_session

    def create(pool_id: str) -> _QueuedTask:
        benchmark = make_benchmark()
        benchmark.arguments = benchmark.arguments.model_copy(update={"queue_pool_id": pool_id, "priority": 3})
        task = make_task(benchmark, "task-1")
        session.add_all([benchmark, task])
        owner = bound_controls(benchmark, session=session)
        other = bound_controls(benchmark, session=session)
        session.refresh(task)
        attempt = AttemptRef(org_id=task.org_id, task_row_id=task.id, task_id=task.task_id, started_at=task.started_at)
        return _QueuedTask(session, task, attempt, pool_id, owner, other)

    return create


@pytest.fixture
def budget_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(budget_client, "BUDGET_URL", "")


@pytest.fixture
async def prepared_queue_task(queued_task_factory: Callable[[str], _QueuedTask], budget_disabled: None) -> _QueuedTask:
    pool_id = reserved_queue_pool_id(queue_pool_id("test-task-disposition"))
    queued = queued_task_factory(pool_id)
    demand = QueueDemand(target_id="region-a", sandbox_class="sysbox", vcpu=1, memory=2, disk=3, gpu=0)
    await queued.owner_queue.prepare(pool_id, queued.attempt, demand, ready=True, grading_demand=None)
    return queued


@pytest.mark.description(
    "A direct admission resolves a cold Budget policy before locking the admission fence and task."
)
async def test_direct_admission_preflights_cold_policy(
    budget_task: tuple[Task, TaskControl],
    budget_policy_server: BudgetPolicyServer,
    probe_budget_locks: Callable[[UUID], None],
) -> None:
    task, control = budget_task
    budget_policy_server.before_resolve = partial(probe_budget_locks, task.id)

    response = await control.admit(
        AttemptRef(org_id=task.org_id, task_row_id=task.id, task_id=task.task_id, started_at=task.started_at)
    )

    assert response.admitted is False
    assert budget_policy_server.locks_were_free is True


@pytest.mark.description(
    "Queue eligibility uses a cold Budget policy to lift the default run cap without locking admission."
)
async def test_queue_eligibility_uses_cold_policy(
    queued_task_factory: Callable[[str], _QueuedTask],
    budget_scope: ModelBudgetDispatchScope,
    budget_policy_server: BudgetPolicyServer,
    probe_budget_locks: Callable[[UUID], None],
) -> None:
    queued = queued_task_factory(queue_pool_id("queue-policy"))
    benchmark = queued.session.get(Benchmark, queued.task.benchmark)
    assert benchmark is not None
    benchmark.arguments = benchmark.arguments.model_copy(update={"use_default_concurrency": True})
    queued.session.add(make_task(benchmark, "active", status=TaskStatus.IN_PROGRESS))
    queued.session.commit()
    assert await queued.owner_queue.eligibility(queued.pool_id, queued.attempt) is False

    dispatch = queued.session.get(ExecutorDispatch, UUID(str(queued.owner["executor_dispatch_id"])))
    assert dispatch is not None
    dispatch.model_budget_scope = budget_scope
    queued.session.commit()
    budget_policy_server.before_resolve = partial(probe_budget_locks, queued.attempt.task_row_id)

    assert await queued.owner_queue.eligibility(queued.pool_id, queued.attempt) is True
    assert budget_policy_server.locks_were_free is True


@pytest.mark.description("A sibling worker can report failure before a prepared task receives a queue grant.")
async def test_pre_grant_task_failure_is_recorded(prepared_queue_task: _QueuedTask) -> None:
    queued = prepared_queue_task
    assert await queued.fail(queued.other, TaskStatus.PENDING)
    queued.assert_failed(FailureCategory.INFRASTRUCTURE)


@pytest.mark.description("Only the dispatch offered a queue grant can accept it and receive a build phase.")
async def test_only_offered_dispatch_can_accept_grant(prepared_queue_task: _QueuedTask) -> None:
    queued = prepared_queue_task
    queued.offer_grant()

    other_queue = cast(QueueControl, queued.other["queue_control"])
    assert (await other_queue.accept(queued.pool_id, queued.attempt)).phase is None
    await queued.accept_grant()


@pytest.mark.description("A sibling dispatch cannot fail a queue task whose build is offered, aborted, or finished.")
@pytest.mark.parametrize("stage", ["offered", "aborted", "running"])
async def test_reserved_build_grant_rejects_competing_failure(prepared_queue_task: _QueuedTask, stage: str) -> None:
    queued = prepared_queue_task
    queued.offer_grant()
    expected_status = TaskStatus.BUILDING
    if stage != "offered":
        phase = await queued.accept_grant()
        if stage == "aborted":
            assert not (await queued.owner_queue.build("queue-abort", queued.pool_id, queued.attempt, phase)).started
            scheduler = SchedulerRepository(queued.session)
            scheduler.purge_released_reservations(queued.pool_id, scheduler.database_now() + timedelta(hours=1))
            queued.session.commit()
        elif stage == "running":
            assert (await queued.owner_queue.build("queue-finish", queued.pool_id, queued.attempt, phase)).started
            assert not await queued.fail(queued.other, TaskStatus.BUILDING)
            expected_status = TaskStatus.IN_PROGRESS

    with pytest.raises(ExecutionAuthorityRevoked):
        await queued.fail(queued.other, None)
    assert await queued.fail(queued.owner, expected_status)
    queued.assert_failed(FailureCategory.INFRASTRUCTURE)


@pytest.mark.description("After build completion, only the build owner can record runtime cancellation.")
async def test_reserved_build_grant_rejects_competing_cancellation(prepared_queue_task: _QueuedTask) -> None:
    queued = prepared_queue_task
    queued.offer_grant()
    phase = await queued.accept_grant()
    assert not await queued.cancel(queued.owner)
    assert (await queued.owner_queue.build("queue-finish", queued.pool_id, queued.attempt, phase)).started
    assert not await queued.cancel(queued.other)
    assert await queued.cancel(queued.owner)
    queued.assert_failed(FailureCategory.CANCELLED)


@pytest.mark.description("The current generator owns disposition until a new worker claims evaluation.")
async def test_reserved_build_grant_rejects_competing_evaluation_disposition(prepared_queue_task: _QueuedTask) -> None:
    queued = prepared_queue_task
    queued.offer_grant()
    phase = await queued.accept_grant()
    assert (await queued.owner_queue.build("queue-finish", queued.pool_id, queued.attempt, phase)).started

    generator = cast(TaskControl, queued.owner["task_control"])
    assert await generator.breakdown(
        TaskBreakdownRequest(ref=generator.ref, attempt=queued.attempt, sandbox_build_duration=1, agent_run_duration=2)
    )
    with pytest.raises(ExecutionAuthorityRevoked):
        await queued.fail(queued.other, None)
    assert not await queued.cancel(queued.other)

    evaluator = cast(TaskControl, queued.other["task_control"])
    assert (await evaluator.evaluation(queued.attempt)).phase is not None
    with pytest.raises(ExecutionAuthorityRevoked):
        await queued.fail(queued.owner, None)
    assert await queued.fail(queued.other, TaskStatus.EVALUATING)
    queued.assert_failed(FailureCategory.INFRASTRUCTURE)


@pytest.mark.description("An aborted legacy queue phase keeps failure ownership without allowing a new build claim.")
@pytest.mark.usefixtures("budget_disabled")
async def test_legacy_queue_abort_rejects_competing_failure(queued_task_factory: Callable[[str], _QueuedTask]) -> None:
    queued = queued_task_factory(queue_pool_id("test-task-disposition"))

    phase = (await queued.owner_queue.claim(queued.pool_id, queued.attempt)).phase

    assert phase is not None
    assert not (await queued.owner_queue.build("queue-abort", queued.pool_id, queued.attempt, phase)).started
    assert (await queued.owner_queue.claim(queued.pool_id, queued.attempt)).phase is None

    with pytest.raises(ExecutionAuthorityRevoked):
        await queued.fail(queued.other, None)
    assert await queued.fail(queued.owner, TaskStatus.BUILDING)
    queued.assert_failed(FailureCategory.INFRASTRUCTURE)


@pytest.mark.description(
    "A group launch starts a run per model and repeat, pairs repeats into variants, skips the model spend lookup, and its replay starts nothing new."
)
def test_group_launch_creates_variants_and_replays_idempotently(
    local_tracker: TestClient, control_postgres_session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure(monkeypatch, tmp_path, PROVIDER_SETTINGS["daytona"])
    run = StartBenchmarkRequest(
        contract=AgentContractRequest(name="agent", install_cmd="true", run_cmd="true"),
        benchmark_name="hello",
        sandbox_provider="daytona",
    )
    body = NewRunGroupRequest(
        name="sweep", launch_id=uuid4(), run=run, models=["model-a", "model-b"], repeats=2
    ).model_dump(mode="json", exclude={"run": {"concurrency"}})
    monkeypatch.setattr(machine, "run_sums", AsyncMock(side_effect=GatewayUnavailableError("down")))

    first = local_tracker.post("/run-groups", json=body)
    replay = local_tracker.post("/run-groups", json=body)
    changed = local_tracker.post("/run-groups", json={**body, "repeats": 3})
    changed_concurrency = local_tracker.post(
        "/run-groups", json={**body, "run": {**body["run"], "concurrency": run.concurrency}}
    )

    assert first.status_code == 200, first.text
    assert (first.json()["group"]["model_spend_available"], machine.run_sums.await_count) == (False, 0)
    group_id = first.json()["group"]["id"]
    assert [launched["outcome"] for launched in first.json()["runs"]] == ["started"] * 4
    for launched in first.json()["runs"]:
        benchmark = control_postgres_session.get(Benchmark, UUID(launched["run_id"]))
        assert benchmark is not None and benchmark.arguments.use_default_concurrency
    assert [launched["outcome"] for launched in replay.json()["runs"]] == ["existing"] * 4
    assert changed.status_code == 409
    assert changed_concurrency.status_code == 409
    detail = local_tracker.get(f"/run-groups/{group_id}").json()
    assert (detail["error_count"], detail["long_running_count"]) == (0, 0)
    assert sorted((variant["model"], len(variant["runs"])) for variant in detail["variants"]) == [
        ("model-a", 2),
        ("model-b", 2),
    ]
    listed = local_tracker.get("/fetch-benchmarks", params={"group_id": group_id}).json()["benchmarks"]
    assert {benchmark["group_id"] for benchmark in listed} == {group_id}
    assert len(listed) == 4
    listed_group = next(group for group in local_tracker.get("/run-groups").json()["groups"] if group["id"] == group_id)
    assert (listed_group["benchmarks"], listed_group["models"]) == (["hello"], ["model-a", "model-b"])
    gateway_runs = [{"run_id": launched["run_id"], "amount_usd": "1.5"} for launched in first.json()["runs"]]
    monkeypatch.setattr(
        machine,
        "run_sums",
        AsyncMock(
            return_value=machine.RunSums.model_validate(
                {"runs": gateway_runs, "project_key": [], "through": datetime.now(UTC)}
            )
        ),
    )
    priced = local_tracker.get(f"/run-groups/{group_id}").json()
    assert (priced["cost_usd"], priced["model_spend_available"]) == (6.0, True)
    assert [variant["cost_usd"] for variant in priced["variants"]] == [3.0, 3.0]
    unasked = local_tracker.get(f"/run-groups/{group_id}", params={"include_model_spend": False}).json()
    listed_unasked = local_tracker.get("/run-groups", params={"include_model_spend": False}).json()["groups"]
    assert (unasked["cost_usd"], unasked["model_spend_available"]) == (0.0, False)
    assert {group["model_spend_available"] for group in listed_unasked} == {False}
    assert machine.run_sums.await_count == 1
    monkeypatch.setattr(machine, "run_sums", AsyncMock(side_effect=GatewayUnavailableError("down")))
    unpriced = next(group for group in local_tracker.get("/run-groups").json()["groups"] if group["id"] == group_id)
    assert (unpriced["cost_usd"], unpriced["model_spend_available"]) == (0.0, False)
    assert local_tracker.get(f"/run-groups/{group_id}/errors").json()["errors"] == []
    assert local_tracker.get(f"/run-groups/{group_id}/long-running").json()["tasks"] == []
    assert RunGroupRepository(control_postgres_session).refresh_phase_durations(datetime.now(UTC)) >= 0
    task = control_postgres_session.exec(
        select(Task).where(col(Task.benchmark) == UUID(listed[0]["id"])).limit(1)
    ).one()
    task.status = TaskStatus.IN_PROGRESS
    task.started_at = datetime.now(UTC) - timedelta(hours=1)
    control_postgres_session.add(task)
    control_postgres_session.merge(
        PhaseDuration(
            org_id=task.org_id,
            benchmark_name="hello",
            phase=FailurePhase.AGENT,
            p50_seconds=30.0,
            p90_seconds=60.0,
            samples=10,
            computed_at=datetime.now(UTC),
        )
    )
    control_postgres_session.commit()
    assert local_tracker.get(f"/run-groups/{group_id}/long-running").json()["tasks"] == []
    task.phase_started_at = datetime.now(UTC) - timedelta(minutes=5)
    control_postgres_session.add(task)
    control_postgres_session.commit()
    slow = local_tracker.get(f"/run-groups/{group_id}/long-running").json()["tasks"]
    assert [(entry["task_id"], entry["phase"]) for entry in slow] == [(task.task_id, "agent")]
    assert 290 < slow[0]["phase_age_seconds"] < 400
    assert local_tracker.get(f"/run-groups/{group_id}").json()["long_running_count"] == 1
    for index in range(201):
        error = make_error_result(task, f"failure-{index}", datetime.now(UTC))
        error.phase = FailurePhase.AGENT
        control_postgres_session.add(error)
    for phase in (FailurePhase.AGENT, FailurePhase.EVALUATION):
        error = make_error_result(task, "failure-0", datetime.now(UTC))
        error.phase = phase
        control_postgres_session.add(error)
    control_postgres_session.commit()

    assert local_tracker.get(f"/run-groups/{group_id}").json()["error_count"] == 202
    assert RunGroupRepository(control_postgres_session).error_count(uuid4(), UUID(group_id)) == 0
    assert len(local_tracker.get(f"/run-groups/{group_id}/errors", params={"limit": 200}).json()["errors"]) == 200

    for status, phase in (
        (TaskStatus.BUILDING, FailurePhase.SANDBOX),
        (TaskStatus.EVALUATING, FailurePhase.EVALUATION),
    ):
        task.status = status
        control_postgres_session.add(task)
        control_postgres_session.flush()
        task.phase_started_at = None
        control_postgres_session.add(task)
        control_postgres_session.commit()
        assert local_tracker.get(f"/run-groups/{group_id}").json()["long_running_count"] == 0
        control_postgres_session.add(
            PhaseDuration(
                org_id=task.org_id,
                benchmark_name="hello",
                phase=phase,
                p50_seconds=30.0,
                p90_seconds=60.0,
                samples=10,
                computed_at=datetime.now(UTC),
            )
        )
        control_postgres_session.commit()
        assert local_tracker.get(f"/run-groups/{group_id}").json()["long_running_count"] == 1
        assert len(local_tracker.get(f"/run-groups/{group_id}/long-running").json()["tasks"]) == 1

    stopped = local_tracker.post(f"/run-groups/{group_id}/stop").json()["runs"]
    assert sorted(result["run_id"] for result in stopped) == sorted(
        launched["run_id"] for launched in first.json()["runs"]
    )
    assert all(result["ok"] for result in stopped), stopped
    assert local_tracker.get(f"/run-groups/{group_id}").json()["long_running_count"] == 0
    assert local_tracker.post(f"/run-groups/{group_id}/retry").json()["runs"] == []
    archived_run, *kept = sorted(result["run_id"] for result in stopped)
    archived_row = control_postgres_session.get_one(Benchmark, UUID(archived_run))
    archived_row.archived_at = datetime.now(UTC)
    control_postgres_session.add(archived_row)
    control_postgres_session.commit()
    stopped_ids = RunGroupRepository(control_postgres_session).run_ids(UUID(group_id), [BenchmarkStatus.STOPPED])
    assert sorted(map(str, stopped_ids)) == kept
    assert local_tracker.post(f"/run-groups/{group_id}/archive").status_code == 200
    archived = local_tracker.get("/run-groups", params={"archived": True}).json()["groups"]
    assert [group["id"] for group in archived] == [group_id]
    added = local_tracker.post(f"/run-groups/{group_id}/runs", json={**body, "launch_id": str(uuid4())})
    assert added.status_code == 409
    assert local_tracker.post("/run-groups", json=body).status_code == 409
    assert local_tracker.post(f"/run-groups/{group_id}/restore").json()["archived_at"] is None
    assert group_id in {group["id"] for group in local_tracker.get("/run-groups").json()["groups"]}
    corrected = {**body, "launch_id": str(uuid4()), "models": ["model-a"], "repeats": 1}
    invalid = local_tracker.post("/run-groups", json={**corrected, "benchmarks": [{"benchmark_name": "not a name!"}]})
    assert invalid.status_code == 422, invalid.text
    assert local_tracker.post("/run-groups", json=corrected).status_code == 200
