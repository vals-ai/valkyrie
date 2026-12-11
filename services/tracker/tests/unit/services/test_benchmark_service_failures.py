import asyncio
from datetime import UTC, datetime, timedelta
import re
import json
import logging
from pathlib import Path
import socket
import shlex
import sys
import threading
import time
from urllib.parse import urlsplit
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Never, cast
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
import sentry_sdk
from botocore.exceptions import ClientError
from pythonjsonlogger.json import JsonFormatter
from fastapi.testclient import TestClient
from benchmark_service import ComposeSource, ExecResult, ImageSource, SandboxCreatedData, UnsupportedSandboxConfigError
from benchmark_service.sandbox import DockerProviderConfig, ModalProviderConfig
from benchmark_service.sandbox import SandboxError as ProviderSandboxError
from benchmark_service.client import (
    BenchmarkServiceClient,
    BenchmarkServiceError,
    BenchmarkServiceStreamClosedError,
)
from benchmark_service.sandbox import SandboxCommandError as ProviderSandboxCommandError
from benchmark_service.schemas import BenchmarkEgressPlan, ChildEgress, ChildPolicy, RetrieveTaskResponse
from sqlmodel import Session, col, desc, select
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedError, InvalidStatus
from websockets.frames import Close
from websockets.http11 import Response

import tracker.sandbox as sandbox_module
import tracker.services.gateway.tokens as gateway_tokens
from tracker.clients.model_gateway import tenant
import tracker.egress_proxy.run_stage as proxy_stage
import tracker.services.runs.start as run_orchestration_module
from tracker.aws.clients import AWSClientProvider
from tracker.aws.cloudwatch_logs import CloudWatchBenchmarkLogSink
from tracker.aws.secrets import SecretsManagerStore
from tracker.clients.dataset_tasks import DatasetTaskService
from tracker.services.datasets.env import secret_reader
from tracker.services.datasets.source import LocalFolderSource
import tracker.services.tasks.execute as utils_module
from tests.unit.services import task_execution_support
from tests.unit.services.task_execution_support import (
    TEST_ORG,
    FixedClock,
    create_task_environment,
    finalize_agent_generation,
    make_retrieve_task_response,
    run_process_task,
)
from tracker.runtime.logs import TaskLogLine
from tracker.runtime.secrets import SecretValue
from tracker.runtime.services import RuntimeServices
from tracker.database.models import (
    EgressProxyPolicy,
    ErrorResult,
    EvaluationResult,
    SandboxRecord,
    Task,
    TaskBreakdown,
)
from tracker.types import AgentContractRequest
from tracker.domain import AgentCausedExitReason, BenchmarkStatus, FailureCategory, TaskStatus
from tracker.executor.control_queue import QueueControl
from tracker.executor.control_runs import RunControl
from tracker.egress_proxy.settings import EgressProxyEndpoint
from tracker.logging.config import DevFormatter
from tracker.types import ManagedExecutionContext, RunExecutionRequest
from tracker.services.benchmarks import fetch_benchmark_row
from tracker.services.runs.start import process_benchmark
from tracker.services.datasets.grading import VerifierResultError
from tracker.services.datasets.compose import ComposeRuntime
from tracker.services.datasets.retrieve_task import TaskFolderResponse
from tracker.exceptions import InvalidSandboxConfigurationError, SandboxError

_GET_SECRET = SecretsManagerStore.get
task_api_client = task_execution_support.task_api_client


def _context(request: Any, benchmark_id: Any, task_ids: list[str]) -> dict[str, Any]:
    return ManagedExecutionContext(
        version=3,
        benchmark_id=benchmark_id,
        verified_task_ids=task_ids,
        start_benchmark_request=RunExecutionRequest.model_validate(request.model_dump(mode="python")),
    ).model_dump(mode="json")


@pytest.mark.description("Benchmark service disconnect, validation, and task error handling.")
class TestBenchmarkServiceFailures:
    @pytest.mark.description(
        "Verifier failures keep their task errors without Sentry capture, while platform failures are captured."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize(
        "error",
        [
            VerifierResultError("The verifier failed with exit code 127: missing interpreter"),
            VerifierResultError("The verifier wrote no reward file"),
            VerifierResultError("The reward file is empty: /logs/verifier/reward.txt"),
            VerifierResultError("The reward file must hold an object of numbers: /logs/verifier/reward.json"),
            SandboxError("Grading sandbox unavailable"),
            ProviderSandboxError("Provider unavailable"),
            UnsupportedSandboxConfigError("Use the daytona provider or Modal VM for Docker-in-Docker"),
            InvalidSandboxConfigurationError("Missing deployment egress proxy"),
        ],
    )
    async def test_grading_failure_sentry_capture(
        self,
        error: Exception,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", AsyncMock(side_effect=error))
        capture = Mock()
        monkeypatch.setattr(utils_module, "capture_exception", capture)

        result = await run_process_task(request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        expected = (
            str(error) if isinstance(error, UnsupportedSandboxConfigError) else f"{type(error).__name__}: {error}"
        )
        assert self._latest_task_error(control_postgres_session, task_row) == expected
        if isinstance(error, (VerifierResultError, UnsupportedSandboxConfigError)):
            capture.assert_not_called()
        else:
            capture.assert_called_once_with(error)

    @pytest.mark.description(
        "A provider rejects a compose task terminally without Sentry capture or a second creation attempt."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_compose_provider_mismatch_before_sandbox_creation(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        source = ComposeSource(outer=ImageSource(image="docker:dind"), compose_command="docker compose")
        response = TaskFolderResponse(
            **make_retrieve_task_response().model_copy(update={"source": source}).model_dump(),
            compose=ComposeRuntime(environment_dir="/environment", overlays={}, build_timeout_sec=900),
        )
        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", AsyncMock(return_value=response))
        monkeypatch.setattr(
            runtime_services, "get_sandbox_provider_config", AsyncMock(return_value=DockerProviderConfig())
        )
        error = UnsupportedSandboxConfigError("Use the daytona provider or Modal VM for Docker-in-Docker")
        create = AsyncMock(side_effect=error)
        provider = AsyncMock()
        provider.__aenter__.return_value = provider
        provider.create_sandbox = create
        monkeypatch.setattr(DockerProviderConfig, "create_provider", lambda _self: provider)
        monkeypatch.setattr(utils_module, "create_sandbox", sandbox_module.create_sandbox)
        capture = Mock()
        monkeypatch.setattr(utils_module, "capture_exception", capture)

        result = await run_process_task(request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        assert self._latest_task_error(control_postgres_session, task_row) == str(error)
        assert self._latest_task_error_result(control_postgres_session, task_row).transient is False
        create.assert_awaited_once()
        assert create.await_args is not None
        assert create.await_args.args[0].requires_nested_docker is True
        capture.assert_not_called()

    @pytest.mark.description("Benchmark-service compose tasks reach Modal gVisor without requiring nested Docker.")
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize("task_folder", [False, True])
    async def test_service_compose_does_not_require_nested_docker(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        task_folder: bool,
    ) -> None:
        request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        source = ComposeSource(outer=ImageSource(image="service-image"), compose_command="docker compose")
        response = make_retrieve_task_response().model_copy(update={"source": source})
        if task_folder:
            response = TaskFolderResponse(**response.model_dump())
        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", AsyncMock(return_value=response))
        config = ModalProviderConfig(runtime="gvisor", MODAL_TOKEN_ID="id", MODAL_TOKEN_SECRET="secret")
        monkeypatch.setattr(runtime_services, "get_sandbox_provider_config", AsyncMock(return_value=config))
        sandbox = AsyncMock()
        sandbox.id = "service-sandbox"
        sandbox.name = "service-sandbox"
        sandbox.state = "started"
        sandbox.labels = {}
        provider = AsyncMock()
        provider.__aenter__.return_value = provider
        provider.create_sandbox.return_value = sandbox
        monkeypatch.setattr(ModalProviderConfig, "create_provider", lambda _self: provider)
        monkeypatch.setattr(utils_module, "create_sandbox", sandbox_module.create_sandbox)

        await run_process_task(request, task_row, benchmark_id, runtime_services, control)

        provider.create_sandbox.assert_awaited_once()
        assert provider.create_sandbox.await_args.args[0].requires_nested_docker is False
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.FINISHED

    @pytest.mark.description(
        "Unsupported verifier configuration stops setup without an agent rollout or Sentry capture."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_unsupported_verifier_setup_stops_rollout(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        error = UnsupportedSandboxConfigError("Use the daytona provider or Modal VM for Docker-in-Docker")
        monkeypatch.setattr(BenchmarkServiceClient, "setup_task", AsyncMock(side_effect=error))
        run_agent = AsyncMock()
        monkeypatch.setattr(utils_module, "run_agent", run_agent)
        capture = Mock()
        monkeypatch.setattr(utils_module, "capture_exception", capture)

        result = await run_process_task(request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        assert self._latest_task_error(control_postgres_session, task_row) == str(error)
        assert self._latest_task_error_result(control_postgres_session, task_row).transient is False
        run_agent.assert_not_awaited()
        capture.assert_not_called()

    @pytest.mark.description("Attempts record implicit allow-all before enforcement, including when enforcement fails.")
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize(
        ("policy", "error"),
        [
            (None, None),
            ("*", None),
            ([], None),
            (["packages.example.com"], None),
            (None, RuntimeError("Egress failed")),
        ],
    )
    async def test_attempt_records_implicit_egress(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        caplog: pytest.LogCaptureFixture,
        policy: Any,
        error: Exception | None,
    ) -> None:
        contract = contract.model_copy(update={"install_egress": policy})
        request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        applied = AsyncMock(side_effect=error)
        monkeypatch.setattr(utils_module, "apply_egress_policy", applied)
        logging.getLogger("tracker.egress").addHandler(caplog.handler)
        try:
            result = await run_process_task(request, task_row, benchmark_id, runtime_services, control)
        finally:
            logging.getLogger("tracker.egress").removeHandler(caplog.handler)

        assert result == {"task_0": None if error is not None else {"status": "success", "score": 1.0}}
        records = [record for record in caplog.records if getattr(record, "event", None) == "task.egress.policy"]
        install = next(record for record in records if getattr(record, "stage") == "install")
        assert getattr(install, "implicit_allow_all") is (policy is None)
        assert json.loads(JsonFormatter().format(install))["implicit_allow_all"] is (policy is None)
        assert getattr(install, "attempt_id") == utils_module.task_attempt_id(task_row.id, task_row.started_at)
        assert getattr(install, "benchmark_id") == str(benchmark_id)
        assert getattr(install, "org_id") == str(task_row.org_id)
        assert applied.await_args_list[0].args[1] == ("*" if policy is None else policy)
        assert all(getattr(record, "implicit_allow_all") for record in records if record is not install)

    def _latest_task_error_result(self, database_session: Session, task_row: Task) -> ErrorResult:
        error = database_session.exec(
            select(ErrorResult)
            .where(ErrorResult.task == task_row.id)
            .where(ErrorResult.org_id == task_row.org_id)
            .order_by(desc(ErrorResult.created_at))
        ).first()
        assert error is not None
        return error

    @pytest.mark.description(
        "Install and setup receive scoped proxy credentials, redact setup logs, and revoke grants after success or failure."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize(
        ("proxied", "install_fails", "setup_fails"),
        [(True, False, False), (True, True, False), (False, False, False), (True, False, True)],
    )
    async def test_install_proxy_access_is_stage_scoped(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        proxied: bool,
        install_fails: bool,
        setup_fails: bool,
    ) -> None:
        contract = contract.model_copy(update={"install_egress": ["packages.example"]})
        request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        response = make_retrieve_task_response().model_copy(
            update={
                "egress": BenchmarkEgressPlan(
                    run_through_proxy=proxied, setup_task=["setup.example"], run=["run.example"]
                )
            }
        )
        direct_policy = AsyncMock()
        proxy_policy = AsyncMock()
        monkeypatch.setattr(utils_module, "apply_egress_policy", direct_policy)
        monkeypatch.setattr(proxy_stage, "apply_egress_policy", proxy_policy)
        monkeypatch.setattr(proxy_stage, "install_proxy_ca", AsyncMock())
        monkeypatch.setattr(proxy_stage, "start_proxy_tunnel", AsyncMock())
        monkeypatch.setattr(
            utils_module, "EGRESS_PROXY", EgressProxyEndpoint(("proxy.test",), 3128, ("192.0.2.1/32",), "ca")
        )
        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", AsyncMock(return_value=response))
        stages: list[str] = []
        install_token_hash: str | None = None
        setup_token: str | None = None
        setup_logs: list[str] = []

        def capture_log(_self: Any, _stream_key: str, lines: list[TaskLogLine]) -> None:
            setup_logs.extend(line.message for line in lines)

        monkeypatch.setattr(CloudWatchBenchmarkLogSink, "write", capture_log)

        def policies() -> list[EgressProxyPolicy]:
            with Session(control_postgres_session.get_bind()) as session:
                return list(session.exec(select(EgressProxyPolicy)).all())

        async def install(*_args: Any, **kwargs: Any) -> None:
            nonlocal install_token_hash
            stages.append("install")
            if proxied:
                token = urlsplit(kwargs["extra_env"]["HTTPS_PROXY"]).password
                assert token is not None
                assert kwargs["extra_env"]["HTTP_PROXY"] == kwargs["extra_env"]["HTTPS_PROXY"]
                assert kwargs["extra_env"]["NODE_EXTRA_CA_CERTS"]
                assert kwargs["extra_env"]["SSL_CERT_FILE"]
                assert token not in kwargs["redact_error"](f"install failed {token}")
                active = policies()
                assert len(active) == 1
                install_token_hash = active[0].token_sha256
            else:
                assert kwargs["extra_env"] == {}
                assert policies() == []
            if install_fails:
                raise sandbox_module.AgentRunFailedError("Install failed")

        async def setup(*_args: Any, **kwargs: Any) -> Any:
            nonlocal setup_token
            stages.append("setup")
            if proxied:
                setup_token = urlsplit(kwargs["env_vars"]["HTTPS_PROXY"]).password
                assert setup_token is not None
                assert kwargs["env_vars"]["HTTP_PROXY"] == kwargs["env_vars"]["HTTPS_PROXY"]
                assert kwargs["env_vars"]["NO_PROXY"]
                assert kwargs["env_vars"]["NODE_EXTRA_CA_CERTS"]
                assert kwargs["env_vars"]["SSL_CERT_FILE"]
                kwargs["on_message"](f"setup credentials {setup_token}")
                active = policies()
                assert len(active) == 1
                assert active[0].token_sha256 != install_token_hash
            else:
                assert kwargs["env_vars"] == {}
            if setup_fails:
                raise UnsupportedSandboxConfigError("Setup failed")
            return {"status": "ok"}

        monkeypatch.setattr(utils_module, "install_agent_dependencies", install)
        monkeypatch.setattr(BenchmarkServiceClient, "setup_task", setup)
        result = await run_process_task(request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None if install_fails or setup_fails else {"status": "success", "score": 1.0}}
        assert stages == (["install"] if install_fails else ["install", "setup"])
        assert policies() == []
        if setup_token is not None:
            assert "setup credentials [REDACTED]" in setup_logs
            assert all(setup_token not in line for line in setup_logs)
        if proxied:
            assert [call.args[1] for call in direct_policy.await_args_list] == (
                [] if install_fails or setup_fails else ["*"]
            )
            assert all(call.args[1] == ["192.0.2.1/32"] for call in proxy_policy.await_args_list)
            assert proxy_policy.await_count == (1 if install_fails else 2 if setup_fails else 3)
        else:
            proxy_policy.assert_not_awaited()
            assert [call.args[1] for call in direct_policy.await_args_list] == [
                ["packages.example"],
                ["setup.example"],
                "*",
            ]

    def _latest_task_error(self, database_session: Session, task_row: Task) -> str:
        return self._latest_task_error_result(database_session, task_row).error_message

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_connection_closed_after_messages_produces_elapsed_error(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        task_api_client: TestClient,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_evaluate_instance(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + 10)
            raise ConnectionClosedError(None, None)

        real_monotonic = time.monotonic
        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)

        events: list[Any] = []
        with sentry_sdk.init(
            dsn="https://public@example.com/1",
            transport=events.append,
            default_integrations=False,
        ):
            utils_module.logger.addHandler(caplog.handler)
            try:
                result = await run_process_task(
                    start_benchmark_request, task_row, benchmark_id, runtime_services, control
                )
            finally:
                utils_module.logger.removeHandler(caplog.handler)

        assert result == {"task_0": None}

        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_result = self._latest_task_error_result(control_postgres_session, task_row)
        assert (
            "Benchmark service WebSocket disconnected: ConnectionClosedError: no close frame received or sent"
            in error_result.error_message
        )
        assert "last application message received" in error_result.error_message
        assert "10s ago" in error_result.error_message
        assert error_result.producer == "benchmark_service"
        assert error_result.operation == "websocket"
        assert error_result.error_type == "ConnectionClosedError"
        assert error_result.cause_code == "websocket_connection_closed"
        assert error_result.category == FailureCategory.BENCHMARK_SERVICE
        assert error_result.retry_scheduled is False
        assert error_result.failed_attempt_number == 1

        api_response = task_api_client.get(f"/benchmarks/{benchmark_id}/tasks/{task_row.task_id}")
        assert api_response.status_code == 200
        assert api_response.json()["failure_category"] == "benchmark_service"
        assert api_response.json()["error_message"] == error_result.error_message
        client = task_api_client
        task_list = client.get(f"/benchmarks/{benchmark_id}/tasks")
        assert task_list.status_code == 200
        assert task_list.json()["tasks"][0]["failure_category"] == error_result.category.value
        results = client.get("/retrieve-results", params={"benchmark_id": str(benchmark_id)})
        assert results.status_code == 200
        assert results.json()["task_errors"] == {task_row.task_id: error_result.error_message}
        assert results.json()["task_failure_categories"] == {task_row.task_id: error_result.category.value}
        event = next(event for event in events if "exception" in event)
        assert event["tags"]["failure_category"] == error_result.category.value
        record = next(record for record in caplog.records if record.getMessage() == "Task execution failed")
        formatted = DevFormatter("%(message)s").format(record)
        assert f"failure_category={error_result.category.value}" in formatted
        structured = json.loads(JsonFormatter().format(record))
        assert structured["failure_category"] == error_result.category.value
        (tmp_path / "classification-proof.json").write_text(
            json.dumps(
                {
                    "task": api_response.json(),
                    "tasks": task_list.json(),
                    "results": results.json(),
                    "stored_error": error_result.model_dump(mode="json"),
                    "sentry_category": event["tags"]["failure_category"],
                    "log": structured,
                },
                indent=2,
            )
        )

    @pytest.mark.parametrize(
        ("code", "reason"),
        [
            (1008, "Unauthorized"),
            (1011, "keepalive ping timeout"),
        ],
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_connection_closed_preserves_remote_close_details(
        self,
        code: int,
        reason: str,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_evaluate_instance(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            raise ConnectionClosedError(Close(code, reason), Close(code, reason), True)

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}

        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_message = self._latest_task_error(control_postgres_session, task_row)
        assert f"received {code}" in error_message
        assert reason in error_message
        assert "last application message received" in error_message

    @pytest.mark.parametrize("stream_failure", ["wrapped", "raw"])
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_stream_close_with_saved_state_resumes_evaluation(
        self,
        stream_failure: str,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        saved_state = {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}
        resume_calls = 0

        async def _mock_evaluate_instance(*_args: Any, on_eval_resume_state: Any, **_kwargs: Any) -> dict[str, Any]:
            await on_eval_resume_state(saved_state)
            if stream_failure == "raw":
                raise ConnectionClosedError(None, None)
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        async def _mock_resume_evaluation(
            *_args: Any, eval_resume_state: dict[str, Any], **_kwargs: Any
        ) -> dict[str, Any]:
            nonlocal resume_calls
            resume_calls += 1
            assert eval_resume_state == saved_state
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": {"status": "success", "score": 1.0}}
        assert resume_calls == 1
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.FINISHED
        evaluation = control_postgres_session.exec(
            select(EvaluationResult).where(EvaluationResult.task == task_row.id)
        ).one()
        assert evaluation.instance_id == "mock-sandbox-id"
        [retry] = control_postgres_session.exec(select(ErrorResult).where(ErrorResult.task == task_row.id)).all()
        assert retry.retry_scheduled is True
        assert retry.failed_attempt_number == 1

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_resumed_evaluation_gets_its_child_profiles_fresh_egress(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        task_response = make_retrieve_task_response().model_copy(
            update={"egress": BenchmarkEgressPlan(children={"judge": ChildPolicy(egress=["example.com"])})}
        )
        sent: dict[str, ChildEgress] = {}

        def granted_keys() -> list[str]:
            with Session(control_postgres_session.get_bind()) as session:
                return list(session.exec(select(EgressProxyPolicy.key_id)).all())

        async def retrieve_task(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            return task_response

        async def evaluate_instance(
            *_args: Any, on_eval_resume_state: Any, child_egress: dict[str, ChildEgress], **_kwargs: Any
        ) -> Never:
            sent["evaluate"] = child_egress["judge"]
            await on_eval_resume_state({"job_id": "job-1"})
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        async def resume_evaluation(
            *_args: Any, child_egress: dict[str, ChildEgress], **_kwargs: Any
        ) -> dict[str, Any]:
            sent["resume"] = child_egress["judge"]
            assert len(keys := granted_keys()) == 1 and keys[0].endswith("-child-judge")
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(
            utils_module, "EGRESS_PROXY", EgressProxyEndpoint(("proxy.test",), 3128, ("192.0.2.1/32",), "ca")
        )
        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", retrieve_task)
        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", evaluate_instance)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", resume_evaluation, raising=False)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": {"status": "success", "score": 1.0}}
        assert sent["resume"].proxy_url != sent["evaluate"].proxy_url
        assert granted_keys() == []

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_sandbox_created_chunk_saves_one_row_even_when_repeated(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_evaluate_instance(*_args: Any, on_sandbox_created: Any, **_kwargs: Any) -> dict[str, Any]:
            created = SandboxCreatedData(provider="daytona", sandbox_id="verifier-1")
            on_sandbox_created(created)
            on_sandbox_created(created)
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": {"status": "success", "score": 1.0}}
        rows = control_postgres_session.exec(
            select(SandboxRecord).where(col(SandboxRecord.sandbox_id) == "verifier-1")
        ).all()
        assert [(row.provider, row.benchmark_id) for row in rows] == [("daytona", benchmark_id)]

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_announced_sandbox_is_last_seen_when_its_evaluate_stream_ends(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        announced_at = datetime(2026, 11, 11, 12, tzinfo=UTC)
        stream_end = announced_at + timedelta(minutes=14)
        clock = FixedClock.at(announced_at, monkeypatch)

        async def _mock_evaluate_instance(*_args: Any, on_sandbox_created: Any, **_kwargs: Any) -> dict[str, Any]:
            on_sandbox_created(SandboxCreatedData(provider="daytona", sandbox_id="verifier-short"))
            clock.moment = stream_end
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)

        await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        control_postgres_session.expire_all()
        last_seen_at = control_postgres_session.exec(
            select(SandboxRecord.last_seen_at).where(col(SandboxRecord.sandbox_id) == "verifier-short")
        ).one()
        assert last_seen_at == stream_end

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_cancelled_attempt_still_saves_every_pending_announced_sandbox(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        write_started = threading.Event()
        release_write = threading.Event()
        record_sandbox = control.record_sandbox

        async def blocked_write(*args: Any) -> None:
            write_started.set()
            await asyncio.to_thread(release_write.wait, 5)
            await record_sandbox(*args)

        async def _mock_evaluate_instance(*_args: Any, on_sandbox_created: Any, **_kwargs: Any) -> dict[str, Any]:
            on_sandbox_created(SandboxCreatedData(provider="daytona", sandbox_id="verifier-running"))
            on_sandbox_created(SandboxCreatedData(provider="daytona", sandbox_id="verifier-queued"))
            await asyncio.sleep(30)
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)
        monkeypatch.setattr(control, "record_sandbox", blocked_write)

        attempt = asyncio.create_task(
            run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)
        )
        await asyncio.to_thread(write_started.wait, 5)
        for _ in range(3):
            attempt.cancel()
            await asyncio.sleep(0.05)
        release_write.set()
        with pytest.raises(asyncio.CancelledError):
            await attempt

        rows = control_postgres_session.exec(
            select(SandboxRecord).where(col(SandboxRecord.sandbox_id).in_(["verifier-running", "verifier-queued"]))
        ).all()
        assert sorted(row.sandbox_id for row in rows) == ["verifier-queued", "verifier-running"]

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_resumed_evaluation_saves_the_sandboxes_it_creates(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        saved_state = {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}

        async def _mock_evaluate_instance(
            *_args: Any, on_eval_resume_state: Any, on_sandbox_created: Any, **_kwargs: Any
        ) -> dict[str, Any]:
            on_sandbox_created(SandboxCreatedData(provider="daytona", sandbox_id="verifier-before"))
            await on_eval_resume_state(saved_state)
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        async def _mock_resume_evaluation(*_args: Any, on_sandbox_created: Any, **_kwargs: Any) -> dict[str, Any]:
            on_sandbox_created(SandboxCreatedData(provider="daytona", sandbox_id="verifier-after"))
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        rows = control_postgres_session.exec(
            select(SandboxRecord).where(col(SandboxRecord.sandbox_id).in_(["verifier-before", "verifier-after"]))
        ).all()
        assert sorted(row.sandbox_id for row in rows) == ["verifier-after", "verifier-before"]
        assert all(row.benchmark_id == benchmark_id for row in rows)

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_stream_recovery_preserves_sandbox_metadata(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        saved_state = {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}

        async def _mock_run_agent(
            *_args: Any, deadline_controller: Any, on_external_service_finalized: Any, **_kwargs: Any
        ) -> tuple[AgentCausedExitReason, float]:
            await finalize_agent_generation(
                deadline_controller=deadline_controller, on_external_service_finalized=on_external_service_finalized
            )
            return AgentCausedExitReason.TIMEOUT, 12.5

        async def _mock_evaluate_instance(*_args: Any, on_eval_resume_state: Any, **_kwargs: Any) -> dict[str, Any]:
            await on_eval_resume_state(saved_state)
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        async def _mock_resume_evaluation(
            *_args: Any, eval_resume_state: dict[str, Any], **_kwargs: Any
        ) -> dict[str, Any]:
            assert eval_resume_state == saved_state
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(utils_module, "run_agent", _mock_run_agent)
        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": {"status": "success", "score": 1.0}}
        evaluation = control_postgres_session.exec(
            select(EvaluationResult).where(EvaluationResult.task == task_row.id)
        ).one()
        assert evaluation.instance_id == "mock-sandbox-id"
        assert evaluation.agent_caused_exit_reason == AgentCausedExitReason.TIMEOUT
        control_postgres_session.refresh(task_row)
        breakdown = control_postgres_session.get(TaskBreakdown, task_row.task_breakdown)
        assert breakdown is not None
        assert breakdown.evaluation_run_duration is not None
        assert breakdown.evaluation_run_duration > 0
        assert breakdown.sandbox_run_duration is not None
        assert breakdown.sandbox_run_duration > 0

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_durable_resume_without_breakdown_can_recover(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        saved_state = {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}
        task_row.status = TaskStatus.EVALUATING
        task_row.eval_resume_state = saved_state
        control_postgres_session.commit()
        resume_calls = 0

        async def _mock_resume_evaluation(
            *_args: Any, eval_resume_state: dict[str, Any], **_kwargs: Any
        ) -> dict[str, Any]:
            nonlocal resume_calls
            resume_calls += 1
            assert eval_resume_state == saved_state
            if resume_calls == 1:
                raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": {"status": "success", "score": 1.0}}
        assert resume_calls == 2
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.FINISHED
        assert task_row.task_breakdown is None
        assert control_postgres_session.exec(select(EvaluationResult).where(EvaluationResult.task == task_row.id)).one()
        rows = control_postgres_session.exec(select(ErrorResult).where(ErrorResult.task == task_row.id)).all()
        assert [row.retry_scheduled for row in rows] == [True]

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_stream_close_without_saved_state_produces_stream_error(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_evaluate_instance(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_message = self._latest_task_error(control_postgres_session, task_row)
        assert "Benchmark service WebSocket stream failed" in error_message
        assert "keepalive timeout" in error_message

    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize(
        ("resume_error", "expected_message", "expected_transient"),
        [
            pytest.param(
                BenchmarkServiceError("resume endpoint unavailable"),
                "resume failed: BenchmarkServiceError: resume endpoint unavailable",
                None,
                id="service-error",
            ),
            pytest.param(
                socket.gaierror(socket.EAI_NONAME, "Name or service not known"),
                "WebSocket DNS resolution failed during resume",
                True,
                id="dns",
            ),
        ],
    )
    async def test_stream_resume_failure_produces_terminal_error(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        resume_error: Exception,
        expected_message: str,
        expected_transient: bool | None,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        saved_state = {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}

        async def _mock_evaluate_instance(*_args: Any, on_eval_resume_state: Any, **_kwargs: Any) -> dict[str, Any]:
            await on_eval_resume_state(saved_state)
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        async def _mock_resume_evaluation(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            raise resume_error

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error = self._latest_task_error_result(control_postgres_session, task_row)
        assert "resuming evaluation from durable benchmark state" in error.error_message
        assert expected_message in error.error_message
        assert error.transient is expected_transient

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_stream_resume_stops_when_task_is_stopped_during_retry(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        saved_state = {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}

        async def _mock_evaluate_instance(*_args: Any, on_eval_resume_state: Any, **_kwargs: Any) -> dict[str, Any]:
            await on_eval_resume_state(saved_state)
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        async def _mock_resume_evaluation(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            with Session(bind=control_postgres_session.bind) as session:
                stopped_task = session.get(Task, task_row.id)
                assert stopped_task is not None
                stopped_task.status = TaskStatus.STOPPED
                session.commit()
            raise BenchmarkServiceError("resume endpoint unavailable")

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.STOPPED
        rows = control_postgres_session.exec(select(ErrorResult).where(ErrorResult.task == task_row.id)).all()
        assert [row.retry_scheduled for row in rows] == [True]

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_stream_recovery_is_abandoned_if_task_stops_during_error_handling(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        saved_state = {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}
        original_exception_message = utils_module._exception_message

        async def _mock_evaluate_instance(*_args: Any, on_eval_resume_state: Any, **_kwargs: Any) -> dict[str, Any]:
            await on_eval_resume_state(saved_state)
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        def _stop_task_before_recovery(error: BaseException) -> str:
            with Session(bind=control_postgres_session.bind) as session:
                stopped_task = session.get(Task, task_row.id)
                assert stopped_task is not None
                stopped_task.status = TaskStatus.STOPPED
                session.commit()
            control.invalidate(task_row.id)
            return original_exception_message(error)

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)
        monkeypatch.setattr(utils_module, "_exception_message", _stop_task_before_recovery)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.STOPPED
        assert not control_postgres_session.exec(select(ErrorResult).where(ErrorResult.task == task_row.id)).first()

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_stream_recovery_does_not_finish_a_stale_task(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        saved_state = {"artifact_prefix": "s3://bucket/run", "job_id": "job-1"}

        async def _mock_evaluate_instance(*_args: Any, on_eval_resume_state: Any, **_kwargs: Any) -> dict[str, Any]:
            await on_eval_resume_state(saved_state)
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        async def _mock_resume_evaluation(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            with Session(bind=control_postgres_session.bind) as session:
                stopped_task = session.get(Task, task_row.id)
                assert stopped_task is not None
                stopped_task.status = TaskStatus.STOPPED
                session.commit()
            return {"status": "success", "score": 1.0}

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)
        monkeypatch.setattr(BenchmarkServiceClient, "resume_evaluation", _mock_resume_evaluation, raising=False)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.STOPPED

    @pytest.mark.parametrize("failure", ["dns", "raw", "stream"])
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_preconnection_failure_ignores_stopped_task(
        self,
        failure: str,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_retrieve_task(*_args: Any, **_kwargs: Any) -> Never:
            with Session(bind=control_postgres_session.bind) as session:
                stopped_task = session.get(Task, task_row.id)
                assert stopped_task is not None
                stopped_task.status = TaskStatus.STOPPED
                session.commit()
            control.invalidate(task_row.id)
            if failure == "dns":
                raise socket.gaierror(-2, "Name or service not known")
            if failure == "raw":
                raise ConnectionClosedError(None, None)
            raise BenchmarkServiceStreamClosedError(close_code=1011, close_reason="keepalive timeout", idle_s=30.0)

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", _mock_retrieve_task)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.STOPPED

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_dns_failure_is_reported_as_preconnection_error(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_evaluate_instance(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            raise socket.gaierror(-2, "Name or service not known")

        monkeypatch.setattr(BenchmarkServiceClient, "evaluate_instance", _mock_evaluate_instance)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_message = self._latest_task_error(control_postgres_session, task_row)
        assert "WebSocket connection failed during DNS resolution" in error_message
        assert "Name or service not known" in error_message

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_retrieve_task_dns_failure_is_not_reported_as_websocket_error(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_retrieve_task(*_args: Any, **_kwargs: Any) -> Never:
            raise socket.gaierror(-2, "unrelated DNS failure")

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", _mock_retrieve_task)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_result = self._latest_task_error_result(control_postgres_session, task_row)
        assert "unrelated DNS failure" in error_result.error_message
        assert "WebSocket" not in error_result.error_message
        assert error_result.producer == "tracker"
        assert error_result.operation == "process_task"
        assert error_result.category == FailureCategory.UNKNOWN

    @pytest.mark.description("VALKYRIE-5D: ValidationError from retrieve_task is caught with field names.")
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_validation_error_produces_human_readable_message(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_retrieve_task_invalid(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            return RetrieveTaskResponse.model_validate(
                {"source": {"type": "image"}, "resources": {"vcpu_gb": 4, "memory": 4, "disk": 10}}
            )

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", _mock_retrieve_task_invalid)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}

        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_message = self._latest_task_error(control_postgres_session, task_row)
        assert "Missing or invalid fields" in error_message
        assert "source.image.image" in error_message
        assert "resources.vcpu" in error_message
        assert "ValidationError:" in error_message
        assert "(missing)" in error_message

    @pytest.mark.description("A malformed task response must not copy its rejected values into the stored task error.")
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_validation_error_keeps_rejected_inputs_out_of_task_error(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_retrieve_task_invalid(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            return RetrieveTaskResponse.model_validate({"detail": "SYNTHETIC_SECRET"})

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", _mock_retrieve_task_invalid)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}
        control_postgres_session.refresh(task_row)
        error_message = self._latest_task_error(control_postgres_session, task_row)
        assert "Missing or invalid fields" in error_message
        assert "SYNTHETIC_SECRET" not in error_message

    @pytest.mark.description("VALKYRIE-5A: InvalidStatus from WebSocket rejection is caught with HTTP status.")
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_invalid_status_produces_human_readable_message(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_setup_task(*_args: Any, **_kwargs: Any) -> Never:
            raise InvalidStatus(Response(404, "Not Found", Headers())) from ConnectionError(
                "controlled handshake failure"
            )

        monkeypatch.setattr(BenchmarkServiceClient, "setup_task", _mock_setup_task)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}

        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_message = self._latest_task_error(control_postgres_session, task_row)
        assert "rejected the WebSocket connection" in error_message
        assert "InvalidStatus: server rejected WebSocket connection: HTTP 404" in error_message
        assert "caused by ConnectionError: controlled handshake failure" in error_message
        assert "404" in error_message

    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.description("A task with a missing required output records a terminal agent failure.")
    async def test_missing_required_output_persists_agent_failure(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        contract.output_artifacts = ["artifacts/missing.json"]
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        expected_error = "OutputArtifactError: Output artifact error: Required output artifact missing: /tmp/valkyrie/artifacts/missing.json"
        expected_log = f"[ERROR] {expected_error}"
        logged_messages: list[str] = []
        expected_log_written = asyncio.Event()
        event_loop = asyncio.get_running_loop()

        async def _agent_command(*_args: Any, **_kwargs: Any) -> AsyncIterator[str]:
            yield "agent output"

        @asynccontextmanager
        async def _mock_create_sandbox(*_args: Any, **_kwargs: Any) -> AsyncIterator[AsyncMock]:
            sandbox = AsyncMock()
            sandbox.id = "mock-sandbox-id"
            sandbox.name = "mock-sandbox-name"
            sandbox.command = _agent_command
            yield sandbox

        async def _mock_install_agent_dependencies(*_args: Any, **_kwargs: Any) -> None:
            return None

        async def _mock_exec(_sandbox: Any, command: str) -> ExecResult:
            if command in ("mkdir -p /testbed", "mkdir -p /tmp/.valkyrie"):
                return ExecResult(exit_code=0, output="")
            if command == "test -f /tmp/valkyrie/artifacts/missing.json":
                return ExecResult(exit_code=1, output="")
            if command == "LC_ALL=C stat -Lc%F /tmp/valkyrie/artifacts/missing.json 2>&1":
                return ExecResult(exit_code=1, output="stat: cannot statx: No such file or directory")
            raise AssertionError(f"unexpected command: {command}")

        def _mock_write_benchmark_log_event(_self: Any, _stream_key: str, lines: list[TaskLogLine]) -> None:
            message = "\n".join(line.message for line in lines)
            logged_messages.append(message)
            if expected_log in message:
                event_loop.call_soon_threadsafe(expected_log_written.set)

        monkeypatch.setattr(utils_module, "run_agent", sandbox_module.run_agent)
        monkeypatch.setattr(utils_module, "create_sandbox", _mock_create_sandbox)
        monkeypatch.setattr(sandbox_module, "install_agent_dependencies", _mock_install_agent_dependencies)
        monkeypatch.setattr(sandbox_module, "_exec", _mock_exec)
        monkeypatch.setattr(CloudWatchBenchmarkLogSink, "write", _mock_write_benchmark_log_event)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)
        await asyncio.wait_for(expected_log_written.wait(), timeout=10)

        assert result == {"task_0": None}

        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_result = self._latest_task_error_result(control_postgres_session, task_row)
        assert error_result.error_message == expected_error
        assert error_result.producer == "output_artifact"
        assert error_result.operation == "upload_output_artifacts"
        assert error_result.error_type == "OutputArtifactError"
        assert error_result.cause_code is None
        assert error_result.category == FailureCategory.AGENT
        assert error_result.retry_scheduled is False
        assert error_result.failed_attempt_number == 1
        assert any(expected_log in message for message in logged_messages)

    @pytest.mark.description(
        (
            "VALKYRIE-59: BenchmarkServiceError from setup_task is caught and stored.\n"
            "\n"
            "The service rejects the request (404), so the error is terminal on the first attempt. A setup\n"
            "error that does not say whether it is transient gets a fresh sandbox first\n"
            "(test_task_execution_retry.py)."
        )
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_benchmark_service_error_produces_human_readable_message(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _mock_setup_task(*_args: Any, **_kwargs: Any) -> Never:
            raise BenchmarkServiceError(
                "Task programbench-0042 not found in dataset programbench/test",
                status_code=404,
            )

        monkeypatch.setattr(BenchmarkServiceClient, "setup_task", _mock_setup_task)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}

        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        error_message = self._latest_task_error(control_postgres_session, task_row)
        assert "Task programbench-0042 not found in dataset programbench/test" in error_message

    @pytest.mark.description(
        "An error the agent writes to $VALKYRIE_ERROR_PATH is what operators read back for the task."
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize(
        ("secret_source", "failure_phase"),
        [
            ("none", "run"),
            ("contract", "run"),
            ("provider", "run"),
            ("provider", "install"),
            ("provider_and_contract", "run"),
            ("provider_and_contract", "install"),
            ("contract", "install"),
            ("gateway", "run"),
            ("gateway", "install"),
            ("gateway_without_model", "run"),
        ],
    )
    async def test_agent_reported_error_reaches_task_api(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        task_api_client: TestClient,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        secret_source: str,
        failure_phase: str,
        caplog: pytest.LogCaptureFixture,
        tmp_path: Path,
    ) -> None:
        if secret_source in {"contract", "gateway", "gateway_without_model", "provider_and_contract"}:
            secrets = {"OPENAI_API_KEY": "test-key-reference"}
            if secret_source in {"gateway", "gateway_without_model"}:
                secrets = {
                    "MODEL_GATEWAY_API_KEY": "gateway-key-reference",
                    "MODEL_GATEWAY_URL": "gateway-url-reference",
                }
            contract = contract.model_copy(update={"secrets": secrets})
            original_get = runtime_services.secrets.get

            async def read_secret(name: str) -> SecretValue:
                values = {
                    "test-key-reference": "fake-sensitive-value",
                    "gateway-key-reference": "fake-sensitive-value"
                    if secret_source == "gateway_without_model"
                    else "fake-static-value",
                    "gateway-url-reference": "https://gateway.test",
                }
                if name in values:
                    return values[name]

                return await original_get(name)

            monkeypatch.setattr(runtime_services.secrets, "get", read_secret)
        if secret_source == "gateway_without_model":
            contract = contract.model_copy(update={"model": None, "inference_settings_attested": False})
            monkeypatch.setattr(gateway_tokens, "PASSKEY_ORGS", frozenset({"default"}))
        if secret_source == "gateway":
            contract = contract.model_copy(update={"model": "openai/gpt-4o", "inference_settings_attested": True})

            def gateway_response(request: httpx.Request) -> httpx.Response:
                if request.url.path == "/registry":
                    return httpx.Response(503)
                if request.url.path == "/service-auth":
                    return httpx.Response(
                        200,
                        json={
                            "token": "fake-sensitive-value",
                            "lease_id": "test-lease",
                            "expires_at": 1_800_000_000,
                        },
                    )
                assert request.url.path == "/service-auth/revoke"
                return httpx.Response(200)

            gateway_client = httpx.AsyncClient(transport=httpx.MockTransport(gateway_response))
            monkeypatch.setattr(tenant, "_http_client", lambda _url: gateway_client)
        if secret_source in {"provider", "provider_and_contract"}:
            task_data = make_retrieve_task_response().model_copy(
                update={"sandbox_secrets": {"PROVIDER_TOKEN": "provider-key-reference"}}
            )
            monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", AsyncMock(return_value=task_data))
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        error_files: dict[str, str] = {}
        error_reads: list[str] = []
        logged_messages: list[str] = []

        def record_error(path: str) -> None:
            error_files[path] = (
                "AgentError: model returned no patch\n"
                if secret_source == "none"
                else "AgentError: rejected fake-sensitive-value\n"
            )

        async def _command(
            command: str, *, env_vars: dict[str, str] | None = None, **_kwargs: Any
        ) -> AsyncIterator[str]:
            if env_vars is not None:
                record_error(env_vars["VALKYRIE_ERROR_PATH"])
            else:
                match = re.search(r"export VALKYRIE_ERROR_PATH=([^;\s]+)", command)
                assert match is not None
                record_error(match.group(1))
            yield "raw model output\n"
            raise ProviderSandboxCommandError(1)

        async def _exec(command: str, *, cwd: str | None = None, timeout: float | None = None) -> ExecResult:
            if command.startswith("python3 "):
                error_reads.append(command)
                argv = shlex.split(command)
                assert argv[-1] == "PROVIDER_TOKEN"
                assert "fake-sensitive-value" not in command
                environment = {"PROVIDER_TOKEN": "fake-sensitive-value"}
                if secret_source == "provider_and_contract":
                    assert "OPENAI_API_KEY" in argv[7:]
                    environment = {"PROVIDER_TOKEN": "fake-sensitive", "OPENAI_API_KEY": "fake-sensitive-value"}
                report_path = tmp_path / "provider-error.txt"
                report_path.write_text(error_files[argv[5]])
                argv[5] = str(report_path)
                process = await asyncio.create_subprocess_exec(
                    sys.executable,
                    *argv[1:],
                    cwd=cwd,
                    env=environment,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, stderr = await asyncio.wait_for(process.communicate(), timeout)
                assert stderr == b""
                assert b"fake-sensitive-value" not in stdout
                return ExecResult(exit_code=process.returncode or 0, output=stdout.decode())
            if command.startswith("head -c "):
                error_reads.append(command)
                path = command.rsplit(" ", 1)[1]
                return (
                    ExecResult(exit_code=0, output=error_files[path])
                    if path in error_files
                    else ExecResult(exit_code=1)
                )
            if command.startswith("rm -f "):
                for path in command.split()[2:]:
                    error_files.pop(path, None)
            return ExecResult(exit_code=0)

        @asynccontextmanager
        async def _mock_create_sandbox(*_args: Any, **_kwargs: Any) -> AsyncGenerator[Mock]:
            if secret_source == "gateway":
                assert _kwargs["env_vars"]["MODEL_GATEWAY_API_KEY"] == "fake-sensitive-value"
            if secret_source == "gateway_without_model":
                assert not any(name.startswith("MODEL_GATEWAY_") for name in _kwargs["env_vars"])
            sandbox = Mock()
            sandbox.id = "mock-sandbox-id"
            sandbox.name = "mock-sandbox"
            sandbox.command = _command
            sandbox.exec = _exec
            yield sandbox

        monkeypatch.setattr(utils_module, "create_sandbox", _mock_create_sandbox)
        monkeypatch.setattr(utils_module, "run_agent", sandbox_module.run_agent)
        if failure_phase == "install":
            monkeypatch.setattr(utils_module, "install_agent_dependencies", sandbox_module.install_agent_dependencies)
            install_with_retries = getattr(sandbox_module, "_install_agent_dependencies_with_retries")
            monkeypatch.setattr(install_with_retries.retry, "sleep", AsyncMock())
            monkeypatch.setattr(utils_module, "_SANDBOX_RETRY_DELAY_SECONDS", 0)

        def capture_log(_self: Any, _stream_key: str, lines: list[TaskLogLine]) -> None:
            message = "\n".join(line.message for line in lines)
            logged_messages.append(message)

        monkeypatch.setattr(CloudWatchBenchmarkLogSink, "write", capture_log)
        events: list[Any] = []
        with sentry_sdk.init(
            dsn="https://public@example.com/1",
            transport=events.append,
            default_integrations=False,
        ):
            utils_module.logger.addHandler(caplog.handler)
            try:
                result = await run_process_task(
                    start_benchmark_request, task_row, benchmark_id, runtime_services, control
                )
            finally:
                utils_module.logger.removeHandler(caplog.handler)

        assert result == {"task_0": None}

        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR

        error_results = control_postgres_session.exec(
            select(ErrorResult)
            .where(ErrorResult.task == task_row.id)
            .where(ErrorResult.org_id == task_row.org_id)
            .order_by(desc(ErrorResult.created_at))
        ).all()
        assert error_results
        assert all("fake-sensitive-value" not in error.error_message for error in error_results)

        error_result = error_results[0]
        subject = "Agent command" if failure_phase == "run" else f"Dependency installation for contract {contract.name}"
        expected_error = f"AgentRunFailedError: Sandbox error: {subject} failed with exit code 1"
        if secret_source == "none":
            expected_error += ": AgentError: model returned no patch"
        elif secret_source in {"contract", "gateway", "gateway_without_model", "provider", "provider_and_contract"}:
            expected_error += ": AgentError: rejected [REDACTED]"

        assert error_result.error_message == expected_error
        assert error_result.error_type == "AgentRunFailedError"
        assert error_result.category == FailureCategory.AGENT
        assert error_files == {}

        api_response = task_api_client.get(f"/benchmarks/{benchmark_id}/tasks/{task_row.task_id}")
        assert api_response.status_code == 200

        body = api_response.json()
        assert body["failure_category"] == "agent"
        assert body["error_message"] == error_result.error_message
        assert "raw model output" not in body["error_message"]
        assert error_reads
        assert "fake-sensitive-value" not in json.dumps(body)
        assert any(expected_error in message for message in logged_messages)
        assert "fake-sensitive-value" not in "\n".join(logged_messages)

        assert not [event for event in events if event.get("exception")]
        assert "fake-sensitive-value" not in json.dumps(events)

        record = next(record for record in caplog.records if record.getMessage() == "Task execution failed")
        assert "fake-sensitive-value" not in JsonFormatter().format(record)

        task_list = task_api_client.get(f"/benchmarks/{benchmark_id}/tasks")
        results = task_api_client.get("/retrieve-results", params={"benchmark_id": str(benchmark_id)})
        assert task_list.status_code == results.status_code == 200
        assert task_list.json()["tasks"][0]["error_message"] == expected_error
        assert results.json()["task_errors"] == {task_row.task_id: expected_error}
        (tmp_path / "original-error.json").write_text(
            json.dumps({"task": body, "tasks": task_list.json(), "results": results.json()}, indent=2)
        )

    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize(
        ("code", "public_detail"),
        [
            (
                "AccessDeniedException",
                "Valkyrie can't read secret 'tenant-secret': it isn't set for your organization or access to it was denied. "
                "If it isn't set, run `valkyrie secret set tenant-secret`. "
                "Otherwise this is a Valkyrie problem and has been reported.",
            ),
            (
                "ResourceNotFoundException",
                "Secret 'tenant-secret' is not set for your organization. Run `valkyrie secret set tenant-secret`.",
            ),
            (
                "DecryptionFailure",
                "Valkyrie can't decrypt secret 'tenant-secret': decryption failed. "
                "This is a Valkyrie problem, not your configuration, and has been reported.",
            ),
        ],
    )
    @pytest.mark.description("Secret task errors preserve safe details and report only Valkyrie faults to Sentry.")
    @pytest.mark.parametrize("secret_location", ["contract", "verifier"])
    async def test_secret_lookup_sanitizes_task_views_but_preserves_diagnostic_traceback(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        task_api_client: TestClient,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        caplog: pytest.LogCaptureFixture,
        code: str,
        public_detail: str,
        secret_location: str,
        tmp_path: Path,
    ) -> None:
        if secret_location == "contract":
            contract = contract.model_copy(update={"secrets": {"TOKEN": "tenant-secret"}})
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        provider_role = "arn:aws:sts::999999999999:assumed-role/tracker-runtime/task-session"
        provider_secret = "arn:aws:secretsmanager:us-east-1:999999999999:secret:tenant-secret"
        provider_error = ClientError(
            {
                "Error": {
                    "Code": code,
                    "Message": (f"User {provider_role} cannot call secretsmanager:GetSecretValue on {provider_secret}"),
                },
                "ResponseMetadata": {
                    "RequestId": "provider-request-id",
                    "HostId": "provider-host-id",
                    "HTTPStatusCode": 400,
                    "HTTPHeaders": {},
                    "RetryAttempts": 0,
                },
            },
            "GetSecretValue",
        )

        class FailingSecretsClient:
            async def get_secret_value(self, *, SecretId: str) -> dict[str, Any]:
                assert SecretId == "tenant-secret"
                raise provider_error

        class FailingSecretsProvider:
            region = "us-east-1"

            @asynccontextmanager
            async def secretsmanager_async_client(self) -> AsyncGenerator[FailingSecretsClient]:
                yield FailingSecretsClient()

        failing_store = SecretsManagerStore(cast(AWSClientProvider, FailingSecretsProvider()))
        dataset_service = None
        if secret_location == "verifier":
            task_dir = tmp_path / "task_0"
            task_dir.mkdir()
            (task_dir / "task.toml").write_text(
                '[environment]\ndocker_image = "ubuntu:24.04"\n'
                '[verifier]\nenv = { LANGCRAFT_API_KEY = "${tenant-secret}" }\n'
            )
            (task_dir / "instruction.md").write_text("Do the task.")
            (task_dir / "tests").mkdir()
            (task_dir / "tests" / "test.sh").write_text("exit 0\n")
            dataset_service = DatasetTaskService(
                LocalFolderSource(tmp_path), secret_reader(runtime_services.secrets, lambda name: [name])
            )
        original_get = runtime_services.secrets.get

        async def read_secret(name: str) -> SecretValue:
            if name != "tenant-secret":
                return await original_get(name)
            return await _GET_SECRET(failing_store, name)

        monkeypatch.setattr(runtime_services.secrets, "get", read_secret)
        task_log_messages: list[str] = []

        def capture_log(_self: Any, _stream_key: str, lines: list[TaskLogLine]) -> None:
            task_log_messages.extend(line.message for line in lines)

        monkeypatch.setattr(CloudWatchBenchmarkLogSink, "write", capture_log)
        events: list[Any] = []
        with sentry_sdk.init(
            dsn="https://public@example.com/1",
            transport=events.append,
            default_integrations=False,
            include_local_variables=False,
        ):
            utils_module.logger.addHandler(caplog.handler)
            try:
                result = await run_process_task(
                    start_benchmark_request,
                    task_row,
                    benchmark_id,
                    runtime_services,
                    control,
                    service=dataset_service,
                )
            finally:
                utils_module.logger.removeHandler(caplog.handler)

        assert result == {"task_0": None}
        error_types = {
            "AccessDeniedException": "SecretAccessDeniedError",
            "DecryptionFailure": "SecretDecryptionError",
            "ResourceNotFoundException": "SecretNotFoundError",
        }
        error_type = error_types[code]
        if secret_location == "verifier":
            if code != "DecryptionFailure":
                public_detail = (
                    "Secret reference 'tenant-secret' could not be resolved. Checked names: tenant-secret. "
                    f"{public_detail}"
                )
            public_detail = f"Task 'task_0' [verifier].env sets LANGCRAFT_API_KEY: {public_detail}"
        expected = f"{error_type}: Secret error: {public_detail}"
        error_result = self._latest_task_error_result(control_postgres_session, task_row)
        assert error_result.error_message == expected
        platform_fault = code != "ResourceNotFoundException"
        assert error_result.category == (FailureCategory.INFRASTRUCTURE if platform_fault else FailureCategory.UNKNOWN)
        assert (
            error_result.cause_code
            == {
                "AccessDeniedException": "secret_access_denied",
                "DecryptionFailure": "secret_decryption_failed",
                "ResourceNotFoundException": "secret_not_found",
            }[code]
        )

        client = task_api_client
        task_response = client.get(f"/benchmarks/{benchmark_id}/tasks/{task_row.task_id}")
        task_list = client.get(f"/benchmarks/{benchmark_id}/tasks")
        results = client.get("/retrieve-results", params={"benchmark_id": str(benchmark_id)})
        assert task_response.status_code == task_list.status_code == results.status_code == 200
        assert task_response.json()["error_message"] == expected
        assert task_list.json()["tasks"][0]["error_message"] == expected
        assert results.json()["task_errors"] == {task_row.task_id: expected}

        public_output = json.dumps(
            {
                "task": task_response.json(),
                "tasks": task_list.json(),
                "results": results.json(),
                "task_logs": task_log_messages,
            }
        )
        assert provider_role not in public_output
        assert provider_secret not in public_output

        exception_events = [event for event in events if "exception" in event]
        if platform_fault:
            assert exception_events
            exceptions = exception_events[0]["exception"]["values"]
            assert exceptions[0]["type"] == "ClientError"
            assert exceptions[0]["value"] == str(provider_error)
            assert exceptions[-1]["type"] == error_type
        else:
            assert not exception_events
        record = next(record for record in caplog.records if record.getMessage() == "Task execution failed")
        structured = json.loads(JsonFormatter().format(record))
        assert provider_role in structured["exc_info"]
        assert provider_secret in structured["exc_info"]
        assert "Traceback (most recent call last)" in structured["exc_info"]

    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.parametrize("explicit_cause", [True, False])
    async def test_wrapped_failure_preserves_diagnostic_traceback(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        task_api_client: TestClient,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
        caplog: pytest.LogCaptureFixture,
        explicit_cause: bool,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )

        async def _failing_retrieve_task(*_args: Any, **_kwargs: Any) -> Never:
            try:
                raise ValueError("task input missing")
            except ValueError as cause:
                if explicit_cause:
                    raise RuntimeError("retrieve failed") from cause
                raise RuntimeError("retrieve failed")

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", _failing_retrieve_task)
        events: list[Any] = []
        with sentry_sdk.init(
            dsn="https://public@example.com/1",
            transport=events.append,
            default_integrations=False,
            include_local_variables=False,
        ):
            utils_module.logger.addHandler(caplog.handler)
            try:
                result = await run_process_task(
                    start_benchmark_request, task_row, benchmark_id, runtime_services, control
                )
            finally:
                utils_module.logger.removeHandler(caplog.handler)

        assert result == {"task_0": None}
        relationship = "caused by" if explicit_cause else "during handling of"
        expected = f"RuntimeError: retrieve failed ({relationship} ValueError: task input missing)"
        assert self._latest_task_error(control_postgres_session, task_row) == expected
        response = task_api_client.get(f"/benchmarks/{benchmark_id}/tasks/{task_row.task_id}")
        assert response.status_code == 200
        assert response.json()["error_message"] == expected

        event = next(event for event in events if "exception" in event)
        exceptions = event["exception"]["values"]
        assert [(exc["type"], exc["value"]) for exc in exceptions] == [
            ("ValueError", "task input missing"),
            ("RuntimeError", "retrieve failed"),
        ]
        for exc in exceptions:
            assert any(frame["function"] == "_failing_retrieve_task" for frame in exc["stacktrace"]["frames"])
        record = next(record for record in caplog.records if record.getMessage() == "Task execution failed")
        structured = json.loads(JsonFormatter().format(record))
        assert "ValueError: task input missing" in structured["exc_info"]
        assert "RuntimeError: retrieve failed" in structured["exc_info"]
        assert "_failing_retrieve_task" in structured["exc_info"]
        assert "Traceback (most recent call last)" in structured["exc_info"]

    @pytest.mark.description(
        (
            "Network exceptions with empty strings must still produce visible task errors.\n"
            "\n"
            "Test cases:\n"
            "- Empty-string httpx.ConnectTimeout stores its exception type in the DB.\n"
            "- The task log path receives the same visible exception type."
        )
    )
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_empty_network_error_stores_visible_message(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        runtime_services: RuntimeServices,
    ) -> None:
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        logged_messages: list[str] = []

        async def _mock_retrieve_task_timeout(*_args: Any, **_kwargs: Any) -> RetrieveTaskResponse:
            raise httpx.ConnectTimeout("")

        def _mock_write_benchmark_log_event(_self: Any, _stream_key: str, lines: list[TaskLogLine]) -> None:
            message = "\n".join(line.message for line in lines)
            logged_messages.append(message)

        monkeypatch.setattr(BenchmarkServiceClient, "retrieve_task", _mock_retrieve_task_timeout)
        monkeypatch.setattr(CloudWatchBenchmarkLogSink, "write", _mock_write_benchmark_log_event)

        result = await run_process_task(start_benchmark_request, task_row, benchmark_id, runtime_services, control)

        assert result == {"task_0": None}

        control_postgres_session.refresh(task_row)
        assert task_row.status == TaskStatus.ERROR
        assert self._latest_task_error(control_postgres_session, task_row) == "ConnectTimeout"
        assert any("[ERROR] ConnectTimeout" in message for message in logged_messages)

    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_process_benchmark_blocks_external_internal_custom_destination(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        start_benchmark_request, _task_row, benchmark_id, control = create_task_environment(
            contract,
            control_postgres_session,
            bound_controls,
        )
        start_benchmark_request = start_benchmark_request.model_copy(
            update={"custom_benchmark_service": "http://service.internal:8001"}
        )
        monkeypatch.setattr(run_orchestration_module, "AUTH_REQUIRED", True)
        monkeypatch.setattr(
            "tracker.runtime.services.RuntimeServices.get_sandbox_provider_config",
            AsyncMock(side_effect=AssertionError("sandbox config resolved before destination validation")),
        )

        await process_benchmark(
            execution_context_json=_context(start_benchmark_request, benchmark_id, ["task_0"]),
            executor_dispatch_id=str(control.ref.dispatch_id),
            run_control=RunControl(control.client, control.ref),
            task_control=control,
            queue_control=QueueControl(control.client, control.ref),
        )

        with Session(bind=control_postgres_session.bind) as session:
            benchmark_row = fetch_benchmark_row(benchmark_id, session, TEST_ORG)
            assert benchmark_row.status == BenchmarkStatus.ERROR
            assert benchmark_row.error_message is not None
            assert "Custom benchmark destination is not allowed" in benchmark_row.error_message

    @pytest.mark.description("VALKYRIE-1Z: BenchmarkServiceError from final_score is caught at the benchmark level.")
    @pytest.mark.usefixtures("process_benchmark_env")
    async def test_benchmark_service_error_in_process_benchmark(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        start_benchmark_request, _task_row, benchmark_id, control = create_task_environment(
            contract,
            control_postgres_session,
            bound_controls,
        )

        html_error = (
            "Final score failed with status code 404, response: <!DOCTYPE html><html><body>404 Not Found</body></html>"
        )

        async def _mock_final_score(*_args: Any, **_kwargs: Any) -> Never:
            raise BenchmarkServiceError(html_error)

        monkeypatch.setattr(BenchmarkServiceClient, "final_score", _mock_final_score)
        capture_exception = Mock()
        monkeypatch.setattr(run_orchestration_module.sentry_sdk, "capture_exception", capture_exception)
        benchmark_row = fetch_benchmark_row(benchmark_id, control_postgres_session, TEST_ORG)

        await process_benchmark(
            execution_context_json=_context(start_benchmark_request, benchmark_id, ["task_0"]),
            executor_dispatch_id=str(control.ref.dispatch_id),
            run_control=RunControl(control.client, control.ref),
            task_control=control,
            queue_control=QueueControl(control.client, control.ref),
        )

        with Session(bind=control_postgres_session.bind) as session:
            benchmark_row = fetch_benchmark_row(benchmark_id, session, TEST_ORG)
            assert benchmark_row.status == BenchmarkStatus.ERROR
            assert benchmark_row.error_message is not None
            assert "Final score failed with status code 404" in benchmark_row.error_message
        captured_error = capture_exception.call_args.args[0]
        assert isinstance(captured_error, BenchmarkServiceError)

    def _fail_run_start_secret(
        self, monkeypatch: pytest.MonkeyPatch, error_code: str = "KMSAccessDeniedException"
    ) -> tuple[ClientError, str, str]:
        provider_role = "arn:aws:sts::999999999999:assumed-role/tracker-runtime/run-session"
        provider_secret = "arn:aws:secretsmanager:us-east-1:999999999999:secret:tenant-secret"
        provider_error = ClientError(
            {
                "Error": {
                    "Code": error_code,
                    "Message": f"User {provider_role} cannot decrypt {provider_secret}",
                }
            },
            "GetSecretValue",
        )

        class FailingSecretsClient:
            async def get_secret_value(self, *, SecretId: str) -> dict[str, Any]:
                raise provider_error

        class FailingSecretsProvider:
            region = "us-east-1"

            @asynccontextmanager
            async def secretsmanager_async_client(self) -> AsyncGenerator[FailingSecretsClient]:
                yield FailingSecretsClient()

        failing_store = SecretsManagerStore(cast(AWSClientProvider, FailingSecretsProvider()))
        mocked_get = SecretsManagerStore.get

        async def read_secret(store: SecretsManagerStore, name: str) -> SecretValue:
            if name != "tenant-secret":
                return await mocked_get(store, name)
            return await _GET_SECRET(failing_store, name)

        monkeypatch.setattr(SecretsManagerStore, "get", read_secret)
        return provider_error, provider_role, provider_secret

    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.description(
        "Run secret failures preserve safe public messages and their configuration or Tracker labels."
    )
    @pytest.mark.parametrize("error_code", ["KMSAccessDeniedException", "ResourceNotFoundException"])
    async def test_run_start_secret_failure_stores_public_error_without_traceback(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        error_code: str,
    ) -> None:
        contract = contract.model_copy(update={"secrets": {"TOKEN": "tenant-secret"}})
        start_benchmark_request, task_row, benchmark_id, control = create_task_environment(
            contract, control_postgres_session, bound_controls
        )
        _provider_error, provider_role, provider_secret = self._fail_run_start_secret(monkeypatch, error_code)

        run_orchestration_module.logger.addHandler(caplog.handler)
        try:
            await process_benchmark(
                execution_context_json=_context(start_benchmark_request, benchmark_id, ["task_0"]),
                executor_dispatch_id=str(control.ref.dispatch_id),
                run_control=RunControl(control.client, control.ref),
                task_control=control,
                queue_control=QueueControl(control.client, control.ref),
            )
        finally:
            run_orchestration_module.logger.removeHandler(caplog.handler)

        if error_code == "ResourceNotFoundException":
            expected = (
                "SecretNotFoundError: Secret error: Secret 'tenant-secret' is not set for your organization. "
                "Run `valkyrie secret set tenant-secret`."
            )
            producer, operation, cause_code = "configuration", "resolve_secret", "secret_not_found"
        else:
            expected = (
                "SecretDecryptionError: Secret error: Valkyrie can't decrypt secret 'tenant-secret': decryption failed. "
                "This is a Valkyrie problem, not your configuration, and has been reported."
            )
            producer, operation, cause_code = "tracker", "process_benchmark", "secret_decryption_failed"
        with Session(bind=control_postgres_session.bind) as session:
            benchmark_row = fetch_benchmark_row(benchmark_id, session, TEST_ORG)
            assert benchmark_row.status == BenchmarkStatus.ERROR
            stored_task = session.get(Task, task_row.id)
            assert stored_task is not None
            assert stored_task.status == TaskStatus.ERROR
            task_error = self._latest_task_error(session, stored_task)
            result = self._latest_task_error_result(session, stored_task)
            assert (result.producer, result.operation, result.cause_code) == (producer, operation, cause_code)
        record = next(record for record in caplog.records if record.getMessage() == "Run execution failed")
        structured = json.loads(JsonFormatter().format(record))
        assert (structured["producer"], structured["operation"], structured["cause_code"]) == (
            producer,
            operation,
            cause_code,
        )
        for stored in (benchmark_row.error_message, task_error):
            assert stored == expected
            assert provider_role not in stored
            assert provider_secret not in stored
            assert "Traceback" not in stored

    @pytest.mark.usefixtures("process_benchmark_env")
    @pytest.mark.description("Run secret permission faults reach Sentry while public messages omit provider details.")
    async def test_run_start_secret_failure_reports_provider_cause_to_operators(
        self,
        contract: AgentContractRequest,
        control_postgres_session: Session,
        bound_controls: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        contract = contract.model_copy(update={"secrets": {"TOKEN": "tenant-secret"}})
        start_benchmark_request, _task_row, benchmark_id, control = create_task_environment(
            contract,
            control_postgres_session,
            bound_controls,
        )
        provider_error, provider_role, provider_secret = self._fail_run_start_secret(monkeypatch)
        events: list[Any] = []
        with sentry_sdk.init(
            dsn="https://public@example.com/1",
            transport=events.append,
            default_integrations=False,
            include_local_variables=False,
        ):
            run_orchestration_module.logger.addHandler(caplog.handler)
            try:
                await process_benchmark(
                    execution_context_json=_context(start_benchmark_request, benchmark_id, ["task_0"]),
                    executor_dispatch_id=str(control.ref.dispatch_id),
                    run_control=RunControl(control.client, control.ref),
                    task_control=control,
                    queue_control=QueueControl(control.client, control.ref),
                )
            finally:
                run_orchestration_module.logger.removeHandler(caplog.handler)

        event = next(event for event in events if "exception" in event)
        exceptions = event["exception"]["values"]
        assert [exception["type"] for exception in exceptions] == ["ClientError", "SecretDecryptionError"]
        assert exceptions[0]["value"] == str(provider_error)
        record = next(record for record in caplog.records if record.getMessage() == "Run execution failed")
        structured = json.loads(JsonFormatter().format(record))
        assert structured["event"] == "run.failed"
        assert provider_role in structured["exc_info"]
        assert provider_secret in structured["exc_info"]
        assert "Traceback (most recent call last)" in structured["exc_info"]
