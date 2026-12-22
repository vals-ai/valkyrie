import io
import json
import logging
import re
import tarfile
import time
import zipfile
from collections.abc import Generator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
from benchmark_service.client import (
    BenchmarkServiceClient,
    BenchmarkServiceError,
    BenchmarkServiceUnauthenticatedError,
)
from benchmark_service.schemas import DatasetVersion, FinalScoreResponse, VerifyTaskIdsResponse
from botocore.exceptions import ClientError
from cachetools import TTLCache
from dateutil.parser import isoparse
from descope.exceptions import AuthException
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlmodel import Session, select

import main as main_module
import tracker.auth.descope as auth_descope
import tracker.auth.identity as auth_identity
import tracker.services.gateway.tokens as tokens
from executor_protocol import SUPPORTED_PROTOCOL_VERSION, ExecutorDispatchStatus
from main import (
    app,
    benchmark_service_error_handler,
    secret_configuration_handler,
    secret_not_found_handler,
    tracker_service_error_handler,
)
from tests.project_service import MockProjectRoutes
from tests.storage_lifecycle_support import MemoryS3
from tests.utils import TEST_ORG_ID, FakeAccessKeys, async_iterator
from tracker import config
from tracker.auth.identity import RequestIdentity, get_current_identity, get_current_org, get_current_runner
from tracker.aws.clients import AWSClientProvider
from tracker.aws.cloudwatch_logs import CloudWatchBenchmarkLogSink
from tracker.aws.runtime import AWSResources, AWSRuntime
from tracker.aws.s3 import S3ObjectStore, s3_owner_arguments, upload_to_s3
from tracker.aws.secrets import SecretBeingDeletedError, SecretsManagerStore
from tracker.aws.services import CloudRuntimeFactory
from tracker.clients.model_gateway import tenant
from tracker.database.models import (
    Benchmark,
    BenchmarkServiceWake,
    ErrorResult,
    EvaluationResult,
    ExecutorAdmission,
    ExecutorDispatch,
    ExecutorDispatchPayload,
    ExecutorRelease,
    FinalEvaluation,
    Org,
    OrgProviderSecret,
    Project,
    RunAccessKey,
    Task,
    TaskBreakdown,
    UserBenchmarkService,
    UserDefaultProvider,
)
from tracker.database.session import get_session
from tracker.domain import (
    BenchmarkStatus,
    DocentReadingStatus,
    ExecutorDispatchKind,
    ExecutorReleaseStatus,
    SpendType,
    TaskStatus,
)
from tracker.exceptions import (
    SecretAccessDeniedError,
    SecretConfigurationError,
    SecretDecryptionError,
    SecretNotFoundError,
    SecretRegionError,
    SecretsError,
    TrackerServiceError,
)
from tracker.executor.launcher import DefinitiveLaunchFailure
from tracker.local.resources import LocalResources
from tracker.local.storage import FilesystemObjectStore
from tracker.runtime.artifacts import copy_agent_to_benchmark as copy_agent_artifact_to_benchmark
from tracker.runtime.logs import TaskLogLine
from tracker.runtime.storage import ObjectStore, StoredObject, StoredObjectCopy
from tracker.scheduler import service_capacity
from tracker.services.benchmarks import update_benchmark_concurrency
from tracker.services.runs import attempts as attempts_module
from tracker.services.tasks.attempts import keep_replaced_attempts
from tracker.services.tasks.execute import task_attempt_id
from tracker.types import (
    AgentContractRequest,
    AWSBenchmarkArguments,
    BenchmarkTableRow,
    FetchBenchmarksRequest,
    FinalViewResponse,
    LocalBenchmarkArguments,
    RunExecutionRequest,
    StartBenchmarkRequest,
)

pytestmark = pytest.mark.usefixtures("mapped_providers", "active_executor_release")
client = TestClient(app)
local_client = TestClient(app, base_url="http://localhost")
_create_cloudwatch_benchmark = CloudWatchBenchmarkLogSink.create_benchmark
_write_cloudwatch_log = CloudWatchBenchmarkLogSink.write


@pytest.fixture(autouse=True)
def active_executor_release(database_session: Session) -> None:
    release = ExecutorRelease(
        id="test-release",
        artifact_uri="source:///test-release",
        artifact_digest="a" * 64,
        protocol_version=SUPPORTED_PROTOCOL_VERSION,
        status=ExecutorReleaseStatus.ACTIVE,
    )
    admission = database_session.get(ExecutorAdmission, 1)
    assert admission is not None
    database_session.add(release)
    database_session.flush()
    admission.release_id = release.id
    database_session.add(admission)
    database_session.commit()


async def _verify_single_task_id(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
    return VerifyTaskIdsResponse(task_ids=["task_0"])


def _managed_test_runtime(bucket: str) -> AWSRuntime:
    return AWSRuntime(
        resources=AWSResources(
            region="us-east-1",
            s3_bucket=bucket,
            log_group="deployment-log-group",
            log_retention_days=30,
        ),
        clients=AWSClientProvider(region="us-east-1"),
        expected_bucket_owner="123456789012",
    )


_SAVED_URL = "https://swe.example.com"
_TENANT_SECRETS = f"valkyrie/tenants/{TEST_ORG_ID}/"


@pytest.fixture
def output_storage(monkeypatch: MonkeyPatch) -> MemoryS3:
    storage = MemoryS3()
    monkeypatch.setattr(AWSClientProvider, "s3_client", lambda _provider: storage)

    return storage


@pytest.fixture
def saved_settings(database_session: Session) -> None:
    database_session.merge(OrgProviderSecret(org_id=TEST_ORG_ID, provider="modal", secret_name="modalsecret"))
    database_session.merge(UserDefaultProvider(org_id=TEST_ORG_ID, user_id="U-alice", provider="modal"))
    _save_service(database_session, _SAVED_URL, user_id="U-alice")


def _save_service(session: Session, url: str, user_id: str = "local", **auth: str) -> None:
    session.merge(UserBenchmarkService(org_id=TEST_ORG_ID, user_id=user_id, benchmark="swebench", url=url, **auth))
    session.commit()


def _vals_sandbox_secret(monkeypatch: MonkeyPatch, backend: str | None) -> None:
    secret = {"VALS_SANDBOX_API_URL": "https://1.1.1.1", "VALS_SANDBOX_API_KEY": "key", "VALS_SANDBOX_BACKEND": backend}
    monkeypatch.setattr("tracker.aws.secrets.SecretsManagerStore.get", AsyncMock(return_value=secret))


def _as_user(monkeypatch: MonkeyPatch, user_id: str | None) -> None:
    monkeypatch.setattr(main_module, "AUTH_REQUIRED", True)
    monkeypatch.setattr("tracker.api.run_settings.AUTH_REQUIRED", True)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    identity = RequestIdentity(org=Org(id=TEST_ORG_ID, name="acme.example", storage_key="test-bucket"), user_id=user_id)
    monkeypatch.setitem(app.dependency_overrides, get_current_runner, lambda: identity)
    monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: identity)


def _start_body(contract: AgentContractRequest, **fields: Any) -> dict[str, Any]:
    return {"contract": contract.model_dump(mode="json"), "benchmark_name": "swebench", **fields}


class TestNoStartRoleHTTP:
    @pytest.mark.description("A user without the start role cannot change state but can still read and stop runs.")
    @pytest.mark.parametrize(
        "credential",
        ["login", "bound-key", "key-derived-bearer", "bound-key-without-claim", "key-derived-bearer-without-claim"],
    )
    def test_denied_actions_leave_state_untouched_and_reads_stops_remain_available(
        self,
        credential: str,
        contract: AgentContractRequest,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        monkeypatch.delitem(app.dependency_overrides, get_current_runner)
        monkeypatch.delitem(app.dependency_overrides, get_current_org)
        monkeypatch.setattr(auth_identity, "AUTH_REQUIRED", True)
        monkeypatch.setattr(auth_descope, "DESCOPE_MANAGEMENT_KEY", "management-key")
        descope = MagicMock()
        monkeypatch.setattr(auth_descope, "client", descope)
        monkeypatch.setattr(auth_descope, "user_client", descope)
        descope.validate_session.return_value = {"sub": "U-alice", "tenants": {"default": {}}}
        if credential.startswith("key-derived-bearer"):
            descope.validate_session.return_value = {
                "sub": "K2abc",
                "tenants": {"default": {}},
                **({"user_id": "U-alice"} if credential == "key-derived-bearer" else {}),
            }
        descope.exchange_access_key.return_value = {
            "keyId": "K2abc",
            "tenants": {"default": {}},
            "sessionToken": {
                "sub": "K2abc",
                "tenants": {"default": {}},
                "exp": time.time() + 60,
                **(
                    {"customClaims": {"user_id": "U-alice", "valkyrie_user_key": True}}
                    if credential == "bound-key"
                    else {}
                ),
            },
        }
        user = {
            "user": {
                "roleNames": [],
                "userTenants": [{"tenantId": "default", "roleNames": ["valkyrie-no-start"]}],
            }
        }
        descope.mgmt.user.load_by_user_id.return_value = user
        if credential.endswith("without-claim"):
            descope.mgmt.access_key.load.return_value = {"key": {"id": "K2abc", "boundUserId": "U-alice"}}
        if credential == "key-derived-bearer-without-claim":
            descope.mgmt.user.load_by_user_id.side_effect = [AuthException(404, "E", "not found"), user] * 3
        headers = {"x-api-key": credential} if credential.startswith("bound-key") else {"authorization": "Bearer token"}
        example_benchmark_object.status = BenchmarkStatus.STOPPED
        database_session.add(example_benchmark_object)
        database_session.commit()
        run_id = example_benchmark_object.id
        database_session.expire_all()
        admission_before = database_session.get(ExecutorAdmission, 1)
        run_before = database_session.get(Benchmark, run_id)
        assert admission_before is not None and run_before is not None
        admission_state = admission_before.model_dump()
        run_state = run_before.model_dump()

        actions = [
            client.post("/start-benchmark", json=_start_body(contract), headers=headers),
            client.post(f"/retry-or-resume-benchmark/{example_benchmark_object.id}", headers=headers),
            client.post(f"/retry-or-resume-benchmark/{example_benchmark_object.id}?retry=true", headers=headers),
        ]
        assert all(response.status_code == 403 for response in actions), [response.text for response in actions]
        assert all(response.json() == {"detail": "This user cannot start or retry benchmarks"} for response in actions)
        database_session.expire_all()
        assert database_session.get(Benchmark, example_benchmark_object.id).model_dump() == run_state
        assert database_session.get(ExecutorAdmission, 1).model_dump() == admission_state
        assert database_session.exec(select(ExecutorDispatch)).all() == []
        assert database_session.exec(select(Task)).all() == []
        assert len(database_session.exec(select(Benchmark)).all()) == 1
        descope.mgmt.user.load_by_user_id.assert_called()
        if credential.endswith("without-claim"):
            descope.mgmt.access_key.load.assert_called_with("K2abc")

        if credential == "login":
            read = client.get("/fetch-benchmarks", headers=headers)
            assert read.status_code == 200, read.text
            assert read.json()["total_count"] == 1
            run = database_session.get(Benchmark, example_benchmark_object.id)
            assert run is not None
            run.status = BenchmarkStatus.IN_PROGRESS
            database_session.add(run)
            database_session.commit()
            stopped = client.post(f"/stop-benchmark/{run.id}", headers=headers)
            assert stopped.status_code == 200, stopped.text
            assert stopped.json()["status"] == "success"


@pytest.mark.description("Tracker API route behavior and error responses.")
class TestTrackerAPI:
    @pytest.mark.description("A Gateway outage blocks submission only when Budget is enabled for the model.")
    @pytest.mark.parametrize("enabled", [False, True])
    @pytest.mark.parametrize("secrets_unavailable", [False, True])
    async def test_start_retries_when_project_gateway_registry_is_unavailable(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        project_service: MockProjectRoutes,
        secrets_unavailable: bool,
        enabled: bool,
    ) -> None:
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.writestr(
                "dummy/contract.yaml", "name: dummy\ninstall_cmd: 'true'\nrun_cmd: 'echo {problem_statement_path}'\n"
            )
        monkeypatch.setattr(S3ObjectStore, "get_bytes", AsyncMock(return_value=archive.getvalue()))
        project = Project(org_id=TEST_ORG_ID, handle="budget", name="Budget", spend_type=SpendType.INTERNAL)
        project_service.seed(project)
        reference = (
            main_module.tenant_secret_prefix(TEST_ORG_ID)
            + main_module.PROJECT_SERVICE_GATEWAY_SECRET_PREFIX
            + str(uuid4())
        )
        monkeypatch.setattr(main_module, "selects_project_gateway_key", lambda _org: True)
        monkeypatch.setattr(
            main_module,
            "prepare_project_gateway_key",
            lambda *_: {"MODEL_GATEWAY_URL": reference, "MODEL_GATEWAY_API_KEY": reference},
        )
        gateway = "https://gateway.test"
        monkeypatch.setattr(main_module.budget_client, "budget_configured", lambda: True)
        monkeypatch.setattr(main_module.budget_client, "TRUSTED_GATEWAY_URL", gateway)
        monkeypatch.setattr(
            main_module.budget_policy,
            "model_budget_state",
            lambda model, _session: (
                main_module.budget_policy.BudgetState.ON
                if model == "openai/gpt-4o" and enabled
                else main_module.budget_policy.BudgetState.OFF
            ),
        )
        monkeypatch.setattr(
            main_module,
            "resolve_secrets",
            AsyncMock(
                return_value={"MODEL_GATEWAY_API_KEY": "mgwk_test", "MODEL_GATEWAY_URL": gateway},
                side_effect=TimeoutError("unavailable") if secrets_unavailable else None,
            ),
        )
        registry = AsyncMock(return_value=None)
        monkeypatch.setattr(tokens, "gateway_registry", registry)

        response = client.post(
            "/start-benchmark",
            json=_start_body(
                AgentContractRequest(name="dummy", model="openai/gpt-4o"),
                project=project.handle,
                sandbox_provider="daytona",
                sandbox_provider_secret_name="provider-secret",
            ),
        )

        if enabled:
            assert response.status_code == 503, response.text
            assert ("credentials unavailable" if secrets_unavailable else "registry unavailable") in response.json()[
                "detail"
            ]
            assert database_session.exec(select(Benchmark)).all() == []
        else:
            assert response.status_code == 200, response.text
            assert len(database_session.exec(select(Benchmark)).all()) == 1

    @pytest.mark.description(
        "Gateway model validation uses org secrets, rejects invalid run configuration, and tolerates registry failures."
    )
    @pytest.mark.parametrize(
        (
            "model",
            "companion",
            "passkey",
            "registry_status",
            "expected_status",
            "fix",
            "gateway_url",
            "tenant_override",
            "local",
        ),
        [
            ("eleven_v4", None, True, 200, 400, "--model", "https://gateway.test", False, False),
            (
                "openai/gpt-4o",
                "invalid-model",
                False,
                200,
                400,
                "--kwarg companion_models",
                "https://gateway.test",
                False,
                False,
            ),
            ("eleven_v4", None, False, 200, 200, "", "https://gateway.test", False, False),
            ("eleven_v4", None, True, 503, 200, "", "https://gateway.test", False, False),
            ("openai/gpt-4o", "openai/future/*", False, 200, 200, "", "https://gateway.test", False, False),
            ("provider/model", None, False, 200, 400, "MODEL_GATEWAY_URL", "secret-invalid-url", False, False),
            ("openai/gpt-4o", None, False, 200, 200, "", "https://gateway.test", True, False),
            ("openai/gpt-4o", None, False, 200, 200, "", "https://gateway.test", True, True),
        ],
    )
    async def test_start_gateway_model_validation(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        model: str,
        companion: str | None,
        passkey: bool,
        registry_status: int,
        expected_status: int,
        fix: str,
        gateway_url: str,
        tenant_override: bool,
        local: bool,
        tmp_path: Path,
    ) -> None:
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.writestr(
                "dummy/contract.yaml",
                json.dumps(
                    {
                        "name": "dummy",
                        "install_cmd": "true",
                        "run_cmd": "echo {problem_statement_path}",
                        "kwargs": {"companion_models": {"type": "str", "required": False}},
                    }
                ),
            )
        monkeypatch.setattr(S3ObjectStore, "get_bytes", AsyncMock(return_value=archive.getvalue()))
        if local:
            monkeypatch.setattr(
                main_module.local_config,
                "resources",
                LocalResources(data_root=tmp_path, secrets_manager_region="us-east-1"),
            )
            monkeypatch.setattr(FilesystemObjectStore, "get_bytes", AsyncMock(return_value=archive.getvalue()))
        monkeypatch.setattr(tokens, "PASSKEY_ORGS", frozenset({"default"}) if passkey else frozenset[str]())
        monkeypatch.setattr(tenant, "_registry_cache", TTLCache(maxsize=128, ttl=60))
        monkeypatch.setattr(main_module, "AUTH_REQUIRED", tenant_override)
        monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "default")
        original_get = SecretsManagerStore.get

        async def get_secret(store: Any, name: str) -> Any:
            if tenant_override and name == "gateway-key":
                return {"MODEL_GATEWAY_API_KEY": "shared-key", "MODEL_GATEWAY_URL": "https://shared-gateway.test"}
            if name in {"gateway-key", f"valkyrie/tenants/{TEST_ORG_ID}/gateway-key"}:
                return {"MODEL_GATEWAY_API_KEY": "managed-key", "MODEL_GATEWAY_URL": gateway_url}

            return await original_get(store, name)

        monkeypatch.setattr(SecretsManagerStore, "get", get_secret)
        registry_requests: list[httpx.Request] = []

        def registry(request: httpx.Request) -> httpx.Response:
            registry_requests.append(request)
            assert request.url.path == "/registry"
            assert request.headers["Authorization"] == (
                "Bearer shared-key" if local and tenant_override else "Bearer managed-key"
            )

            return httpx.Response(
                registry_status,
                json={
                    "models": {
                        "openai/gpt-4o": {
                            "provider_name": "openai",
                            "full_key": "openai/gpt-4o",
                            "properties": {},
                            "metadata": {"deprecated": False},
                        }
                    }
                },
            )

        request = StartBenchmarkRequest(
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            contract=AgentContractRequest(
                name="dummy",
                model=model,
                kwargs={"companion_models": companion} if companion else {},
                secrets={"MODEL_GATEWAY_API_KEY": "gateway-key", "MODEL_GATEWAY_URL": "gateway-key"},
            ),
        )

        async with httpx.AsyncClient(transport=httpx.MockTransport(registry)) as gateway_client:
            monkeypatch.setattr(tenant, "_http_client", lambda _url: gateway_client)
            response = cast(httpx.Client, local_client if local else client).post(
                "/start-benchmark", json=request.model_dump(mode="json")
            )

        assert response.status_code == expected_status, response.text
        if tenant_override:
            assert len(registry_requests) == 1
            assert registry_requests[0].url.host == ("shared-gateway.test" if local else "gateway.test")
        runs = database_session.exec(select(Benchmark)).all()
        assert len(runs) == (1 if expected_status == 200 else 0)
        if runs:
            binding = runs[0].model_budget_binding
            assert binding is not None
            assert not binding.managed
        if expected_status == 400:
            detail = response.json()["detail"]
            assert "Valkyrie" in detail
            assert "Model Gateway" in detail
            assert "Tracker" not in detail
            assert fix in detail
            assert "managed-key" not in detail
            if fix == "MODEL_GATEWAY_URL":
                assert gateway_url not in detail
                assert "Set it to a valid Model Gateway service URL" in detail
            else:
                assert (companion or model) in detail

    @pytest.mark.description(
        "A kwarg that must match the Gateway model default refuses a start with a different value before any run exists."
    )
    @pytest.mark.parametrize(("effort", "expected_status"), [("low", 400), ("xhigh", 200)])
    async def test_start_rejects_kwarg_that_differs_from_gateway_model_default(
        self, monkeypatch: MonkeyPatch, database_session: Session, effort: str, expected_status: int
    ) -> None:
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.writestr(
                "dummy/contract.yaml",
                json.dumps(
                    {
                        "name": "dummy",
                        "install_cmd": "true",
                        "run_cmd": "echo {problem_statement_path} {reasoning_effort}",
                        "kwargs": {
                            "reasoning_effort": {"type": "str", "required": True, "matches_model_default": True}
                        },
                    }
                ),
            )
        monkeypatch.setattr(S3ObjectStore, "get_bytes", AsyncMock(return_value=archive.getvalue()))
        monkeypatch.setattr(tokens, "PASSKEY_ORGS", frozenset[str]())
        monkeypatch.setattr(tenant, "_registry_cache", TTLCache(maxsize=128, ttl=60))
        monkeypatch.setattr(main_module, "AUTH_REQUIRED", False)
        original_get = SecretsManagerStore.get

        async def get_secret(store: Any, name: str) -> Any:
            if name in {"gateway-key", f"valkyrie/tenants/{TEST_ORG_ID}/gateway-key"}:
                return {"MODEL_GATEWAY_API_KEY": "managed-key", "MODEL_GATEWAY_URL": "https://gateway.test"}
            return await original_get(store, name)

        monkeypatch.setattr(SecretsManagerStore, "get", get_secret)

        def registry(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "models": {
                        "openai/gpt-5.4-mini": {
                            "provider_name": "openai",
                            "full_key": "openai/gpt-5.4-mini",
                            "properties": {},
                            "metadata": {"deprecated": False},
                            "default_parameters": {"reasoning_effort": "xhigh"},
                        }
                    }
                },
            )

        request = StartBenchmarkRequest(
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            contract=AgentContractRequest(
                name="dummy",
                model="openai/gpt-5.4-mini",
                kwargs={"reasoning_effort": effort},
                secrets={"MODEL_GATEWAY_API_KEY": "gateway-key", "MODEL_GATEWAY_URL": "gateway-key"},
            ),
        )

        async with httpx.AsyncClient(transport=httpx.MockTransport(registry)) as gateway_client:
            monkeypatch.setattr(tenant, "_http_client", lambda _url: gateway_client)
            response = client.post("/start-benchmark", json=request.model_dump(mode="json"))

        assert response.status_code == expected_status, response.text
        assert len(database_session.exec(select(Benchmark)).all()) == (1 if expected_status == 200 else 0)
        if expected_status == 400:
            assert response.json()["detail"] == (
                "Model 'openai/gpt-5.4-mini' runs at reasoning_effort 'xhigh' on the Model Gateway, so this Valkyrie "
                "run can't use reasoning_effort 'low'. Set reasoning_effort to 'xhigh' "
                "and start the run again."
            )

    @pytest.mark.description("A start with path segments in the agent name is rejected before storage.")
    @pytest.mark.parametrize("agent_name", ["team/secret-agent", "../secret-agent", ".."])
    @pytest.mark.parametrize("inline_contract", [False, True])
    def test_start_rejects_agent_path_segments_before_storage(
        self, monkeypatch: MonkeyPatch, agent_name: str, inline_contract: bool
    ) -> None:
        exists = AsyncMock()
        monkeypatch.setattr("tracker.aws.s3.S3ObjectStore.exists", exists)
        request = StartBenchmarkRequest(
            contract=AgentContractRequest(name=agent_name, run_cmd="echo run" if inline_contract else ""),
            benchmark_name="swebench",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump(mode="json"))

        assert response.status_code == 400
        assert "Invalid agent name" in response.json()["detail"]
        exists.assert_not_awaited()

    @pytest.mark.description("Invalid secret environment variable names fail fast at `/start-benchmark` with HTTP 400.")
    @pytest.mark.parametrize(
        ("env_name", "inline_contract"),
        [
            ("ANTHROPIC-API-KEY", True),
            ("1LEADING_DIGIT", False),
            ("HAS SPACE", True),
            ("", False),
        ],
    )
    async def test_invalid_secret_env_name_rejected(
        self, monkeypatch: MonkeyPatch, env_name: str, inline_contract: bool
    ) -> None:
        exists = AsyncMock()
        monkeypatch.setattr("tracker.aws.s3.S3ObjectStore.exists", exists)
        request = StartBenchmarkRequest(
            contract=AgentContractRequest(
                name="claude_code",
                run_cmd="echo run" if inline_contract else "",
                secrets={env_name: "my-secret"},
            ),
            benchmark_name="swebench",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump(mode="json"))

        assert response.status_code == 400
        assert "Invalid secret environment variable name" in response.json()["detail"]
        exists.assert_not_awaited()

    @pytest.mark.description("A run keeps its dataset version when the default changes and on retry.")
    @pytest.mark.parametrize("selected_version", ["release-a", None])
    async def test_dataset_version_survives_default_switch_and_retry(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        mock_launcher: Any,
        monkeypatch: MonkeyPatch,
        selected_version: str | None,
    ) -> None:
        current_default = ["release-a"]
        observed_versions: list[str] = []

        async def version(_client: BenchmarkServiceClient, dataset: str | None = None) -> SimpleNamespace:
            assert dataset == "default"

            return SimpleNamespace(dataset_version_selection=True)

        async def resolve_dataset(
            _client: BenchmarkServiceClient, dataset: str, version: str | None = None
        ) -> SimpleNamespace:
            assert dataset == "default"
            selected = version or current_default[0]

            return SimpleNamespace(dataset=dataset, version=DatasetVersion(id=selected, label=selected))

        async def verify_task_ids(
            service: BenchmarkServiceClient,
            task_ids: list[str] | None,
            slice_str: str | None,
            dataset: str | None = None,
        ) -> VerifyTaskIdsResponse:
            assert dataset == "default"
            assert slice_str is None
            selected = getattr(service, "_dataset_version") or current_default[0]
            observed_versions.append(selected)

            return VerifyTaskIdsResponse(task_ids=task_ids or [f"task-{selected}"])

        monkeypatch.setattr(BenchmarkServiceClient, "version", version)
        monkeypatch.setattr(BenchmarkServiceClient, "resolve_dataset", resolve_dataset)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            dataset_version=selected_version,
        )

        started = client.post("/start-benchmark", json=request.model_dump(mode="json"))

        assert started.status_code == 200, started.text
        first_run_id = UUID(started.json()["benchmark_id"])
        assert started.json()["dataset_version"] == {"id": "release-a", "label": "release-a"}

        first_run = database_session.get(Benchmark, first_run_id)
        assert first_run is not None
        assert first_run.arguments.dataset_version == DatasetVersion(id="release-a", label="release-a")
        queued_payload = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued_payload["dataset_version"] == selected_version
        assert queued_payload["resolved_dataset_version"]["id"] == "release-a"

        current_default[0] = "release-b"
        queued_request = RunExecutionRequest.model_validate(
            mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        )
        async with queued_request.benchmark_service as queued_service:
            await queued_service.verify_task_ids(["task-release-a"], None, dataset=queued_request.dataset)
        async with first_run.benchmark_service() as scoring_service:
            await scoring_service.verify_task_ids(["task-release-a"], None, dataset=first_run.arguments.dataset)

        first_run.status = BenchmarkStatus.STOPPED
        task = database_session.exec(select(Task).where(Task.benchmark == first_run_id)).one()
        task.status = TaskStatus.STOPPED
        database_session.add_all([first_run, task])
        database_session.commit()

        conflicting_header = client.post(
            f"/retry-or-resume-benchmark/{first_run_id}",
            json={"service_headers": {"x-benchmark-dataset-version": "release-b"}},
        )
        replacement_url = client.post(
            f"/retry-or-resume-benchmark/{first_run_id}",
            json={"benchmark_url": "https://other.example"},
        )

        assert conflicting_header.status_code == 400
        assert replacement_url.status_code == 400
        assert task.status == TaskStatus.STOPPED

        resumed = client.post(f"/retry-or-resume-benchmark/{first_run_id}")

        assert resumed.status_code == 200, resumed.text
        assert observed_versions == ["release-a"] * 4
        assert mock_launcher.queued_calls[1]["execution_context_json"]["start_benchmark_request"][
            "resolved_dataset_version"
        ]["id"] == ("release-a")

        active_release = database_session.get(ExecutorRelease, "test-release")
        assert active_release is not None
        active_release.protocol_version = "3"
        database_session.add(active_release)
        database_session.commit()

        older_executor = client.post("/start-benchmark", json=request.model_dump(mode="json"))

        assert older_executor.status_code == 503
        active_release.protocol_version = SUPPORTED_PROTOCOL_VERSION
        database_session.add(active_release)
        database_session.commit()

        default_request = request.model_copy(update={"dataset_version": None})
        second = client.post("/start-benchmark", json=default_request.model_dump(mode="json"))

        assert second.status_code == 200, second.text
        assert observed_versions[-1] == "release-b"
        assert second.json()["dataset_version"]["id"] == "release-b"

    @pytest.mark.description(
        "A run on a service with no dataset version starts with `dataset_version` empty and a `dataset_version_warning`."
    )
    @pytest.mark.parametrize("missing_version_endpoint", [False, True])
    async def test_unversioned_service_starts_with_consistency_warning(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        missing_version_endpoint: bool,
    ) -> None:
        async def version(_client: BenchmarkServiceClient, dataset: str | None = None) -> SimpleNamespace:
            assert dataset == "default"
            if missing_version_endpoint:
                raise BenchmarkServiceError("Version endpoint is unavailable", status_code=404)

            return SimpleNamespace(dataset_version_selection=False)

        async def verify_task_ids(
            _client: BenchmarkServiceClient,
            task_ids: list[str] | None,
            slice_str: str | None,
            dataset: str | None = None,
        ) -> VerifyTaskIdsResponse:
            assert dataset is None
            assert slice_str is None

            return VerifyTaskIdsResponse(task_ids=task_ids or ["task-1"])

        monkeypatch.setattr(BenchmarkServiceClient, "version", version)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", verify_task_ids)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump(mode="json"))

        assert response.status_code == 200, response.text
        assert response.json()["dataset_version"] is None
        assert response.json()["dataset_version_warning"] == "Unversioned — dataset consistency is not guaranteed."

    @pytest.mark.description("An explicit dataset version needs a service that supports versions.")
    @pytest.mark.parametrize("missing_version_endpoint", [False, True])
    async def test_explicit_dataset_version_requires_service_support(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        missing_version_endpoint: bool,
    ) -> None:
        async def version(_client: BenchmarkServiceClient, dataset: str | None = None) -> SimpleNamespace:
            assert dataset == "default"
            if missing_version_endpoint:
                raise BenchmarkServiceError("Version endpoint is unavailable", status_code=404)

            return SimpleNamespace(dataset_version_selection=False)

        monkeypatch.setattr(BenchmarkServiceClient, "version", version)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            dataset_version="release-a",
        )

        response = client.post("/start-benchmark", json=request.model_dump(mode="json"))

        assert response.status_code == 400
        assert database_session.exec(select(Benchmark)).all() == []

    @pytest.mark.description(
        "A failed dataset lookup stops the run before creation.\n"
        "\n"
        "Test cases:\n"
        "- The service rejects the caller's credentials with an authentication error.\n"
        "- The service denies the named dataset and the caller receives the reason.\n"
        "- Service failures and inconsistent resolutions return a generic gateway error."
    )
    @pytest.mark.parametrize(
        ("version_error", "status_code", "detail"),
        [
            (
                BenchmarkServiceUnauthenticatedError("Invalid key", status_code=401),
                502,
                "Benchmark service authentication failed",
            ),
            (
                BenchmarkServiceError("Forbidden", status_code=403, detail="Dataset not allowed"),
                400,
                "Dataset not allowed",
            ),
            (
                BenchmarkServiceError("Internal service host: benchmark.internal:8080", status_code=500),
                502,
                "Failed to select dataset version",
            ),
            (None, 502, "Failed to select dataset version"),
        ],
        ids=["invalid-key", "denied-dataset", "version-error", "wrong-dataset"],
    )
    async def test_invalid_dataset_resolution_rejects_run_before_creation(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        fake_access_keys: FakeAccessKeys,
        version_error: BenchmarkServiceError | None,
        status_code: int,
        detail: str,
    ) -> None:
        async def version(service: BenchmarkServiceClient, dataset: str | None = None) -> SimpleNamespace:
            assert dataset == "validation"
            assert getattr(service, "_headers")["X-Descope-Api-Key"] == "run-secret-K1"
            if version_error is not None:
                raise version_error

            return SimpleNamespace(dataset_version_selection=True)

        async def resolve_dataset(
            _client: BenchmarkServiceClient, dataset: str, version: str | None = None
        ) -> SimpleNamespace:
            assert dataset == "validation"
            assert version == "release-a"

            raise BenchmarkServiceError("The service resolved a different dataset")

        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", "benchmarks.vals.ai")
        monkeypatch.setattr(BenchmarkServiceClient, "version", version)
        monkeypatch.setattr(BenchmarkServiceClient, "resolve_dataset", resolve_dataset)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            dataset="validation",
            dataset_version="release-a" if version_error is None else None,
        )

        response = client.post(
            "/start-benchmark", json=request.model_dump(mode="json"), headers={"X-Api-Key": "caller-key"}
        )

        assert response.status_code == status_code
        assert response.json()["detail"] == detail
        assert fake_access_keys.deleted == ["K1"]
        assert database_session.exec(select(Benchmark)).all() == []

    @pytest.mark.description("A dataset version that is too long is rejected.")
    @pytest.mark.parametrize("dataset_version", ["", "x" * 1025])
    async def test_invalid_dataset_version_length_is_rejected(
        self,
        contract: AgentContractRequest,
        dataset_version: str,
    ) -> None:
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        payload = request.model_dump(mode="json")
        payload["dataset_version"] = dataset_version

        response = client.post("/start-benchmark", json=payload)

        assert response.status_code == 422

    @pytest.mark.description("The health check returns 200 with status ok.")
    def test_health_check(self, monkeypatch: MonkeyPatch) -> None:
        monkeypatch.setattr("main.check_database_connection", lambda: True)

        response = client.get("/health")

        assert response.status_code == 200

        assert response.json() == {"status": "ok"}

    @pytest.mark.description("A large JSON response is gzip-compressed for a client that accepts gzip.")
    def test_large_responses_are_gzipped(self) -> None:
        response = client.get("/openapi.json", headers={"Accept-Encoding": "gzip"})

        assert (response.status_code, response.headers["content-encoding"]) == (200, "gzip")
        assert int(response.headers["content-length"]) < len(response.content)

    @pytest.mark.description("`GET /executor-releases` returns 404.")
    def test_executor_release_status_is_not_exposed_over_http(self) -> None:
        response = client.get("/executor-releases")

        assert response.status_code == 404

    @pytest.mark.description("Start, retry, regrade and shed reject concurrency outside the scheduler range.")
    def test_oversized_concurrency(self, contract: AgentContractRequest) -> None:
        run_id = uuid4()
        oversized = 2**31

        responses = [
            client.post("/start-benchmark", json=_start_body(contract, concurrency=oversized)),
            client.post(f"/retry-or-resume-benchmark/{run_id}", params={"concurrency": oversized}),
            client.post(f"/regrade-benchmark/{run_id}", json={"dataset": "sample", "concurrency": oversized}),
            client.post(f"/benchmarks/{run_id}/shed", json={"concurrency": oversized}),
        ]

        for response in responses:
            assert response.status_code == 422, response.text
            assert response.json()["detail"][0]["loc"][-1] == "concurrency"

    @pytest.mark.description("Run concurrency must be a positive integer.")
    @pytest.mark.parametrize("concurrency", [0, -1, 1.5, "2", True, 2**31])
    def test_update_benchmark_concurrency_rejects_invalid_limits(
        self,
        concurrency: object,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()

        response = client.patch(
            f"/benchmarks/{example_benchmark_object.id}/concurrency",
            json={"concurrency": concurrency},
        )

        assert response.status_code == 422
        database_session.refresh(example_benchmark_object)
        assert example_benchmark_object.arguments.concurrency == 5

    @pytest.mark.description("A concurrency update saves the full arguments and can be repeated safely.")
    def test_update_benchmark_concurrency_persists_full_arguments_and_is_idempotent(
        self,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        original_arguments = example_benchmark_object.arguments
        database_session.add(example_benchmark_object)
        database_session.commit()

        first_response = client.patch(
            f"/benchmarks/{example_benchmark_object.id}/concurrency",
            json={"concurrency": 9},
        )
        retry_response = client.patch(
            f"/benchmarks/{example_benchmark_object.id}/concurrency",
            json={"concurrency": 9},
        )

        expected_response = {
            "benchmark_id": str(example_benchmark_object.id),
            "status": BenchmarkStatus.IN_PROGRESS.value,
            "concurrency": 9,
        }
        assert first_response.status_code == 200
        assert first_response.json() == expected_response
        assert retry_response.status_code == 200
        assert retry_response.json() == expected_response

        database_session.expire_all()
        persisted = database_session.get(Benchmark, example_benchmark_object.id)
        assert persisted is not None
        assert persisted.arguments == original_arguments.model_copy(update={"concurrency": 9})

    @pytest.mark.description("A concurrency update returns 404 for missing runs and other orgs' runs.")
    def test_update_benchmark_concurrency_hides_missing_and_other_org_runs(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()
        missing_response = client.patch(
            f"/benchmarks/{uuid4()}/concurrency",
            json={"concurrency": 9},
        )
        other_org = Org(id=uuid4(), name="other")
        monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: other_org)

        response = client.patch(
            f"/benchmarks/{example_benchmark_object.id}/concurrency",
            json={"concurrency": 9},
        )

        assert missing_response.status_code == 404
        assert missing_response.json() == {"detail": "Not found"}
        assert response.status_code == 404
        assert response.json() == {"detail": "Not found"}
        database_session.refresh(example_benchmark_object)
        assert example_benchmark_object.arguments.concurrency == 5

    @pytest.mark.description("A concurrency update is rejected for a run that is not active.")
    def test_update_benchmark_concurrency_rejects_non_active_run(
        self,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        example_benchmark_object.status = BenchmarkStatus.STOPPED
        database_session.add(example_benchmark_object)
        database_session.commit()

        response = client.patch(
            f"/benchmarks/{example_benchmark_object.id}/concurrency",
            json={"concurrency": 9},
        )

        assert response.status_code == 409
        assert response.json() == {"detail": f"Run {example_benchmark_object.id} is currently in the STOPPED state."}
        database_session.refresh(example_benchmark_object)
        assert example_benchmark_object.arguments.concurrency == 5

    @pytest.mark.description("A concurrency update reloads the run's state before it changes it.")
    def test_update_benchmark_concurrency_refreshes_preloaded_state_before_mutating(
        self,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()

        with Session(bind=database_session.get_bind()) as concurrent_session:
            concurrent_benchmark = concurrent_session.get(Benchmark, example_benchmark_object.id)
            assert concurrent_benchmark is not None
            concurrent_benchmark.status = BenchmarkStatus.STOPPED
            concurrent_session.add(concurrent_benchmark)
            concurrent_session.commit()

        result = update_benchmark_concurrency(
            example_benchmark_object.id,
            9,
            database_session,
            Org(id=TEST_ORG_ID, name="default"),
        )

        assert result.status == BenchmarkStatus.STOPPED
        database_session.expire_all()
        persisted = database_session.get(Benchmark, example_benchmark_object.id)
        assert persisted is not None
        assert persisted.status == BenchmarkStatus.STOPPED
        assert persisted.arguments.concurrency == 5

    @pytest.mark.description("A concurrency update returns the run as seen inside its locked transaction.")
    def test_update_benchmark_concurrency_returns_snapshot_from_locked_transaction(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()
        commit_update = database_session.commit

        def commit_then_stop() -> None:
            commit_update()
            with Session(bind=database_session.get_bind()) as concurrent_session:
                concurrent_benchmark = concurrent_session.get(Benchmark, example_benchmark_object.id)
                assert concurrent_benchmark is not None
                concurrent_benchmark.status = BenchmarkStatus.STOPPED
                concurrent_session.add(concurrent_benchmark)
                concurrent_session.commit()

        monkeypatch.setattr(database_session, "commit", commit_then_stop)

        result = update_benchmark_concurrency(
            example_benchmark_object.id,
            9,
            database_session,
            Org(id=TEST_ORG_ID, name="default"),
        )

        assert result.status == BenchmarkStatus.IN_PROGRESS
        database_session.expire_all()
        persisted = database_session.get(Benchmark, example_benchmark_object.id)
        assert persisted is not None
        assert persisted.status == BenchmarkStatus.STOPPED
        assert persisted.arguments.concurrency == 9

    @staticmethod
    def _add_shed_tasks(database_session: Session, benchmark: Benchmark) -> None:
        statuses = [
            ("task_evaluating", TaskStatus.EVALUATING),
            ("task_oldest", TaskStatus.IN_PROGRESS),
            ("task_building", TaskStatus.BUILDING),
            ("task_newest", TaskStatus.IN_PROGRESS),
            ("task_pending", TaskStatus.PENDING),
        ]
        first_started = datetime(2026, 1, 1, tzinfo=timezone.utc)
        database_session.add(benchmark)
        database_session.add_all(
            Task(
                org_id=TEST_ORG_ID,
                task_id=task_id,
                benchmark=benchmark.id,
                status=status,
                started_at=first_started + timedelta(minutes=position),
            )
            for position, (task_id, status) in enumerate(statuses)
        )
        database_session.commit()

    @staticmethod
    def _task_statuses(database_session: Session, benchmark: Benchmark) -> dict[str, TaskStatus]:
        database_session.expire_all()
        tasks = database_session.exec(select(Task).where(Task.benchmark == benchmark.id)).all()
        return {task.task_id: task.status for task in tasks}

    @pytest.mark.description("Three of four active tasks are above a limit of two. The evaluating one is spared.")
    @pytest.mark.parametrize("dry_run", [False, True])
    def test_shed_benchmark_stops_newest_tasks_above_new_limit(
        self,
        dry_run: bool,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        self._add_shed_tasks(database_session, example_benchmark_object)
        statuses_before = self._task_statuses(database_session, example_benchmark_object)
        force_stop = AsyncMock()
        monkeypatch.setattr(main_module, "force_stop_sandboxes", force_stop)

        response = client.post(
            f"/benchmarks/{example_benchmark_object.id}/shed",
            json={"concurrency": 2, "dry_run": dry_run},
        )

        assert response.status_code == 200, response.text
        assert response.json() == {
            "benchmark_id": str(example_benchmark_object.id),
            "concurrency": 2,
            "task_ids": ["task_newest", "task_building"],
        }
        database_session.refresh(example_benchmark_object)
        if dry_run:
            assert example_benchmark_object.arguments.concurrency == 5
            assert self._task_statuses(database_session, example_benchmark_object) == statuses_before
            force_stop.assert_not_awaited()
        else:
            assert example_benchmark_object.arguments.concurrency == 2
            assert self._task_statuses(database_session, example_benchmark_object) == {
                **statuses_before,
                "task_newest": TaskStatus.STOPPED,
                "task_building": TaskStatus.STOPPED,
            }
            force_stop.assert_awaited_once()
            assert force_stop.await_args is not None
            assert force_stop.await_args.kwargs["task_ids"] == ["task_newest", "task_building"]

    @pytest.mark.description("Shedding a local run stops its newest tasks and saves the lower limit.")
    def test_local_shed_benchmark_stops_newest_tasks_and_persists_lower_limit(
        self,
        tmp_path: Path,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        from tracker.local.resources import LocalResources

        monkeypatch.setattr("tracker.config.AUTH_REQUIRED", True)
        monkeypatch.delenv("SANDBOX_PROVIDER_FILE", raising=False)
        example_benchmark_object.arguments = LocalBenchmarkArguments.model_validate(
            {
                **example_benchmark_object.arguments.model_dump(),
                "environment": "local",
                "properties": LocalResources(data_root=tmp_path, secrets_manager_region="us-east-1"),
                "sandbox_provider": "docker",
                "sandbox_provider_secret_name": "unused",
            }
        )
        self._add_shed_tasks(database_session, example_benchmark_object)
        force_stop = AsyncMock()
        monkeypatch.setattr(main_module, "force_stop_sandboxes", force_stop)

        response = client.post(
            f"/benchmarks/{example_benchmark_object.id}/shed",
            json={"concurrency": 2},
        )

        assert response.status_code == 200, response.text
        assert response.json() == {
            "benchmark_id": str(example_benchmark_object.id),
            "concurrency": 2,
            "task_ids": ["task_newest", "task_building"],
        }
        database_session.refresh(example_benchmark_object)
        assert example_benchmark_object.arguments.concurrency == 2
        assert self._task_statuses(database_session, example_benchmark_object) == {
            "task_evaluating": TaskStatus.EVALUATING,
            "task_oldest": TaskStatus.IN_PROGRESS,
            "task_building": TaskStatus.STOPPED,
            "task_newest": TaskStatus.STOPPED,
            "task_pending": TaskStatus.PENDING,
        }
        force_stop.assert_awaited_once()

    @pytest.mark.description("Shedding a run already within the new limit lowers it without stopping tasks.")
    def test_shed_benchmark_lowers_limit_without_stopping_when_within_it(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        self._add_shed_tasks(database_session, example_benchmark_object)
        statuses_before = self._task_statuses(database_session, example_benchmark_object)
        force_stop = AsyncMock()
        monkeypatch.setattr(main_module, "force_stop_sandboxes", force_stop)

        response = client.post(
            f"/benchmarks/{example_benchmark_object.id}/shed",
            json={"concurrency": 4},
        )

        assert response.status_code == 200, response.text
        assert response.json()["task_ids"] == []
        database_session.refresh(example_benchmark_object)
        assert example_benchmark_object.arguments.concurrency == 4
        assert self._task_statuses(database_session, example_benchmark_object) == statuses_before
        force_stop.assert_not_awaited()

    @pytest.mark.description("Shed sets a cap above the default only when the last confirmed Budget policy is enabled.")
    @pytest.mark.parametrize(
        ("budget_paced_run", "expected_status"), [(True, 200), (False, 400)], indirect=["budget_paced_run"]
    )
    def test_shed_uses_confirmed_budget_policy(
        self,
        database_session: Session,
        budget_paced_run: tuple[Benchmark, bool],
        expected_status: int,
    ) -> None:
        benchmark, _ = budget_paced_run
        self._add_shed_tasks(database_session, benchmark)
        new_cap = benchmark.arguments.concurrency + 1

        response = client.post(f"/benchmarks/{benchmark.id}/shed", json={"concurrency": new_cap})

        assert response.status_code == expected_status, response.text
        database_session.refresh(benchmark)
        if expected_status == 200:
            assert response.json()["task_ids"] == []
            assert benchmark.arguments.concurrency == new_cap
            assert not benchmark.arguments.use_default_concurrency
        else:
            assert benchmark.arguments.use_default_concurrency

    @pytest.mark.description("Shedding cannot raise the limit or apply to an inactive run.")
    @pytest.mark.parametrize(
        ("status", "concurrency", "expected_status"),
        [
            (BenchmarkStatus.IN_PROGRESS, 5, 400),
            (BenchmarkStatus.IN_PROGRESS, 6, 400),
            (BenchmarkStatus.STOPPED, 2, 409),
        ],
    )
    def test_shed_benchmark_rejects_raising_the_limit_or_inactive_runs(
        self,
        status: BenchmarkStatus,
        concurrency: int,
        expected_status: int,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        example_benchmark_object.status = status
        self._add_shed_tasks(database_session, example_benchmark_object)
        statuses_before = self._task_statuses(database_session, example_benchmark_object)
        force_stop = AsyncMock()
        monkeypatch.setattr(main_module, "force_stop_sandboxes", force_stop)

        response = client.post(
            f"/benchmarks/{example_benchmark_object.id}/shed",
            json={"concurrency": concurrency},
        )

        assert response.status_code == expected_status, response.text
        database_session.refresh(example_benchmark_object)
        assert example_benchmark_object.arguments.concurrency == 5
        assert self._task_statuses(database_session, example_benchmark_object) == statuses_before
        force_stop.assert_not_awaited()

    @pytest.mark.description(
        (
            "Non-canonical route paths cannot construct redirects from forwarded request data.\n"
            "\n"
            "Test cases:\n"
            "- The canonical health path remains available.\n"
            "- The trailing-slash variant returns not found without a Location header."
        )
    )
    def test_trailing_slash_does_not_redirect(self, monkeypatch: MonkeyPatch) -> None:
        monkeypatch.setattr("main.check_database_connection", lambda: True)

        canonical_response = client.get("/health")
        slash_response = client.get(
            "/health/",
            headers={"Host": "example.invalid", "X-Forwarded-Proto": "https"},
            follow_redirects=False,
        )

        assert canonical_response.status_code == 200
        assert slash_response.status_code == 404
        assert "location" not in slash_response.headers

    @pytest.mark.description(
        (
            "Docent analysis must reject invalid runs and return a completed cached result.\n"
            "\n"
            "Test cases:\n"
            "- An active run cannot be analyzed.\n"
            "- A finished uncached run requires an analyzer Lambda.\n"
            "- A finished cached run returns its stored reading-plan URL without invoking Lambda."
        )
    )
    def test_analyze_benchmark_enforces_state_and_reuses_cached_result(
        self,
        tmp_path: Path,
        database_session: Session,
        example_benchmark_object: Benchmark,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()

        active_response = client.post(
            f"/analyze-benchmark/{example_benchmark_object.id}",
            json={"lambda_function": "docent-analyzer"},
        )
        assert active_response.status_code == 400
        assert "must be FINISHED" in active_response.json()["detail"]

        example_benchmark_object.status = BenchmarkStatus.FINISHED
        database_session.add(example_benchmark_object)
        database_session.commit()
        missing_lambda_response = client.post(
            f"/analyze-benchmark/{example_benchmark_object.id}",
            json={},
        )
        assert missing_lambda_response.status_code == 400
        assert "No ingest_lambda provided" in missing_lambda_response.json()["detail"]

        example_benchmark_object.docent_reading_status = DocentReadingStatus.DONE
        example_benchmark_object.docent_reading_url = "https://results.example/reading-plan"
        database_session.add(example_benchmark_object)
        database_session.commit()
        cached_response = client.post(
            f"/analyze-benchmark/{example_benchmark_object.id}",
            json={},
        )
        assert cached_response.status_code == 200
        assert cached_response.json() == {
            "status": "done",
            "reading_plan_url": "https://results.example/reading-plan",
        }

        from tracker.local.resources import LocalResources

        example_benchmark_object.arguments = LocalBenchmarkArguments.model_validate(
            {
                **example_benchmark_object.arguments.model_dump(),
                "environment": "local",
                "properties": LocalResources(data_root=tmp_path),
                "sandbox_provider": "docker",
            }
        )
        database_session.add(example_benchmark_object)
        database_session.commit()
        resolver = Mock(side_effect=AssertionError("Local analysis must not resolve AWS"))
        monkeypatch.setattr("main.resolve_run_aws_runtime", resolver)
        local_response = client.post(f"/analyze-benchmark/{example_benchmark_object.id}", json={})
        assert local_response.status_code == 400
        assert local_response.json()["detail"] == "Docent analysis requires S3 storage"
        resolver.assert_not_called()

    @pytest.mark.description(
        (
            "Internal Tracker errors retain diagnostics only in server logs.\n"
            "\n"
            "Test cases:\n"
            "- The client receives a stable generic detail.\n"
            "- The full exception remains available to operators in logs."
        )
    )
    async def test_tracker_service_error_hides_internal_detail(
        self,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: MonkeyPatch,
    ) -> None:
        sensitive_detail = "sensitive-internal-tracker-detail"

        def capture_exception(_exception: BaseException) -> None:
            return None

        monkeypatch.setattr("sentry_sdk.capture_exception", capture_exception)

        response = await tracker_service_error_handler(MagicMock(), TrackerServiceError(sensitive_detail))

        assert response.status_code == 500
        assert json.loads(response.body) == {"detail": "Tracker service operation failed"}
        assert sensitive_detail in caplog.text

    @pytest.mark.description("Secret handlers preserve safe messages and report only Valkyrie faults to Sentry.")
    @pytest.mark.parametrize(
        ("error_type", "status"),
        [
            (SecretNotFoundError, 404),
            (SecretAccessDeniedError, 500),
            (SecretDecryptionError, 500),
            (SecretBeingDeletedError, 409),
            (SecretRegionError, 400),
        ],
    )
    async def test_secret_configuration_handlers(
        self, monkeypatch: MonkeyPatch, error_type: type[SecretsError], status: int
    ) -> None:
        capture = Mock()
        monkeypatch.setattr("sentry_sdk.capture_exception", capture)
        error = error_type("Actionable configuration fix.")
        if isinstance(error, SecretNotFoundError):
            response = await secret_not_found_handler(MagicMock(), error)
        elif isinstance(error, SecretConfigurationError):
            response = await secret_configuration_handler(MagicMock(), error)
        else:
            response = await tracker_service_error_handler(MagicMock(), error)
        assert response.status_code == status
        assert json.loads(response.body) == {"detail": "Actionable configuration fix."}
        if status == 500:
            capture.assert_called_once_with(error)
        else:
            capture.assert_not_called()

    @pytest.mark.description("A failed upstream benchmark service request is a bad gateway, not a Tracker error.")
    async def test_benchmark_service_error_returns_bad_gateway(self, monkeypatch: MonkeyPatch) -> None:
        monkeypatch.setattr("sentry_sdk.capture_exception", lambda _exception: None)

        response = await benchmark_service_error_handler(
            MagicMock(), BenchmarkServiceError("upstream down", status_code=503)
        )

        assert response.status_code == 502
        assert json.loads(response.body) == {"detail": "Benchmark service request failed"}

    @pytest.mark.description(
        (
            "Downstream benchmark-service diagnostics are not reflected to callers.\n"
            "\n"
            "Test cases:\n"
            "- The endpoint retains its gateway-error status.\n"
            "- The downstream sentinel is absent from the stable response detail."
        )
    )
    async def test_fetch_benchmark_tasks_hides_downstream_error(self, monkeypatch: MonkeyPatch) -> None:
        sensitive_detail = "sensitive-downstream-provider-detail"

        async def _raise_downstream_error(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            raise BenchmarkServiceError(sensitive_detail)

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _raise_downstream_error)

        response = client.post(
            "/fetch-benchmark-tasks",
            json={"benchmark_name": "swebench", "dataset": "verified"},
        )

        assert response.status_code == 502
        assert response.json() == {"detail": "Failed to fetch task ids from benchmark service"}
        assert sensitive_detail not in response.text

    @pytest.mark.description("Fetching a run's tasks returns them from the benchmark service.")
    async def test_fetch_benchmark_tasks(
        self,
        monkeypatch: MonkeyPatch,
    ) -> None:
        async def _mock_verify_task_ids(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=["task_1", "task_2"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)

        response = client.post(
            "/fetch-benchmark-tasks",
            json={
                "benchmark_name": "swebench",
                "dataset": "verified",
            },
        )

        assert response.status_code == 200
        assert response.json() == {"task_ids": ["task_1", "task_2"]}

    @pytest.mark.description("A run start saves its tasks before dispatch and sets the queue fields.")
    @pytest.mark.parametrize(
        (
            "sandbox_queue_enabled",
            "provider_pool_id",
            "requested_priority",
            "expected_priority",
        ),
        [
            pytest.param(False, "shared-pool", None, None, id="queue-disabled-direct"),
            pytest.param(True, "shared-pool", None, 3, id="queued-default-priority"),
            pytest.param(True, "shared-pool", 0, 0, id="queued-explicit-zero-priority"),
            pytest.param(True, None, None, None, id="unmanaged-provider-direct"),
        ],
    )
    async def test_start_benchmark_persists_tasks_before_dispatch_and_sets_queue_fields(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
        sandbox_queue_enabled: bool,
        provider_pool_id: str | None,
        requested_priority: int | None,
        expected_priority: int | None,
    ) -> None:
        monkeypatch.setattr("main.SANDBOX_QUEUE_ENABLED", sandbox_queue_enabled, raising=False)
        provider: Mock | None = None
        if sandbox_queue_enabled:
            provider = Mock(admission_pool_id=provider_pool_id, close=AsyncMock())
            provider_config = Mock()
            provider_config.create_provider.return_value = provider
            monkeypatch.setattr("main.fetch_sandbox_provider_config", AsyncMock(return_value=provider_config))
        else:
            provider_config = Mock()
            provider_config.create_provider.side_effect = RuntimeError("provider admission must not run")
            monkeypatch.setattr("main.fetch_sandbox_provider_config", AsyncMock(return_value=provider_config))
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            priority=requested_priority,
        )

        async def _mock_verify_task_ids(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=["task_0", "task_1"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)

        response = client.post("/start-benchmark", json=request.model_dump(exclude={"concurrency"}))

        assert response.status_code == 200
        json_response = response.json()
        benchmark_row = database_session.get(Benchmark, UUID(json_response["benchmark_id"]))
        assert benchmark_row is not None
        assert benchmark_row.arguments.priority == expected_priority
        queued = expected_priority is not None
        assert (benchmark_row.arguments.queue_pool_id is not None) is queued

        task_rows = database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        assert {task_row.task_id for task_row in task_rows} == {"task_0", "task_1"}

        worker_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert {key: worker_request[key] for key in ("concurrency", "priority")} == {
            "concurrency": 5,
            "priority": expected_priority,
        }
        if provider is not None:
            provider.close.assert_awaited_once_with()

    @pytest.mark.description("Queued Daytona admission should load provider configuration through the secret store.")
    async def test_start_benchmark_queue_resolves_daytona_provider_from_secret_store(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
    ) -> None:
        monkeypatch.setattr("main.SANDBOX_QUEUE_ENABLED", True, raising=False)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 200
        benchmark_row = database_session.get(Benchmark, UUID(response.json()["benchmark_id"]))
        assert benchmark_row is not None
        assert benchmark_row.arguments.priority == 3
        assert benchmark_row.arguments.queue_pool_id is not None

    @pytest.mark.description("Starting a run whose provider secret is missing returns 404 that names the secret.")
    async def test_start_benchmark_reports_a_missing_provider_secret_as_not_existing(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
    ) -> None:
        async def missing(_self: object, _name: str) -> None:
            raise SecretNotFoundError("Secret 'provider-secret' does not exist")

        monkeypatch.setattr("main.SANDBOX_QUEUE_ENABLED", True, raising=False)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        monkeypatch.setattr("tracker.aws.secrets.SecretsManagerStore.get", missing)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 404, response.text
        assert response.json() == {"detail": "Secret 'provider-secret' does not exist"}

    @pytest.mark.description("A Modal run start validates provider credentials and skips queue admission.")
    @pytest.mark.parametrize(
        ("priority", "expected_status"),
        [
            pytest.param(None, 200, id="direct"),
            pytest.param(1, 400, id="priority-rejected"),
        ],
    )
    async def test_start_benchmark_modal_skips_queue_provider_resolution(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        priority: int | None,
        expected_status: int,
    ) -> None:
        monkeypatch.setattr("main.SANDBOX_QUEUE_ENABLED", True, raising=False)
        provider_config = Mock()
        provider_config.create_provider.side_effect = RuntimeError("Modal must not resolve queue admission")
        fetch = AsyncMock(return_value=provider_config)
        monkeypatch.setattr("main.fetch_sandbox_provider_config", fetch)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="modal",
            sandbox_provider_secret_name="ModalSecrets",
            priority=priority,
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == expected_status
        fetch.assert_awaited_once()
        if priority is None:
            assert response.json()["task_count"] == 1
        else:
            assert response.json() == {"detail": "Queue priority requires a sandbox provider configured for admission"}

    @pytest.mark.description("A run start with the Docker provider is rejected for AWS execution.")
    async def test_start_benchmark_rejects_docker_provider_for_aws_execution(
        self,
        contract: AgentContractRequest,
        database_session: Session,
    ) -> None:
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="docker",
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 400
        assert response.json() == {"detail": "AWS execution does not support the Docker sandbox provider"}
        assert not database_session.exec(select(Benchmark)).all()

    @pytest.mark.description("A failed start setup marks the saved run as a queue error.")
    async def test_start_benchmark_marks_persisted_queue_error_when_start_setup_fails(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        monkeypatch.setattr("main.SANDBOX_QUEUE_ENABLED", True, raising=False)
        provider_config = Mock()
        provider_config.create_provider.return_value = Mock(admission_pool_id="shared-pool", close=AsyncMock())
        monkeypatch.setattr("main.fetch_sandbox_provider_config", AsyncMock(return_value=provider_config))
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        monkeypatch.setattr(
            "main.copy_agent_to_benchmark",
            AsyncMock(side_effect=RuntimeError("copy failed")),
        )
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = TestClient(app, raise_server_exceptions=False).post(
            "/start-benchmark",
            json=request.model_dump(),
        )

        assert response.status_code == 500
        assert database_session.exec(select(Benchmark)).all() == []
        assert database_session.exec(select(Task)).all() == []

    @pytest.mark.description("Fetching tasks forwards the Tracker key only to the hosted service.")
    async def test_fetch_benchmark_tasks_forwards_tracker_key_only_to_hosted_origin(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        fake_access_keys: FakeAccessKeys,
    ) -> None:
        observed_headers: list[dict[str, str]] = []

        async def _mock_verify_task_ids(
            service_client: BenchmarkServiceClient,
            *_args: Any,
            **_kwargs: Any,
        ) -> VerifyTaskIdsResponse:
            observed_headers.append(dict(getattr(service_client, "_headers")))
            return VerifyTaskIdsResponse(task_ids=["task_1"])

        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", "benchmarks.vals.ai")
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)

        for service_url in (
            "https://swebench.benchmarks.vals.ai:443/path",
            "https://team.example",
        ):
            _save_service(database_session, service_url)
            response = client.post(
                "/fetch-benchmark-tasks", json={"benchmark_name": "swebench"}, headers={"X-Api-Key": "tracker-api-key"}
            )
            assert response.status_code == 200

        assert observed_headers[0]["X-Descope-Api-Key"] == "tracker-api-key"
        assert "X-Descope-Api-Key" not in observed_headers[1]
        assert fake_access_keys.created == []

    @pytest.mark.description("Fetching tasks with a login uses that login's key.")
    async def test_fetch_benchmark_tasks_keys_login_calls(
        self, monkeypatch: MonkeyPatch, fake_access_keys: FakeAccessKeys
    ) -> None:
        observed_headers: dict[str, str] = {}

        async def _mock_verify_task_ids(
            service_client: BenchmarkServiceClient, *_args: Any, **_kwargs: Any
        ) -> VerifyTaskIdsResponse:
            observed_headers.update(getattr(service_client, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_1"])

        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", "benchmarks.vals.ai")
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)

        response = client.post("/fetch-benchmark-tasks", json={"benchmark_name": "swebench"})

        assert response.status_code == 200, response.text
        assert observed_headers["X-Descope-Api-Key"] == "run-secret-K1"
        [created] = fake_access_keys.created
        assert created["expire_time"] <= time.time() + 600
        assert fake_access_keys.deleted == ["K1"]

    @pytest.mark.description(
        "Older clients and the dashboard still send X-Harness-* headers. Runs use the deployment's AWS."
    )
    def test_start_benchmark_ignores_caller_aws_headers(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
        database_session: Session,
    ) -> None:
        monkeypatch.setattr("main.SANDBOX_QUEUE_ENABLED", False)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post(
            "/start-benchmark",
            headers={"x-harness-aws-access-key-id": "caller-key", "x-harness-aws-secret-access-key": "caller-secret"},
            json=request.model_dump(mode="json"),
        )

        assert response.status_code == 200, response.text
        benchmark_row = database_session.get(Benchmark, UUID(response.json()["benchmark_id"]))
        assert benchmark_row is not None
        assert isinstance(benchmark_row.arguments, AWSBenchmarkArguments)
        assert benchmark_row.arguments.properties is not None
        assert benchmark_row.arguments.properties.s3_bucket == "test-bucket"

    @pytest.mark.description("A run start creates the run and returns its ID.")
    async def test_start_benchmark(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=10,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        async def _mock_verify_task_ids(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            return VerifyTaskIdsResponse(task_ids=[f"task_{i}" for i in range(500)])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 200
        json_response = response.json()

        benchmark_row = database_session.get(Benchmark, UUID(json_response["benchmark_id"]))
        assert benchmark_row

        assert benchmark_row.model_budget_binding is not None
        assert not benchmark_row.model_budget_binding.managed
        assert benchmark_row.arguments.model_copy(update={"agent_attempts": []}) == AWSBenchmarkArguments(
            properties=AWSResources(
                region="us-east-1",
                s3_bucket="test-bucket",
                log_group=f"test-log-group/tenants/{TEST_ORG_ID}",
                log_retention_days=30,
            ),
            contract=request.contract,
            concurrency=request.concurrency,
            task_ids=None,
            slice_str=None,
            sandbox_provider_secret_name="provider-secret",
        )

        assert isoparse(json_response["started_at"]) == benchmark_row.started_at.replace(tzinfo=timezone.utc)

        assert json_response["task_count"] == 500

        assert benchmark_row.executor_release_id == "test-release"
        assert benchmark_row.current_execution_release_id == "test-release"
        assert benchmark_row.executor_artifact_uri == "source:///test-release"
        assert benchmark_row.executor_artifact_digest == "a" * 64
        assert benchmark_row.executor_protocol_version == SUPPORTED_PROTOCOL_VERSION
        queued_call = mock_launcher.queued_calls[0]
        dispatch_id = UUID(queued_call["executor_dispatch_id"])
        dispatch = database_session.get(ExecutorDispatch, dispatch_id)
        assert dispatch is not None
        assert dispatch.benchmark_id == benchmark_row.id
        assert dispatch.kind == ExecutorDispatchKind.START
        assert dispatch.status == ExecutorDispatchStatus.QUEUED
        assert dispatch.executor_release_id == "test-release"
        assert dispatch.executor_artifact_uri == "source:///test-release"
        assert dispatch.executor_artifact_digest == "a" * 64
        assert dispatch.executor_protocol_version == SUPPORTED_PROTOCOL_VERSION
        assert queued_call["execution_context_json"]["verified_task_ids"] == [f"task_{i}" for i in range(500)]
        task_rows = database_session.exec(select(Task).where(Task.benchmark == benchmark_row.id)).all()
        assert len(task_rows) == 500
        assert all(task.started_at <= dispatch.created_at for task in task_rows)

        assert json_response["benchmark_name"] == request.benchmark_name
        assert json_response["agent_name"] == request.contract.name
        assert json_response["executor_release_id"] == "test-release"
        assert json_response["current_execution_release_id"] == "test-release"
        assert json_response["executor_artifact_digest"] == "a" * 64
        assert json_response["executor_protocol_version"] == SUPPORTED_PROTOCOL_VERSION
        assert json_response["concurrency"] == request.concurrency

    @pytest.mark.description(
        "A start against a custom service runs one health check and does not wake a hosted service."
    )
    def test_start_custom_service_checks_health_without_tracker_wake(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        _save_service(database_session, _SAVED_URL)
        wake = AsyncMock()
        health_check = AsyncMock()
        monkeypatch.setattr(main_module, "wake_benchmark_service", wake)
        monkeypatch.setattr(BenchmarkServiceClient, "health_check", health_check)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 200, response.text
        wake.assert_not_awaited()
        health_check.assert_awaited_once_with()

    @pytest.mark.description(
        "A hosted start outside a runner cluster runs one health check without calling ECS or recording a wake."
    )
    def test_start_outside_a_runner_cluster_checks_hosted_service_without_waking(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        monkeypatch.delenv("EXECUTOR_RUNNER_CLUSTER", raising=False)
        record_wake = Mock()
        aws = Mock()
        monkeypatch.setattr(service_capacity, "record_wake", record_wake)
        monkeypatch.setattr(service_capacity, "boto3", aws)
        health_check = AsyncMock()
        monkeypatch.setattr(BenchmarkServiceClient, "health_check", health_check)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 200, response.text
        health_check.assert_awaited_once_with()
        record_wake.assert_not_called()
        aws.client.assert_not_called()
        assert database_session.get(BenchmarkServiceWake, "swebench") is None

    @pytest.mark.description("The queued dispatch payload is encrypted and carries the run ID and verified task IDs.")
    @pytest.mark.parametrize("protocol_version", [SUPPORTED_PROTOCOL_VERSION])
    async def test_start_benchmark_seals_committed_dispatch_before_launch(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
        protocol_version: str,
    ) -> None:
        active_release = database_session.get(ExecutorRelease, "test-release")
        assert active_release is not None
        active_release.artifact_digest = "a" * 64
        active_release.protocol_version = protocol_version
        database_session.add(active_release)
        database_session.commit()

        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 200
        benchmark = database_session.get(Benchmark, UUID(response.json()["benchmark_id"]))
        assert benchmark is not None
        dispatch = database_session.exec(
            select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == benchmark.id)
        ).one()
        sealed = database_session.get(ExecutorDispatchPayload, dispatch.id)
        assert sealed is not None
        assert dispatch.status == ExecutorDispatchStatus.QUEUED
        assert benchmark.current_execution_release_id == dispatch.executor_release_id
        assert [
            task.task_id for task in database_session.exec(select(Task).where(Task.benchmark == benchmark.id)).all()
        ] == ["task_0"]
        envelope = mock_launcher.queued_calls[0]
        assert set(envelope) == {
            "execution_context_json",
            "telemetry_context_json",
            "executor_dispatch_id",
            "executor_release_id",
            "executor_artifact_uri",
            "executor_artifact_digest",
            "executor_protocol_version",
        }
        assert envelope["executor_dispatch_id"] == str(dispatch.id)
        assert envelope["executor_protocol_version"] == protocol_version
        assert envelope["telemetry_context_json"]["request_id"]
        assert isinstance(envelope["telemetry_context_json"]["trace_headers"], dict)
        assert b"task_0" not in sealed.ciphertext
        assert envelope["execution_context_json"]["benchmark_id"] == str(benchmark.id)
        assert envelope["execution_context_json"]["verified_task_ids"] == ["task_0"]

    @pytest.mark.description("A launch failure during start can be retried.")
    async def test_start_benchmark_launch_failure_is_retryable(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
    ) -> None:
        async def fail_launch(_dispatch: ExecutorDispatch) -> None:
            raise DefinitiveLaunchFailure("ECS rejected task")

        monkeypatch.setattr("main.launch_dispatch", fail_launch)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 503
        benchmark_id = UUID(response.json()["detail"]["benchmark_id"])
        benchmark = database_session.get(Benchmark, benchmark_id)
        dispatch = database_session.exec(
            select(ExecutorDispatch).where(ExecutorDispatch.benchmark_id == benchmark_id)
        ).one()
        task = database_session.exec(select(Task).where(Task.benchmark == benchmark_id)).one()
        assert response.json()["detail"] == {
            "message": "Executor dispatch enqueue acknowledgement failed; use Retry to continue",
            "benchmark_id": str(benchmark_id),
            "executor_dispatch_id": str(dispatch.id),
        }
        assert response.content == (
            b'{"detail":{"message":"Executor dispatch enqueue acknowledgement failed; use Retry to continue",'
            + f'"benchmark_id":"{benchmark_id}","executor_dispatch_id":"{dispatch.id}"}}}}'.encode()
        )
        assert benchmark is not None
        assert benchmark.status == BenchmarkStatus.ERROR
        assert dispatch.status == ExecutorDispatchStatus.FAILED
        assert task.status == TaskStatus.ERROR

    @pytest.mark.description("A superseded launch returns 409 with the exact error body.")
    async def test_start_benchmark_superseded_launch_returns_exact_409_body(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
    ) -> None:
        async def supersede_and_fail(dispatch: ExecutorDispatch) -> None:
            with Session(database_session.get_bind()) as session:
                persisted = session.get(ExecutorDispatch, dispatch.id)
                assert persisted is not None
                persisted.status = ExecutorDispatchStatus.FAILED
                session.add(persisted)
                session.commit()
            raise DefinitiveLaunchFailure("ECS rejected task after supersession")

        monkeypatch.setattr("main.launch_dispatch", supersede_and_fail)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        response = client.post("/start-benchmark", json=request.model_dump())
        assert response.status_code == 409
        assert response.content == b'{"detail":"Executor dispatch was superseded by a newer Retry"}'
        database_session.expire_all()
        dispatch = database_session.exec(select(ExecutorDispatch)).one()
        assert dispatch.status == ExecutorDispatchStatus.FAILED

    @pytest.mark.description("A run start is rejected without an active executor release.")
    async def test_start_benchmark_rejects_without_active_executor_release(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        admission = database_session.get(ExecutorAdmission, 1)
        assert admission is not None
        database_session.delete(admission)
        database_session.commit()
        copy_agent = AsyncMock(return_value=StoredObjectCopy(deletion_token="copy-version"))
        monkeypatch.setattr("main.copy_agent_to_benchmark", copy_agent)

        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 503
        assert response.json().get("detail") == "No active executor release is configured"
        copy_agent.assert_not_awaited()

    @pytest.mark.description("A payload failure on start rolls back and deletes the copy it created.")
    async def test_start_payload_failure_rolls_back_and_deletes_created_copy(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        copy_agent = AsyncMock(return_value=StoredObjectCopy(deletion_token="copy-version"))
        delete_agent_copy = AsyncMock()

        def fail_payload_build(*_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError("payload validation failed")

        monkeypatch.setattr(main_module, "copy_agent_to_benchmark", copy_agent)
        monkeypatch.setattr(main_module.S3ObjectStore, "delete", delete_agent_copy)
        monkeypatch.setattr(main_module, "_process_benchmark_kwargs", fail_payload_build)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = TestClient(app, raise_server_exceptions=False).post(
            "/start-benchmark",
            json=request.model_dump(),
        )

        assert response.status_code == 500
        assert database_session.exec(select(Benchmark)).all() == []
        assert database_session.exec(select(Task)).all() == []
        assert database_session.exec(select(ExecutorDispatch)).all() == []
        copy_call = copy_agent.await_args
        assert copy_call is not None
        copied_benchmark_id = copy_call.args[1]
        delete_agent_copy.assert_awaited_once_with(
            f"benchmarks/{copied_benchmark_id}/{contract.name}.zip",
            deletion_token="copy-version",
        )

    @pytest.mark.description("A lost commit acknowledgement on start keeps the saved copy.")
    async def test_start_commit_acknowledgement_failure_retains_durable_copy(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        copy_agent = AsyncMock(return_value=StoredObjectCopy(deletion_token="copy-version"))
        delete_agent_copy = AsyncMock()

        class LostAcknowledgementSession(Session):
            def commit(self) -> None:
                super().commit()
                raise RuntimeError("commit acknowledgement lost")

        monkeypatch.setattr(main_module, "copy_agent_to_benchmark", copy_agent)
        monkeypatch.setattr(main_module.S3ObjectStore, "delete", delete_agent_copy)
        monkeypatch.setattr(main_module, "Session", LostAcknowledgementSession)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=["task_0"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = TestClient(app, raise_server_exceptions=False).post(
            "/start-benchmark",
            json=request.model_dump(),
        )

        assert response.status_code == 500
        benchmark = database_session.exec(select(Benchmark)).one()
        dispatch = database_session.exec(select(ExecutorDispatch)).one()
        assert dispatch.benchmark_id == benchmark.id
        assert dispatch.status == ExecutorDispatchStatus.QUEUED
        delete_agent_copy.assert_not_awaited()

    @pytest.mark.description("A failed rollback on start keeps the copy.")
    async def test_start_rollback_failure_retains_copy(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        rollback = MagicMock(side_effect=RuntimeError("database connection lost"))
        verify_absent = MagicMock(side_effect=AssertionError("must not read after an uncertain rollback"))
        delete_agent_copy = AsyncMock()
        monkeypatch.setattr(database_session, "rollback", rollback)
        monkeypatch.setattr(main_module, "_start_admission_is_absent", verify_absent)
        monkeypatch.setattr(main_module.S3ObjectStore, "delete", delete_agent_copy)

        await main_module._rollback_failed_start_admission(  # pyright: ignore[reportPrivateUsage]
            database_session,
            benchmark_id=uuid4(),
            dispatch_id=uuid4(),
            created_copy=StoredObjectCopy(deletion_token="copy-version"),
            request=StartBenchmarkRequest(
                contract=contract,
                benchmark_name="swebench",
                sandbox_provider="daytona",
                sandbox_provider_secret_name="provider-secret",
            ),
            object_store=main_module.S3ObjectStore(_managed_test_runtime("test-bucket")),
        )

        rollback.assert_called_once_with()
        verify_absent.assert_not_called()
        delete_agent_copy.assert_not_awaited()

    @pytest.mark.description(
        "Starting a run against an unreachable benchmark service returns 502 that names the service and closes its client."
    )
    async def test_start_benchmark_returns_502_when_benchmark_service_is_unreachable(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
    ) -> None:
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=10,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        async def _mock_health_check(*_args: Any, **_kwargs: Any) -> None:
            raise httpx.ConnectError("Name or service not known")

        close_client = AsyncMock(side_effect=RuntimeError("close failed"))
        monkeypatch.setattr(BenchmarkServiceClient, "close", close_client)
        monkeypatch.setattr(BenchmarkServiceClient, "health_check", _mock_health_check)

        no_raise_client = TestClient(app, raise_server_exceptions=False)
        response = no_raise_client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 502
        expected_detail = "Benchmark service 'swebench' is not reachable"
        assert response.json().get("detail") == expected_detail
        close_client.assert_awaited_once()

    @pytest.mark.description(
        "The Tracker API key is sent as `X-Descope-Api-Key` to the hosted benchmark service and saved in the queued request."
    )
    @pytest.mark.parametrize(
        "custom_benchmark_service",
        [None, "https://swebench.benchmarks.vals.ai:443/path"],
    )
    async def test_start_benchmark_forwards_tracker_api_key_to_benchmark_service(
        self,
        custom_benchmark_service: str | None,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        observed_headers: dict[str, str] = {}

        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", "benchmarks.vals.ai")
        if custom_benchmark_service:
            _save_service(database_session, custom_benchmark_service)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=10,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        async def _mock_health_check(
            service_client: BenchmarkServiceClient, *_args: Any, **_kwargs: Any
        ) -> dict[str, str]:
            observed_headers.update(getattr(service_client, "_headers"))
            return {"status": "ok"}

        async def _mock_verify_task_ids(
            service_client: BenchmarkServiceClient, *_args: Any, **_kwargs: Any
        ) -> VerifyTaskIdsResponse:
            observed_headers.update(getattr(service_client, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        monkeypatch.setattr(BenchmarkServiceClient, "health_check", _mock_health_check)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)

        response = client.post(
            "/start-benchmark",
            json=request.model_dump(),
            headers={"X-Api-Key": "tracker-api-key"},
        )

        assert response.status_code == 200
        assert observed_headers["X-Descope-Api-Key"] == "tracker-api-key"

        queued_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued_request["service_headers"]["X-Descope-Api-Key"] == "tracker-api-key"

    def _hosted_start(self, monkeypatch: MonkeyPatch) -> dict[str, str]:
        observed_headers: dict[str, str] = {}
        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", "benchmarks.vals.ai")

        async def _mock_verify_task_ids(
            service_client: BenchmarkServiceClient, *_args: Any, **_kwargs: Any
        ) -> VerifyTaskIdsResponse:
            observed_headers.update(getattr(service_client, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)
        return observed_headers

    @staticmethod
    def _post_hosted_start(contract: AgentContractRequest, api_key: str | None = "caller-key") -> httpx.Response:
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        headers = {"X-Api-Key": api_key} if api_key else {}
        return client.post("/start-benchmark", json=request.model_dump(), headers=headers)

    @pytest.mark.description("A run start sends a run key instead of the caller's key.")
    async def test_start_benchmark_sends_a_run_key_instead_of_the_callers_key(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
        fake_access_keys: FakeAccessKeys,
        database_session: Session,
    ) -> None:
        observed_headers = self._hosted_start(monkeypatch)

        response = self._post_hosted_start(contract)

        assert response.status_code == 200, response.text
        [created] = fake_access_keys.created
        assert created["key_tenants"][0].tenant_id == "default"
        assert not created["key_tenants"][0].role_names
        assert "user_id" not in created
        assert created["custom_claims"] == {"valkyrie_run_key": True}
        assert created["expire_time"] == pytest.approx(time.time() + config.RUN_ACCESS_KEY_TTL_SECONDS, abs=60)
        assert observed_headers["X-Descope-Api-Key"] == "run-secret-K1"
        queued_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued_request["service_headers"]["X-Descope-Api-Key"] == "run-secret-K1"
        assert "caller-key" not in json.dumps(mock_launcher.queued_calls[0])
        [recorded] = database_session.exec(select(RunAccessKey)).all()
        assert (recorded.key_id, str(recorded.benchmark_id)) == ("K1", response.json()["benchmark_id"])
        assert fake_access_keys.deleted == []

    @pytest.mark.description("A failed start deletes its run key.")
    async def test_start_benchmark_deletes_the_run_key_when_the_start_fails(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        fake_access_keys: FakeAccessKeys,
        database_session: Session,
    ) -> None:
        self._hosted_start(monkeypatch)
        monkeypatch.setattr(
            BenchmarkServiceClient, "verify_task_ids", AsyncMock(side_effect=BenchmarkServiceError("service is down"))
        )

        response = self._post_hosted_start(contract)

        assert response.status_code == 502
        assert fake_access_keys.deleted == ["K1"]
        assert database_session.exec(select(RunAccessKey)).all() == []

    @pytest.mark.description("Login starts need descope management.")
    @pytest.mark.usefixtures("without_descope_management")
    async def test_login_starts_need_descope_management(
        self, contract: AgentContractRequest, monkeypatch: MonkeyPatch, database_session: Session
    ) -> None:
        self._hosted_start(monkeypatch)

        response = self._post_hosted_start(contract, api_key=None)

        assert response.status_code == 503
        assert "login sessions" in response.json()["detail"]
        assert database_session.exec(select(Benchmark)).all() == []

    @pytest.mark.description("A run start fails when no run key can be made.")
    async def test_start_benchmark_fails_without_a_run_key(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        fake_access_keys: FakeAccessKeys,
        database_session: Session,
    ) -> None:
        self._hosted_start(monkeypatch)
        fake_access_keys.fail_create = True

        response = self._post_hosted_start(contract)

        assert response.status_code == 503
        assert database_session.exec(select(Benchmark)).all() == []

    @pytest.mark.description(
        "A custom benchmark service never receives `X-Descope-Api-Key`, at start or in the queued request."
    )
    async def test_start_benchmark_does_not_forward_tracker_key_to_custom_service(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        observed_headers: dict[str, str] = {}
        _save_service(database_session, "https://team.example")
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        async def _mock_verify_task_ids(
            service_client: BenchmarkServiceClient,
            *_args: Any,
            **_kwargs: Any,
        ) -> VerifyTaskIdsResponse:
            observed_headers.update(getattr(service_client, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)

        response = client.post(
            "/start-benchmark",
            json=request.model_dump(),
            headers={"X-Api-Key": "tracker-api-key"},
        )

        assert response.status_code == 200
        assert "X-Descope-Api-Key" not in observed_headers
        queued_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert "X-Descope-Api-Key" not in queued_request["service_headers"]

    @pytest.mark.description("A run start keeps a custom service's Descope key.")
    async def test_start_benchmark_preserves_custom_service_descope_key(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        observed_headers: dict[str, str] = {}
        _save_service(
            database_session,
            "https://team.example",
            auth_header_name="X-Descope-Api-Key",
            auth_secret_name="TeamBenchmarkKey",
        )
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        async def _mock_verify_task_ids(
            service_client: BenchmarkServiceClient,
            *_args: Any,
            **_kwargs: Any,
        ) -> VerifyTaskIdsResponse:
            observed_headers.update(getattr(service_client, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        async def _mock_resolve_secrets(*_args: Any, **_kwargs: Any) -> dict[str, str]:
            return {"X-Descope-Api-Key": "custom-service-key"}

        monkeypatch.setattr(main_module, "resolve_secrets", _mock_resolve_secrets)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _mock_verify_task_ids)

        response = client.post(
            "/start-benchmark",
            json=request.model_dump(),
            headers={"X-Api-Key": "tracker-api-key"},
        )

        assert response.status_code == 200
        assert observed_headers["X-Descope-Api-Key"] == "custom-service-key"
        queued_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued_request["service_headers"]["X-Descope-Api-Key"] == "custom-service-key"

    @pytest.mark.description("A run start keeps the selected provider secret.")
    async def test_start_benchmark_keeps_selected_provider_secret(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=10,
            task_ids=None,
            sandbox_provider="modal",
            sandbox_provider_secret_name="ModalSecrets",
        )

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

        async def fetch_modal_secret(_self: object, name: str) -> dict[str, str]:
            return (
                {"MODAL_TOKEN_ID": "ak-test-id", "MODAL_TOKEN_SECRET": "as-test-secret"}
                if name == "ModalSecrets"
                else {}
            )

        monkeypatch.setattr(
            "tracker.aws.secrets.SecretsManagerStore.get",
            fetch_modal_secret,
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 200
        benchmark_row = database_session.get(Benchmark, UUID(response.json()["benchmark_id"]))
        assert benchmark_row
        assert benchmark_row.arguments.sandbox_provider == "modal"
        assert benchmark_row.arguments.sandbox_provider_secret_name == "ModalSecrets"

        queued_request = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued_request["sandbox_provider"] == "modal"
        assert queued_request["sandbox_provider_secret_name"] == "ModalSecrets"

    @pytest.mark.description(
        "Run status shows the last confirmed Budget pacing without requesting live Budget details."
    )
    @pytest.mark.parametrize("budget_paced_run", [True, False], indirect=True)
    def test_fetch_benchmark_shows_confirmed_budget_pacing(
        self,
        budget_paced_run: tuple[Benchmark, bool],
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark, enabled = budget_paced_run

        def unexpected_budget_request(*_args: object, **_kwargs: object) -> httpx.Response:
            pytest.fail("Ordinary run fetch must not contact Budget")

        monkeypatch.setattr(httpx, "post", unexpected_budget_request)

        response = client.get("/fetch-benchmark", params={"benchmark_id": str(benchmark.id)})

        assert response.status_code == 200, response.text
        assert response.json()["details"]["model_budget_uncapped"] is enabled
        assert response.json()["details"]["budget"] is None

    @pytest.mark.description(
        (
            "A run is returned with its details and progress, or 404 when it does not exist.\n"
            "\n"
            "Test cases:\n"
            "- Returns 200 OK.\n"
            "- Raising exception if benchmark row is not found.\n"
            "- Existing benchmark without discovered tasks returns empty progress.\n"
            "- Benchmark details are returned in the response.\n"
            "- Benchmark details are updated as benchmark progresses.\n"
            "- Run-level errors are returned only after the benchmark reaches ERROR."
        )
    )
    async def test_fetch_benchmark(
        self,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:

        query_params = {"benchmark_id": str(uuid4())}
        response = client.get("/fetch-benchmark", params=query_params)
        assert response.status_code == 404

        benchmark_row = example_benchmark_object
        benchmark_row.executor_release_id = "initial-release"
        benchmark_row.current_execution_release_id = "current-release"
        benchmark_row.executor_artifact_uri = "source:///initial-release"
        benchmark_row.executor_artifact_digest = "a" * 64
        benchmark_row.executor_protocol_version = "1"

        database_session.add(benchmark_row)
        database_session.commit()

        query_params = {"benchmark_id": str(benchmark_row.id)}
        response = client.get("/fetch-benchmark", params=query_params)

        assert response.status_code == 200

        details = response.json()["details"]
        assert details["total_tasks"] == 0
        assert details["finished_tasks"] == 0
        assert details["task_breakdown"] == {}

        task_rows = [Task(org_id=TEST_ORG_ID, task_id=f"task_{i}", benchmark=benchmark_row.id) for i in range(10)]
        database_session.add_all(task_rows)
        database_session.commit()

        query_params = {"benchmark_id": str(benchmark_row.id)}
        response = client.get("/fetch-benchmark", params=query_params)

        assert response.status_code == 200
        details = response.json().get("details")
        assert details

        assert details.get("status") == BenchmarkStatus.IN_PROGRESS
        assert details.get("total_tasks") == 10
        assert details.get("finished_tasks") == 0
        assert response.json().get("error_message") is None
        assert response.json()["executor_release_id"] == "initial-release"
        assert response.json()["current_execution_release_id"] == "current-release"
        assert response.json()["executor_artifact_digest"] == "a" * 64
        assert response.json()["executor_protocol_version"] == "1"

        for i, task_row in enumerate(task_rows[:9]):
            if i < 3:
                task_row.status = TaskStatus.IN_PROGRESS
            elif i < 6:
                task_row.status = TaskStatus.FINISHED

                evaluation_result_row = EvaluationResult(
                    org_id=TEST_ORG_ID,
                    task=task_row.id,
                    instance_id=str(uuid4()),
                    result={"finished": True},
                )

                database_session.add(evaluation_result_row)
            else:
                task_row.status = TaskStatus.ERROR
                database_session.add(
                    ErrorResult(
                        org_id=TEST_ORG_ID,
                        task=task_row.id,
                        error_message="Error occurred during task execution or evaluation",
                    )
                )

            database_session.add(task_row)

        database_session.commit()

        query_params = {"benchmark_id": str(benchmark_row.id)}
        response = client.get("/fetch-benchmark", params=query_params)
        details = response.json().get("details")
        assert details

        assert details.get("total_tasks") and details["total_tasks"] == 10
        assert details.get("finished_tasks") and details["finished_tasks"] == 6

        final_evaluation_row = FinalEvaluation(
            org_id=TEST_ORG_ID,
            benchmark=benchmark_row.id,
            final_score=83.25,
            properties={},
        )
        database_session.add(final_evaluation_row)
        database_session.commit()
        database_session.expire_all()

        response = client.get("/fetch-benchmark", params=query_params)

        assert response.status_code == 200
        assert response.json().get("final_score") == 83.25

        benchmark_row.status = BenchmarkStatus.ERROR
        benchmark_row.error_message = "Dominant task error affecting 10/10 tasks"
        database_session.add(benchmark_row)
        database_session.commit()

        response = client.get("/fetch-benchmark", params=query_params)

        assert response.status_code == 200
        assert response.json().get("error_message") == "Dominant task error affecting 10/10 tasks"

    @pytest.mark.description(
        (
            "Results grow as tasks complete, and the final evaluation appears only once the run finishes.\n"
            "\n"
            "Test cases:\n"
            "- 404 on invalid benchmark id.\n"
            "- Final evaluation is omitted if benchmark has not finished yet.\n"
            "- Evaluation results are returned as the tasks are being completed.\n"
            "- Works when no tasks are completed.\n"
            "- Base fields are included within response.\n"
            "- Tasks stopped field is populated when we stop the benchmark.\n"
            "- Task errors field is populated when we encounter an error."
        )
    )
    async def test_retrieve_results(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:

        query_params = {"benchmark_id": str(uuid4())}
        response = client.get("/retrieve-results", params=query_params)
        assert response.status_code == 404

        benchmark_row = example_benchmark_object
        database_session.add(benchmark_row)
        database_session.commit()

        query_params = {"benchmark_id": str(benchmark_row.id)}
        response = client.get("/retrieve-results", params=query_params)
        assert response.status_code == 200
        response_json = response.json()

        assert response_json.get("benchmark_name") == benchmark_row.name
        assert response_json.get("status") == benchmark_row.status

        assert response_json.get("final_evaluation") is None

        assert response_json.get("evaluation_results") == {}

        task_rows = [
            Task(org_id=TEST_ORG_ID, task_id=f"task_{i}", benchmark=benchmark_row.id, status=TaskStatus.FINISHED)
            for i in range(10)
        ]
        evaluation_result_rows = [
            EvaluationResult(org_id=TEST_ORG_ID, task=task_row.id, instance_id=str(uuid4()), result={"finished": True})
            for task_row in task_rows
        ]
        database_session.add_all(task_rows)
        database_session.add_all(evaluation_result_rows)
        database_session.commit()

        response = client.get("/retrieve-results", params=query_params)
        assert response.status_code == 200

        response_json = FinalViewResponse(**response.json()).model_dump(exclude_none=True)

        assert response_json.get("evaluation_results")
        assert len(response_json.get("evaluation_results", {})) == 10

        assert "tasks_stopped" not in response_json
        assert "task_errors" not in response_json

        database_session.refresh(benchmark_row)
        benchmark_row.status = BenchmarkStatus.FINISHED
        database_session.add(benchmark_row)
        database_session.commit()

        final_evaluation_row = FinalEvaluation(
            org_id=TEST_ORG_ID,
            benchmark=benchmark_row.id,
            final_score=100,
            properties={"resolved_tasks": [], "unresolved_tasks": []},
        )
        database_session.add(final_evaluation_row)
        database_session.commit()

        response = client.get("/retrieve-results", params=query_params)
        assert response.status_code == 200
        response_json = response.json()

        assert response_json.get("final_evaluation")
        assert response_json.get("final_evaluation").get("final_score") == 100

        benchmark_row.status = BenchmarkStatus.STOPPED
        database_session.add(benchmark_row)
        database_session.commit()

        task_rows = [
            Task(org_id=TEST_ORG_ID, task_id=f"task_{i}", benchmark=benchmark_row.id, status=TaskStatus.STOPPED)
            for i in range(11, 21)
        ]
        database_session.add_all(task_rows)
        database_session.commit()

        response = client.get("/retrieve-results", params=query_params)
        assert response.status_code == 200
        response_json = response.json()

        assert response_json.get("tasks_stopped") == 10
        assert len(response_json.get("evaluation_results")) == 10

        error_message = "Error occurred during task execution or evaluation"
        task_rows = [
            Task(
                org_id=TEST_ORG_ID,
                task_id=f"task_{i}",
                benchmark=benchmark_row.id,
                status=TaskStatus.ERROR,
            )
            for i in range(22, 24)
        ]
        database_session.add_all(task_rows)
        database_session.flush()
        database_session.add(
            ErrorResult(
                org_id=TEST_ORG_ID,
                task=task_rows[0].id,
                error_message=error_message,
            )
        )
        database_session.commit()

        response = client.get("/retrieve-results", params=query_params)
        assert response.status_code == 200
        response_json = response.json()

        assert response_json.get("tasks_stopped") == 10
        assert len(response_json.get("evaluation_results")) == 10
        assert response_json.get("final_evaluation")

        assert response_json.get("task_errors")
        assert len(response_json.get("task_errors")) == 2

        assert response_json.get("task_errors").get("task_22") == error_message

        assert response_json.get("task_errors").get("task_23") == "No error message was provided"

        observed_headers: dict[str, str] = {}
        observed_results: dict[str, Any] = {}

        async def _mock_final_score(client: BenchmarkServiceClient, **kwargs: Any) -> FinalScoreResponse:
            observed_headers.update(getattr(client, "_headers"))
            observed_results.clear()
            observed_results.update(kwargs["evaluation_results"])
            ids = list(kwargs["evaluation_results"].keys())
            return FinalScoreResponse(tasks_evaluated=ids, final_score=len(ids), metadata={})

        monkeypatch.setattr(BenchmarkServiceClient, "final_score", _mock_final_score)
        response = client.get(
            "/retrieve-results",
            params=[("benchmark_id", str(benchmark_row.id)), ("task_ids", "task_1"), ("task_ids", "task_3")],
            headers={"X-Api-Key": "tracker-api-key"},
        )
        assert response.status_code == 200
        body = response.json()
        assert set(body["evaluation_results"]) == {"task_1", "task_3"}
        assert body["final_evaluation"]["final_score"] == 2.0
        assert observed_headers["X-Descope-Api-Key"] == "tracker-api-key"

        response = client.get(
            "/retrieve-results",
            params=[("benchmark_id", str(benchmark_row.id)), ("task_ids", "task_1"), ("task_ids", "task_11")],
            headers={"X-Api-Key": "tracker-api-key"},
        )
        assert response.status_code == 200
        assert observed_results.keys() == {"task_1", "task_11"}
        assert observed_results["task_11"] is None
        assert response.json()["final_evaluation"]["final_score"] == 2.0

    @pytest.mark.description("Run results keep the accounting summary inside the task breakdown.")
    async def test_retrieve_results_keeps_accounting_summary_inside_task_breakdown(
        self,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        benchmark = example_benchmark_object
        breakdown = TaskBreakdown(
            sandbox_build_duration=1.0,
            agent_run_duration=2.0,
            evaluation_run_duration=3.0,
            sandbox_run_duration=4.0,
            accounting_id="accounting-session",
            base_generation_allowance_seconds=300.0,
            cumulative_time_credit_cap_seconds=120.0,
            external_service_overhead_seconds=45.0,
            external_service_credit_applied_seconds=45.0,
            external_service_credit_revision=2,
            generation_elapsed_seconds=20.0,
        )
        task = Task(
            org_id=TEST_ORG_ID,
            task_id="task-with-accounting",
            benchmark=benchmark.id,
            status=TaskStatus.FINISHED,
            task_breakdown=breakdown.id,
        )
        result = EvaluationResult(
            org_id=TEST_ORG_ID,
            task=task.id,
            instance_id=str(uuid4()),
            result={"finished": True},
        )
        database_session.add_all([benchmark, breakdown, task, result])
        database_session.commit()

        response = client.get(
            "/retrieve-results",
            params={"benchmark_id": str(benchmark.id)},
        )

        assert response.status_code == 200
        body = response.json()
        assert set(body) == set(FinalViewResponse.model_fields)
        assert body["evaluation_results"][task.task_id] == {
            "finished": True,
            "agent_caused_exit_reason": None,
            "task_breakdown": {
                "sandbox_build_duration": 1.0,
                "agent_run_duration": 2.0,
                "evaluation_run_duration": 3.0,
                "sandbox_run_duration": 4.0,
                "accounting_id": "accounting-session",
                "base_generation_allowance_seconds": 300.0,
                "cumulative_time_credit_cap_seconds": 120.0,
                "external_service_overhead_seconds": 45.0,
                "external_service_credit_applied_seconds": 45.0,
                "external_service_credit_revision": 2,
                "generation_elapsed_seconds": 20.0,
            },
            "attempts": 1,
        }

    @pytest.mark.description(
        (
            "Preview retrieval archives the canonical result, overwrites it, and runs the callback.\n"
            "\n"
            "Test cases:\n"
            "- Preview mode enables S3 without an explicit S3 query parameter.\n"
            "- An existing canonical result is copied under archive/ before being overwritten.\n"
            "- Unfinished tasks remain in the score input with a null result.\n"
            "- A configured Lambda receives the completion payload plus ``preview``.\n"
            "- A preview without a Lambda or an existing result can score an unfinished task subset.\n"
            "- Unknown IDs reject the whole request before scoring, S3 writes, or callback invocation.\n"
            "- The request releases its database connection before scoring and every S3 call."
        )
    )
    async def test_preview_results_archives_then_overwrites_canonical_result(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.arguments.lambda_function = "vals-format-lambda"
        finished_task = Task(
            org_id=TEST_ORG_ID,
            task_id="finished-task",
            benchmark=benchmark_row.id,
            status=TaskStatus.FINISHED,
        )
        pending_task = Task(
            org_id=TEST_ORG_ID,
            task_id="pending-task",
            benchmark=benchmark_row.id,
            status=TaskStatus.PENDING,
        )
        database_session.add_all([benchmark_row, finished_task, pending_task])
        database_session.flush()
        database_session.add(
            EvaluationResult(
                org_id=TEST_ORG_ID,
                task=finished_task.id,
                instance_id=str(uuid4()),
                result={"score": 1},
            )
        )
        database_session.commit()

        request_sessions: list[Session] = []

        def _capture_request_session() -> Generator[Session, None, None]:
            with Session(database_session.get_bind(), expire_on_commit=False) as request_session:
                request_sessions.append(request_session)
                yield request_session

        monkeypatch.setitem(app.dependency_overrides, get_session, _capture_request_session)

        def _assert_connection_released() -> None:
            assert not request_sessions[-1].in_transaction()

        canonical_key = f"benchmarks/{benchmark_row.id}/{benchmark_row.name}.json"
        observed_results: dict[str, Any] = {}
        uploaded_keys: list[str] = []
        copied: list[tuple[str, str]] = []
        lambda_payloads: list[dict[str, Any]] = []
        canonical_exists = True
        stored_view_unchanged = False

        async def _mock_final_score(_client: BenchmarkServiceClient, **kwargs: Any) -> FinalScoreResponse:
            _assert_connection_released()
            observed_results.update(kwargs["evaluation_results"])

            return FinalScoreResponse(tasks_evaluated=list(observed_results), final_score=0.5, metadata={})

        async def _mock_s3_object_exists(s3_key: str, _aws_runtime: AWSRuntime) -> bool:
            _assert_connection_released()
            assert s3_key == canonical_key

            return canonical_exists

        async def _mock_copy_s3_object(source_key: str, dest_key: str, _aws_runtime: AWSRuntime) -> str | None:
            _assert_connection_released()
            copied.append((source_key, dest_key))

            return None

        async def _mock_upload_final_view(
            _final_view: FinalViewResponse,
            _object_store: ObjectStore,
        ) -> str:
            _assert_connection_released()
            uploaded_keys.append(canonical_key)

            return canonical_key

        async def _mock_stored_final_view_key(
            _final_view: FinalViewResponse,
            _object_store: ObjectStore,
        ) -> str | None:
            _assert_connection_released()

            return canonical_key if stored_view_unchanged else None

        async def _mock_create_presigned_url(
            s3_key: str,
            _aws_runtime: AWSRuntime,
            expiration: int = 86400,
        ) -> str:
            return f"https://download.example/{s3_key}?expires={expiration}"

        async def _mock_invoke_lambda(
            _clients: object,
            _function_name: str,
            payload: dict[str, Any],
            config: object,
        ) -> dict[str, Any]:
            lambda_payloads.append(payload)

            return {"statusCode": 200}

        monkeypatch.setattr(BenchmarkServiceClient, "final_score", _mock_final_score)
        monkeypatch.setattr(main_module, "s3_object_exists", _mock_s3_object_exists)
        monkeypatch.setattr(main_module, "copy_s3_object", _mock_copy_s3_object)
        monkeypatch.setattr(main_module, "upload_final_view", _mock_upload_final_view)
        monkeypatch.setattr(main_module, "create_presigned_url", _mock_create_presigned_url)
        monkeypatch.setattr(main_module, "invoke_lambda", _mock_invoke_lambda)
        monkeypatch.setattr(main_module, "stored_final_view_key", _mock_stored_final_view_key)

        for task_ids in [["unknown-task"], ["pending-task", "unknown-task"]]:
            invalid_response = client.get(
                "/preview-results",
                params=[("benchmark_id", str(benchmark_row.id)), *[("task_ids", task_id) for task_id in task_ids]],
            )

            assert invalid_response.status_code == 400
            assert invalid_response.json()["detail"] == "Task IDs not found in this run: unknown-task"
            assert observed_results == {}
            assert copied == []
            assert uploaded_keys == []
            assert lambda_payloads == []

        response = client.get(
            "/preview-results",
            params={"benchmark_id": str(benchmark_row.id)},
        )

        assert response.status_code == 200
        body = response.json()
        assert body["s3_url"] == f"s3://test-bucket/{canonical_key}"
        assert uploaded_keys == [canonical_key]
        assert len(copied) == 1
        source_key, archive_key = copied[0]
        assert source_key == canonical_key
        assert re.fullmatch(
            rf"benchmarks/{benchmark_row.id}/archive/\d{{8}}T\d{{12}}Z/{re.escape(benchmark_row.name)}\.json",
            archive_key,
        )
        assert observed_results == {"finished-task": {"score": 1}, "pending-task": None}
        assert lambda_payloads[0]["benchmark_id"] == str(benchmark_row.id)
        assert lambda_payloads[0]["benchmark_name"] == benchmark_row.name
        assert lambda_payloads[0]["bucket"] == "test-bucket"
        assert lambda_payloads[0]["preview"] is True
        assert "places_where_result_data_is" not in lambda_payloads[0]
        assert "output_key" not in lambda_payloads[0]
        assert "contract" in lambda_payloads[0]

        stored_view_unchanged = True
        unchanged_response = client.get("/preview-results", params={"benchmark_id": str(benchmark_row.id)})

        assert unchanged_response.status_code == 200
        assert unchanged_response.json()["s3_url"] == f"s3://test-bucket/{canonical_key}"
        assert uploaded_keys == [canonical_key]
        assert len(copied) == 1
        assert len(lambda_payloads) == 2
        stored_view_unchanged = False
        lambda_payloads.pop()

        benchmark_row.arguments = benchmark_row.arguments.model_copy(update={"lambda_function": None})
        database_session.add(benchmark_row)
        database_session.commit()
        observed_results.clear()
        canonical_exists = False

        subset_response = client.get(
            "/preview-results",
            params=[
                ("benchmark_id", str(benchmark_row.id)),
                ("task_ids", "pending-task"),
            ],
        )

        assert subset_response.status_code == 200
        assert observed_results == {"pending-task": None}
        assert uploaded_keys == [canonical_key, canonical_key]
        assert len(copied) == 1
        assert len(lambda_payloads) == 1

    @pytest.mark.description("A read-only credential can read results but cannot export them to S3.")
    def test_read_only_results(
        self, monkeypatch: MonkeyPatch, database_session: Session, example_benchmark_object: Benchmark
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()
        identity = RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"), read_only=True)
        monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: identity)
        params = {"benchmark_id": str(example_benchmark_object.id)}

        assert client.get("/retrieve-results", params=params).status_code == 200
        for value in ("true", "1", "yes"):
            assert client.get("/retrieve-results", params={**params, "s3": value}).status_code == 403
        assert client.get("/preview-results", params={**params, "task_ids": "task_0"}).status_code == 403

    @pytest.mark.description(
        "S3 retrieval releases its database connection before uploading and presigning the final view."
    )
    async def test_retrieve_results_s3_releases_connection_before_upload(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()
        request_sessions: list[Session] = []
        uploaded: list[str] = []

        def _capture_request_session() -> Generator[Session, None, None]:
            with Session(database_session.get_bind(), expire_on_commit=False) as request_session:
                request_sessions.append(request_session)
                yield request_session

        async def _mock_upload_final_view(final_view: FinalViewResponse, _object_store: ObjectStore) -> str:
            assert not request_sessions[-1].in_transaction()
            uploaded.append(final_view.benchmark_name)

            return "benchmarks/result.json"

        async def _mock_create_presigned_url(s3_key: str, _aws_runtime: AWSRuntime, expiration: int = 86400) -> str:
            assert not request_sessions[-1].in_transaction()

            return f"https://download.example/{s3_key}?expires={expiration}"

        monkeypatch.setitem(app.dependency_overrides, get_session, _capture_request_session)
        monkeypatch.setattr(main_module, "upload_final_view", _mock_upload_final_view)
        monkeypatch.setattr(main_module, "create_presigned_url", _mock_create_presigned_url)

        response = client.get(
            "/retrieve-results", params={"benchmark_id": str(example_benchmark_object.id), "s3": True}
        )

        assert response.status_code == 200, response.text
        assert uploaded == [example_benchmark_object.name]

    @pytest.mark.description("Run results are blocked when a saved internal destination is reached from outside.")
    async def test_retrieve_results_blocks_external_persisted_internal_destination(
        self,
        example_benchmark_object: Benchmark,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        example_benchmark_object.custom_benchmark_service = "http://service.internal:8001"
        database_session.add(example_benchmark_object)
        database_session.add(Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=example_benchmark_object.id))
        database_session.commit()
        monkeypatch.setattr(main_module, "AUTH_REQUIRED", True)

        response = client.get(
            "/retrieve-results",
            params=[
                ("benchmark_id", str(example_benchmark_object.id)),
                ("task_ids", "task_0"),
            ],
        )

        assert response.status_code == 403
        assert response.json() == {"detail": "Custom benchmark destination is not allowed"}

    @pytest.mark.description("Run results do not forward the Tracker key to a legacy custom service.")
    async def test_retrieve_results_does_not_forward_tracker_key_to_legacy_named_custom_service(
        self,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        benchmark_row = example_benchmark_object
        benchmark_row.name = "terminal_bench"
        benchmark_row.custom_benchmark_service = "https://team.example"
        task_row = Task(
            org_id=TEST_ORG_ID,
            task_id="task_1",
            benchmark=benchmark_row.id,
            status=TaskStatus.FINISHED,
        )
        database_session.add_all(
            [
                benchmark_row,
                task_row,
                EvaluationResult(
                    org_id=TEST_ORG_ID,
                    task=task_row.id,
                    instance_id=str(uuid4()),
                    result={"finished": True},
                ),
            ]
        )
        database_session.commit()

        observed_headers: dict[str, str] = {}

        async def _mock_final_score(service_client: BenchmarkServiceClient, **kwargs: Any) -> FinalScoreResponse:
            observed_headers.update(getattr(service_client, "_headers"))
            task_ids = list(kwargs["evaluation_results"])
            return FinalScoreResponse(tasks_evaluated=task_ids, final_score=len(task_ids), metadata={})

        monkeypatch.setattr(BenchmarkServiceClient, "final_score", _mock_final_score)
        response = client.get(
            "/retrieve-results",
            params=[("benchmark_id", str(benchmark_row.id)), ("task_ids", "task_1")],
            headers={"X-Api-Key": "tracker-api-key"},
        )

        assert response.status_code == 200
        assert response.json()["final_evaluation"]["final_score"] == 1.0
        assert "X-Descope-Api-Key" not in observed_headers

    @pytest.mark.description("A task ID the benchmark service rejects returns 400 with the service's reason.")
    @pytest.mark.parametrize(
        ("error", "status_code", "detail"),
        [
            (
                BenchmarkServiceError(
                    'Verify task ids failed with status code 400, response: {"detail":"Task ID not found: typo"}',
                    status_code=400,
                    detail="Task ID not found: typo",
                ),
                400,
                "Task ID not found: typo",
            ),
            (
                BenchmarkServiceError("Verify task ids failed", status_code=404, detail="Unknown dataset: typo"),
                400,
                "Unknown dataset: typo",
            ),
            (
                BenchmarkServiceError(
                    'Verify task ids failed with status code 422, response: {"detail":[{"msg":"bad"}]}',
                    status_code=422,
                    detail=[{"msg": "bad"}],
                ),
                400,
                "Benchmark service rejected the task IDs",
            ),
            (
                BenchmarkServiceError("Verify task ids failed with status code 403, response: <html>", status_code=403),
                400,
                "Benchmark service rejected the task IDs",
            ),
            (
                BenchmarkServiceError("Verify task ids failed with status code 429, response: busy", status_code=429),
                502,
                "Failed to verify task ids",
            ),
            (
                BenchmarkServiceError("Verify task ids failed with status code 503, response: down", status_code=503),
                502,
                "Failed to verify task ids",
            ),
        ],
        ids=[
            "rejected-with-detail",
            "detail-without-body",
            "non-string-detail",
            "rejected-without-detail",
            "rate-limited",
            "unavailable",
        ],
    )
    async def test_start_maps_rejected_task_ids_to_400(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        error: BenchmarkServiceError,
        status_code: int,
        detail: str,
    ) -> None:
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", AsyncMock(side_effect=error))
        row_count_before = len(database_session.exec(select(Benchmark)).all())

        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=10,
            task_ids=["typo"],
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == status_code
        assert response.json() == {"detail": detail}
        assert len(database_session.exec(select(Benchmark)).all()) == row_count_before

    @pytest.mark.description("A failed pre-flight check returns 502 with the error and creates no run.")
    @pytest.mark.parametrize(
        "error",
        [BenchmarkServiceError("Error verifying task ids"), json.JSONDecodeError("Expecting value", "", 0)],
        ids=["service-error", "malformed-response"],
    )
    async def test_benchmark_error_handling(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        error: Exception,
    ) -> None:

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", AsyncMock(side_effect=error))

        row_count_before = len(database_session.exec(select(Benchmark)).all())

        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=10,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 502
        assert response.json() == {"detail": "Failed to verify task ids"}
        assert "Error verifying task ids" not in response.text

        row_count_after = len(database_session.exec(select(Benchmark)).all())
        assert row_count_after == row_count_before

    @pytest.mark.description(
        (
            "Runs can be listed with filters and ordering, along with a total count.\n"
            "\n"
            "Test cases:\n"
            "- Fetch using no filters all all, returns 5 benchmarks with total count.\n"
            "- Can fetch using contract name, benchmark name and status.\n"
            "- Can order by started at.\n"
            "- Edge cases with no benchmarks found."
        )
    )
    async def test_fetch_benchmarks(self, database_session: Session, example_benchmark_object: Benchmark) -> None:

        fetch_benchmarks_request = FetchBenchmarksRequest()

        response = client.get(
            "/fetch-benchmarks", params=fetch_benchmarks_request.model_dump(exclude_none=True, mode="json")
        )
        assert response.status_code == 200
        response_json = response.json()
        assert response_json.get("benchmarks") == []
        assert response_json.get("total_count") == 0

        example_benchmark_object.executor_release_id = "initial-release"
        example_benchmark_object.current_execution_release_id = "current-release"
        example_benchmark_object.executor_artifact_uri = "source:///initial-release"
        example_benchmark_object.executor_artifact_digest = "a" * 64
        example_benchmark_object.executor_protocol_version = "1"
        database_session.add(example_benchmark_object)
        database_session.commit()

        fetch_benchmarks_request.benchmark_name = [str(uuid4())]

        response = client.get(
            "/fetch-benchmarks", params=fetch_benchmarks_request.model_dump(exclude_none=True, mode="json")
        )
        assert response.status_code == 200
        response_json = response.json()
        assert response_json.get("benchmarks") == []
        assert response_json.get("total_count") == 0

        benchmark_rows = [
            Benchmark(org_id=TEST_ORG_ID, id=uuid4(), name="swebench", arguments=example_benchmark_object.arguments)
            for _ in range(4)
        ]
        for benchmark_row in benchmark_rows:
            database_session.add(benchmark_row)
            database_session.commit()

        unique_contract = AgentContractRequest(
            name="terminus_2",
            install_cmd="echo installing dependencies...",
            run_cmd="echo running agent...",
        )
        unique_benchmark = Benchmark(
            org_id=TEST_ORG_ID,
            name="terminal_bench",
            arguments=AWSBenchmarkArguments(
                contract=unique_contract,
                concurrency=5,
                task_ids=None,
                slice_str=None,
                dataset="terminal-bench-2.1",
            ),
        )
        database_session.add(unique_benchmark)
        database_session.commit()

        fetch_benchmarks_request.benchmark_name = ["swebench"]
        fetch_benchmarks_request.agent_name = ["dummy"]
        fetch_benchmarks_request.status = [BenchmarkStatus.IN_PROGRESS]

        response = client.get(
            "/fetch-benchmarks", params=fetch_benchmarks_request.model_dump(exclude_none=True, mode="json")
        )
        assert response.status_code == 200
        response_json = response.json()
        assert response_json.get("total_count") == 5
        assert len(response_json.get("benchmarks")) == 5

        expected_fields = set(BenchmarkTableRow.model_fields.keys())
        for row in response_json["benchmarks"]:
            assert set(row.keys()) == expected_fields

        persisted_row = next(
            row for row in response_json["benchmarks"] if row["id"] == str(example_benchmark_object.id)
        )
        assert persisted_row["executor_release_id"] == "initial-release"
        assert persisted_row["current_execution_release_id"] == "current-release"
        assert persisted_row["executor_artifact_digest"] == "a" * 64
        assert persisted_row["executor_protocol_version"] == "1"

        fetch_benchmarks_request.benchmark_name = None  # type: ignore[assignment]
        fetch_benchmarks_request.agent_name = None  # type: ignore[assignment]
        fetch_benchmarks_request.status = None  # type: ignore[assignment]

        response = client.get(
            "/fetch-benchmarks", params=fetch_benchmarks_request.model_dump(exclude_none=True, mode="json")
        )
        assert response.status_code == 200
        response_json = response.json()

        assert response_json.get("total_count") == 6
        assert len(response_json.get("benchmarks")) == 6

        unique_benchmark.status = BenchmarkStatus.FINISHED
        database_session.add(unique_benchmark)
        database_session.commit()

        fetch_benchmarks_request.status = [BenchmarkStatus.FINISHED]

        response = client.get(
            "/fetch-benchmarks", params=fetch_benchmarks_request.model_dump(exclude_none=True, mode="json")
        )
        assert response.status_code == 200
        response_json = response.json()

        assert response_json.get("total_count") == 1
        assert len(response_json.get("benchmarks")) == 1

        example_benchmark_object.status = BenchmarkStatus.ERROR
        example_benchmark_object.error_message = "Dominant task error"
        database_session.add(example_benchmark_object)
        database_session.commit()

        fetch_benchmarks_request.status = [BenchmarkStatus.ERROR]
        response = client.get(
            "/fetch-benchmarks", params=fetch_benchmarks_request.model_dump(exclude_none=True, mode="json")
        )
        assert response.status_code == 200
        response_json = response.json()
        assert response_json.get("total_count") == 1
        assert response_json["benchmarks"][0]["error_message"] == "Dominant task error"

    @pytest.mark.description("A run start limits secret names to the organization.")
    @pytest.mark.parametrize(
        ("org_name", "provider_secret", "contract_secret", "expected_status"),
        [
            ("acme.example", "valkyrie/tenants/00000000-0000-4000-8000-000000000002/daytona", None, 404),
            ("acme.example", "daytona", "valkyrie/tenants/00000000-0000-4000-8000-000000000002/keys", 404),
            ("acme.example", f"valkyrie/tenants/{TEST_ORG_ID}/daytona", f"valkyrie/tenants/{TEST_ORG_ID}/keys", 200),
            ("acme.example", "daytona", "keys", 200),
            ("partner-acme", "SharedDaytonaSecrets", "SharedModelSecrets", 200),
            ("internal.example", "SharedDaytonaSecrets", "SharedModelSecrets", 200),
            (
                "internal.example",
                "SharedDaytonaSecrets",
                "valkyrie/tenants/00000000-0000-4000-8000-000000000002/keys",
                404,
            ),
        ],
        ids=[
            "other-org-provider",
            "other-org-contract",
            "own-prefix",
            "short-names",
            "listed-prefix",
            "listed-tenant",
            "listed-tenant-other-org",
        ],
    )
    def test_start_benchmark_limits_secret_names_to_the_organization(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        org_name: str,
        provider_secret: str,
        contract_secret: str | None,
        expected_status: int,
    ) -> None:
        monkeypatch.setattr(main_module, "AUTH_REQUIRED", True)
        monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "internal.example,partner-*")
        monkeypatch.setattr("main.SANDBOX_QUEUE_ENABLED", False)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        org = Org(id=TEST_ORG_ID, name=org_name, storage_key="test-bucket")
        monkeypatch.setitem(app.dependency_overrides, get_current_runner, lambda: RequestIdentity(org=org))
        database_session.merge(OrgProviderSecret(org_id=TEST_ORG_ID, provider="daytona", secret_name=provider_secret))
        database_session.commit()
        secrets = {"MODEL_KEY": contract_secret} if contract_secret else {}
        request = StartBenchmarkRequest(
            contract=contract.model_copy(update={"secrets": secrets}), benchmark_name="swebench"
        )

        response = client.post("/start-benchmark", json=request.model_dump(mode="json"))

        assert response.status_code == expected_status, response.text
        if expected_status == 404:
            assert "does not exist" in response.json()["detail"]

    @pytest.mark.description(
        "A run with no provider flags uses the provider, tenant secret, and service URL saved in Tracker settings."
    )
    @pytest.mark.parametrize(
        ("user_id", "fields", "expected"),
        [
            pytest.param("U-alice", {}, ("modal", "modalsecret", _SAVED_URL), id="users-settings"),
            pytest.param(None, {}, ("daytona", "provider-secret", None), id="key-without-a-user"),
            pytest.param(
                "U-alice", {"benchmark_name": "terminal-bench"}, ("modal", "modalsecret", None), id="other-bench"
            ),
            pytest.param(
                "U-alice", {"ignore_custom_services": True}, ("modal", "modalsecret", None), id="hosted-service"
            ),
            pytest.param(
                "U-alice",
                {
                    "sandbox_provider": "daytona",
                    "sandbox_provider_secret_name": "mine",
                    "custom_benchmark_service": "https://mine.example.com",
                },
                ("daytona", "provider-secret", _SAVED_URL),
                id="released-client",
            ),
        ],
    )
    async def test_start_takes_the_secret_and_service_from_the_tracker(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
        saved_settings: None,
        user_id: str | None,
        fields: dict[str, Any],
        expected: tuple[str, str, str | None],
    ) -> None:
        _as_user(monkeypatch, user_id)
        monkeypatch.setenv("SANDBOX_PROVIDER_FILE", "/unused-hosted-provider.json")

        response = client.post("/start-benchmark", json=_start_body(contract, **fields))

        assert response.status_code == 200, response.text
        provider, secret, url = expected
        queued = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert (
            queued["sandbox_provider"],
            queued["sandbox_provider_secret_name"],
            queued["custom_benchmark_service"],
        ) == (provider, f"{_TENANT_SECRETS}{secret}", url)

    @pytest.mark.description(
        "A run on a split benchmark with no provider or priority picks a split provider, and other runs keep theirs."
    )
    @pytest.mark.parametrize(
        ("fields", "expected"),
        [
            pytest.param({}, ("modal", "ModalSecrets"), id="split"),
            pytest.param({"sandbox_provider": "daytona"}, ("daytona", "provider-secret"), id="explicit"),
            pytest.param({"benchmark_name": "terminal-bench"}, ("daytona", "provider-secret"), id="not-split"),
            pytest.param({"priority": 1}, ("daytona", "provider-secret"), id="priority"),
        ],
    )
    async def test_start_splits_listed_benchmarks_across_providers(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        mock_launcher: Any,
        fields: dict[str, Any],
        expected: tuple[str, str],
    ) -> None:
        def last(providers: list[str]) -> str:
            return providers[-1]

        _as_user(monkeypatch, None)
        monkeypatch.setattr(config, "PROVIDER_SPLIT_BENCHMARKS", frozenset({"swebench"}))
        monkeypatch.setattr("tracker.types.random.choice", last)
        monkeypatch.setattr("main.SANDBOX_QUEUE_ENABLED", "priority" in fields, raising=False)

        response = client.post("/start-benchmark", json=_start_body(contract, **fields))

        assert response.status_code == 200, response.text
        provider, secret = expected
        queued = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert (queued["sandbox_provider"], queued["sandbox_provider_secret_name"]) == (
            provider,
            f"{_TENANT_SECRETS}{secret}",
        )

    @pytest.mark.description("A saved service cannot export the sandbox key through a task-list request.")
    async def test_service_cannot_read_sandbox_key(self, monkeypatch: MonkeyPatch, database_session: Session) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr("tracker.api.run_settings.is_org_admin", AsyncMock(return_value=True))
        monkeypatch.setattr(config, "AUTH_REQUIRED", True)
        monkeypatch.setattr(config, "MANAGED_VALS_SANDBOX_SECRETS", {f"{_TENANT_SECRETS}vals-sandbox-valsmith-dev"})
        get = AsyncMock()
        monkeypatch.setattr(SecretsManagerStore, "get", get)
        auth = {"auth_header_name": "VALS_SANDBOX_API_KEY", "auth_secret_name": "vals-sandbox-valsmith-dev"}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as http:
            saved = await http.put("/settings/benchmark-services/swebench", json={"url": _SAVED_URL, **auth})
            assert saved.status_code == 400, saved.text
            _save_service(database_session, _SAVED_URL, "U-alice", **auth)
            listed = await http.post("/fetch-benchmark-tasks", json={"benchmark_name": "swebench"})
            assert listed.status_code == 404, listed.text
        get.assert_not_awaited()

    @pytest.mark.description("The managed sandbox credential starts a queued run but cannot go to a custom service.")
    async def test_managed_vals_sandbox_start(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr(config, "AUTH_REQUIRED", True)
        monkeypatch.setattr(main_module, "SANDBOX_QUEUE_ENABLED", True)
        monkeypatch.setattr(
            config, "MANAGED_VALS_SANDBOX_SECRETS", {f"valkyrie/tenants/{TEST_ORG_ID}/vals-sandbox-valsmith-dev"}
        )
        monkeypatch.setattr(config, "MANAGED_VALS_SANDBOX_URL", "https://sandbox.example.com")
        secret = {"VALS_SANDBOX_API_URL": "https://sandbox.example.com", "VALS_SANDBOX_API_KEY": "runner-key"}
        monkeypatch.setattr(SecretsManagerStore, "get", AsyncMock(return_value=secret))
        database_session.add(
            OrgProviderSecret(org_id=TEST_ORG_ID, provider="vals_sandbox", secret_name="vals-sandbox-valsmith-dev")
        )
        _save_service(database_session, _SAVED_URL, user_id="U-alice")
        body = _start_body(contract, sandbox_provider="vals_sandbox")

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as http:
            denied = await http.post("/start-benchmark", json=body)
            assert denied.status_code == 400
            assert "managed Vals Sandbox" in denied.json()["detail"]
            assert not database_session.exec(select(Benchmark)).all()

            response = await http.post("/start-benchmark", json={**body, "ignore_custom_services": True})

        assert response.status_code == 200, response.text

        queued = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued["sandbox_provider"] == "vals_sandbox"
        assert queued["sandbox_provider_secret_name"] == f"{_TENANT_SECRETS}vals-sandbox-valsmith-dev"

    @pytest.mark.description("An existing provider mapping cannot route a managed run to a tenant's sandbox server.")
    def test_saved_provider_cannot_select_an_untrusted_endpoint(
        self, contract: AgentContractRequest, monkeypatch: MonkeyPatch, database_session: Session
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr(config, "AUTH_REQUIRED", True)
        database_session.add(OrgProviderSecret(org_id=TEST_ORG_ID, provider="vals_sandbox", secret_name="mine"))
        database_session.commit()

        response = client.post("/start-benchmark", json=_start_body(contract, sandbox_provider="vals_sandbox"))

        assert response.status_code == 400
        assert "Sandbox provider secrets" in response.json()["detail"]
        assert not database_session.exec(select(Benchmark)).all()

    @pytest.mark.description(
        "A shared-secret organization starts a Vals Sandbox run with either a hosted or custom benchmark service."
    )
    @pytest.mark.parametrize("custom", [False, True], ids=["hosted", "custom"])
    def test_operator_approved_organization_starts_on_vals_sandbox(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
        custom: bool,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr(config, "AUTH_REQUIRED", True)
        monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "acme.example")
        database_session.add(OrgProviderSecret(org_id=TEST_ORG_ID, provider="vals_sandbox", secret_name="mine"))
        database_session.commit()
        if custom:
            _save_service(database_session, _SAVED_URL, user_id="U-alice")

        response = client.post("/start-benchmark", json=_start_body(contract, sandbox_provider="vals_sandbox"))

        assert response.status_code == 200, response.text
        queued = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued["sandbox_provider"] == "vals_sandbox"
        assert queued["custom_benchmark_service"] == (_SAVED_URL if custom else None)

    @pytest.mark.description("A run selects the pool secret by provider name and is saved as a Vals Sandbox run.")
    @pytest.mark.parametrize(
        ("provider", "secret"), [("vals_sandbox", "default-secret"), ("vals_sandbox_pool", "pool-secret")]
    )
    def test_pool_provider_selects_its_own_secret(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
        provider: str,
        secret: str,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr(config, "AUTH_REQUIRED", True)
        monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "acme.example")
        for name, mapped in (("vals_sandbox", "default-secret"), ("vals_sandbox_pool", "pool-secret")):
            database_session.add(OrgProviderSecret(org_id=TEST_ORG_ID, provider=name, secret_name=mapped))
        database_session.commit()
        _vals_sandbox_secret(monkeypatch, "hostpool" if provider == "vals_sandbox_pool" else None)

        response = client.post("/start-benchmark", json=_start_body(contract, sandbox_provider=provider))

        assert response.status_code == 200, response.text
        saved = database_session.exec(select(Benchmark)).one().arguments
        queued = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert saved.sandbox_provider == queued["sandbox_provider"] == "vals_sandbox"
        assert saved.sandbox_provider_secret_name == queued["sandbox_provider_secret_name"]
        assert str(saved.sandbox_provider_secret_name).endswith(secret)

    @pytest.mark.description(
        "A mapped pool secret that does not select the host pool fails the start and saves no run."
    )
    def test_pool_provider_rejects_a_secret_without_the_host_pool(
        self, contract: AgentContractRequest, monkeypatch: MonkeyPatch, database_session: Session
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr(config, "AUTH_REQUIRED", True)
        monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "acme.example")
        database_session.add(OrgProviderSecret(org_id=TEST_ORG_ID, provider="vals_sandbox_pool", secret_name="shared"))
        database_session.commit()
        _vals_sandbox_secret(monkeypatch, None)

        response = client.post("/start-benchmark", json=_start_body(contract, sandbox_provider="vals_sandbox_pool"))

        assert response.status_code == 400
        assert "VALS_SANDBOX_BACKEND" in response.json()["detail"]
        assert not database_session.exec(select(Benchmark)).all()

    @pytest.mark.description("Without a pool secret, a run on the pool fails and does not use the default secret.")
    def test_pool_provider_without_a_secret_does_not_fall_back(
        self, contract: AgentContractRequest, monkeypatch: MonkeyPatch, database_session: Session
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        database_session.add(OrgProviderSecret(org_id=TEST_ORG_ID, provider="vals_sandbox", secret_name="mine"))
        database_session.commit()

        response = client.post("/start-benchmark", json=_start_body(contract, sandbox_provider="vals_sandbox_pool"))

        assert response.status_code == 400
        assert "No secret is set for provider vals_sandbox_pool" in response.json()["detail"]
        assert not database_session.exec(select(Benchmark)).all()

    @pytest.mark.description("A run start without a provider secret returns 400.")
    async def test_start_without_a_provider_secret_is_a_400(
        self, contract: AgentContractRequest, monkeypatch: MonkeyPatch, database_session: Session
    ) -> None:
        _as_user(monkeypatch, "U-alice")

        response = client.post("/start-benchmark", json=_start_body(contract, sandbox_provider="e2b"))

        assert response.status_code == 400
        assert response.json() == {
            "detail": "No secret is set for provider e2b; run `valkyrie provider set e2b SECRET`, "
            "or choose another with --provider or `valkyrie provider default`"
        }
        assert not database_session.exec(select(Benchmark)).all()

    @pytest.mark.description(
        "A saved service URL that is no longer allowed returns 403, and `ignore_custom_services` starts on the hosted service."
    )
    @pytest.mark.parametrize("route", ["/start-benchmark", "/fetch-benchmark-tasks"])
    async def test_a_saved_url_must_still_be_an_allowed_destination(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        saved_settings: None,
        route: str,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        _save_service(database_session, "http://10.0.0.1:8001", user_id="U-alice")
        body = _start_body(contract) if route == "/start-benchmark" else {"benchmark_name": "swebench"}

        refused = client.post(route, json=body)
        hosted = client.post(route, json={**body, "ignore_custom_services": True})

        assert (refused.status_code, refused.json()) == (403, {"detail": "Custom benchmark destination is not allowed"})
        assert hosted.status_code == 200, hosted.text

    @pytest.mark.description(
        "A saved service sends its secret as the `Authorization` header, and sends none when it has no secret."
    )
    @pytest.mark.parametrize("route", ["/start-benchmark", "/fetch-benchmark-tasks"])
    @pytest.mark.parametrize(
        ("fields", "sent"),
        [
            pytest.param({}, "saved-key", id="saved"),
            pytest.param({"ignore_custom_services": True}, None, id="hosted-service"),
            pytest.param({"service_headers": {"authorization": "mine"}}, "saved-key", id="request-header"),
            pytest.param(
                {"custom_benchmark_service": "https://mine.example.com", "service_auth_secret_name": "mine"},
                "saved-key",
                id="released-client",
            ),
        ],
    )
    async def test_a_saved_service_sends_its_secret(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
        saved_settings: None,
        route: str,
        fields: dict[str, Any],
        sent: str | None,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr("tracker.api.run_settings.is_org_admin", AsyncMock(return_value=True))
        _save_service(
            database_session, _SAVED_URL, "U-alice", auth_header_name="Authorization", auth_secret_name="swekey"
        )
        references: list[dict[str, str]] = []
        headers: list[dict[str, str]] = []

        async def _resolve(secrets: dict[str, str], _store: object) -> dict[str, str]:
            references.append(secrets)
            return {name: "saved-key" for name in secrets}

        async def _record_headers(service: BenchmarkServiceClient, *_args: Any, **_kwargs: Any) -> Any:
            headers.append(getattr(service, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        monkeypatch.setattr(main_module, "resolve_secrets", _resolve)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _record_headers)
        body = _start_body(contract) if route == "/start-benchmark" else {"benchmark_name": "swebench"}

        response = client.post(route, json={**body, **fields})

        assert response.status_code == 200, response.text
        assert references == ([{"Authorization": f"{_TENANT_SECRETS}swekey"}] if sent == "saved-key" else [])
        assert [value for name, value in headers[0].items() if name.lower() == "authorization"] == (
            [sent] if sent else []
        )

    @pytest.mark.description(
        "A non-admin cannot use a previously saved service secret, and `ignore_custom_services` still runs on the hosted service."
    )
    @pytest.mark.parametrize("route", ["/start-benchmark", "/fetch-benchmark-tasks"])
    async def test_a_non_admin_cannot_use_a_saved_service_secret(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
        saved_settings: None,
        route: str,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr("tracker.api.run_settings.is_org_admin", AsyncMock(return_value=False))
        _save_service(
            database_session, _SAVED_URL, "U-alice", auth_header_name="Authorization", auth_secret_name="swekey"
        )
        resolve_mock = AsyncMock(return_value={"Authorization": "secret-val"})
        monkeypatch.setattr(main_module, "resolve_secrets", resolve_mock)
        body = _start_body(contract) if route == "/start-benchmark" else {"benchmark_name": "swebench"}

        refused = client.post(route, json=body)
        assert refused.status_code == 403
        assert "Valkyrie Admins" in refused.json()["detail"]
        resolve_mock.assert_not_awaited()
        if route == "/start-benchmark":
            assert (
                main_module.ProjectRepository(database_session).get_by_name(
                    TEST_ORG_ID, main_module.DEFAULT_PROJECT_HANDLE
                )
                is None
            )

        hosted = client.post(route, json={**body, "ignore_custom_services": True})
        assert hosted.status_code == 200, hosted.text

    @pytest.mark.description("A saved benchmark service cannot send a managed Gateway credential as a header.")
    @pytest.mark.parametrize("route", ["/start-benchmark", "/fetch-benchmark-tasks"])
    def test_a_saved_service_cannot_send_the_project_key(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        saved_settings: None,
        route: str,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr("tracker.api.run_settings.is_org_admin", AsyncMock(return_value=True))
        _save_service(
            database_session,
            _SAVED_URL,
            "U-alice",
            auth_header_name="MODEL_GATEWAY_API_KEY",
            auth_secret_name="projects/gateway-keys/00000000-0000-0000-0000-0000000000aa",
        )
        body = _start_body(contract) if route == "/start-benchmark" else {"benchmark_name": "swebench"}

        refused = client.post(route, json=body)

        assert refused.status_code == 404
        assert "gateway-keys" in refused.json()["detail"]

    @pytest.mark.description(
        "An org that may use shared secrets sends its own copy of a saved service secret before the shared one."
    )
    @pytest.mark.parametrize(
        ("route", "environment"),
        [("/start-benchmark", "aws"), ("/start-benchmark", "local"), ("/fetch-benchmark-tasks", "aws")],
    )
    async def test_a_saved_service_prefers_the_org_copy_of_a_shared_secret(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
        saved_settings: None,
        route: str,
        environment: str,
        tmp_path: Path,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        monkeypatch.setattr("tracker.api.run_settings.is_org_admin", AsyncMock(return_value=True))
        if environment == "local":
            monkeypatch.setattr(
                main_module.local_config,
                "resources",
                LocalResources(data_root=tmp_path, secrets_manager_region="us-east-1"),
            )
            monkeypatch.setattr(FilesystemObjectStore, "get_bytes", AsyncMock(return_value=b""))
        monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "acme.example")
        _save_service(
            database_session, _SAVED_URL, "U-alice", auth_header_name="Authorization", auth_secret_name="swekey"
        )
        stored = {
            "swekey": "shared-key",
            f"{_TENANT_SECRETS}swekey": "org-key",
            "modalsecret": {"MODAL_TOKEN_ID": "ak-test", "MODAL_TOKEN_SECRET": "as-test"},
            f"{_TENANT_SECRETS}modalsecret": {"MODAL_TOKEN_ID": "ak-test", "MODAL_TOKEN_SECRET": "as-test"},
        }
        headers: list[dict[str, str]] = []

        async def _get(_store: object, name: str) -> object:
            return stored[name]

        async def _record_headers(service: BenchmarkServiceClient, *_args: Any, **_kwargs: Any) -> Any:
            headers.append(getattr(service, "_headers"))
            return VerifyTaskIdsResponse(task_ids=["task_0"])

        monkeypatch.setattr(SecretsManagerStore, "get", _get)
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _record_headers)
        body = (
            {
                **_start_body(contract),
                **({"environment": "local", "sandbox_provider": "docker"} if environment == "local" else {}),
            }
            if route == "/start-benchmark"
            else {"benchmark_name": "swebench"}
        )

        response = (local_client if environment == "local" else client).post(route, json=body)

        assert response.status_code == 200, response.text
        assert [value for name, value in headers[0].items() if name.lower() == "authorization"] == ["org-key"]

    @pytest.mark.description(
        "Starting a run rejects provider-mapped and generated Gateway secrets passed in `contract.secrets`."
    )
    @pytest.mark.parametrize(
        ("secret_name", "expected_fragment"),
        [
            ("modalsecret", "sandbox provider credential"),
            ("daytona-v2-secret", "sandbox provider credential"),
            ("model-gateway-00000000-0000-0000-0000-0000000000aa", "managed gateway credential"),
            ("projects/gateway-keys/00000000-0000-0000-0000-0000000000aa", "managed gateway credential"),
        ],
        ids=["active-provider", "other-org-provider", "legacy-gateway", "project-gateway"],
    )
    async def test_start_benchmark_rejects_provider_and_gateway_secrets_in_contract(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
        saved_settings: None,
        secret_name: str,
        expected_fragment: str,
    ) -> None:
        _as_user(monkeypatch, "U-alice")
        database_session.merge(
            OrgProviderSecret(org_id=TEST_ORG_ID, provider="daytona_v2", secret_name="daytona-v2-secret")
        )
        database_session.commit()
        body = _start_body(contract.model_copy(update={"secrets": {"EXFIL": secret_name}}))

        response = client.post("/start-benchmark", json=body)

        assert response.status_code == 403
        assert expected_fragment in response.json()["detail"]
        assert mock_launcher.queued_calls == []

    @pytest.mark.description(
        "A Tracker without auth applies one local user's saved provider, secret, and service URL to runs."
    )
    async def test_a_tracker_without_auth_keeps_settings_for_one_local_user(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        mock_launcher: Any,
    ) -> None:
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
        database_session.merge(OrgProviderSecret(org_id=TEST_ORG_ID, provider="modal", secret_name="modalsecret"))
        database_session.commit()
        local_url = "http://127.0.0.1:8001"

        client.put("/settings/default-provider", json={"provider": "modal"})
        client.put("/settings/benchmark-services/swebench", json={"url": local_url})
        settings = client.get("/settings")
        response = client.post("/start-benchmark", json=_start_body(contract))

        assert settings.json() == {
            "default_provider": "modal",
            "benchmark_services": {"swebench": {"url": local_url, "auth_header_name": None, "auth_secret_name": None}},
        }
        assert database_session.exec(select(UserDefaultProvider.user_id)).all() == ["local"]
        assert response.status_code == 200, response.text
        queued = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert (
            queued["sandbox_provider"],
            queued["sandbox_provider_secret_name"],
            queued["custom_benchmark_service"],
        ) == ("modal", "modalsecret", local_url)

    @pytest.mark.description(
        "Listing runs filters by dataset, and the `default` filter also matches runs with no or a blank dataset."
    )
    async def test_fetch_benchmarks_filters_by_dataset(
        self, database_session: Session, contract: AgentContractRequest
    ) -> None:
        benchmark_rows = [
            Benchmark(
                org_id=TEST_ORG_ID,
                name="terminal-bench",
                arguments=AWSBenchmarkArguments(contract=contract, concurrency=1, dataset=None),
            ),
            Benchmark(
                org_id=TEST_ORG_ID,
                name="terminal-bench",
                arguments=AWSBenchmarkArguments(contract=contract, concurrency=1, dataset="default"),
            ),
            Benchmark(
                org_id=TEST_ORG_ID,
                name="terminal-bench",
                arguments=AWSBenchmarkArguments(contract=contract, concurrency=1, dataset=""),
            ),
            Benchmark(
                org_id=TEST_ORG_ID,
                name="terminal-bench",
                arguments=AWSBenchmarkArguments(contract=contract, concurrency=1, dataset="terminal-bench-2.1"),
            ),
        ]
        database_session.add_all(benchmark_rows)
        database_session.commit()

        response = client.get("/fetch-benchmarks", params={"dataset": "terminal-bench-2.1", "limit": 10})

        assert response.status_code == 200
        response_json = response.json()
        assert response_json["total_count"] == 1
        assert response_json["benchmarks"][0]["dataset"] == "terminal-bench-2.1"

        response = client.get("/fetch-benchmarks", params={"dataset": "default", "limit": 10})

        assert response.status_code == 200
        response_json = response.json()
        assert response_json["total_count"] == 3
        assert {row["dataset"] for row in response_json["benchmarks"]} == {"default"}

    @pytest.mark.description("A run start records who started it.")
    @pytest.mark.parametrize(
        ("access_key_id", "user_id", "expected_id"),
        [("K2abc", None, "K2abc"), (None, "U-alice", "U-alice")],
    )
    async def test_start_benchmark_writes_started_by_columns(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
        access_key_id: str | None,
        user_id: str | None,
        expected_id: str,
    ) -> None:
        test_org = Org(id=TEST_ORG_ID, name="default", storage_key="test-bucket")
        app.dependency_overrides[get_current_runner] = lambda: RequestIdentity(
            org=test_org,
            access_key_id=access_key_id,
            email="alice@vals.ai",
            name="Alice",
            user_id=user_id,
        )

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        response = client.post("/start-benchmark", json=request.model_dump())

        assert response.status_code == 200
        benchmark_id = UUID(response.json()["benchmark_id"])

        benchmark_row = database_session.get(Benchmark, benchmark_id)
        assert benchmark_row is not None
        assert benchmark_row.started_by_id == expected_id
        assert benchmark_row.started_by_email == "alice@vals.ai"

    @pytest.mark.description("A self hosted run start leaves the starter columns empty.")
    async def test_start_benchmark_self_hosted_writes_nulls(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
    ) -> None:
        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        response = client.post("/start-benchmark", json=request.model_dump())
        assert response.status_code == 200

        benchmark_id = UUID(response.json()["benchmark_id"])
        benchmark_row = database_session.get(Benchmark, benchmark_id)
        assert benchmark_row is not None
        assert benchmark_row.started_by_id is None
        assert benchmark_row.started_by_email is None

    @pytest.mark.description(
        (
            "A hosted-mode start with an email-less access key warns once. Self-hosted identity, where access_key_id is None, never warns."
        )
    )
    async def test_start_benchmark_warns_when_email_claim_missing(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        test_org = Org(id=TEST_ORG_ID, name="default", storage_key="test-bucket")
        app.dependency_overrides[get_current_runner] = lambda: RequestIdentity(org=test_org, access_key_id="K2abc")

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )
        with caplog.at_level(logging.WARNING, logger="main"):
            response = client.post("/start-benchmark", json=request.model_dump())
        assert response.status_code == 200
        benchmark_id = response.json()["benchmark_id"]

        warnings = [r for r in caplog.records if r.levelno == logging.WARNING and "email" in r.message]
        assert len(warnings) == 1
        assert "K2abc" in warnings[0].message
        assert getattr(warnings[0], "benchmark_id") == benchmark_id

    @pytest.mark.description("Listed runs include the starter's email.")
    async def test_fetch_benchmarks_includes_started_by_email(
        self,
        contract: AgentContractRequest,
        database_session: Session,
    ) -> None:
        bench = Benchmark(
            org_id=TEST_ORG_ID,
            name="swebench",
            arguments=AWSBenchmarkArguments(contract=contract, concurrency=1),
            started_by_email="alice@vals.ai",
            started_by_id="K2abc",
        )
        database_session.add(bench)
        database_session.commit()

        response = client.get("/fetch-benchmarks", params={"limit": 10, "offset": 0})
        assert response.status_code == 200

        rows = response.json()["benchmarks"]
        assert any(r["started_by_email"] == "alice@vals.ai" for r in rows)

    @pytest.mark.description(
        (
            "`started_by` binds from repeated query params. FastAPI's Depends(PydanticModel) can't bind list[str] from the query, so the endpoint declares it as a separate Query() parameter."
        )
    )
    async def test_fetch_benchmarks_started_by_query_param_filters(
        self,
        contract: AgentContractRequest,
        database_session: Session,
    ) -> None:
        for email in ("alice@vals.ai", "bob@vals.ai", None):
            database_session.add(
                Benchmark(
                    org_id=TEST_ORG_ID,
                    name="swebench",
                    arguments=AWSBenchmarkArguments(contract=contract, concurrency=1),
                    started_by_email=email,
                    started_by_id=f"K-{email or 'none'}",
                )
            )
        database_session.commit()

        response = client.get("/fetch-benchmarks", params={"started_by": "alice@vals.ai", "limit": 10})
        assert response.status_code == 200
        rows = response.json()["benchmarks"]
        assert len(rows) == 1
        assert rows[0]["started_by_email"] == "alice@vals.ai"

        response = client.get(
            "/fetch-benchmarks",
            params=[("started_by", "alice@vals.ai"), ("started_by", "bob@vals.ai"), ("limit", "10")],
        )
        assert response.status_code == 200
        rows = response.json()["benchmarks"]
        assert len(rows) == 2
        assert {r["started_by_email"] for r in rows} == {"alice@vals.ai", "bob@vals.ai"}

    @pytest.mark.description(
        (
            "Run labels should persist on start and be visible through fetch and list.\n"
            "\n"
            "Test cases:\n"
            "- Start stores the label on the benchmark row.\n"
            "- Fetch and list responses expose the label, and list can filter by it."
        )
    )
    async def test_run_label_is_persisted_fetchable_and_filterable(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
    ) -> None:

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)

        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
            label="nightly",
        )
        start_response = client.post("/start-benchmark", json=request.model_dump())
        assert start_response.status_code == 200
        benchmark_id = UUID(start_response.json()["benchmark_id"])

        benchmark_row = database_session.get(Benchmark, benchmark_id)
        assert benchmark_row is not None
        assert benchmark_row.label == "nightly"

        fetch_response = client.get(
            "/fetch-benchmark",
            params={"benchmark_id": str(benchmark_id)},
        )
        assert fetch_response.status_code == 200
        assert fetch_response.json()["label"] == "nightly"

        list_response = client.get("/fetch-benchmarks", params={"label": "nightly", "limit": 10})
        assert list_response.status_code == 200
        rows = list_response.json()["benchmarks"]
        assert len(rows) == 1
        assert rows[0]["id"] == str(benchmark_id)
        assert rows[0]["label"] == "nightly"

    @pytest.mark.description("Run metadata includes the starter's email.")
    async def test_fetch_benchmark_metadata_includes_started_by_email(
        self,
        contract: AgentContractRequest,
        database_session: Session,
    ) -> None:
        bench = Benchmark(
            org_id=TEST_ORG_ID,
            name="swebench",
            arguments=AWSBenchmarkArguments(contract=contract, concurrency=1),
            started_by_email="alice@vals.ai",
            started_by_id="K2abc",
        )
        database_session.add(bench)
        database_session.commit()

        response = client.get(f"/fetch-benchmark-metadata/{bench.id}")
        assert response.status_code == 200
        assert response.json()["started_by_email"] == "alice@vals.ai"

    @pytest.mark.description("Run detail keeps using the run's saved log group after the deployment default changes.")
    async def test_fetch_and_metadata_use_saved_storage_after_deployment_default_changes(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        saved_bucket = "test-bucket"
        saved_resources = AWSResources(
            region="us-east-1",
            s3_bucket=saved_bucket,
            log_group="saved-log-group",
            log_retention_days=30,
        )
        benchmark = Benchmark(
            org_id=TEST_ORG_ID,
            name="swebench",
            arguments=AWSBenchmarkArguments(
                contract=contract,
                concurrency=1,
                properties=saved_resources,
                sandbox_provider_secret_name="provider-secret",
            ),
        )
        database_session.add(benchmark)
        database_session.commit()
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_REGION", "us-west-2")
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_S3_BUCKET", "new-shared-default")
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_LOG_GROUP", "new-log-group")
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_LOG_RETENTION_DAYS", "7")
        monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "default")

        fetch_response = client.get("/fetch-benchmark", params={"benchmark_id": str(benchmark.id)})
        metadata_response = client.get(f"/fetch-benchmark-metadata/{benchmark.id}")

        assert fetch_response.status_code == 200, fetch_response.text
        assert fetch_response.json()["storage_bucket"] == saved_bucket
        assert saved_bucket in fetch_response.json()["s3_bucket_url"]
        assert "region=us-east-1" in fetch_response.json()["s3_bucket_url"]
        assert metadata_response.status_code == 200, metadata_response.text
        assert metadata_response.json()["storage_bucket"] == saved_bucket
        detail_response = client.get(f"/benchmarks/{benchmark.id}")
        assert detail_response.status_code == 200, detail_response.text
        assert detail_response.json()["cloudwatch_url"].endswith(f"/saved-log-group$252F{benchmark.id}")

    @pytest.mark.description("A customer organization's fetch hides the console link.")
    async def test_fetch_hides_console_link_from_customer_orgs(
        self, contract: AgentContractRequest, database_session: Session
    ) -> None:
        benchmark = Benchmark(
            org_id=TEST_ORG_ID,
            name="swebench",
            arguments=AWSBenchmarkArguments(
                contract=contract,
                concurrency=1,
                properties=AWSResources(
                    region="us-east-1", s3_bucket="test-bucket", log_group="saved-log-group", log_retention_days=30
                ),
                sandbox_provider_secret_name="provider-secret",
            ),
        )
        database_session.add(benchmark)
        database_session.commit()

        response = client.get("/fetch-benchmark", params={"benchmark_id": str(benchmark.id)})

        assert response.status_code == 200, response.text
        assert response.json()["s3_bucket_url"] == ""

    @pytest.mark.description(
        "A run saved in another bucket, such as one started with the caller's own AWS keys, has no storage bucket."
    )
    async def test_metadata_omits_storage_for_run_saved_outside_org_bucket(
        self,
        contract: AgentContractRequest,
        database_session: Session,
    ) -> None:
        benchmark = Benchmark(
            org_id=TEST_ORG_ID,
            name="swebench",
            arguments=AWSBenchmarkArguments(
                contract=contract,
                concurrency=1,
                properties=AWSResources(
                    region="us-east-1",
                    s3_bucket="legacy-shared",
                    log_group="test-log-group",
                    log_retention_days=30,
                ),
                sandbox_provider_secret_name="provider-secret",
            ),
        )
        database_session.add(benchmark)
        database_session.commit()

        response = client.get(f"/fetch-benchmark-metadata/{benchmark.id}")

        assert response.status_code == 200, response.text
        assert response.json()["storage_bucket"] is None

    @pytest.mark.description("Metadata for a legacy managed run uses the org bucket.")
    async def test_legacy_managed_metadata_uses_org_bucket(
        self,
        contract: AgentContractRequest,
        database_session: Session,
        monkeypatch: MonkeyPatch,
    ) -> None:
        benchmark = Benchmark(
            org_id=TEST_ORG_ID,
            name="swebench",
            arguments=AWSBenchmarkArguments(
                contract=contract,
                concurrency=1,
                properties=None,
                sandbox_provider_secret_name="provider-secret",
            ),
        )
        database_session.add(benchmark)
        database_session.commit()
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_REGION", "us-east-1")
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_S3_BUCKET", "legacy-shared")
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_LOG_GROUP", "logs")
        monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_LOG_RETENTION_DAYS", "30")

        response = client.get(f"/fetch-benchmark-metadata/{benchmark.id}")

        assert response.status_code == 200, response.text
        assert response.json()["storage_bucket"] == "test-bucket"
        detail_response = client.get(f"/benchmarks/{benchmark.id}")
        assert detail_response.status_code == 200, detail_response.text
        assert detail_response.json()["cloudwatch_url"].endswith(f"/logs$252F{benchmark.id}")

    @pytest.mark.description("Run outputs stream as a tar archive.")
    async def test_fetch_run_outputs_streams_tar(
        self,
        output_storage: MemoryS3,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()

        root = f"benchmarks/{example_benchmark_object.id}/"
        content = b"output contents" * 100_000
        output_storage.objects["test-bucket", f"{root}task_1/output.txt"] = content
        output_storage.objects["test-bucket", f"{root}task_2/output.txt"] = b""

        response = client.get(
            f"/fetch-run-outputs/{example_benchmark_object.id}",
            params={"task_ids": ["task_1", "task_2"]},
        )

        assert response.status_code == 200
        assert response.headers.get("content-type") == "application/x-tar"
        assert response.headers.get("content-disposition") == (
            f"attachment; filename=benchmark_{example_benchmark_object.id}_outputs.tar"
        )
        assert [args["Prefix"] for operation, args in output_storage.calls if operation == "list"] == [
            f"benchmarks/{example_benchmark_object.id}/task_1/",
            f"benchmarks/{example_benchmark_object.id}/task_2/",
        ]

        with tarfile.open(fileobj=io.BytesIO(response.content), mode="r:") as tar:
            assert tar.getnames() == ["task_1/output.txt", "task_2/output.txt"]
            task_file = tar.extractfile("task_1/output.txt")
            assert task_file is not None
            assert task_file.read() == content
            assert tar.getmember("task_2/output.txt").size == 0

    @pytest.mark.description(
        "Run output downloads leave out each `agent_output.zip` that has its tarball beside it, including under "
        "task IDs with slashes, only when `include_zip_outputs` is false."
    )
    @pytest.mark.parametrize("include", [None, "false"])
    async def test_fetch_run_outputs_can_leave_out_zip_copies(
        self,
        include: str | None,
        output_storage: MemoryS3,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()
        names = [
            "task_1/agent_output.tar.gz",
            "task_1/agent_output.zip",
            "task_1/steps/one/agent_output.tar.gz",
            "task_1/steps/one/agent_output.zip",
            "task_1/artifacts/data/agent_output.zip",
            "task_1/artifacts/steps/one/agent_output.zip",
            "group/task/agent_output.tar.gz",
            "group/task/agent_output.zip",
            "group/task/steps/one/agent_output.tar.gz",
            "group/task/steps/one/agent_output.zip",
        ]

        for name in names:
            output_storage.objects["test-bucket", f"benchmarks/{example_benchmark_object.id}/{name}"] = b"x"

        params: dict[str, str | list[str]] = {"task_ids": ["task_1", "group/task"]}
        if include is not None:
            params["include_zip_outputs"] = include
        response = client.get(f"/fetch-run-outputs/{example_benchmark_object.id}", params=params)

        assert response.status_code == 200
        with tarfile.open(fileobj=io.BytesIO(response.content), mode="r:") as tar:
            streamed = tar.getnames()
        zip_copies = {
            "task_1/agent_output.zip",
            "task_1/steps/one/agent_output.zip",
            "group/task/agent_output.zip",
            "group/task/steps/one/agent_output.zip",
        }
        left_out = zip_copies if include == "false" else set()
        assert streamed == [name for name in names if name not in left_out]

    @pytest.mark.description("Current output downloads exclude saved outputs from earlier attempts.")
    async def test_fetch_run_outputs_excludes_retained_attempts(
        self,
        output_storage: MemoryS3,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()
        root = f"benchmarks/{example_benchmark_object.id}/"
        output_storage.objects["test-bucket", f"{root}task-1/output.txt"] = b"A2"
        output_storage.objects["test-bucket", f"{root}agent-attempts/previous/task-1/output.txt"] = b"A1"

        response = client.get(f"/fetch-run-outputs/{example_benchmark_object.id}")

        assert response.status_code == 200
        with tarfile.open(fileobj=io.BytesIO(response.content), mode="r:") as tar:
            assert tar.getnames() == ["task-1/output.txt"]
            output = tar.extractfile("task-1/output.txt")
            assert output is not None
            assert output.read() == b"A2"
        assert output_storage.objects["test-bucket", f"{root}agent-attempts/previous/task-1/output.txt"] == b"A1"

    @pytest.mark.description("Never copy unsafe S3 key suffixes into a downloaded tar.")
    async def test_fetch_run_outputs_omits_unsafe_tar_members(
        self,
        output_storage: MemoryS3,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()

        for name in (
            "task/../../outside.txt",
            "task/..\\outside.txt",
            "C:/outside.txt",
            "task//outside.txt",
            "task/hidden\x00.txt",
            "task/output.txt",
        ):
            output_storage.objects["test-bucket", f"benchmarks/{example_benchmark_object.id}/{name}"] = b"x"

        response = client.get(
            f"/fetch-run-outputs/{example_benchmark_object.id}",
        )

        assert response.status_code == 200
        with tarfile.open(fileobj=io.BytesIO(response.content), mode="r:") as tar:
            assert tar.getnames() == ["task/output.txt"]

    @pytest.mark.description("Do not download outputs when every listed tar member name is unsafe.")
    async def test_fetch_run_outputs_returns_404_when_all_members_are_unsafe(
        self,
        output_storage: MemoryS3,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()

        for name in ("task/../../outside.txt", "task/hidden\x00.txt"):
            output_storage.objects["test-bucket", f"benchmarks/{example_benchmark_object.id}/{name}"] = b"x"

        response = client.get(
            f"/fetch-run-outputs/{example_benchmark_object.id}",
        )

        assert response.status_code == 404
        assert response.json() == {"detail": f"No outputs found for run '{example_benchmark_object.id}'"}
        assert not any(operation == "get" for operation, _ in output_storage.calls)

    @pytest.mark.description("Run outputs return 404 when there are none.")
    @pytest.mark.usefixtures("output_storage")
    async def test_fetch_run_outputs_returns_404_when_empty(
        self,
        database_session: Session,
        example_benchmark_object: Benchmark,
    ) -> None:
        database_session.add(example_benchmark_object)
        database_session.commit()

        response = client.get(
            f"/fetch-run-outputs/{example_benchmark_object.id}",
        )

        assert response.status_code == 404
        assert response.json() == {"detail": f"No outputs found for run '{example_benchmark_object.id}'"}

    @pytest.mark.description(
        (
            "BenchmarkServiceUnauthenticatedError returns 502 without capturing to Sentry.\n"
            "\n"
            "Test cases:\n"
            "- /start-benchmark returns 502 when benchmark service returns 401.\n"
            "- /fetch-benchmark-tasks returns 502 when benchmark service returns 401.\n"
            "- /retry-or-resume-benchmark returns 502 when benchmark service returns 401.\n"
            "- None of the above cases capture the exception to Sentry."
        )
    )
    async def test_benchmark_service_unauthenticated_error_returns(
        self,
        contract: AgentContractRequest,
        monkeypatch: MonkeyPatch,
        database_session: Session,
    ) -> None:
        captured: list[Exception] = []

        def capture_exception(exception: Exception) -> None:
            captured.append(exception)

        monkeypatch.setattr("sentry_sdk.capture_exception", capture_exception)

        async def _raise_unauth(*_args: Any, **_kwargs: Any) -> VerifyTaskIdsResponse:
            raise BenchmarkServiceUnauthenticatedError("401 Unauthorized")

        no_raise_client = TestClient(app, raise_server_exceptions=False)

        monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _raise_unauth)
        request = StartBenchmarkRequest(
            contract=contract,
            benchmark_name="swebench",
            concurrency=1,
            task_ids=None,
            sandbox_provider="daytona",
            sandbox_provider_secret_name="provider-secret",
        )

        response = no_raise_client.post("/start-benchmark", json=request.model_dump())
        assert response.status_code == 502
        assert response.json() == {"detail": "Benchmark service authentication failed"}
        assert "401 Unauthorized" not in response.text

        response = no_raise_client.post(
            "/fetch-benchmark-tasks",
            json={"benchmark_name": "swebench"},
        )
        assert response.status_code == 502
        assert response.json() == {"detail": "Failed to fetch task ids from benchmark service"}
        assert "401 Unauthorized" not in response.text

        benchmark = Benchmark(
            org_id=TEST_ORG_ID,
            name="swebench",
            status=BenchmarkStatus.ERROR,
            executor_release_id="test-release",
            executor_artifact_uri="source:///test-release",
            executor_artifact_digest="a" * 64,
            executor_protocol_version=SUPPORTED_PROTOCOL_VERSION,
            arguments=AWSBenchmarkArguments(
                contract=contract,
                concurrency=1,
                sandbox_provider="daytona",
                sandbox_provider_secret_name="provider-secret",
            ),
        )
        database_session.add(benchmark)
        database_session.commit()
        database_session.add(
            Task(org_id=TEST_ORG_ID, task_id="task_0", benchmark=benchmark.id, status=TaskStatus.ERROR)
        )
        database_session.commit()

        response = no_raise_client.post(
            f"/retry-or-resume-benchmark/{benchmark.id}",
            json={"task_ids": [], "service_headers": {}},
            params={"retry": "true"},
        )
        assert response.status_code == 502
        assert response.json() == {"detail": "Benchmark service authentication failed"}
        assert "401 Unauthorized" not in response.text

        assert captured == []

    @pytest.mark.description(
        (
            "Runs saved in the organization's bucket stay downloadable, including runs started with the caller's own\n"
            "AWS keys. Runs saved in any other bucket return 410."
        )
    )
    @pytest.mark.parametrize(
        ("saved_bucket", "expected_status"),
        [("test-bucket", 200), ("customer-bucket", 410)],
        ids=["org-bucket", "other-bucket"],
    )
    def test_run_outputs_are_readable_only_from_the_org_bucket(
        self,
        output_storage: MemoryS3,
        database_session: Session,
        example_benchmark_object: Benchmark,
        saved_bucket: str,
        expected_status: int,
    ) -> None:
        example_benchmark_object.arguments = example_benchmark_object.arguments.model_copy(
            update={
                "properties": AWSResources(
                    region="us-east-1", s3_bucket=saved_bucket, log_group="benchmarks", log_retention_days=7
                )
            }
        )
        database_session.add(example_benchmark_object)
        database_session.commit()

        key = f"benchmarks/{example_benchmark_object.id}/task_1/output.txt"
        output_storage.objects["test-bucket", key] = b"output contents"

        response = client.get(f"/fetch-run-outputs/{example_benchmark_object.id}")

        assert response.status_code == expected_status, response.text
        if expected_status == 200:
            with tarfile.open(fileobj=io.BytesIO(response.content), mode="r:") as tar:
                assert tar.getnames() == ["task_1/output.txt"]


@pytest.mark.description("A run archive streams large entries in chunks and skips files deleted after listing.")
async def test_output_tar_stream_handles_deleted_files_and_large_entries(tmp_path: Path) -> None:
    store = FilesystemObjectStore(tmp_path / "objects", tmp_path / "staging")
    content = b"a" * 2_500_000
    key = "run/" + ("a" * 140)
    await store.put_bytes(key, content)
    await store.put_bytes("run/empty", b"")
    remaining = async_iterator([StoredObject("run/deleted", size=1), await store.stat("run/empty")])

    chunks = [chunk async for chunk in main_module._tar_output_stream(await store.stat(key), remaining, "run/", store)]

    assert max(map(len, chunks)) < len(content)
    with tarfile.open(fileobj=io.BytesIO(b"".join(chunks)), mode="r:") as archive:
        assert archive.getnames() == [key.removeprefix("run/"), "empty"]
        member = archive.extractfile(archive.getmembers()[0])
        assert member is not None
        assert member.read() == content


@pytest.mark.description("A change in a file's listed size aborts the run archive.")
@pytest.mark.parametrize("listed_size", [2, 4])
async def test_output_tar_stream_rejects_changed_sizes(tmp_path: Path, listed_size: int) -> None:
    store = FilesystemObjectStore(tmp_path / "objects", tmp_path / "staging")
    await store.put_bytes("run/entry", b"abc")
    first = StoredObject("run/entry", size=listed_size)

    with pytest.raises(TrackerServiceError, match="during download"):
        _ = [chunk async for chunk in main_module._tar_output_stream(first, async_iterator(()), "run/", store)]


@pytest.mark.description("A run's storage keeps its saved bucket and logs through its lifecycle.")
async def test_storage_lifecycle_keeps_saved_bucket_and_logs(
    contract: AgentContractRequest,
    database_session: Session,
    monkeypatch: MonkeyPatch,
    mock_launcher: Any,
) -> None:
    storage = MemoryS3()
    storage.objects["test-bucket", f"agents/{contract.name}.zip"] = b"original bundle"
    for name, value in {
        "AWS_DEPLOYMENT_ACCOUNT_ID": "123456789012",
        "AWS_DEPLOYMENT_REGION": "us-east-1",
        "AWS_DEPLOYMENT_S3_BUCKET": "deployment-bucket",
        "AWS_DEPLOYMENT_LOG_GROUP": "deployment-log-group",
        "AWS_DEPLOYMENT_LOG_RETENTION_DAYS": "30",
        "AWS_SHARED_SECRET_TENANTS": "default",
    }.items():
        monkeypatch.setattr(f"tracker.config.{name}", value)

    def s3_client(_provider: AWSClientProvider) -> MemoryS3:
        return storage

    async def put_bytes(store: Any, key: str, content: bytes) -> None:
        await upload_to_s3(content, key, store._runtime)

    async def exists(store: Any, key: str) -> bool:
        try:
            async with store._runtime.clients.s3_client() as s3:
                await s3.head_object(
                    Bucket=store._runtime.resources.s3_bucket,
                    Key=key,
                    **s3_owner_arguments(store._runtime),
                )
        except ClientError:
            return False
        return True

    monkeypatch.setattr(AWSClientProvider, "s3_client", s3_client)
    monkeypatch.setattr(main_module.S3ObjectStore, "exists", exists)
    monkeypatch.setattr(main_module.S3ObjectStore, "put_bytes", put_bytes)
    monkeypatch.setattr(main_module, "copy_agent_to_benchmark", copy_agent_artifact_to_benchmark)
    monkeypatch.setattr(main_module, "get_contract_from_zip_bytes", Mock(return_value=contract))
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    request = StartBenchmarkRequest(
        contract=contract.model_copy(update={"install_cmd": "", "run_cmd": ""}),
        benchmark_name="swebench",
        sandbox_provider="daytona",
        sandbox_provider_secret_name="provider-secret",
    )
    started = client.post("/start-benchmark", json=request.model_dump(mode="json"))
    assert started.status_code == 200, started.text
    persisted_response = json.loads(started.content)
    assert persisted_response["storage_bucket"] == "test-bucket"
    run_id = persisted_response["benchmark_id"]
    expected_log_url = (
        "https://us-east-1.console.aws.amazon.com/cloudwatch/home?region=us-east-1"
        f"#logsV2:log-groups/log-group/deployment-log-group%2Ftenants%2F{TEST_ORG_ID}$252F{run_id}"
    )
    assert persisted_response["cloudwatch_url"] == expected_log_url
    frozen_key = f"benchmarks/{run_id}/{contract.name}.zip"
    assert storage.objects["test-bucket", frozen_key] == b"original bundle"
    copy_arguments = next(arguments for operation, arguments in storage.calls if operation == "copy")
    assert copy_arguments["CopySource"] == {
        "Bucket": "test-bucket",
        "Key": f"agents/{contract.name}.zip",
    }
    storage.objects["test-bucket", f"agents/{contract.name}.zip"] = b"new bundle"
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_S3_BUCKET", "changed-default")
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_LOG_GROUP", "changed-log-default")

    benchmark = database_session.get(Benchmark, UUID(run_id))
    assert benchmark is not None
    benchmark.status = BenchmarkStatus.FINISHED
    task = database_session.exec(select(Task).where(Task.benchmark == benchmark.id)).one()
    task.status = TaskStatus.FINISHED
    database_session.add(benchmark)
    database_session.add(task)
    database_session.flush()
    database_session.add(EvaluationResult(org_id=TEST_ORG_ID, task=task.id, instance_id="task_0", result={"score": 1}))
    database_session.add(FinalEvaluation(org_id=TEST_ORG_ID, benchmark=benchmark.id, final_score=1))
    database_session.commit()
    output_key = f"benchmarks/{run_id}/task_0/output.txt"
    storage.objects["test-bucket", output_key] = b"output bytes"
    storage.modified["test-bucket", output_key] = datetime.now(timezone.utc)
    for endpoint in ["fetch-benchmark", f"fetch-benchmark-metadata/{run_id}", f"benchmarks/{run_id}"]:
        response = client.get(f"/{endpoint}", params={"benchmark_id": run_id})
        assert response.status_code == 200, response.text
        assert response.json()["storage_bucket"] == "test-bucket"

    assert response.json()["cloudwatch_url"] == expected_log_url

    logs_client = Mock()
    logs_client.create_log_group = AsyncMock()
    logs_client.put_retention_policy = AsyncMock()
    logs_client.filter_log_events.return_value = {"events": []}
    async_logs_client = MagicMock()
    async_logs_client.__aenter__.return_value = logs_client

    def cloudwatch_client(_provider: AWSClientProvider) -> Mock:
        return logs_client

    def cloudwatch_async_client(_provider: AWSClientProvider) -> MagicMock:
        return async_logs_client

    monkeypatch.setattr(AWSClientProvider, "cloudwatch_logs_client", cloudwatch_client)
    monkeypatch.setattr(AWSClientProvider, "cloudwatch_logs_async_client", cloudwatch_async_client)
    monkeypatch.setattr(CloudWatchBenchmarkLogSink, "create_benchmark", _create_cloudwatch_benchmark)
    monkeypatch.setattr(CloudWatchBenchmarkLogSink, "write", _write_cloudwatch_log)
    assert isinstance(benchmark.arguments.properties, AWSResources)
    org = database_session.get(Org, TEST_ORG_ID)
    assert org is not None
    runtime = await CloudRuntimeFactory.create_execution_runtime(
        benchmark.managed_start_benchmark_request(),
        org,
        benchmark.id,
        properties=benchmark.arguments.properties,
    )
    runtime.logs.write(f"{run_id}:task_0", [TaskLogLine(received_at=time.time(), message="run log", fields={})])
    expected_log_group = f"deployment-log-group/tenants/{TEST_ORG_ID}/{run_id}"
    assert logs_client.create_log_group.call_args.kwargs["logGroupName"] == expected_log_group
    assert logs_client.put_log_events.call_args.kwargs["logGroupName"] == expected_log_group
    logs_response = client.get(f"/benchmarks/{run_id}/logs")
    assert logs_response.status_code == 200, logs_response.text
    assert logs_client.filter_log_events.call_args.kwargs["logGroupName"] == expected_log_group

    result = client.get("/retrieve-results", params={"benchmark_id": run_id, "s3": True})
    assert result.status_code == 200, result.text
    result_key = f"benchmarks/{run_id}/swebench.json"
    assert result.json()["s3_url"] == f"s3://test-bucket/{result_key}"
    saved_result = storage.objects["test-bucket", result_key]
    assert json.loads(saved_result)["evaluation_results"]["task_0"]["score"] == 1
    assert client.get("/check-results-exist", params={"benchmark_id": run_id}).json() == {"exists": True}
    artifacts = client.get(f"/benchmarks/{run_id}/artifacts", params={"prefix": "task_0"})
    assert artifacts.status_code == 200, artifacts.text
    assert artifacts.json()["artifacts"][0]["path"] == "task_0/output.txt"
    download = client.get(f"/benchmarks/{run_id}/artifacts/download-url", params={"path": "task_0/output.txt"})
    assert download.status_code == 200, download.text
    assert download.json()["download_url"].startswith("https://test-bucket.example/")
    outputs = client.get(f"/fetch-run-outputs/{run_id}", params={"task_ids": "task_0"})
    assert outputs.status_code == 200, outputs.text
    with tarfile.open(fileobj=io.BytesIO(outputs.content)) as archive:
        output = archive.extractfile("task_0/output.txt")
        assert output is not None and output.read() == b"output bytes"

    monkeypatch.setattr(
        BenchmarkServiceClient,
        "final_score",
        AsyncMock(
            return_value=FinalScoreResponse(
                tasks_evaluated=["task_0"],
                final_score=0.5,
                metadata={},
            )
        ),
    )
    preview = client.get("/preview-results", params={"benchmark_id": run_id})
    assert preview.status_code == 200, preview.text
    archived = [
        content for (bucket, key), content in storage.objects.items() if bucket == "test-bucket" and "/archive/" in key
    ]
    assert archived == [saved_result]
    payloads: list[dict[str, Any]] = []

    async def invoke_lambda(
        _clients: object, _function: str, payload: dict[str, Any], **_arguments: Any
    ) -> dict[str, str]:
        payloads.append(payload)
        return {"reading_plan_url": "https://analysis.example/result"}

    monkeypatch.setattr("tracker.docent_analysis.engine", database_session.get_bind())
    monkeypatch.setattr("tracker.docent_analysis.invoke_lambda", invoke_lambda)
    analysis = client.post(f"/analyze-benchmark/{run_id}", json={"lambda_function": "test-analyzer"})
    assert analysis.status_code == 200 and "event: done" in analysis.text
    assert payloads[0]["s3_bucket"] == "test-bucket"
    finished_attempt = task_attempt_id(task.id, task.started_at)
    monkeypatch.setattr(main_module, "record_prior_attempts", attempts_module.record_prior_attempts)
    retry = client.post(f"/retry-or-resume-benchmark/{run_id}", params={"retry": True}, json={"task_ids": ["task_0"]})
    assert retry.status_code == 200, retry.text
    attempt_path = f"task_0/{finished_attempt}"
    assert ("test-bucket", f"benchmarks/attempts/{run_id}/{attempt_path}/output.txt") not in storage.objects
    database_session.refresh(task)

    async def read_bytes(store: S3ObjectStore, key: str) -> bytes:
        async with store.read_session() as reader:
            return await reader.get_bytes(key)

    monkeypatch.setattr(main_module.S3ObjectStore, "get_bytes", read_bytes)
    await keep_replaced_attempts(
        main_module.S3ObjectStore(_managed_test_runtime("test-bucket")),
        str(run_id),
        "task_0",
        datetime.now(timezone.utc),
    )
    storage.objects["test-bucket", output_key] = b"retried output"
    assert storage.objects["test-bucket", f"benchmarks/attempts/{run_id}/{attempt_path}/output.txt"] == b"output bytes"
    kept = client.get(f"/benchmarks/{run_id}/artifacts", params={"prefix": attempt_path, "attempts": True})
    assert sorted(entry["path"] for entry in kept.json()["artifacts"]) == [
        f"{attempt_path}/attempt.json",
        f"{attempt_path}/output.txt",
    ]
    record = json.loads(storage.objects["test-bucket", f"benchmarks/attempts/{run_id}/{attempt_path}/attempt.json"])
    assert (record["status"], record["error"]) == ("FINISHED", None)
    kept_url = client.get(
        f"/benchmarks/{run_id}/artifacts/download-url", params={"path": f"{attempt_path}/output.txt", "attempts": True}
    )
    assert kept_url.status_code == 200, kept_url.text
    recovery_context = mock_launcher.queued_calls[-1]["execution_context_json"]
    assert recovery_context["start_benchmark_request"]["properties"]["s3_bucket"] == "test-bucket"
    assert recovery_context["start_benchmark_request"]["properties"]["log_group"] == (
        f"deployment-log-group/tenants/{TEST_ORG_ID}"
    )
    assert storage.objects["test-bucket", frozen_key] == b"original bundle"
    for operation, arguments in storage.calls:
        assert arguments["Bucket"] == "test-bucket", (operation, arguments)


@pytest.mark.description("A local Tracker starts a Docker run and drops the client's cloud configuration.")
async def test_local_start_persists_server_root_without_credentials(
    tmp_path: Path,
    contract: AgentContractRequest,
    monkeypatch: MonkeyPatch,
    database_session: Session,
    mock_launcher: Any,
) -> None:
    from tracker.local import config as local_config
    from tracker.local.resources import LocalResources

    secrets_file = tmp_path / "credentials.env"
    secrets_file.write_text("MODEL_KEY=local-model-key\n")
    root = LocalResources(data_root=tmp_path / "server-root", secrets_file=secrets_file)
    monkeypatch.setattr(local_config, "resources", root)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    monkeypatch.setattr(main_module, "SANDBOX_QUEUE_ENABLED", False)
    contract = contract.model_copy(update={"secrets": {"MODEL_KEY": "model-key"}})
    _save_service(database_session, "http://localhost:8001")
    request = StartBenchmarkRequest(
        contract=contract,
        benchmark_name="swebench",
        sandbox_provider="docker",
        sandbox_provider_secret_name="DaytonaSecrets",
    )

    response = local_client.post("/start-benchmark", json=request.model_dump(mode="json"))

    assert response.status_code == 200, response.text
    benchmark_id = UUID(response.json()["benchmark_id"])
    benchmark = database_session.get(Benchmark, benchmark_id)
    assert benchmark is not None
    assert benchmark.arguments.environment == "local"
    assert benchmark.arguments.sandbox_provider == "docker"
    assert benchmark.arguments.sandbox_provider_secret_name is None
    assert benchmark.arguments.properties == root
    assert "local-model-key" not in benchmark.model_dump_json()
    payload = mock_launcher.queued_calls[0]
    queued_request = payload["execution_context_json"]["start_benchmark_request"]
    assert queued_request["properties"] == root.model_dump(mode="json")
    assert "local-model-key" not in str(payload)
    resumed_request = benchmark.local_start_benchmark_request(service_headers={})
    assert resumed_request.properties == root
    assert resumed_request.contract.secrets == {"MODEL_KEY": "model-key"}


@pytest.mark.description("A local run uses its provider file ahead of saved defaults and rejects a different provider.")
@pytest.mark.parametrize(
    ("provider_file", "explicit_provider", "expected"),
    [
        (True, None, "vals_sandbox"),
        (True, "vals_sandbox", "vals_sandbox"),
        (True, "docker", None),
        (False, None, "docker"),
    ],
)
async def test_local_provider_file_default(
    tmp_path: Path,
    contract: AgentContractRequest,
    monkeypatch: MonkeyPatch,
    database_session: Session,
    mock_launcher: Any,
    provider_file: bool,
    explicit_provider: str | None,
    expected: str | None,
) -> None:
    from tracker.local import config as local_config
    from tracker.local.resources import LocalResources

    monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path / "root"))
    monkeypatch.setattr(main_module, "SANDBOX_QUEUE_ENABLED", False)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    database_session.add(UserDefaultProvider(org_id=TEST_ORG_ID, user_id="local", provider="docker"))
    _save_service(database_session, "http://localhost:8001")
    source = tmp_path / "provider.json"
    source.write_text(
        json.dumps(
            {
                "type": "vals_sandbox",
                "VALS_SANDBOX_API_URL": "https://sandbox.test",
                "VALS_SANDBOX_API_KEY": "fake-org-key",
            }
        )
    )
    if provider_file:
        monkeypatch.setenv("SANDBOX_PROVIDER_FILE", str(source))
    else:
        monkeypatch.delenv("SANDBOX_PROVIDER_FILE", raising=False)
    body = StartBenchmarkRequest(contract=contract, benchmark_name="swebench").model_dump(mode="json")
    body.pop("sandbox_provider")
    if explicit_provider is not None:
        body["sandbox_provider"] = explicit_provider

    response = local_client.post("/start-benchmark", json=body)

    if expected is None:
        assert response.status_code == 400, response.text
        assert "does not match" in response.json()["detail"]
        assert mock_launcher.queued_calls == []
    else:
        assert response.status_code == 200, response.text
        benchmark = database_session.get(Benchmark, UUID(response.json()["benchmark_id"]))
        assert benchmark is not None
        assert benchmark.arguments.sandbox_provider == expected
        assert "fake-org-key" not in benchmark.model_dump_json()
        queued = mock_launcher.queued_calls[0]["execution_context_json"]["start_benchmark_request"]
        assert queued["sandbox_provider"] == expected


@pytest.mark.description("A local start with an invalid root is rejected before admission.")
@pytest.mark.parametrize("failure", ["server-unconfigured", "caller-root", "missing-agent"])
async def test_local_start_rejects_invalid_root_before_admission(
    tmp_path: Path,
    contract: AgentContractRequest,
    monkeypatch: MonkeyPatch,
    database_session: Session,
    mock_launcher: Any,
    failure: str,
) -> None:
    from tracker.local import config as local_config
    from tracker.local.resources import LocalResources

    monkeypatch.setattr(
        local_config, "resources", None if failure == "server-unconfigured" else LocalResources(data_root=tmp_path)
    )
    _save_service(database_session, "http://localhost:8001")
    request = {
        "benchmark_name": "swebench",
        "contract": contract.model_dump(mode="json"),
        "sandbox_provider": "docker",
    }
    if failure == "server-unconfigured":
        request.update(environment="local")
    elif failure == "caller-root":
        request["properties"] = {"data_root": str(tmp_path / "caller-root")}
    elif failure == "missing-agent":
        request["contract"] = {"name": "missing-agent"}

    response = local_client.post("/start-benchmark", json=request)

    expected_status = {"server-unconfigured": 400, "caller-root": 422, "missing-agent": 404}[failure]
    assert response.status_code == expected_status, response.text
    assert not database_session.exec(select(Benchmark)).all()
    assert not database_session.exec(select(ExecutorDispatch)).all()
    assert not mock_launcher.queued_calls


@pytest.mark.description(
    "A stopped local run's `--update-agent` copies the pushed agent into its frozen bundle on disk."
)
async def test_local_resume_updates_agent_from_the_local_library(
    tmp_path: Path,
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
    database_session: Session,
    mock_launcher: Any,
) -> None:
    from tracker.local import config as local_config
    from tracker.local.resources import LocalResources
    from tracker.local.runtime import LocalRuntimeFactory
    from tracker.runtime.artifacts import agent_bundle_key, benchmark_agent_bundle_key

    root = LocalResources(data_root=tmp_path / "server-root")
    monkeypatch.setattr(local_config, "resources", root)
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    benchmark = example_benchmark_object
    benchmark.status = BenchmarkStatus.STOPPED
    benchmark.custom_benchmark_service = "http://localhost:8001"
    benchmark.arguments = benchmark.arguments.model_copy(
        update={
            "environment": "local",
            "sandbox_provider": "docker",
            "sandbox_provider_secret_name": None,
            "properties": root,
        }
    )
    database_session.add(benchmark)
    database_session.commit()
    agent_name = benchmark.arguments.contract.name
    objects = LocalRuntimeFactory.create_runtime(root, benchmark.org_id).objects
    await objects.put_bytes(agent_bundle_key(agent_name), b"updated agent")

    response = local_client.post(
        f"/retry-or-resume-benchmark/{benchmark.id}?update_agent=true",
        json={"task_ids": ["task_0"]},
    )

    assert response.status_code == 200, response.text
    assert await objects.get_bytes(benchmark_agent_bundle_key(str(benchmark.id), agent_name)) == b"updated agent"
    assert mock_launcher.queued_calls


@pytest.mark.description("A local run start with cloud callbacks or service secrets returns 422.")
@pytest.mark.parametrize(
    ("field", "message"),
    [
        ({"lambda_function": "callback-fn"}, "Lambda callbacks require S3 storage"),
        (
            {"service_auth_secret_name": "ServiceSecret"},
            "Runs reading the secrets file cannot reference named secrets",
        ),
        (
            {"sandbox_provider_secret_name": "ProviderSecret"},
            "Runs reading the secrets file cannot reference named secrets",
        ),
    ],
    ids=["lambda-function", "service-auth-secret", "provider-secret"],
)
async def test_local_start_rejects_cloud_callbacks_and_service_secrets(
    contract: AgentContractRequest,
    field: dict[str, str],
    message: str,
) -> None:
    response = local_client.post(
        "/start-benchmark",
        json={
            "benchmark_name": "swebench",
            "contract": contract.model_dump(mode="json"),
            "environment": "local",
            "sandbox_provider": "docker",
            **field,
        },
    )

    assert response.status_code == 422, response.text
    assert message in response.text


@pytest.mark.description("Local run metadata reports no storage bucket even when the client sends AWS headers.")
async def test_local_run_metadata_ignores_client_aws_headers(
    tmp_path: Path,
    contract: AgentContractRequest,
    monkeypatch: MonkeyPatch,
    database_session: Session,
    mock_launcher: Any,
) -> None:
    from tracker.local import config as local_config
    from tracker.local.resources import LocalResources

    monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path))
    _save_service(database_session, "http://localhost:8001")
    monkeypatch.setattr(BenchmarkServiceClient, "verify_task_ids", _verify_single_task_id)
    monkeypatch.setattr(main_module, "SANDBOX_QUEUE_ENABLED", False)
    started = local_client.post(
        "/start-benchmark",
        json=StartBenchmarkRequest(contract=contract, benchmark_name="swebench", sandbox_provider="docker").model_dump(
            mode="json"
        ),
    )
    assert started.status_code == 200, started.text
    benchmark_id = started.json()["benchmark_id"]

    for headers in ({}, {"x-harness-aws-access-key-id": "k", "x-harness-aws-secret-access-key": "s"}):
        response = local_client.get(f"/fetch-benchmark-metadata/{benchmark_id}", headers=headers)

        assert response.status_code == 200, response.text
        assert response.json()["storage_bucket"] is None


@pytest.mark.description("A local Tracker answers requests to loopback hosts and refuses other host names.")
@pytest.mark.parametrize(
    ("local", "base_url", "expected_status"),
    [
        (True, "http://localhost", 200),
        (True, "http://127.0.0.1:8000", 200),
        (True, "http://rebound.example", 400),
        (False, "http://tracker.example", 200),
    ],
)
def test_local_tracker_accepts_only_loopback_hosts(
    tmp_path: Path, monkeypatch: MonkeyPatch, local: bool, base_url: str, expected_status: int
) -> None:
    from tracker.local import config as local_config
    from tracker.local.resources import LocalResources

    monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path) if local else None)
    monkeypatch.setattr("main.check_database_connection", lambda: True)

    response = TestClient(app, base_url=base_url).get("/health")

    assert response.status_code == expected_status


@pytest.mark.description("Caller-supplied Lambda functions require an internal org and an allowlisted function name.")
@pytest.mark.parametrize(
    ("auth_required", "org_name", "function_name", "allowed"),
    [
        (True, "external-org", "vals-format-lambda", False),
        (True, "vals", "prod-billing-lambda", False),
        (True, "vals", "arn:aws:lambda:us-east-1:123456789012:function:vals-format-lambda", False),
        (True, "vals", "vals-format-lambda", True),
        (True, "vals", "analysis-conductor", True),
        (True, "vals", "analysis-docent", True),
        (True, "vals", "swebench-final-view-lambda", True),
        (True, "external-org", None, True),
        (False, "external-org", "custom-local-lambda", True),
    ],
)
def test_authorize_lambda_function(
    monkeypatch: MonkeyPatch, auth_required: bool, org_name: str, function_name: str | None, allowed: bool
) -> None:
    monkeypatch.setattr(main_module, "AUTH_REQUIRED", auth_required)
    monkeypatch.setattr(main_module, "may_use_shared_secrets", lambda name: name == "vals")
    org = Org(id=uuid4(), name=org_name, storage_key="bucket")

    if allowed:
        main_module._authorize_lambda_function(function_name, org)
    else:
        with pytest.raises(main_module.HTTPException) as exc_info:
            main_module._authorize_lambda_function(function_name, org)
        assert exc_info.value.status_code == 403
