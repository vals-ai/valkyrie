import base64
import json
import os
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlmodel import Session
from benchmark_service.sandbox import ValsSandboxProviderConfig

from executor_protocol import source_executor_artifact_uri
from tracker.database.models import ExecutorAdmission, ExecutorRelease
from tracker.exceptions import InvalidSandboxConfigurationError, SecretNotFoundError, SecretsError
from tracker.runtime.secrets import resolve_secrets
from tracker.local.resources import LocalResources
from tracker.local.runtime import LocalRuntimeFactory
from tracker.local.secrets import InMemorySecretStore, load_sandbox_provider_file


@pytest.mark.description("A provider file without a valid type cannot supply a run default.")
@pytest.mark.parametrize(
    "content",
    ["not-json", "[]", "{}", '{"type": "unknown"}', '{"type": "vals_sandbox", "VALS_SANDBOX_API_KEY": "private"}'],
)
def test_invalid_provider_file_default(tmp_path: Path, content: str) -> None:
    source = tmp_path / "provider.json"
    source.write_text(content)

    with pytest.raises(InvalidSandboxConfigurationError) as error:
        load_sandbox_provider_file(source)

    assert "private" not in str(error.value)


@pytest.mark.description("A provider JSON file preserves Vals Sandbox credentials without exposing task secrets.")
async def test_vals_sandbox_provider_credentials_stay_out_of_task_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "provider.json"
    source.write_text(
        json.dumps(
            {
                "VALS_SANDBOX_API_URL": "https://sandbox.test",
                "VALS_SANDBOX_API_KEY": "fake-key",
            }
        )
    )
    monkeypatch.setenv("SANDBOX_PROVIDER_FILE", str(source))
    runtime = LocalRuntimeFactory.create_runtime(
        LocalResources(data_root=tmp_path), uuid4(), sandbox_provider="vals_sandbox"
    )

    provider = await runtime.get_sandbox_provider_config()

    assert isinstance(provider, ValsSandboxProviderConfig)
    assert provider.VALS_SANDBOX_API_URL == "https://sandbox.test"
    with pytest.raises(SecretNotFoundError):
        await runtime.secrets.get("VALS_SANDBOX_API_KEY")
    assert "sandbox_provider_file" not in runtime.resources.model_dump()


@pytest.mark.description("Invalid provider files fail without including credential values in the error.")
@pytest.mark.parametrize("content", ["not-json", "[]", "{}", '{"VALS_SANDBOX_API_KEY": "private"}'])
async def test_invalid_provider_file(tmp_path: Path, content: str, monkeypatch: pytest.MonkeyPatch) -> None:
    source = tmp_path / "provider.json"
    source.write_text(content)
    monkeypatch.setenv("SANDBOX_PROVIDER_FILE", str(source))
    runtime = LocalRuntimeFactory.create_runtime(
        LocalResources(data_root=tmp_path), uuid4(), sandbox_provider="vals_sandbox"
    )

    with pytest.raises(InvalidSandboxConfigurationError) as error:
        await runtime.get_sandbox_provider_config()

    assert "private" not in str(error.value)


@pytest.mark.description("A JSON file supports other providers while an unset file preserves dotenv loading.")
@pytest.mark.parametrize("json_file", [True, False])
async def test_provider_file_and_legacy_dotenv(
    tmp_path: Path, json_file: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "provider"
    source.write_text(
        json.dumps({"MODAL_TOKEN_ID": "ak-id", "MODAL_TOKEN_SECRET": "as-secret"})
        if json_file
        else "MODAL_TOKEN_ID=ak-id\nMODAL_TOKEN_SECRET=as-secret\n"
    )
    if json_file:
        monkeypatch.setenv("SANDBOX_PROVIDER_FILE", str(source))
    else:
        monkeypatch.delenv("SANDBOX_PROVIDER_FILE", raising=False)
    resources = LocalResources(data_root=tmp_path, secrets_file=None if json_file else source)
    runtime = LocalRuntimeFactory.create_runtime(resources, uuid4(), sandbox_provider="modal")

    provider = await runtime.get_sandbox_provider_config()

    assert provider.type == "modal"
    assert provider.model_dump()["MODAL_TOKEN_ID"] == "ak-id"


@pytest.mark.description("A provider file must use an absolute path and must exist.")
@pytest.mark.parametrize("relative", [False, True])
async def test_invalid_provider_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, relative: bool) -> None:
    monkeypatch.setenv("SANDBOX_PROVIDER_FILE", "provider.json" if relative else str(tmp_path / "missing.json"))
    runtime = LocalRuntimeFactory.create_runtime(
        LocalResources(data_root=tmp_path), uuid4(), sandbox_provider="vals_sandbox"
    )

    with pytest.raises(InvalidSandboxConfigurationError, match="absolute path" if relative else "as JSON"):
        await runtime.get_sandbox_provider_config()


@pytest.mark.description(
    (
        "The supplied file selects local execution and its executor release.\n"
        "\n"
        "Test cases:\n"
        "- Without a file, the server runs AWS execution and registers no release.\n"
        "- With a file, the server runs local execution and activates a source release for this checkout."
        "\n- The private listener binds beyond loopback and trusts forwarded headers from its VPC CIDRs."
    )
)
@pytest.mark.parametrize(("local", "host"), [(False, None), (True, None), (True, "0.0.0.0")])
def test_server_configuration_selects_execution_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, database_session: Session, local: bool, host: str | None
) -> None:
    from tracker import serve
    from tracker.local import config

    monkeypatch.setattr(config, "resources", None)
    monkeypatch.delenv("TRACKER_FORWARDED_ALLOW_IPS", raising=False)
    local_key = base64.b64encode(b"local-test-control-key".ljust(32, b"0")).decode()
    if local:
        monkeypatch.setenv("EXECUTOR_PAYLOAD_LOCAL_KEY", local_key)
    else:
        monkeypatch.delenv("EXECUTOR_PAYLOAD_LOCAL_KEY", raising=False)
    argv = ["tracker.serve"]
    if local:
        configuration = tmp_path / "server.yaml"
        configuration.write_text(f"data_root: {tmp_path}\n")
        argv.extend(["--config", str(configuration)])
    if host is not None:
        argv.extend(["--host", host])
        monkeypatch.setenv("TRACKER_FORWARDED_ALLOW_IPS", "10.0.0.0/16,10.1.0.0/16")
    monkeypatch.setattr("sys.argv", argv)
    monkeypatch.setattr("tracker.database.session.engine", database_session.bind)
    monkeypatch.setattr("tracker.executor.dispatch_recovery.engine", database_session.bind)
    run = Mock()
    server = Mock()
    monkeypatch.setattr(serve.uvicorn, "run", run)
    monkeypatch.setattr(serve.uvicorn, "Server", server)
    monkeypatch.setattr(serve.uvicorn.Config, "bind_socket", lambda self: nullcontext(Mock()))
    monkeypatch.setattr(
        "tracker.repositories.advisory_lock.local_tracker_lock",
        lambda engine: Mock(acquire=AsyncMock(return_value=True)),
    )

    serve.main()

    assert (config.resources is not None) == local
    if config.resources is not None:
        assert config.resources.data_root == tmp_path.resolve()
        assert config.resources.secrets_file is None
        assert server.call_args.args[0].host == (host or "127.0.0.1")
        assert server.call_args.args[0].workers == 1
        assert server.call_args.args[0].proxy_headers is True
        if host is not None:
            assert server.call_args.args[0].forwarded_allow_ips == "10.0.0.0/16,10.1.0.0/16"
        assert not run.called
    else:
        assert run.call_args.kwargs["host"] == (host or "0.0.0.0")
        assert run.call_args.kwargs["workers"] == 2
        assert run.call_args.kwargs["forwarded_allow_ips"] is None
        assert not server.called

    database_session.expire_all()
    admission = database_session.get(ExecutorAdmission, 1)
    assert admission is not None
    assert (admission.release_id is not None) == local
    if admission.release_id is not None:
        release = database_session.get(ExecutorRelease, admission.release_id)
        assert release is not None
        assert release.artifact_uri == source_executor_artifact_uri(Path(serve.__file__).resolve().parents[1])
        assert os.environ["EXECUTOR_LAUNCHER"] == "local"
        assert len(base64.b64decode(os.environ["EXECUTOR_PAYLOAD_LOCAL_KEY"])) == 32


@pytest.mark.description("Persist artifacts without allowing another organization to read them.")
async def test_local_runtime_scopes_files_and_keeps_secrets_in_memory(tmp_path: Path) -> None:
    org_id = uuid4()
    references = {"API_KEY": "agent-key"}
    secrets = InMemorySecretStore(references, {"API_KEY": "transient-value"})
    runtime = LocalRuntimeFactory.create_runtime(LocalResources(data_root=tmp_path), org_id, secrets=secrets)
    await runtime.objects.put_bytes("agent.zip", b"agent")
    assert await resolve_secrets(references, runtime.secrets) == {"API_KEY": "transient-value"}
    assert runtime.artifacts.object_location("agent.zip") == str(tmp_path / "orgs" / str(org_id) / "objects/agent.zip")
    assert (await runtime.get_sandbox_provider_config()).type == "docker"
    reopened = LocalRuntimeFactory.create_runtime(LocalResources(data_root=tmp_path), org_id)
    assert await reopened.objects.get_bytes("agent.zip") == b"agent"
    other = LocalRuntimeFactory.create_runtime(LocalResources(data_root=tmp_path), uuid4())
    assert not await other.objects.exists("agent.zip")
    assert all(b"transient-value" not in path.read_bytes() for path in tmp_path.rglob("*") if path.is_file())


@pytest.mark.description("Reject a configuration that names both a secrets file and Secrets Manager.")
def test_local_resources_accept_one_secrets_source(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not both"):
        LocalResources(data_root=tmp_path, secrets_file=tmp_path / "a.env", secrets_manager_region="us-east-1")


@pytest.mark.description(
    "Each dispatch rereads the declared secrets, and a missing provider key such as `DAYTONA_API_KEY` raises `SecretsError`."
)
async def test_executor_reads_only_declared_credentials_fresh_for_each_dispatch(tmp_path: Path) -> None:
    from tracker.database.models import Benchmark, Org
    from tracker.types import AgentContractRequest, LocalBenchmarkArguments
    from tracker.executor.dependencies import get_execution_runtime
    from tracker.types import StartBenchmarkRequest

    source = tmp_path / "existing.env"
    root = tmp_path / "artifacts"
    org = Org(id=uuid4(), name="local")
    contract = AgentContractRequest(name="agent", secrets={"MODEL_KEY": "model-key"})
    properties = LocalResources(data_root=root, secrets_file=source)
    request = StartBenchmarkRequest(
        environment="local", sandbox_provider="docker", contract=contract, benchmark_name="test"
    )
    benchmark = Benchmark(
        org_id=org.id,
        name="test",
        arguments=LocalBenchmarkArguments(
            environment="local", properties=properties, contract=contract, concurrency=1, sandbox_provider="docker"
        ),
    )
    for value in ("first-key", "rotated-key"):
        source.write_text(f"MODEL_KEY={value}\nUNRELATED_KEY=must-not-inject\n", encoding="utf-8")
        runtime = await get_execution_runtime(
            request,
            benchmark_id=benchmark.id,
            org_id=org.id,
            org_name=org.name,
            org_storage_key=org.storage_key,
            saved_environment=benchmark.arguments.environment,
            saved_properties=benchmark.arguments.properties,
            saved_sandbox_provider=benchmark.arguments.sandbox_provider,
            saved_sandbox_provider_secret_name=benchmark.arguments.sandbox_provider_secret_name,
            context_version=None,
        )
        assert await resolve_secrets(contract.secrets, runtime.secrets) == {"MODEL_KEY": value}
        with pytest.raises(SecretsError, match="no values"):
            await runtime.secrets.get("UNRELATED_KEY")
        assert value not in benchmark.model_dump_json()
        assert all(value.encode() not in path.read_bytes() for path in root.rglob("*") if path.is_file())
    assert source.read_text(encoding="utf-8") == "MODEL_KEY=rotated-key\nUNRELATED_KEY=must-not-inject\n"
    source.write_text("UNRELATED_KEY=present\n", encoding="utf-8")
    with pytest.raises(SecretsError, match="no value for MODEL_KEY"):
        await get_execution_runtime(
            request,
            benchmark_id=benchmark.id,
            org_id=org.id,
            org_name=org.name,
            org_storage_key=org.storage_key,
            saved_environment=benchmark.arguments.environment,
            saved_properties=benchmark.arguments.properties,
            saved_sandbox_provider=benchmark.arguments.sandbox_provider,
            saved_sandbox_provider_secret_name=benchmark.arguments.sandbox_provider_secret_name,
            context_version=None,
        )
    provider_contract = AgentContractRequest(name="agent", secrets={"DAYTONA_API_KEY": "provider-key"})
    with pytest.raises(SecretsError, match="sandbox provider settings: DAYTONA_API_KEY"):
        await get_execution_runtime(
            request.model_copy(update={"contract": provider_contract}),
            benchmark_id=benchmark.id,
            org_id=org.id,
            org_name=org.name,
            org_storage_key=org.storage_key,
            saved_environment=benchmark.arguments.environment,
            saved_properties=benchmark.arguments.properties,
            saved_sandbox_provider=benchmark.arguments.sandbox_provider,
            saved_sandbox_provider_secret_name=benchmark.arguments.sandbox_provider_secret_name,
            context_version=None,
        )


@pytest.mark.description(
    "A local Tracker exits before startup recovery while another local Tracker holds the database."
)
def test_second_local_tracker_exits(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from tracker import serve
    from tracker.local import config

    monkeypatch.setattr(config, "resources", None)
    monkeypatch.setenv("EXECUTOR_LAUNCHER", "ecs")
    configuration = tmp_path / "server.yaml"
    configuration.write_text(f"data_root: {tmp_path}\n")
    monkeypatch.setattr("sys.argv", ["tracker.serve", "--config", str(configuration)])
    monkeypatch.setattr(
        "tracker.repositories.advisory_lock.local_tracker_lock",
        lambda engine: Mock(acquire=AsyncMock(return_value=False)),
    )
    recover = Mock()
    monkeypatch.setattr("tracker.executor.dispatch_recovery.recover_interrupted_local_dispatches", recover)

    with pytest.raises(SystemExit, match="Another local Tracker"):
        serve.main()
    assert not recover.called
