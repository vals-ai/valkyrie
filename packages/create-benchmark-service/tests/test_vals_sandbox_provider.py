from __future__ import annotations

import asyncio
import gzip
import hashlib
import io
import json
import random
import ssl
import tarfile
from collections.abc import AsyncIterator
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from pydantic import ValidationError

from benchmark_service.sandbox import (
    ComposeSandbox,
    ComposeSource,
    DockerfileSource,
    ExecResult,
    ImageSource,
    MissingSandboxConfigError,
    Resources,
    SandboxAccountRejectedError,
    SandboxBuildError,
    SandboxCommandError,
    SandboxConnectionError,
    SandboxCreateRequest,
    SandboxError,
    SandboxNotFoundError,
    SandboxQuery,
    SandboxReservationDemand,
    SnapshotSource,
    TargetedSnapshotSource,
    UnsupportedSandboxConfigError,
    ValsSandboxProviderConfig,
    VolumeMount,
    priced_provider_types,
    sandbox_provider_config_from_mapping,
)
from benchmark_service.sandbox import vals_sandbox
from benchmark_service.sandbox.vals_sandbox import ValsSandboxProvider, is_dind

API = "https://vals-sandbox.test"
ENVD = "https://envd.test"
S3 = "https://s3.test/uploads/context.tar.gz"
TEMPLATE_ID = "tpl-1"
SANDBOX_ID = "sbx-" + "a" * 32
CREATED = datetime(2026, 11, 23, 12, 0, tzinfo=UTC)
STARTED = CREATED + timedelta(seconds=30)
IMAGE = ImageSource(image="python:3.12-slim")
DIND = "docker:28.3.3-dind"
PINNED_DIND = f"{DIND}@sha256:{'a' * 64}"


def _template(state: str = "ready", **fields: Any) -> dict[str, Any]:
    ref = "ref-1" if state == "ready" else None
    return {"id": TEMPLATE_ID, "state": state, "ref": ref, "error": None} | fields


def _view(state: str = "running", **fields: Any) -> dict[str, Any]:
    return {
        "id": SANDBOX_ID,
        "state": state,
        "desired_state": "running",
        "labels": {"run-id": "r1", "cbs.name": "task-1"},
        "resources": {"vcpu": 2, "memory_gib": 4, "disk_gib": 8, "docker": False, "arch": "x86_64", "gpu": 0},
        "network": {"type": "allow_all"},
        "backend": "microvm",
        "aws_id": "microvm-0001",
        "hourly_cost_usd": 0.5,
        "error": None,
        "retryable": False,
        "created_at": CREATED.isoformat(),
        "started_at": STARTED.isoformat(),
        "ended_at": None,
        "deadline": (CREATED + timedelta(hours=8)).isoformat(),
    } | fields


def _error(code: str, message: str) -> dict[str, Any]:
    return {"error": {"code": code, "message": message, "retryable": False}}


def _request(**fields: Any) -> SandboxCreateRequest:
    defaults: dict[str, Any] = {
        "source": IMAGE,
        "resources": Resources(vcpu=2, memory=4, disk=8),
        "name": "task-1",
        "labels": {"run-id": "r1"},
        "env_vars": {},
        "auto_stop_interval": 0,
        "create_timeout": 600,
    }
    return SandboxCreateRequest(**(defaults | fields))


class _Dropped(httpx.AsyncByteStream):
    def __init__(self, data: bytes) -> None:
        self.data = data

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield self.data
        raise httpx.ReadError("connection dropped")


class FakeVals:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.failures: list[httpx.Response | httpx.TransportError] = []
        self.views = [_view()]
        self.templates = [_template()]
        self.pages: list[dict[str, Any]] = []
        self.quotas: list[dict[str, Any]] = []
        self.log: list[dict[str, Any]] = [{"stdout": "hello "}, {"stderr": "world"}, {"exit_code": 0}]
        self.stream_faults: list[str] = []
        self.files: dict[str, bytes] = {}
        self.endpoint: dict[str, Any] = {
            "url": ENVD,
            "headers": {"X-aws-proxy-auth": "envd-token"},
            "tls_cert": None,
            "expires_at": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
        }

    def provider(self, timeout_seconds: int = 8 * 60 * 60, handle: Any = None) -> ValsSandboxProvider:
        config = ValsSandboxProviderConfig(
            VALS_SANDBOX_API_URL=API, VALS_SANDBOX_API_KEY="org-key", VALS_SANDBOX_TIMEOUT_SECONDS=timeout_seconds
        )
        return ValsSandboxProvider(config, httpx.MockTransport(handle or self.handle))

    def outage(self, method: str, count: int) -> ValsSandboxProvider:
        """A provider whose first ``count`` requests of ``method`` are refused at the connection."""
        left = [count]

        def handle(request: httpx.Request) -> httpx.Response:
            if request.method == method and left[0]:
                left[0] -= 1
                self.requests.append(request)
                raise httpx.ConnectError("connection refused")
            return self.handle(request)

        return self.provider(handle=handle)

    def sent(self, method: str, path: str) -> list[httpx.Request]:
        return [request for request in self.requests if (request.method, request.url.path) == (method, path)]

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.failures:
            failure = self.failures.pop(0)
            if isinstance(failure, httpx.TransportError):
                raise failure
            return failure
        params = request.url.params
        match request.method, request.url.path.replace(SANDBOX_ID, "{id}"):
            case "POST", "/v1/sandboxes":
                return httpx.Response(202, json=_view("queued"))
            case "GET", "/v1/sandboxes":
                return httpx.Response(200, json=self.pages.pop(0))
            case "GET", "/v1/sandboxes/{id}":
                return httpx.Response(200, json=self.views.pop(0) if len(self.views) > 1 else self.views[0])
            case "DELETE", "/v1/sandboxes/{id}":
                return httpx.Response(202, json=_view(desired_state="ended"))
            case "POST", "/v1/sandboxes:delete":
                return httpx.Response(202, json={"count": 2})
            case "POST", "/v1/sandboxes/{id}/connect" if self.views[0]["state"] != "running":
                return httpx.Response(409, json=_error("conflict", f"sandbox {SANDBOX_ID} is {self.views[0]['state']}"))
            case "POST", "/v1/sandboxes/{id}/connect":
                return httpx.Response(200, json=self.endpoint)
            case "PUT", "/v1/sandboxes/{id}/network" if self.views[0]["state"] not in ("running", "paused"):
                return httpx.Response(409, json=_error("conflict", f"sandbox {SANDBOX_ID} is {self.views[0]['state']}"))
            case "PUT", "/v1/sandboxes/{id}/network":
                return httpx.Response(204)
            case "POST", "/v1/uploads":
                body = json.loads(request.content)
                return httpx.Response(201, json={"sha256": body["sha256"], "url": S3, "headers": {"x-amz-a": "b"}})
            case "PUT", "/uploads/context.tar.gz":
                return httpx.Response(200)
            case "POST", "/v1/templates":
                return httpx.Response(202, json={"id": TEMPLATE_ID, "state": "building", "ref": None, "error": None})
            case "GET", "/v1/templates/tpl-1":
                return httpx.Response(200, json=self.templates.pop(0) if len(self.templates) > 1 else self.templates[0])
            case "GET", "/v1/capacity":
                return httpx.Response(200, json={"pool": "dev", "quotas": self.quotas})
            case "POST", "/processes":
                return httpx.Response(200, json={"pid": "p1"})
            case "GET", "/processes/p1/events":
                return self.events(int(params["offset"]))
            case "POST", "/processes/p1/kill":
                return httpx.Response(200, json={"ok": True})
            case "PUT", "/files":
                self.files[params["path"]] = request.content
                return httpx.Response(200, json={"ok": True})
            case "GET", "/files" if params["path"] in self.files:
                return httpx.Response(200, content=self.files[params["path"]])
            case _:
                return httpx.Response(404, json=_error("not_found", f"no {request.method} {request.url.path}"))

    def events(self, offset: int) -> httpx.Response:
        fault = self.stream_faults.pop(0) if self.stream_faults else None
        if fault == "unavailable":
            return httpx.Response(503, text="upstream unavailable")
        if fault == "eof":
            return httpx.Response(200, content=b'{"heartbeat": true}\n')
        lines = [json.dumps(event) + "\n" for event in self.log[offset:]]
        if fault == "drop":
            return httpx.Response(200, stream=_Dropped((lines[0] + '{"heartbeat": true}\n').encode()))
        return httpx.Response(200, content=('{"heartbeat": true}\n' + "".join(lines)).encode())


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    async def sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(asyncio, "sleep", sleep)


@pytest.fixture(scope="module")
def envd_certificate(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    """A self-signed certificate for a host name that is not the address the test connects to."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "envd")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName("envd.invalid")]), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(key.public_key()), critical=False)
        .sign(key, hashes.SHA256())
    )
    directory = tmp_path_factory.mktemp("envd-cert")
    cert_file, key_file = directory / "envd.crt", directory / "envd.key"
    cert_file.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(
        key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    return cert_file, key_file


def test_a_request_config_never_takes_the_host_key_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VALS_SANDBOX_API_URL", API)
    monkeypatch.setenv("VALS_SANDBOX_API_KEY", "host-key")

    with pytest.raises(ValidationError, match="VALS_SANDBOX_API_KEY"):
        sandbox_provider_config_from_mapping({"type": "vals_sandbox", "VALS_SANDBOX_API_URL": "https://other.test"})

    config = ValsSandboxProviderConfig.from_env()

    assert (config.VALS_SANDBOX_API_URL, config.VALS_SANDBOX_API_KEY) == (API, "host-key")
    assert config.VALS_SANDBOX_TIMEOUT_SECONDS == 8 * 60 * 60

    monkeypatch.delenv("VALS_SANDBOX_API_KEY")
    with pytest.raises(MissingSandboxConfigError, match="VALS_SANDBOX_API_KEY"):
        ValsSandboxProviderConfig.from_env()


def test_each_org_key_gets_its_own_admission_pool() -> None:
    def pool(key: str) -> str:
        config = ValsSandboxProviderConfig(VALS_SANDBOX_API_URL=API, VALS_SANDBOX_API_KEY=key)
        return ValsSandboxProvider(config).admission_pool_id

    assert pool("key-a") == pool("key-a")
    assert pool("key-a") != pool("key-b")
    assert pool("key-a").startswith("vals_sandbox:vals-sandbox.test:")
    assert "key-a" not in pool("key-a")
    assert "vals_sandbox" in priced_provider_types()


class TestHostpool:
    image = ImageSource(image="123456789012.dkr.ecr.us-east-1.amazonaws.com/task@sha256:" + "a" * 64)

    @pytest.fixture
    def fake(self) -> FakeVals:
        return FakeVals()

    @pytest.fixture
    def provider(self, fake: FakeVals) -> ValsSandboxProvider:
        return ValsSandboxProvider(
            ValsSandboxProviderConfig(
                VALS_SANDBOX_API_URL=API, VALS_SANDBOX_API_KEY="org-key", VALS_SANDBOX_BACKEND="hostpool"
            ),
            httpx.MockTransport(fake.handle),
        )

    @pytest.mark.description(
        "The opted-in provider sends the pool label without changing task labels or network policy."
    )
    async def test_create(self, provider: ValsSandboxProvider, fake: FakeVals) -> None:
        fake.views = [_view(backend="hostpool", labels={"vals-sandbox:backend": "hostpool"})]
        request = _request(source=self.image, network_block_all=True)

        await provider.prepare_image(request)
        await provider.create_sandbox(request)

        spec = json.loads(fake.sent("POST", "/v1/sandboxes")[0].content)["spec"]
        assert spec["metadata"] == {"run-id": "r1", "cbs.name": "task-1", "vals-sandbox:backend": "hostpool"}
        assert spec["network"] == {"type": "deny_all"}
        assert request.labels == {"run-id": "r1"}
        assert not fake.sent("POST", "/v1/templates")

    @pytest.mark.description("A full Lambda quota blocks default placement but does not block the separate host pool.")
    async def test_admission(self, provider: ValsSandboxProvider, fake: FakeVals) -> None:
        fake.quotas = [{"arch": "x86_64", "total_gib": 10, "used_gib": 10}]
        resources = Resources(vcpu=2, memory=4, disk=8)
        default = fake.provider()

        demand = await provider.reservable_demand(self.image, resources)
        [domain] = await provider.get_capacity_domains()

        assert provider.admission_pool_id != default.admission_pool_id
        assert demand == SandboxReservationDemand(
            target_id="vals-sandbox.test", sandbox_class="hostpool-x86_64", vcpu=0, memory=0, disk=0, gpu=0
        )
        assert (domain.target_id, domain.sandbox_class) == (demand.target_id, demand.sandbox_class)
        assert await provider.get_capacity() is None
        assert await provider.check_admission(self.image, resources)
        assert not fake.requests
        assert not await default.check_admission(self.image, resources)

    @pytest.mark.description("The provider requests deletion when the server does not confirm pool placement.")
    @pytest.mark.parametrize("backend", [None, "ec2"])
    async def test_wrong_backend(self, provider: ValsSandboxProvider, fake: FakeVals, backend: str | None) -> None:
        fake.views = [_view(backend=backend, labels={"vals-sandbox:backend": "hostpool"})]

        with pytest.raises(UnsupportedSandboxConfigError, match="did not confirm"):
            await provider.create_sandbox(_request(source=self.image))

        assert fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")

    @pytest.mark.description("Neither pool deletes a hostpool VM when its create label is missing.")
    async def test_missing_label(self, provider: ValsSandboxProvider, fake: FakeVals) -> None:
        fake.views = [_view(backend="hostpool")]

        with pytest.raises(UnsupportedSandboxConfigError, match="admission pool"):
            await provider.create_sandbox(_request(source=self.image))
        with pytest.raises(SandboxNotFoundError):
            await fake.provider().delete_sandbox(SANDBOX_ID)

        assert not fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")

    @pytest.mark.description("Cleanup with a shared key and name sees and deletes only the selected pool's sandbox.")
    @pytest.mark.parametrize("opted_in", [False, True])
    @pytest.mark.parametrize("state", ["queued", "creating", "running"])
    async def test_cleanup(self, provider: ValsSandboxProvider, fake: FakeVals, opted_in: bool, state: str) -> None:
        selected = provider if opted_in else fake.provider()
        plain = _view(state, backend="microvm" if state == "running" else None)
        pool = _view(state, backend="hostpool" if state == "running" else None)
        pool["labels"]["vals-sandbox:backend"] = "hostpool"
        own, other = (pool, plain) if opted_in else (plain, pool)
        other["id"] = "sbx-" + "b" * 32
        fake.pages = [{"items": [other], "next_cursor": "next"}, {"items": [own], "next_cursor": None}] * 3

        assert [item.id async for item in selected.list_sandboxes(SandboxQuery(labels={}))] == [SANDBOX_ID]
        assert (await selected.get_sandbox("task-1")).id == SANDBOX_ID
        await selected.delete_sandboxes({"run-id": "r1"})

        [bulk] = fake.sent("POST", "/v1/sandboxes:delete")
        assert json.loads(bulk.content) == (
            {"labels": {"run-id": "r1", "vals-sandbox:backend": "hostpool"}}
            if opted_in
            else {"labels": {"run-id": "r1"}, "without_labels": ["vals-sandbox:backend"]}
        )
        assert not [call for call in fake.requests if call.method == "DELETE"]
        fake.views = [own]
        await selected.delete_sandbox(SANDBOX_ID)

        fake.views = [other | {"id": SANDBOX_ID}]
        with pytest.raises(SandboxNotFoundError):
            await selected.delete_sandbox(SANDBOX_ID)
        assert len(fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")) == 1

    @pytest.mark.description("Unsupported pool requests fail before any upload, build or create.")
    @pytest.mark.parametrize(
        "task",
        [
            _request(source=DockerfileSource(dockerfile="/missing/Dockerfile")),
            _request(source=ImageSource(image="123456789012.dkr.ecr.us-east-1.amazonaws.com/task:latest")),
            _request(source=image, resources=Resources(vcpu=2, memory=4, disk=8, gpu=1)),
        ],
    )
    async def test_unsupported(self, provider: ValsSandboxProvider, fake: FakeVals, task: SandboxCreateRequest) -> None:
        with pytest.raises(UnsupportedSandboxConfigError, match="Hostpool requires"):
            await provider.create_sandbox(task)

        assert not fake.requests

    @pytest.mark.description("Neither task labels nor the host environment can opt a request config into the pool.")
    async def test_reserved_label(self, fake: FakeVals, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("VALS_SANDBOX_BACKEND", "hostpool")

        with pytest.raises(UnsupportedSandboxConfigError, match="task labels"):
            await fake.provider().create_sandbox(
                _request(source=self.image, labels={"vals-sandbox:backend": "hostpool"})
            )

        assert not fake.requests


@pytest.mark.usefixtures("no_sleep")
async def test_create_sends_the_spec_under_one_idempotency_key_and_waits_until_running() -> None:
    fake = FakeVals()
    fake.failures = [httpx.Response(503, json=_error("unavailable", "database down")), httpx.ConnectError("refused")]
    fake.views = [_view("creating"), _view("running")]
    request = _request(
        requires_nested_docker=True,
        env_vars={"A": "1"},
        network_block_all=True,
        sandbox_secrets={"TOKEN": "arn:aws:secretsmanager:us-east-1:123456789012:secret:token"},
        volumes=[VolumeMount(name="cache", mount_path="/cache", subpath="runs/{run_id}")],
    )

    sandbox = await fake.provider().create_sandbox(request)

    posts = fake.sent("POST", "/v1/sandboxes")
    assert len(posts) == 3
    assert len({post.headers["Idempotency-Key"] for post in posts}) == 1
    assert posts[-1].headers["Authorization"] == "Bearer org-key"
    assert json.loads(posts[-1].content)["spec"] == {
        "template": {"type": "image", "image": "python:3.12-slim"},
        "resources": {"vcpu": 2, "memory_gib": 4, "disk_gib": 8, "docker": True, "gpu": 0, "gpu_type": None},
        "network": {"type": "deny_all"},
        "env": {"A": "1"},
        "metadata": {"run-id": "r1", "cbs.name": "task-1"},
        "secrets": {"TOKEN": "arn:aws:secretsmanager:us-east-1:123456789012:secret:token"},
        "volumes": [
            {
                "name": "cache",
                "mount_path": "/cache",
                "read_only": False,
                "create_if_missing": False,
                "subpath": "runs/r1",
            }
        ],
        "timeout_seconds": 8 * 60 * 60,
        "create_timeout_seconds": 600,
    }

    assert [poll.url.params["wait"] for poll in fake.sent("GET", f"/v1/sandboxes/{SANDBOX_ID}")] == ["20", "20"]
    assert (sandbox.id, sandbox.name, sandbox.state) == (SANDBOX_ID, "task-1", "running")
    assert (sandbox.labels, sandbox.created_at) == ({"run-id": "r1"}, CREATED)


async def test_create_sends_a_snapshot_as_a_built_template() -> None:
    fake = FakeVals()
    image = "arn:aws:lambda:us-east-1:123456789012:microvm-image:vsbx-1"

    await fake.provider().create_sandbox(_request(source=SnapshotSource(snapshot=image)))
    spec = json.loads(fake.sent("POST", "/v1/sandboxes")[0].content)["spec"]
    assert spec["template"] == {"type": "built", "ref": image}


async def test_create_builds_a_dockerfile_as_a_server_template(tmp_path: Path) -> None:
    fake = FakeVals()
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text("FROM python:3.12-slim\nCOPY app.py /app/\n")
    (tmp_path / "app.py").write_text("print('hi')\n")
    source = DockerfileSource(dockerfile=str(dockerfile), build_timeout=18000)

    await fake.provider().create_sandbox(_request(source=source, requires_nested_docker=True))

    [announce] = fake.sent("POST", "/v1/uploads")
    [put] = fake.sent("PUT", "/uploads/context.tar.gz")
    upload = json.loads(announce.content)
    assert upload == {"sha256": hashlib.sha256(put.content).hexdigest(), "size_bytes": len(put.content)}
    assert put.headers["x-amz-a"] == "b"
    assert "authorization" not in put.headers
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(put.content))) as archive:
        assert sorted(archive.getnames()) == ["Dockerfile", "app.py"]
    assert json.loads(fake.sent("POST", "/v1/templates")[0].content) == {
        "template": {"type": "dockerfile", "dockerfile": dockerfile.read_text(), "context_sha256": upload["sha256"]},
        "resources": {"vcpu": 2, "memory_gib": 4, "disk_gib": 8, "docker": True},
    }
    assert [poll.url.params["wait"] for poll in fake.sent("GET", f"/v1/templates/{TEMPLATE_ID}")] == ["20"]
    spec = json.loads(fake.sent("POST", "/v1/sandboxes")[0].content)["spec"]
    assert spec["template"] == {"type": "built", "ref": "ref-1"}
    assert spec["create_timeout_seconds"] == 1800


async def test_the_build_context_keeps_empty_directories_and_their_modes(tmp_path: Path) -> None:
    fake = FakeVals()
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text("FROM python:3.12-slim\nCOPY empty/ /empty/\n")
    (tmp_path / "empty").mkdir()
    (tmp_path / "empty").chmod(0o750)

    await fake.provider().create_sandbox(_request(source=DockerfileSource(dockerfile=str(dockerfile))))

    [put] = fake.sent("PUT", "/uploads/context.tar.gz")
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(put.content))) as archive:
        empty = archive.getmember("empty")
    assert (empty.isdir(), empty.mode) == (True, 0o750)


def test_the_build_context_stops_at_the_limit_before_it_reads_the_rest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(vals_sandbox, "_MAX_CONTEXT_BYTES", 1 << 20)
    (tmp_path / "Dockerfile").write_text("FROM python:3.12-slim\n")
    (tmp_path / "blob").write_bytes(random.randbytes(4 << 20))

    with pytest.raises(SandboxBuildError, match="over 1048576 bytes"):
        vals_sandbox._context_archive(tmp_path)  # pyright: ignore[reportPrivateUsage]


async def test_a_gpu_dockerfile_builds_on_the_largest_microvm_with_its_disk(tmp_path: Path) -> None:
    fake = FakeVals()
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text("FROM nvidia/cuda:12.4.1-runtime-ubuntu22.04\nUSER root\n")
    resources = Resources(vcpu=32, memory=64, disk=200, gpu=1, gpu_type="H100")

    await fake.provider().create_sandbox(
        _request(source=DockerfileSource(dockerfile=str(dockerfile)), resources=resources)
    )

    body = json.loads(fake.sent("POST", "/v1/templates")[0].content)
    assert body["resources"] == {"vcpu": 16, "memory_gib": 32, "disk_gib": 128, "docker": False}


async def test_a_failed_template_build_raises_its_error(tmp_path: Path) -> None:
    fake = FakeVals()
    fake.templates = [{"id": TEMPLATE_ID, "state": "failed", "ref": None, "error": "COPY failed: no app.py"}]
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text("FROM python:3.12-slim\nCOPY app.py /app/\n")

    with pytest.raises(SandboxBuildError, match="COPY failed") as raised:
        await fake.provider().create_sandbox(_request(source=DockerfileSource(dockerfile=str(dockerfile))))
    assert raised.value.build_log == "COPY failed: no app.py"
    assert fake.sent("POST", "/v1/sandboxes") == []


async def test_prepare_image_queues_the_template_of_the_image_that_the_create_builds() -> None:
    fake = FakeVals()
    provider = fake.provider()
    request = _request(volumes=[VolumeMount(name="cache", mount_path="/cache")])

    await provider.prepare_image(request)
    await provider.create_sandbox(request)

    (post,) = fake.sent("POST", "/v1/templates")
    spec = json.loads(fake.sent("POST", "/v1/sandboxes")[0].content)["spec"]
    assert json.loads(post.content) == {
        "template": spec["template"],
        "resources": spec["resources"] | {"docker": True},
    }


@pytest.mark.parametrize(
    "request_",
    [
        _request(source=SnapshotSource(snapshot="arn:aws:lambda:us-east-1:123456789012:microvm-image:vsbx-1")),
        _request(source=DockerfileSource(dockerfile="/work/Dockerfile")),
        _request(resources=Resources(vcpu=2, memory=4, disk=8, gpu=1)),
        _request(source=ImageSource(image=DIND)),
    ],
)
async def test_prepare_image_skips_a_source_or_shape_that_has_no_microvm_image(request_: SandboxCreateRequest) -> None:
    fake = FakeVals()

    await fake.provider().prepare_image(request_)

    assert fake.requests == []


@pytest.mark.parametrize(
    ("image", "expected"),
    [
        ("docker:dind", True),
        (DIND, True),
        (PINNED_DIND, True),
        ("docker:28.3.3-dind-alpine3.22", True),
        ("docker.io/library/docker:27-dind", True),
        ("public.ecr.aws/docker/library/docker:28.3.3-dind", True),
        ("docker:28.3.3", False),
        ("docker:28.3.3-cli", False),
        ("docker:dind-rootless", False),
        ("docker:28-dind-rootless", False),
        ("acme/docker:dind", False),
        ("python:3.12-slim", False),
    ],
)
def test_is_dind(image: str, expected: bool) -> None:
    assert is_dind(image) is expected


@pytest.mark.usefixtures("no_sleep")
async def test_a_dind_outer_builds_a_template_with_python_and_nested_docker() -> None:
    fake = FakeVals()
    fake.templates = [_template("building"), _template("ready")]

    await fake.provider().create_sandbox(_request(source=ImageSource(image=PINNED_DIND)))

    [build] = fake.sent("POST", "/v1/templates")
    assert json.loads(build.content) == {
        "template": {
            "type": "dockerfile",
            "dockerfile": f"FROM {PINNED_DIND}\nRUN apk add --no-cache python3\nENV VALS_ENVD_STATE_DIR=/var/lib/vals-envd\n",
        },
        "resources": {"vcpu": 2, "memory_gib": 4, "disk_gib": 8, "docker": True},
    }
    assert [poll.url.params["wait"] for poll in fake.sent("GET", f"/v1/templates/{TEMPLATE_ID}")] == ["20", "20"]
    spec = json.loads(fake.sent("POST", "/v1/sandboxes")[0].content)["spec"]
    assert spec["template"] == {"type": "built", "ref": "ref-1"}
    assert spec["resources"]["docker"] is True


async def test_nested_docker_is_on_only_for_a_dind_image_or_a_request_that_asks() -> None:
    fake = FakeVals()
    provider = fake.provider()

    await provider.create_sandbox(_request())
    await provider.create_sandbox(_request(requires_nested_docker=True))

    specs = [json.loads(post.content)["spec"] for post in fake.sent("POST", "/v1/sandboxes")]
    assert [spec["resources"]["docker"] for spec in specs] == [False, True]
    assert [spec["template"] for spec in specs] == [{"type": "image", "image": "python:3.12-slim"}] * 2
    assert fake.sent("POST", "/v1/templates") == []


async def test_a_dind_template_that_fails_to_build_creates_no_sandbox() -> None:
    fake = FakeVals()
    fake.templates = [_template("failed", error="apk: network unreachable")]

    with pytest.raises(SandboxError, match="apk: network unreachable"):
        await fake.provider().create_sandbox(_request(source=ImageSource(image=DIND)))

    assert fake.sent("POST", "/v1/sandboxes") == []


async def test_a_dind_build_that_outlasts_the_create_timeout_creates_no_sandbox() -> None:
    fake = FakeVals()
    fake.templates = [_template("building")]

    with pytest.raises(SandboxError, match="did not build within 0s"):
        await fake.provider().create_sandbox(_request(source=ImageSource(image=DIND), create_timeout=0))

    assert fake.sent("POST", "/v1/sandboxes") == []


async def test_a_dind_build_and_the_start_share_the_create_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeVals()
    fake.templates = [_template("building"), _template()]
    loop = asyncio.get_running_loop()
    clock = [loop.time()]
    monkeypatch.setattr(loop, "time", lambda: clock[0])

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/v1/templates/{TEMPLATE_ID}":
            clock[0] += 590
        return fake.handle(request)

    with pytest.raises(SandboxError, match="did not start within 600s"):
        await fake.provider(handle=handle).create_sandbox(_request(source=ImageSource(image=DIND)))

    assert fake.sent("GET", f"/v1/sandboxes/{SANDBOX_ID}") == []


@pytest.mark.parametrize(
    ("source", "message"),
    [
        (ComposeSource(outer=ImageSource(image=DIND)), "ComposeSandbox"),
        (TargetedSnapshotSource(snapshot="snap", target="us"), "targeted_snapshot"),
    ],
)
async def test_compose_and_targeted_snapshot_sources_are_refused_before_any_call(
    source: ComposeSource | TargetedSnapshotSource, message: str
) -> None:
    fake = FakeVals()

    with pytest.raises(UnsupportedSandboxConfigError, match=message):
        await fake.provider().create_sandbox(_request(source=source))

    assert fake.requests == []


async def test_compose_sandbox_runs_commands_in_the_service_inside_the_dind_outer() -> None:
    fake = FakeVals()
    source = ComposeSource(outer=ImageSource(image=DIND), compose_command="docker compose -p t")

    outer = await fake.provider().create_sandbox(_request(source=source.outer))
    result = await ComposeSandbox(outer, source).exec("echo hi")

    command = json.loads(fake.sent("POST", "/processes")[-1].content)["cmd"]
    assert command.startswith("docker compose -p t exec ")
    assert "main" in command and "echo hi" in command
    assert (result.exit_code, result.output) == (0, "hello world")


@pytest.mark.usefixtures("no_sleep")
@pytest.mark.parametrize(
    ("retryable", "error", "attempts"), [(True, SandboxConnectionError, 3), (False, SandboxError, 1)]
)
async def test_create_raises_why_the_server_could_not_start_the_sandbox(
    retryable: bool, error: type[SandboxError], attempts: int
) -> None:
    fake = FakeVals()
    fake.views = [_view("failed", error="MicroVM quota exceeded", retryable=retryable, started_at=None)]

    with pytest.raises(error, match="MicroVM quota exceeded") as raised:
        await fake.provider().create_sandbox(_request())

    assert type(raised.value) is error
    assert raised.value.cause_code == ("envd_lost" if retryable else "other")
    posts = fake.sent("POST", "/v1/sandboxes")
    assert len({post.headers["Idempotency-Key"] for post in posts}) == len(posts) == attempts


@pytest.mark.usefixtures("no_sleep")
async def test_a_sandbox_that_fails_as_retryable_is_replaced_by_a_new_one() -> None:
    fake = FakeVals()
    fake.views = [_view("failed", error="MicroVM terminated during the ready hook", retryable=True), _view()]

    sandbox = await fake.provider().create_sandbox(_request())

    assert sandbox.state == "running"
    assert len(fake.sent("POST", "/v1/sandboxes")) == 2
    metadata = sandbox.provider_metadata
    assert (metadata["create_attempts"], metadata["nproc"], metadata["execs"]) == ("2", "hello world", "1")


async def test_create_records_the_instance_type_and_nproc_of_an_ec2_sandbox() -> None:
    fake = FakeVals()
    fake.views = [_view(backend="ec2", aws_id="i-1", instance_type="p5.4xlarge")]
    fake.log = [{"stdout": "16\n"}, {"exit_code": 0}]

    sandbox = await fake.provider().create_sandbox(_request())

    metadata = sandbox.provider_metadata
    assert (metadata["backend"], metadata["instance_type"], metadata["nproc"]) == ("ec2", "p5.4xlarge", "16")


async def test_create_that_does_not_start_in_time_deletes_the_sandbox_and_says_why() -> None:
    fake = FakeVals()
    requeued = {
        "at": "2026-12-02T19:21:07Z",
        "kind": "requeued",
        "detail": {"reason": "RunInstances: InsufficientInstanceCapacity"},
    }

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/v1/sandboxes/{SANDBOX_ID}/events":
            fake.requests.append(request)
            return httpx.Response(
                200, json={"items": [{"at": "2026-12-02T19:20:51Z", "kind": "queued", "detail": {}}, requeued]}
            )
        return fake.handle(request)

    with pytest.raises(SandboxConnectionError, match="did not start within 0s") as raised:
        await fake.provider(handle=handle).create_sandbox(_request(create_timeout=0))

    assert str(raised.value).endswith("put it back in the queue after RunInstances: InsufficientInstanceCapacity")
    assert raised.value.cause_code == "capacity"
    assert fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")


async def test_a_late_create_tries_the_requeue_lookup_once_and_still_deletes_the_sandbox() -> None:
    fake = FakeVals()
    events = f"/v1/sandboxes/{SANDBOX_ID}/events"

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == events:
            fake.requests.append(request)
            return httpx.Response(503)
        return fake.handle(request)

    with pytest.raises(SandboxConnectionError, match=r"did not start within 0s$") as raised:
        await fake.provider(handle=handle).create_sandbox(_request(create_timeout=0))

    assert raised.value.cause_code == "create_timeout"
    assert len(fake.sent("GET", events)) == 1
    assert fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")


async def test_create_cancelled_while_it_waits_deletes_the_sandbox() -> None:
    fake = FakeVals()
    polled = asyncio.Event()

    async def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            polled.set()
            await asyncio.Event().wait()
        return fake.handle(request)

    create = asyncio.create_task(fake.provider(handle=handle).create_sandbox(_request()))
    await polled.wait()
    create.cancel()

    with pytest.raises(asyncio.CancelledError):
        await create

    assert fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")


async def test_api_calls_are_not_capped_at_one_hundred_connections() -> None:
    held = 0
    release = asyncio.Event()
    body = json.dumps(_view()).encode()

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal held
        await reader.readuntil(b"\r\n\r\n")
        held += 1
        if held == 150:
            release.set()
        await release.wait()
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s" % (len(body), body))
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0, backlog=200)
    async with server:
        url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        async with ValsSandboxProvider(
            ValsSandboxProviderConfig(VALS_SANDBOX_API_URL=url, VALS_SANDBOX_API_KEY="org-key")
        ) as provider:
            calls = [provider.get_sandbox(SANDBOX_ID) for _ in range(150)]
            try:
                found = await asyncio.wait_for(asyncio.gather(*calls), timeout=10)
            finally:
                release.set()

    assert {sandbox.id for sandbox in found} == {SANDBOX_ID}


@pytest.mark.usefixtures("no_sleep")
async def test_exec_follows_the_output_across_a_dropped_stream() -> None:
    fake = FakeVals()
    fake.stream_faults = ["drop", "unavailable"]
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)

    result = await sandbox.exec("echo hi", cwd="/work", timeout=30)

    assert result == ExecResult(exit_code=0, output="hello world")
    assert [poll.url.params["offset"] for poll in fake.sent("GET", "/processes/p1/events")] == ["0", "1", "1"]
    assert not fake.sent("POST", "/processes/p1/kill")

    start = fake.sent("POST", "/processes")[0]
    assert json.loads(start.content) == {"cmd": "echo hi", "cwd": "/work", "env": {}, "timeout": 30}
    assert start.headers["X-aws-proxy-auth"] == "envd-token"
    assert "Authorization" not in start.headers


@pytest.mark.usefixtures("no_sleep")
async def test_exec_fails_fast_when_envd_says_the_process_ended_without_an_exit() -> None:
    fake = FakeVals()
    fake.log = [{"stdout": "partial"}]

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/processes/p1/events":
            fake.requests.append(request)
            stopped = '{"heartbeat": true, "running": false}\n' * 6
            return httpx.Response(200, content=('{"stdout": "partial"}\n' + stopped).encode())
        return fake.handle(request)

    sandbox = await fake.provider(handle=handle).get_sandbox(SANDBOX_ID)
    with pytest.raises(SandboxConnectionError, match="envd lost the exit of process p1") as raised:
        await sandbox.exec("make test")

    assert raised.value.cause_code == "envd_lost"

    assert len(fake.sent("GET", "/processes/p1/events")) == 1
    assert fake.sent("POST", "/processes/p1/kill")


async def test_an_exec_past_its_timeout_and_grace_fails_as_exec_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeVals()
    loop = asyncio.get_running_loop()
    clock = [loop.time()]
    monkeypatch.setattr(loop, "time", lambda: clock[0])

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/processes/p1/events":
            fake.requests.append(request)
            clock[0] += 100  # each heartbeat arrives later than the 30 s timeout plus the 60 s grace
            return httpx.Response(200, content=b'{"stdout": "still going"}\n{"heartbeat": true, "running": true}\n')
        return fake.handle(request)

    sandbox = await fake.provider(handle=handle).get_sandbox(SANDBOX_ID)
    with pytest.raises(SandboxConnectionError, match="passed its deadline") as raised:
        await sandbox.exec("sleep infinity", timeout=30)

    assert raised.value.cause_code == "exec_timeout"
    assert fake.sent("POST", "/processes/p1/kill")
    assert sandbox.provider_metadata["execs"] == "1"


async def test_exec_counts_execs_and_envd_429s() -> None:
    fake = FakeVals()
    rate_limited = [httpx.Response(429, headers={"Retry-After": "0"}, text="Rate limit exceeded")]

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/processes" and rate_limited:
            fake.requests.append(request)
            return rate_limited.pop()
        return fake.handle(request)

    sandbox = await fake.provider(handle=handle).get_sandbox(SANDBOX_ID)
    assert (await sandbox.exec("echo hi")).exit_code == 0
    assert (sandbox.provider_metadata["execs"], sandbox.provider_metadata["envd_429s"]) == ("1", "1")


async def test_command_raises_the_exit_code_of_a_failed_command() -> None:
    fake = FakeVals()
    fake.log = [{"stdout": "partial"}, {"exit_code": 3}]
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)
    chunks: list[str] = []

    with pytest.raises(SandboxCommandError) as raised:
        async for chunk in sandbox.command("make test", env_vars={"CI": "1"}):
            chunks.append(chunk)

    assert chunks == ["partial"]
    assert raised.value.exit_code == 3
    assert json.loads(fake.sent("POST", "/processes")[0].content)["env"] == {"CI": "1"}


async def test_command_closed_early_kills_its_process() -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)

    async with aclosing(sandbox.command("sleep 100")) as output:
        first = await anext(output)

    assert first == "hello "
    assert fake.sent("POST", "/processes/p1/kill")


@pytest.mark.description("A command fails after repeated event stream closures without an exit code.")
@pytest.mark.usefixtures("no_sleep")
async def test_exec_bounds_retries_after_premature_stream_eof() -> None:
    fake = FakeVals()
    fake.stream_faults = ["eof"] * 9
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)

    with pytest.raises(SandboxConnectionError, match="event stream closed before process exit"):
        await sandbox.exec("sleep 100")

    assert len(fake.sent("GET", "/processes/p1/events")) == 9
    assert fake.sent("POST", "/processes/p1/kill")


async def test_files_round_trip_through_envd() -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)

    await sandbox.upload_file("/work/a.txt", b"data")

    assert await sandbox.download_file("/work/a.txt") == b"data"

    with pytest.raises(SandboxError, match="no such file /work/missing"):
        await sandbox.download_file("/work/missing")


@pytest.mark.description("Private relay uploads and command streams carry the API bearer only to the API origin.")
@pytest.mark.parametrize("private_relay", [True, False], ids=["private-relay", "direct"])
async def test_envd_routes_upload_and_command_stream(private_relay: bool) -> None:
    fake = FakeVals()
    relay_path = f"/v1/sandboxes/{SANDBOX_ID}/envd"
    if private_relay:
        fake.endpoint = {"url": relay_path, "headers": {}, "tls_cert": None}
    envd_requests: list[tuple[str, str]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if not request.url.path.startswith(("/files", "/processes", f"{relay_path}/")):
            return fake.handle(request)
        envd_requests.append((request.method, request.url.path))
        if private_relay:
            if request.url.host != httpx.URL(API).host or request.headers.get("Authorization") != "Bearer org-key":
                return httpx.Response(401)
            request.url = request.url.copy_with(path=request.url.path.removeprefix(relay_path))
        else:
            assert request.url.host == httpx.URL(ENVD).host
            assert "Authorization" not in request.headers
            assert request.headers["X-aws-proxy-auth"] == "envd-token"

        return fake.handle(request)

    async with fake.provider(handle=handle) as provider:
        sandbox = await provider.get_sandbox(SANDBOX_ID)

        await sandbox.upload_file("/tmp/fixture", b"fixture")
        result = await sandbox.exec("echo hi")

    assert fake.files == {"/tmp/fixture": b"fixture"}
    assert result == ExecResult(exit_code=0, output="hello world")
    prefix = relay_path if private_relay else ""
    assert envd_requests == [
        ("PUT", f"{prefix}/files"),
        ("POST", f"{prefix}/processes"),
        ("GET", f"{prefix}/processes/p1/events"),
    ]


@pytest.mark.description("An invalid relative endpoint is rejected before sending any file request.")
@pytest.mark.parametrize(
    "url",
    [f"/v1/sandboxes/sbx-{'b' * 32}/envd", "/v1/orgs", f"//foreign.test/v1/sandboxes/{SANDBOX_ID}/envd"],
)
async def test_envd_rejects_invalid_relay_paths(url: str) -> None:
    fake = FakeVals()
    fake.endpoint = {"url": url, "headers": {}, "tls_cert": None}

    async with fake.provider() as provider:
        sandbox = await provider.get_sandbox(SANDBOX_ID)

        with pytest.raises(SandboxConnectionError, match="invalid envd relay path"):
            await sandbox.upload_file("/tmp/fixture", b"fixture")

    assert not any(request.method == "PUT" for request in fake.requests)


@pytest.mark.description("A private relay rejects a process path that could escape the sandbox's relay.")
@pytest.mark.parametrize("pid", ["../../../../org", "%2e%2e/%2e%2e/%2e%2e/%2e%2e/org"])
async def test_envd_rejects_process_path_outside_relay(pid: str) -> None:
    fake = FakeVals()
    process_path = f"/v1/sandboxes/{SANDBOX_ID}/envd/processes"
    fake.endpoint = {"url": process_path.removesuffix("/processes"), "headers": {}, "tls_cert": None}
    process_requests: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path in {f"/v1/sandboxes/{SANDBOX_ID}", f"/v1/sandboxes/{SANDBOX_ID}/connect"}:
            return fake.handle(request)
        process_requests.append(request.url.path)

        return httpx.Response(200, json={"pid": pid})

    async with fake.provider(handle=handle) as provider:
        sandbox = await provider.get_sandbox(SANDBOX_ID)

        with pytest.raises(SandboxConnectionError, match="invalid envd relay request path"):
            await sandbox.exec("echo hi")

    assert process_requests == [process_path]


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    slept: list[float] = []

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", sleep)
    return slept


async def test_an_envd_429_is_sent_again_after_its_retry_after(sleeps: list[float]) -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)
    await sandbox.upload_file("/work/a.txt", b"a")
    fake.failures = [httpx.Response(429, headers={"Retry-After": "3"}, text="Rate limit exceeded")]

    await sandbox.upload_file("/work/b.txt", b"data")

    assert fake.files["/work/b.txt"] == b"data"
    assert len(fake.sent("PUT", "/files")) == 3
    assert len(sleeps) == 1 and 3 <= sleeps[0] <= 3.5


async def test_an_envd_429_with_a_date_retry_after_waits_one_second(sleeps: list[float]) -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)
    await sandbox.upload_file("/work/a.txt", b"a")
    fake.failures = [
        httpx.Response(429, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}, text="Rate limit exceeded")
    ]

    await sandbox.upload_file("/work/b.txt", b"data")

    assert len(sleeps) == 1 and 1 <= sleeps[0] <= 1.5


async def test_envd_429s_end_after_five_attempts_without_a_lost_check(sleeps: list[float]) -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)
    await sandbox.upload_file("/work/a.txt", b"a")
    fake.failures = [httpx.Response(429, headers={"Retry-After": "60"}, text="Rate limit exceeded")] * 5

    with pytest.raises(SandboxConnectionError, match="HTTP 429 Rate limit exceeded"):
        await sandbox.upload_file("/work/b.txt", b"data")

    assert len(fake.sent("PUT", "/files")) == 6
    assert len(fake.sent("GET", f"/v1/sandboxes/{SANDBOX_ID}")) == 1
    assert len(sleeps) == 4 and all(10 <= seconds <= 10.5 for seconds in sleeps)


@pytest.mark.description("The private envd relay uses the Sandbox API origin and authenticates file uploads.")
async def test_private_envd_relay_authenticates_file_uploads() -> None:
    fake = FakeVals()
    relay = f"/v1/sandboxes/{SANDBOX_ID}/envd"
    fake.endpoint = {"url": relay, "headers": {}}

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"{relay}/files":
            fake.requests.append(request)

            return httpx.Response(200, json={"ok": True})

        return fake.handle(request)

    async with fake.provider(handle=handle) as provider:
        sandbox = await provider.get_sandbox(SANDBOX_ID)

        await sandbox.upload_file("/work/a.txt", b"data")

    (upload,) = fake.sent("PUT", f"{relay}/files")
    assert upload.url == httpx.URL(f"{API}{relay}/files", params={"path": "/work/a.txt"})
    assert upload.headers["Authorization"] == "Bearer org-key"
    assert upload.content == b"data"


async def test_egress_methods_set_the_network_policy() -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)

    await sandbox.modify_egress_rules(["https://pypi.org/simple", "10.0.0.0/8", "*.github.com"])
    await sandbox.block_all_egress()
    await sandbox.clear_egress_rules()

    assert [json.loads(put.content) for put in fake.sent("PUT", f"/v1/sandboxes/{SANDBOX_ID}/network")] == [
        {"type": "allowlist", "domains": ["pypi.org", "*.github.com"], "cidrs": ["10.0.0.0/8"]},
        {"type": "deny_all"},
        {"type": "allow_all"},
    ]


@pytest.mark.parametrize("block_all", [False, True])
async def test_default_egress_applies_on_create_and_when_clearing_rules(block_all: bool) -> None:
    fake = FakeVals()
    provider = ValsSandboxProvider(
        ValsSandboxProviderConfig(
            VALS_SANDBOX_API_URL=API,
            VALS_SANDBOX_API_KEY="org-key",
            VALS_SANDBOX_DEFAULT_EGRESS="github.com,*.jfrog.io,10.1.0.6/32,10.1.1.6/32",
        ),
        httpx.MockTransport(fake.handle),
    )
    allowed = {"type": "allowlist", "domains": ["github.com", "*.jfrog.io"], "cidrs": ["10.1.0.6/32", "10.1.1.6/32"]}
    sandbox = await provider.create_sandbox(_request(network_block_all=block_all))
    await sandbox.clear_egress_rules()

    (post,) = fake.sent("POST", "/v1/sandboxes")
    assert json.loads(post.content)["spec"]["network"] == ({"type": "deny_all"} if block_all else allowed)
    (put,) = fake.sent("PUT", f"/v1/sandboxes/{SANDBOX_ID}/network")
    assert json.loads(put.content) == allowed


async def test_a_sandbox_the_server_has_ended_is_not_found_on_its_next_call() -> None:
    fake = FakeVals()
    fake.views = [_view(), _view("ended")]
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)

    with pytest.raises(SandboxNotFoundError, match="is ended"):
        await sandbox.exec("true")
    with pytest.raises(SandboxNotFoundError, match="is ended"):
        await sandbox.block_all_egress()

    assert sandbox.has_ended


async def test_an_unreachable_sandbox_is_not_found_only_once_the_server_has_ended_it() -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)
    await sandbox.upload_file("/work/a.txt", b"1")

    fake.failures = [httpx.ConnectError("unreachable")]
    with pytest.raises(SandboxConnectionError, match="unreachable"):
        await sandbox.upload_file("/work/a.txt", b"2")

    fake.views = [_view("ended")]
    fake.failures = [httpx.ConnectError("unreachable")]
    with pytest.raises(SandboxNotFoundError, match="is ended"):
        await sandbox.upload_file("/work/a.txt", b"3")


@pytest.mark.usefixtures("no_sleep")
async def test_a_command_whose_sandbox_the_server_ended_raises_not_found_and_sends_no_kill() -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)
    await sandbox.exec("echo hi")
    fake.views = [_view("ended")]
    fake.stream_faults = ["unavailable"] * 9

    with pytest.raises(SandboxNotFoundError, match="lost process p1"):
        await sandbox.exec("sleep 100")

    assert not fake.sent("POST", "/processes/p1/kill")


async def test_an_endpoint_is_fetched_again_five_minutes_before_it_expires() -> None:
    fake = FakeVals()
    fake.endpoint["expires_at"] = (datetime.now(UTC) + timedelta(minutes=4)).isoformat()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)
    connects = f"/v1/sandboxes/{SANDBOX_ID}/connect"

    await sandbox.upload_file("/work/a.txt", b"1")
    await sandbox.upload_file("/work/a.txt", b"2")

    assert len(fake.sent("POST", connects)) == 2

    fake.endpoint["expires_at"] = None
    await sandbox.upload_file("/work/a.txt", b"3")
    await sandbox.upload_file("/work/a.txt", b"4")

    assert len(fake.sent("POST", connects)) == 3


async def test_an_ec2_endpoint_gets_a_client_that_trusts_only_its_certificate(
    envd_certificate: tuple[Path, Path],
) -> None:
    cert_file, key_file = envd_certificate
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert_file, key_file)
    heads: list[bytes] = []

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        heads.append(await reader.readuntil(b"\r\n\r\n"))
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0, ssl=context)
    async with server:
        fake = FakeVals()
        fake.endpoint |= {
            "url": f"https://127.0.0.1:{server.sockets[0].getsockname()[1]}",
            "headers": {"X-Vals-Sandbox-Token": "envd-token"},
            "tls_cert": cert_file.read_text(),
        }
        provider = fake.provider()
        sandbox = await provider.get_sandbox(SANDBOX_ID)

        assert await sandbox.download_file("/work/a.txt") == b"data"

        pinned = provider.pinned[SANDBOX_ID]
        await provider.delete_sandbox(SANDBOX_ID)

    assert heads[0].startswith(b"GET /files?path=%2Fwork%2Fa.txt HTTP/1.1\r\n")
    assert b"x-vals-sandbox-token: envd-token" in heads[0].lower()
    assert pinned.is_closed
    assert not provider.pinned


async def test_delete_ends_the_sandbox_and_reports_one_the_server_does_not_know() -> None:
    fake = FakeVals()
    provider = fake.provider()

    await provider.delete_sandbox(SANDBOX_ID)

    assert fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")

    with pytest.raises(SandboxNotFoundError):
        await provider.delete_sandbox("sbx-" + "b" * 32)

    with pytest.raises(SandboxNotFoundError):
        await provider.delete_sandbox("..")
    assert len(fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")) == 1


@pytest.mark.description("An empty label filter cannot delete the whole pool.")
async def test_delete_sandboxes_requires_labels() -> None:
    fake = FakeVals()

    with pytest.raises(UnsupportedSandboxConfigError):
        await fake.provider().delete_sandboxes({})

    assert not fake.requests


async def test_list_sandboxes_filters_by_label_and_creation_time_across_pages() -> None:
    fake = FakeVals()
    older = "sbx-" + "b" * 32
    fake.pages = [
        {"items": [_view()], "next_cursor": "page-2"},
        {"items": [_view(id=older, created_at=(CREATED - timedelta(hours=1)).isoformat())], "next_cursor": None},
    ]
    query = SandboxQuery(labels={"run-id": "r1"}, page_size=1, created_at_lte=CREATED - timedelta(minutes=1))

    found = [sandbox.id async for sandbox in fake.provider().list_sandboxes(query)]

    assert found == [older]

    lists = fake.sent("GET", "/v1/sandboxes")
    assert [request.url.params.get_list("label") for request in lists] == [["run-id=r1"], ["run-id=r1"]]
    assert [request.url.params.get("cursor") for request in lists] == [None, "page-2"]
    assert {(request.url.params["live"], request.url.params["limit"]) for request in lists} == {("true", "1")}


async def test_get_sandbox_finds_a_live_sandbox_by_its_cbs_name() -> None:
    fake = FakeVals()
    fake.pages = [{"items": [_view()], "next_cursor": None}, {"items": [], "next_cursor": None}]
    provider = fake.provider()

    sandbox = await provider.get_sandbox("task-1")

    assert (sandbox.id, sandbox.name) == (SANDBOX_ID, "task-1")
    assert fake.sent("GET", "/v1/sandboxes")[0].url.params.get_list("label") == ["cbs.name=task-1"]

    with pytest.raises(SandboxNotFoundError, match="task-2"):
        await provider.get_sandbox("task-2")


@pytest.mark.parametrize(
    ("fields", "ended", "cost"),
    [
        ({"state": "running"}, False, 0.25),
        ({"state": "ended"}, True, 0.25),
        ({"state": "failed", "hourly_cost_usd": None, "started_at": None}, True, None),
    ],
)
async def test_cost_prices_the_time_since_start_at_the_server_rate(
    fields: dict[str, Any], ended: bool, cost: float | None
) -> None:
    fake = FakeVals()
    fake.views = [_view(**fields)]

    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)

    assert sandbox.has_ended is ended
    assert sandbox.cost_usd(STARTED + timedelta(minutes=30)) == cost


async def test_admission_charges_the_microvm_baseline_against_the_cell_quota() -> None:
    fake = FakeVals()
    fake.quotas = [
        {"arch": "x86_64", "total_gib": 10, "used_gib": 9.5},
        {"arch": "arm64", "total_gib": 4, "used_gib": 0},
    ]
    provider = fake.provider()
    small, large = Resources(vcpu=1, memory=2, disk=8), Resources(vcpu=2, memory=4, disk=8)

    demand = await provider.reservable_demand(IMAGE, large)
    domains = await provider.get_capacity_domains()

    assert demand == SandboxReservationDemand(
        target_id="vals-sandbox.test", sandbox_class="microvm-x86_64", vcpu=0.5, memory=1, disk=0, gpu=0
    )
    assert [(domain.target_id, domain.sandbox_class) for domain in domains] == [
        ("vals-sandbox.test", "microvm-x86_64"),
        ("vals-sandbox.test", "microvm-arm64"),
    ]
    assert (domains[0].capacity.cpu.total, domains[0].capacity.memory.available) == (5, 0.5)
    assert await provider.check_admission(IMAGE, small)
    assert not await provider.check_admission(IMAGE, large)

    fake.quotas = [{"arch": "x86_64", "total_gib": 0.25, "used_gib": 0}]
    with pytest.raises(SandboxError, match="exceeds"):
        await provider.check_admission(IMAGE, small)


@pytest.mark.usefixtures("no_sleep")
async def test_admission_fails_open_when_the_server_is_unreachable() -> None:
    fake = FakeVals()
    fake.failures = [httpx.Response(503, json=_error("unavailable", "database down")) for _ in range(5)]

    assert await fake.provider().check_admission(IMAGE, Resources(vcpu=1, memory=2, disk=8))


@pytest.mark.parametrize(
    ("resources", "timeout_seconds"),
    [
        (Resources(vcpu=8, memory=32, disk=100, gpu=1), 8 * 60 * 60),
        (Resources(vcpu=4, memory=64, disk=8), 8 * 60 * 60),
        (Resources(vcpu=1, memory=2, disk=8), 9 * 60 * 60),
    ],
)
async def test_sandboxes_that_go_to_ec2_charge_nothing_to_the_microvm_quota(
    resources: Resources, timeout_seconds: int
) -> None:
    fake = FakeVals()
    provider = fake.provider(timeout_seconds)

    assert await provider.reservable_demand(IMAGE, resources) == SandboxReservationDemand(
        target_id="vals-sandbox.test", sandbox_class="microvm-x86_64", vcpu=0, memory=0, disk=0, gpu=0
    )
    assert await provider.check_admission(IMAGE, resources)
    assert fake.requests == []


@pytest.mark.parametrize(
    ("response", "error", "message"),
    [
        (httpx.Response(401, json=_error("unauthorized", "key revoked")), SandboxAccountRejectedError, "key revoked"),
        (httpx.Response(404, json=_error("not_found", "no such sandbox")), SandboxNotFoundError, "no such sandbox"),
        (httpx.Response(422, json=_error("unsupported", "built templates")), UnsupportedSandboxConfigError, "built"),
        (httpx.Response(429, json=_error("rate_limited", "org limit")), SandboxConnectionError, "org limit"),
        (httpx.Response(409, json=_error("conflict", "not running")), SandboxError, "HTTP 409 not running"),
        (httpx.Response(500, text="Internal Server Error"), SandboxError, "HTTP 500 Internal Server Error"),
    ],
)
async def test_server_errors_map_to_sandbox_errors(
    response: httpx.Response, error: type[SandboxError], message: str
) -> None:
    fake = FakeVals()
    fake.failures = [response]

    with pytest.raises(error, match=message) as raised:
        await fake.provider().get_sandbox(SANDBOX_ID)

    assert type(raised.value) is error


@pytest.mark.usefixtures("no_sleep")
async def test_create_waits_through_an_outage_longer_than_the_retries() -> None:
    fake = FakeVals()
    sandbox = await fake.outage("GET", 12).create_sandbox(_request())  # more than two rounds of retries
    assert sandbox.id == SANDBOX_ID
    assert not fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")


@pytest.mark.usefixtures("no_sleep")
async def test_the_cleanup_of_a_failed_create_retries_through_an_outage() -> None:
    fake = FakeVals()
    with pytest.raises(SandboxError, match="did not start within 0s"):
        await fake.outage("DELETE", 7).create_sandbox(_request(create_timeout=0))
    assert len(fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")) == 8


@pytest.mark.usefixtures("no_sleep")
async def test_a_refused_create_is_not_sent_again() -> None:
    fake = FakeVals()
    fake.failures = [httpx.Response(429, json=_error("capacity_exhausted", "no memory is free"))]
    with pytest.raises(SandboxConnectionError, match="no memory is free"):
        await fake.provider().create_sandbox(_request())
    assert [request.method for request in fake.requests] == ["POST"]


@pytest.mark.usefixtures("no_sleep")
async def test_a_create_whose_post_gets_no_answer_ends_the_sandbox() -> None:
    fake = FakeVals()
    with pytest.raises(SandboxConnectionError):
        await fake.outage("POST", 5).create_sandbox(_request())
    posts = fake.sent("POST", "/v1/sandboxes")
    assert len(posts) == 6 and len({request.headers["Idempotency-Key"] for request in posts}) == 1
    assert len(fake.sent("DELETE", f"/v1/sandboxes/{SANDBOX_ID}")) == 1


async def test_a_redirect_is_an_error_and_not_a_success() -> None:
    fake = FakeVals()
    fake.failures = [httpx.Response(301, headers={"Location": "https://elsewhere.test/"})]
    with pytest.raises(SandboxError, match="HTTP 301"):
        await fake.provider().delete_sandbox(SANDBOX_ID)
