from __future__ import annotations

import asyncio
import json
import ssl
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
    DockerfileSource,
    ExecResult,
    ImageSource,
    MissingSandboxConfigError,
    Resources,
    SandboxAccountRejectedError,
    SandboxCommandError,
    SandboxConnectionError,
    SandboxCreateRequest,
    SandboxError,
    SandboxNotFoundError,
    SandboxQuery,
    SandboxReservationDemand,
    SnapshotSource,
    UnsupportedSandboxConfigError,
    ValsSandboxProviderConfig,
    VolumeMount,
    priced_provider_types,
    sandbox_provider_config_from_mapping,
)
from benchmark_service.sandbox.vals_sandbox import ValsSandboxProvider

API = "https://vals-sandbox.test"
ENVD = "https://envd.test"
SANDBOX_ID = "sbx-" + "a" * 32
CREATED = datetime(2026, 11, 23, 12, 0, tzinfo=UTC)
STARTED = CREATED + timedelta(seconds=30)
IMAGE = ImageSource(image="python:3.12-slim")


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


async def test_create_sends_a_snapshot_as_a_built_template_and_refuses_a_dockerfile() -> None:
    fake = FakeVals()
    image = "arn:aws:lambda:us-east-1:123456789012:microvm-image:vsbx-1"

    with pytest.raises(UnsupportedSandboxConfigError, match="dockerfile"):
        await fake.provider().create_sandbox(_request(source=DockerfileSource(dockerfile="/work/Dockerfile")))
    assert fake.requests == []

    await fake.provider().create_sandbox(_request(source=SnapshotSource(snapshot=image)))
    spec = json.loads(fake.sent("POST", "/v1/sandboxes")[0].content)["spec"]
    assert spec["template"] == {"type": "built", "ref": image}


@pytest.mark.parametrize(("retryable", "error"), [(True, SandboxConnectionError), (False, SandboxError)])
async def test_create_raises_why_the_server_could_not_start_the_sandbox(
    retryable: bool, error: type[SandboxError]
) -> None:
    fake = FakeVals()
    fake.views = [_view("failed", error="MicroVM quota exceeded", retryable=retryable, started_at=None)]

    with pytest.raises(error, match="MicroVM quota exceeded") as raised:
        await fake.provider().create_sandbox(_request())

    assert type(raised.value) is error


async def test_create_that_does_not_start_in_time_deletes_the_sandbox() -> None:
    fake = FakeVals()

    with pytest.raises(SandboxError, match="did not start within 0s"):
        await fake.provider().create_sandbox(_request(create_timeout=0))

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


async def test_files_round_trip_through_envd() -> None:
    fake = FakeVals()
    sandbox = await fake.provider().get_sandbox(SANDBOX_ID)

    await sandbox.upload_file("/work/a.txt", b"data")

    assert await sandbox.download_file("/work/a.txt") == b"data"

    with pytest.raises(SandboxError, match="no such file /work/missing"):
        await sandbox.download_file("/work/missing")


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


async def test_delete_sandboxes_ends_every_live_sandbox_of_a_run_in_one_call() -> None:
    fake = FakeVals()

    await fake.provider().delete_sandboxes({"Benchmark": "b1", "Id": "r1"})

    [request] = fake.sent("POST", "/v1/sandboxes:delete")
    assert json.loads(request.content) == {"labels": {"Benchmark": "b1", "Id": "r1"}}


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
