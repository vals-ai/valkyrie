from __future__ import annotations

import asyncio
import gzip
import hashlib
import io
import json
import os
import random
import re
import ssl
import tarfile
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import aclosing, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar, Literal

import httpx
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from benchmark_service.sandbox.egress import resolve_allowed_addresses
from benchmark_service.sandbox.types import (
    ComposeSource,
    DockerfileSource,
    ExecResult,
    ImageSource,
    MissingSandboxConfigError,
    ProviderConfig,
    ResourceCapacity,
    Resources,
    Sandbox,
    SandboxAccountRejectedError,
    SandboxBuildError,
    SandboxCapacity,
    SandboxCapacityDomain,
    SandboxCommandError,
    SandboxConnectionError,
    SandboxCreateRequest,
    SandboxError,
    SandboxNotFoundError,
    SandboxProvider,
    SandboxQuery,
    SandboxReservationDemand,
    SandboxSource,
    SnapshotSource,
    TargetedSnapshotSource,
    UnsupportedSandboxConfigError,
    resolve_volume_subpath,
    validate_command_env,
)

NAME_KEY = "cbs.name"
_SANDBOX_ID = re.compile(r"sbx-[0-9a-f]{32}")
_RELAY_SUFFIX = re.compile(r"(?:/[A-Za-z0-9_-]+)+")
_API_ATTEMPTS = 5
_RETRY_STATUSES = frozenset({502, 503, 504})
_MAX_WAIT_SECONDS = 20
_OUTAGE_POLL_SECONDS = 5  # while the server gives no answer, a create or its cleanup asks again this often
_REQUEUE_LOOKUP_SECONDS = 5  # one try, so a server without an answer delays the cleanup of a late create this long
_ABANDON_SECONDS = 120  # how long the cleanup of a failed create keeps trying a server that gives no answer
_CREATE_ATTEMPTS = 3  # sandboxes of one create, when each fails as retryable
_CREATE_BACKOFF_SECONDS = 5  # before attempt n + 1, wait this * 2**(n - 1)
_MAX_PAGE = 500
_RECONNECT_ATTEMPTS = 8
_EXEC_GRACE_SECONDS = 60  # past a command's own timeout, after which envd should have ended it
_STOPPED_HEARTBEATS = 6  # heartbeats in a row that say the process no longer runs, about 60 s
_ENDPOINT_MARGIN = timedelta(minutes=5)
# MicroVM baselines in MiB with their disk in GiB. A MicroVM peaks at 4x its baseline, with 1 vCPU per 2 GiB.
_BASELINES_MIB = {512: 8, 1024: 8, 2048: 8, 4096: 16, 8192: 32}
_PEAK_MULTIPLIER = 4
_MIB_PER_VCPU = 2048
_MAX_MICROVM_SECONDS = 8 * 60 * 60
_SANDBOX_CLASS = "microvm-x86_64"
_HOSTPOOL_CLASS = "hostpool-x86_64"
_BACKEND_LABEL = "vals-sandbox:backend"
_HOSTPOOL_IMAGE = re.compile(
    r"[0-9]{12}\.dkr\.ecr\.[a-z0-9-]+\.amazonaws\.com/[a-z0-9._/-]+"
    r"(?::[A-Za-z0-9_][A-Za-z0-9_.-]{0,127})?@sha256:[0-9a-f]{64}"
)
_MAX_CREATE_TIMEOUT_SECONDS = 1800
_MAX_CONTEXT_BYTES = 64 << 20
_MAX_BUILD_VCPU = 16
_MAX_BUILD_MEMORY_GIB = 32
_MAX_BUILD_DISK_GIB = 128
_DIND = re.compile(
    r"(?:docker\.io/|public\.ecr\.aws/docker/)?(?:library/)?docker:(?:[\w.-]+-)?dind(?:-alpine[\w.]*)?"
    r"(?:@sha256:[0-9a-f]{64})?"
)


def _retry_after(response: httpx.Response) -> float:
    value = response.headers.get("Retry-After", "1")
    return min(float(value), 10) if value.replace(".", "", 1).isdigit() else 1


class ValsSandboxProviderConfig(ProviderConfig[Literal["vals_sandbox"]]):
    """A Vals Sandbox server. A request's config carries its own URL and key: the host's environment fills in none."""

    type: Literal["vals_sandbox"] = Field(default="vals_sandbox", frozen=True)
    model_config = ConfigDict(hide_input_in_errors=True)
    prices_sandboxes: ClassVar[bool] = True
    VALS_SANDBOX_API_URL: str
    VALS_SANDBOX_API_KEY: str
    VALS_SANDBOX_TIMEOUT_SECONDS: int = 8 * 60 * 60
    VALS_SANDBOX_DEFAULT_EGRESS: str | None = None
    VALS_SANDBOX_BACKEND: Literal["hostpool"] | None = None

    @classmethod
    def from_env(cls) -> ValsSandboxProviderConfig:
        """The config of a service's own server, from the ``VALS_SANDBOX_*`` environment variables."""
        names = [name for name in cls.model_fields if name.startswith("VALS_SANDBOX_")]
        values = {name: os.environ[name] for name in names if os.environ.get(name)}
        missing = [name for name in ("VALS_SANDBOX_API_URL", "VALS_SANDBOX_API_KEY") if name not in values]
        if missing:
            raise MissingSandboxConfigError(f"Missing required environment variables: {', '.join(missing)}")
        return cls.model_validate(values)

    def accepts_service_requests(self) -> bool:
        return self.VALS_SANDBOX_API_URL == os.environ.get("VALS_SANDBOX_API_URL")

    def create_provider(self) -> SandboxProvider:
        return ValsSandboxProvider(self)


class _View(BaseModel):
    id: str
    state: Literal["queued", "creating", "running", "paused", "ended", "failed"]
    labels: dict[str, str]
    hourly_cost_usd: float | None
    error: str | None
    error_class: str | None = None
    backend: str | None = None
    instance_type: str | None = None
    retryable: bool
    created_at: AwareDatetime
    started_at: AwareDatetime | None


class _Page(BaseModel):
    items: list[_View]
    next_cursor: str | None


class _Endpoint(BaseModel):
    url: str
    headers: dict[str, str]
    tls_cert: str | None = None
    expires_at: AwareDatetime | None = None


class _Upload(BaseModel):
    url: str
    headers: dict[str, str]


class _Template(BaseModel):
    id: str
    state: Literal["building", "ready", "failed"]
    ref: str | None
    error: str | None


class _Quota(BaseModel):
    arch: Literal["x86_64", "arm64"]
    total_gib: float
    used_gib: float


class _Capacity(BaseModel):
    quotas: list[_Quota]


class _NoAnswer(SandboxConnectionError):
    """The server gave no answer, so the request may have run: a connection error, 502, 503 or 504."""


def _classed[E: SandboxError](error: E, error_class: str) -> E:
    """``error`` with its scorecard class as ``cause_code``, which the Tracker records on the task failure."""
    error.cause_code = error_class
    return error


class _Deadline(SandboxConnectionError):
    """A command ran past its timeout plus a grace: envd did not end it."""


class _ExitLost(SandboxConnectionError):
    """envd says the process has ended, but no exit event came: a reconnect would not bring one."""


async def _api(http: httpx.AsyncClient, method: str, path: str, **kwargs: Any) -> httpx.Response:
    """Call the server. Connection errors and 502, 503 and 504 are retried: a create sends the same
    ``Idempotency-Key`` again, and every other route is idempotent."""
    attempt = 1
    while True:
        try:
            response = await http.request(method, path, **kwargs)
        except httpx.TransportError as error:
            if attempt == _API_ATTEMPTS:
                raise _NoAnswer(f"vals-sandbox {method} {path}: {error!r}") from error
        else:
            if response.status_code < 300:
                return response
            if response.status_code not in _RETRY_STATUSES or attempt == _API_ATTEMPTS:
                raise _api_error(response)
        await asyncio.sleep(2 ** (attempt - 1))
        attempt += 1


def _api_error(response: httpx.Response) -> SandboxError:
    try:
        body = response.json()["error"]
        code, message = str(body["code"]), str(body["message"])
    except (ValueError, KeyError, TypeError):
        code, message = "", response.text[:500]
    request = response.request
    what = f"vals-sandbox {request.method} {request.url.path}: HTTP {response.status_code} {message}"
    if response.status_code == 401:
        return SandboxAccountRejectedError(what)
    if response.status_code == 404:
        return SandboxNotFoundError(what)
    if code == "unsupported":
        return UnsupportedSandboxConfigError(what)
    if response.status_code in _RETRY_STATUSES:
        return _NoAnswer(what)
    if response.status_code == 429:
        return SandboxConnectionError(what)
    return SandboxError(what)


def _raise_for_status(response: httpx.Response, path: str) -> None:
    status = response.status_code
    if status < 400:
        return
    detail = response.text[:500]
    if status == 404 and path.startswith("/files"):
        raise FileNotFoundError(detail)
    if status == 404:
        raise SandboxNotFoundError(f"envd {path}: {detail}")
    if status in (408, 429, 502, 503, 504):
        raise SandboxConnectionError(f"envd {path}: HTTP {status} {detail}")
    raise SandboxError(f"envd {path}: HTTP {status} {detail}")


def _baseline_mib(resources: Resources, timeout_seconds: int) -> int:
    """The MicroVM baseline for ``resources``, or 0 when they do not fit a MicroVM and the server uses EC2."""
    if resources.gpu or timeout_seconds > _MAX_MICROVM_SECONDS:
        return 0
    return next(
        (
            baseline
            for baseline, disk_gib in _BASELINES_MIB.items()
            if baseline * _PEAK_MULTIPLIER >= resources.memory * 1024
            and baseline * _PEAK_MULTIPLIER / _MIB_PER_VCPU >= resources.vcpu
            and disk_gib >= resources.disk
        ),
        0,
    )


class _ContextBuffer(io.BytesIO):
    """Stops the build-context archive as soon as its compressed bytes pass the limit."""

    def write(self, data: Any) -> int:
        if self.tell() + len(data) > _MAX_CONTEXT_BYTES:
            raise SandboxBuildError(f"the build context is over {_MAX_CONTEXT_BYTES} bytes")
        return super().write(data)


def _context_archive(folder: Path) -> bytes:
    """The folder as a gzipped tar with stable metadata, so the same files give the same sha256. Links inside the
    folder become the files they name."""
    root = folder.resolve()

    def stable(info: tarfile.TarInfo) -> tarfile.TarInfo:
        info.mtime, info.uid, info.gid, info.uname, info.gname = 0, 0, 0, "", ""
        return info

    buffer = _ContextBuffer()
    with (
        gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as compressed,
        tarfile.open(fileobj=compressed, mode="w", dereference=True) as archive,
    ):
        for path in sorted(folder.rglob("*")):
            if (path.is_file() or path.is_dir()) and path.resolve().is_relative_to(root):
                archive.add(path, path.relative_to(folder).as_posix(), recursive=False, filter=stable)
    return buffer.getvalue()


def is_dind(image: str) -> bool:
    """True for the official Docker-in-Docker image (``docker:dind``, ``docker:28.3.3-dind``, pinned or not), Alpine
    tags included. Rootless DinD is not a match."""
    return _DIND.fullmatch(image) is not None


def dind_dockerfile(image: str) -> str:
    """The DinD image is Alpine (musl) with no python3, so envd cannot start in it: the build adds python3. The
    image's ``dind`` script mounts a new tmpfs on ``/tmp`` when dockerd starts, so envd keeps its state elsewhere.
    ``FROM`` keeps the image's entrypoint, and the caller starts dockerd as on any other provider."""
    return f"FROM {image}\nRUN apk add --no-cache python3\nENV VALS_ENVD_STATE_DIR=/var/lib/vals-envd\n"


def _nested_docker(request: SandboxCreateRequest) -> bool:
    return request.requires_nested_docker or (isinstance(request.source, ImageSource) and is_dind(request.source.image))


def _build_resources(request: SandboxCreateRequest) -> dict[str, Any]:
    """Templates build on a MicroVM, so the build resources are capped at the largest one."""
    resources = request.resources
    return {
        "vcpu": min(resources.vcpu, _MAX_BUILD_VCPU),
        "memory_gib": min(resources.memory, _MAX_BUILD_MEMORY_GIB),
        "disk_gib": min(resources.disk, _MAX_BUILD_DISK_GIB),
        "docker": _nested_docker(request) or bool(request.volumes),
    }


def _spec(
    request: SandboxCreateRequest, template: dict[str, Any], timeout_seconds: int, network: dict[str, Any]
) -> dict[str, Any]:
    resources = request.resources
    return {
        "template": template,
        "resources": {
            "vcpu": resources.vcpu,
            "memory_gib": resources.memory,
            "disk_gib": resources.disk,
            "docker": _nested_docker(request),
            "gpu": resources.gpu,
            "gpu_type": resources.acceptable_gpu_types[0] if resources.acceptable_gpu_types else None,
        },
        "network": network,
        "env": request.env_vars,
        "metadata": {**request.labels, NAME_KEY: request.name},
        "secrets": request.sandbox_secrets,
        "volumes": [
            {
                "name": volume.name,
                "mount_path": volume.mount_path,
                "read_only": volume.read_only,
                "create_if_missing": volume.create_if_missing,
                "subpath": resolve_volume_subpath(volume, request.labels),
            }
            for volume in request.volumes
        ],
        "timeout_seconds": timeout_seconds,
        "create_timeout_seconds": min(int(request.provider_timeout), _MAX_CREATE_TIMEOUT_SECONDS),
    }


class ValsSandbox(Sandbox):
    def __init__(self, provider: ValsSandboxProvider, view: _View) -> None:
        self._provider = provider
        self._view = view
        self._endpoint: _Endpoint | None = None
        self.labels = {key: value for key, value in view.labels.items() if key != NAME_KEY}
        self.created_at = view.created_at
        self.counters = {"create_attempts": 1, "execs": 0, "exec_seconds": 0.0, "exec_max_seconds": 0.0}
        self.counters |= {"envd_429s": 0, "reconnects": 0}
        self.nproc: str | None = None

    @property
    def provider_metadata(self) -> Mapping[str, str]:
        """The backend, the EC2 instance type, the guest's ``nproc``, and per-sandbox counters: create attempts, execs
        and their seconds, envd 429 answers, and stream reconnects."""
        facts = {"backend": self._view.backend, "instance_type": self._view.instance_type, "nproc": self.nproc}
        counters = {key: f"{value:g}" for key, value in self.counters.items()}
        return {key: value for key, value in facts.items() if value is not None} | counters

    @property
    def id(self) -> str:
        return self._view.id

    @property
    def name(self) -> str:
        return self._view.labels.get(NAME_KEY, self.id)

    @property
    def state(self) -> str:
        return self._view.state

    @property
    def has_ended(self) -> bool:
        return self._view.state in ("ended", "failed")

    def cost_usd(self, ended_at: datetime) -> float | None:
        """The server's hourly rate from the time the sandbox started: a queued sandbox has no VM to pay for."""
        hourly, started_at = self._view.hourly_cost_usd, self._view.started_at
        if hourly is None or started_at is None:
            return None
        return hourly * max((ended_at - started_at).total_seconds(), 0) / 3600

    async def _lost(self, error: SandboxError) -> SandboxError:
        """``error``, or SandboxNotFoundError when the server has ended the sandbox: callers replace a lost sandbox."""
        response = await _api(self._provider.api, "GET", f"/v1/sandboxes/{self.id}")
        self._view = _View.model_validate(response.json())
        return SandboxNotFoundError(f"sandbox {self.id} is {self.state}: {error}") if self.has_ended else error

    async def _call(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """A server call on this sandbox. The server refuses calls on an ended sandbox, which is SandboxNotFoundError."""
        try:
            return await _api(self._provider.api, method, f"/v1/sandboxes/{self.id}{path}", **kwargs)
        except (SandboxConnectionError, SandboxNotFoundError):
            raise
        except SandboxError as error:
            raise await self._lost(error) from error

    async def _connect(self) -> _Endpoint:
        endpoint = self._endpoint
        if endpoint is None or (
            endpoint.expires_at is not None and endpoint.expires_at - datetime.now(UTC) < _ENDPOINT_MARGIN
        ):
            response = await self._call("POST", "/connect")
            endpoint = self._endpoint = _Endpoint.model_validate(response.json())
        return endpoint

    def _envd_target(self, endpoint: _Endpoint, path: str) -> tuple[httpx.AsyncClient, dict[str, str] | None]:
        if _SANDBOX_ID.fullmatch(self.id) and endpoint.url == f"/v1/sandboxes/{self.id}/envd":
            if not _RELAY_SUFFIX.fullmatch(path):
                raise SandboxConnectionError("invalid envd relay request path")
            return self._provider.api, None
        if not httpx.URL(endpoint.url).is_absolute_url:
            raise SandboxConnectionError("the server returned an invalid envd relay path")
        return self._provider.envd_client(self.id, endpoint), endpoint.headers

    async def _envd(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        endpoint = await self._connect()
        client, headers = self._envd_target(endpoint, path)
        attempt = 1
        try:
            while (
                response := await client.request(method, endpoint.url + path, headers=headers, **kwargs)
            ).status_code == 429 and attempt < _API_ATTEMPTS:
                self.counters["envd_429s"] += 1
                await asyncio.sleep(_retry_after(response) + random.random() * 0.5)
                attempt += 1
            if response.status_code != 429:
                _raise_for_status(response, path)
        except httpx.HTTPError as error:
            raise await self._lost(SandboxConnectionError(f"envd {method} {path}: {error!r}")) from error
        except SandboxConnectionError as error:
            raise await self._lost(error) from error
        _raise_for_status(response, path)
        return response

    async def _events(
        self, command: str, cwd: str | None, timeout: float | None, env: dict[str, str]
    ) -> AsyncGenerator[dict[str, Any], None]:
        """Start a process and yield its events until it exits, reconnecting from the last offset.

        A caller that stops before the exit event kills the process.
        """
        body = {"cmd": command, "cwd": cwd, "env": env, "timeout": timeout}
        loop = asyncio.get_running_loop()
        started = loop.time()
        limit = timeout + _EXEC_GRACE_SECONDS if timeout else self._provider.timeout_seconds
        pid = str((await self._envd("POST", "/processes", json=body)).json()["pid"])
        path = f"/processes/{pid}/events"
        exited = False
        try:
            async with aclosing(self._follow(pid, path, started + limit)) as events:
                async for event in events:
                    exited = "exit_code" in event
                    yield event
                    if exited:
                        return
        finally:
            seconds = loop.time() - started
            self.counters["execs"] += 1
            self.counters["exec_seconds"] += seconds
            self.counters["exec_max_seconds"] = max(self.counters["exec_max_seconds"], seconds)
            if not exited and not self.has_ended:
                with suppress(SandboxError):
                    await self._envd("POST", f"/processes/{pid}/kill")

    async def _follow(self, pid: str, path: str, deadline: float) -> AsyncGenerator[dict[str, Any], None]:
        """The process's events from envd, reconnecting from the last offset, until the exit event. Past ``deadline``
        it raises: envd heartbeats every 10 s, and a silent stream reconnects after 60 s, so the check runs often."""
        loop = asyncio.get_running_loop()
        offset = failures = stopped = 0
        while True:
            if loop.time() > deadline:
                raise _classed(_Deadline(f"sandbox {self.id}: process {pid} passed its deadline"), "exec_timeout")
            endpoint = await self._connect()
            client, headers = self._envd_target(endpoint, path)
            try:
                async with client.stream(
                    "GET",
                    endpoint.url + path,
                    params={"offset": offset},
                    headers=headers,
                    timeout=httpx.Timeout(30.0, read=60.0),
                ) as response:
                    if response.status_code >= 400:
                        await response.aread()
                        _raise_for_status(response, path)
                    async for line in response.aiter_lines():
                        if not line:
                            continue
                        event = json.loads(line)
                        if loop.time() > deadline and "exit_code" not in event:
                            message = f"sandbox {self.id}: process {pid} passed its deadline"
                            raise _classed(_Deadline(message), "exec_timeout")
                        if event.get("heartbeat"):
                            stopped = stopped + 1 if event.get("running") is False else 0
                            if stopped >= _STOPPED_HEARTBEATS:
                                raise _ExitLost(f"sandbox {self.id}: envd lost the exit of process {pid}")
                            continue
                        offset += 1
                        failures = 0
                        yield event
                        if "exit_code" in event:
                            return
                raise SandboxConnectionError("envd event stream closed before process exit")
            except (httpx.HTTPError, SandboxConnectionError) as error:
                if isinstance(error, _Deadline):
                    raise
                if isinstance(error, _ExitLost):
                    raise _classed(error, "envd_lost")
                failures += 1
                self.counters["reconnects"] += 1
                if failures > _RECONNECT_ATTEMPTS:
                    lost = _classed(SandboxConnectionError(f"envd lost process {pid}: {error!r}"), "envd_lost")
                    raise await self._lost(lost) from error
                await asyncio.sleep(min(2**failures * 0.25, 10))

    async def exec(self, command: str, *, cwd: str | None = None, timeout: float | None = None) -> ExecResult:
        output: list[str] = []
        async with aclosing(self._events(command, cwd, timeout, {})) as events:
            async for event in events:
                if "exit_code" in event:
                    return ExecResult(exit_code=int(event["exit_code"]), output="".join(output))
                output.append(event.get("stdout") or event.get("stderr") or "")
        raise SandboxConnectionError(f"sandbox {self.id}: command ended without an exit code")

    async def command(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout: float | None = None,
        env_vars: Mapping[str, str] | None = None,
    ) -> AsyncGenerator[str, None]:
        env = validate_command_env(env_vars)
        async with aclosing(self._events(command, cwd, timeout, env)) as events:
            async for event in events:
                if "exit_code" in event:
                    if event["exit_code"] != 0:
                        raise SandboxCommandError(int(event["exit_code"]))
                    return
                yield event.get("stdout") or event.get("stderr") or ""

    async def upload_file(self, remote_path: str, content: bytes) -> None:
        await self._envd("PUT", "/files", params={"path": remote_path}, content=content, timeout=600)

    async def download_file(self, remote_path: str) -> bytes:
        try:
            return (await self._envd("GET", "/files", params={"path": remote_path}, timeout=600)).content
        except FileNotFoundError as error:
            raise SandboxError(f"sandbox {self.id}: no such file {remote_path}") from error

    async def _network(self, policy: dict[str, Any]) -> None:
        await self._call("PUT", "/network", json=policy)

    async def modify_egress_rules(self, allowed_addresses: list[str]) -> None:
        cidrs, domains = resolve_allowed_addresses(allowed_addresses)
        await self._network({"type": "allowlist", "domains": domains, "cidrs": cidrs})

    async def block_all_egress(self) -> None:
        await self._network({"type": "deny_all"})

    async def clear_egress_rules(self) -> None:
        await self._network(self._provider.default_network)


class ValsSandboxProvider(SandboxProvider):
    def __init__(self, config: ValsSandboxProviderConfig, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.timeout_seconds = config.VALS_SANDBOX_TIMEOUT_SECONDS
        self.backend = config.VALS_SANDBOX_BACKEND
        self.default_network: dict[str, Any] = {"type": "allow_all"}
        if config.VALS_SANDBOX_DEFAULT_EGRESS is not None:
            cidrs, domains = resolve_allowed_addresses(config.VALS_SANDBOX_DEFAULT_EGRESS.split(","))
            self.default_network = {"type": "allowlist", "domains": domains, "cidrs": cidrs}
        self.host = httpx.URL(config.VALS_SANDBOX_API_URL).host
        self.key_digest = hashlib.sha256(config.VALS_SANDBOX_API_KEY.encode()).hexdigest()[:16]
        # Each create long-polls and each running command streams on its own connection, so neither client caps them.
        uncapped = httpx.Limits(max_connections=None)
        self.api = httpx.AsyncClient(
            base_url=config.VALS_SANDBOX_API_URL,
            headers={"Authorization": f"Bearer {config.VALS_SANDBOX_API_KEY}"},
            timeout=60.0,
            limits=uncapped,
            transport=transport if transport is not None else self._http_transport(verify=True, limits=uncapped),
        )
        self.envd = httpx.AsyncClient(
            timeout=60.0,
            limits=uncapped,
            transport=transport if transport is not None else self._http_transport(verify=True, limits=uncapped),
        )
        self.pinned: dict[str, httpx.AsyncClient] = {}

    def _http_transport(
        self, *, verify: bool | ssl.SSLContext, limits: httpx.Limits | None = None
    ) -> httpx.AsyncBaseTransport | None:
        return None

    def envd_client(self, sandbox_id: str, endpoint: _Endpoint) -> httpx.AsyncClient:
        """A sandbox with its own certificate gets a client that trusts only it, so the host name is not checked.
        ``delete_sandbox`` closes that client."""
        if endpoint.url == f"/v1/sandboxes/{sandbox_id}/envd":
            return self.api
        if endpoint.tls_cert is None:
            return self.envd
        if sandbox_id not in self.pinned:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.check_hostname = False
            context.load_verify_locations(cadata=endpoint.tls_cert)
            self.pinned[sandbox_id] = httpx.AsyncClient(
                verify=context,
                timeout=60.0,
                transport=self._http_transport(verify=context),
            )
        return self.pinned[sandbox_id]

    def fit(self, resources: Resources, *, requires_nested_docker: bool = False) -> Resources:
        return resources

    async def create_sandbox(self, request: SandboxCreateRequest) -> ValsSandbox:
        """A build of the image and the start of the sandbox share one deadline. A sandbox that fails as retryable is
        replaced by a new one, up to ``_CREATE_ATTEMPTS`` in all, while the deadline lasts."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + request.provider_timeout
        network = {"type": "deny_all"} if request.network_block_all else self.default_network
        if _BACKEND_LABEL in request.labels and request.labels[_BACKEND_LABEL] != self.backend:
            raise UnsupportedSandboxConfigError("Set the backend in VALS_SANDBOX_BACKEND, not in task labels")
        if self.backend == "hostpool" and (
            not isinstance(request.source, ImageSource)
            or not _HOSTPOOL_IMAGE.fullmatch(request.source.image)
            or request.resources.gpu
        ):
            raise UnsupportedSandboxConfigError("Hostpool requires a private ECR image pinned by digest and no GPU")
        spec = _spec(request, await self._template(request, deadline), self.timeout_seconds, network)
        if self.backend is not None:
            spec["metadata"][_BACKEND_LABEL] = self.backend
        attempt = 1
        while True:
            view = await self._start(spec, deadline, request.provider_timeout)
            if view.state == "running":
                sandbox = ValsSandbox(self, view)
                sandbox.counters["create_attempts"] = attempt
                with suppress(SandboxError):
                    result = await sandbox.exec("nproc", timeout=30)
                    sandbox.nproc = result.output.strip() if result.exit_code == 0 else None
                return sandbox
            if view.state != "failed" or not view.retryable:
                error = SandboxError(f"vals-sandbox {view.id} is {view.state}: {view.error}")
                raise _classed(error, view.error_class or "other")
            delay = _CREATE_BACKOFF_SECONDS * 2 ** (attempt - 1)
            if attempt == _CREATE_ATTEMPTS or loop.time() + delay >= deadline:
                error = SandboxConnectionError(f"vals-sandbox {view.id} failed after {attempt} attempts: {view.error}")
                raise _classed(error, view.error_class or "envd_lost")
            await asyncio.sleep(delay)
            attempt += 1

    async def _start(self, spec: dict[str, Any], deadline: float, timeout: float) -> _View:
        """Queue one sandbox and wait until it leaves the queue. Its POSTs share one ``Idempotency-Key``."""
        loop = asyncio.get_running_loop()
        headers = {"Idempotency-Key": uuid.uuid4().hex}

        async def post() -> _View:
            response = await _api(self.api, "POST", "/v1/sandboxes", json={"spec": spec}, headers=headers)
            return _View.model_validate(response.json())

        view: _View | None = None
        try:
            view = await post()
            while view.state in ("queued", "creating"):
                remaining = deadline - loop.time()
                if remaining <= 0:
                    reason = await self._last_requeue(view.id)
                    error = SandboxConnectionError(f"vals-sandbox {view.id} did not start within {timeout}s{reason}")
                    raise _classed(error, "capacity" if "Capacity" in reason else "create_timeout")
                wait = max(1, min(_MAX_WAIT_SECONDS, int(remaining)))
                try:
                    response = await _api(self.api, "GET", f"/v1/sandboxes/{view.id}", params={"wait": wait})
                except _NoAnswer:  # an outage longer than the retries: the create still runs, so wait to its deadline
                    await asyncio.sleep(min(_OUTAGE_POLL_SECONDS, max(0.0, deadline - loop.time())))
                    continue
                view = _View.model_validate(response.json())
            if view.state == "running" and not self._owns(view):
                raise UnsupportedSandboxConfigError(f"Sandbox {view.id} does not belong to this admission pool")
            if self.backend is not None and view.state == "running" and view.backend != self.backend:
                raise UnsupportedSandboxConfigError(f"Sandbox {view.id} did not confirm backend {self.backend}")
        except BaseException as error:
            # A POST that the server refused made no row. Any other stop leaves a sandbox the caller never gets, so
            # end it now and not at its deadline.
            if view is not None or not isinstance(error, SandboxError) or isinstance(error, _NoAnswer):
                with suppress(SandboxError):
                    await asyncio.shield(self._abandon(view, post))
            raise
        return view

    async def _last_requeue(self, sandbox_id: str) -> str:
        """``": <reason>"`` of the last time the server put the create back in the queue, such as no AWS capacity.
        One GET without retries: the cleanup of the sandbox waits for it."""
        with suppress(httpx.HTTPError, ValueError, KeyError, TypeError):
            response = await self.api.get(f"/v1/sandboxes/{sandbox_id}/events", timeout=_REQUEUE_LOOKUP_SECONDS)
            response.raise_for_status()
            for event in reversed(response.json()["items"]):
                if event["kind"] == "requeued":
                    return f": the server put it back in the queue after {event['detail'].get('reason')}"
        return ""

    async def _template(self, request: SandboxCreateRequest, deadline: float) -> dict[str, Any]:
        match request.source:
            case ImageSource(image=image) if is_dind(image):
                template = {"type": "dockerfile", "dockerfile": dind_dockerfile(image)}
                return {"type": "built", "ref": await self._build(template, request, deadline)}
            case ImageSource(image=image):
                return {"type": "image", "image": image}
            case SnapshotSource(snapshot=snapshot):
                return {"type": "built", "ref": snapshot}
            case DockerfileSource() as source:
                template = await self._upload_context(source)
                return {"type": "built", "ref": await self._build(template, request, deadline)}
            case ComposeSource():
                raise UnsupportedSandboxConfigError(
                    "Create a ComposeSource's outer source, start compose in it, and wrap it in ComposeSandbox"
                )
            case TargetedSnapshotSource():
                raise UnsupportedSandboxConfigError("Vals Sandbox does not support targeted_snapshot sources")
            case source:
                raise UnsupportedSandboxConfigError(f"Vals Sandbox does not support {source.type} sources yet")

    async def _upload_context(self, source: DockerfileSource) -> dict[str, Any]:
        """Upload the build context of the Dockerfile and return its ``dockerfile`` template."""
        path = Path(source.dockerfile)
        archive = await asyncio.to_thread(_context_archive, path.parent)
        sha256 = hashlib.sha256(archive).hexdigest()
        response = await _api(self.api, "POST", "/v1/uploads", json={"sha256": sha256, "size_bytes": len(archive)})
        upload = _Upload.model_validate(response.json())
        try:
            put = await self.envd.put(upload.url, content=archive, headers=upload.headers, timeout=600)
        except httpx.TransportError as error:
            raise SandboxConnectionError(f"upload of the build context failed: {error!r}") from error
        if put.status_code >= 300:
            raise SandboxError(f"upload of the build context failed: HTTP {put.status_code} {put.text[:500]}")
        return {"type": "dockerfile", "dockerfile": path.read_text(), "context_sha256": sha256}

    async def _build(self, template: dict[str, Any], request: SandboxCreateRequest, deadline: float) -> str:
        """Build a ``dockerfile`` template on the server and return its ref. The same template and build resources
        give the same build, so the server reuses a ready one, and each DinD image builds once per org. An EC2
        sandbox builds the template again from its source."""
        body = {"template": template, "resources": _build_resources(request)}
        view = _Template.model_validate((await _api(self.api, "POST", "/v1/templates", json=body)).json())
        loop = asyncio.get_running_loop()
        while view.state == "building":
            remaining = deadline - loop.time()
            if remaining <= 0:
                message = f"vals-sandbox template {view.id} did not build within {request.provider_timeout}s"
                raise _classed(SandboxBuildError(message), "create_timeout")
            wait = max(1, min(_MAX_WAIT_SECONDS, int(remaining)))
            response = await _api(self.api, "GET", f"/v1/templates/{view.id}", params={"wait": wait})
            view = _Template.model_validate(response.json())
        if view.state == "failed" or view.ref is None:
            error = SandboxBuildError(f"vals-sandbox template {view.id} failed: {view.error}", view.error or "")
            raise _classed(error, "build_failed")
        return view.ref

    async def prepare_image(self, request: SandboxCreateRequest) -> None:
        """Queue the server's template build of an image that runs on a MicroVM. The template has the source and the
        build resources of the create, so the later create of ``request`` finds the image built."""
        if (
            self.backend == "hostpool"
            or not isinstance(request.source, ImageSource)
            or is_dind(request.source.image)
            or not _baseline_mib(request.resources, self.timeout_seconds)
        ):
            return
        spec = _spec(
            request, {"type": "image", "image": request.source.image}, self.timeout_seconds, self.default_network
        )
        resources = {**spec["resources"], "docker": request.requires_nested_docker or bool(request.volumes)}
        await _api(self.api, "POST", "/v1/templates", json={"template": spec["template"], "resources": resources})

    async def _abandon(self, view: _View | None, post: Callable[[], Awaitable[_View]]) -> None:
        """End the sandbox of a create that stops early. A POST without an answer may still have queued it; the same
        idempotency key returns that row. While the server gives no answer, try again for ``_ABANDON_SECONDS``."""
        loop = asyncio.get_running_loop()
        give_up = loop.time() + _ABANDON_SECONDS
        while True:
            try:
                if view is None:
                    view = await post()
                if self._owns(view):
                    await self._delete_id(view.id)
                return
            except _NoAnswer:
                if loop.time() >= give_up:
                    raise
                await asyncio.sleep(_OUTAGE_POLL_SECONDS)

    def _owns(self, view: _View) -> bool:
        return view.labels.get(_BACKEND_LABEL) == self.backend and (
            self.backend is not None or view.backend != "hostpool"
        )

    async def get_sandbox(self, instance_id: str) -> ValsSandbox:
        """By the server's sandbox ID, or by the CBS name: the Tracker looks up a queued build by the name it gave."""
        if _SANDBOX_ID.fullmatch(instance_id):
            response = await _api(self.api, "GET", f"/v1/sandboxes/{instance_id}")
            view = _View.model_validate(response.json())
            if view.id != instance_id or not self._owns(view):
                raise SandboxNotFoundError(f"no Vals sandbox {instance_id!r} in this admission pool")
            return ValsSandbox(self, view)
        async for sandbox in self.list_sandboxes(SandboxQuery(labels={NAME_KEY: instance_id})):
            return sandbox
        raise SandboxNotFoundError(f"no live Vals sandbox is named {instance_id!r}")

    async def delete_sandbox(self, instance_id: str) -> None:
        if not _SANDBOX_ID.fullmatch(instance_id):
            raise SandboxNotFoundError(f"{instance_id!r} is not a Vals sandbox ID")
        await self.get_sandbox(instance_id)
        await self._delete_id(instance_id)

    async def _delete_id(self, instance_id: str) -> None:
        if pinned := self.pinned.pop(instance_id, None):
            await pinned.aclose()
        if not _SANDBOX_ID.fullmatch(instance_id):
            raise SandboxNotFoundError(f"{instance_id!r} is not a Vals sandbox ID")
        await _api(self.api, "DELETE", f"/v1/sandboxes/{instance_id}")

    async def delete_sandboxes(self, labels: Mapping[str, str]) -> None:
        if not labels:
            raise UnsupportedSandboxConfigError("Sandbox deletion requires at least one label")
        # One call, so the server ends every match at once. A server without ``without_labels`` ignores it, and ends the
        # host pool's matches too.
        body: dict[str, Any] = {"labels": dict(labels), "without_labels": [_BACKEND_LABEL]}
        if self.backend is not None:
            body = {"labels": {**labels, _BACKEND_LABEL: self.backend}}
        await _api(self.api, "POST", "/v1/sandboxes:delete", json=body)

    async def _page(self, labels: Mapping[str, str], limit: int, cursor: str | None) -> _Page:
        """Live sandboxes that carry every one of ``labels``, newest first."""
        params = [("label", f"{key}={value}") for key, value in labels.items()]
        params += [("live", "true"), ("limit", str(limit))]
        if cursor:
            params.append(("cursor", cursor))
        return _Page.model_validate((await _api(self.api, "GET", "/v1/sandboxes", params=params)).json())

    async def list_sandboxes(self, query: SandboxQuery) -> AsyncGenerator[ValsSandbox, None]:
        cursor: str | None = None
        while True:
            page = await self._page(query.labels, limit=min(query.page_size, _MAX_PAGE), cursor=cursor)
            for view in page.items:
                if not self._owns(view) or not query.labels.items() <= view.labels.items():
                    continue
                if query.created_at_lte is None or view.created_at <= query.created_at_lte:
                    yield ValsSandbox(self, view)
            if page.next_cursor is None:
                return
            cursor = page.next_cursor

    @property
    def admission_pool_id(self) -> str:
        pool = f"vals_sandbox:{self.host}:{self.key_digest}"
        return f"{pool}:hostpool" if self.backend == "hostpool" else pool

    async def reservable_demand(self, source: SandboxSource, resources: Resources) -> SandboxReservationDemand:
        """Lambda charges the quota with each MicroVM's baseline memory, a quarter of its peak. A sandbox that goes to
        EC2 charges it nothing: the server does not report the EC2 vCPU quota."""
        if self.backend == "hostpool":
            return SandboxReservationDemand(
                target_id=self.host, sandbox_class=_HOSTPOOL_CLASS, vcpu=0, memory=0, disk=0, gpu=0
            )
        baseline = _baseline_mib(resources, self.timeout_seconds)
        return SandboxReservationDemand(
            target_id=self.host,
            sandbox_class=_SANDBOX_CLASS,
            vcpu=baseline / _MIB_PER_VCPU,
            memory=baseline / 1024,
            disk=0,
            gpu=0,
        )

    async def get_capacity_domains(self) -> list[SandboxCapacityDomain]:
        if self.backend == "hostpool":
            unmetered = ResourceCapacity(total=0, used=0)
            return [
                SandboxCapacityDomain(
                    target_id=self.host,
                    sandbox_class=_HOSTPOOL_CLASS,
                    capacity=SandboxCapacity(cpu=unmetered, memory=unmetered, disk=unmetered),
                )
            ]
        capacity = _Capacity.model_validate((await _api(self.api, "GET", "/v1/capacity")).json())
        return [
            SandboxCapacityDomain(
                target_id=self.host,
                sandbox_class=f"microvm-{quota.arch}",
                capacity=SandboxCapacity(
                    cpu=ResourceCapacity(total=quota.total_gib / 2, used=quota.used_gib / 2),
                    memory=ResourceCapacity(total=quota.total_gib, used=quota.used_gib),
                    disk=ResourceCapacity(total=0, used=0),
                ),
            )
            for quota in capacity.quotas
        ]

    async def get_capacity(self) -> SandboxCapacity | None:
        domains = await self.get_capacity_domains()
        return next((domain.capacity for domain in domains if domain.sandbox_class == _SANDBOX_CLASS), None)

    async def check_admission(self, source: SandboxSource, resources: Resources) -> bool:
        demand = await self.reservable_demand(source, resources)
        if not demand.memory:
            return True
        try:
            capacity = await self.get_capacity()
        except SandboxConnectionError:
            return True
        if capacity is None:
            return True
        if demand.memory > capacity.memory.total:
            raise SandboxError("Vals Sandbox admission demand exceeds the cell's MicroVM memory quota")
        return demand.memory <= capacity.memory.available

    async def close(self) -> None:
        for client in (self.api, self.envd, *self.pinned.values()):
            await client.aclose()
