"""The ``vals_sandbox`` provider: sandboxes from a Vals Sandbox server, over its REST API and envd.

The provider holds only the server URL and an org API key. Commands and files go straight to envd in the
sandbox, at the endpoint that the server issues, and envd requests never carry the API key.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import ssl
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import aclosing, suppress
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, Literal

import httpx
from pydantic import AwareDatetime, BaseModel, Field

from benchmark_service.sandbox.egress import resolve_allowed_addresses
from benchmark_service.sandbox.types import (
    ExecResult,
    ImageSource,
    MissingSandboxConfigError,
    ProviderConfig,
    ResourceCapacity,
    Resources,
    Sandbox,
    SandboxAccountRejectedError,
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
    UnsupportedSandboxConfigError,
    resolve_volume_subpath,
    validate_command_env,
)

NAME_KEY = "cbs.name"
_SANDBOX_ID = re.compile(r"sbx-[0-9a-f]{32}")
_API_ATTEMPTS = 5
_RETRY_STATUSES = frozenset({502, 503, 504})
_MAX_WAIT_SECONDS = 20
_OUTAGE_POLL_SECONDS = 5  # while the server gives no answer, a create or its cleanup asks again this often
_ABANDON_SECONDS = 120  # how long the cleanup of a failed create keeps trying a server that gives no answer
_MAX_PAGE = 500
_RECONNECT_ATTEMPTS = 8
_ENDPOINT_MARGIN = timedelta(minutes=5)
# MicroVM baselines in MiB with their disk in GiB. A MicroVM peaks at 4x its baseline, with 1 vCPU per 2 GiB.
_BASELINES_MIB = {512: 8, 1024: 8, 2048: 8, 4096: 16, 8192: 32}
_PEAK_MULTIPLIER = 4
_MIB_PER_VCPU = 2048
_MAX_MICROVM_SECONDS = 8 * 60 * 60
_SANDBOX_CLASS = "microvm-x86_64"


class ValsSandboxProviderConfig(ProviderConfig[Literal["vals_sandbox"]]):
    """A Vals Sandbox server. A request's config carries its own URL and key: the host's environment fills in none."""

    type: Literal["vals_sandbox"] = Field(default="vals_sandbox", frozen=True)
    prices_sandboxes: ClassVar[bool] = True
    VALS_SANDBOX_API_URL: str
    VALS_SANDBOX_API_KEY: str
    VALS_SANDBOX_TIMEOUT_SECONDS: int = 8 * 60 * 60

    @classmethod
    def from_env(cls) -> ValsSandboxProviderConfig:
        """The config of a service's own server, from the ``VALS_SANDBOX_*`` environment variables."""
        names = [name for name in cls.model_fields if name.startswith("VALS_SANDBOX_")]
        values = {name: os.environ[name] for name in names if os.environ.get(name)}
        missing = [name for name in ("VALS_SANDBOX_API_URL", "VALS_SANDBOX_API_KEY") if name not in values]
        if missing:
            raise MissingSandboxConfigError(f"Missing required environment variables: {', '.join(missing)}")
        return cls.model_validate(values)

    def create_provider(self) -> SandboxProvider:
        return ValsSandboxProvider(self)


class _View(BaseModel):
    id: str
    state: Literal["queued", "creating", "running", "paused", "ended", "failed"]
    labels: dict[str, str]
    hourly_cost_usd: float | None
    error: str | None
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


class _Quota(BaseModel):
    arch: Literal["x86_64", "arm64"]
    total_gib: float
    used_gib: float


class _Capacity(BaseModel):
    quotas: list[_Quota]


class _NoAnswer(SandboxConnectionError):
    """The server gave no answer, so the request may have run: a connection error, 502, 503 or 504."""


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


def _spec(request: SandboxCreateRequest, timeout_seconds: int) -> dict[str, Any]:
    match request.source:
        case ImageSource(image=image):
            template = {"type": "image", "image": image}
        case SnapshotSource(snapshot=snapshot):
            template = {"type": "built", "ref": snapshot}
        case source:
            raise UnsupportedSandboxConfigError(f"Vals Sandbox does not support {source.type} sources yet")
    resources = request.resources
    return {
        "template": template,
        "resources": {
            "vcpu": resources.vcpu,
            "memory_gib": resources.memory,
            "disk_gib": resources.disk,
            "docker": request.requires_nested_docker,
            "gpu": resources.gpu,
            "gpu_type": resources.acceptable_gpu_types[0] if resources.acceptable_gpu_types else None,
        },
        "network": {"type": "deny_all" if request.network_block_all else "allow_all"},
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
        "create_timeout_seconds": int(request.provider_timeout),
    }


class ValsSandbox(Sandbox):
    def __init__(self, provider: ValsSandboxProvider, view: _View) -> None:
        self._provider = provider
        self._view = view
        self._endpoint: _Endpoint | None = None
        self.labels = {key: value for key, value in view.labels.items() if key != NAME_KEY}
        self.created_at = view.created_at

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

    async def _envd(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        endpoint = await self._connect()
        try:
            response = await self._provider.envd_client(self.id, endpoint).request(
                method, endpoint.url + path, headers=endpoint.headers, **kwargs
            )
            _raise_for_status(response, path)
        except httpx.HTTPError as error:
            raise await self._lost(SandboxConnectionError(f"envd {method} {path}: {error!r}")) from error
        except SandboxConnectionError as error:
            raise await self._lost(error) from error
        return response

    async def _events(
        self, command: str, cwd: str | None, timeout: float | None, env: dict[str, str]
    ) -> AsyncGenerator[dict[str, Any], None]:
        """Start a process and yield its events until it exits, reconnecting from the last offset.

        A caller that stops before the exit event kills the process.
        """
        body = {"cmd": command, "cwd": cwd, "env": env, "timeout": timeout}
        pid = str((await self._envd("POST", "/processes", json=body)).json()["pid"])
        path = f"/processes/{pid}/events"
        offset = failures = 0
        exited = False
        try:
            while True:
                endpoint = await self._connect()
                try:
                    async with self._provider.envd_client(self.id, endpoint).stream(
                        "GET",
                        endpoint.url + path,
                        params={"offset": offset},
                        headers=endpoint.headers,
                        timeout=httpx.Timeout(30.0, read=60.0),
                    ) as response:
                        if response.status_code >= 400:
                            await response.aread()
                            _raise_for_status(response, path)
                        async for line in response.aiter_lines():
                            if not line:
                                continue
                            event = json.loads(line)
                            if event.get("heartbeat"):
                                continue
                            offset += 1
                            failures = 0
                            exited = "exit_code" in event
                            yield event
                            if exited:
                                return
                except (httpx.HTTPError, SandboxConnectionError) as error:
                    failures += 1
                    if failures > _RECONNECT_ATTEMPTS:
                        lost = SandboxConnectionError(f"envd lost process {pid}: {error!r}")
                        raise await self._lost(lost) from error
                    await asyncio.sleep(min(2**failures * 0.25, 10))
        finally:
            if not exited and not self.has_ended:
                with suppress(SandboxError):
                    await self._envd("POST", f"/processes/{pid}/kill")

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
        await self._network({"type": "allow_all"})


class ValsSandboxProvider(SandboxProvider):
    def __init__(self, config: ValsSandboxProviderConfig, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.timeout_seconds = config.VALS_SANDBOX_TIMEOUT_SECONDS
        self.host = httpx.URL(config.VALS_SANDBOX_API_URL).host
        self.key_digest = hashlib.sha256(config.VALS_SANDBOX_API_KEY.encode()).hexdigest()[:16]
        # Each create long-polls and each running command streams on its own connection, so neither client caps them.
        uncapped = httpx.Limits(max_connections=None)
        self.api = httpx.AsyncClient(
            base_url=config.VALS_SANDBOX_API_URL,
            headers={"Authorization": f"Bearer {config.VALS_SANDBOX_API_KEY}"},
            timeout=60.0,
            limits=uncapped,
            transport=transport,
        )
        self.envd = httpx.AsyncClient(timeout=60.0, limits=uncapped, transport=transport)
        self.pinned: dict[str, httpx.AsyncClient] = {}

    def envd_client(self, sandbox_id: str, endpoint: _Endpoint) -> httpx.AsyncClient:
        """A sandbox with its own certificate gets a client that trusts only it, so the host name is not checked.
        ``delete_sandbox`` closes that client."""
        if endpoint.tls_cert is None:
            return self.envd
        if sandbox_id not in self.pinned:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.check_hostname = False
            context.load_verify_locations(cadata=endpoint.tls_cert)
            self.pinned[sandbox_id] = httpx.AsyncClient(verify=context, timeout=60.0)
        return self.pinned[sandbox_id]

    def fit(self, resources: Resources, *, requires_nested_docker: bool = False) -> Resources:
        return resources

    async def create_sandbox(self, request: SandboxCreateRequest) -> ValsSandbox:
        spec = _spec(request, self.timeout_seconds)
        headers = {"Idempotency-Key": uuid.uuid4().hex}

        async def post() -> _View:
            response = await _api(self.api, "POST", "/v1/sandboxes", json={"spec": spec}, headers=headers)
            return _View.model_validate(response.json())

        timeout = spec["create_timeout_seconds"]
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        view: _View | None = None
        try:
            view = await post()
            while view.state in ("queued", "creating"):
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise SandboxError(f"vals-sandbox {view.id} did not start within {timeout}s")
                wait = max(1, min(_MAX_WAIT_SECONDS, int(remaining)))
                try:
                    response = await _api(self.api, "GET", f"/v1/sandboxes/{view.id}", params={"wait": wait})
                except _NoAnswer:  # an outage longer than the retries: the create still runs, so wait to its deadline
                    await asyncio.sleep(min(_OUTAGE_POLL_SECONDS, max(0.0, deadline - loop.time())))
                    continue
                view = _View.model_validate(response.json())
            if view.state != "running":
                error = SandboxConnectionError if view.state == "failed" and view.retryable else SandboxError
                raise error(f"vals-sandbox {view.id} is {view.state}: {view.error}")
        except BaseException as error:
            # A POST that the server refused made no row. Any other stop leaves a sandbox the caller never gets, so
            # end it now and not at its deadline.
            if view is not None or not isinstance(error, SandboxError) or isinstance(error, _NoAnswer):
                with suppress(SandboxError):
                    await asyncio.shield(self._abandon(view, post))
            raise
        return ValsSandbox(self, view)

    async def _abandon(self, view: _View | None, post: Callable[[], Awaitable[_View]]) -> None:
        """End the sandbox of a create that stops early. A POST without an answer may still have queued it; the same
        idempotency key returns that row. While the server gives no answer, try again for ``_ABANDON_SECONDS``."""
        loop = asyncio.get_running_loop()
        give_up = loop.time() + _ABANDON_SECONDS
        while True:
            try:
                if view is None:
                    view = await post()
                await self.delete_sandbox(view.id)
                return
            except _NoAnswer:
                if loop.time() >= give_up:
                    raise
                await asyncio.sleep(_OUTAGE_POLL_SECONDS)

    async def get_sandbox(self, instance_id: str) -> ValsSandbox:
        """By the server's sandbox ID, or by the CBS name: the Tracker looks up a queued build by the name it gave."""
        if _SANDBOX_ID.fullmatch(instance_id):
            response = await _api(self.api, "GET", f"/v1/sandboxes/{instance_id}")
            return ValsSandbox(self, _View.model_validate(response.json()))
        page = await self._page({NAME_KEY: instance_id}, limit=1, cursor=None)
        if not page.items:
            raise SandboxNotFoundError(f"no live Vals sandbox is named {instance_id!r}")
        return ValsSandbox(self, page.items[0])

    async def delete_sandbox(self, instance_id: str) -> None:
        if pinned := self.pinned.pop(instance_id, None):
            await pinned.aclose()
        if not _SANDBOX_ID.fullmatch(instance_id):
            raise SandboxNotFoundError(f"{instance_id!r} is not a Vals sandbox ID")
        await _api(self.api, "DELETE", f"/v1/sandboxes/{instance_id}")

    async def delete_sandboxes(self, labels: Mapping[str, str]) -> None:
        await _api(self.api, "POST", "/v1/sandboxes:delete", json={"labels": dict(labels)})

    async def _page(self, labels: Mapping[str, str], limit: int, cursor: str | None) -> _Page:
        """Live sandboxes that carry every one of ``labels``, newest first."""
        params = [("label", f"{key}={value}") for key, value in labels.items()]
        params += [("live", "true"), ("limit", str(limit))]
        if cursor:
            params.append(("cursor", cursor))
        return _Page.model_validate((await _api(self.api, "GET", "/v1/sandboxes", params=params)).json())

    async def list_sandboxes(self, query: SandboxQuery) -> AsyncGenerator[Sandbox, None]:
        cursor: str | None = None
        while True:
            page = await self._page(query.labels, limit=min(query.page_size, _MAX_PAGE), cursor=cursor)
            for view in page.items:
                if query.created_at_lte is None or view.created_at <= query.created_at_lte:
                    yield ValsSandbox(self, view)
            if page.next_cursor is None:
                return
            cursor = page.next_cursor

    @property
    def admission_pool_id(self) -> str:
        """One pool per server and org key: the Tracker cleans a pool's orphans with one key, which sees one org."""
        return f"vals_sandbox:{self.host}:{self.key_digest}"

    async def reservable_demand(self, source: SandboxSource, resources: Resources) -> SandboxReservationDemand:
        """Lambda charges the quota with each MicroVM's baseline memory, a quarter of its peak. A sandbox that goes to
        EC2 charges it nothing: the server does not report the EC2 vCPU quota."""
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
        """The baseline memory quota of the cell that serves the org. CPU follows memory at 1 vCPU per 2 GiB."""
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
        """The Tracker reads one capacity: the x86_64 MicroVM quota, which every CBS sandbox uses."""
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
