import asyncio
import socket
import time
from collections.abc import Coroutine
from typing import Any
from urllib.parse import urlsplit

import httpx
from packaging.version import Version
from benchmark_service import SandboxProviderConfig
from benchmark_service.client import (
    BenchmarkServiceClient,
    BenchmarkServiceError,
    _DRAIN_RETRY_DELAY_S,
    _DRAIN_RETRY_WINDOW_S,
    _NoRedirectConnect,
    _TelemetryAuth,
    _WS_PING_INTERVAL_S,
    _WS_PING_TIMEOUT_S,
    is_drain_rejection,
)
from benchmark_service.schemas import DatasetVersion
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import InvalidStatus

from tracker.exceptions import TrackerServiceError
from tracker.logging import get_logger
from tracker.outbound_security import (
    create_public_http_transport,
    resolve_public_host_ips,
    validate_service_headers,
    validate_service_url_syntax,
)
from tracker.runtime.secrets import SecretStore, sandbox_provider_config_from_secret
from tracker.services.failures import BenchmarkServiceWebSocketDNSResolutionError


def _exception_message(exc: BaseException) -> str:
    detail = str(exc).strip()
    return f"{type(exc).__name__}: {detail}" if detail else type(exc).__name__


async def run_benchmark_service_websocket(operation: Coroutine[Any, Any, Any]) -> Any:
    try:
        return await operation
    except socket.gaierror as exc:
        raise BenchmarkServiceWebSocketDNSResolutionError(_exception_message(exc)) from exc


logger = get_logger(__name__)

_WAKE_TIMEOUT_SECONDS = 15 * 60.0
_WAKE_POLL_SECONDS = 15.0
_PROVIDER_FRAMEWORK_MINIMUM = {"daytona_v2": Version("0.69.0")}


async def fetch_sandbox_provider_config(
    secret_name: str,
    secret_store: SecretStore,
    provider_type: str,
) -> SandboxProviderConfig:
    return sandbox_provider_config_from_secret(await secret_store.get(secret_name), provider_type)


SANDBOX_PROVIDER_HEADER = "X-Vals-Sandbox-Provider"


class _PinnedBenchmarkServiceClient(BenchmarkServiceClient):
    def _new_http_client(self, *, fresh_connections: bool = False) -> httpx.AsyncClient:
        limits = httpx.Limits(max_connections=200, max_keepalive_connections=0 if fresh_connections else 20)
        return httpx.AsyncClient(
            auth=_TelemetryAuth(),
            timeout=self._timeout,
            headers=self._headers,
            limits=limits,
            transport=create_public_http_transport(restrict_vals_hosts=True, limits=limits),
            trust_env=False,
            event_hooks={"response": [self._check_dataset_version]},
        )

    async def _connect_websocket(self, path: str, headers: dict[str, str]) -> ClientConnection:
        ws_url = f"{self._ws_url}/ws/{path}"
        parsed = urlsplit(ws_url)
        assert parsed.hostname is not None
        port = parsed.port or (443 if parsed.scheme == "wss" else 80)
        deadline = time.monotonic() + _DRAIN_RETRY_WINDOW_S
        while True:
            resolved_ips = await asyncio.to_thread(
                resolve_public_host_ips,
                parsed.hostname,
                port,
                restrict_vals_hosts=True,
            )
            last_os_error: OSError | None = None
            for ip_str in resolved_ips:
                connect_kwargs: dict[str, Any] = {
                    "additional_headers": headers,
                    "open_timeout": 60.0,
                    "ping_interval": _WS_PING_INTERVAL_S,
                    "ping_timeout": _WS_PING_TIMEOUT_S,
                    "max_size": 10 * 1024 * 1024,
                    "proxy": None,
                    "host": ip_str,
                }
                if parsed.scheme == "wss":
                    connect_kwargs["server_hostname"] = parsed.hostname
                try:
                    return await _NoRedirectConnect(ws_url, **connect_kwargs)
                except InvalidStatus as exc:
                    if not is_drain_rejection(exc.response.status_code, exc.response.headers):
                        raise
                    await asyncio.sleep(_DRAIN_RETRY_DELAY_S)
                    if time.monotonic() >= deadline:
                        raise
                    last_os_error = None
                    break
                except OSError as exc:
                    last_os_error = exc
            if last_os_error is not None:
                raise last_os_error


def create_benchmark_service_client(
    url: str,
    service_headers: dict[str, str] | None = None,
    dataset_version: DatasetVersion | None = None,
    sandbox_provider: str | None = None,
    *,
    pin_public_ips: bool = False,
) -> BenchmarkServiceClient:
    url = validate_service_url_syntax(url)
    headers = {
        name: value
        for name, value in (service_headers or {}).items()
        if sandbox_provider is None or name.lower() != SANDBOX_PROVIDER_HEADER.lower()
    }
    if sandbox_provider is not None:
        headers[SANDBOX_PROVIDER_HEADER] = sandbox_provider
    validate_service_headers(headers)

    client_cls = _PinnedBenchmarkServiceClient if pin_public_ips else BenchmarkServiceClient
    return client_cls(
        url=url, headers=headers, dataset_version=dataset_version.id if dataset_version is not None else None
    )


async def wait_for_benchmark_service(
    client: BenchmarkServiceClient,
    *,
    timeout_seconds: float = _WAKE_TIMEOUT_SECONDS,
    poll_seconds: float = _WAKE_POLL_SECONDS,
) -> None:
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while True:
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise TrackerServiceError("Benchmark service did not become ready before the wake deadline")
        try:
            await asyncio.wait_for(client.health_check(), remaining)
            return
        except TimeoutError as error:
            raise TrackerServiceError("Benchmark service did not become ready before the wake deadline") from error
        except (httpx.TransportError, BenchmarkServiceError) as error:
            if isinstance(error, BenchmarkServiceError) and (error.status_code or 500) < 500:
                raise
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise TrackerServiceError(f"Benchmark service is not ready: {error}") from error
            logger.info("Waiting for benchmark service to start", extra={"error": str(error)})
            await asyncio.sleep(min(poll_seconds, remaining))


async def require_provider_support(client: BenchmarkServiceClient, provider_type: str) -> None:
    minimum = _PROVIDER_FRAMEWORK_MINIMUM.get(provider_type)
    if minimum is None:
        return
    try:
        framework = Version((await client.version()).framework_version)
    except BenchmarkServiceError as error:
        if error.status_code in {404, 405, 501}:
            return
        raise
    if framework < minimum:
        raise TrackerServiceError(
            f"This benchmark service runs create-benchmark-service {framework}, which cannot use the "
            f"{provider_type} sandbox provider. Pick another provider, or upgrade the service to {minimum} or newer."
        )
