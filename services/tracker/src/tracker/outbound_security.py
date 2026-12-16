from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from ipaddress import IPv4Address, IPv6Address, ip_address
import re
import socket
import ssl
from urllib.parse import urlsplit

import httpcore
import httpx
import idna

_BENCHMARK_NAME_RE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_HEADER_NAME_RE = re.compile(r"[-!#$%&'*+.^_`|~0-9A-Za-z]+")
_HEADER_VALUE_RE = re.compile(r"(?:[\x21-\x7e]+(?:[ \t]+[\x21-\x7e]+)*)?")
_FORBIDDEN_HEADER_NAMES = {
    "connection",
    "content-length",
    "host",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "x-api-key",
    "x-benchmark-dataset-version",
    "x-real-ip",
}
_FORBIDDEN_HEADER_PREFIXES = ("forwarded", "proxy-", "sec-websocket-", "x-forwarded-", "x-vals-")
_VALS_DOMAIN = "vals.ai"
_RESTRICTED_HOSTNAMES = {"internal", "local", "localhost"}
_RESTRICTED_HOSTNAME_SUFFIXES = (".localhost", ".local", ".internal")
_IDNA_SEPARATOR_TRANSLATION = str.maketrans({"。": ".", "．": ".", "｡": "."})
_CUSTOM_DESTINATION_DENIED = "Custom benchmark destination is not allowed"
_INVALID_URL_CHARACTERS_RE = re.compile(r"[\s\x00-\x1f\x7f\\]")
_INVALID_SERVICE_URL = "Invalid benchmark service URL"


class DestinationNotAllowedError(ValueError):
    pass


class DestinationResolutionError(ValueError):
    pass


def validate_benchmark_name(value: str) -> str:
    if not _BENCHMARK_NAME_RE.fullmatch(value):
        raise ValueError("Invalid benchmark name")
    return value


def validate_service_header_value(value: str) -> str:
    if not _HEADER_VALUE_RE.fullmatch(value):
        raise ValueError("Unsupported benchmark service header")
    return value


def validate_service_headers(headers: Mapping[str, str]) -> None:
    for name, value in headers.items():
        normalized = name.lower()
        if (
            not _HEADER_NAME_RE.fullmatch(name)
            or normalized in _FORBIDDEN_HEADER_NAMES
            or normalized.startswith(_FORBIDDEN_HEADER_PREFIXES)
        ):
            raise ValueError("Unsupported benchmark service header")
        validate_service_header_value(value)


def validate_service_header_name(name: str) -> str:
    validate_service_headers({name: ""})
    return name


def should_restrict_custom_destination(org_name: str, *, auth_required: bool) -> bool:
    from tracker.secret_access import may_use_shared_secrets

    return auth_required and not may_use_shared_secrets(org_name)


def is_vals_host(hostname: str) -> bool:
    host = _normalized_host(hostname)
    return host == _VALS_DOMAIN or host.endswith(f".{_VALS_DOMAIN}")


def validate_custom_service_destination(
    value: str,
    *,
    org_name: str,
    auth_required: bool,
    restrict_vals_hosts: bool = True,
    resolve_dns: bool = True,
) -> None:
    if not should_restrict_custom_destination(org_name, auth_required=auth_required):
        return

    parsed = urlsplit(value)
    assert parsed.hostname is not None
    if not resolve_dns:
        if (restrict_vals_hosts and is_vals_host(parsed.hostname)) or not is_public_host(parsed.hostname):
            raise DestinationNotAllowedError(_CUSTOM_DESTINATION_DENIED)
        return
    resolve_public_host_ips(parsed.hostname, parsed.port, restrict_vals_hosts=restrict_vals_hosts)


def _normalized_host(hostname: str) -> str:
    return hostname.translate(_IDNA_SEPARATOR_TRANSLATION).lower().rstrip(".")


def _is_public_ip(parsed_ip: IPv4Address | IPv6Address) -> bool:
    if isinstance(parsed_ip, IPv6Address) and parsed_ip.ipv4_mapped is not None:
        parsed_ip = parsed_ip.ipv4_mapped
    return parsed_ip.is_global and not parsed_ip.is_multicast


def _parse_ip_literal(host: str) -> IPv4Address | IPv6Address | None:
    try:
        return ip_address(host)
    except ValueError:
        try:
            return ip_address(socket.inet_aton(host))
        except OSError:
            return None


def _resolve_host_ips(host: str, port: int) -> tuple[str, ...]:
    addresses: list[str] = []
    for _family, _socktype, _proto, _canonname, sockaddr in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM):
        ip_str = str(sockaddr[0])
        if ip_str not in addresses:
            addresses.append(ip_str)
    return tuple(addresses)


def is_public_host(hostname: str) -> bool:
    host = _normalized_host(hostname)
    if host in _RESTRICTED_HOSTNAMES or host.endswith(_RESTRICTED_HOSTNAME_SUFFIXES):
        return False
    parsed_ip = _parse_ip_literal(host)
    if parsed_ip is None:
        return True
    return _is_public_ip(parsed_ip)


def resolve_public_host_ips(
    hostname: str,
    port: int | None = None,
    *,
    restrict_vals_hosts: bool = True,
) -> tuple[str, ...]:
    host = _normalized_host(hostname)
    if (restrict_vals_hosts and is_vals_host(host)) or not is_public_host(host):
        raise DestinationNotAllowedError(_CUSTOM_DESTINATION_DENIED)
    parsed_ip = _parse_ip_literal(host)
    if parsed_ip is not None:
        return (str(parsed_ip),)
    try:
        resolved = _resolve_host_ips(host, port or 0)
    except (OSError, UnicodeError) as exc:
        raise DestinationResolutionError(_CUSTOM_DESTINATION_DENIED) from exc
    if not resolved:
        raise DestinationResolutionError(_CUSTOM_DESTINATION_DENIED)
    for ip_str in resolved:
        try:
            if not _is_public_ip(ip_address(ip_str)):
                raise DestinationNotAllowedError(_CUSTOM_DESTINATION_DENIED)
        except DestinationNotAllowedError:
            raise
        except ValueError as exc:
            raise DestinationNotAllowedError(_CUSTOM_DESTINATION_DENIED) from exc
    return resolved


class PublicIPNetworkBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, *, restrict_vals_hosts: bool = True) -> None:
        self._backend: httpcore.AsyncNetworkBackend = httpcore.AnyIOBackend()
        self._restrict_vals_hosts = restrict_vals_hosts

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            resolved_ips = await asyncio.to_thread(
                resolve_public_host_ips,
                host,
                port,
                restrict_vals_hosts=self._restrict_vals_hosts,
            )
        except ValueError as exc:
            raise httpcore.ConnectError(str(exc)) from exc
        last_error: Exception | None = None
        for ip_str in resolved_ips:
            try:
                return await self._backend.connect_tcp(
                    ip_str,
                    port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last_error = exc
        assert last_error is not None
        raise last_error

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        return await self._backend.connect_unix_socket(path, timeout=timeout, socket_options=socket_options)

    async def sleep(self, seconds: float) -> None:
        await self._backend.sleep(seconds)


def create_public_http_transport(
    *,
    restrict_vals_hosts: bool = True,
    limits: httpx.Limits | None = None,
    verify: bool | ssl.SSLContext = True,
) -> httpx.AsyncHTTPTransport:
    transport = httpx.AsyncHTTPTransport(trust_env=False, limits=limits or httpx.Limits(), verify=verify)
    pool: object = getattr(transport, "_pool", None)
    if not isinstance(pool, httpcore.AsyncConnectionPool):
        raise RuntimeError("Public IP pinning requires an httpcore.AsyncConnectionPool transport")
    setattr(pool, "_network_backend", PublicIPNetworkBackend(restrict_vals_hosts=restrict_vals_hosts))
    return transport


def validate_service_url_syntax(value: str) -> str:
    if _INVALID_URL_CHARACTERS_RE.search(value):
        raise ValueError(_INVALID_SERVICE_URL)

    parsed = urlsplit(value)
    try:
        parsed.port
    except ValueError as exc:
        raise ValueError(_INVALID_SERVICE_URL) from exc
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(_INVALID_SERVICE_URL)

    try:
        httpx.URL(value)
        if _parse_ip_literal(parsed.hostname) is None:
            idna.encode(parsed.hostname, uts46=True)
    except (httpx.InvalidURL, UnicodeError, ValueError) as exc:
        raise ValueError(_INVALID_SERVICE_URL) from exc

    return value.rstrip("/")
