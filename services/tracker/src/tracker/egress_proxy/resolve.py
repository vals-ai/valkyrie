import hashlib
import ipaddress
import secrets
from collections.abc import Sequence
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from benchmark_service import ChildPolicy

from tracker.egress import EgressPolicy, validate_egress_size
from tracker.exceptions import InvalidSandboxConfigurationError


_OPEN_METHODS = frozenset({"GET", "HEAD", "POST"})
_LISTED_METHODS = frozenset({"GET", "HEAD"})
_STRICT_METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})


def _policy_domain(entry: str) -> str:
    entry = entry.strip()
    try:
        ipaddress.ip_network(entry, strict=False)
    except ValueError:
        parsed_entry = entry if "://" in entry else f"//{entry}"
        host = urlsplit(parsed_entry).hostname or entry
        if "*" in host or host.startswith("."):
            raise InvalidSandboxConfigurationError(
                f"Egress entry {entry!r} is not supported: wildcard and leading-dot entries never match; "
                "list the domain itself, which also allows its subdomains"
            )
        return host
    return entry


def _policy_domains(entries: Sequence[str]) -> frozenset[str]:
    validate_egress_size(entries)
    return frozenset(_policy_domain(entry) for entry in entries)


def validate_proxy_entries(policy: EgressPolicy, inspect: Sequence[str]) -> None:
    if policy != "*":
        _policy_domains(policy)
    _policy_domains(inspect)


@dataclass(frozen=True)
class RunEgressProxy:
    key_id: str
    token: str = field(repr=False)
    domains: frozenset[str] | None
    methods: frozenset[str]
    gateway_url: str | None = None
    inspect_domains: frozenset[str] = frozenset()
    held_domains: frozenset[str] = frozenset()

    @property
    def token_sha256(self) -> str:
        return hashlib.sha256(self.token.encode()).hexdigest()


def resolve_run_egress_proxy(
    policy: EgressPolicy,
    key_id: str,
    gateway_url: str | None = None,
    inspect: Sequence[str] = (),
    *,
    strict: bool = False,
) -> RunEgressProxy | None:
    proxy = _egress_proxy(policy, key_id, gateway_url, inspect, strict=strict)
    if policy == [] and proxy.gateway_url is None:
        return None
    return proxy


def resolve_child_egress_proxy(
    profile: ChildPolicy, key_id: str, gateway_url: str | None, *, strict: bool = False
) -> RunEgressProxy:
    return _egress_proxy(profile.egress, key_id, gateway_url, profile.inspect, strict=strict)


def _egress_proxy(
    policy: EgressPolicy, key_id: str, gateway_url: str | None, inspect: Sequence[str], *, strict: bool
) -> RunEgressProxy:
    domains = None if policy == "*" else _policy_domains(policy)
    inspected = _policy_domains(inspect)
    if policy == "*":
        methods = _OPEN_METHODS
    else:
        methods = _STRICT_METHODS if strict else _LISTED_METHODS
    return RunEgressProxy(
        key_id=key_id,
        token=secrets.token_urlsafe(32),
        domains=domains,
        methods=methods,
        gateway_url=gateway_url if gateway_url and gateway_url.startswith("https://") else None,
        inspect_domains=inspected | domains if strict and domains is not None else inspected,
        held_domains=inspected if strict else frozenset(),
    )


class AttemptStoppedError(Exception):
    pass
