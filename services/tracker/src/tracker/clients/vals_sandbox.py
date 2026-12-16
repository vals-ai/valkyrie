import ssl

import httpx
from benchmark_service.sandbox.vals_sandbox import ValsSandboxProvider, ValsSandboxProviderConfig

from tracker.outbound_security import create_public_http_transport


class _PublicValsSandboxProvider(ValsSandboxProvider):
    def _http_transport(
        self, *, verify: bool | ssl.SSLContext, limits: httpx.Limits | None = None
    ) -> httpx.AsyncBaseTransport:
        return create_public_http_transport(restrict_vals_hosts=False, limits=limits, verify=verify)


class PublicValsSandboxProviderConfig(ValsSandboxProviderConfig):
    def create_provider(self) -> ValsSandboxProvider:
        return _PublicValsSandboxProvider(self)
