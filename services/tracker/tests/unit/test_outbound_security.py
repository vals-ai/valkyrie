import asyncio
import httpcore
import httpx
import pytest
from pydantic import ValidationError

from tracker.config import (
    BenchmarkServiceDestination,
    classify_benchmark_service_destination,
    create_benchmark_service_url,
)
from tracker.types import AgentContractRequest
from tracker.outbound_security import (
    PublicIPNetworkBackend,
    resolve_public_host_ips,
    validate_custom_service_destination,
)
from tracker.types import (
    BenchmarkServiceEntry,
    FetchBenchmarkTasksRequest,
    RunExecutionRequest,
    RunSettingsResponse,
    StartBenchmarkRequest,
)
from tracker.clients.benchmark_service import create_benchmark_service_client

_ASCII_CONTROL_URLS = [
    pytest.param(
        f"http://service.example/{chr(codepoint)}path",
        id=f"control-u{codepoint:04x}",
    )
    for codepoint in (*range(0x20), 0x7F)
]


def _start_benchmark_request(**overrides: object) -> StartBenchmarkRequest:
    values: dict[str, object] = {
        "contract": AgentContractRequest(name="agent"),
        "benchmark_name": "swebench",
    }
    values.update(overrides)
    return StartBenchmarkRequest.model_validate(values)


@pytest.mark.description("Benchmark service names used to construct outbound URLs.")
class TestBenchmarkServiceNameValidation:
    @pytest.mark.description("Reject names that can alter the derived benchmark-service destination.")
    @pytest.mark.parametrize(
        "benchmark_name",
        [
            "127.0.0.1/",
            "service/path",
            "service#fragment",
            "service@example.invalid",
            "../service",
            "-service",
            "service-",
            "service..other",
        ],
    )
    def test_benchmark_name_rejects_url_parser_control(
        self,
        benchmark_name: str,
    ) -> None:
        with pytest.raises(ValueError, match="Invalid benchmark name"):
            create_benchmark_service_url(benchmark_name)

        with pytest.raises(ValidationError):
            FetchBenchmarkTasksRequest(benchmark_name=benchmark_name)

        with pytest.raises(ValidationError):
            _start_benchmark_request(benchmark_name=benchmark_name)

    @pytest.mark.description("Keep a normal hosted benchmark name unchanged in the derived URL.")
    def test_benchmark_name_preserves_supported_dns_label(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", None)

        assert create_benchmark_service_url("swebench") == "http://swebench.local:8001"
        assert FetchBenchmarkTasksRequest(benchmark_name="swebench").benchmark_name == "swebench"
        assert _start_benchmark_request().benchmark_name == "swebench"


@pytest.mark.description("Credential forwarding trust derives from the exact hosted-service origin.")
class TestBenchmarkServiceDestination:
    @pytest.mark.description("Only the exact hosted origin counts as the hosted benchmark service.")
    @pytest.mark.parametrize(
        ("service_url", "expected"),
        [
            (None, BenchmarkServiceDestination.HOSTED),
            ("https://swebench.benchmarks.vals.ai", BenchmarkServiceDestination.HOSTED),
            ("https://swebench.benchmarks.vals.ai:443/path", BenchmarkServiceDestination.HOSTED),
            ("http://swebench.benchmarks.vals.ai", BenchmarkServiceDestination.CUSTOM),
            ("https://other.benchmarks.vals.ai", BenchmarkServiceDestination.CUSTOM),
            ("https://swebench.benchmarks.vals.ai:8443", BenchmarkServiceDestination.CUSTOM),
            ("https://swebench.benchmarks.vals.ai:0", BenchmarkServiceDestination.CUSTOM),
        ],
    )
    def test_classifies_only_exact_hosted_origin(
        self,
        service_url: str | None,
        expected: BenchmarkServiceDestination,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", "benchmarks.vals.ai")

        assert classify_benchmark_service_destination("swebench", service_url) is expected

    @pytest.mark.description("The default HTTP port is normalized when comparing origins.")
    def test_normalizes_default_http_port(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", None)
        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_CLOUDMAP_NAMESPACE", "local")
        monkeypatch.setattr("tracker.config._CLOUDMAP_PORT", 80)

        assert (
            classify_benchmark_service_destination("swebench", "http://swebench.local")
            is BenchmarkServiceDestination.HOSTED
        )


@pytest.mark.description("Tenant-aware authorization for caller-supplied benchmark destinations.")
class TestCustomServiceDestinationPolicy:
    @pytest.mark.description("An external tenant cannot reach an internal destination.")
    @pytest.mark.parametrize(
        "service_url",
        [
            "https://vals.ai",
            "https://benchmarks-dev.vals.ai",
            "http://localhost:8001",
            "http://local:8001",
            "http://internal:8001",
            "http://service.local:8001",
            "http://service.internal:8001",
            "http://127.0.0.1:8001",
            "http://127。0。0。1:8001",
            "http://127．0．0．1:8001",
            "http://127｡0｡0｡1:8001",
            "http://localhost。:8001",
            "http://127.1:8001",
            "http://2130706433:8001",
            "http://0x7f000001:8001",
            "http://0177.0.0.1:8001",
            "http://10.0.0.1:8001",
            "http://100.64.0.1:8001",
            "http://169.254.1.1:8001",
            "http://224.0.0.1:8001",
            "http://0.0.0.0:8001",
            "http://[::1]:8001",
        ],
    )
    def test_external_tenant_rejects_internal_destination(self, service_url: str) -> None:
        with pytest.raises(ValueError, match="Custom benchmark destination is not allowed"):
            validate_custom_service_destination(
                service_url,
                org_name="external-tenant",
                auth_required=True,
            )

    @pytest.mark.description("An external tenant can reach a public destination.")
    @pytest.mark.parametrize(
        "service_url",
        [
            "http://team.example",
            "http://team。example",
            "https://evilvals.ai",
            "https://vals.ai.evil.com",
        ],
    )
    def test_external_tenant_allows_public_destination(self, service_url: str) -> None:
        validate_custom_service_destination(
            service_url,
            org_name="external-tenant",
            auth_required=True,
        )

    @pytest.mark.description("A trusted caller keeps access to internal destinations.")
    @pytest.mark.parametrize(
        ("org_name", "auth_required"),
        [("internal.example", True), ("partner-acme", True), ("default", False)],
        ids=["listed-tenant", "listed-prefix", "self-hosted"],
    )
    def test_trusted_caller_keeps_internal_destination_access(
        self,
        org_name: str,
        auth_required: bool,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "internal.example,partner-*")
        validate_custom_service_destination(
            "http://service.internal:8001",
            org_name=org_name,
            auth_required=auth_required,
        )


@pytest.mark.description("Custom benchmark service URL validation.")
class TestCustomServiceUrlValidation:
    @pytest.mark.description("Reject custom service URLs whose syntax can obscure routing or credentials.")
    @pytest.mark.parametrize(
        "service_url",
        [
            "ftp://service.example",
            "http://user:password@service.example",
            "http://service.example?target=other",
            "http://service.example#fragment",
            "http://service.example\\@other.example",
            "http://service.example/ bad",
            "http://serv\x00ice.example",
            "http://serv\x7fice.example",
            *_ASCII_CONTROL_URLS,
        ],
    )
    def test_custom_service_url_rejects_parser_and_credential_controls(
        self,
        service_url: str,
    ) -> None:
        with pytest.raises(ValidationError):
            FetchBenchmarkTasksRequest(benchmark_name="swebench", custom_benchmark_service=service_url)

        with pytest.raises(ValidationError):
            _start_benchmark_request(custom_benchmark_service=service_url)

        with pytest.raises(ValidationError):
            BenchmarkServiceEntry(name="swebench", url=service_url)

    @pytest.mark.description("Reject URL controls when constructing a client outside request-model validation.")
    @pytest.mark.parametrize("service_url", _ASCII_CONTROL_URLS)
    def test_client_factory_rejects_url_controls(self, service_url: str) -> None:
        with pytest.raises(ValueError, match="Invalid benchmark service URL"):
            create_benchmark_service_client(service_url)

    @pytest.mark.description("Preserve the documented custom/internal benchmark-service capability.")
    def test_custom_service_url_preserves_intentional_internal_http_service(
        self,
    ) -> None:
        request = FetchBenchmarkTasksRequest(
            benchmark_name="swebench",
            custom_benchmark_service="http://internal-swebench.example.com:8001/",
        )

        start_request = _start_benchmark_request(
            custom_benchmark_service="http://internal-swebench.example.com:8001/",
        )
        service_entry = BenchmarkServiceEntry(
            name="swebench",
            url="http://internal-swebench.example.com:8001/",
        )

        assert request.custom_benchmark_service == "http://internal-swebench.example.com:8001"
        assert start_request.custom_benchmark_service == "http://internal-swebench.example.com:8001"
        assert service_entry.url == "http://internal-swebench.example.com:8001"


@pytest.mark.description("Tenants that are not listed cannot reach internal destinations.")
@pytest.mark.parametrize("org_name", ["partneracme", "acme-partner-", "vals.ai"])
def test_unlisted_tenants_cannot_reach_internal_destinations(org_name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("tracker.config.AWS_SHARED_SECRET_TENANTS", "internal.example,partner-*")

    with pytest.raises(ValueError, match="Custom benchmark destination is not allowed"):
        validate_custom_service_destination("http://service.internal:8001", org_name=org_name, auth_required=True)


@pytest.mark.description("Run-scoped service clients tell the service which sandbox provider the run uses.")
class TestRunSandboxProviderHeader:
    @pytest.mark.description("The run's sandbox provider replaces the caller's header.")
    def test_run_provider_replaces_caller_header(self) -> None:
        client = create_benchmark_service_client(
            "https://service.example",
            {"x-vals-sandbox-provider": "daytona", "X-Other": "kept"},
            sandbox_provider="modal",
        )

        assert getattr(client, "_headers") == {"X-Other": "kept", "X-Vals-Sandbox-Provider": "modal"}

    @pytest.mark.description(
        "Both the start and execution service clients send the chosen provider in `X-Vals-Sandbox-Provider`."
    )
    def test_start_and_execution_clients_send_requested_provider(self) -> None:
        request = _start_benchmark_request(
            sandbox_provider="daytona",
            service_headers={"X-Vals-Sandbox-Provider": "other"},
        )
        request.use_settings(
            RunSettingsResponse(default_provider="modal", benchmark_services={}), {"daytona": "secret"}
        )
        execution_request = RunExecutionRequest.model_validate(request.model_dump(mode="python"))

        for client in (request.benchmark_service, execution_request.benchmark_service):
            assert getattr(client, "_headers")["X-Vals-Sandbox-Provider"] == "daytona"


@pytest.mark.description("DNS resolution and IP pinning reject private, metadata, and rebinding targets.")
class TestDnsResolutionAndPinning:
    @pytest.mark.description("Reject hostnames that resolve to private, loopback, metadata, or mapped addresses.")
    @pytest.mark.parametrize(
        "resolved_ips",
        [
            ("127.0.0.1",),
            ("10.0.0.5",),
            ("169.254.169.254",),
            ("::1",),
            ("::ffff:169.254.169.254",),
            ("93.184.216.34", "10.0.0.1"),
            (),
        ],
        ids=[
            "loopback-v4",
            "private-v4",
            "metadata-v4",
            "loopback-v6",
            "ipv4-mapped-metadata-v6",
            "mixed-public-and-private",
            "empty-resolution",
        ],
    )
    def test_validate_custom_service_destination_rejects_non_public_dns(
        self,
        resolved_ips: tuple[str, ...],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr("tracker.outbound_security._resolve_host_ips", lambda _host, _port: resolved_ips)

        with pytest.raises(ValueError, match="Custom benchmark destination is not allowed"):
            validate_custom_service_destination(
                "https://rebind.example.com:8443",
                org_name="external-tenant",
                auth_required=True,
            )

    @pytest.mark.description("Fail closed when DNS resolution raises an OS error.")
    def test_resolve_public_host_ips_fails_closed_on_dns_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _raise_gaierror(_host: str, _port: int) -> tuple[str, ...]:
            raise OSError("Name or service not known")

        monkeypatch.setattr("tracker.outbound_security._resolve_host_ips", _raise_gaierror)

        with pytest.raises(ValueError, match="Custom benchmark destination is not allowed"):
            resolve_public_host_ips("missing.example.com", 443)

    @pytest.mark.description("Connect directly to the validated public IP and reject rebinding to a private IP.")
    def test_public_ip_network_backend_pins_resolved_ip_and_blocks_rebinding(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        connected_hosts: list[tuple[str, int]] = []

        async def _fake_connect_tcp(
            _self: httpcore.AnyIOBackend,
            host: str,
            port: int,
            timeout: float | None = None,
            local_address: str | None = None,
            socket_options: object = None,
        ) -> object:
            _ = (timeout, local_address, socket_options)
            connected_hosts.append((host, port))
            return object()

        monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", _fake_connect_tcp)
        responses = iter([("93.184.216.34",), ("169.254.169.254",)])
        monkeypatch.setattr("tracker.outbound_security._resolve_host_ips", lambda _host, _port: next(responses))

        backend = PublicIPNetworkBackend(restrict_vals_hosts=True)
        asyncio.run(backend.connect_tcp("service.example.com", 443))
        assert connected_hosts == [("93.184.216.34", 443)]

        with pytest.raises(httpcore.ConnectError, match="Custom benchmark destination is not allowed"):
            asyncio.run(backend.connect_tcp("service.example.com", 443))

    @pytest.mark.description("Pinned benchmark service clients use PublicIPNetworkBackend for HTTP connections.")
    def test_create_benchmark_service_client_pins_http_transport_when_requested(self) -> None:
        client = create_benchmark_service_client("https://service.example.com", pin_public_ips=True)
        http_client = getattr(client, "_http_client")
        assert isinstance(http_client, httpx.AsyncClient)
        pool = getattr(getattr(http_client, "_transport"), "_pool")
        assert isinstance(pool, httpcore.AsyncConnectionPool)
        assert isinstance(getattr(pool, "_network_backend"), PublicIPNetworkBackend)

    @pytest.mark.description("Fall back to the next validated public IP when the first address is unreachable.")
    def test_public_ip_network_backend_falls_back_across_public_ips(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        attempted: list[str] = []

        async def _fake_connect_tcp(
            _self: httpcore.AnyIOBackend,
            host: str,
            port: int,
            timeout: float | None = None,
            local_address: str | None = None,
            socket_options: object = None,
        ) -> object:
            _ = (port, timeout, local_address, socket_options)
            attempted.append(host)
            if host == "93.184.216.34":
                raise httpcore.ConnectError("unreachable")
            return object()

        monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", _fake_connect_tcp)
        monkeypatch.setattr(
            "tracker.outbound_security._resolve_host_ips",
            lambda _host, _port: ("93.184.216.34", "93.184.216.35"),
        )

        backend = PublicIPNetworkBackend(restrict_vals_hosts=True)
        asyncio.run(backend.connect_tcp("service.example.com", 443))
        assert attempted == ["93.184.216.34", "93.184.216.35"]

    @pytest.mark.description("Pinned benchmark service clients pin WebSocket connections with proxy disabled.")
    def test_pinned_client_pins_websocket_connection_and_disables_proxy(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls: list[tuple[str, dict[str, object]]] = []

        async def _fake_ws_connect(uri: str, **kwargs: object) -> object:
            calls.append((uri, kwargs))
            return object()

        monkeypatch.setattr("tracker.clients.benchmark_service._NoRedirectConnect", _fake_ws_connect)
        monkeypatch.setattr("tracker.outbound_security._resolve_host_ips", lambda _host, _port: ("93.184.216.34",))

        client = create_benchmark_service_client("https://service.example.com", pin_public_ips=True)
        asyncio.run(getattr(client, "_connect_websocket")("evaluate", {"X-Test": "1"}))
        assert len(calls) == 1
        uri, kwargs = calls[0]
        assert uri == "wss://service.example.com/ws/evaluate"
        assert kwargs["host"] == "93.184.216.34"
        assert kwargs["server_hostname"] == "service.example.com"
        assert kwargs["proxy"] is None

    @pytest.mark.description("Hosted Cloud Map URLs on dev and prod are not pinned while custom URLs are pinned.")
    def test_start_benchmark_request_does_not_pin_hosted_cloudmap_namespace_but_pins_custom_url(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from tracker.types import RunExecutionRequest, StartBenchmarkRequest

        monkeypatch.setattr("tracker.config.AUTH_REQUIRED", True)
        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_BASE_URL", None)
        monkeypatch.setattr("tracker.config._BENCHMARK_SERVICE_CLOUDMAP_NAMESPACE", "local-prod")

        hosted = StartBenchmarkRequest.model_validate(
            {"benchmark_name": "swebench", "agent_name": "a", "contract": {"name": "a", "run_cmd": "echo ok"}}
        ).benchmark_service
        hosted_pool = getattr(getattr(getattr(hosted, "_http_client"), "_transport"), "_pool")
        assert not isinstance(getattr(hosted_pool, "_network_backend"), PublicIPNetworkBackend)

        custom = RunExecutionRequest.model_validate(
            {
                "benchmark_name": "swebench",
                "agent_name": "a",
                "contract": {"name": "a", "run_cmd": "echo ok"},
                "custom_benchmark_service": "https://custom.example.com",
            }
        ).benchmark_service
        custom_pool = getattr(getattr(getattr(custom, "_http_client"), "_transport"), "_pool")
        assert isinstance(custom_pool, httpcore.AsyncConnectionPool)
        assert isinstance(getattr(custom_pool, "_network_backend"), PublicIPNetworkBackend)

        trusted_custom = RunExecutionRequest.model_validate(
            {
                "benchmark_name": "swebench",
                "agent_name": "a",
                "contract": {"name": "a", "run_cmd": "echo ok"},
                "custom_benchmark_service": "http://service.internal:8001",
                "restrict_custom_destination": False,
            }
        ).benchmark_service
        trusted_pool = getattr(getattr(getattr(trusted_custom, "_http_client"), "_transport"), "_pool")
        assert not isinstance(getattr(trusted_pool, "_network_backend"), PublicIPNetworkBackend)
