from contextlib import asynccontextmanager
import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock

from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
import httpx
import pytest
from starlette.requests import ClientDisconnect

import main as tracker_main
import tracker.outbound_security as outbound_security
from tracker.api.benchmark_services import _ping_service
from tracker.api.costs import _parse_window_bound
from tracker.api.remote_grader import _worker_service
from tracker.aws.secrets import SecretsManagerStore
from tracker.exceptions import BundlerError, InvalidSandboxConfigurationError, SecretConfigurationError
from tracker.middleware import RequestInputValidationMiddleware
from tracker.middleware.request_input import MAX_JSON_DEPTH


def _build_middleware_app() -> FastAPI:
    mini_app = FastAPI()
    mini_app.add_middleware(RequestInputValidationMiddleware)

    @mini_app.get("/items/{item_id}")
    async def read_item(item_id: str, q: str = "") -> dict[str, str]:
        return {"item_id": item_id, "q": q}

    @mini_app.post("/items")
    async def create_item(payload: dict[str, Any]) -> dict[str, Any]:
        return payload

    @mini_app.put("/blobs")
    async def upload_blob(request: Request) -> dict[str, int]:
        return {"size": len(await request.body())}

    @mini_app.put("/agents/{agent_name}")
    async def upload_agent(agent_name: str, request: Request) -> dict[str, int]:
        return {"size": len(await request.body())}

    return mini_app


@pytest.mark.description("Middleware rejects NUL bytes in request paths and query strings with HTTP 400.")
@pytest.mark.parametrize(
    "url",
    [
        "/items/bad%00id",
        "/items/good?q=bad%00value",
    ],
)
def test_middleware_rejects_nul_in_path_and_query(url: str) -> None:
    response = TestClient(_build_middleware_app()).get(url)

    assert response.status_code == 400
    assert "NUL" in response.json()["detail"]


@pytest.mark.description("Middleware rejects NUL bytes and lone UTF-16 surrogates inside JSON request bodies.")
@pytest.mark.parametrize(
    ("raw_body", "expected_fragment"),
    [
        (b'{"nested": ["ok", "bad\\u0000value"]}', "NUL"),
        (b'{"bad\\u0000key": "ok"}', "NUL"),
        (b'{"text": "\\ud800"}', "surrogate"),
    ],
)
def test_middleware_rejects_nul_and_surrogates_in_json(raw_body: bytes, expected_fragment: str) -> None:
    response = TestClient(_build_middleware_app()).post(
        "/items",
        content=raw_body,
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 400
    assert expected_fragment in response.json()["detail"]


@pytest.mark.description("Middleware skips JSON body buffering on streaming upload routes.")
def test_middleware_skips_body_buffering_for_streaming_uploads() -> None:
    response = TestClient(_build_middleware_app()).put(
        "/agents/demo",
        content=b'{"raw": "\\u0000"}',
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 200
    assert response.json() == {"size": 17}


@pytest.mark.description("Middleware allows literal escaped backslash-u0000 text and binary payloads with NUL bytes.")
def test_middleware_allows_escaped_text_and_binary_uploads() -> None:
    client = TestClient(_build_middleware_app())

    json_response = client.post(
        "/items",
        content=b'{"text": "\\\\u0000"}',
        headers={"Content-Type": "application/json"},
    )
    assert json_response.status_code == 200
    assert json_response.json() == {"text": "\\u0000"}

    binary_response = client.put(
        "/blobs",
        content=b"\x00\x01\x02",
        headers={"Content-Type": "application/octet-stream"},
    )
    assert binary_response.status_code == 200
    assert binary_response.json() == {"size": 3}


@pytest.mark.description("Validation error handler serializes non-finite floats and lone surrogates as HTTP 422.")
@pytest.mark.parametrize(
    "bad_input",
    [float("-inf"), float("nan"), "\ud800", {"nested": [float("inf"), ("\ud800",)]}],
)
async def test_request_validation_handler_sanitizes_unencodable_inputs(bad_input: Any) -> None:
    request = MagicMock()
    request.url.path = "/v1/benchmarks/demo/datasets"
    response = await tracker_main.request_validation_error_handler(
        request,
        RequestValidationError(
            [{"loc": ("body", "value"), "msg": "Input should be valid", "type": "value_error", "input": bad_input}]
        ),
    )

    assert response.status_code == 422
    assert len(json.loads(response.body)["detail"]) == 1


@pytest.mark.description("Validation error handler truncates deeply nested inputs instead of raising recursion errors.")
@pytest.mark.parametrize("container", ["dict", "list", "tuple"])
async def test_request_validation_handler_caps_deeply_nested_inputs(container: str) -> None:
    nested: Any = "leaf"
    for _ in range(1200):
        if container == "dict":
            nested = {"a": nested}
        elif container == "list":
            nested = [nested]
        else:
            nested = (nested,)
    request = MagicMock()
    request.url.path = "/v1/benchmarks/demo/datasets/test/versions"
    response = await tracker_main.request_validation_error_handler(
        request,
        RequestValidationError(
            [{"loc": ("body", "tasks"), "msg": "Input should be valid", "type": "value_error", "input": nested}]
        ),
    )

    assert response.status_code == 422
    assert "<max depth exceeded>" in response.body.decode("utf-8")


@pytest.mark.description(
    "Middleware rejects overly nested JSON bodies with HTTP 400 and allows valid depth or bracket strings."
)
@pytest.mark.parametrize(
    ("raw_body", "expected_status"),
    [
        ((b'{"a":' * (MAX_JSON_DEPTH + 1)) + b"1" + (b"}" * (MAX_JSON_DEPTH + 1)), 400),
        ((b"[" * 1200) + b'"\\u0000"' + (b"]" * 1200), 400),
        ((b'{"a":' * MAX_JSON_DEPTH) + b"1" + (b"}" * MAX_JSON_DEPTH), 200),
        (b'{"template": "\\"' + (b"{" * (MAX_JSON_DEPTH + 50)) + b'\\""}', 200),
    ],
)
def test_middleware_enforces_json_nesting_depth(raw_body: bytes, expected_status: int) -> None:
    response = TestClient(_build_middleware_app()).post(
        "/items",
        content=raw_body,
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == expected_status
    if expected_status == 400:
        assert "maximum depth" in response.json()["detail"]


@pytest.mark.description("Sandbox configuration and bundler handlers return HTTP 400 without reporting to Sentry.")
async def test_client_config_exception_handlers_return_400(monkeypatch: pytest.MonkeyPatch) -> None:
    capture = Mock()
    monkeypatch.setattr("sentry_sdk.capture_exception", capture)

    sandbox_response = await tracker_main.invalid_sandbox_configuration_handler(
        MagicMock(),
        InvalidSandboxConfigurationError("Expected sandbox provider secret to be a JSON object"),
    )
    assert sandbox_response.status_code == 400
    assert json.loads(sandbox_response.body) == {"detail": "Expected sandbox provider secret to be a JSON object"}

    bundler_response = await tracker_main.bundler_error_handler(
        MagicMock(),
        BundlerError("Failed to load contract: 'model' is required"),
    )
    assert bundler_response.status_code == 400
    assert json.loads(bundler_response.body) == {"detail": "Failed to load contract: 'model' is required"}

    disconnect_response = await tracker_main.client_disconnect_handler(MagicMock(), ClientDisconnect())
    assert disconnect_response.status_code == 499
    capture.assert_not_called()


@pytest.mark.description("Non-ASCII remote grader worker keys return HTTP 401 instead of raising a type error.")
def test_remote_grader_worker_key_rejects_non_ascii(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VCB_REMOTE_GRADER_WORKER_API_KEY", "expected-secret")
    request = MagicMock()
    request.headers = {"X-Remote-Grader-Worker-Key": "secret-\u00e9"}

    with pytest.raises(HTTPException) as exc_info:
        _worker_service(request)

    assert exc_info.value.status_code == 401


@pytest.mark.description("Benchmark service URL validation rejects malformed IPv4 and invalid IDNA hostnames.")
@pytest.mark.parametrize(
    "bad_url",
    [
        "http://0127.0.0.1",
        "http://..example.com",
        f"http://{'a' * 64}.example.com",
        "http://xn--invalid-.example.com",
    ],
)
def test_service_url_syntax_rejects_malformed_hosts(bad_url: str) -> None:
    with pytest.raises(ValueError, match="Invalid benchmark service URL"):
        outbound_security.validate_service_url_syntax(bad_url)


@pytest.mark.description("Host resolution converts IDNA unicode errors into destination resolution errors.")
def test_resolve_public_host_ips_converts_unicode_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def _raise_unicode_error(_host: str, _port: int) -> tuple[str, ...]:
        raise UnicodeError("label empty or too long")

    monkeypatch.setattr(outbound_security, "_resolve_host_ips", _raise_unicode_error)

    with pytest.raises(outbound_security.DestinationResolutionError):
        outbound_security.resolve_public_host_ips("example.com", 443)


@pytest.mark.description("Benchmark service health ping reports invalid URLs and unicode errors as unhealthy.")
@pytest.mark.parametrize("error", [httpx.InvalidURL("Invalid IPv4 address"), UnicodeError("label empty or too long")])
async def test_ping_service_handles_invalid_url_and_unicode_error(error: Exception) -> None:
    client = MagicMock(spec=httpx.AsyncClient)
    client.get = AsyncMock(side_effect=error)

    health = await _ping_service(client, "custom", "http://example.com")

    assert health.healthy is False
    assert health.error == "Benchmark service request failed"


@pytest.mark.description("Cost window bound parsing rejects datetimes that overflow when converted to UTC.")
@pytest.mark.parametrize(
    "raw_bound",
    [
        "0001-01-01T00:00:00+05:00",
        "9999-12-31T23:59:59-05:00",
    ],
)
def test_costs_window_bound_rejects_utc_overflow(raw_bound: str) -> None:
    with pytest.raises(ValueError, match="out of range"):
        _parse_window_bound(raw_bound)


@pytest.mark.description("Cost window bound parsing preserves non-UTC timezone offsets on valid datetimes.")
def test_costs_window_bound_preserves_timezone_offset() -> None:
    parsed = _parse_window_bound("2026-10-30T21:00:00+02:00")

    assert parsed.isoformat() == "2026-10-30T21:00:00+02:00"


@pytest.fixture
def mock_secret_store() -> None:
    return None


@pytest.mark.description("Secrets Manager `ValidationException` maps to `SecretConfigurationError`.")
async def test_secrets_manager_validation_exception_is_configuration_error() -> None:
    aws_client = MagicMock()
    aws_client.get_secret_value = AsyncMock(
        side_effect=ClientError(
            {"Error": {"Code": "ValidationException", "Message": "Invalid name"}},
            "GetSecretValue",
        )
    )

    @asynccontextmanager
    async def _client_cm():
        yield aws_client

    provider = MagicMock()
    provider.region = "us-east-1"
    provider.secretsmanager_async_client = _client_cm

    with pytest.raises(SecretConfigurationError, match="is not valid"):
        await SecretsManagerStore(provider).get("..%2F..%2Fbad")


@pytest.mark.description("Malformed agent contract zips from S3 return HTTP 400 instead of HTTP 500.")
async def test_resolve_contract_from_s3_returns_400_on_bundler_error() -> None:
    object_store = MagicMock()
    object_store.get_bytes = AsyncMock(return_value=b"not-a-zip")
    request = tracker_main.StartBenchmarkRequest(
        benchmark_name="swebench",
        contract=tracker_main.AgentContractRequest(name="broken-agent"),
    )

    with pytest.raises(HTTPException) as exc_info:
        await tracker_main._resolve_contract_from_s3(request, object_store)

    assert exc_info.value.status_code == 400
    assert "Failed to load contract from zip" in str(exc_info.value.detail)
