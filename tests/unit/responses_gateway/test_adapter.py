import asyncio
import gzip
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from pydantic import ValidationError

from services.responses_gateway import adapter
from services.responses_gateway.adapter import ModelSpec, Settings, create_app
from services.responses_gateway.mock_upstream import PROBE_ARGUMENTS, PROBE_CALL_ID, create_mock_app

ROOT = "r" * 40
SPEC = ModelSpec(
    upstream="probe-upstream", context_window=200_000, max_tokens=32_000, reasoning=True, reasoning_effort="high"
)
UPSTREAM_KEY = "upstream-key"
TOOLS = [
    {"type": "function", "name": "echo", "parameters": {"type": "object", "properties": {"value": {"type": "string"}}}}
]


def _delegated_app(
    clock: "Clock", *, retry_initial_seconds: float = 1.0, retry_max_seconds: float = 60.0
) -> tuple[FastAPI, dict[str, Any]]:
    state: dict[str, Any] = {
        "mint": [],
        "revoke": [],
        "responses": [],
        "failure": None,
        "revoke_failure": False,
        "upstream_id": "child-id",
        "on_revoke": None,
    }

    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        if request.url.path.endswith("/service-auth"):
            state["mint"].append(body)
            state["allow_urls"] = body.get("allow_urls", False)
            assert request.headers["Authorization"] == f"Bearer {UPSTREAM_KEY}"
            if state["failure"] == "transport":
                raise httpx.ConnectError("private issuer error", request=request)
            if state["failure"] == "500":
                return httpx.Response(500, text="private issuer body")
            if state["failure"] == "invalid-json":
                return httpx.Response(200, text="private malformed body")
            payload = {"token": "child-token", "lease_id": state["upstream_id"], "expires_at": clock() + 60}
            if state["failure"] in {"malformed", "missing-expiry"}:
                payload.pop("token")
            if state["failure"] == "missing-expiry":
                payload.pop("expires_at")
            if state["failure"] == "expired":
                payload["expires_at"] = clock() - 1
            return httpx.Response(200, json=payload)
        if request.url.path.endswith("/revoke"):
            state["revoke"].append(body)
            assert request.headers["Authorization"] == f"Bearer {UPSTREAM_KEY}"
            if state["on_revoke"] is not None:
                await state["on_revoke"]()
            return httpx.Response(500 if state["revoke_failure"] else 200, json={"revoked": 1})
        state["responses"].append(body)
        assert request.headers["Authorization"] == "Bearer child-token"
        assert body["model"] == "probe-upstream"
        parts = [part for item in body.get("input", []) for part in item.get("content", [])]
        if not state["allow_urls"] and any(part.get("image_url", "").startswith("https://") for part in parts):
            return httpx.Response(400, json={"code": "url_inputs_not_allowed"})
        return httpx.Response(200, json={"ok": True})

    state["handler"] = handler
    return (
        create_app(
            Settings(
                upstream_url="https://upstream.test/v1",
                upstream_issuer_url="https://issuer.test/",
                upstream_api_key=UPSTREAM_KEY,
                root_api_key=ROOT,
                models={"openai/probe": {**SPEC.model_dump(), "gateway_model": "openai/canonical"}},
                max_ttl_seconds=100,
            ),
            transport=httpx.MockTransport(handler),
            clock=clock,
            retry_initial_seconds=retry_initial_seconds,
            retry_max_seconds=retry_max_seconds,
        ),
        state,
    )


@asynccontextmanager
async def _adapter_client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://adapter") as client,
    ):
        yield client


@pytest_asyncio.fixture(loop_scope="function")
async def delegated(clock: "Clock") -> AsyncIterator[tuple[httpx.AsyncClient, dict[str, Any]]]:
    app, state = _delegated_app(clock)
    async with _adapter_client(app) as client:
        yield client, state


@pytest_asyncio.fixture(loop_scope="function")
async def fast_delegated(clock: "Clock") -> AsyncIterator[tuple[httpx.AsyncClient, dict[str, Any]]]:
    app, state = _delegated_app(clock, retry_initial_seconds=0.01, retry_max_seconds=0.02)
    async with _adapter_client(app) as client:
        yield client, state


@pytest.mark.description("Delegation translates task scope, uses only the child credential, and clamps expiry.")
async def test_delegated_scope_and_expiry(delegated: Any, clock: "Clock") -> None:
    client, state = delegated
    lease = await _mint(client, egress=["example.com"], allow_provider_tools=True)
    assert state["mint"] == [
        {
            "run_id": "run-1",
            "task_id": "task-1",
            "attempt_id": "attempt-1",
            "allowed_models": ["openai/canonical"],
            "identity": {"email": "requester@example.com"},
            "egress": ["example.com"],
            "ttl_seconds": 100,
            "allowed_operations": ["passthrough"],
            "allow_provider_tools": True,
            "allow_urls": False,
        }
    ]
    assert lease["expires_at"] == clock() + 60
    assert (
        await client.post("/v1/responses", json={"model": "openai/probe"}, headers=_auth(lease["token"]))
    ).status_code == 200
    clock.now += 60
    assert (await client.post("/v1/responses", json={}, headers=_auth(lease["token"]))).status_code == 401


@pytest.mark.parametrize("egress", ["*", ["example.com"]])
@pytest.mark.description("Only unrestricted delegated grants let the provider fetch URL image inputs.")
async def test_delegated_url_inputs(delegated: Any, egress: str | list[str]) -> None:
    client, state = delegated
    lease = await _mint(client, egress=egress)
    content = [{"type": "input_image", "image_url": "https://example.com/a.png"}]
    body = {"model": "openai/probe", "input": [{"role": "user", "content": content}]}
    reply = await client.post("/v1/responses", json=body, headers=_auth(lease["token"]))
    assert reply.status_code == (200 if egress == "*" else 403)
    async with httpx.AsyncClient(transport=httpx.MockTransport(state["handler"])) as upstream:
        reply = await upstream.post(
            "https://upstream.test/v1/responses", json={**body, "model": "probe-upstream"}, headers=_auth("child-token")
        )
    assert reply.status_code == (200 if egress == "*" else 400)


@pytest.mark.parametrize("failure", ["500", "transport", "malformed", "expired", "invalid-json", "cleanup"])
@pytest.mark.description("An unusable issuer grant fails closed and revokes any returned child lease.")
async def test_delegated_mint_failure(delegated: Any, failure: str) -> None:
    client, state = delegated
    state["failure"] = "malformed" if failure == "cleanup" else failure
    state["revoke_failure"] = failure == "cleanup"
    response = await client.post(
        "/service-auth",
        headers=_auth(ROOT),
        json={
            "run_id": "r",
            "task_id": "t",
            "attempt_id": "a",
            "allowed_models": ["openai/probe"],
            "ttl_seconds": 30,
        },
    )
    assert response.status_code == 502
    assert response.json() == {"code": "upstream_error", "message": "Upstream delegation failed"}
    assert state["responses"] == []
    assert state["revoke"] == ([{"lease_id": "child-id"}] if failure in {"malformed", "expired", "cleanup"} else [])
    if failure == "cleanup":
        state["revoke_failure"] = False
        assert (await client.post("/service-auth/revoke", headers=_auth(ROOT), json={"run_id": "r"})).json() == {
            "revoked": 1
        }
        assert state["revoke"] == [{"lease_id": "child-id"}] * 2
    assert (await client.post("/service-auth/revoke", headers=_auth(ROOT), json={"run_id": "r"})).status_code == 404
    assert (await client.post("/v1/responses", json={}, headers=_auth(UPSTREAM_KEY))).status_code == 401


@pytest.mark.parametrize("by_run", [False, True])
@pytest.mark.parametrize("fail_first", [False, True])
@pytest.mark.description("Local revocation is immediate and failed child revocations remain retryable by either scope.")
async def test_delegated_revoke_retry(delegated: Any, by_run: bool, fail_first: bool) -> None:
    client, state = delegated
    lease = await _mint(client)
    target = {"run_id": "run-1"} if by_run else {"lease_id": lease["lease_id"]}
    if fail_first:
        state["revoke_failure"] = True
        assert (await client.post("/service-auth/revoke", headers=_auth(ROOT), json=target)).status_code == 502
        assert (await client.post("/v1/responses", json={}, headers=_auth(lease["token"]))).status_code == 401
    state["revoke_failure"] = False
    assert (await client.post("/service-auth/revoke", headers=_auth(ROOT), json=target)).json() == {"revoked": 1}
    assert (await client.post("/v1/responses", json={}, headers=_auth(lease["token"]))).status_code == 401
    assert state["revoke"] == [{"lease_id": "child-id"}] * (2 if fail_first else 1)
    assert (await client.post("/service-auth/revoke", headers=_auth(ROOT), json=target)).status_code == 404


@pytest.mark.description(
    "A revoked child grant retries with backoff until the issuer recovers without another request."
)
async def test_background_revoke_retry(
    fast_delegated: tuple[httpx.AsyncClient, dict[str, Any]], clock: "Clock"
) -> None:
    client, state = fast_delegated
    lease = await _mint(client, ttl_seconds=5)
    restored = asyncio.Event()
    attempts: list[float] = []

    async def on_revoke() -> None:
        attempts.append(time.monotonic())
        state["revoke_failure"] = len(attempts) < 4
        if not state["revoke_failure"]:
            restored.set()

    state["on_revoke"] = on_revoke
    assert (
        await client.post("/service-auth/revoke", headers=_auth(ROOT), json={"lease_id": lease["lease_id"]})
    ).status_code == 502
    assert (await client.post("/v1/responses", json={}, headers=_auth(lease["token"]))).status_code == 401

    clock.now += 5
    await asyncio.wait_for(restored.wait(), timeout=1)

    assert state["revoke"] == [{"lease_id": "child-id"}] * 4
    for before, after, delay in zip(attempts, attempts[1:], [0.01, 0.02, 0.02], strict=False):
        assert after - before >= delay


@pytest.mark.description("An older due revoke retries before an earlier grant whose rescheduled retry is also due.")
async def test_background_revoke_retries_oldest_due_first(
    delegated: tuple[httpx.AsyncClient, dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, state = delegated
    retry_clock = Clock()
    monkeypatch.setattr(adapter, "monotonic", retry_clock)
    upstream_ids = ("child-id", "middle-child", "last-child")
    finished = asyncio.Event()
    state["revoke_failure"] = True

    async def on_revoke() -> None:
        if len(state["revoke"]) <= len(upstream_ids):
            return
        latest = state["revoke"][-1]
        state["revoke_failure"] = latest["lease_id"] == "child-id" and state["revoke"].count(latest) == 2
        if latest["lease_id"] == "middle-child":
            retry_clock.now += 2
        if len(state["revoke"]) == 7:
            finished.set()

    state["on_revoke"] = on_revoke
    for upstream_id in upstream_ids:
        state["upstream_id"] = upstream_id
        lease = await _mint(client)
        assert (
            await client.post("/service-auth/revoke", headers=_auth(ROOT), json={"lease_id": lease["lease_id"]})
        ).status_code == 502

    retry_clock.now += 1
    await asyncio.wait_for(finished.wait(), timeout=1)

    assert state["revoke"] == [{"lease_id": upstream_id} for upstream_id in (*upstream_ids, *upstream_ids, "child-id")]


@pytest.mark.description("Failed mint cleanup retries automatically when the unusable grant has a lease ID.")
async def test_background_mint_cleanup_retry(fast_delegated: tuple[httpx.AsyncClient, dict[str, Any]]) -> None:
    client, state = fast_delegated
    state["failure"] = "missing-expiry"
    recovered = asyncio.Event()

    async def on_revoke() -> None:
        state["revoke_failure"] = len(state["revoke"]) == 1
        if not state["revoke_failure"]:
            recovered.set()

    state["on_revoke"] = on_revoke
    reply = await client.post("/service-auth", headers=_auth(ROOT), json=_mint_request())
    assert reply.status_code == 502
    assert state["revoke"] == [{"lease_id": "child-id"}]

    await asyncio.wait_for(recovered.wait(), timeout=1)

    assert state["revoke"] == [{"lease_id": "child-id"}] * 2


@pytest.mark.parametrize("lookup", [False, True])
@pytest.mark.description("An expired pending revoke is dropped without another upstream call.")
async def test_expired_pending_revoke(
    fast_delegated: tuple[httpx.AsyncClient, dict[str, Any]], clock: "Clock", lookup: bool
) -> None:
    client, state = fast_delegated
    target = {"lease_id": (await _mint(client))["lease_id"]}
    state["revoke_failure"] = True
    assert (await client.post("/service-auth/revoke", headers=_auth(ROOT), json=target)).status_code == 502

    clock.now += 60
    if lookup:
        assert (await client.post("/service-auth/revoke", headers=_auth(ROOT), json=target)).status_code == 404

    state["upstream_id"] = "next-child"
    next_lease = await _mint(client)
    recovered = asyncio.Event()

    async def on_revoke() -> None:
        if state["revoke"].count({"lease_id": "next-child"}) == 2:
            state["revoke_failure"] = False
            recovered.set()

    state["on_revoke"] = on_revoke
    assert (
        await client.post("/service-auth/revoke", headers=_auth(ROOT), json={"lease_id": next_lease["lease_id"]})
    ).status_code == 502
    await asyncio.wait_for(recovered.wait(), timeout=1)

    assert state["revoke"] == [{"lease_id": "child-id"}, {"lease_id": "next-child"}, {"lease_id": "next-child"}]
    assert (await client.post("/service-auth/revoke", headers=_auth(ROOT), json=target)).status_code == 404


@pytest.mark.description("Adapter shutdown cancels a pending retry without waiting for the issuer.")
async def test_shutdown_cancels_revoke_retry(clock: "Clock") -> None:
    app, state = _delegated_app(clock, retry_initial_seconds=0.01)
    retrying = asyncio.Event()
    cancelled = asyncio.Event()
    state["revoke_failure"] = True

    async def on_revoke() -> None:
        if len(state["revoke"]) == 1:
            return
        retrying.set()
        try:
            await asyncio.Future[None]()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    state["on_revoke"] = on_revoke
    async with asyncio.timeout(1), _adapter_client(app) as client:
        lease = await _mint(client)
        assert (
            await client.post("/service-auth/revoke", headers=_auth(ROOT), json={"lease_id": lease["lease_id"]})
        ).status_code == 502
        await retrying.wait()

    assert cancelled.is_set()


@pytest.mark.description("Delegation requires canonical model IDs and validates the optional issuer URL.")
def test_delegated_settings() -> None:
    env = {
        "RESPONSES_UPSTREAM_URL": "https://up.test",
        "RESPONSES_UPSTREAM_API_KEY": UPSTREAM_KEY,
        "GATEWAY_ROOT_API_KEY": ROOT,
        "GATEWAY_MODELS": json.dumps({"m": SPEC.model_dump()}),
        "RESPONSES_UPSTREAM_ISSUER_URL": "https://issuer.test/",
    }
    with pytest.raises(ValidationError):
        Settings.from_environment(env)
    env["GATEWAY_MODELS"] = json.dumps({"m": {**SPEC.model_dump(), "gateway_model": "openai/canonical"}})
    assert Settings.from_environment(env).upstream_issuer_url == "https://issuer.test"
    env["RESPONSES_UPSTREAM_ISSUER_URL"] = "file:///bad"
    with pytest.raises(ValidationError):
        Settings.from_environment(env)


@pytest.mark.description("An HTTP issuer is rejected before the adapter can send its bearer key.")
def test_delegated_settings_reject_http_issuer() -> None:
    with pytest.raises(ValidationError, match="Upstream issuer must be a credential-free HTTPS URL"):
        Settings(
            upstream_url="https://up.test",
            upstream_issuer_url="http://issuer.test",
            upstream_api_key=UPSTREAM_KEY,
            root_api_key=ROOT,
            models={"m": ModelSpec(**{**SPEC.model_dump(), "gateway_model": "openai/canonical"})},
        )


@pytest.mark.parametrize("issuer", [None, ""])
@pytest.mark.description("An unset or empty issuer uses the static upstream key without calling an issuer.")
async def test_empty_issuer_static(issuer: str | None) -> None:
    env = {
        "RESPONSES_UPSTREAM_URL": "https://up.test/v1",
        "RESPONSES_UPSTREAM_API_KEY": UPSTREAM_KEY,
        "GATEWAY_ROOT_API_KEY": ROOT,
        "GATEWAY_MODELS": json.dumps({"openai/probe": SPEC.model_dump()}),
    }
    if issuer is not None:
        env["RESPONSES_UPSTREAM_ISSUER_URL"] = issuer

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://up.test/v1/responses"
        assert request.headers["Authorization"] == f"Bearer {UPSTREAM_KEY}"
        return httpx.Response(200, json={"ok": True})

    app = create_app(Settings.from_environment(env), transport=httpx.MockTransport(handler))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://adapter") as client:
            lease = await _mint(client)
            reply = await client.post("/v1/responses", json={"model": "openai/probe"}, headers=_auth(lease["token"]))
            assert reply.json() == {"ok": True}


class Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def upstream() -> FastAPI:
    return create_mock_app(UPSTREAM_KEY, {"probe-upstream"})


@pytest.fixture
async def gateway(upstream: FastAPI, clock: Clock) -> AsyncIterator[httpx.AsyncClient]:
    settings = Settings(
        upstream_url="https://gateway.customer.test/v1",
        upstream_api_key=UPSTREAM_KEY,
        root_api_key=ROOT,
        models={"openai/probe": SPEC, "openai/other": SPEC},
        max_ttl_seconds=600,
    )
    app = create_app(settings, transport=httpx.ASGITransport(app=upstream), clock=clock)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://adapter") as client:
            yield client


def _mint_request(**overrides: object) -> dict[str, object]:
    return {
        "run_id": "run-1",
        "task_id": "task-1",
        "attempt_id": "attempt-1",
        "allowed_models": ["openai/probe"],
        "identity": {"email": "requester@example.com"},
        "egress": "*",
        "ttl_seconds": 300,
        **overrides,
    }


async def _mint(client: httpx.AsyncClient, **overrides: object) -> dict[str, Any]:
    response = await client.post(
        "/service-auth", json=_mint_request(**overrides), headers={"Authorization": f"Bearer {ROOT}"}
    )
    assert response.status_code == 200, response.text
    return response.json()


def _requests(app: FastAPI) -> list[dict[str, Any]]:
    return app.state.requests


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.description(
    "The registry lists approved models in the Vals gateway shape for the root key and a lease, and refuses anyone else."
)
async def test_registry_lists_configured_models(gateway: httpx.AsyncClient) -> None:
    lease = await _mint(gateway)
    for token in (ROOT, lease["token"]):
        response = await gateway.get("/registry", headers=_auth(token))
        assert response.status_code == 200
        models = response.json()["models"]
        assert set(models) == {"openai/probe", "openai/other"}
        assert models["openai/probe"]["provider_name"] == "openai"
        assert models["openai/probe"]["provider_endpoint"] == "openai/probe"
        assert models["openai/probe"]["default_parameters"] == {"reasoning_effort": "high"}
        assert models["openai/probe"]["properties"] == {
            "context_window": 200_000,
            "max_tokens": 32_000,
            "reasoning_model": True,
        }
    assert (await gateway.get("/registry", headers=_auth("wrong"))).status_code == 401


@pytest.mark.description(
    "A lease is minted only with the root key and only for registry models, and its TTL is capped."
)
async def test_mint_requires_root_and_registry_models(gateway: httpx.AsyncClient, clock: Clock) -> None:
    body = {"run_id": "r", "task_id": "t", "attempt_id": "a", "allowed_models": ["openai/probe"], "ttl_seconds": 60}
    assert (await gateway.post("/service-auth", json=body, headers=_auth("wrong"))).status_code == 401
    refused = await gateway.post(
        "/service-auth", json={**body, "allowed_models": ["openai/unlisted"]}, headers=_auth(ROOT)
    )
    assert refused.status_code == 403
    lease = await _mint(gateway, ttl_seconds=86_400)
    assert lease["expires_at"] == clock.now + 600


@pytest.mark.description(
    "A function tool round trip under restricted egress reaches the customer gateway with its own key and upstream model."
)
async def test_tool_call_round_trip(gateway: httpx.AsyncClient, upstream: FastAPI) -> None:
    token = (await _mint(gateway, egress=[]))["token"]
    first = await gateway.post(
        "/v1/responses", json={"model": "openai/probe", "input": "go", "tools": TOOLS}, headers=_auth(token)
    )
    assert first.status_code == 200
    call = first.json()["output"][0]
    assert (call["type"], call["call_id"], call["arguments"]) == ("function_call", PROBE_CALL_ID, PROBE_ARGUMENTS)
    follow_up = {
        "model": "openai/probe",
        "tools": TOOLS,
        "input": ["go", call, {"type": "function_call_output", "call_id": call["call_id"], "output": "pong"}],
    }
    second = await gateway.post("/passthrough/openai/v1/responses", json=follow_up, headers=_auth(token))
    assert second.json()["output"][0]["content"][0]["text"] == "tool said pong"
    assert [request["model"] for request in _requests(upstream)] == ["probe-upstream", "probe-upstream"]


@pytest.mark.description(
    "A streamed reply arrives as Responses API server-sent events that end with `response.completed`."
)
async def test_streaming_relays_events(gateway: httpx.AsyncClient) -> None:
    token = (await _mint(gateway))["token"]
    response = await gateway.post(
        "/v1/responses", json={"model": "openai/probe", "input": "hi", "stream": True}, headers=_auth(token)
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    events = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]
    assert [event["type"] for event in events][-1] == "response.completed"
    assert "".join(event["delta"] for event in events if event["type"] == "response.output_text.delta") == "pong"


@pytest.mark.description(
    "Requests with a bad lease, an unleased model or a model-only lease never reach the customer gateway."
)
async def test_policy_failures_stay_local(gateway: httpx.AsyncClient, upstream: FastAPI) -> None:
    lease = await _mint(gateway)
    grading = await _mint(gateway, allowed_operations=["query", "tokens_count"])
    cases = [
        ("wrong", "openai/probe", 401),
        (lease["token"], "openai/other", 403),
        (lease["token"], "probe-upstream", 403),
        (grading["token"], "openai/probe", 403),
    ]
    for token, model, status in cases:
        response = await gateway.post("/v1/responses", json={"model": model, "input": "x"}, headers=_auth(token))
        assert response.status_code == status
    assert _requests(upstream) == []


@pytest.mark.description(
    "A revoked lease and an expired lease are refused before their requests reach the customer gateway."
)
async def test_revoke_and_expiry(gateway: httpx.AsyncClient, upstream: FastAPI, clock: Clock) -> None:
    first = await _mint(gateway)
    second = await _mint(gateway, run_id="run-2", ttl_seconds=30)
    revoked = await gateway.post("/service-auth/revoke", json={"lease_id": first["lease_id"]}, headers=_auth(ROOT))
    assert revoked.json() == {"revoked": 1}
    assert (
        await gateway.post("/service-auth/revoke", json={"lease_id": first["lease_id"]}, headers=_auth(ROOT))
    ).status_code == 404
    request = {"model": "openai/probe", "input": "x"}
    assert (await gateway.post("/v1/responses", json=request, headers=_auth(first["token"]))).status_code == 401
    assert (await gateway.post("/v1/responses", json=request, headers=_auth(second["token"]))).status_code == 200
    clock.now += 31
    assert (await gateway.post("/v1/responses", json=request, headers=_auth(second["token"]))).status_code == 401
    assert len(_requests(upstream)) == 1


@pytest.mark.description("Revoking by run ID ends every lease of that run and needs the root key.")
async def test_revoke_run(gateway: httpx.AsyncClient) -> None:
    for task in ("a", "b"):
        await _mint(gateway, task_id=task)
    assert (
        await gateway.post("/service-auth/revoke", json={"run_id": "run-1"}, headers=_auth("wrong"))
    ).status_code == 401
    response = await gateway.post("/service-auth/revoke", json={"run_id": "run-1"}, headers=_auth(ROOT))
    assert response.json() == {"revoked": 2}


@pytest.mark.description("The mock customer gateway exposes only the Responses API and rejects a wrong key.")
async def test_mock_exposes_only_responses(upstream: FastAPI) -> None:
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=upstream), base_url="http://mock") as client:
        for path in ("/registry", "/service-auth", "/service-auth/revoke", "/openapi.json"):
            assert (
                await client.request("GET" if path in {"/registry", "/openapi.json"} else "POST", path)
            ).status_code in {404, 405}
        assert (
            await client.post("/v1/responses", json={"model": "probe-upstream"}, headers=_auth("wrong"))
        ).status_code == 401


@pytest.mark.description("A lease without provider tools gets 403 for hosted tools, and the upstream sees nothing.")
async def test_provider_tools_need_permission(gateway: httpx.AsyncClient, upstream: FastAPI) -> None:
    denied = await _mint(gateway)
    body = {"model": "openai/probe", "input": "search", "tools": [{"type": "web_search"}, *TOOLS]}
    response = await gateway.post("/v1/responses", json=body, headers=_auth(denied["token"]))
    assert response.status_code == 403
    assert "web_search" in response.json()["message"]
    choice = {"model": "openai/probe", "input": "search", "tool_choice": {"type": "file_search"}}
    assert (await gateway.post("/v1/responses", json=choice, headers=_auth(denied["token"]))).status_code == 403
    hosted = {"type": "allowed_tools", "mode": "auto", "tools": [{"type": "web_search"}]}
    choice = {"model": "openai/probe", "input": "search", "tool_choice": hosted}
    assert (await gateway.post("/v1/responses", json=choice, headers=_auth(denied["token"]))).status_code == 403
    assert _requests(upstream) == []
    functions = {"type": "allowed_tools", "mode": "auto", "tools": [{"type": "function", "name": "echo"}]}
    choice = {"model": "openai/probe", "input": "hi", "tools": TOOLS, "tool_choice": functions}
    assert (await gateway.post("/v1/responses", json=choice, headers=_auth(denied["token"]))).status_code == 200
    allowed = await _mint(gateway, egress="*", allow_provider_tools=True)
    response = await gateway.post("/v1/responses", json=body, headers=_auth(allowed["token"]))
    assert response.status_code == 200
    assert len(_requests(upstream)) == 2
    assert _requests(upstream)[-1]["tools"] == body["tools"]


@pytest.mark.description("Lease minting returns 422 for an invalid egress policy.")
async def test_mint_rejects_invalid_egress(gateway: httpx.AsyncClient) -> None:
    body = {
        "run_id": "r",
        "task_id": "t",
        "attempt_id": "a",
        "allowed_models": ["openai/probe"],
        "ttl_seconds": 60,
        "egress": "allowlist",
    }

    response = await gateway.post("/service-auth", json=body, headers=_auth(ROOT))

    assert response.status_code == 422
    assert all(error["loc"][:2] == ["body", "egress"] for error in response.json()["detail"])


@pytest.mark.description(
    "Both Responses routes reject remote inputs under restricted egress and forward them under unrestricted egress."
)
@pytest.mark.parametrize(("field", "part_type"), [("image_url", "input_image"), ("file_url", "input_file")])
@pytest.mark.parametrize("route", ["/v1/responses", "/passthrough/openai/v1/responses"])
@pytest.mark.parametrize("egress", [[], ["files.example.test"], "*"])
async def test_egress_policy_controls_remote_input(
    gateway: httpx.AsyncClient, upstream: FastAPI, field: str, part_type: str, route: str, egress: object
) -> None:
    token = (await _mint(gateway, egress=egress))["token"]
    body = {
        "model": "openai/probe",
        "input": [{"role": "user", "content": [{"type": part_type, field: "https://files.example.test/input"}]}],
    }

    response = await gateway.post(route, json=body, headers=_auth(token))

    if egress == "*":
        assert response.status_code == 200
        assert _requests(upstream)[0]["input"] == body["input"]
    else:
        assert response.status_code == 403
        assert response.json() == {"code": "forbidden", "message": "Remote input URLs are not allowed for this lease"}
        assert _requests(upstream) == []


@pytest.mark.description("Restricted egress forwards inline image data without fetching a remote URL.")
async def test_restricted_egress_accepts_inline_image(gateway: httpx.AsyncClient, upstream: FastAPI) -> None:
    token = (await _mint(gateway, egress=[]))["token"]
    body = {"model": "openai/probe", "input": [{"type": "input_image", "image_url": "data:image/png;base64,AA=="}]}

    response = await gateway.post("/v1/responses", json=body, headers=_auth(token))

    assert response.status_code == 200
    assert _requests(upstream)[0]["input"] == body["input"]


@pytest.mark.description("A host allowlist blocks hosted tools even when the lease permits provider tools.")
async def test_restricted_egress_blocks_hosted_tools(gateway: httpx.AsyncClient, upstream: FastAPI) -> None:
    token = (await _mint(gateway, egress=["files.example.test"], allow_provider_tools=True))["token"]
    body = {"model": "openai/probe", "input": "search", "tools": [{"type": "web_search"}]}

    response = await gateway.post("/v1/responses", json=body, headers=_auth(token))

    assert response.status_code == 403
    assert response.json()["code"] == "forbidden"
    assert "web_search" in response.json()["message"]
    assert _requests(upstream) == []


@pytest.mark.description("A gzip-compressed upstream stream reaches the client as plain event-stream text.")
async def test_compressed_stream_is_decoded() -> None:
    events = b'data: {"type":"response.completed"}\n\n'

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=gzip.compress(events),
            headers={"Content-Type": "text/event-stream", "Content-Encoding": "gzip"},
        )

    settings = Settings(
        upstream_url="https://gateway.customer.test/v1",
        upstream_api_key=UPSTREAM_KEY,
        root_api_key=ROOT,
        models={"openai/probe": SPEC},
    )
    app = create_app(settings, transport=httpx.MockTransport(handler))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://adapter") as client:
            lease = await _mint(client)
            body = {"model": "openai/probe", "input": "hi", "stream": True}
            response = await client.post("/v1/responses", json=body, headers=_auth(lease["token"]))
    assert response.status_code == 200
    assert response.content == events


class Fragments(httpx.AsyncByteStream):
    def __init__(self, content: bytes) -> None:
        self.content = content

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for index in range(0, len(self.content), 7):
            yield self.content[index : index + 7]


@pytest.mark.description(
    "The root sees measured token totals by alias, and repeated results do not count twice across JSON and SSE."
)
@pytest.mark.parametrize("line_break", [b"\r\n", b"\r"])
async def test_usage_counts_stream_and_json_without_changing_the_response(clock: Clock, line_break: bytes) -> None:
    first = {"id": "first", "usage": {"input_tokens": 17, "output_tokens": 3}, "output": "never export"}
    second = {**first, "id": "second", "usage": {"input_tokens": 0, "output_tokens": 8}}
    raw = json.dumps(first).encode()
    events = (
        b'event: response.output_text.delta\r\ndata: {"type":"response.output_text.delta"}\r\n\r\n'
        + b'data: {"type":"response.completed",\r\ndata: "response": '
        + json.dumps(second).encode()
        + b"}\r\n\r\n"
    ).replace(b"\r\n", line_break)
    stream = events + events if line_break == b"\r\n" else events

    def handler(request: httpx.Request) -> httpx.Response:
        if json.loads(request.content).get("stream"):
            return httpx.Response(200, stream=Fragments(stream), headers={"Content-Type": "text/event-stream"})
        return httpx.Response(200, content=raw, headers={"Content-Type": "application/json"})

    app = create_app(
        Settings(
            upstream_url="https://gateway.customer.test/v1",
            upstream_api_key=UPSTREAM_KEY,
            root_api_key=ROOT,
            models={"openai/probe": SPEC},
        ),
        transport=httpx.MockTransport(handler),
        clock=clock,
    )
    clock.now = 90_000
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://adapter") as client:
            token = (await _mint(client))["token"]
            for streamed, expected in [(False, raw), (True, stream), (False, raw), (True, stream)]:
                reply = await client.post(
                    "/v1/responses", json={"model": "openai/probe", "stream": streamed}, headers=_auth(token)
                )
                assert reply.content == expected
            assert (await client.get("/internal/usage?day=1970-01-02", headers=_auth(token))).status_code == 401
            clock.now = 180_000
            report = await client.get("/internal/usage?day=1970-01-02", headers=_auth(ROOT))
    assert report.json() == {
        "source": "responses_adapter",
        "complete": True,
        "by_model": [{"model_alias": "openai/probe", "request_count": 2, "input_tokens": 17, "output_tokens": 11}],
    }


@pytest.mark.description("Missing or invalid terminal usage leaves the day's token totals incomplete rather than zero.")
async def test_missing_usage_is_not_a_zero_count(clock: Clock) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if json.loads(request.content).get("stream"):
            return httpx.Response(200, content=b'data: {"type":"response.completed","response":{}}\n\n')
        return httpx.Response(200, json={"usage": {"input_tokens": False, "output_tokens": 9}})

    app = create_app(
        Settings(
            upstream_url="https://gateway.customer.test/v1",
            upstream_api_key=UPSTREAM_KEY,
            root_api_key=ROOT,
            models={"openai/probe": SPEC},
        ),
        transport=httpx.MockTransport(handler),
        clock=clock,
    )
    clock.now = 90_000
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://adapter") as client:
            token = (await _mint(client))["token"]
            for streamed in (True, False):
                reply = await client.post(
                    "/v1/responses", json={"model": "openai/probe", "stream": streamed}, headers=_auth(token)
                )
                assert reply.status_code == 200
            clock.now = 180_000
            report = await client.get("/internal/usage?day=1970-01-02", headers=_auth(ROOT))
    assert report.json() == {"source": "responses_adapter", "complete": False, "by_model": []}


@pytest.mark.description("An interrupted successful JSON response makes the day's usage incomplete.")
async def test_interrupted_json_response_marks_usage_incomplete(clock: Clock) -> None:
    class InterruptedBody(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b'{"usage":'
            raise httpx.ReadError("Connection dropped")

    app = create_app(
        Settings(
            upstream_url="https://gateway.customer.test/v1",
            upstream_api_key=UPSTREAM_KEY,
            root_api_key=ROOT,
            models={"openai/probe": SPEC},
        ),
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=InterruptedBody())),
        clock=clock,
    )
    clock.now = 90_000
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://adapter") as client:
            token = (await _mint(client))["token"]
            with pytest.raises(httpx.ReadError, match="Connection dropped"):
                await client.post("/v1/responses", json={"model": "openai/probe"}, headers=_auth(token))
            clock.now = 180_000
            report = await client.get("/internal/usage?day=1970-01-02", headers=_auth(ROOT))
    assert report.json() == {"source": "responses_adapter", "complete": False, "by_model": []}


@pytest.mark.description("The mock calls `bash` with `printf ping` when offered, and `read` gets a path.")
async def test_mock_picks_runnable_tool_arguments() -> None:
    mock = create_mock_app(UPSTREAM_KEY, {"probe-upstream"})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=mock), base_url="http://mock") as client:
        for names, name, arguments in (
            (["read", "bash"], "bash", {"command": "printf ping"}),
            (["read"], "read", {"path": "/etc/hostname"}),
        ):
            tools = [{"type": "function", "name": tool, "parameters": {"type": "object"}} for tool in names]
            body = {"model": "probe-upstream", "input": "go", "tools": tools, "stream": True}
            response = await client.post("/v1/responses", json=body, headers=_auth(UPSTREAM_KEY))
            events = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]
            done = next(event for event in events if event["type"] == "response.function_call_arguments.done")
            assert json.loads(done["arguments"]) == arguments
            assert events[-1]["response"]["output"][0]["name"] == name
