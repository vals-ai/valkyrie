import gzip
import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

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


async def _mint(client: httpx.AsyncClient, **overrides: object) -> dict[str, Any]:
    body = {
        "run_id": "run-1",
        "task_id": "task-1",
        "attempt_id": "attempt-1",
        "allowed_models": ["openai/probe"],
        "identity": {"email": "requester@example.com"},
        "egress": "*",
        "ttl_seconds": 300,
        **overrides,
    }
    response = await client.post("/service-auth", json=body, headers={"Authorization": f"Bearer {ROOT}"})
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
