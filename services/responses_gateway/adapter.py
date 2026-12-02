import hashlib
import hmac
import json
import os
import secrets
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Literal, cast

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

RESPONSES_PATHS = ("/v1/responses", "/passthrough/openai/v1/responses")
RESPONSES_OPERATION = "passthrough"
FUNCTION_TOOL_TYPES = frozenset({"function", "custom"})


class ModelSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    upstream: str = Field(min_length=1)
    context_window: int = Field(gt=0)
    max_tokens: int | None = Field(default=None, gt=0)
    reasoning: bool = False
    images: bool = False
    reasoning_effort: str | None = None
    costs_per_million_token: dict[str, float] | None = None


class Settings(BaseModel):
    model_config = ConfigDict(frozen=True)

    upstream_url: str
    upstream_api_key: str = Field(repr=False, min_length=1)
    root_api_key: str = Field(repr=False, min_length=32)
    models: dict[str, ModelSpec] = Field(min_length=1)
    max_ttl_seconds: int = Field(default=86_400, gt=0)
    upstream_timeout_seconds: float = Field(default=600, gt=0)

    @field_validator("upstream_url")
    @classmethod
    def _https_upstream(cls, value: str) -> str:
        if not value.startswith(("https://", "http://")):
            raise ValueError("RESPONSES_UPSTREAM_URL must be an http or https URL")
        return value.rstrip("/")

    @classmethod
    def from_environment(cls, environ: Mapping[str, str]) -> "Settings":
        return cls(
            upstream_url=environ["RESPONSES_UPSTREAM_URL"],
            upstream_api_key=environ["RESPONSES_UPSTREAM_API_KEY"],
            root_api_key=environ["GATEWAY_ROOT_API_KEY"],
            models=json.loads(environ["GATEWAY_MODELS"]),
            max_ttl_seconds=int(environ.get("GATEWAY_MAX_TTL_SECONDS", "86400")),
            upstream_timeout_seconds=float(environ.get("RESPONSES_UPSTREAM_TIMEOUT_SECONDS", "600")),
        )


class MintRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    allowed_models: list[str] = Field(min_length=1)
    allowed_embedding_models: list[str] = Field(default_factory=list, max_length=0)
    allowed_operations: list[str] | None = None
    allow_provider_tools: bool = False
    identity: dict[str, str] | None = None
    egress: Literal["*"] | list[str] = "*"
    ttl_seconds: int = Field(gt=0)


class RevokeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lease_id: str | None = None
    run_id: str | None = None


@dataclass(frozen=True)
class Lease:
    lease_id: str
    token_sha256: str
    run_id: str
    allowed_models: frozenset[str]
    may_call_responses: bool
    allow_provider_tools: bool
    egress: Literal["*"] | list[str]
    expires_at: float


class LeaseStore:
    def __init__(self, clock: Callable[[], float]) -> None:
        self._clock = clock
        self._by_token: dict[str, Lease] = {}

    def mint(self, request: MintRequest, ttl_seconds: int) -> tuple[str, Lease]:
        token = secrets.token_urlsafe(32)
        lease = Lease(
            lease_id=secrets.token_hex(16),
            token_sha256=_digest(token),
            run_id=request.run_id,
            allowed_models=frozenset(request.allowed_models),
            may_call_responses=request.allowed_operations is None or RESPONSES_OPERATION in request.allowed_operations,
            allow_provider_tools=request.allow_provider_tools,
            egress=request.egress,
            expires_at=self._clock() + ttl_seconds,
        )
        self._by_token[lease.token_sha256] = lease
        return token, lease

    def active(self, token: str) -> Lease | None:
        now = self._clock()
        self._by_token = {key: lease for key, lease in self._by_token.items() if lease.expires_at > now}
        return self._by_token.get(_digest(token))

    def revoke(self, request: RevokeRequest) -> int:
        doomed = [
            key
            for key, lease in self._by_token.items()
            if lease.lease_id == request.lease_id or lease.run_id == request.run_id
        ]
        for key in doomed:
            del self._by_token[key]
        return len(doomed)


def _tool_entries(value: object) -> list[dict[str, object]]:
    items = cast(list[object], value) if isinstance(value, list) else [value]
    return [cast(dict[str, object], item) for item in items if isinstance(item, dict)]


def _provider_tools(body: dict[str, Any]) -> list[str]:
    entries = _tool_entries(body.get("tools") or [])
    for choice in _tool_entries(body.get("tool_choice")):
        entries.extend(_tool_entries(choice.get("tools") or []) if choice.get("type") == "allowed_tools" else [choice])
    return sorted({str(entry.get("type")) for entry in entries if entry.get("type") not in FUNCTION_TOOL_TYPES})


def _has_remote_input(value: object) -> bool:
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, list):
            pending.extend(cast(list[object], item))
        elif isinstance(item, dict):
            fields = cast(dict[str, object], item)
            for key in ("image_url", "file_url"):
                url = fields.get(key)
                if isinstance(url, str) and not url.startswith("data:"):
                    return True
            pending.extend(fields.values())
    return False


def _digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _bearer(request: Request) -> str | None:
    authorization = request.headers.get("Authorization", "")
    return authorization[7:] if authorization.startswith("Bearer ") else None


def _error(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"code": code, "message": message})


def create_app(
    settings: Settings,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    clock: Callable[[], float] = time.time,
) -> FastAPI:
    leases = LeaseStore(clock)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        async with httpx.AsyncClient(transport=transport, timeout=settings.upstream_timeout_seconds) as client:
            app.state.upstream = client
            yield

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    def is_root(request: Request) -> bool:
        presented = _bearer(request)
        return presented is not None and hmac.compare_digest(presented, settings.root_api_key)

    def lease_for(request: Request) -> Lease | None:
        presented = _bearer(request)
        return None if presented is None else leases.active(presented)

    async def live() -> dict[str, str]:
        return {"status": "ok"}

    async def registry(request: Request) -> Response:
        if not is_root(request) and lease_for(request) is None:
            return _error(401, "unauthorized", "Missing or invalid credential")
        return JSONResponse(
            {
                "models": {
                    key: {
                        "label": key,
                        "provider_name": "openai",
                        "provider_endpoint": key,
                        "default_parameters": {}
                        if spec.reasoning_effort is None
                        else {"reasoning_effort": spec.reasoning_effort},
                        "properties": {
                            "context_window": spec.context_window,
                            "max_tokens": spec.max_tokens,
                            "reasoning_model": spec.reasoning,
                        },
                        "supports": {"tools": True, "images": spec.images},
                        "costs_per_million_token": spec.costs_per_million_token,
                    }
                    for key, spec in settings.models.items()
                }
            }
        )

    async def mint(request: Request, body: MintRequest) -> Response:
        if not is_root(request):
            return _error(401, "unauthorized", "Missing or invalid root key")
        unknown = sorted(set(body.allowed_models) - settings.models.keys())
        if unknown:
            return _error(403, "forbidden", f"Models are not approved: {', '.join(unknown)}")
        ttl_seconds = min(body.ttl_seconds, settings.max_ttl_seconds)
        token, lease = leases.mint(body, ttl_seconds)
        return JSONResponse({"token": token, "lease_id": lease.lease_id, "expires_at": lease.expires_at})

    async def revoke(request: Request, body: RevokeRequest) -> Response:
        if not is_root(request):
            return _error(401, "unauthorized", "Missing or invalid root key")
        if (body.lease_id is None) == (body.run_id is None):
            return _error(422, "invalid_request", "Provide exactly one of lease_id or run_id")
        revoked = leases.revoke(body)
        if not revoked:
            return _error(404, "not_found", "No lease matched")
        return JSONResponse({"revoked": revoked})

    async def responses(request: Request) -> Response:
        lease = lease_for(request)
        if lease is None:
            return _error(401, "unauthorized", "Missing, expired or revoked lease")
        if not lease.may_call_responses:
            return _error(403, "forbidden", "Lease does not allow the Responses API")
        try:
            body = await request.json()
        except json.JSONDecodeError:
            return _error(400, "invalid_request", "Body must be JSON")
        if not isinstance(body, dict):
            return _error(400, "invalid_request", "Body must be a JSON object")
        body = cast(dict[str, Any], body)
        model = body.get("model")
        if not isinstance(model, str) or model not in lease.allowed_models:
            return _error(403, "forbidden", "Model is not allowed for this lease")
        if lease.egress != "*" and _has_remote_input(body.get("input")):
            return _error(403, "forbidden", "Remote input URLs are not allowed for this lease")
        hosted = [] if lease.allow_provider_tools and lease.egress == "*" else _provider_tools(body)
        if hosted:
            return _error(403, "forbidden", f"Provider tools are not allowed for this lease: {', '.join(hosted)}")
        upstream: httpx.AsyncClient = request.app.state.upstream
        outbound = upstream.build_request(
            "POST",
            f"{settings.upstream_url}/responses",
            json={**body, "model": settings.models[model].upstream},
            headers={
                "Authorization": f"Bearer {settings.upstream_api_key}",
                "Accept": request.headers.get("Accept", "*/*"),
            },
        )
        reply = await upstream.send(outbound, stream=True)
        media_type = reply.headers.get("Content-Type")
        if body.get("stream") is True and reply.is_success:

            async def relay() -> AsyncIterator[bytes]:
                try:
                    async for chunk in reply.aiter_bytes():
                        yield chunk
                finally:
                    await reply.aclose()

            return StreamingResponse(relay(), status_code=reply.status_code, media_type=media_type)
        content = await reply.aread()
        await reply.aclose()
        return Response(content=content, status_code=reply.status_code, media_type=media_type)

    app.add_api_route(
        "/health/live", live, methods=["GET"], description="Return `ok` while the adapter process serves requests."
    )
    app.add_api_route(
        "/registry",
        registry,
        methods=["GET"],
        description="List the models this deployment approves. Returns 401 without a root key or lease.",
    )
    app.add_api_route(
        "/service-auth",
        mint,
        methods=["POST"],
        description="Mint a task lease for approved models. Returns 403 for a model outside the registry.",
    )
    app.add_api_route(
        "/service-auth/revoke",
        revoke,
        methods=["POST"],
        description="Revoke one lease or every lease of a run. Returns 404 when nothing matched.",
    )
    for path in RESPONSES_PATHS:
        app.add_api_route(
            path,
            responses,
            methods=["POST"],
            description="Forward a Responses API request for a leased model to the customer gateway.",
        )
    return app


def main() -> None:
    uvicorn.run(
        create_app(Settings.from_environment(os.environ)),
        host="0.0.0.0",
        port=int(os.environ.get("GATEWAY_PORT", "8080")),
        proxy_headers=False,
        access_log=False,
    )


if __name__ == "__main__":
    main()
