import asyncio
import hashlib
import hmac
import json
import math
import os
import re
import secrets
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from time import monotonic, time
from typing import Any, Literal, Self, cast
from urllib.parse import urlsplit

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

RESPONSES_PATHS = ("/v1/responses", "/passthrough/openai/v1/responses")
RESPONSES_OPERATION = "passthrough"
FUNCTION_TOOL_TYPES = frozenset({"function", "custom"})
TERMINAL_EVENTS = frozenset({"response.completed", "response.incomplete", "response.failed"})
SSE_LINE_BREAK = re.compile(rb"\r\n?|\n")
MAX_USAGE_EVENT_BYTES = 8 * 1024 * 1024
RETAINED_DAYS = timedelta(days=2)
REVOKE_TIMEOUT_SECONDS = 2.0


class ModelSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    upstream: str = Field(min_length=1)
    gateway_model: str | None = Field(default=None, min_length=1)
    context_window: int = Field(gt=0)
    max_tokens: int | None = Field(default=None, gt=0)
    reasoning: bool = False
    images: bool = False
    reasoning_effort: str | None = None
    costs_per_million_token: dict[str, float] | None = None


class Settings(BaseModel):
    model_config = ConfigDict(frozen=True)

    upstream_url: str
    upstream_issuer_url: str | None = None
    upstream_api_key: str = Field(repr=False, min_length=1)
    root_api_key: str = Field(repr=False, min_length=32)
    models: dict[str, ModelSpec] = Field(min_length=1)
    max_ttl_seconds: int = Field(default=86_400, gt=0)
    upstream_timeout_seconds: float = Field(default=600, gt=0)

    @field_validator("upstream_url")
    @classmethod
    def _upstream(cls, value: str) -> str:
        if not value.startswith(("https://", "http://")):
            raise ValueError("Upstream URLs must be http or https URLs")
        return value.rstrip("/")

    @field_validator("upstream_issuer_url")
    @classmethod
    def _https_issuer(cls, value: str | None) -> str | None:
        if value is None:
            return None
        issuer = urlsplit(value)
        if issuer.scheme != "https" or not issuer.hostname or issuer.username is not None:
            raise ValueError("Upstream issuer must be a credential-free HTTPS URL")
        return value.rstrip("/")

    @model_validator(mode="after")
    def _delegated_models(self) -> Self:
        if self.upstream_issuer_url is not None and any(not spec.gateway_model for spec in self.models.values()):
            raise ValueError("Delegated models require gateway_model")
        return self

    @classmethod
    def from_environment(cls, environ: Mapping[str, str]) -> "Settings":
        return cls(
            upstream_url=environ["RESPONSES_UPSTREAM_URL"],
            upstream_issuer_url=environ.get("RESPONSES_UPSTREAM_ISSUER_URL") or None,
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


class UpstreamGrant(BaseModel):
    token: str = Field(repr=False, min_length=1, strict=True)
    lease_id: str = Field(min_length=1, strict=True)
    expires_at: float = Field(allow_inf_nan=False)


def _upstream_expiry(value: object, fallback: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return fallback
    try:
        expires_at = float(value)
    except (ValueError, OverflowError):
        return fallback
    return expires_at if math.isfinite(expires_at) else fallback


@dataclass
class PendingRevoke:
    run_id: str
    upstream_id: str
    expires_at: float
    delay: float
    retry_at: float | None = None
    in_flight: bool = False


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
    upstream_token: str | None = field(default=None, repr=False)
    upstream_lease_id: str | None = None
    upstream_expires_at: float | None = None


class LeaseStore:
    def __init__(self, clock: Callable[[], float]) -> None:
        self._clock = clock
        self._by_token: dict[str, Lease] = {}

    def mint(self, request: MintRequest, expires_at: float, grant: UpstreamGrant | None = None) -> tuple[str, Lease]:
        token = secrets.token_urlsafe(32)
        lease = Lease(
            lease_id=secrets.token_hex(16),
            token_sha256=_digest(token),
            run_id=request.run_id,
            allowed_models=frozenset(request.allowed_models),
            may_call_responses=request.allowed_operations is None or RESPONSES_OPERATION in request.allowed_operations,
            allow_provider_tools=request.allow_provider_tools,
            egress=request.egress,
            expires_at=min(expires_at, grant.expires_at) if grant else expires_at,
            upstream_token=grant.token if grant else None,
            upstream_lease_id=grant.lease_id if grant else None,
            upstream_expires_at=grant.expires_at if grant else None,
        )
        self._by_token[lease.token_sha256] = lease
        return token, lease

    def active(self, token: str) -> Lease | None:
        now = self._clock()
        self._by_token = {key: lease for key, lease in self._by_token.items() if lease.expires_at > now}
        return self._by_token.get(_digest(token))

    def revoke(self, request: RevokeRequest) -> list[Lease]:
        doomed = [
            key
            for key, lease in self._by_token.items()
            if lease.lease_id == request.lease_id or lease.run_id == request.run_id
        ]
        return [self._by_token.pop(key) for key in doomed]


class TokenCounts(BaseModel):
    input_tokens: int = Field(strict=True, ge=0)
    output_tokens: int = Field(strict=True, ge=0)


class UsagePayload(BaseModel):
    id: str | None = None
    usage: TokenCounts


class ModelUsage(TokenCounts):
    model_alias: str
    request_count: int


class UsageReport(BaseModel):
    source: Literal["responses_adapter"] = "responses_adapter"
    complete: bool
    by_model: list[ModelUsage]


@dataclass
class UsageDay:
    by_model: dict[str, ModelUsage] = field(default_factory=dict)
    seen: set[bytes] = field(default_factory=set)
    missing: bool = False


class UsageStore:
    def __init__(self, clock: Callable[[], float]) -> None:
        self._clock = clock
        self._started = datetime.fromtimestamp(clock(), UTC)
        self._days: dict[date, UsageDay] = {}

    def _today(self) -> date:
        today = datetime.fromtimestamp(self._clock(), UTC).date()
        for day in tuple(self._days):
            if day < today - RETAINED_DAYS:
                del self._days[day]
        return today

    def record(self, alias: str, response: UsagePayload | None) -> None:
        day = self._days.setdefault(self._today(), UsageDay())
        if response is None:
            day.missing = True
            return
        if response.id:
            key = hashlib.sha256(response.id.encode(errors="surrogatepass")).digest()
            if any(key in previous.seen for previous in self._days.values()):
                return
            day.seen.add(key)
        counts = day.by_model.setdefault(
            alias, ModelUsage(model_alias=alias, request_count=0, input_tokens=0, output_tokens=0)
        )
        counts.request_count += 1
        counts.input_tokens += response.usage.input_tokens
        counts.output_tokens += response.usage.output_tokens

    def report(self, date_: date) -> UsageReport:
        today = self._today()
        day = self._days.get(date_)
        return UsageReport(
            complete=(
                today - RETAINED_DAYS <= date_ < today
                and self._started <= datetime.combine(date_, datetime.min.time(), UTC)
                and (day is None or not day.missing)
            ),
            by_model=[] if day is None else [day.by_model[alias] for alias in sorted(day.by_model)],
        )


def _usage_payload(content: bytes) -> UsagePayload | None:
    try:
        return UsagePayload.model_validate_json(content)
    except ValidationError:
        return None


class StreamUsage:
    def __init__(self) -> None:
        self._pending = b""
        self._data = bytearray()
        self._disabled = False
        self.payload: UsagePayload | None = None

    def feed(self, chunk: bytes) -> None:
        if self._disabled or self.payload is not None:
            return
        content = self._pending + chunk
        start = 0
        for ending in SSE_LINE_BREAK.finditer(content):
            if ending.end() == len(content) and ending.group() == b"\r":
                break
            line = content[start : ending.start()]
            start = ending.end()
            if line.startswith(b"data:"):
                self._data.extend(line[5:].removeprefix(b" "))
                self._data.append(10)
                if len(self._data) > MAX_USAGE_EVENT_BYTES:
                    self._disabled = True
                    break
            elif not line and self._data:
                self.payload = self._terminal_payload()
                self._data.clear()
                if self.payload is not None:
                    break
        self._pending = content[start:] if self.payload is None else b""
        if self._disabled or len(self._pending) > MAX_USAGE_EVENT_BYTES:
            self._disabled = True
            self._pending = b""
            self._data.clear()

    def finish(self) -> None:
        if self._pending == b"\r":
            self.feed(b"\n")

    def _terminal_payload(self) -> UsagePayload | None:
        try:
            event = json.loads(self._data)
            if isinstance(event, dict):
                kind = event.get("type")
                if isinstance(kind, str) and kind in TERMINAL_EVENTS:
                    return UsagePayload.model_validate(event.get("response"))
        except (ValueError, RecursionError):
            pass
        return None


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
    clock: Callable[[], float] = time,
    retry_initial_seconds: float = 1.0,
    retry_max_seconds: float = 60.0,
) -> FastAPI:
    leases = LeaseStore(clock)
    usage = UsageStore(clock)
    pending_revokes: dict[str, PendingRevoke] = {}
    revokes_changed = asyncio.Event()

    def prune_revokes() -> None:
        now = clock()
        for local_id in [local_id for local_id, entry in pending_revokes.items() if entry.expires_at <= now]:
            del pending_revokes[local_id]

    async def revoke_upstream(client: httpx.AsyncClient, local_id: str, *, allow_expired: bool = False) -> bool:
        entry = pending_revokes.get(local_id)
        if entry is None:
            return True
        remaining = entry.expires_at - clock()
        if remaining <= 0 and not allow_expired:
            del pending_revokes[local_id]
            return True
        if entry.in_flight:
            return False
        entry.in_flight = True
        succeeded = False
        try:
            async with asyncio.timeout(
                min(REVOKE_TIMEOUT_SECONDS, remaining) if remaining > 0 else REVOKE_TIMEOUT_SECONDS
            ):
                reply = await client.post(
                    f"{settings.upstream_issuer_url}/service-auth/revoke",
                    json={"lease_id": entry.upstream_id},
                    headers={"Authorization": f"Bearer {settings.upstream_api_key}"},
                )
            succeeded = reply.is_success or reply.status_code == 404
            return succeeded
        except (httpx.HTTPError, TimeoutError):
            return False
        finally:
            if succeeded or entry.expires_at <= clock():
                pending_revokes.pop(local_id, None)
            else:
                entry.in_flight = False
                entry.retry_at = monotonic() + entry.delay
                entry.delay = min(entry.delay * 2, retry_max_seconds)
            revokes_changed.set()

    async def retry_revokes(client: httpx.AsyncClient) -> None:
        while True:
            revokes_changed.clear()
            prune_revokes()
            now = monotonic()
            deadline = clock()
            wait = None
            oldest_due: tuple[float, str] | None = None
            for local_id, entry in pending_revokes.items():
                if entry.in_flight or entry.retry_at is None:
                    continue
                if entry.retry_at <= now:
                    if oldest_due is None or entry.retry_at < oldest_due[0]:
                        oldest_due = (entry.retry_at, local_id)
                    continue
                delay = min(entry.retry_at - now, entry.expires_at - deadline)
                wait = delay if wait is None else min(wait, delay)
            if oldest_due is not None:
                await revoke_upstream(client, oldest_due[1])
            else:
                with suppress(TimeoutError):
                    async with asyncio.timeout(wait):
                        await revokes_changed.wait()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        async with httpx.AsyncClient(transport=transport, timeout=settings.upstream_timeout_seconds) as client:
            app.state.upstream = client
            if settings.upstream_issuer_url is None:
                yield
                return
            worker = asyncio.create_task(retry_revokes(client))
            try:
                yield
            finally:
                worker.cancel()
                with suppress(asyncio.CancelledError):
                    await worker

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    def is_root(request: Request) -> bool:
        presented = _bearer(request)
        return presented is not None and hmac.compare_digest(presented, settings.root_api_key)

    def lease_for(request: Request) -> Lease | None:
        presented = _bearer(request)
        return None if presented is None else leases.active(presented)

    async def live() -> dict[str, str]:
        return {"status": "ok"}

    async def usage_report(request: Request, day: date) -> Response:
        if not is_root(request):
            return _error(401, "unauthorized", "Missing or invalid root key")
        return JSONResponse(usage.report(day).model_dump(mode="json"))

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
        expires_at = clock() + ttl_seconds
        grant = None
        if settings.upstream_issuer_url is not None:
            upstream_id = None
            payload = None
            try:
                reply = await request.app.state.upstream.post(
                    f"{settings.upstream_issuer_url}/service-auth",
                    headers={"Authorization": f"Bearer {settings.upstream_api_key}"},
                    json={
                        **body.model_dump(exclude={"allowed_embedding_models", "egress"}),
                        "egress": body.egress if isinstance(body.egress, list) or body.egress == "*" else [],
                        "allowed_models": [settings.models[model].gateway_model for model in body.allowed_models],
                        "allowed_operations": [RESPONSES_OPERATION],
                        "allow_urls": body.egress == "*",
                        "ttl_seconds": ttl_seconds,
                    },
                )
                payload = reply.json()
                if isinstance(payload, dict) and isinstance(payload.get("lease_id"), str) and payload["lease_id"]:
                    upstream_id = payload["lease_id"]
                reply.raise_for_status()
                grant = UpstreamGrant.model_validate(payload)
                if min(expires_at, grant.expires_at) <= clock():
                    raise ValueError
            except (httpx.HTTPError, ValueError):
                if upstream_id is not None and isinstance(payload, dict):
                    local_id = secrets.token_hex(16)
                    pending_revokes[local_id] = PendingRevoke(
                        body.run_id,
                        upstream_id,
                        _upstream_expiry(payload.get("expires_at"), clock() + ttl_seconds),
                        min(retry_initial_seconds, retry_max_seconds),
                    )
                    await revoke_upstream(request.app.state.upstream, local_id, allow_expired=True)
                return _error(502, "upstream_error", "Upstream delegation failed")
        token, lease = leases.mint(body, expires_at, grant)
        return JSONResponse({"token": token, "lease_id": lease.lease_id, "expires_at": lease.expires_at})

    async def revoke(request: Request, body: RevokeRequest) -> Response:
        if not is_root(request):
            return _error(401, "unauthorized", "Missing or invalid root key")
        if (body.lease_id is None) == (body.run_id is None):
            return _error(422, "invalid_request", "Provide exactly one of lease_id or run_id")
        prune_revokes()
        removed = leases.revoke(body)
        for lease in removed:
            if lease.upstream_lease_id is not None and lease.upstream_expires_at is not None:
                pending_revokes[lease.lease_id] = PendingRevoke(
                    lease.run_id,
                    lease.upstream_lease_id,
                    lease.upstream_expires_at,
                    min(retry_initial_seconds, retry_max_seconds),
                )
        matched = {
            local_id
            for local_id, entry in pending_revokes.items()
            if local_id == body.lease_id or entry.run_id == body.run_id
        }
        revoked = len({lease.lease_id for lease in removed} | matched)
        if not revoked:
            return _error(404, "not_found", "No lease matched")
        failed = False
        for local_id in matched:
            if not await revoke_upstream(request.app.state.upstream, local_id):
                failed = True
        if failed:
            return _error(502, "upstream_error", "Upstream delegation failed")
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
                "Authorization": f"Bearer {lease.upstream_token if settings.upstream_issuer_url else settings.upstream_api_key}",
                "Accept": request.headers.get("Accept", "*/*"),
            },
        )
        reply = await upstream.send(outbound, stream=True)
        media_type = reply.headers.get("Content-Type")
        if body.get("stream") is True and reply.is_success:

            async def relay() -> AsyncIterator[bytes]:
                meter = StreamUsage()
                try:
                    async for chunk in reply.aiter_bytes():
                        meter.feed(chunk)
                        yield chunk
                    meter.finish()
                finally:
                    usage.record(model, meter.payload)
                    await reply.aclose()

            return StreamingResponse(relay(), status_code=reply.status_code, media_type=media_type)
        payload = None
        try:
            content = await reply.aread()
            if reply.is_success:
                payload = _usage_payload(content)
        finally:
            if reply.is_success:
                usage.record(model, payload)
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
        "/internal/usage",
        usage_report,
        methods=["GET"],
        description="Return the adapter's measured token totals by model alias for a UTC day.",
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
