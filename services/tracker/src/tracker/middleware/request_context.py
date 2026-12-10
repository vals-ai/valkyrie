import random
import time
from contextvars import Token
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from opentelemetry import trace

from tracker.logging import benchmark_id_var, get_logger, request_id_var, task_id_var
from tracker.logging.context import request_fields_var
from tracker.observability import elapsed_ms

if TYPE_CHECKING:
    from starlette.types import ASGIApp, Message, Receive, Scope, Send

logger = get_logger(__name__)

PATH_ID_FIELDS = ("benchmark_id", "task_id", "run_id", "project_id", "org_id", "registration_id")
SAMPLED_ROUTES = frozenset(
    {
        "GET /benchmarks/{benchmark_id}",
        "GET /benchmarks/{benchmark_id}/monitor/tasks",
        "GET /benchmarks/{benchmark_id}/tasks",
        "GET /benchmarks/{benchmark_id}/tasks/{task_id}",
        "GET /benchmarks/{benchmark_id}/logs",
        "GET /benchmarks/{benchmark_id}/logs/stream",
        "GET /fetch-benchmark",
        "GET /monitor/runs",
        "POST /remote-grader/registrations/{registration_id}/lease",
    }
)
SAMPLE_RATE = 20
SLOW_REQUEST_MS = 1000.0


def request_sample_rate(method: str, route: str, status: int, duration_ms: float) -> int:
    if route in ("/health", "/health/ready"):
        return 0
    if status >= 400 or duration_ms >= SLOW_REQUEST_MS or f"{method} {route}" not in SAMPLED_ROUTES:
        return 1
    return SAMPLE_RATE


def _record_request(scope: "Scope", fields: dict[str, Any], status: int, response_bytes: int, start: float) -> None:
    method = scope["method"]
    route = getattr(scope.get("route"), "path", None) or scope["path"]
    duration_ms = elapsed_ms(start)
    path_params = scope.get("path_params", {})
    event = {
        "method": method,
        "route": route,
        "status": status,
        "duration_ms": duration_ms,
        "response_bytes": response_bytes,
        "request_id": request_id_var.get(),
        **{name: str(path_params[name]) for name in PATH_ID_FIELDS if name in path_params},
        **fields,
    }
    sample_rate = request_sample_rate(method, route, status, duration_ms)
    if not sample_rate:
        return
    trace.get_current_span().set_attributes(event)
    if sample_rate == 1 or random.random() < 1 / sample_rate:
        logger.info(
            "%s %s %s",
            method,
            route,
            status,
            extra={"event": "tracker.request", "sample_rate": sample_rate, **event},
        )


class RequestContextMiddleware:
    def __init__(self, app: "ASGIApp"):
        self.app = app

    async def __call__(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = uuid4().hex[:12]
        fields: dict[str, Any] = {}
        tokens: list[Token[Any]] = [
            request_id_var.set(request_id),
            benchmark_id_var.set(""),
            task_id_var.set(""),
            request_fields_var.set(fields),
        ]
        start = time.monotonic()
        status = 500
        response_bytes = 0
        recorded = False

        def record() -> None:
            nonlocal recorded
            if not recorded:
                recorded = True
                _record_request(scope, fields, status, response_bytes, start)

        async def send_with_request_id(message: "Message") -> None:
            nonlocal status, response_bytes
            if message["type"] == "http.response.start":
                status = message["status"]
                headers = list(message.get("headers", []))
                headers.append((b"x-request-id", request_id.encode()))  # type: ignore[arg-type]
                message = {**message, "headers": headers}
            elif message["type"] == "http.response.body":
                response_bytes += len(message.get("body", b""))
                if not message.get("more_body", False):
                    record()
            await send(message)

        try:
            await self.app(scope, receive, send_with_request_id)
        except Exception as error:
            fields.setdefault("error_class", type(error).__name__)
            raise
        finally:
            record()
            for token in tokens:
                token.var.reset(token)
