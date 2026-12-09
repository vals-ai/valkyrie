import logging
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.instrumentation.asgi import OpenTelemetryMiddleware
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind

from tracker.audit import audited
from tracker.logging import add_request_fields
from tracker.middleware import request_context
from tracker.middleware.request_context import RequestContextMiddleware


def _stop(benchmark_id: str) -> dict[str, str]:
    add_request_fields(actor="user-1", org="acme")
    return {"stopped": benchmark_id}


def _task(benchmark_id: str, task_id: str) -> dict[str, str]:
    return {"run": benchmark_id, "task": task_id}


def _logs(benchmark_id: str) -> dict[str, str]:
    raise RuntimeError(benchmark_id)


def _health() -> dict[str, str]:
    return {"status": "ok"}


def _app(exporter: InMemorySpanExporter) -> FastAPI:
    tracer = TracerProvider()
    tracer.add_span_processor(SimpleSpanProcessor(exporter))

    app = FastAPI()
    app.add_middleware(RequestContextMiddleware)
    app.add_middleware(OpenTelemetryMiddleware, tracer_provider=tracer)

    app.add_api_route("/stop-benchmark/{benchmark_id}", _stop, methods=["POST"], dependencies=[audited("run.stop")])
    app.add_api_route("/benchmarks/{benchmark_id}/tasks/{task_id}", _task)
    app.add_api_route("/benchmarks/{benchmark_id}/logs", _logs)
    app.add_api_route("/health", _health)
    return app


@pytest.mark.description(
    "Every request ends with one `tracker.request` event and matching server span attributes, sampled by policy."
)
@pytest.mark.parametrize(
    ("method", "path", "slow_request_ms", "logged", "expected"),
    [
        (
            "POST",
            "/stop-benchmark/run-1",
            1000.0,
            True,
            {
                "route": "/stop-benchmark/{benchmark_id}",
                "status": 200,
                "benchmark_id": "run-1",
                "action": "run.stop",
                "actor": "user-1",
                "org": "acme",
                "sample_rate": 1,
            },
        ),
        (
            "GET",
            "/benchmarks/run-1/tasks/task-1",
            1000.0,
            False,
            {"route": "/benchmarks/{benchmark_id}/tasks/{task_id}", "status": 200, "task_id": "task-1"},
        ),
        (
            "GET",
            "/benchmarks/run-1/tasks/task-1",
            0.0,
            True,
            {"route": "/benchmarks/{benchmark_id}/tasks/{task_id}", "status": 200, "sample_rate": 1},
        ),
        (
            "GET",
            "/benchmarks/run-1/tasks",
            1000.0,
            True,
            {"route": "/benchmarks/run-1/tasks", "status": 404, "response_bytes": 22},
        ),
        (
            "GET",
            "/benchmarks/run-1/logs",
            1000.0,
            True,
            {
                "route": "/benchmarks/{benchmark_id}/logs",
                "status": 500,
                "error_class": "RuntimeError",
                "response_bytes": 0,
            },
        ),
        ("GET", "/health", 1000.0, False, {}),
    ],
)
def test_canonical_request_event(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    method: str,
    path: str,
    slow_request_ms: float,
    logged: bool,
    expected: dict[str, Any],
) -> None:
    monkeypatch.setattr(request_context, "SLOW_REQUEST_MS", slow_request_ms)
    monkeypatch.setattr(request_context.random, "random", lambda: 0.99)
    exporter = InMemorySpanExporter()
    caplog.set_level(logging.INFO, logger=request_context.__name__)
    monkeypatch.setattr(request_context.logger, "handlers", [caplog.handler])

    TestClient(_app(exporter), raise_server_exceptions=False).request(method, path)

    events = [record.__dict__ for record in caplog.records if getattr(record, "event", None) == "tracker.request"]
    assert len(events) == int(logged)
    server_span = next(span for span in exporter.get_finished_spans() if span.kind is SpanKind.SERVER)
    attributes = dict(server_span.attributes or {})
    span_expected = {key: value for key, value in expected.items() if key != "sample_rate"}
    assert span_expected.items() <= attributes.items()
    if expected:
        assert len(str(attributes["request_id"])) == 12
        assert attributes["method"] == method
    if logged:
        assert expected.items() <= events[0].items()
