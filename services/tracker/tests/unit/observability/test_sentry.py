import asyncio
import json
from collections.abc import Callable, Iterator
from contextlib import AsyncExitStack, nullcontext
from copy import deepcopy
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.trace import TracerProvider
import pytest
import sentry_sdk
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
import sentry_sdk.scope as sentry_scope
from sentry_sdk.consts import INSTRUMENTER
from sentry_sdk.envelope import Envelope
from sentry_sdk.integrations.asgi import SentryAsgiMiddleware
from sentry_sdk.integrations.otlp import OTLPIntegration
from sentry_sdk.transport import Transport
from sentry_sdk.types import Event, Hint, Log

import tracker.auth.identity as identity_module
import tracker.observability.sentry as sentry_module
import tracker.observability.tracing as tracing_module
import tracker.services.runs.start as run_orchestration
import tracker.services.tasks.execute as task_execution
import tracker.services.tasks.execute as task_monitor_module
from tracker.domain import BenchmarkStatus, FailureCategory, TaskStatus
from tracker.executor.control_runs import RunSnapshot
from tracker.executor.control_tasks import BenchmarkState, TaskReadResponse, TaskState
from tracker.executor.control_protocol import DispatchRef
from tracker.services.datasets.ref import HostedDataset, LocalDataset
from tracker.types import AgentContractRequest, AgentReleaseSelection, OrgContext, StartBenchmarkRequest
from tracker.exceptions import (
    InvalidSandboxConfigurationError,
    SandboxError,
    SandboxSetupError,
    ModelGatewayConfigurationError,
    SecretAccessDeniedError,
    SecretConfigurationError,
    SecretDecryptionError,
    SecretNotFoundError,
    SecretsError,
    SSLConnectionError,
)
from tracker.logging.context import (
    attempt_started_at_var,
    benchmark_id_var,
    executor_dispatch_id_var,
    request_id_var,
    task_id_var,
)

BeforeSend = Callable[[Event, Hint], Event | None]
BeforeSendLog = Callable[[Log, Hint], Log | None]


@pytest.mark.description("User configuration failures skip Sentry while unexpected secret faults remain reportable.")
@pytest.mark.parametrize(
    "error",
    [
        SecretNotFoundError("missing"),
        SecretConfigurationError("bad config"),
        ModelGatewayConfigurationError("Unknown model(s): invalid-model"),
        InvalidSandboxConfigurationError("Expected sandbox provider secret to be a JSON object"),
        SecretsError("fault"),
        SecretAccessDeniedError("denied"),
        SecretDecryptionError("decrypt"),
    ],
)
def test_secret_error_sentry_policy(error: Exception, monkeypatch: pytest.MonkeyPatch) -> None:
    capture = Mock()
    monkeypatch.setattr(sentry_sdk, "capture_exception", capture)
    sentry_module.capture_exception(error)
    event = _before_send()({}, {"exc_info": (type(error), error, None)})
    if isinstance(error, (SecretConfigurationError, ModelGatewayConfigurationError, InvalidSandboxConfigurationError)):
        capture.assert_not_called()
        assert event is None
    else:
        capture.assert_called_once_with(error)
        assert event is not None


def _before_send() -> BeforeSend:
    return cast(BeforeSend, getattr(sentry_module, "_before_send"))


def _before_send_log() -> BeforeSendLog:
    return cast(BeforeSendLog, getattr(sentry_module, "_before_send_log"))


@pytest.fixture(autouse=True)
def isolated_sentry_scopes() -> Iterator[None]:
    with sentry_scope.use_isolation_scope(sentry_sdk.Scope()), sentry_scope.use_scope(sentry_sdk.Scope()):
        yield


@pytest.mark.description("Sentry `before_send` fingerprints SSL errors, drops empty tags, and passes log events.")
@pytest.mark.parametrize(
    ("event_in", "exc", "context_tags", "expected_fingerprint", "expected_tags"),
    [
        (
            {},
            SSLConnectionError("curl failed with exit code 35"),
            {},
            ["{{ default }}", "SSLConnectionError"],
            {},
        ),
        (
            {},
            SandboxError("ordinary sandbox setup failure"),
            {"benchmark_id": "benchmark-123", "task_id": ""},
            None,
            {"benchmark_id": "benchmark-123"},
        ),
        (
            {"message": "log event"},
            None,
            {},
            None,
            {},
        ),
    ],
    ids=["ssl-fingerprint", "non-grouped-and-empty-tag", "without-exc-info"],
)
def test_before_send_grouping_and_context_tags(
    monkeypatch: pytest.MonkeyPatch,
    event_in: Event,
    exc: Exception | None,
    context_tags: dict[str, str],
    expected_fingerprint: list[str] | None,
    expected_tags: dict[str, str],
) -> None:
    monkeypatch.setattr(sentry_module, "get_context_tags", lambda: context_tags)
    hint: Hint = {"exc_info": (type(exc), exc, None)} if exc is not None else {}

    event = _before_send()(event_in, hint)

    assert event is not None
    assert event.get("fingerprint") == expected_fingerprint
    assert event.get("tags") == expected_tags


@pytest.mark.description("Only captured OTel root identities are promoted.")
class TestBeforeSendTransaction:
    @pytest.mark.description("Only captured owned attributes become tags, and other tags are kept.")
    def test_promotes_only_captured_owned_attributes_and_preserves_other_tags(self) -> None:
        event: Event = {
            "type": "transaction",
            "contexts": {"otel": {"attributes": {"request_id": "captured-request", "http.method": "POST"}}},
            "tags": {"request_id": "stale-request", "component": "tracker"},
        }

        with sentry_module.task_scope("late-task", attempt_started_at="2026-04-01T13:00:00+00:00"):
            result = sentry_module._before_send_transaction(event, {})

        assert result is event
        assert event["tags"] == {"request_id": "captured-request", "component": "tracker"}
        assert event["contexts"]["otel"]["attributes"] == {
            "request_id": "captured-request",
            "http.method": "POST",
        }

    @pytest.mark.description("Native transactions without OpenTelemetry context are unchanged.")
    @pytest.mark.parametrize(
        "event",
        [
            {"type": "transaction"},
            {
                "type": "transaction",
                "contexts": {
                    "trace": {"trace_id": "019e04c6fbf0397e32a8d9601f98e45c00", "span_id": "a1f0f4fc15b83e82"},
                },
                "tags": {"component": "tracker"},
            },
        ],
        ids=["without-contexts", "native-trace-context"],
    )
    def test_native_transactions_without_otel_context_are_unchanged(self, event: Event) -> None:
        expected = deepcopy(event)

        with sentry_module.task_scope("late-task", attempt_started_at="2026-04-01T13:00:00+00:00"):
            result = sentry_module._before_send_transaction(event, {})

        assert result is event
        assert event == expected


@pytest.mark.description(
    "Captured HTTP errors and transactions exclude the remote worker key while retaining request context."
)
@pytest.mark.parametrize(
    ("instrumenter", "expected_kinds"),
    [(INSTRUMENTER.SENTRY, {"event", "transaction"}), (INSTRUMENTER.OTEL, {"event", "transaction"})],
    ids=["native-transaction", "otel-transaction"],
)
def test_remote_worker_key_is_absent_from_captured_requests(instrumenter: str, expected_kinds: set[str]) -> None:
    captured: list[tuple[str, dict[str, Any]]] = []

    class CaptureTransport(Transport):
        def capture_envelope(self, envelope: Envelope) -> None:
            for item in envelope.items:
                if item.type in {"event", "transaction"}:
                    captured.append((item.type, json.loads(item.get_bytes())))

    app = FastAPI()

    @app.get("/ok")
    async def ok() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/fail")
    async def fail() -> None:
        raise RuntimeError("request failed")

    provider = TracerProvider()
    if instrumenter == INSTRUMENTER.OTEL:
        provider.add_span_processor(tracing_module._FilteredSentrySpanProcessor())
        FastAPIInstrumentor.instrument_app(app, tracer_provider=provider)

    try:
        with sentry_sdk.init(
            dsn="https://public@example.com/1",
            transport=CaptureTransport,
            default_integrations=False,
            traces_sample_rate=1.0,
            instrumenter=instrumenter,
            send_default_pii=False,
            max_request_body_size="never",
            include_local_variables=False,
            before_send=sentry_module._before_send,
            before_send_transaction=sentry_module._before_send_transaction,
        ):
            with TestClient(SentryAsgiMiddleware(app), raise_server_exceptions=False) as api:
                headers = {"X-Remote-Grader-Worker-Key": "private-worker-key", "X-Test-Context": "retained"}
                assert api.get("/ok", headers=headers).status_code == 200
                assert api.get("/fail", headers=headers).status_code == 500
    finally:
        provider.shutdown()

    assert {kind for kind, _ in captured} == expected_kinds
    for _, event in captured:
        assert "private-worker-key" not in json.dumps(event)
        assert event["request"]["headers"]["x-test-context"] == "retained"
        assert event["request"]["headers"]["x-remote-grader-worker-key"] == "[Filtered]"


@pytest.mark.description("Sentry initialization and log context behavior.")
class TestSentrySetup:
    @pytest.mark.description(
        "`init_sentry` adds the OTLP integration with its trace exporter and propagator turned off."
    )
    def test_init_sentry_registers_otlp_integration_without_exporter_or_propagator(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        init_mock = Mock()
        monkeypatch.setenv("SENTRY_DSN", "https://public@example.com/1")
        monkeypatch.setenv("SENTRY_ENVIRONMENT", "bench")
        monkeypatch.setattr(sentry_sdk, "init", init_mock)
        monkeypatch.setattr(sentry_sdk, "set_tag", Mock())

        sentry_module.init_sentry("valkyrie-worker", environment="test")

        assert init_mock.call_args.kwargs["environment"] == "bench"
        assert init_mock.call_args.kwargs["include_local_variables"] is False
        assert init_mock.call_args.kwargs["max_request_body_size"] == "never"
        assert init_mock.call_args.kwargs["before_send_transaction"] is sentry_module._before_send_transaction
        integrations = init_mock.call_args.kwargs["integrations"]
        otlp_integrations = [i for i in integrations if isinstance(i, OTLPIntegration)]
        assert len(otlp_integrations) == 1, "expected exactly one OTLPIntegration in integrations="
        otlp = otlp_integrations[0]
        assert otlp.setup_otlp_traces_exporter is False
        assert otlp.setup_propagator is False

    @pytest.mark.description(
        "A raised 500 `HTTPException` reaches Sentry, and 502 and 503 responses for upstream failures do not."
    )
    def test_init_sentry_reports_only_internal_error_http_exceptions(self, monkeypatch: pytest.MonkeyPatch) -> None:
        init_mock = Mock()
        monkeypatch.setenv("SENTRY_DSN", "https://public@example.com/1")
        monkeypatch.setattr(sentry_sdk, "init", init_mock)
        sentry_module.init_sentry("valkyrie-tracker", environment="test")
        options = init_mock.call_args.kwargs
        monkeypatch.undo()

        app = FastAPI()

        @app.get("/status/{status_code}")
        async def fail(status_code: int) -> None:
            raise HTTPException(status_code=status_code, detail="failed")

        events: list[Event] = []
        with sentry_sdk.init(
            dsn=options["dsn"],
            integrations=options["integrations"],
            transport=events.append,
        ):
            client = TestClient(app)
            statuses = [client.get(f"/status/{code}").status_code for code in (500, 502, 503)]
            sentry_sdk.flush()

        assert statuses == [500, 502, 503]
        assert [event["request"]["url"] for event in events if event.get("exception")] == [
            "http://testserver/status/500"
        ]

    @pytest.mark.description("Sentry logs carry the sandbox fields and prefer the current OpenTelemetry trace context.")
    def test_before_send_log_prefers_current_otel_trace_context(self, monkeypatch: pytest.MonkeyPatch) -> None:
        trace_id = "019e04c6fbf0397e32a8d9601f98e45c"
        span_id = "a1f0f4fc15b83e82"
        span_context = SimpleNamespace(
            trace_id=int(trace_id, 16),
            span_id=int(span_id, 16),
            is_valid=True,
        )
        span = SimpleNamespace(get_span_context=lambda: span_context)
        log = cast(
            Log,
            {
                "body": "created sandbox",
                "trace_id": "00000000-0000-0000-0000-000000000000",
                "span_id": None,
            },
        )
        monkeypatch.setattr("tracker.logging.context.trace.get_current_span", lambda: span)
        monkeypatch.setattr(
            sentry_module,
            "get_context_tags",
            lambda: {"request_id": "request-123", "benchmark_id": "benchmark-123", "task_id": ""},
        )
        monkeypatch.setattr(
            sentry_module,
            "get_sandbox_fields",
            lambda: {"sandbox_id": "sandbox-123", "sandbox_provider": "docker"},
        )

        result = _before_send_log()(log, {})

        assert result is log
        assert log["trace_id"] == trace_id
        assert log["span_id"] == span_id
        assert log["attributes"] == {
            "request_id": "request-123",
            "benchmark_id": "benchmark-123",
            "sandbox_id": "sandbox-123",
            "sandbox_provider": "docker",
        }


@pytest.mark.description("Characterize SDK serialization, not Logfire registration or backend indexing.")
@pytest.mark.asyncio
@pytest.mark.parametrize("client_is_root", [True, False], ids=["client-root", "client-child"])
async def test_sentry_export_captures_task_identities_on_roots_and_children(
    monkeypatch: pytest.MonkeyPatch,
    client_is_root: bool,
) -> None:
    transactions: list[dict[str, Any]] = []

    class CaptureTransport(Transport):
        def capture_envelope(self, envelope: Envelope) -> None:
            for item in envelope.items:
                if item.type == "transaction":
                    transactions.append(json.loads(item.get_bytes()))

    monkeypatch.setattr(sentry_scope, "global_event_processors", list(sentry_scope.global_event_processors))
    provider = TracerProvider()
    provider.add_span_processor(tracing_module._ContextVarSpanProcessor())
    provider.add_span_processor(tracing_module._FilteredSentrySpanProcessor())
    tracer = provider.get_tracer(__name__)
    client = sentry_sdk.Client(
        dsn="https://public@example.com/1",
        transport=CaptureTransport,
        default_integrations=False,
        traces_sample_rate=1.0,
        instrumenter=INSTRUMENTER.OTEL,
        before_send=sentry_module._before_send,
        before_send_transaction=sentry_module._before_send_transaction,
    )
    identities = {
        "task-a": {
            "request_id": "request-a",
            "benchmark_id": "benchmark-a",
            "task_id": "task-a",
            "executor_dispatch_id": "dispatch-a",
            "attempt_started_at": "2026-04-01T12:00:00+00:00",
        },
        "task-b": {
            "request_id": "request-b",
            "benchmark_id": "benchmark-b",
            "task_id": "task-b",
            "executor_dispatch_id": "dispatch-b",
            "attempt_started_at": "2026-04-01T12:01:00+00:00",
        },
    }
    client_ids: dict[str, str] = {}
    response_ids: dict[str, str] = {}
    ready = 0
    release = asyncio.Event()

    async def request(task_id: str) -> None:
        nonlocal ready
        identity = identities[task_id]
        request_token = request_id_var.set(identity["request_id"])
        benchmark_token = benchmark_id_var.set(identity["benchmark_id"])
        dispatch_token = executor_dispatch_id_var.set(identity["executor_dispatch_id"])
        try:
            with sentry_module.task_scope(task_id, attempt_started_at=identity["attempt_started_at"]):
                with tracer.start_as_current_span(
                    "POST /execute",
                    context=Context() if client_is_root else None,
                    kind=trace.SpanKind.CLIENT,
                    attributes={"http.method": "POST", "http.url": "https://benchmark.example/execute"},
                ) as span:
                    client_ids[task_id] = f"{span.get_span_context().span_id:016x}"
                    ready += 1
                    if ready == 2:
                        release.set()
                    await release.wait()
                    with tracer.start_as_current_span("response.process") as response:
                        response_ids[task_id] = f"{response.get_span_context().span_id:016x}"
                    request_id_var.set("finishing-request")
                    benchmark_id_var.set("finishing-benchmark")
                    executor_dispatch_id_var.set("finishing-dispatch")
                    task_id_var.set("finishing-scope-task")
                    attempt_started_at_var.set("2026-04-01T13:00:00+00:00")
                    sentry_sdk.set_tag("task_id", "finishing-scope-task")
        finally:
            executor_dispatch_id_var.reset(dispatch_token)
            benchmark_id_var.reset(benchmark_token)
            request_id_var.reset(request_token)

    try:
        with sentry_sdk.new_scope() as scope:
            scope.set_client(client)
            scope.set_tag("component", "tracker")
            parent = nullcontext() if client_is_root else tracer.start_as_current_span("dispatch", context=Context())
            with parent:
                await asyncio.gather(request("task-a"), request("task-b"))
                scope.set_tag("task_id", "finishing-scope-task")
    finally:
        provider.shutdown()
        client.close()

    assert len(transactions) == (2 if client_is_root else 1)
    children = {span["span_id"]: span for event in transactions for span in event["spans"]}
    assert len(children) == (2 if client_is_root else 4)
    for task_id, identity in identities.items():
        if client_is_root:
            event = next(
                event for event in transactions if event["contexts"]["trace"]["span_id"] == client_ids[task_id]
            )
            captured_client = event["contexts"]["otel"]["attributes"]
            assert event["contexts"]["trace"]["op"] == "http.client"
            assert {key: event["tags"][key] for key in identity} == identity
            assert "http.url" not in event["tags"]
            trace_id = event["contexts"]["trace"]["trace_id"]
        else:
            event = transactions[0]
            client_span = children[client_ids[task_id]]
            captured_client = client_span["data"]
            assert client_span["parent_span_id"] == event["contexts"]["trace"]["span_id"]
            assert client_span["op"] == "http.client"
            trace_id = client_span["trace_id"]
            assert trace_id == event["contexts"]["trace"]["trace_id"]

        response = children[response_ids[task_id]]
        assert response["parent_span_id"] == client_ids[task_id]
        assert response["trace_id"] == trace_id
        for key, value in identity.items():
            assert captured_client[key] == value
            assert response["data"][key] == value
        assert event["tags"]["component"] == "tracker"

    if not client_is_root:
        assert transactions[0]["tags"]["task_id"] == "finishing-scope-task"


@pytest.mark.description("Each task scope keeps its sandbox events apart from other tasks and the outer scope.")
@pytest.mark.asyncio
async def test_task_scope_isolates_concurrent_sandbox_events_and_outer_capture(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[Event] = []
    rows: dict[str, TaskState] = {}

    attempt_starts = {
        "task-a": datetime(2026, 4, 1, 12, tzinfo=UTC),
        "task-b": datetime(2026, 4, 1, 13, tzinfo=UTC),
    }

    async def run_tasks() -> None:
        ready = 0
        release = asyncio.Event()

        async def body(task_id: str, sandbox_id: str, *, fail: bool) -> dict[str, dict[str, object] | None]:
            nonlocal ready
            sentry_module.set_sandbox_context(SimpleNamespace(id=sandbox_id, name=f"{sandbox_id}-name"))
            sentry_sdk.capture_message("sandbox event")
            ready += 1
            if ready == 2:
                release.set()
            await release.wait()
            if fail:
                raise RuntimeError("outer failure")
            return {task_id: {"ok": True}}

        benchmark_id = uuid4()
        for task_id in ("task-a", "task-b"):
            rows[task_id] = TaskState(
                id=uuid4(),
                org_id=uuid4(),
                task_id=task_id,
                benchmark=benchmark_id,
                started_at=attempt_starts[task_id],
                status=TaskStatus.IN_PROGRESS,
                eval_resume_state=None,
                credited_wall_deadline_at=None,
                task_breakdown=None,
                build_phase=None,
                evaluation_phase=None,
            )

        control = Mock()
        control.ref = DispatchRef(benchmark_id=benchmark_id, dispatch_id=uuid4())
        control.fail = AsyncMock()
        task_a = task_execution.TrackedTask(body("task-a", "sandbox-a", fail=False), control, attempt_starts["task-a"])
        task_b = task_execution.TrackedTask(body("task-b", "sandbox-b", fail=True), control, attempt_starts["task-b"])
        await asyncio.gather(
            task_a.run(None, rows["task-a"]),
            task_b.run(None, rows["task-b"]),
        )

    with sentry_sdk.init(
        dsn="https://public@example.com/1",
        transport=events.append,
        default_integrations=False,
        before_send=sentry_module._before_send,
    ):
        await run_tasks()
        sentry_sdk.capture_message("after tasks")

    task_events = [event for event in events if event.get("tags", {}).get("task_id")]
    assert len(task_events) == 3
    task_tags = [cast(dict[str, str], event.get("tags", {})) for event in task_events]
    assert {(tags["task_id"], tags["sandbox_id"], tags["attempt_started_at"]) for tags in task_tags} == {
        ("task-a", "sandbox-a", "2026-04-01T12:00:00"),
        ("task-b", "sandbox-b", "2026-04-01T13:00:00"),
    }
    exception_events = [event for event in task_events if "exception" in event]
    assert len(exception_events) == 1
    assert cast(dict[str, str], exception_events[0].get("tags")) == {
        "task_id": "task-b",
        "attempt_started_at": "2026-04-01T13:00:00",
        "sandbox_id": "sandbox-b",
        "sandbox_name": "sandbox-b-name",
        "failure_category": "unknown",
    }
    assert events[-1].get("tags") == {}


@pytest.mark.description(
    "Events from a retry carry the new attempt tags and no sandbox context from the earlier attempt."
)
@pytest.mark.asyncio
async def test_retry_attempt_clears_previous_sandbox_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[Event] = []

    class FakeBenchmarkService:
        async def run_with_sandbox_recovery(
            self,
            *,
            operation: Callable[[Any], Any],
            **_kwargs: object,
        ) -> dict[str, dict[str, object] | None]:
            try:
                await operation(SimpleNamespace(number=1))
            except SandboxSetupError:
                pass
            return await operation(SimpleNamespace(number=2))

    async def process_attempt(**kwargs: Any) -> dict[str, dict[str, object] | None]:
        if kwargs["recovery_attempt"].number == 1:
            sentry_module.set_sandbox_context(SimpleNamespace(id="sandbox-first", name="sandbox-first-name"))
            raise SandboxSetupError("retry after first sandbox")

        sentry_sdk.capture_exception(RuntimeError("second attempt failed before sandbox assignment"))
        return {"task-0": {"ok": True}}

    monkeypatch.setattr(task_execution, "_process_task_attempt", process_attempt)
    row = TaskState(
        id=uuid4(),
        org_id=uuid4(),
        task_id="task-0",
        benchmark=uuid4(),
        started_at=datetime(2026, 4, 1, 12, tzinfo=UTC),
        status=TaskStatus.IN_PROGRESS,
        eval_resume_state=None,
        credited_wall_deadline_at=None,
        task_breakdown=None,
        build_phase=None,
        evaluation_phase=None,
    )
    control = Mock()
    control.ref = DispatchRef(benchmark_id=row.benchmark, dispatch_id=uuid4())
    control.fail = AsyncMock()

    with sentry_sdk.init(
        dsn="https://public@example.com/1",
        transport=events.append,
        default_integrations=False,
        before_send=_before_send(),
    ):
        with sentry_module.task_scope("task-0", attempt_started_at="2026-04-01T12:00:00+00:00"):
            result = await task_execution.process_task(
                task_row=row,
                start_benchmark_request=cast(
                    Any,
                    SimpleNamespace(
                        benchmark_name="retry-sandbox-context",
                        contract=SimpleNamespace(name="test-agent"),
                        dataset=None,
                    ),
                ),
                benchmark_service=cast(Any, FakeBenchmarkService()),
                benchmark_id=row.benchmark,
                task_id="task-0",
                runtime=cast(Any, SimpleNamespace(logs=None)),
                org=cast(Any, object()),
                sandbox_provider_config=cast(Any, object()),
                creation_semaphore=cast(Any, object()),
                control=control,
                started_by_email=None,
            )

    assert result == {"task-0": {"ok": True}}
    retry_event = next(event for event in events if "exception" in event)
    retry_tags = cast(dict[str, str], retry_event.get("tags", {}))
    assert retry_tags == {"task_id": "task-0", "attempt_started_at": "2026-04-01T12:00:00+00:00"}
    assert "sandbox" not in retry_event.get("contexts", {})


@pytest.mark.description(
    "An unhandled task error tags the Sentry event and the log record with the stored `failure_category`."
)
@pytest.mark.asyncio
async def test_unhandled_task_error_tags_sentry_and_log_with_stored_category(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    events: list[Event] = []
    committed = AsyncMock()
    row = TaskState(
        id=uuid4(),
        org_id=uuid4(),
        task_id="task-0",
        benchmark=uuid4(),
        started_at=datetime(2026, 4, 1, 12, tzinfo=UTC),
        status=TaskStatus.IN_PROGRESS,
        eval_resume_state=None,
        credited_wall_deadline_at=None,
        task_breakdown=None,
        build_phase=None,
        evaluation_phase=None,
    )
    control = Mock()
    control.ref = DispatchRef(benchmark_id=row.benchmark, dispatch_id=uuid4())
    control.fail = committed

    async def body() -> dict[str, dict[str, object] | None]:
        raise SandboxSetupError("provider rejected the sandbox request")

    monitor_logger = task_monitor_module.logger
    monkeypatch.setattr(monitor_logger, "handlers", [*monitor_logger.handlers, caplog.handler])
    monkeypatch.setattr(monitor_logger, "propagate", False)

    with sentry_sdk.init(
        dsn="https://public@example.com/1",
        transport=events.append,
        default_integrations=False,
        before_send=_before_send(),
    ):
        task_monitor_module.logger.addHandler(caplog.handler)
        try:
            tracked = task_execution.TrackedTask(body(), control, row.started_at)
            await tracked.run(None, row)
        finally:
            task_monitor_module.logger.removeHandler(caplog.handler)

    stored_category = committed.await_args.args[0].failure.category
    assert stored_category == FailureCategory.INFRASTRUCTURE
    (exception_event,) = [event for event in events if "exception" in event]
    assert cast(dict[str, str], exception_event.get("tags", {}))["failure_category"] == stored_category.value
    (record,) = [r for r in caplog.records if "Task error was not handled" in r.getMessage()]
    assert getattr(record, "failure_category") == stored_category.value


@pytest.mark.description("The `failure_category` tag set for a run error is absent from the next Sentry event.")
def test_run_error_failure_category_tag_does_not_leak_to_later_events() -> None:
    events: list[Event] = []

    with sentry_sdk.init(
        dsn="https://public@example.com/1",
        transport=events.append,
        default_integrations=False,
        before_send=_before_send(),
    ):
        run_orchestration._capture_run_error(  # pyright: ignore[reportPrivateUsage]
            RuntimeError("runtime resolution failed"),
            UUID("00000000-0000-0000-0000-000000000811"),
            producer="tracker",
            operation="process_benchmark",
            category=FailureCategory.INFRASTRUCTURE,
        )
        sentry_sdk.capture_exception(RuntimeError("unrelated later failure in the same worker"))

    run_event, later_event = events
    assert cast(dict[str, str], run_event.get("tags", {}))["failure_category"] == "infrastructure"
    assert "failure_category" not in later_event.get("tags", {})


@pytest.mark.description(
    "HTTP requests attribute `org_id` and user identity in Sentry without leaking secrets or across requests."
)
@pytest.mark.parametrize(
    ("credentials_kwargs", "enrich_starter", "headers", "secret", "expected_user", "expected_email_tag"),
    [
        (
            {"tenant_name": "acme", "user_id": "user-123", "email": "Alice@Example.COM "},
            False,
            {"Authorization": "Bearer secret-jwt-token"},
            "secret-jwt-token",
            {"id": "user-123", "email": "alice@example.com"},
            "alice@example.com",
        ),
        (
            {"tenant_name": "acme", "access_key_id": "ak-machine-456"},
            False,
            {"x-api-key": "secret-api-key-value"},
            "secret-api-key-value",
            {"id": "ak-machine-456"},
            None,
        ),
        (
            {"tenant_name": "acme", "oidc_role": "runner"},
            False,
            {"Authorization": "Bearer oidc-secret-token"},
            "oidc-secret-token",
            {"id": "runner"},
            None,
        ),
        (
            {"tenant_name": "acme", "user_id": "user-789"},
            True,
            {"Authorization": "Bearer starter-jwt-token"},
            "starter-jwt-token",
            {"id": "user-789", "email": "bob@example.com"},
            "bob@example.com",
        ),
    ],
    ids=["user-with-email", "machine-key", "oidc-role", "starter-profile-enrichment"],
)
def test_http_sentry_user_attribution(
    monkeypatch: pytest.MonkeyPatch,
    credentials_kwargs: dict[str, Any],
    enrich_starter: bool,
    headers: dict[str, str],
    secret: str,
    expected_user: dict[str, str],
    expected_email_tag: str | None,
) -> None:
    events: list[Event] = []
    org_id = UUID("00000000-0000-0000-0000-000000000910")
    monkeypatch.setattr(identity_module, "_require_org", lambda _c, _s: SimpleNamespace(id=org_id, name="acme"))
    monkeypatch.setattr(
        identity_module.descope,
        "load_user_profile",
        lambda _user_id: SimpleNamespace(email="bob@example.com", name="Bob"),
    )

    app = FastAPI()

    @app.get("/auth-fail")
    async def _auth_fail() -> None:
        identity = await identity_module._identity_from_credentials(  # pyright: ignore[reportPrivateUsage]
            identity_module._Credentials(**credentials_kwargs),  # pyright: ignore[reportPrivateUsage]
            cast(Any, object()),
        )
        if enrich_starter:
            identity_module.get_current_starter(identity)
        raise RuntimeError("auth route failed")

    @app.get("/unauth-fail")
    async def _unauth_fail() -> None:
        raise RuntimeError("unauth route failed")

    with sentry_sdk.init(
        dsn="https://public@example.com/1",
        transport=events.append,
        default_integrations=False,
        send_default_pii=False,
        max_request_body_size="never",
        include_local_variables=False,
        before_send=_before_send(),
    ):
        client = TestClient(cast(Any, SentryAsgiMiddleware(app)), raise_server_exceptions=False)
        assert client.get("/auth-fail", headers=headers).status_code == 500
        assert client.get("/unauth-fail").status_code == 500

    auth_event, unauth_event = events
    auth_tags = cast(dict[str, str], auth_event.get("tags", {}))
    assert auth_event.get("user") == expected_user
    assert auth_tags.get("org_id") == str(org_id)
    assert auth_tags.get("user_email") == expected_email_tag
    assert secret not in json.dumps(auth_event)

    unauth_tags = cast(dict[str, str], unauth_event.get("tags", {}))
    assert unauth_event.get("user") is None
    assert "org_id" not in unauth_tags
    assert "user_email" not in unauth_tags


@pytest.mark.description(
    "Executor run and task scopes attribute `org_id` and starter identity from control metadata without leaking."
)
@pytest.mark.parametrize("scope_kind", ["task", "run"])
def test_executor_sentry_user_attribution(scope_kind: str) -> None:
    events: list[Event] = []
    org_id = UUID("00000000-0000-0000-0000-000000000920")
    benchmark_id = UUID("00000000-0000-0000-0000-000000000921")
    started_at = datetime(2026, 4, 1, 12, 0, tzinfo=UTC)
    start_request = StartBenchmarkRequest(
        benchmark_name="my-bench",
        sandbox_provider="daytona_v2",
        dataset="swebench",
        dataset_version="v2",
        model_keys="vals",
        contract=AgentContractRequest(
            name="my-agent",
            model="openai/gpt-5",
            agent_release=AgentReleaseSelection(reference="v1.2.3"),
            egress_allowlist=["api.openai.com"],
            secrets={"API_KEY": "secret-env-ref"},
        ),
    )

    async def execute_scope() -> None:
        if scope_kind == "task":
            task_row = TaskState(
                id=UUID("00000000-0000-0000-0000-000000000922"),
                org_id=org_id,
                benchmark=benchmark_id,
                task_id="task-attr",
                status=TaskStatus.IN_PROGRESS,
                started_at=started_at,
                eval_resume_state=None,
                credited_wall_deadline_at=None,
                task_breakdown=None,
                build_phase=None,
                evaluation_phase=None,
            )
            control = SimpleNamespace(
                read=AsyncMock(
                    return_value=TaskReadResponse(
                        task=task_row,
                        benchmark=BenchmarkState(
                            name="my-bench",
                            started_by_id="user-exec-1",
                            started_by_email="exec-user@example.com",
                            selected_project_gateway_secret_ref=None,
                            status=BenchmarkStatus.IN_PROGRESS,
                            concurrency=1,
                            contract_name="my-agent",
                        ),
                    )
                ),
                commit=AsyncMock(side_effect=RuntimeError("boom after read")),
            )
            with sentry_module.task_scope("task-attr", attempt_started_at=started_at.isoformat()):
                try:
                    await task_execution._process_task_attempt(  # pyright: ignore[reportPrivateUsage]
                        task_row=task_row,
                        start_benchmark_request=start_request,
                        benchmark_service=cast(Any, SimpleNamespace()),
                        benchmark_id=benchmark_id,
                        task_id="task-attr",
                        runtime=cast(Any, SimpleNamespace()),
                        task_logs=cast(Any, SimpleNamespace()),
                        org=OrgContext(id=org_id, name="acme", storage_key=None),
                        sandbox_provider_config=cast(Any, SimpleNamespace(type="daytona_v2")),
                        creation_semaphore=asyncio.Semaphore(1),
                        creation_state=cast(Any, SimpleNamespace()),
                        dependency_setup_recovery=cast(Any, SimpleNamespace()),
                        recovery_attempt=cast(Any, SimpleNamespace()),
                        control=cast(Any, control),
                        setup_service=cast(Any, SimpleNamespace()),
                        claimed_at=started_at,
                        previous_direct_phase=None,
                        on_direct_admission=lambda _phase: None,
                    )
                except Exception as exc:
                    sentry_module.capture_exception(exc)
            return

        snapshot = RunSnapshot(
            status=BenchmarkStatus.IN_PROGRESS,
            authority_current=True,
            concurrency=1,
            queue_pool_id=None,
            tasks=[],
            reserved_task_ids=[],
            org_id=org_id,
            org_name="acme",
            org_storage_key=None,
            benchmark_name="my-bench",
            custom_benchmark_service=None,
            benchmark_service_woken=False,
            arguments={},
            started_by_id="user-exec-1",
            started_by_email="exec-user@example.com",
        )
        run_control = SimpleNamespace(
            read_run_state=AsyncMock(return_value=snapshot),
            commit_run_error=AsyncMock(return_value=SimpleNamespace(committed=False, status=BenchmarkStatus.ERROR)),
            sweep_exit=AsyncMock(),
        )
        with sentry_sdk.isolation_scope():
            async with AsyncExitStack() as stack:
                await run_orchestration._process_benchmark(  # pyright: ignore[reportPrivateUsage]
                    start_request.model_dump(mode="json") | {"environment": "local"},
                    str(benchmark_id),
                    ["task-attr"],
                    None,
                    executor_dispatch_id="dispatch-attr",
                    run_control=cast(Any, run_control),
                    task_control=cast(Any, SimpleNamespace()),
                    queue_control=cast(Any, SimpleNamespace()),
                    stack=stack,
                )

    with sentry_sdk.init(
        dsn="https://public@example.com/1",
        transport=events.append,
        default_integrations=False,
        include_local_variables=False,
        before_send=_before_send(),
    ):
        asyncio.run(execute_scope())
        sentry_sdk.capture_exception(RuntimeError("outside executor scope"))

    scoped_event, outside_event = events
    scoped_tags = cast(dict[str, str], scoped_event.get("tags", {}))
    assert scoped_event.get("user") == {"id": "user-exec-1", "email": "exec-user@example.com"}
    assert scoped_tags.get("org_id") == str(org_id)
    assert scoped_tags.get("user_email") == "exec-user@example.com"
    assert scoped_tags.get("sandbox_provider") == "daytona_v2"
    assert scoped_tags.get("benchmark_name") == "my-bench"
    assert scoped_tags.get("agent_name") == "my-agent"
    assert scoped_tags.get("model") == "openai/gpt-5"
    assert scoped_tags.get("agent_release") == "v1.2.3"
    assert scoped_tags.get("dataset_name") == "swebench"
    assert scoped_tags.get("dataset_version") == "v2"
    assert scoped_tags.get("egress_mode") == "allowlist"
    assert scoped_tags.get("model_keys") == "vals"
    assert "secret-env-ref" not in json.dumps(scoped_event)
    assert "api.openai.com" not in json.dumps(scoped_event)

    outside_tags = cast(dict[str, str], outside_event.get("tags", {}))
    assert outside_event.get("user") is None
    assert "org_id" not in outside_tags
    assert "user_email" not in outside_tags
    assert "sandbox_provider" not in outside_tags


@pytest.mark.description(
    "Run context helper sets low-cardinality provider, dataset, and egress tags without leaking paths or lists."
)
@pytest.mark.parametrize(
    ("request_obj", "provider_override", "expected_tags", "absent_tags", "forbidden_substring"),
    [
        (
            StartBenchmarkRequest(
                benchmark_name="bench-a",
                sandbox_provider="daytona",
                dataset_ref=HostedDataset(benchmark="bench-a", dataset="hosted-ds", ref="v3"),
                model_keys="own",
                contract=AgentContractRequest(name="agent-a", model="anthropic/claude", install_egress="*"),
            ),
            "modal",
            {
                "benchmark_name": "bench-a",
                "agent_name": "agent-a",
                "sandbox_provider": "modal",
                "model": "anthropic/claude",
                "dataset_name": "hosted-ds",
                "dataset_version": "v3",
                "egress_mode": "open",
                "run_environment": "aws",
                "model_keys": "own",
            },
            ("agent_release", "environment"),
            None,
        ),
        (
            StartBenchmarkRequest(
                benchmark_name="bench-b",
                environment="local",
                sandbox_provider="vals_sandbox",
                dataset_ref=LocalDataset(kind="folder", path="/secret/local/path"),
                contract=AgentContractRequest(name="agent-b"),
            ),
            None,
            {
                "benchmark_name": "bench-b",
                "agent_name": "agent-b",
                "sandbox_provider": "vals_sandbox",
                "dataset_name": "folder",
                "egress_mode": "default",
                "run_environment": "local",
                "model_keys": "vals",
            },
            ("model", "agent_release", "dataset_version", "environment"),
            "/secret/local/path",
        ),
        (
            StartBenchmarkRequest(
                benchmark_name="bench-c",
                dataset="eval-ds",
                dataset_version="v1",
                contract=AgentContractRequest(name="agent-c", install_egress=["internal.example.com"]),
            ),
            None,
            {
                "benchmark_name": "bench-c",
                "agent_name": "agent-c",
                "sandbox_provider": "daytona",
                "dataset_name": "eval-ds",
                "dataset_version": "v1",
                "egress_mode": "allowlist",
                "run_environment": "aws",
                "model_keys": "vals",
            },
            ("model", "agent_release", "environment"),
            "internal.example.com",
        ),
    ],
    ids=["hosted-dataset-open-egress", "local-dataset-default-egress", "service-dataset-install-allowlist"],
)
def test_set_run_context_tags(
    request_obj: StartBenchmarkRequest,
    provider_override: str | None,
    expected_tags: dict[str, str],
    absent_tags: tuple[str, ...],
    forbidden_substring: str | None,
) -> None:
    events: list[Event] = []

    with sentry_sdk.init(
        dsn="https://public@example.com/1",
        transport=events.append,
        default_integrations=False,
        before_send=_before_send(),
    ):
        sentry_module.set_run_context(request_obj, sandbox_provider=provider_override)
        sentry_sdk.capture_exception(RuntimeError("run setup failure"))

    (event,) = events
    tags = cast(dict[str, str], event.get("tags", {}))
    for key, value in expected_tags.items():
        assert tags.get(key) == value
    for key in absent_tags:
        assert key not in tags
    if forbidden_substring is not None:
        assert forbidden_substring not in json.dumps(event)
