import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from click.testing import CliRunner, Result
from valkyrie.sdk.models import (
    BenchmarkStatus,
    FailureCategory,
    FinalViewResponse,
    RunErrorHistoryPage,
    TaskErrorEvent,
    TaskStatus,
)

from valkyrie.cli.main import cli
from valkyrie.cli.run.errors import errors
from valkyrie.palette import status_label

from tests.unit.cli.conftest import MockTracker
from tests.unit.cli.factories import make_final_view, ok


def invoke_with_tracker(tracker: MockTracker, response: FinalViewResponse, *args: str) -> Result:
    tracker.reply("GET", "/retrieve-results", ok(response))
    return CliRunner().invoke(errors, [str(response.benchmark_id), *args])


@pytest.mark.description("Text errors group identical messages without writing files.")
def test_errors_text_groups_identical_messages_without_writing_files(tracker: MockTracker) -> None:
    run_id = uuid4()
    shared_message = "Required output artifact was not produced."
    task_errors = {f"task-{index:03}": shared_message for index in range(100)}
    task_errors["other-task"] = "Evaluator returned an invalid response."
    tracker.reply("GET", "/retrieve-results", ok(make_final_view(run_id, task_errors=task_errors)))
    runner = CliRunner()

    with runner.isolated_filesystem():
        result = runner.invoke(errors, [str(run_id)])
        assert list(Path.cwd().iterdir()) == []

    assert result.exit_code == 0, result.output
    assert "Run Errors" in result.stdout
    assert "Stored run error" in result.stdout
    assert "Task errors (101 tasks, 2 distinct messages)" in result.stdout
    assert "[100 tasks]" in result.stdout
    assert result.stdout.count(shared_message) == 1
    assert "task-000" in result.stdout
    assert "task-004" in result.stdout
    assert "task-005" not in result.stdout
    assert "(+95 more)" in result.stdout
    (request,) = tracker.requests
    assert dict(request.url.params) == {"benchmark_id": str(run_id), "s3": "false"}


@pytest.mark.description("Text errors handle run, task, and empty states.")
@pytest.mark.parametrize(
    ("error_message", "task_errors", "status", "expected", "unexpected"),
    [
        ("Run failed before task execution.", None, BenchmarkStatus.ERROR, "Stored run error", "Task errors ("),
        ("Previous attempt failed.", None, BenchmarkStatus.IN_PROGRESS, "Stored run error", "Task errors ("),
        (None, {"task-a": "Task failed."}, BenchmarkStatus.FINISHED, "Task errors (1 task", "Stored run error"),
        (None, None, BenchmarkStatus.ERROR, "No current error messages recorded.", "Stored run error"),
    ],
)
def test_errors_text_handles_run_task_and_empty_states(
    tracker: MockTracker,
    error_message: str | None,
    task_errors: dict[str, str] | None,
    status: BenchmarkStatus,
    expected: str,
    unexpected: str,
) -> None:
    run_id = uuid4()
    result = invoke_with_tracker(
        tracker, make_final_view(run_id, status=status, error_message=error_message, task_errors=task_errors)
    )

    assert result.exit_code == 0, result.output
    assert expected in result.stdout
    assert unexpected not in result.stdout
    assert status_label(status.value) in result.stdout


@pytest.mark.description("Text errors keep empty messages.")
def test_errors_text_preserves_empty_messages(tracker: MockTracker) -> None:
    result = invoke_with_tracker(tracker, make_final_view(uuid4(), error_message="", task_errors={"task-a": ""}))

    assert result.exit_code == 0, result.output
    assert result.stdout.count("(empty error message)") == 2


@pytest.mark.description("Text errors show only the exception summary unless `-v` asks for full tracebacks.")
def test_errors_text_only_shows_traceback_when_verbose(tracker: MockTracker) -> None:
    response = make_final_view(
        uuid4(),
        task_errors={"alpha": "Traceback (most recent call last):\n  pool.py:13\nSandboxSetupError: image not found\n"},
    )

    brief = invoke_with_tracker(tracker, response)
    tracker.reply("GET", "/retrieve-results", ok(response))
    full = CliRunner().invoke(cli, ["-v", "run", "errors", str(response.benchmark_id)])

    assert brief.exit_code == full.exit_code == 0
    assert "SandboxSetupError: image not found" in brief.stdout
    assert "pool.py:13" not in brief.stdout
    assert "pool.py:13" in full.stdout


@pytest.mark.description("Text errors strip terminal control characters.")
def test_errors_text_sanitizes_terminal_controls(tracker: MockTracker) -> None:
    unsafe_message = "\x1b]8;;https://example.invalid\x07click\x1b]8;;\x07\rrewritten\nnext\tline\u202e"
    response = make_final_view(uuid4(), error_message=unsafe_message, task_errors={"task\x1b[31m": "boom\b"})

    result = invoke_with_tracker(tracker, response)

    assert result.exit_code == 0, result.output
    for control in ("\x1b", "\x07", "\r", "\b", "\t", "\u202e"):
        assert control not in result.stdout
    assert "\\x1b" in result.stdout
    assert "\\x07" in result.stdout
    assert "\\r" in result.stdout
    assert "\\u202e" in result.stdout
    assert "next    line" in result.stdout


@pytest.mark.description("JSON errors print the SDK `FinalViewResponse` with every task's error and category.")
@pytest.mark.parametrize("task_errors", [{"task-b": "task failed\n\x1b[31mred", "task-a": "another failure"}, None])
def test_errors_json_prints_the_sdk_final_view(tracker: MockTracker, task_errors: dict[str, str] | None) -> None:
    response = make_final_view(
        uuid4(),
        error_message=None,
        task_errors=task_errors,
        task_failure_categories={"task-b": FailureCategory.AGENT} if task_errors else None,
    )

    result = invoke_with_tracker(tracker, response, "--json")

    assert result.exit_code == 0, result.output
    assert len(result.stdout.splitlines()) == 1
    assert "\x1b" not in result.stdout
    assert json.loads(result.stdout) == response.model_dump(mode="json")


@pytest.mark.description("Task error history requires `--json`.")
@pytest.mark.usefixtures("tracker")
def test_history_requires_json(cli_runner: CliRunner) -> None:
    result = cli_runner.invoke(errors, [str(uuid4()), "--history"])

    assert result.exit_code == 2
    assert "--json" in result.stderr


@pytest.mark.description(
    "An invalid or unavailable error history fails without exposing the response body, even with `-v`."
)
@pytest.mark.parametrize("status", [404, 500, 200])
def test_history_requires_a_supported_response(tracker: MockTracker, cli_runner: CliRunner, status: int) -> None:
    run_id = uuid4()
    tracker.reply(
        "GET", f"/benchmarks/{run_id}/error-history", httpx.Response(status, json={"detail": "must-not-leak"})
    )

    result = cli_runner.invoke(cli, ["-v", "run", "errors", str(run_id), "--history", "--json"])

    assert result.exit_code == 1
    assert not result.stdout
    assert "must-not-leak" not in result.output


@pytest.mark.description("The CLI stops at a conflicting second page without printing partial task error history.")
@pytest.mark.parametrize("conflict", ["duplicate", "run", "status", "task_status", "empty", "offset"])
def test_history_rejects_inconsistent_pages(tracker: MockTracker, cli_runner: CliRunner, conflict: str) -> None:
    event = TaskErrorEvent(
        id=uuid4(),
        task_id="task",
        task_status=TaskStatus.ERROR,
        attempt_id=None,
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        retry_scheduled=True,
        failed_attempt_number=None,
        error_type=None,
        cause_code=None,
        phase=None,
        category=None,
    )
    first = RunErrorHistoryPage(benchmark_id=uuid4(), status=BenchmarkStatus.ERROR, events=[event], next_offset=1)
    next_event = event if conflict == "duplicate" else event.model_copy(update={"id": uuid4()})
    if conflict == "task_status":
        next_event.task_status = TaskStatus.FINISHED
    second = RunErrorHistoryPage(
        benchmark_id=uuid4() if conflict == "run" else first.benchmark_id,
        status=BenchmarkStatus.FINISHED if conflict == "status" else first.status,
        events=[] if conflict == "empty" else [next_event],
        next_offset=3 if conflict == "offset" else None,
    )
    tracker.reply("GET", f"/benchmarks/{first.benchmark_id}/error-history", ok(first), ok(second))

    result = cli_runner.invoke(errors, [str(first.benchmark_id), "--history", "--json"])

    assert result.exit_code == 1
    assert not result.stdout
    assert [request.url.params["offset"] for request in tracker.requests] == ["0", "1"]


@pytest.mark.description("Text errors label each group with its category.")
def test_errors_text_labels_groups_with_category(tracker: MockTracker) -> None:
    response = make_final_view(
        uuid4(),
        error_message=None,
        task_errors={"task-a": "sandbox setup failed", "task-b": "legacy failure"},
        task_failure_categories={"task-a": FailureCategory.INFRASTRUCTURE},
    )

    result = invoke_with_tracker(tracker, response)

    assert result.exit_code == 0, result.output
    assert "[1 task, infrastructure] task-a" in result.stdout
    assert "[1 task] task-b" in result.stdout
