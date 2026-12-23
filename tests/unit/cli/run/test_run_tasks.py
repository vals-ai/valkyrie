from __future__ import annotations

import pytest
import json
from datetime import datetime, timedelta, timezone
from uuid import UUID

import httpx
from click.testing import CliRunner
from valkyrie.sdk.models import (
    ExecutionOutcome,
    FailureCategory,
    GradingOutcome,
    TaskStatus,
    TasksResponse,
    TaskSummary,
)

from valkyrie.cli.run.tasks import tasks

from tests.unit.cli.conftest import MockTracker

RUN_ID = UUID(int=811)


def _summary(index: int, *, error: str | None = None, category: FailureCategory | None = None) -> TaskSummary:
    return TaskSummary(
        id=UUID(int=index + 1),
        task_id=f"task-{index}",
        status=TaskStatus.ERROR if error else TaskStatus.FINISHED,
        started_at=datetime(2026, 9, 17, 12, tzinfo=timezone.utc),
        finished_at=None,
        error_message=error,
        failure_category=category,
    )


def _invoke(tracker: MockTracker, response: TasksResponse, *arguments: str):
    tracker.reply("GET", f"/benchmarks/{RUN_ID}/tasks", httpx.Response(200, json=response.model_dump(mode="json")))
    return CliRunner().invoke(tasks, [str(RUN_ID), *arguments])


@pytest.mark.description("The task table shows errors and pending admission waits under Reason.")
def test_tasks_text_shows_category_column_and_blank_for_legacy_rows(tracker: MockTracker) -> None:
    pending = _summary(3).model_copy(update={"status": TaskStatus.PENDING, "admission_wait_reason": "quota wait"})
    timed_out = _summary(2)
    timed_out.execution_outcome = ExecutionOutcome.TIMEOUT
    timed_out.grading_outcome = GradingOutcome.GRADED
    timed_out.score = 0.0
    response = TasksResponse(
        tasks=[
            _summary(0, error="Agent command failed with exit code 2", category=FailureCategory.AGENT),
            _summary(1, error="legacy failure"),
            timed_out,
            pending,
        ],
        total_count=4,
    )

    result = _invoke(tracker, response)

    assert result.exit_code == 0, result.output
    header, *body = [line for line in result.output.splitlines() if line.strip()]
    assert header.split() == ["Task", "Status", "Outcome", "Category", "Reason", "Started", "Last", "log", "Finished"]
    assert "Timed out · Graded · 0.00" in next(line for line in body if line.startswith("task-2"))
    category_start = header.index("Category")
    reason_start = header.index("Reason")
    rows = {line.split()[0]: line[category_start:reason_start].strip() for line in body if line.startswith("task-")}
    assert rows == {"task-0": "agent", "task-1": "", "task-2": "", "task-3": ""}
    assert "quota wait" in next(line for line in body if line.startswith("task-3"))
    assert "Agent command failed with exit code 2" in result.output
    assert all(line.rstrip().endswith("-") for line in body if line.startswith("task-"))


@pytest.mark.description("JSON tasks include the failure category.")
def test_tasks_json_emits_failure_category(tracker: MockTracker) -> None:
    response = TasksResponse(
        tasks=[_summary(0, error="sandbox lost", category=FailureCategory.INFRASTRUCTURE), _summary(1)],
        total_count=2,
    )

    result = _invoke(tracker, response, "--json")

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert [task["failure_category"] for task in payload["tasks"]] == ["infrastructure", None]


@pytest.mark.description("Task listings sort by the last log and show an age in text or a timestamp in JSON.")
@pytest.mark.parametrize("arguments", [(), ("--json",)])
def test_tasks_last_log(tracker: MockTracker, arguments: tuple[str, ...]) -> None:
    last_log_at = datetime.now(timezone.utc) - timedelta(minutes=3)
    task = _summary(0)
    task.last_log_at = last_log_at
    response = TasksResponse(tasks=[task, _summary(1)], total_count=2)

    result = _invoke(tracker, response, "--sort", "last_log_at", *arguments)

    assert result.exit_code == 0, result.output
    assert tracker.requests[0].url.params["sort"] == "last_log_at"
    if arguments:
        assert [row["last_log_at"] for row in json.loads(result.output)["tasks"]] == [last_log_at.isoformat(), None]
    else:
        assert "Last log" in result.output
        assert "3m ago" in result.output
