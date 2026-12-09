import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx
import pytest
from click.testing import CliRunner
from fastapi import FastAPI
from sqlmodel import Session, select
from tracker.database.models import Benchmark, ErrorResult, Task
from tracker.domain import BenchmarkStatus, FailureCategory, FailurePhase
from valkyrie.sdk import ValkyrieClient

from valkyrie.cli.main import cli


@pytest.mark.description(
    (
        "CLI JSON output matches real Tracker routes and database queries.\n"
        "\n"
        "Test cases:\n"
        "- Run list preserves database ordering, identity, score, and task counts.\n"
        "- Run status aggregates terminal task states through the batch endpoint.\n"
        "- Run fetch pairs the run with its launch metadata."
    )
)
def test_cli_reads_persisted_tracker_state(
    cli_runner: CliRunner,
    seeded_runs: tuple[Benchmark, Benchmark],
) -> None:
    running, finished = seeded_runs

    list_result = cli_runner.invoke(cli, ["run", "list", "--json"])
    assert list_result.exit_code == 0, list_result.output
    list_payload = json.loads(list_result.output)
    assert [run["id"] for run in list_payload["benchmarks"]] == [str(finished.id), str(running.id)]
    assert list_payload["benchmarks"][0]["final_score"] == 0.75
    counts = list_payload["benchmarks"][1]["task_state_counts"]
    assert {status: count for status, count in counts.items() if count} == {
        "ERROR": 1,
        "FINISHED": 1,
        "IN_PROGRESS": 1,
        "PENDING": 1,
    }

    status_result = cli_runner.invoke(
        cli,
        ["run", "show", str(running.id), str(finished.id), "--json"],
    )
    assert status_result.exit_code == 0, status_result.output
    status_payload = json.loads(status_result.output)
    assert [(run["id"], run["finished_tasks"]) for run in status_payload["entries"]] == [
        (str(running.id), 2),
        (str(finished.id), 1),
    ]

    fetch_result = cli_runner.invoke(cli, ["run", "show", str(running.id), "--json"])
    assert fetch_result.exit_code == 0, fetch_result.output
    fetch_payload = json.loads(fetch_result.output)
    arguments = fetch_payload["metadata"]["benchmark_arguments"]
    assert fetch_payload["run"]["benchmark_id"] == str(running.id)
    assert arguments["contract"]["name"] == "cli-agent"
    assert arguments["dataset"] == "verified"
    assert arguments["concurrency"] == 2


@pytest.mark.description("Read a queued task through CLI, SDK, real tracker routing, and database queries.")
def test_queue_status_reads_persisted_scheduler_state(
    cli_runner: CliRunner,
    seeded_runs: tuple[Benchmark, Benchmark],
    database_session: Session,
) -> None:
    running, _ = seeded_runs
    running.arguments = running.arguments.model_copy(update={"priority": 1, "queue_pool_id": "shared"})
    database_session.add(running)
    database_session.commit()

    result = cli_runner.invoke(cli, ["queue", "status", "--json"])

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["summary"] == {"waiting": 1, "building": 0, "in_progress": 1, "evaluating": 0}
    assert payload["pools"] == [{"pool_id": "shared", "waiting": 1, "provider": None, "capacity_domains": None}]
    assert payload["waiting_entries"][0]["benchmark_uuid"] == str(running.id)
    assert payload["waiting_entries"][0]["external_task_id"] == "pending"
    assert payload["waiting_entries"][0]["position"] == 1
    assert payload["waiting_entries"][0]["priority"] == 1
    assert payload["active_entries"][0]["status"] == "IN_PROGRESS"
    assert payload["waiting_capped"] is False
    assert payload["waiting_next_offset"] is payload["active_next_offset"] is None
    assert "must-not-leak" not in result.output

    for exhausted, remaining in (("waiting", "active"), ("active", "waiting")):
        page_result = cli_runner.invoke(cli, ["queue", "status", "--json", f"--{exhausted}-offset", "1"])

        assert page_result.exit_code == 0, page_result.output
        page = json.loads(page_result.output)
        assert page["summary"] == payload["summary"]
        assert page[f"{exhausted}_entries"] == []
        assert len(page[f"{remaining}_entries"]) == 1
        assert page["waiting_next_offset"] is page["active_next_offset"] is None


@pytest.mark.description("An out of range page parameter on `/scheduler/overview` returns 422 naming that parameter.")
@pytest.mark.parametrize(
    ("parameter", "value"),
    [(name, value) for name in ("waiting_limit", "active_limit") for value in ("0", "201")]
    + [(name, value) for name in ("waiting_offset", "active_offset") for value in ("-1", "1.5")],
)
async def test_queue_api_rejects_invalid_page_bounds(local_tracker_app: FastAPI, parameter: str, value: str) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=local_tracker_app), base_url="http://tracker.test"
    ) as client:
        response = await client.get("/scheduler/overview", params={parameter: value})

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", parameter]


@pytest.mark.description(
    "Error history on an errored run includes recovered tasks and give-ups across pages. "
    "Grading failures on the same attempt keep distinct IDs, even at the same timestamp."
)
def test_cli_reads_every_recorded_task_failure(
    cli_runner: CliRunner, seeded_runs: tuple[Benchmark, Benchmark], database_session: Session
) -> None:
    run, other_run = seeded_runs
    run.status = BenchmarkStatus.ERROR
    tasks = {task.task_id: task.id for task in database_session.exec(select(Task).where(Task.benchmark == run.id))}
    recorded_at = datetime(2026, 1, 1, 12, tzinfo=UTC)
    database_session.add_all(
        ErrorResult(
            id=UUID(int=500 - number),
            org_id=run.org_id,
            task=tasks["done"],
            created_at=recorded_at + timedelta(seconds=number // 2),
            attempt_id=f"attempt-{number // 2}",
            retry_scheduled=True,
            failed_attempt_number=1 + number % 2,
            error_type="BenchmarkServiceStreamError",
            cause_code="websocket_connection_closed",
            phase=FailurePhase.EVALUATION,
            category=FailureCategory.BENCHMARK_SERVICE,
            error_message="must-not-leak",
        )
        for number in reversed(range(500))
    )
    give_up = ErrorResult(
        org_id=run.org_id,
        task=tasks["error"],
        created_at=recorded_at.replace(hour=13),
        failed_attempt_number=4,
        error_message="Automatic retry limit (3) exhausted. must-not-leak",
    )
    database_session.add(give_up)
    database_session.commit()

    result = cli_runner.invoke(cli, ["run", "errors", str(run.id), "--history", "--json"])

    assert result.exit_code == 0, result.output
    assert "must-not-leak" not in result.stdout

    history = json.loads(result.stdout)
    assert history["benchmark_id"] == str(run.id)
    assert history["status"] == "ERROR"

    *retries, terminal = history["events"]
    assert [row["attempt_id"] for row in retries[:3]] == ["attempt-0", "attempt-0", "attempt-1"]
    assert [row["failed_attempt_number"] for row in retries[:2]] == [1, 2]
    assert [row["id"] for row in retries] == [str(UUID(int=number)) for number in range(500, 0, -1)]
    assert retries[0]["task_id"] == "done"
    assert retries[0]["task_status"] == "FINISHED"
    assert retries[0]["retry_scheduled"] is True
    assert retries[0]["category"] == "benchmark_service"
    assert retries[0]["phase"] == "evaluation"
    assert retries[0]["error_type"] == "BenchmarkServiceStreamError"
    assert retries[0]["cause_code"] == "websocket_connection_closed"
    assert datetime.fromisoformat(retries[0]["created_at"]) == recorded_at
    assert terminal["id"] == str(give_up.id)
    assert terminal["attempt_id"] is None
    assert terminal["task_status"] == "ERROR"
    assert terminal["retry_scheduled"] is False
    assert terminal["failed_attempt_number"] == 4
    assert terminal["category"] is terminal["phase"] is terminal["error_type"] is terminal["cause_code"] is None

    empty = cli_runner.invoke(cli, ["run", "errors", str(other_run.id), "--history", "--json"])

    assert empty.exit_code == 0, empty.output
    assert json.loads(empty.stdout)["events"] == []


@pytest.mark.description("CLI task commands show a run's tasks and their details.")
def test_cli_task_inspection(cli_runner: CliRunner, seeded_runs: tuple[Benchmark, Benchmark]) -> None:
    running, finished = seeded_runs
    result = cli_runner.invoke(
        cli,
        [
            "run",
            "tasks",
            str(running.id),
            "--status",
            "pending",
            "--search",
            "pend",
            "--sort",
            "task_id",
            "--limit",
            "1",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["total_count"] == 1
    assert [task["task_id"] for task in payload["tasks"]] == ["pending"]
    detail = cli_runner.invoke(cli, ["run", "task", str(finished.id), "complete", "--json"])
    assert detail.exit_code == 0, detail.output
    assert json.loads(detail.output)["evaluation_result"] == {"score": 1}
    missing = cli_runner.invoke(cli, ["run", "task", str(running.id), "missing"])
    assert missing.exit_code == 1
    assert "not found" in missing.output
    text = cli_runner.invoke(cli, ["run", "tasks", str(running.id), "--offset", "50"])
    assert text.exit_code == 0, text.output


@pytest.mark.description("CLI task commands return working artifact links.")
def test_cli_task_artifact_links(
    cli_runner: CliRunner, seeded_runs: tuple[Benchmark, Benchmark], agent_library: dict[str, bytes]
) -> None:
    _, finished = seeded_runs
    result = cli_runner.invoke(cli, ["run", "task", str(finished.id), "complete", "--links", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["agent_output_url"] is None
    text = cli_runner.invoke(cli, ["run", "task", str(finished.id), "complete"])
    assert text.exit_code == 0, text.output
    assert '"score": 1' in text.output


@pytest.mark.description("The SDK iterates every page of runs and tasks.")
async def test_sdk_iterates_run_and_task_pages(
    seeded_runs: tuple[Benchmark, Benchmark], local_tracker_app: FastAPI
) -> None:
    from valkyrie.sdk import FetchBenchmarksRequest, FetchTasksRequest

    running, finished = seeded_runs
    request = FetchBenchmarksRequest(limit=1)
    async with ValkyrieClient(transport=httpx.ASGITransport(app=local_tracker_app)) as client:
        runs = [run async for run in client.runs.iter(request)]
        tasks = [
            task async for task in client.benchmarks.iter_tasks(running.id, FetchTasksRequest(limit=1, sort="task_id"))
        ]
        skipped = [
            task
            async for task in client.benchmarks.iter_tasks(
                running.id, FetchTasksRequest(limit=1, offset=2, sort="task_id")
            )
        ]
    assert {run.id for run in runs} == {running.id, finished.id}
    assert len(tasks) == 4
    assert len({task.id for task in tasks}) == 4
    assert [task.id for task in skipped] == [task.id for task in tasks[2:]]
    assert request.cursor is None


@pytest.mark.description("The SDK lists the filters available for runs.")
async def test_sdk_discovers_run_filters(seeded_runs: tuple[Benchmark, Benchmark], local_tracker_app: FastAPI) -> None:
    async with ValkyrieClient(transport=httpx.ASGITransport(app=local_tracker_app)) as client:
        result = await client.runs.filter_options()
    assert result.model_dump(mode="json") == {
        "benchmark_names": ["swebench", "terminalbench"],
        "agent_names": ["cli-agent", "review-agent"],
        "models": ["openai/gpt-5"],
        "datasets": ["default", "verified"],
        "started_by_emails": ["reviewer@example.com", "runner@example.com"],
    }
