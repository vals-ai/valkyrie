import asyncio
import json
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from uuid import UUID

import httpx
import pytest
from click.testing import CliRunner
from valkyrie.sdk import ValkyrieClient
from valkyrie.sdk.models import (
    BenchmarkStatus,
    FetchBenchmarkMetadataResponse,
    ProjectResponse,
    AgentReleaseSelection,
    RunBudgetStatus,
    SpendType,
    TaskStatus,
)

from valkyrie.sdk.models.runs import AgentExecutionAttempt

from valkyrie.cli.run.fetch import show as fetch
from valkyrie.cli.run.progress import stream_benchmark_status

from tests.unit.cli.conftest import MockTracker
from tests.unit.cli.factories import make_fetch_metadata, make_fetch_response, run_stream, serve_run

_RUN_ID = UUID("123e4567-e89b-12d3-a456-426614174000")
_SECRETS = ("MODEL_API_KEY", "classified-secret-name", "temperature")
_PROJECT = ProjectResponse(
    id=UUID("11111111-1111-4111-8111-111111111111"),
    handle="google-report-xyz",
    name="Google Report XYZ",
    spend_type=SpendType.CUSTOMER,
    subcategory="report",
    customer="google",
    extra_tags={"engagement": "q4"},
    created_at=datetime(2026, 10, 21, 18, 0, tzinfo=timezone.utc),
    created_by_email="researcher@vals.ai",
)


def _tagged_metadata() -> FetchBenchmarkMetadataResponse:
    return make_fetch_metadata(_RUN_ID).model_copy(update={"project": _PROJECT})


def _records(output: str) -> list[dict[str, object]]:
    return [json.loads(line) for line in output.splitlines()]


@pytest.mark.description("Text fetch tells the operator why Budget is holding the run.")
def test_show_budget_wait(tracker: MockTracker, cli_runner: CliRunner) -> None:
    reason = "Model Budget unreachable"
    serve_run(
        tracker, make_fetch_response(_RUN_ID, admission_wait_reason=reason), metadata=make_fetch_metadata(_RUN_ID)
    )

    result = cli_runner.invoke(fetch, [str(_RUN_ID)])

    assert result.exit_code == 0, result.output
    assert f"Waiting {reason}" in " ".join(result.output.split())


@pytest.mark.description("JSON snapshots retain release identities and regrade fields but omit saved configuration.")
@pytest.mark.parametrize("output_format", ["json", "jsonl"])
def test_fetch_json_prints_the_sdk_run_snapshot(
    tracker: MockTracker, cli_runner: CliRunner, output_format: str
) -> None:
    regraded_from = UUID(int=7)
    run = make_fetch_response(_RUN_ID).model_copy(
        update={"regraded_from_run_id": regraded_from, "regrade_skipped_task_ids": ["task-9"]}
    )
    metadata = _tagged_metadata()
    release = AgentReleaseSelection(
        reference="release-1",
        archive_sha256="a" * 64,
        prescribed_configuration={"endpoint": "https://user:private-value@example.test"},
        overrides={"payload": "private-value"},
    )
    metadata.benchmark_arguments.contract.agent_release = release
    metadata.benchmark_arguments.contract.kwargs["payload"] = "private-value"
    metadata.benchmark_arguments.agent_attempts = [
        AgentExecutionAttempt(
            dispatch_id="dispatch-1",
            agent_release=release.model_dump(),
            effective_configuration={"payload": "private-value"},
            task_ids=["task-1"],
            results={"output": "private-value"},
            final_evaluation={"output": "private-value"},
        )
    ]
    serve_run(tracker, run, metadata=metadata, stream=run_stream(run))

    args = [str(_RUN_ID), *([] if output_format == "text" else [f"--{output_format}"])]
    if output_format == "jsonl":
        args.append("--follow")
    result = cli_runner.invoke(fetch, args)

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output.splitlines()[0])
    assert set(payload) == {"run", "metadata"}
    assert payload["run"]["regraded_from_run_id"] == str(regraded_from)
    arguments = payload["metadata"]["benchmark_arguments"]
    assert arguments["contract"]["model"] == "openai/gpt-5"
    assert arguments["contract"]["agent_release"] == {"reference": "release-1", "archive_sha256": "a" * 64}
    assert arguments["agent_attempts"][0]["agent_release"] == arguments["contract"]["agent_release"]
    assert "private-value" not in result.output
    assert "effective_configuration" not in result.output


@pytest.mark.description("Non-finite scores print as null, and unavailable metadata prints as null instead of failing.")
@pytest.mark.parametrize(
    ("final_score", "metadata_available"),
    [(None, True), (float("nan"), True), (float("inf"), True), (float("-inf"), True), (None, False)],
)
def test_fetch_json_outputs_one_clean_object(
    tracker: MockTracker, cli_runner: CliRunner, final_score: float | None, metadata_available: bool
) -> None:
    metadata = make_fetch_metadata(_RUN_ID) if metadata_available else None
    serve_run(tracker, make_fetch_response(_RUN_ID, final_score=final_score), metadata=metadata)
    if not metadata_available:
        tracker.reply("GET", f"/fetch-benchmark-metadata/{_RUN_ID}", httpx.Response(404, json={"detail": "missing"}))

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--json"])

    assert result.exit_code == 0, result.output
    assert not any(token in result.output for token in ("\x1b", "NaN", "Infinity"))
    payload = json.loads(result.output)
    assert payload["run"]["benchmark_id"] == str(_RUN_ID)
    assert payload["run"]["final_score"] is None
    assert (payload["metadata"] is not None) is metadata_available


@pytest.mark.description(
    "Text fetch shows the agent, model, dataset, starter, and concurrency from the run's metadata."
)
def test_fetch_text_shows_the_runs_launch_details(tracker: MockTracker, cli_runner: CliRunner) -> None:
    serve_run(tracker, make_fetch_response(_RUN_ID), metadata=make_fetch_metadata(_RUN_ID))

    result = cli_runner.invoke(fetch, [str(_RUN_ID)])

    assert result.exit_code == 0, result.output
    for line in (
        "Agent mini_sweagent",
        "Model openai/gpt-5",
        "Dataset verified",
        "Started by runner@vals.ai",
        "Concurrency 20",
    ):
        assert line in " ".join(result.output.split())
    assert not any(secret in result.output for secret in _SECRETS)


@pytest.mark.description("Text fetch shows uncapped concurrency for a run paced by Model Budget.")
def test_fetch_shows_uncapped_budget_concurrency(tracker: MockTracker, cli_runner: CliRunner) -> None:
    serve_run(
        tracker,
        make_fetch_response(_RUN_ID, model_budget_uncapped=True),
        metadata=make_fetch_metadata(_RUN_ID),
    )

    result = cli_runner.invoke(fetch, [str(_RUN_ID)])

    assert result.exit_code == 0, result.output
    assert "Concurrency uncapped (Model Budget)" in " ".join(result.output.split())


@pytest.mark.description("Text fetch shows the run's project.")
@pytest.mark.parametrize(
    ("metadata", "spend_line"),
    [
        (_tagged_metadata(), "Spend customer · google-report-xyz · report · google · engagement=q4"),
        (make_fetch_metadata(_RUN_ID), "Spend untagged"),
        (None, "Spend unavailable"),
    ],
    ids=["tagged", "untagged", "metadata-unavailable"],
)
def test_fetch_text_shows_the_runs_project(
    tracker: MockTracker,
    cli_runner: CliRunner,
    metadata: FetchBenchmarkMetadataResponse | None,
    spend_line: str,
) -> None:
    serve_run(tracker, make_fetch_response(_RUN_ID), metadata=metadata)

    result = cli_runner.invoke(fetch, [str(_RUN_ID)])

    assert result.exit_code == 0, result.output
    assert spend_line in " ".join(result.output.split())


@pytest.mark.description("Text fetch shows escape characters in project fields as visible `\\x1b` text.")
def test_fetch_text_escapes_terminal_control_characters_in_the_project(
    tracker: MockTracker, cli_runner: CliRunner
) -> None:
    hostile = _PROJECT.model_copy(update={"handle": "Blog\x1b[2K", "extra_tags": {"note": "a\x1b[1Ab"}})
    metadata = make_fetch_metadata(_RUN_ID).model_copy(update={"project": hostile})
    serve_run(tracker, make_fetch_response(_RUN_ID), metadata=metadata)

    result = cli_runner.invoke(fetch, [str(_RUN_ID)])

    assert result.exit_code == 0, result.output
    assert "\x1b" not in result.output
    assert "Blog\\x1b[2K" in result.output
    assert "note=a\\x1b[1Ab" in result.output


@pytest.mark.description("JSON fetch includes the run's project.")
@pytest.mark.parametrize(
    ("metadata", "project"),
    [
        (
            _tagged_metadata(),
            {
                "id": "11111111-1111-4111-8111-111111111111",
                "handle": "google-report-xyz",
                "name": "Google Report XYZ",
                "spend_type": "customer",
                "subcategory": "report",
                "customer": "google",
                "extra_tags": {"engagement": "q4"},
                "created_at": "2026-10-21T18:00:00+00:00",
                "created_by_email": "researcher@vals.ai",
                "archived_at": None,
            },
        ),
        (make_fetch_metadata(_RUN_ID), None),
    ],
    ids=["tagged", "untagged"],
)
def test_fetch_json_carries_the_runs_project(
    tracker: MockTracker,
    cli_runner: CliRunner,
    metadata: FetchBenchmarkMetadataResponse,
    project: dict[str, object] | None,
) -> None:
    serve_run(tracker, make_fetch_response(_RUN_ID), metadata=metadata)

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["metadata"]["project"] == project


@pytest.mark.description("JSONL fetch writes the `RunSnapshot`, then each SDK stream event through the final one.")
@pytest.mark.parametrize(
    ("status", "exit_code"),
    [(BenchmarkStatus.FINISHED, 0), (BenchmarkStatus.STOPPED, 0), (BenchmarkStatus.ERROR, 1)],
)
def test_fetch_jsonl_terminal_snapshot_includes_the_complete_event(
    tracker: MockTracker, cli_runner: CliRunner, status: BenchmarkStatus, exit_code: int
) -> None:
    serve_run(tracker, make_fetch_response(_RUN_ID, status=status), stream=AssertionError("unexpected stream"))

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow", "--jsonl"])

    assert result.exit_code == exit_code, result.output
    records = _records(result.stdout)
    run = records[0]["run"]
    assert isinstance(run, dict)
    assert run["details"]["status"] == status.value
    assert records[1:] == [{"event": "complete", "run": None, "detail": None}]
    assert len(tracker.requests) == 2


@pytest.mark.description("Text fetch prints the score with no unit, on a 0 to 1 or a 0 to 100 scale.")
@pytest.mark.parametrize(("final_score", "text"), [(1.0, "1.00"), (0.513, "0.51"), (88.89, "88.89")])
def test_show_prints_score_without_unit(
    tracker: MockTracker, cli_runner: CliRunner, final_score: float, text: str
) -> None:
    serve_run(tracker, make_fetch_response(_RUN_ID, final_score=final_score), metadata=make_fetch_metadata(_RUN_ID))

    result = cli_runner.invoke(fetch, [str(_RUN_ID)])

    assert result.exit_code == 0, result.output
    [line] = [line for line in result.output.splitlines() if "Final score" in line]
    assert line.split()[-1] == text


@pytest.mark.description("JSONL fetch writes the `RunSnapshot`, then each SDK stream event through the final one.")
def test_fetch_jsonl_writes_the_snapshot_then_sdk_stream_events(tracker: MockTracker, cli_runner: CliRunner) -> None:
    finished = make_fetch_response(_RUN_ID, status=BenchmarkStatus.FINISHED, finished_tasks=4, final_score=75.0)
    serve_run(tracker, make_fetch_response(_RUN_ID), stream=run_stream(finished), metadata=make_fetch_metadata(_RUN_ID))

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow", "--jsonl"])

    assert result.exit_code == 0, result.output
    assert "\x1b" not in result.output
    records = _records(result.output)
    assert set(records[0]) == {"run", "metadata"}
    assert [record["event"] for record in records[1:]] == ["update", "complete"]
    update = records[1]["run"]
    assert isinstance(update, dict)
    assert update["details"]["status"] == "FINISHED"
    assert update["final_score"] == 75.0


@pytest.mark.description("JSONL fetch ends on the stream's own final event. A body without one exits 1.")
@pytest.mark.parametrize(
    ("stream", "events", "exit_code"),
    [
        (run_stream(make_fetch_response(_RUN_ID, status=BenchmarkStatus.ERROR)), ["update", "complete"], 1),
        (run_stream(end="error"), ["error"], 1),
        (run_stream(end="disconnect"), ["disconnect"], 0),
        (KeyboardInterrupt(), [], 0),
        (run_stream(end=None), ["update"], 1),
    ],
    ids=["errored-run", "error-event", "disconnect", "ctrl-c", "body-ends-early"],
)
def test_fetch_jsonl_ends_on_the_streams_final_event(
    tracker: MockTracker,
    cli_runner: CliRunner,
    stream: httpx.Response | BaseException,
    events: list[str],
    exit_code: int,
) -> None:
    if isinstance(stream, httpx.Response) and events == ["update"]:
        stream = run_stream(make_fetch_response(_RUN_ID), end=None)
    serve_run(tracker, make_fetch_response(_RUN_ID), stream=stream, metadata=make_fetch_metadata(_RUN_ID))

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow", "--jsonl"])

    assert result.exit_code == exit_code
    records = _records(result.stdout)
    assert set(records[0]) == {"run", "metadata"}
    assert [record["event"] for record in records[1:]] == events
    assert ("ended without a terminal event" in result.stderr) is (events == ["update"])


@pytest.mark.description("Ctrl+C before the stream starts aborts with a nonzero exit and no records.")
def test_fetch_jsonl_interrupted_before_streaming_aborts(tracker: MockTracker, cli_runner: CliRunner) -> None:
    serve_run(tracker, make_fetch_response(_RUN_ID), stream=run_stream(), metadata=make_fetch_metadata(_RUN_ID))
    tracker.reply("GET", f"/fetch-benchmark-metadata/{_RUN_ID}", KeyboardInterrupt())

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow", "--jsonl"])

    assert result.exit_code == 1
    assert _records(result.stdout) == []


@pytest.mark.description("A cancelled JSONL run stream stops after the records it already wrote and stays cancelled.")
async def test_cancelled_run_stream_stays_cancelled(tracker: MockTracker, capsys: pytest.CaptureFixture[str]) -> None:
    streaming = asyncio.Event()

    async def endless_stream() -> AsyncIterator[bytes]:
        yield f"data: {json.dumps(make_fetch_response(_RUN_ID).model_dump(mode='json'))}\n\n".encode()
        streaming.set()
        await asyncio.Event().wait()

    stream = httpx.Response(200, content=endless_stream(), headers={"content-type": "text/event-stream"})
    serve_run(tracker, make_fetch_response(_RUN_ID), stream=stream, metadata=make_fetch_metadata(_RUN_ID))

    async with ValkyrieClient() as client:
        following = asyncio.create_task(stream_benchmark_status(client, _RUN_ID, output_format="jsonl"))
        await streaming.wait()
        following.cancel()
        with pytest.raises(asyncio.CancelledError):
            await following

    records = _records(capsys.readouterr().out)
    assert [record.get("event") for record in records] == [None, "update"]


@pytest.mark.description("A live run that ends ERROR prints the failure, even though the stream's event is `complete`.")
def test_connected_text_shows_identity_then_the_errored_outcome(tracker: MockTracker, cli_runner: CliRunner) -> None:
    error_message = "No tasks were completed successfully.\n- 4/4 tasks: Secret error"
    errored = make_fetch_response(
        _RUN_ID, status=BenchmarkStatus.ERROR, task_breakdown={TaskStatus.ERROR: 4}, error_message=error_message
    )
    serve_run(tracker, make_fetch_response(_RUN_ID), stream=run_stream(errored), metadata=make_fetch_metadata(_RUN_ID))

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow"])

    assert result.exit_code == 1, result.output
    assert result.stdout == ""
    assert "Run details" in result.output
    assert all(value in result.output for value in ("mini_sweagent", "openai/gpt-5", "verified", "runner@vals.ai"))
    assert not any(secret in result.output for secret in _SECRETS)
    assert "✗ Run errored." in result.output
    assert "✓ Run completed!" not in result.output
    assert f"Error: {error_message}" in result.output


@pytest.mark.description(
    "Fetching a finished run with `--follow` prints its status and main error once, without opening a stream."
)
def test_connected_fetch_of_a_finished_run_prints_its_status_without_streaming(
    tracker: MockTracker, cli_runner: CliRunner
) -> None:
    errored = make_fetch_response(_RUN_ID, status=BenchmarkStatus.ERROR, error_message="Dominant task error")
    serve_run(tracker, errored, metadata=make_fetch_metadata(_RUN_ID))

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow"])

    assert result.exit_code == 1, result.output
    assert result.stdout == ""
    assert "Run status" in result.output
    assert "Error: Dominant task error" in result.output
    assert "Streaming run updates" not in result.output
    assert all(request.url.params.get("connect") is None for request in tracker.requests)


@pytest.mark.description("Fetching an active run with `--follow` shows its spend line in the run details.")
@pytest.mark.parametrize(
    ("metadata", "spend_line"),
    [
        (_tagged_metadata(), "customer · google-report-xyz · report · google · engagement=q4"),
        (make_fetch_metadata(_RUN_ID), "untagged"),
    ],
    ids=["tagged", "untagged"],
)
def test_connected_fetch_of_an_active_run_shows_the_runs_project(
    tracker: MockTracker, cli_runner: CliRunner, metadata: FetchBenchmarkMetadataResponse, spend_line: str
) -> None:
    finished = make_fetch_response(_RUN_ID, status=BenchmarkStatus.FINISHED)
    serve_run(tracker, make_fetch_response(_RUN_ID), stream=run_stream(finished), metadata=metadata)

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow"])

    assert result.exit_code == 0, result.output
    assert "Run details" in result.output
    assert "Spend" in result.output
    assert spend_line in " ".join(result.output.split())


@pytest.mark.description("Run progress shows the Budget snapshot from the stream only while Budget is on.")
@pytest.mark.parametrize(
    ("waiting", "reason", "line"),
    [
        (12, "waiting for room on the quota", "2.1M/2.8M TPM · 34 holding quota · 12 waiting (no room)"),
        (
            0,
            "Model Budget quota paused: budget unreachable",
            "2.1M/2.8M TPM · 34 holding quota · 0 waiting (Model Budget quota paused: budget unreachable)",
        ),
        (None, "Model Budget quota paused: budget unreachable", "Model Budget quota paused: budget unreachable"),
    ],
)
def test_follow_renders_budget_status(
    tracker: MockTracker, cli_runner: CliRunner, waiting: int | None, reason: str, line: str
) -> None:
    run = make_fetch_response(_RUN_ID)
    budget = (
        RunBudgetStatus(used_tpm=2_100_000, admission_limit_tpm=2_800_000, holding_tasks=34, waiting_tasks=waiting)
        if waiting is not None
        else None
    )
    update = run.model_copy(
        update={"details": run.details.model_copy(update={"budget": budget, "admission_wait_reason": reason})}
    )
    serve_run(tracker, run, stream=run_stream(update, run), metadata=make_fetch_metadata(_RUN_ID))

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow"])

    assert result.exit_code == 0, result.output
    assert [line for line in result.stderr.splitlines() if line.startswith("Budget:")] == [f"Budget: {line}"]


@pytest.mark.description("Fetching a finished run with `--follow` shows its spend line in the run status.")
@pytest.mark.parametrize(
    ("metadata", "spend_line"),
    [
        (_tagged_metadata(), "customer · google-report-xyz · report · google · engagement=q4"),
        (make_fetch_metadata(_RUN_ID), "untagged"),
        (None, "unavailable"),
    ],
    ids=["tagged", "untagged", "metadata-unavailable"],
)
def test_connected_fetch_of_a_finished_run_shows_the_runs_project(
    tracker: MockTracker, cli_runner: CliRunner, metadata: FetchBenchmarkMetadataResponse | None, spend_line: str
) -> None:
    finished = make_fetch_response(_RUN_ID, status=BenchmarkStatus.FINISHED)
    serve_run(tracker, finished, metadata=metadata)

    result = cli_runner.invoke(fetch, [str(_RUN_ID), "--follow"])

    assert result.exit_code == 0, result.output
    assert "Run status" in result.output
    assert "Spend" in result.output
    assert spend_line in " ".join(result.output.split())


@pytest.mark.description("Conflicting output format flags exit 2 before any request.")
@pytest.mark.parametrize(
    ("arguments", "expected_error"),
    [(["--follow", "--json"], "use --jsonl"), (["--jsonl"], "requires --follow")],
)
def test_fetch_rejects_mismatched_machine_format(
    tracker: MockTracker, cli_runner: CliRunner, arguments: list[str], expected_error: str
) -> None:
    result = cli_runner.invoke(fetch, [str(_RUN_ID), *arguments])

    assert result.exit_code == 2
    assert expected_error in result.output
    assert tracker.requests == []
