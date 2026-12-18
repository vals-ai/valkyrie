import json
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest
from click.testing import CliRunner, Result
from valkyrie.sdk import ValkyrieRunError
from valkyrie.sdk.models import BenchmarkStatus, TaskStatus

from valkyrie.cli.run.start import start

from tests.unit.cli.conftest import MockTracker
from tests.unit.cli.factories import make_fetch_response, run_stream, serve_run

_FIRST_RUN_ID = UUID("00000000-0000-0000-0000-000000000001")
_SECOND_RUN_ID = UUID("00000000-0000-0000-0000-000000000002")
_THIRD_RUN_ID = UUID("00000000-0000-0000-0000-000000000003")
_GROUP_ID = UUID("00000000-0000-0000-0000-0000000000a0")
_UNKNOWN_OUTCOME = "outcome may be unknown"
_LOCAL_CONTRACT = """\
name: local-agent
install_cmd: echo install
run_cmd: run {problem_statement_path} --variant {variant}
kwargs:
  variant: {type: str, required: true, choices: [max, min]}
"""

_ROUTER_BENCH = ("--project", "router-bench")
_GOOGLE_REPORT = {
    "id": "11111111-1111-4111-8111-111111111111",
    "handle": "google-report-xyz",
    "name": "Google Report XYZ",
    "spend_type": "customer",
    "subcategory": "report",
    "customer": "google",
    "extra_tags": {"engagement": "q4"},
    "created_at": datetime(2026, 10, 23, 12, 0, tzinfo=timezone.utc).isoformat(),
    "created_by_email": "researcher@vals.ai",
}


def _started(
    run_id: UUID, project: Mapping[str, object] | None = None, *, model_budget_uncapped: bool = False
) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "benchmark_name": "swebench",
            "agent_name": "remote-agent",
            "benchmark_id": str(run_id),
            "concurrency": 5,
            "model_budget_uncapped": model_budget_uncapped,
            "started_at": datetime(2026, 7, 15, 12, 0, tzinfo=timezone.utc).isoformat(),
            "task_count": 2,
            "cloudwatch_url": f"https://cloudwatch.example/{run_id}",
            "s3_bucket_url": f"s3://runs/{run_id}",
            "project": project,
        },
    )


def _start_bodies(tracker: MockTracker) -> list[dict[str, object]]:
    return [json.loads(request.content) for request in tracker.requested("POST", "/start-benchmark")]


def _invoke(*arguments: str, agent: str = "remote-agent", project: tuple[str, ...] = _ROUTER_BENCH) -> Result:
    return CliRunner().invoke(start, ["--agent", agent, "--benchmark", "swebench", *project, *arguments])


@pytest.mark.description(
    "Tracker resolves the published contract, so the request carries only name, model, kwargs and secrets."
)
@pytest.mark.parametrize("json_output", [False, True])
def test_single_start_sends_the_agent_by_name_and_prints_next_steps(tracker: MockTracker, json_output: bool) -> None:
    response = _started(_FIRST_RUN_ID).json()
    response["dataset_version_warning"] = "Dataset version changed."
    tracker.reply("POST", "/start-benchmark", httpx.Response(200, json=response))

    result = _invoke(
        "--model",
        "anthropic/claude-opus-5",
        "-k",
        "variant",
        "max",
        "-s",
        "API_KEY",
        "custom-secret",
        *(["--json"] if json_output else []),
    )

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert "concurrency" not in body
    contract = body["contract"]
    assert (contract["name"], contract["model"], contract["run_cmd"]) == ("remote-agent", "anthropic/claude-opus-5", "")
    assert (contract["kwargs"], contract["secrets"]) == ({"variant": "max"}, {"API_KEY": "custom-secret"})
    assert f"valkyrie run show {_FIRST_RUN_ID} --follow" in result.output
    assert f"valkyrie run download {_FIRST_RUN_ID} --output ." in result.output
    assert "requested runs successfully started" not in result.output
    if json_output:
        assert json.loads(result.stdout) == {"run_ids": [str(_FIRST_RUN_ID)]}
        assert "Run ID" in result.stderr
        assert "Dataset version changed." in result.stderr


@pytest.mark.description("A Model Budget run with no explicit cap shows uncapped concurrency after starting.")
def test_start_shows_uncapped_budget_concurrency(tracker: MockTracker) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID, model_budget_uncapped=True))

    result = _invoke()

    assert result.exit_code == 0, result.output
    assert "Max concurrency uncapped (Model Budget)" in " ".join(result.output.split())


@pytest.mark.description("A task range reaches the Tracker unchanged for both hosted and benchmark service datasets.")
@pytest.mark.parametrize("dataset", [(), ("--dataset", "swebench/verified")])
def test_task_range_sends_the_slice_to_tracker(tracker: MockTracker, dataset: tuple[str, ...]) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))

    result = _invoke("--task-range", "1:8:2", *dataset)

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert body["slice_str"] == "1:8:2"


@pytest.mark.description(
    "`run start --follow` keeps streaming while tasks are still being discovered until the run completes."
)
def test_connected_start_stays_connected_while_tasks_are_discovered(tracker: MockTracker) -> None:
    discovered = make_fetch_response(
        _FIRST_RUN_ID, total_tasks=2, finished_tasks=0, task_breakdown={TaskStatus.PENDING: 1, TaskStatus.BUILDING: 1}
    )
    completed = make_fetch_response(_FIRST_RUN_ID, status=BenchmarkStatus.FINISHED, total_tasks=2, finished_tasks=2)
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))
    serve_run(
        tracker,
        make_fetch_response(_FIRST_RUN_ID, total_tasks=0, finished_tasks=0, task_breakdown={}),
        stream=run_stream(discovered, completed),
    )

    result = _invoke("--count", "1", "--follow")

    assert result.exit_code == 0, result.output
    assert "0/0 (0.0%)" in result.output
    assert "pending: 1" in result.output
    assert "2/2 (100.0%)" in result.output
    assert "✓ Run completed!" in result.output


def _launched(*outcomes: str) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "group": {
                "id": str(_GROUP_ID),
                "name": "remote-agent on swebench",
                "project_id": _GOOGLE_REPORT["id"],
                "created_by_email": "researcher@vals.ai",
                "created_at": datetime(2026, 7, 15, 12, 0, tzinfo=timezone.utc).isoformat(),
                "archived_at": None,
                "status": "IN_PROGRESS",
                "run_count": len(outcomes),
                "variant_count": 1,
                "status_counts": {"IN_PROGRESS": len(outcomes)},
                "cost_usd": 0.0,
                "model_spend_available": True,
                "benchmarks": ["swebench"],
                "models": ["model"],
            },
            "runs": [
                {
                    "run_id": str(run_id),
                    "benchmark_name": "swebench",
                    "model": None,
                    "trial": trial,
                    "outcome": outcome,
                    "error": "quota exceeded" if outcome == "failed" else None,
                }
                for trial, (run_id, outcome) in enumerate(zip((_FIRST_RUN_ID, _SECOND_RUN_ID), outcomes))
            ],
        },
    )


def _launch_bodies(tracker: MockTracker) -> list[dict[str, Any]]:
    return [json.loads(request.content) for request in tracker.requested("POST", "/run-groups")]


@pytest.mark.description(
    "`run start --count 2` sends one group launch, resends its launch ID after a 503, and fails when a run fails to start."
)
def test_counted_start_launches_one_group_and_replays_the_same_launch(tracker: MockTracker) -> None:
    tracker.reply(
        "POST",
        "/run-groups",
        httpx.Response(503, headers={"Retry-After": "0"}, json={"detail": "warming"}),
        _launched("started", "failed"),
    )

    result = _invoke("-k", "temperature", "1", "--label", "stable", "--count", "2", "--model", "a", "--model", "b")

    assert result.exit_code == 1, result.output
    unavailable, launch = _launch_bodies(tracker)
    assert unavailable == launch
    assert not tracker.requested("POST", "/start-benchmark")
    assert (launch["name"], launch["models"], launch["repeats"]) == ("remote-agent on swebench", ["a", "b"], 2)
    assert launch["run"]["label"] == "stable"
    assert "concurrency" not in launch["run"]
    assert launch["run"]["contract"]["kwargs"] == {"temperature": "1"}
    assert f"valkyrie group show {_GROUP_ID}" in result.output
    assert "quota exceeded" in result.output
    assert "1 of 2 runs failed to start" in result.output


@pytest.mark.description("`run start --group` adds the runs to that group instead of creating one.")
def test_start_with_a_group_adds_runs_to_it(tracker: MockTracker) -> None:
    tracker.reply("POST", f"/run-groups/{_GROUP_ID}/runs", _launched("started"))

    result = _invoke("--group", str(_GROUP_ID), "--concurrency", "4")

    assert result.exit_code == 0, result.output
    (request,) = tracker.requested("POST", f"/run-groups/{_GROUP_ID}/runs")
    assert "name" not in json.loads(request.content)
    assert json.loads(request.content)["run"]["concurrency"] == 4


@pytest.mark.description(
    "A counted start of a local agent uploads it once with `overwrite=false` and launches every run with it."
)
def test_counted_local_start_publishes_once_without_overwriting(tracker: MockTracker, tmp_path: Path) -> None:
    (tmp_path / "contract.yaml").write_text(_LOCAL_CONTRACT)
    tracker.reply(
        "PUT",
        "/agents/local-agent",
        httpx.Response(200, json={"name": "local-agent", "secret_names": [], "uploaded_by": "a@b.c"}),
    )
    tracker.reply("POST", "/run-groups", _launched("started", "started"))

    result = _invoke("-k", "variant", "max", "--count", "2", agent=str(tmp_path))

    assert result.exit_code == 0, result.output
    (upload,) = tracker.requested("PUT", "/agents/local-agent")
    assert upload.url.params["overwrite"] == "false"
    assert [body["run"]["contract"]["name"] for body in _launch_bodies(tracker)] == ["local-agent"]


@pytest.mark.description("A published agent is never replaced, and an invalid contract or kwarg is never uploaded.")
@pytest.mark.parametrize(
    ("contract", "arguments", "upload", "exit_code", "message"),
    [
        (
            _LOCAL_CONTRACT,
            ["-k", "variant", "max"],
            httpx.Response(409, json={"detail": "exists"}),
            2,
            "Use --agent local-agent",
        ),
        (_LOCAL_CONTRACT, ["-k", "variant", "huge"], None, 1, "'variant' has an invalid value"),
        ("name: local-agent\n", [], None, 1, "Invalid contract"),
    ],
    ids=["already-published", "invalid-kwarg", "invalid-contract"],
)
def test_local_start_stops_before_starting_a_run(
    tracker: MockTracker,
    tmp_path: Path,
    contract: str,
    arguments: list[str],
    upload: httpx.Response | None,
    exit_code: int,
    message: str,
) -> None:
    (tmp_path / "contract.yaml").write_text(contract)
    if upload is not None:
        tracker.reply("PUT", "/agents/local-agent", upload)

    result = _invoke(*arguments, agent=str(tmp_path))

    assert result.exit_code == exit_code
    assert message in result.output
    assert len(tracker.requested("PUT", "/agents/local-agent")) == (upload is not None)
    assert _start_bodies(tracker) == []


@pytest.mark.description(
    "A bare `--agent` name runs the published agent and warns that a same-named local directory is not uploaded."
)
def test_bare_agent_name_runs_published_agent_over_matching_directory(
    tracker: MockTracker, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "remote-agent").mkdir()
    (tmp_path / "remote-agent" / "contract.yaml").write_text(_LOCAL_CONTRACT)
    monkeypatch.chdir(tmp_path)
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))

    result = _invoke("-k", "variant", "max", agent="remote-agent")

    assert result.exit_code == 0, result.output
    assert "Use --agent ./remote-agent to run the local directory." in result.output
    assert [request.method for request in tracker.requests] == ["POST"]
    assert [body["contract"]["name"] for body in _start_bodies(tracker)] == ["remote-agent"]


@pytest.mark.description("A path-like `--agent` that is not a directory exits nonzero before any request is sent.")
def test_missing_agent_directory_fails_before_any_request(tracker: MockTracker, tmp_path: Path) -> None:
    result = _invoke(agent=str(tmp_path / "missing"))

    assert result.exit_code == 2
    assert "Agent directory not found" in result.output
    assert tracker.requests == []


@pytest.mark.description("Invalid `run start` options exit nonzero before any request is sent.")
@pytest.mark.parametrize(
    "arguments",
    [
        ["--count", "0"],
        ["--count", "11"],
        ["--concurrency", "0"],
        ["--count", "2", "--follow", "--task-ids", "@unread.txt"],
    ],
)
def test_invalid_options_fail_before_any_request(tracker: MockTracker, arguments: list[str]) -> None:
    result = _invoke(*arguments)

    assert result.exit_code != 0
    assert tracker.requests == []


@pytest.mark.description("`run start` sends `monitoring` only when network inspection is asked for.")
def test_start_requests_monitoring_only_when_asked(tracker: MockTracker) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))
    tracker.reply("POST", "/start-benchmark", _started(_SECOND_RUN_ID))

    assert _invoke().exit_code == 0
    result = _invoke("--monitor")

    assert result.exit_code == 0, result.output
    plain, monitored = _start_bodies(tracker)
    assert "monitoring" not in plain
    assert monitored["monitoring"] == {}


@pytest.mark.description(
    "Without --provider the Tracker uses the user's saved default provider, so the request leaves it out."
)
@pytest.mark.parametrize(
    ("options", "sent"),
    [
        ([], (None, False, None, {})),
        (
            ["--provider", "modal", "--ics", "--priority", "0", "--header", "Authorization", "Bearer cli"],
            ("modal", True, 0, {"Authorization": "Bearer cli"}),
        ),
    ],
    ids=["defaults", "overrides"],
)
def test_start_sends_only_the_provider_and_priority_it_was_given(
    tracker: MockTracker, options: list[str], sent: tuple[object, ...]
) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))

    result = _invoke(*options)

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    fields = ("sandbox_provider", "ignore_custom_services", "priority", "service_headers")
    assert tuple(body.get(field) for field in fields) == sent
    assert ("Priority override" in result.output) == ("--priority" in options)


@pytest.mark.description("A failed start is reported, and only a failure the server may have acted on is unknown.")
@pytest.mark.parametrize(
    ("failure", "detail", "unknown_outcome"),
    [
        (httpx.Response(403, json={"detail": "invalid token"}), "invalid token", False),
        (httpx.Response(502, json={"detail": "benchmark unavailable"}), "benchmark unavailable", True),
        (httpx.ConnectError("connection reset"), "connection reset", True),
        (httpx.Response(200, json={"benchmark_id": str(_SECOND_RUN_ID)}), "StartBenchmarkResponse", True),
        (httpx.Response(400, text="plain rejection"), "plain rejection", False),
        (httpx.Response(503, text="tracker unavailable"), "tracker unavailable", True),
    ],
    ids=["authentication", "benchmark-service", "transport", "malformed-success", "rejected", "unavailable"],
)
def test_failed_start_reports_whether_the_outcome_is_unknown(
    tracker: MockTracker,
    failure: httpx.Response | Exception,
    detail: str,
    unknown_outcome: bool,
) -> None:
    tracker.reply("POST", "/start-benchmark", failure, _started(_THIRD_RUN_ID))

    result = _invoke()

    assert result.exit_code == 1
    assert len(_start_bodies(tracker)) == 1
    assert detail in result.output
    assert str(_THIRD_RUN_ID) not in result.output
    assert (_UNKNOWN_OUTCOME in result.output) is unknown_outcome


@pytest.mark.description("`run start --project` sends the project and prints its spend type, subcategory, and tags.")
def test_start_sends_the_project_and_shows_its_spend_fields(tracker: MockTracker) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID, _GOOGLE_REPORT))

    result = _invoke(project=("--project", " google-report-xyz "))

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert body["project"] == "google-report-xyz"
    assert "Spend customer · google-report-xyz · report · google · engagement=q4" in " ".join(result.output.split())


@pytest.mark.description("When the Tracker saved no project, `run start` shows the spend as `untagged`.")
def test_start_shows_untagged_when_the_tracker_saved_no_project(tracker: MockTracker) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))

    result = _invoke()

    assert result.exit_code == 0, result.output
    assert "Spend untagged" in " ".join(result.output.split())


@pytest.mark.description("`run start` shows escape characters in project fields as visible `\\x1b` text.")
def test_start_escapes_terminal_control_characters_in_the_project(tracker: MockTracker) -> None:
    hostile = {**_GOOGLE_REPORT, "handle": "Blog\x1b[2K", "extra_tags": {"note": "a\x1b[1Ab"}}
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID, hostile))

    result = _invoke()

    assert result.exit_code == 0, result.output
    assert "\x1b" not in result.output
    assert "Blog\\x1b[2K" in result.output
    assert "note=a\\x1b[1Ab" in result.output


@pytest.mark.description(
    "Starting in an unknown project lists the existing handles with escapes shown as text, plus the flags to create one."
)
def test_start_in_an_unknown_project_shows_the_existing_ids_escaped(tracker: MockTracker) -> None:
    detail = (
        "Project 'router-bnech' does not exist. Existing projects: router-bench, evil\x1b[2K. "
        "Create it with: valkyrie project create router-bnech --name NAME "
        "--spend-type development|internal|customer --subcategory SUBCATEGORY --budget AMOUNT --budget-reason REASON"
    )
    tracker.reply("POST", "/start-benchmark", httpx.Response(422, json={"detail": detail}))

    result = _invoke(project=("--project", "router-bnech"))

    assert result.exit_code == 1
    assert "\x1b" not in result.output
    assert "Existing projects: router-bench, evil\\x1b[2K." in result.output
    assert (
        "valkyrie project create router-bnech --name NAME --spend-type development|internal|customer "
        "--subcategory SUBCATEGORY"
    ) in result.output


@pytest.mark.description("`run start` without `--project` sends a start request with no project and starts the run.")
def test_start_without_a_project_sends_no_project(tracker: MockTracker) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))

    result = _invoke(project=())

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert "project" not in body
    assert "Spend untagged" in " ".join(result.output.split())


@pytest.mark.description("When the organization requires a project, `run start` prints the Tracker's message in full.")
def test_start_without_a_project_shows_the_organizations_requirement(tracker: MockTracker) -> None:
    detail = (
        "This organization requires a project for every run. Pass --project HANDLE (or project= in the SDK); "
        "create one with: valkyrie project create HANDLE --name NAME "
        "--spend-type development|internal|customer --subcategory SUBCATEGORY"
    )
    tracker.reply("POST", "/start-benchmark", httpx.Response(422, json={"detail": detail}))

    result = _invoke(project=())

    assert result.exit_code == 1
    assert "Run failed to start!" in result.output
    assert f"Error: {detail}" in result.output


@pytest.mark.description("`run start` with a blank `--project` names the problem and sends nothing.")
def test_start_with_a_blank_project_names_it_before_any_request(tracker: MockTracker) -> None:
    result = _invoke(project=("--project", "  "))

    assert result.exit_code == 2
    assert "must name the project this run is for" in result.output


def _dataset_invoke(*arguments: str) -> Result:
    return CliRunner().invoke(start, ["--agent", "remote-agent", *_ROUTER_BENCH, *arguments])


@pytest.mark.description("A hosted dataset run is named for the datasets benchmark.")
@pytest.mark.parametrize("exact_release", [False, True])
@pytest.mark.parametrize("explicit_digest", [False, True])
def test_a_hosted_dataset_run_is_named_for_the_datasets_benchmark(
    tracker: MockTracker, exact_release: bool, explicit_digest: bool
) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))

    release_flags = ("--agent-release", "release-1") if exact_release else ()
    if exact_release and explicit_digest:
        release_flags += ("--agent-sha256", "a" * 64)
    result = _dataset_invoke("--dataset", "swe-bench/verified", "--task-ids", "task-a", *release_flags)

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert body["benchmark_name"] == "swe-bench"
    assert body["dataset_ref"] == {"kind": "hosted", "benchmark": "swe-bench", "dataset": "verified", "ref": "latest"}
    assert body["task_ids"] == ["task-a"]
    if exact_release:
        assert body["contract"]["agent_release"]["reference"] == "release-1"
        if explicit_digest:
            assert body["contract"]["agent_release"]["archive_sha256"] == "a" * 64
        else:
            assert "archive_sha256" not in body["contract"]["agent_release"]
    assert "dataset" not in body and "dataset_version" not in body
    assert body["service_headers"] == {}
    assert "Dataset" in result.output and "verified" in result.output


@pytest.mark.description("A hosted dataset run names the version after the at sign.")
@pytest.mark.parametrize("version", ["2", "stable", "sha256:3f2a9c1e"])
def test_a_hosted_dataset_run_names_the_version_after_the_at_sign(tracker: MockTracker, version: str) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))

    result = _dataset_invoke("--dataset", f"swe-bench/verified@{version}")

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert body["dataset_ref"] == {"kind": "hosted", "benchmark": "swe-bench", "dataset": "verified", "ref": version}


@pytest.mark.description("A folder run sends the resolved path and is named after the folder.")
def test_a_folder_run_sends_the_resolved_path_and_is_named_after_the_folder(
    tracker: MockTracker, tmp_path: Path
) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))
    folder = tmp_path / "My Tasks"
    folder.mkdir()

    default_name = _dataset_invoke("--dataset", str(folder))
    chosen_name = _dataset_invoke("--dataset", str(folder), "--benchmark", "mine")

    assert default_name.exit_code == chosen_name.exit_code == 0, default_name.output + chosen_name.output
    first, second = _start_bodies(tracker)
    assert first["benchmark_name"] == "my-tasks"
    assert second["benchmark_name"] == "mine"
    assert first["dataset_ref"] == second["dataset_ref"] == {"kind": "folder", "path": str(folder.resolve())}


@pytest.mark.description("Dataset run options that do not fit are refused before any request.")
@pytest.mark.parametrize(
    ("arguments", "complaint"),
    [
        (["--dataset", "swe-bench"], "Missing option '--benchmark'"),
        (["--dataset", ""], "Missing option '--benchmark'"),
        (["--dataset", "a" * 300], "Missing option '--benchmark'"),
        (["--dataset", "Swe/verified"], "must be BENCHMARK/DATASET"),
        (["--dataset", "swe-bench/verified@"], "must be BENCHMARK/DATASET"),
        (["--dataset", "./missing"], "is not a folder"),
        (["--dataset", "a/b", "--dataset-version", "1"], "belong to benchmark services"),
        (["--dataset", "a/b", "-H", "X-Key", "value"], "belong to benchmark services"),
        (["--dataset", "a/b", "--ignore-custom-services"], "belong to benchmark services"),
    ],
)
def test_dataset_run_options_that_do_not_fit_are_refused_before_any_request(
    tracker: MockTracker, arguments: list[str], complaint: str
) -> None:
    result = _dataset_invoke(*arguments)

    assert result.exit_code == 2
    assert complaint in result.output
    assert tracker.requests == []


@pytest.mark.description("The benchmark is still required without a dataset.")
def test_the_benchmark_is_still_required_without_a_dataset(tracker: MockTracker) -> None:
    result = _dataset_invoke()

    assert result.exit_code == 2
    assert "Missing option '--benchmark'" in result.output
    assert tracker.requests == []


@pytest.mark.description("A dataset name with a benchmark stays a service dataset even when a folder has its name.")
def test_a_dataset_name_with_a_benchmark_stays_a_service_dataset_even_when_a_folder_has_its_name(
    tracker: MockTracker, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))
    (tmp_path / "verified").mkdir()
    monkeypatch.chdir(tmp_path)

    result = _dataset_invoke("--benchmark", "swebench", "--dataset", "verified")

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert body["dataset"] == "verified"
    assert body.get("dataset_ref") is None


@pytest.mark.description("A benchmark that owns the dataset name still runs the pushed dataset.")
def test_a_benchmark_that_owns_the_dataset_name_still_runs_the_pushed_dataset(tracker: MockTracker) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))

    result = _dataset_invoke("--benchmark", "swe-bench", "--dataset", "swe-bench/verified")
    other = _dataset_invoke("--benchmark", "other", "--dataset", "swe-bench/verified")

    assert result.exit_code == other.exit_code == 0, result.output + other.output
    first, second = _start_bodies(tracker)
    assert first["dataset_ref"] == {"kind": "hosted", "benchmark": "swe-bench", "dataset": "verified", "ref": "latest"}
    assert second["dataset"] == "swe-bench/verified" and second.get("dataset_ref") is None


@pytest.mark.description("A name with a slash runs the hosted dataset even when a folder of that name exists.")
def test_a_name_with_a_slash_runs_the_hosted_dataset_even_when_a_folder_of_that_name_exists(
    tracker: MockTracker, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))
    (tmp_path / "swe-bench" / "verified").mkdir(parents=True)
    monkeypatch.chdir(tmp_path)

    result = _dataset_invoke("--dataset", "swe-bench/verified")

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert body["dataset_ref"] == {"kind": "hosted", "benchmark": "swe-bench", "dataset": "verified", "ref": "latest"}


@pytest.mark.description("A folder named from the home directory is resolved.")
def test_a_folder_named_from_the_home_directory_is_resolved(
    tracker: MockTracker, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))
    (tmp_path / "tasks").mkdir()
    monkeypatch.setenv("HOME", str(tmp_path))

    result = _dataset_invoke("--dataset", "~/tasks")

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert body["dataset_ref"] == {"kind": "folder", "path": str((tmp_path / "tasks").resolve())}


@pytest.mark.description("A path the filesystem cannot probe is not a folder and not a traceback.")
def test_a_path_the_filesystem_cannot_probe_is_not_a_folder_and_not_a_traceback(
    tracker: MockTracker, monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_home(_path: Path) -> Path:
        raise RuntimeError("Could not determine home directory")

    monkeypatch.setattr(Path, "expanduser", no_home)

    result = _dataset_invoke("--benchmark", "mine", "--dataset", "~weird")

    assert result.exit_code == 2
    assert "--dataset ~weird is not a folder" in result.output
    assert tracker.requests == []


@pytest.mark.description("A `./` folder in the working directory runs without a benchmark.")
def test_a_folder_in_the_working_directory_runs_without_a_benchmark(
    tracker: MockTracker, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tracker.reply("POST", "/start-benchmark", _started(_FIRST_RUN_ID))
    (tmp_path / "tasks").mkdir()
    monkeypatch.chdir(tmp_path)

    result = _dataset_invoke("--dataset", "./tasks")

    assert result.exit_code == 0, result.output
    (body,) = _start_bodies(tracker)
    assert body["dataset_ref"] == {"kind": "folder", "path": str((tmp_path / "tasks").resolve())}


@pytest.mark.description("The `--dataset` help names the hosted dataset and folder forms.")
def test_the_dataset_help_names_the_hosted_dataset_and_folder_forms() -> None:
    result = CliRunner().invoke(start, ["--help"])

    assert "BENCHMARK/DATASET[@VERSION]" in result.output and "starting with ./" in result.output


@pytest.mark.description("A folder that cannot name a run is an error not a traceback.")
def test_a_folder_that_cannot_name_a_run_is_an_error_not_a_traceback(tracker: MockTracker, tmp_path: Path) -> None:
    folder = tmp_path / "___"
    folder.mkdir()

    result = _dataset_invoke("--dataset", str(folder))

    assert result.exit_code == 1
    assert "pass a benchmark name" in result.output
    assert not isinstance(result.exception, ValkyrieRunError)
    assert tracker.requests == []
