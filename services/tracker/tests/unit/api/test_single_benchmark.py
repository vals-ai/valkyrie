from __future__ import annotations
import pytest

from datetime import datetime, timedelta
from uuid import uuid4
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlmodel import Session

from main import app
from tests.factories import make_error_result, make_evaluation_result, make_task
from tests.utils import TEST_ORG_ID
from tracker.aws.runtime import AWSResources
from tracker.database.models import (
    Benchmark,
    FinalEvaluation,
    Org,
)
from tracker.types import AWSBenchmarkArguments
from tracker.domain import FailureCategory, TaskStatus

_client = TestClient(app)


@pytest.mark.description(
    (
        "Run detail must count terminal outcomes and hide another organization's run.\n"
        "\n"
        "Test cases:\n"
        "- Finished, error, and stopped tasks all count toward completed progress.\n"
        "- Final score and run links are returned with the persisted metadata.\n"
        "- A benchmark from another organization returns 404."
    )
)
def test_single_benchmark_reports_terminal_progress_and_enforces_org_scope(
    database_session: Session,
    example_benchmark_object: Benchmark,
) -> None:
    benchmark = example_benchmark_object
    database_session.add(benchmark)
    database_session.flush()
    database_session.add_all(
        [
            make_task(
                benchmark,
                "finished",
                status=TaskStatus.FINISHED,
                finished_at=benchmark.started_at,
            ),
            make_task(
                benchmark,
                "error",
                status=TaskStatus.ERROR,
                finished_at=benchmark.started_at,
            ),
            make_task(benchmark, "stopped", status=TaskStatus.STOPPED),
            make_task(benchmark, "pending"),
            FinalEvaluation(org_id=TEST_ORG_ID, benchmark=benchmark.id, final_score=0.75),
        ]
    )
    other_org = Org(id=uuid4(), name="other-org")
    other_benchmark = Benchmark(org_id=other_org.id, name=benchmark.name, arguments=benchmark.arguments)
    database_session.add_all([other_org, other_benchmark])
    database_session.commit()

    response = _client.get(f"/benchmarks/{benchmark.id}")
    other_org_response = _client.get(f"/benchmarks/{other_benchmark.id}")

    response_body = response.json()
    assert response.status_code == 200
    assert response_body["total_tasks"] == 4
    assert response_body["finished_tasks"] == 3
    assert response_body["task_state_counts"] == {
        "ERROR": 1,
        "FINISHED": 1,
        "PENDING": 1,
        "STOPPED": 1,
    }
    assert response_body["final_score"] == 0.75
    assert str(benchmark.id) in response_body["cloudwatch_url"]
    assert str(benchmark.id) in response_body["s3_bucket_url"]
    assert other_org_response.status_code == 404


@pytest.mark.description("A run saved in a bucket the organization doesn't use still loads, without storage links.")
def test_single_benchmark_omits_storage_links_for_another_bucket(
    database_session: Session,
    example_benchmark_object: Benchmark,
) -> None:
    example_benchmark_object.arguments = AWSBenchmarkArguments(
        contract=example_benchmark_object.arguments.contract,
        concurrency=1,
        properties=AWSResources(
            region="us-east-1", s3_bucket="customer-bucket", log_group="benchmarks", log_retention_days=7
        ),
    )
    database_session.add(example_benchmark_object)
    database_session.commit()

    response = _client.get(f"/benchmarks/{example_benchmark_object.id}")

    assert response.status_code == 200
    assert response.json()["s3_bucket_url"] is None
    assert response.json()["storage_bucket"] is None


@pytest.mark.description(
    (
        "Task listing must preserve attention order, literal search, and retry history.\n"
        "\n"
        "Test cases:\n"
        "- Status sorting places errors before finished tasks.\n"
        "- Percent and underscore search characters are treated literally.\n"
        "- The newest terminal error is returned when a newer scheduled-retry row exists."
    )
)
def test_benchmark_tasks_filter_literal_search_and_latest_error(
    database_session: Session,
    example_benchmark_object: Benchmark,
) -> None:
    now = datetime.now(ZoneInfo("UTC"))
    benchmark = example_benchmark_object
    database_session.add(benchmark)
    database_session.flush()
    literal_task = make_task(
        benchmark,
        "literal_%_match",
        status=TaskStatus.ERROR,
        started_at=now,
        finished_at=now,
    )
    other_error = make_task(
        benchmark,
        "ordinary-error",
        status=TaskStatus.ERROR,
        started_at=now - timedelta(minutes=1),
        finished_at=now,
    )
    finished_task = make_task(
        benchmark,
        "finished",
        status=TaskStatus.FINISHED,
        started_at=now,
        finished_at=now,
    )
    database_session.add_all([literal_task, other_error, finished_task])
    database_session.flush()
    database_session.add_all(
        [
            make_error_result(literal_task, "old failure", now - timedelta(minutes=1)),
            make_error_result(
                literal_task,
                "latest failure",
                now,
                producer="benchmark_service",
                operation="stream",
                error_type="BenchmarkServiceError",
                category=FailureCategory.BENCHMARK_SERVICE,
            ),
            make_error_result(
                literal_task,
                "scheduled retry",
                now + timedelta(minutes=1),
                producer="sandbox_provider",
                operation="setup",
                error_type="SandboxSetupError",
                retry_scheduled=True,
                failed_attempt_number=1,
            ),
            make_error_result(other_error, "other failure", now),
        ]
    )
    database_session.commit()

    sorted_response = _client.get(
        f"/benchmarks/{benchmark.id}/tasks",
        params={"status": "ERROR,FINISHED", "sort": "status", "sort_dir": "desc"},
    )
    literal_search_response = _client.get(
        f"/benchmarks/{benchmark.id}/tasks",
        params={"task_id_search": "_%"},
    )

    sorted_body = sorted_response.json()
    assert sorted_response.status_code == 200
    assert sorted_body["total_count"] == 3
    assert [task["status"] for task in sorted_body["tasks"]] == ["ERROR", "ERROR", "FINISHED"]
    literal_row = next(task for task in sorted_body["tasks"] if task["task_id"] == literal_task.task_id)
    assert literal_row["error_message"] == "latest failure"
    assert literal_row["failure_category"] == "benchmark_service"
    other_row = next(task for task in sorted_body["tasks"] if task["task_id"] == other_error.task_id)
    assert other_row["failure_category"] is None
    assert literal_search_response.status_code == 200
    assert literal_search_response.json()["total_count"] == 1
    assert literal_search_response.json()["tasks"][0]["task_id"] == "literal_%_match"


@pytest.mark.description("Task error history excludes other organizations' runs, tasks, and errors.")
def test_error_history_is_scoped_to_the_run_and_org(
    database_session: Session,
    example_benchmark_object: Benchmark,
) -> None:
    benchmark = example_benchmark_object
    other_org = Org(id=uuid4(), name="other-org")
    other_run = Benchmark(org_id=other_org.id, name=benchmark.name, arguments=benchmark.arguments)
    own_task = make_task(benchmark, "own")
    foreign_task = make_task(benchmark, "foreign")
    foreign_task.org_id = other_org.id
    database_session.add_all([benchmark, other_org, other_run, own_task, foreign_task])
    database_session.flush()
    foreign_error = make_error_result(own_task, "foreign error", benchmark.started_at)
    foreign_error.org_id = other_org.id
    mislinked_error = make_error_result(foreign_task, "foreign task", benchmark.started_at)
    mislinked_error.org_id = benchmark.org_id
    database_session.add_all([foreign_error, mislinked_error])
    database_session.commit()

    own = _client.get(f"/benchmarks/{benchmark.id}/error-history")
    foreign = _client.get(f"/benchmarks/{other_run.id}/error-history")

    assert own.status_code == 200
    assert own.json()["events"] == []
    assert foreign.status_code == 404


@pytest.mark.description("A run keeps returning its saved bucket after the default bucket changes.")
def test_single_benchmark_returns_saved_bucket_after_default_changes(
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: MonkeyPatch,
) -> None:
    benchmark = example_benchmark_object
    benchmark.arguments = benchmark.arguments.model_copy(
        update={
            "properties": AWSResources(
                region="us-east-1",
                s3_bucket="test-bucket",
                log_group="logs",
                log_retention_days=30,
            )
        }
    )
    database_session.add(benchmark)
    database_session.commit()
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_S3_BUCKET", "changed-default")
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_LOG_GROUP", "changed-log-default")
    monkeypatch.setattr("tracker.config.AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")

    response = _client.get(f"/benchmarks/{benchmark.id}")

    assert response.status_code == 200, response.text
    assert response.json()["storage_bucket"] == "test-bucket"
    assert f"log-group/logs$252F{benchmark.id}" in response.json()["cloudwatch_url"]


@pytest.mark.description(
    (
        "Task listing rejects an unknown status filter instead of returning every task.\n"
        "\n"
        "Test cases:\n"
        "- A misspelled status returns 422 and names the bad value.\n"
        "- An unknown status next to a valid one still returns 422."
    )
)
def test_benchmark_tasks_rejects_unknown_status_filter(
    database_session: Session,
    example_benchmark_object: Benchmark,
) -> None:
    database_session.add(example_benchmark_object)
    database_session.flush()
    database_session.add(make_task(example_benchmark_object, "finished", status=TaskStatus.FINISHED))
    database_session.commit()

    misspelled_response = _client.get(f"/benchmarks/{example_benchmark_object.id}/tasks", params={"status": "faild"})
    mixed_response = _client.get(f"/benchmarks/{example_benchmark_object.id}/tasks", params={"status": "ERROR,faild"})

    assert misspelled_response.status_code == 422
    assert "faild" in misspelled_response.json()["detail"]
    assert mixed_response.status_code == 422


@pytest.mark.description(
    (
        "Task listing reports each finished task's headline reward and the run's solved and unsolved counts.\n"
        "\n"
        "Test cases:\n"
        "- Only the latest evaluation of a task sets its reward.\n"
        "- `outcome=solved` and `outcome=unsolved` keep only matching tasks while the counts stay run-wide.\n"
        "- The standard error is the one the mean scorer saved, and a custom score equal to the mean has none."
    )
)
def test_benchmark_tasks_report_rewards_and_outcomes(
    database_session: Session,
    example_benchmark_object: Benchmark,
) -> None:
    now = datetime.now(ZoneInfo("UTC"))
    benchmark = example_benchmark_object
    database_session.add(benchmark)
    database_session.flush()
    solved = make_task(benchmark, "solved", status=TaskStatus.FINISHED, started_at=now, finished_at=now)
    unsolved = make_task(benchmark, "unsolved", status=TaskStatus.FINISHED, started_at=now, finished_at=now)
    errored = make_task(benchmark, "errored", status=TaskStatus.ERROR, started_at=now, finished_at=now)
    pending = make_task(benchmark, "pending")
    database_session.add_all([solved, unsolved, errored, pending])
    database_session.flush()
    database_session.add_all(
        [
            make_evaluation_result(solved, "solved-old", {"rewards": {"reward": 0.0}}, now - timedelta(minutes=1)),
            make_evaluation_result(solved, "solved-new", {"rewards": {"reward": 1.0}}, now),
            make_evaluation_result(unsolved, "unsolved", {"rewards": {"accuracy": 0.25}}, now),
        ]
    )
    final = FinalEvaluation(
        org_id=benchmark.org_id,
        benchmark=benchmark.id,
        final_score=25.0,
        properties={"score_stderr": 25.0},
    )
    database_session.add(final)
    database_session.commit()

    everything = _client.get(f"/benchmarks/{benchmark.id}/tasks")
    solved_only = _client.get(f"/benchmarks/{benchmark.id}/tasks", params={"outcome": "solved"})
    unsolved_only = _client.get(f"/benchmarks/{benchmark.id}/tasks", params={"outcome": "unsolved"})
    unscored_finished = _client.get(
        f"/benchmarks/{benchmark.id}/tasks", params={"outcome": "unscored", "status": "ERROR"}
    )
    final.properties = {"score_key": "custom"}
    database_session.commit()
    custom = _client.get(f"/benchmarks/{benchmark.id}/tasks")

    body = everything.json()
    assert everything.status_code == 200
    assert {task["task_id"]: task["reward"] for task in body["tasks"]} == {
        "solved": 1.0,
        "unsolved": 0.25,
        "errored": None,
        "pending": None,
    }
    assert (body["solved_count"], body["unsolved_count"]) == (1, 1)
    assert body["score_stderr"] == 25.0
    assert [task["task_id"] for task in solved_only.json()["tasks"]] == ["solved"]
    assert solved_only.json()["total_count"] == 1
    assert solved_only.json()["unsolved_count"] == 1
    assert [task["task_id"] for task in unsolved_only.json()["tasks"]] == ["unsolved"]
    assert [task["task_id"] for task in unscored_finished.json()["tasks"]] == ["errored"]
    assert custom.json()["score_stderr"] is None


@pytest.mark.description("A zero score from unscored tasks reports no standard error.")
def test_benchmark_tasks_omit_stderr_without_rewards(
    database_session: Session,
    example_benchmark_object: Benchmark,
) -> None:
    now = datetime.now(ZoneInfo("UTC"))
    benchmark = example_benchmark_object
    database_session.add(benchmark)
    database_session.flush()
    first = make_task(benchmark, "first", status=TaskStatus.FINISHED, started_at=now, finished_at=now)
    second = make_task(benchmark, "second", status=TaskStatus.FINISHED, started_at=now, finished_at=now)
    database_session.add_all([first, second])
    database_session.flush()
    database_session.add_all(
        [
            make_evaluation_result(first, "first", {"verdict": "pass"}, now),
            make_evaluation_result(second, "second", {"verdict": "fail"}, now),
            FinalEvaluation(org_id=benchmark.org_id, benchmark=benchmark.id, final_score=0.0),
        ]
    )
    database_session.commit()

    body = _client.get(f"/benchmarks/{benchmark.id}/tasks").json()

    assert (body["solved_count"], body["unsolved_count"]) == (0, 0)
    assert body["score_stderr"] is None
