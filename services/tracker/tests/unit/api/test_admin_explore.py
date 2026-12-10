from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from types import SimpleNamespace
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from main import app
from tests.factories import make_benchmark, make_error_result, make_task
from tracker import config
from tracker.api import admin, admin_explore
from tracker.auth.identity import LoginIdentity
from tracker.database.models import Org, RunCost
from tracker.database.session import get_session
from tracker.domain import BenchmarkStatus, FailureCategory, TaskStatus

_client = TestClient(app)
PACIFIC = ZoneInfo("America/Los_Angeles")


@pytest.fixture(autouse=True)
def _fresh_cache() -> None:
    admin_explore.explore_cache.clear()


@pytest.fixture
def fleet(monkeypatch: pytest.MonkeyPatch, control_postgres_session: Session) -> Session:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    login = LoginIdentity("U-staff", "google-staff", "ada@vals.ai", {}, None)
    monkeypatch.setattr(admin, "get_current_login", AsyncMock(return_value=login))
    monkeypatch.setitem(app.dependency_overrides, get_session, lambda: control_postgres_session)
    now = datetime.now(UTC)
    acme = Org(id=uuid4(), name="acme", storage_key="acme-bucket")
    control_postgres_session.add(acme)
    control_postgres_session.commit()
    alpha = make_benchmark(
        status=BenchmarkStatus.FINISHED,
        org_id=acme.id,
        agent_name="agent-a",
        model="model-a",
        dataset="swebench",
        started_by_email="Bob@acme.com",
        started_at=now - timedelta(hours=5),
    )
    beta = make_benchmark(
        status=BenchmarkStatus.ERROR,
        agent_name="agent-b",
        model="model-b",
        dataset="terminal-bench",
        started_by_email="ada@vals.ai",
        started_at=now - timedelta(hours=4),
    )
    earlier = make_benchmark(agent_name="agent-b", started_by_email="ada@vals.ai", started_at=now - timedelta(hours=30))
    control_postgres_session.add_all([alpha, beta, earlier])
    control_postgres_session.commit()
    timings = [
        (alpha, "t1", TaskStatus.FINISHED, now - timedelta(hours=5), now - timedelta(hours=5) + timedelta(seconds=40)),
        (alpha, "t2", TaskStatus.FINISHED, now - timedelta(hours=5), now - timedelta(hours=4)),
        (beta, "t3", TaskStatus.ERROR, now - timedelta(hours=4), now - timedelta(hours=3)),
        (earlier, "t4", TaskStatus.FINISHED, now - timedelta(hours=30), now - timedelta(hours=29)),
    ]
    tasks = [make_task(run, name, status=status, started_at=started) for run, name, status, started, _ in timings]
    control_postgres_session.add_all(tasks)
    control_postgres_session.commit()
    for task, (*_, finished) in zip(tasks, timings, strict=True):
        task.finished_at = finished
    control_postgres_session.commit()
    control_postgres_session.add_all(
        [
            make_error_result(tasks[2], "boom", now - timedelta(hours=3), category=FailureCategory.INFRASTRUCTURE),
            RunCost(
                benchmark_id=alpha.id,
                cost_type="model",
                provider="provider-a",
                amount_usd=3.0,
                usage_end=now - timedelta(hours=4),
            ),
            RunCost(
                benchmark_id=alpha.id,
                cost_type="sandbox",
                provider="Daytona",
                amount_usd=1.5,
                usage_end=now - timedelta(hours=4),
            ),
            RunCost(
                benchmark_id=beta.id,
                cost_type="model",
                provider="provider-b",
                amount_usd=0.5,
                usage_end=now - timedelta(hours=3),
            ),
            RunCost(
                benchmark_id=earlier.id,
                cost_type="model",
                provider="provider-b",
                amount_usd=2.0,
                usage_end=now - timedelta(hours=29),
            ),
        ]
    )
    control_postgres_session.commit()
    return control_postgres_session


class TestExplore:
    @pytest.mark.description(
        "The explore view buckets runs, tasks, percentiles, errors, and spend by hour for a day and compares the day before."
    )
    def test_summarizes_the_window_and_the_one_before(self, fleet: Session) -> None:
        response = _client.get("/admin/explore", params={"last": 86400})

        assert response.status_code == 200, response.text
        body = response.json()
        assert body["step"] == "1h"
        assert len(body["buckets"]) in (24, 25)
        totals = body["totals"]
        assert (totals["runs_started"], totals["runs_errored"], totals["active_users"]) == (2, 1, 2)
        assert (totals["tasks_finished"], totals["tasks_errored"], totals["task_samples"]) == (2, 1, 2)
        assert totals["spend_usd"] == pytest.approx(5.0)
        assert totals["task_p50_seconds"] == pytest.approx(1820.0)
        assert body["previous_totals"]["runs_started"] == 1
        assert body["previous_totals"]["spend_usd"] == pytest.approx(2.0)
        assert sum(body["current"]["spend_usd"]["generation"]) == pytest.approx(3.5)
        assert sum(body["current"]["spend_usd"]["daytona"]) == pytest.approx(1.5)
        assert sum(body["current"]["runs_started"]) == 2
        assert sum(body["previous"]["runs_started"]) == 1
        assert {category: sum(counts) for category, counts in body["errors_by_category"].items()} == {
            "infrastructure": 1
        }
        assert [sum(column) for column in zip(*body["heatmap"]["counts"], strict=True)][5] == 1
        assert [sum(column) for column in zip(*body["heatmap"]["counts"], strict=True)][11] == 1

    @pytest.mark.description("Daily buckets over a week count runs, tasks, and errors on their Pacific day.")
    def test_daily_buckets_count_activity(self, fleet: Session) -> None:
        response = _client.get("/admin/explore", params={"last": 7 * 86400})

        body = response.json()
        assert body["step"] == "1d"
        current = body["current"]
        assert sum(current["runs_started"]) == 3
        assert (sum(current["tasks_finished"]), sum(current["tasks_errored"])) == (3, 1)
        assert sum(current["task_samples"]) == 3
        assert sum(sum(counts) for counts in body["errors_by_category"].values()) == 1
        assert sum(map(sum, body["heatmap"]["counts"])) == 3

    @pytest.mark.description("Filters keep only runs that match every chosen agent, user, and organization.")
    def test_filters_narrow_every_series(self, fleet: Session) -> None:
        response = _client.get("/admin/explore", params={"last": 86400, "agent": "agent-b", "user": "ADA@vals.ai"})

        totals = response.json()["totals"]
        assert (totals["runs_started"], totals["tasks_errored"], totals["tasks_finished"]) == (1, 1, 0)
        assert totals["spend_usd"] == pytest.approx(0.5)

    @pytest.mark.description("The breakdown ranks organizations by spend, names them, and sparks their runs.")
    def test_breakdown_ranks_by_spend(self, fleet: Session) -> None:
        response = _client.get("/admin/explore/breakdown", params={"last": 86400, "dimension": "organization"})

        rows = response.json()["rows"]
        assert [row["label"] for row in rows] == ["acme", "default"]
        assert rows[0]["spend_usd"] == pytest.approx(4.5)
        assert sum(rows[0]["runs_series"]) == rows[0]["runs_started"] == 1
        assert rows[1]["previous_spend_usd"] == pytest.approx(2.0)

    @pytest.mark.description("The breakdown returns only as many rows as `limit` asks for.")
    def test_breakdown_honors_the_limit(self, fleet: Session) -> None:
        response = _client.get("/admin/explore/breakdown", params={"last": 86400, "limit": 1})

        assert [row["label"] for row in response.json()["rows"]] == ["acme"]

    @pytest.mark.description("The run list shows every organization's runs newest first, with task counts and spend.")
    def test_runs_list_newest_first(self, fleet: Session) -> None:
        response = _client.get("/admin/explore/runs", params={"last": 86400})

        body = response.json()
        assert body["total"] == 2
        assert [(row["agent"], row["organization"], row["user"]) for row in body["rows"]] == [
            ("agent-b", "default", "ada@vals.ai"),
            ("agent-a", "acme", "bob@acme.com"),
        ]
        assert (body["rows"][1]["tasks_finished"], body["rows"][1]["tasks_total"]) == (2, 2)
        assert body["rows"][1]["spend_usd"] == pytest.approx(4.5)

    @pytest.mark.description("The run list narrows by status and pages with `limit` and `offset`.")
    def test_runs_filter_by_status_and_page(self, fleet: Session) -> None:
        errored = _client.get("/admin/explore/runs", params={"last": 172800, "status": "ERROR"}).json()
        page = _client.get("/admin/explore/runs", params={"last": 172800, "limit": 1, "offset": 1}).json()

        assert [row["agent"] for row in errored["rows"]] == ["agent-b"]
        assert (page["total"], [row["agent"] for row in page["rows"]]) == (3, ["agent-a"])

    @pytest.mark.description("The options list each agent with runs in the window, busiest first.")
    def test_options_list_values_in_the_window(self, fleet: Session) -> None:
        response = _client.get("/admin/explore/options", params={"last": 172800})

        body = response.json()
        assert [(option["value"], option["runs"]) for option in body["agent"]] == [("agent-b", 2), ("agent-a", 1)]
        assert [option["label"] for option in body["organization"]] == ["default", "acme"]
        assert [option["value"] for option in body["user"]] == ["ada@vals.ai", "bob@acme.com"]


@pytest.mark.description("A window that ends before it starts or spans over 400 days is rejected.")
@pytest.mark.parametrize(
    "params",
    [
        {"start": "2026-02-02T00:00:00Z", "end": "2026-02-01T00:00:00Z"},
        {"start": "2024-01-01T00:00:00Z", "end": "2026-01-01T00:00:00Z"},
    ],
)
def test_explore_rejects_bad_windows(monkeypatch: pytest.MonkeyPatch, params: dict[str, str]) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", False)

    response = _client.get("/admin/explore", params=params)

    assert response.status_code == 422


@pytest.mark.description("Windows pick a step that keeps charts between a dozen and a few hundred points.")
@pytest.mark.parametrize(
    ("span", "step"),
    [(timedelta(hours=1), "5m"), (timedelta(days=1), "1h"), (timedelta(days=30), "1d"), (timedelta(days=365), "1w")],
)
def test_step_for_window(span: timedelta, step: str) -> None:
    assert admin_explore.step_for(span) == step


@pytest.mark.description("Daily buckets start at Pacific midnight, including across a daylight saving change.")
def test_daily_axis_follows_pacific_midnights() -> None:
    axis = admin_explore.bucket_axis(
        datetime(2026, 3, 7, 12, tzinfo=PACIFIC).astimezone(UTC), datetime(2026, 3, 10, tzinfo=PACIFIC), "1d"
    )

    assert [moment.astimezone(PACIFIC).isoformat() for moment in axis] == [
        "2026-03-07T00:00:00-08:00",
        "2026-03-08T00:00:00-08:00",
        "2026-03-09T00:00:00-07:00",
    ]


class _WeeklyRuns:
    def __init__(self, buckets: list[datetime]) -> None:
        self.buckets = buckets

    def run_counts(self, span: object) -> list[SimpleNamespace]:
        return [SimpleNamespace(bucket=bucket, runs=1, errored=0, users=1) for bucket in self.buckets]

    def task_counts(self, span: object) -> list[SimpleNamespace]:
        return []

    def task_percentiles(self, span: object) -> list[SimpleNamespace]:
        return [
            SimpleNamespace(
                bucket=bucket, p50_seconds=seconds, p90_seconds=seconds, p99_seconds=seconds, samples=seconds
            )
            for bucket, seconds in zip(self.buckets, (5, 9, 3, 4), strict=True)
        ]

    def spend_amounts(self, span: object) -> list[SimpleNamespace]:
        return []


@pytest.mark.description(
    "A previous window with one more bucket folds its oldest bucket into the first slot and keeps its larger sample."
)
def test_previous_series_keeps_every_bucket() -> None:
    axis = [datetime(2026, 5, 4, 7, tzinfo=UTC) + timedelta(weeks=index) for index in range(4)]

    series = admin_explore._series(_WeeklyRuns(axis), None, axis, 3)  # type: ignore[arg-type]

    assert series.runs_started == [2, 1, 1]
    assert (series.task_p90_seconds, series.task_samples) == ([9, 3, 4], [9, 3, 4])
