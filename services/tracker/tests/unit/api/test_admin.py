from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlmodel import Session

from main import app
from tests.factories import make_benchmark, make_error_result, make_task
from tracker import config
from tracker.api import admin
from tracker.auth.identity import LoginIdentity
from tracker.database.models import Org, RunCost
from tracker.domain import BenchmarkStatus, FailureCategory, TaskStatus

_client = TestClient(app)


def _sign_in(monkeypatch: pytest.MonkeyPatch, email: str | None) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    login = LoginIdentity("U-staff", "google-staff", email, {}, None)
    monkeypatch.setattr(admin, "get_current_login", AsyncMock(return_value=login))


@pytest.mark.description("Only a verified `@vals.ai` login can reach the admin routes, and everyone else sees a 404.")
@pytest.mark.parametrize(
    ("email", "status"),
    [
        ("ada@vals.ai", 200),
        ("Ada@VALS.AI", 200),
        ("eve@acme.com", 404),
        ("eve@vals.ai.acme.com", 404),
        ("eve@eng.vals.ai", 404),
        (None, 404),
    ],
)
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/admin/access"),
        ("POST", "/admin/access"),
        ("GET", "/admin/overview"),
        ("GET", "/admin/live"),
    ],
)
def test_admin_routes_admit_only_vals_staff(
    monkeypatch: pytest.MonkeyPatch, email: str | None, status: int, method: str, path: str
) -> None:
    _sign_in(monkeypatch, email)

    response = _client.request(method, path)

    assert response.status_code == status, response.text


@pytest.mark.description("A request with no login session gets a 404 rather than a login prompt.")
def test_admin_routes_hide_from_anonymous_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(
        admin, "get_current_login", AsyncMock(side_effect=HTTPException(status_code=403, detail="Log in first"))
    )

    response = _client.get("/admin/access")

    assert response.status_code == 404
    assert response.json() == {"detail": "Not Found"}


@pytest.fixture(autouse=True)
def _fresh_overview() -> None:
    admin.overview_cache.clear()


@pytest.mark.description(
    "The overview totals runs, tasks, latency, failures, and spend across every organization. "
    "Work that finishes inside the window counts even when it started before it."
)
def test_overview_summarizes_the_whole_fleet(monkeypatch: pytest.MonkeyPatch, database_session: Session) -> None:
    _sign_in(monkeypatch, "ada@vals.ai")
    now = datetime.now(UTC)
    acme = Org(id=uuid4(), name="acme", storage_key="acme-bucket")
    database_session.add(acme)
    finished = make_benchmark(
        status=BenchmarkStatus.FINISHED,
        org_id=acme.id,
        started_by_email="bob@acme.com",
        started_at=now - timedelta(hours=3),
    )
    finished.finished_at = now - timedelta(hours=1)
    running = make_benchmark(started_by_email="ada@vals.ai", started_at=now - timedelta(hours=2))
    stale = make_benchmark(org_id=acme.id, started_by_email="BOB@acme.com", started_at=now - timedelta(days=30))
    database_session.add_all([finished, running, stale])
    database_session.commit()
    done = [
        make_task(
            finished,
            f"done-{minutes}",
            status=TaskStatus.FINISHED,
            started_at=now - timedelta(hours=3),
        )
        for minutes in (10, 20, 30, 40)
    ]
    failed = make_task(
        finished,
        "failed",
        status=TaskStatus.ERROR,
        started_at=now - timedelta(hours=3),
        finished_at=now - timedelta(hours=2),
    )
    queued = make_task(running, "queued", started_at=now - timedelta(minutes=5))
    straddling = make_task(
        stale,
        "straddling",
        status=TaskStatus.ERROR,
        started_at=now - timedelta(days=10),
        finished_at=now - timedelta(hours=1),
    )
    database_session.add_all([*done, failed, queued, straddling])
    database_session.commit()
    for minutes, task in zip((10, 20, 30, 40), done, strict=True):
        task.finished_at = now - timedelta(hours=3) + timedelta(minutes=minutes)
    database_session.commit()
    database_session.add(make_error_result(failed, "boom", now - timedelta(hours=2), category=FailureCategory.AGENT))
    database_session.add_all(
        [
            RunCost(benchmark_id=finished.id, cost_type="sandbox", provider="daytona", amount_usd=12.5, updated_at=now),
            RunCost(benchmark_id=running.id, cost_type="search", provider="exa", amount_usd=0.25, updated_at=now),
        ]
    )
    database_session.commit()

    overview: dict[str, Any] = _client.get("/admin/overview", params={"days": 7}).json()
    users: list[dict[str, Any]] = overview["users"]
    organizations: list[dict[str, Any]] = overview["organizations"]

    assert overview["live"]["runs_in_progress"] == 2
    assert overview["live"]["tasks_queued"] == 1
    assert _client.get("/admin/live").json() == overview["live"]
    totals = overview["totals"]
    assert (totals["users"], totals["active_users"]) == (2, 2)
    assert (totals["organizations"], totals["active_organizations"]) == (2, 2)
    assert (totals["runs_started"], totals["runs_finished"]) == (2, 1)
    assert (totals["tasks_started"], totals["tasks_finished"], totals["tasks_errored"]) == (6, 4, 2)
    assert totals["spend_usd"] == 12.75
    assert overview["task_latency"] == {
        "p50_seconds": 1200.0,
        "p90_seconds": 2400.0,
        "p99_seconds": 2400.0,
        "samples": 4,
    }
    assert overview["run_latency"]["samples"] == 1
    assert overview["failures"] == [{"category": "agent", "phase": None, "count": 1}]
    assert [row["cost_type"] for row in overview["spend_by_type"]] == ["sandbox", "search"]
    assert [(row["name"], row["spend_usd"]) for row in organizations] == [("acme", 12.5), ("default", 0.25)]
    assert users[0] == {
        "email": "bob@acme.com",
        "organization": "acme",
        "runs": 1,
        "spend_usd": 12.5,
        "last_run_at": users[0]["last_run_at"],
    }
    runs_per_day = [day["runs_started"] for day in cast(list[dict[str, int]], overview["series"])]
    assert overview["granularity"] == "day"
    assert sum(runs_per_day) == 2

    hourly: dict[str, Any] = _client.get("/admin/overview", params={"days": 1}).json()
    runs_per_hour = [hour["runs_started"] for hour in cast(list[dict[str, int]], hourly["series"])]
    assert hourly["granularity"] == "hour"
    assert len(runs_per_hour) in (24, 25)
    assert sum(runs_per_hour) == 2


@pytest.mark.description("A local Tracker without login opens the admin routes to its single user.")
def test_local_tracker_opens_admin_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", False)

    response = _client.get("/admin/access")

    assert response.json() == {"staff": True, "email": None}


@pytest.mark.description(
    "The overview compares the range with the one before it and ranks organizations by how much their spend moved."
)
def test_overview_compares_with_the_previous_range(monkeypatch: pytest.MonkeyPatch, database_session: Session) -> None:
    _sign_in(monkeypatch, "ada@vals.ai")
    now = datetime.now(UTC)
    acme = Org(id=uuid4(), name="acme", storage_key="acme-bucket")
    database_session.add(acme)
    earlier = make_benchmark(org_id=acme.id, started_by_email="bob@acme.com", started_at=now - timedelta(days=10))
    recent = make_benchmark(org_id=acme.id, started_by_email="bob@acme.com", started_at=now - timedelta(hours=2))
    newcomer = make_benchmark(started_by_email="cy@example.com", started_at=now - timedelta(hours=1))
    database_session.add_all([earlier, recent, newcomer])
    database_session.commit()
    database_session.add_all(
        [
            RunCost(
                benchmark_id=earlier.id,
                cost_type="model",
                provider="openai",
                amount_usd=4.0,
                usage_end=now - timedelta(days=10),
                updated_at=now,
            ),
            RunCost(
                benchmark_id=recent.id,
                cost_type="sandbox",
                provider="daytona",
                amount_usd=10.0,
                usage_end=now - timedelta(hours=2),
                updated_at=now,
            ),
        ]
    )
    database_session.commit()

    overview: dict[str, Any] = _client.get("/admin/overview", params={"days": 7}).json()

    assert (overview["totals"]["new_users"], overview["totals"]["active_users"]) == (1, 2)
    previous = overview["previous"]
    assert (previous["runs_started"], previous["active_users"], previous["spend_usd"]) == (1, 1, 4.0)
    assert previous["new_users"] == 1
    assert overview["movers"][0] == {
        "name": "acme",
        "spend_usd": 10.0,
        "previous_spend_usd": 4.0,
        "runs": 1,
        "previous_runs": 1,
        "tasks": 0,
        "tasks_errored": 0,
    }
    days = cast(list[dict[str, Any]], overview["spend_days"])
    assert sum(day["costs"]["daytona"] for day in days) == 10.0
    assert overview["month"]["month_to_date_usd"] >= 10.0
    assert overview["month"]["projected_usd"] >= overview["month"]["month_to_date_usd"]
