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
from tracker.database.models import Org, OrgBillingContact, OrgRunHold, RunCost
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
        ("GET", "/admin/orgs"),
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
    admin.totals_cache.clear()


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


@pytest.mark.description(
    "A local Tracker without login opens the admin routes to its single user and exposes any configured admin URL."
)
def test_local_tracker_opens_admin_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", False)
    monkeypatch.setattr(config, "ADMIN_URL", None)

    assert _client.get("/admin/access").json() == {"staff": True, "email": None, "url": None}

    monkeypatch.setattr(config, "ADMIN_URL", "https://admin.valkyrie.vals.ai")
    assert _client.get("/admin/access").json() == {
        "staff": True,
        "email": None,
        "url": "https://admin.valkyrie.vals.ai",
    }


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


@pytest.mark.description(
    "The admin organization directory lists zero-run signups with hold state and supports search, hold filtering, and detail lookup."
)
def test_admin_org_directory_lists_zero_run_and_held_orgs(
    monkeypatch: pytest.MonkeyPatch, database_session: Session
) -> None:
    _sign_in(monkeypatch, "ada@vals.ai")
    now = datetime.now(UTC)
    new_signup = Org(id=uuid4(), name="anduril-eval")
    active_org = Org(id=uuid4(), name="acme-labs")
    database_session.add_all([new_signup, active_org])
    database_session.flush()
    database_session.add_all(
        [
            OrgBillingContact(
                org_id=new_signup.id,
                email="alice@anduril.com",
                started_at=now - timedelta(minutes=5),
                has_payment_method=False,
            ),
            OrgRunHold(
                org_id=new_signup.id,
                reason="Balance is $0.00.",
                held_at=now - timedelta(minutes=5),
            ),
            OrgBillingContact(
                org_id=active_org.id,
                email="bob@acme.com",
                started_at=now - timedelta(days=2),
                has_payment_method=True,
            ),
            make_benchmark(org_id=active_org.id, started_by_email="bob@acme.com", started_at=now - timedelta(hours=1)),
        ]
    )
    database_session.commit()

    directory = _client.get("/admin/orgs")
    assert directory.status_code == 200
    body = directory.json()
    assert body["total"] >= 2
    assert body["orgs"][0]["name"] == "anduril-eval"
    assert body["orgs"][0]["runs_count"] == 0
    assert body["orgs"][0]["held"] is True
    assert body["orgs"][0]["hold_reason"] == "Balance is $0.00."

    held = _client.get("/admin/orgs", params={"held_only": True}).json()
    assert [row["org_id"] for row in held["orgs"]] == [str(new_signup.id)]

    searched = _client.get("/admin/orgs", params={"q": "alice@anduril"}).json()
    assert [row["org_id"] for row in searched["orgs"]] == [str(new_signup.id)]

    detail = _client.get(f"/admin/orgs/{new_signup.id}")
    assert detail.status_code == 200
    assert detail.json()["email"] == "alice@anduril.com"
    assert _client.get(f"/admin/orgs/{uuid4()}").status_code == 404


@pytest.mark.description(
    "All-time totals and explore runs filter by audience between external and internal Vals staff."
)
def test_admin_totals_and_audience_filter(monkeypatch: pytest.MonkeyPatch, database_session: Session) -> None:
    _sign_in(monkeypatch, "ada@vals.ai")
    admin.totals_cache.clear()
    now = datetime.now(UTC)
    ext_org = Org(id=uuid4(), name="acme", storage_key="acme-bucket")
    int_org = Org(id=uuid4(), name="vals-internal", storage_key="vals-bucket")
    database_session.add_all([ext_org, int_org])
    ext_run = make_benchmark(
        org_id=ext_org.id, started_by_email="bob@acme.com", started_at=now - timedelta(hours=2), name="ext-eval"
    )
    int_run = make_benchmark(
        org_id=int_org.id, started_by_email="rayan@vals.ai", started_at=now - timedelta(hours=1), name="int-eval"
    )
    database_session.add_all([ext_run, int_run])
    database_session.commit()
    database_session.add_all(
        [
            make_task(ext_run, "t-1", status=TaskStatus.FINISHED),
            make_task(int_run, "t-2", status=TaskStatus.ERROR),
            RunCost(
                benchmark_id=ext_run.id,
                cost_type="model",
                provider="openai",
                amount_usd=8.0,
                usage_end=now - timedelta(hours=2),
                updated_at=now,
            ),
            RunCost(
                benchmark_id=int_run.id,
                cost_type="model",
                provider="anthropic",
                amount_usd=20.0,
                usage_end=now - timedelta(hours=1),
                updated_at=now,
            ),
        ]
    )
    database_session.commit()

    all_totals = _client.get("/admin/totals").json()
    ext_totals = _client.get("/admin/totals", params={"audience": "external"}).json()
    int_totals = _client.get("/admin/totals", params={"audience": "internal"}).json()

    assert (all_totals["runs_total"], all_totals["tasks_total"], all_totals["spend_usd"]) == (2, 2, 28.0)
    assert (ext_totals["runs_total"], ext_totals["tasks_finished"], ext_totals["spend_usd"]) == (1, 1, 8.0)
    assert (int_totals["runs_total"], int_totals["tasks_errored"], int_totals["spend_usd"]) == (1, 1, 20.0)

    ext_runs = _client.get("/admin/explore/runs", params={"audience": "external"}).json()
    int_runs = _client.get("/admin/explore/runs", params={"audience": "internal"}).json()
    assert [row["name"] for row in ext_runs["rows"]] == ["ext-eval"]
    assert [row["name"] for row in int_runs["rows"]] == ["int-eval"]

    ext_options = _client.get("/admin/explore/options", params={"audience": "external"}).json()
    assert [opt["value"] for opt in ext_options["user"]] == ["bob@acme.com"]


@pytest.mark.description("Staff run detail returns cross-tenant metadata, spend by type, and errored tasks.")
def test_admin_run_detail_returns_errors_and_spend(monkeypatch: pytest.MonkeyPatch, database_session: Session) -> None:
    _sign_in(monkeypatch, "ada@vals.ai")
    now = datetime.now(UTC)
    acme = Org(id=uuid4(), name="acme", storage_key="acme-bucket")
    database_session.add(acme)
    run = make_benchmark(
        org_id=acme.id,
        started_by_email="bob@acme.com",
        started_at=now - timedelta(minutes=30),
        status=BenchmarkStatus.ERROR,
        name="nightly-eval",
    )
    run.finished_at = now - timedelta(minutes=10)
    database_session.add(run)
    database_session.commit()
    failed_task = make_task(
        run,
        "task-fail-1",
        status=TaskStatus.ERROR,
        started_at=now - timedelta(minutes=25),
    )
    database_session.add(failed_task)
    database_session.commit()
    failed_task.finished_at = now - timedelta(minutes=20)
    database_session.commit()
    database_session.add_all(
        [
            make_error_result(
                failed_task,
                "sandbox timed out",
                now - timedelta(minutes=20),
                category=FailureCategory.AGENT,
            ),
            RunCost(
                benchmark_id=run.id,
                cost_type="model",
                provider="openai",
                amount_usd=3.25,
                usage_end=now - timedelta(minutes=10),
                updated_at=now,
            ),
            RunCost(
                benchmark_id=run.id,
                cost_type="sandbox",
                provider="daytona",
                amount_usd=1.5,
                usage_end=now - timedelta(minutes=10),
                updated_at=now,
            ),
        ]
    )
    database_session.commit()

    detail = _client.get(f"/admin/runs/{run.id}").json()

    assert detail["organization"] == "acme"
    assert detail["spend_usd"] == 4.75
    assert detail["spend_by_type"] == {"daytona": 1.5, "generation": 3.25}
    assert detail["errored_tasks"] == [
        {
            "task_id": "task-fail-1",
            "category": FailureCategory.AGENT.value,
            "phase": None,
            "cause_code": None,
            "error_message": "sandbox timed out",
            "duration_seconds": 300.0,
        }
    ]
    assert _client.get(f"/admin/runs/{uuid4()}").status_code == 404
