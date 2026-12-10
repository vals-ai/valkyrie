from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError
from sqlmodel import Session

import tracker.database.session as database_session
from executor_protocol import ExecutorDispatchStatus
from main import app
from tracker.database.models import Benchmark, ExecutorDispatch, ExecutorRelease
from tracker.domain import ExecutorDispatchKind
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.services import health

_client = TestClient(app)


def _report(monkeypatch: pytest.MonkeyPatch, **checks: bool) -> None:
    monkeypatch.setattr("main.check_database_connection", lambda: checks.get("database", True))
    monkeypatch.setattr("main.scheduler_running", lambda: checks.get("scheduler", True))
    monkeypatch.setattr("main.dispatches_recovered", lambda: checks.get("dispatch_recovery", True))
    monkeypatch.setattr("main.background_jobs_running", lambda: checks.get("background_jobs", True))


@pytest.mark.description("Readiness returns 200 with every check ok when the Tracker is healthy.")
def test_readiness_reports_ok(monkeypatch: pytest.MonkeyPatch) -> None:
    _report(monkeypatch)

    response = _client.get("/health/ready")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "checks": {"database": "ok", "scheduler": "ok", "dispatch_recovery": "ok", "background_jobs": "ok"},
    }


@pytest.mark.description("Readiness returns 503 and names the failing check when the scheduler has stopped.")
def test_readiness_names_the_failing_check(monkeypatch: pytest.MonkeyPatch) -> None:
    _report(monkeypatch, scheduler=False)

    response = _client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["status"] == "degraded"
    assert response.json()["checks"]["scheduler"] == "failing"
    assert response.json()["checks"]["database"] == "ok"


@pytest.mark.description("Readiness skips the dispatch query and fails it too when the database is down.")
def test_readiness_skips_dispatch_query_without_database(monkeypatch: pytest.MonkeyPatch) -> None:
    _report(monkeypatch, database=False)
    monkeypatch.setattr("main.dispatches_recovered", lambda: pytest.fail("queried the database"))

    response = _client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["checks"]["dispatch_recovery"] == "failing"


@pytest.mark.description("Background jobs count as running only while every Tracker loop thread is alive.")
def test_background_jobs_need_every_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Thread:
        def __init__(self, name: str) -> None:
            self.name = name

        def is_alive(self) -> bool:
            return True

    threads = [_Thread(name) for name in health.BACKGROUND_THREADS]
    monkeypatch.setattr("threading.enumerate", lambda: threads)
    assert health.background_jobs_running()

    monkeypatch.setattr("threading.enumerate", lambda: threads[1:])
    assert not health.background_jobs_running()


@pytest.mark.description(
    "Dispatch recovery counts as stalled once a dispatch has missed its claim deadline by over five minutes."
)
@pytest.mark.parametrize(("overdue", "recovered"), [(timedelta(minutes=1), True), (timedelta(minutes=10), False)])
def test_dispatch_recovery_stalls_on_old_expired_dispatches(
    overdue: timedelta,
    recovered: bool,
    control_postgres_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = control_postgres_session
    release = ExecutorRelease(
        id="readiness-release",
        artifact_uri="source:///artifacts/runner/src",
        artifact_digest="a" * 64,
        protocol_version="3",
    )
    session.add_all([release, example_benchmark_object])
    session.flush()
    session.add(
        ExecutorDispatch(
            id=uuid4(),
            benchmark_id=example_benchmark_object.id,
            kind=ExecutorDispatchKind.START,
            executor_release_id=release.id,
            executor_artifact_uri=release.artifact_uri,
            executor_artifact_digest=release.artifact_digest,
            executor_protocol_version=release.protocol_version,
            status=ExecutorDispatchStatus.QUEUED,
            claim_deadline_at=datetime.now(UTC).replace(tzinfo=None) - overdue,
        )
    )
    session.commit()
    monkeypatch.setattr(database_session, "engine", session.get_bind())

    assert health.dispatches_recovered() is recovered


@pytest.mark.description("Dispatch recovery counts as failing when its query hits a database error.")
def test_dispatch_recovery_fails_on_database_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    def _raise(*_: object) -> None:
        raise OperationalError("SELECT 1", {}, Exception("connection lost"))

    monkeypatch.setattr(ExecutorDispatchRepository, "now", _raise)

    assert health.dispatches_recovered() is False
