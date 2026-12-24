from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from benchmark_service import SandboxProvider
from benchmark_service.sandbox import Checkpoint, CheckpointKind, SandboxCapabilities
from sqlalchemy import Engine
from sqlmodel import Session, select

from tests.factories import make_benchmark, make_task
from tests.utils import TEST_ORG_ID
from tracker.api.single_task import get_task_checkpoints
from tracker.database.models import Benchmark, Org, SandboxCheckpointRecord
from tracker.domain import TaskStatus
from tracker.executor.control_queue import task_attempt_id
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.sandbox_checkpoint import SandboxCheckpointRepository
from tracker.services.checkpoints.sweep import sweep_checkpoints


@pytest.mark.description(
    "Recording is idempotent, and each checkpoint lasts 24 hours unless two newer ones of its attempt expire it sooner."
)
def test_record_keeps_the_latest_two(postgres_session: Session) -> None:
    postgres_session.add(Org(id=TEST_ORG_ID, name="default"))
    postgres_session.commit()
    benchmark = make_benchmark()
    postgres_session.add(benchmark)
    postgres_session.commit()
    repository = SandboxCheckpointRepository(postgres_session)
    start = datetime(2026, 12, 21, 7, 0, tzinfo=UTC)
    taken = [start + timedelta(minutes=5 * index) for index in range(3)]

    for ref, attempt_id, created_at in [
        ("snap-0", "attempt-1", taken[0]),
        ("other", "attempt-2", taken[0]),
        ("snap-1", "attempt-1", taken[1]),
        ("snap-1", "attempt-1", taken[1]),
        ("snap-2", "attempt-1", taken[2]),
    ]:
        repository.record(
            SandboxCheckpointRecord(
                provider="daytona_v2",
                ref=ref,
                benchmark_id=benchmark.id,
                attempt_id=attempt_id,
                sandbox_id="sbx-1",
                kind="memory",
                reason="timer",
                created_at=created_at,
            )
        )
        postgres_session.commit()

    day = timedelta(hours=24)
    rows = postgres_session.exec(select(SandboxCheckpointRecord)).all()
    assert {row.ref: row.expires_at for row in rows} == {
        "snap-0": taken[2],
        "other": taken[0] + day,
        "snap-1": taken[1] + day,
        "snap-2": taken[2] + day,
    }


@pytest.mark.description(
    "A checkpoint whose delete failed keeps its expiry and its retry time when the attempt takes another checkpoint."
)
def test_postponed_delete_survives_a_new_capture(postgres_session: Session) -> None:
    postgres_session.add(Org(id=TEST_ORG_ID, name="default"))
    postgres_session.commit()
    benchmark = make_benchmark()
    postgres_session.add(benchmark)
    postgres_session.commit()
    repository = SandboxCheckpointRepository(postgres_session)
    start = datetime(2026, 12, 21, 7, 0, tzinfo=UTC)
    retry_at = start + timedelta(hours=1)

    for index in range(4):
        repository.record(
            SandboxCheckpointRecord(
                provider="daytona_v2",
                ref=f"snap-{index}",
                benchmark_id=benchmark.id,
                attempt_id="attempt-1",
                sandbox_id="sbx-1",
                kind="memory",
                reason="timer",
                created_at=start + timedelta(minutes=5 * index),
            )
        )
        if index == 2:
            repository.postpone_deletion("daytona_v2", "snap-0", retry_at)
        postgres_session.commit()

    assert [row.ref for row in repository.expired(start + timedelta(minutes=16), 10)] == ["snap-1"]
    assert [row.ref for row in repository.expired(retry_at, 10)] == ["snap-0", "snap-1"]
    assert repository.count_undeleted(start + timedelta(minutes=10)) == 1


@dataclass
class _Provider:
    deleted: list[str] = field(default_factory=list)

    @property
    def capabilities(self) -> SandboxCapabilities:
        return SandboxCapabilities(checkpoints=frozenset(CheckpointKind))

    async def delete_checkpoint(self, checkpoint: Checkpoint) -> None:
        self.deleted.append(checkpoint.ref)


@pytest.mark.description(
    "The leader rotates memory checkpoints per attempt, preserves files and expires the remaining snapshots after 24 hours."
)
async def test_leader_sweeps_expired_snapshots(postgres_engine: Engine) -> None:
    now = datetime.now(UTC)
    with Session(postgres_engine, expire_on_commit=False) as session:
        session.add(Org(id=TEST_ORG_ID, name="default"))
        session.commit()
        benchmark = make_benchmark()
        session.add(benchmark)
        session.commit()
        ended = make_task(benchmark, "ended", status=TaskStatus.FINISHED, started_at=now - timedelta(hours=2))
        ended.finished_at = now - timedelta(hours=1)
        live = make_task(benchmark, "live", status=TaskStatus.IN_PROGRESS, started_at=now - timedelta(hours=1))
        session.add_all([ended, live])
        session.commit()
        repository = SandboxCheckpointRepository(session)
        for ref, task, age in [
            ("oldest", ended, 105),
            ("second", ended, 90),
            ("newest", ended, 75),
            ("live", live, 30),
            ("files", ended, 20),
            ("newest", ended, 75),
        ]:
            repository.record(
                SandboxCheckpointRecord(
                    provider="daytona_v2",
                    ref=ref,
                    benchmark_id=benchmark.id,
                    attempt_id=task_attempt_id(task.id, task.started_at),
                    sandbox_id="sbx-1",
                    kind="files" if ref == "files" else "memory",
                    reason="timer",
                    created_at=now - timedelta(minutes=age),
                )
            )
        session.commit()
    provider = _Provider()

    @asynccontextmanager
    async def open_provider(benchmark: Benchmark, org: Org) -> AsyncGenerator[SandboxProvider]:
        yield cast(SandboxProvider, provider)

    outcomes = await sweep_checkpoints(postgres_engine, now=now, open_provider=open_provider)

    assert outcomes["deleted"] == 1
    assert provider.deleted == ["oldest"]

    with Session(postgres_engine) as session:
        repository = SandboxCheckpointRepository(session)
        assert not repository.expired(now, 10)
        assert [row.ref for row in repository.expired(now + timedelta(hours=24), 10)] == ["second", "newest", "live"]
        assert repository.benchmarks_since(now - timedelta(days=1)) == {benchmark.id}
        assert not repository.mark_deleted("daytona_v2", "oldest", now)


@pytest.mark.description(
    "Task checkpoints cover only the current attempt, newest first, and report each one as saved, expired or deleted."
)
def test_task_checkpoints_report_the_current_attempt(postgres_session: Session) -> None:
    org = Org(id=TEST_ORG_ID, name="default")
    postgres_session.add(org)
    postgres_session.commit()
    benchmark = make_benchmark()
    postgres_session.add(benchmark)
    postgres_session.commit()
    task = make_task(benchmark, "task-1", status=TaskStatus.IN_PROGRESS)
    postgres_session.add(task)
    postgres_session.commit()
    attempt_id = task_attempt_id(task.id, task.started_at)
    now = datetime.now(UTC)
    for minutes, attempt, expires_in, deleted in [
        (30, attempt_id, -10, True),
        (20, attempt_id, -5, False),
        (10, attempt_id, 60, False),
        (5, "earlier-attempt", 60, False),
    ]:
        postgres_session.add(
            SandboxCheckpointRecord(
                provider="daytona_v2",
                ref=f"snap-{minutes}",
                benchmark_id=benchmark.id,
                attempt_id=attempt,
                sandbox_id="sbx-1",
                kind="memory",
                reason="timer",
                created_at=now - timedelta(minutes=minutes),
                expires_at=now + timedelta(minutes=expires_in),
                deleted_at=now if deleted else None,
            )
        )
    postgres_session.commit()

    response = get_task_checkpoints(
        BenchmarkRepository(postgres_session),
        SandboxCheckpointRepository(postgres_session),
        benchmark.id,
        "task-1",
        benchmark,
        org,
    )

    assert response.attempt_id == attempt_id
    assert [checkpoint.state for checkpoint in response.checkpoints] == ["saved", "expired", "deleted"]
