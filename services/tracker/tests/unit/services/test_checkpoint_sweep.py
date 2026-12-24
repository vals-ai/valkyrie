from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import cast
from uuid import uuid4

import pytest
from benchmark_service import SandboxProvider
from benchmark_service.sandbox import (
    Checkpoint,
    CheckpointKind,
    SandboxCapabilities,
    SandboxError,
    SandboxNotFoundError,
    SavedCheckpoint,
)
from sqlmodel import Session, select

from tests.factories import make_benchmark, make_task
from tracker import config
from tracker.database.models import Benchmark, Org, SandboxCheckpointRecord, SandboxRecord, Task
from tracker.domain import TaskStatus
from tracker.executor.control_queue import task_attempt_id
from tracker.services.checkpoints import sweep
from tracker.services.checkpoints.capture import checkpoint_name, named_attempt
from tracker.services.checkpoints.sweep import AutomaticCheckpointSweep, sweep_checkpoints

NOW = datetime(2026, 12, 21, 12, tzinfo=UTC)


@dataclass
class FakeProvider:
    listing: list[SavedCheckpoint] = field(default_factory=list)
    errors: dict[str, BaseException] = field(default_factory=dict)
    deleted: list[str] = field(default_factory=list)
    listable: bool = True

    @property
    def capabilities(self) -> SandboxCapabilities:
        return SandboxCapabilities(
            checkpoints=frozenset(CheckpointKind),
            checkpoint_listing=frozenset({CheckpointKind.MEMORY}) if self.listable else frozenset(),
        )

    async def delete_checkpoint(self, checkpoint: Checkpoint) -> None:
        if checkpoint.ref in self.errors:
            raise self.errors[checkpoint.ref]
        self.deleted.append(checkpoint.ref)

    async def list_checkpoints(self, kind: CheckpointKind, name_prefix: str) -> AsyncIterator[SavedCheckpoint]:
        for saved in self.listing:
            if saved.name.startswith(name_prefix):
                yield saved


@dataclass
class Opener:
    provider: FakeProvider
    failure: BaseException | None = None
    opened: list[Benchmark] = field(default_factory=list)

    @asynccontextmanager
    async def __call__(self, benchmark: Benchmark, org: Org) -> AsyncGenerator[SandboxProvider]:
        if self.failure is not None:
            raise self.failure
        self.opened.append(benchmark)
        yield cast(SandboxProvider, self.provider)


def _run(session: Session) -> Benchmark:
    benchmark = make_benchmark(session=None)
    session.add(benchmark)
    session.commit()
    return benchmark


def _task(session: Session, benchmark: Benchmark, status: TaskStatus) -> Task:
    task = make_task(benchmark, f"task-{uuid4().hex[:6]}", status=status, started_at=NOW - timedelta(hours=2))
    if status in (TaskStatus.FINISHED, TaskStatus.ERROR):
        task.finished_at = NOW - timedelta(hours=1)
    session.add(task)
    session.commit()
    return task


def _attempt(task: Task) -> str:
    return task_attempt_id(task.id, task.started_at)


def _record(
    session: Session, benchmark: Benchmark, attempt_id: str, ref: str, *, created_at: datetime = NOW - timedelta(days=1)
) -> SandboxCheckpointRecord:
    row = SandboxCheckpointRecord(
        provider="daytona_v2",
        ref=ref,
        benchmark_id=benchmark.id,
        attempt_id=attempt_id,
        sandbox_id="sbx-1",
        kind="memory",
        reason="timer",
        created_at=created_at,
        expires_at=created_at + timedelta(hours=24),
    )
    session.add(row)
    session.commit()
    return row


def _deleted_at(session: Session) -> dict[str, datetime | None]:
    session.expire_all()
    return {row.ref: row.deleted_at for row in session.exec(select(SandboxCheckpointRecord)).all()}


def _saved(attempt_id: str, ref: str, *, age: timedelta, sequence: int = 1) -> SavedCheckpoint:
    return SavedCheckpoint(
        checkpoint=Checkpoint(provider="daytona_v2", kind=CheckpointKind.MEMORY, ref=ref),
        name=checkpoint_name(attempt_id, sequence),
        created_at=NOW - age,
    )


@pytest.mark.description("Recorded snapshots expire at their deadline regardless of whether the attempt has ended.")
async def test_expiry_is_independent_of_attempt_state(database_session: Session) -> None:
    benchmark = _run(database_session)
    finished = _task(database_session, benchmark, TaskStatus.FINISHED)
    running = _task(database_session, benchmark, TaskStatus.IN_PROGRESS)
    _record(database_session, benchmark, _attempt(finished), "snap-ended", created_at=NOW - timedelta(hours=2))
    _record(database_session, benchmark, _attempt(running), "snap-due")
    provider = FakeProvider(listing=[_saved(_attempt(finished), "snap-ended", age=timedelta(days=2))])
    bind = database_session.get_bind()

    await sweep_checkpoints(bind, now=NOW, open_provider=Opener(provider))
    await sweep_checkpoints(bind, now=NOW, open_provider=Opener(provider))

    assert provider.deleted == ["snap-due"]
    assert _deleted_at(database_session)["snap-ended"] is None

    await sweep_checkpoints(bind, now=NOW + timedelta(hours=22), open_provider=Opener(provider), discover=False)

    assert provider.deleted == ["snap-due", "snap-ended"]


@pytest.mark.description(
    "An executor crash before its first registration leaves an orphan discoverable through its sandbox."
)
async def test_orphan_without_any_checkpoint_rows(database_session: Session) -> None:
    run = _run(database_session)
    finished = _task(database_session, run, TaskStatus.FINISHED)
    database_session.add(
        SandboxRecord(
            provider="daytona_v2",
            sandbox_id="sbx",
            benchmark_id=run.id,
            created_at=NOW - timedelta(days=2),
            attempt_id=_attempt(finished),
        )
    )
    database_session.commit()
    provider = FakeProvider(listing=[_saved(_attempt(finished), "first", age=timedelta(hours=24))])
    opener = Opener(provider)

    await sweep_checkpoints(database_session.get_bind(), now=NOW, open_provider=opener, discover=False)

    assert opener.opened == []

    await sweep_checkpoints(database_session.get_bind(), now=NOW, open_provider=opener)

    assert provider.deleted == ["first"]


@pytest.mark.description(
    "A checkpoint the provider no longer has is marked deleted, and a failed delete stays pending for the next sweep."
)
async def test_missing_is_deleted_and_failure_is_retried(database_session: Session) -> None:
    benchmark = _run(database_session)
    finished = _task(database_session, benchmark, TaskStatus.ERROR)
    _record(database_session, benchmark, _attempt(finished), "snap-gone")
    _record(database_session, benchmark, _attempt(finished), "snap-stuck")
    provider = FakeProvider(errors={"snap-gone": SandboxNotFoundError("gone"), "snap-stuck": SandboxError("busy")})

    outcomes = await sweep_checkpoints(database_session.get_bind(), now=NOW, open_provider=Opener(provider))

    assert (outcomes["already_absent"], outcomes["delete_failed"]) == (1, 1)
    deleted_at = _deleted_at(database_session)
    assert deleted_at["snap-gone"] is not None
    assert deleted_at["snap-stuck"] is None

    provider.errors.clear()
    await sweep_checkpoints(
        database_session.get_bind(), now=NOW + sweep.DELETE_RETRY_DELAY, open_provider=Opener(provider)
    )

    assert provider.deleted == ["snap-stuck"]


@pytest.mark.description(
    "Snapshots that can't be deleted wait an hour behind newer ones, and each sweep counts them once overdue."
)
async def test_stuck_snapshots_do_not_block_later_ones(
    database_session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sweep, "DELETES_PER_SWEEP", 2)
    benchmark = _run(database_session)
    attempt = _attempt(_task(database_session, benchmark, TaskStatus.FINISHED))
    for index, ref in enumerate(("in-use-1", "in-use-2", "healthy")):
        created_at = NOW - timedelta(days=2) + timedelta(seconds=index)
        _record(database_session, benchmark, attempt, ref, created_at=created_at)
    provider = FakeProvider(errors={ref: SandboxError("in use") for ref in ("in-use-1", "in-use-2")})
    bind = database_session.get_bind()

    first = await sweep_checkpoints(bind, now=NOW, open_provider=Opener(provider))
    second = await sweep_checkpoints(bind, now=NOW + timedelta(minutes=1), open_provider=Opener(provider))

    assert (first["delete_failed"], first["deferred"]) == (2, 1)
    assert provider.deleted == ["healthy"]
    assert (first["overdue"], second["overdue"]) == (3, 2)


@pytest.mark.description("Orphan discovery never opens a customer's own sandbox account.")
async def test_listing_skips_customer_accounts(database_session: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    benchmark = _run(database_session)
    benchmark.arguments = benchmark.arguments.model_copy(update={"sandbox_provider_secret_name": "org-daytona"})
    database_session.add(benchmark)
    database_session.add(
        SandboxRecord(provider="daytona_v2", sandbox_id="sbx", benchmark_id=benchmark.id, created_at=NOW)
    )
    database_session.commit()
    opener = Opener(FakeProvider())

    await sweep_checkpoints(database_session.get_bind(), now=NOW, open_provider=opener)

    assert opener.opened == []


@pytest.mark.description("When a run's sandbox account cannot be opened, its rows are counted and left pending.")
async def test_unavailable_account_leaves_rows(database_session: Session) -> None:
    benchmark = _run(database_session)
    finished = _task(database_session, benchmark, TaskStatus.STOPPED)
    _record(database_session, benchmark, _attempt(finished), "snap-1")
    _record(database_session, benchmark, _attempt(finished), "snap-2")
    opener = Opener(FakeProvider(), failure=RuntimeError("secret is gone"))

    outcomes = await sweep_checkpoints(database_session.get_bind(), now=NOW, open_provider=opener)

    assert outcomes["account_unavailable"] == 2
    assert set(_deleted_at(database_session).values()) == {None}


@pytest.mark.description("A sweep stops deleting at its per-sweep limit and counts the rest as deferred.")
async def test_sweep_is_bounded(database_session: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sweep, "DELETES_PER_SWEEP", 2)
    benchmark = _run(database_session)
    finished = _task(database_session, benchmark, TaskStatus.FINISHED)
    for index in range(5):
        _record(
            database_session,
            benchmark,
            _attempt(finished),
            f"snap-{index}",
            created_at=NOW - timedelta(days=2) + timedelta(seconds=index),
        )
    provider = FakeProvider()

    outcomes = await sweep_checkpoints(database_session.get_bind(), now=NOW, open_provider=Opener(provider))

    assert provider.deleted == ["snap-0", "snap-1"]
    assert (outcomes["deleted"], outcomes["deferred"]) == (2, 3)


@pytest.mark.description(
    "Listing deletes only old, unrecorded checkpoints of attempts whose sandbox this deployment recorded."
)
async def test_listing_deletes_only_our_old_unrecorded_checkpoints(database_session: Session) -> None:
    benchmark = _run(database_session)
    finished = _task(database_session, benchmark, TaskStatus.FINISHED)
    leased = str(uuid4())
    idle = _run(database_session)
    older = _attempt(_task(database_session, idle, TaskStatus.FINISHED))
    for run, attempt_id, days in ((benchmark, _attempt(finished), 2), (benchmark, leased, 2), (idle, older, 30)):
        database_session.add(
            SandboxRecord(
                provider="daytona_v2",
                sandbox_id=attempt_id,
                benchmark_id=run.id,
                created_at=NOW - timedelta(days=days),
                attempt_id=attempt_id,
            )
        )
    _record(database_session, benchmark, leased, "snap-recorded", created_at=NOW)
    old = sweep.CHECKPOINT_TTL + timedelta(minutes=1)
    provider = FakeProvider(
        listing=[
            _saved(_attempt(finished), "snap-orphan", age=old),
            _saved(_attempt(finished), "snap-young", age=timedelta(minutes=5), sequence=2),
            _saved(leased, "snap-leased", age=old),
            _saved(older, "snap-idle-run", age=timedelta(days=30)),
            _saved(leased, "snap-recorded", age=old, sequence=2),
            _saved(f"{uuid4().hex}-1", "snap-other-deployment", age=old),
            SavedCheckpoint(
                checkpoint=Checkpoint(provider="daytona_v2", kind=CheckpointKind.MEMORY, ref="snap-cbs"),
                name="valkyrie-test-snapshot",
                created_at=NOW - old,
            ),
            SavedCheckpoint(
                checkpoint=Checkpoint(provider="daytona_v2", kind=CheckpointKind.MEMORY, ref="snap-foreign-name"),
                name="cbs-memory-test-1",
                created_at=NOW - old,
            ),
        ]
    )

    outcomes = await sweep_checkpoints(database_session.get_bind(), now=NOW, open_provider=Opener(provider))

    assert provider.deleted == ["snap-orphan", "snap-leased", "snap-idle-run"]
    assert outcomes["orphan_deleted"] == 3


@pytest.mark.description("A provider that cannot list checkpoints is skipped by the listing pass.")
async def test_listing_skips_providers_without_listing(database_session: Session) -> None:
    benchmark = _run(database_session)
    finished = _task(database_session, benchmark, TaskStatus.FINISHED)
    _record(database_session, benchmark, _attempt(finished), "snap-recorded")
    provider = FakeProvider(
        listable=False,
        listing=[_saved(_attempt(finished), "snap-orphan", age=sweep.CHECKPOINT_TTL * 2)],
    )

    outcomes = await sweep_checkpoints(database_session.get_bind(), now=NOW, open_provider=Opener(provider))

    assert provider.deleted == ["snap-recorded"]
    assert outcomes["orphan_deleted"] == 0


@pytest.mark.description("The attempt ID read back from a checkpoint name is the one the name was made from.")
def test_named_attempt_reads_back_checkpoint_name() -> None:
    attempt_id = task_attempt_id(uuid4(), NOW)
    for made_from in (attempt_id, str(uuid4())):
        assert named_attempt(checkpoint_name(made_from, 12)) == made_from
    assert named_attempt("valkyrie-test-snapshot") is None
    assert named_attempt(f"other-{attempt_id}-1") is None


@pytest.mark.description("With an interval of `0`, the sweep thread never starts.")
def test_sweep_is_off_at_zero_interval() -> None:
    automatic = AutomaticCheckpointSweep(interval_seconds=0)
    automatic.start()
    assert not automatic.thread.is_alive()
    automatic.stop()
