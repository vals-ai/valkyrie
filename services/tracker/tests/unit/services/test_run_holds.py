import asyncio
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID

from benchmark_service import Sandbox, SandboxQuery
import pytest
from sqlmodel import Session, select

import main as main_module
from tests.factories import make_benchmark, make_task
from tests.utils import TEST_ORG_ID
from tracker.database.models import Benchmark, BenchmarkStatus, Org, SandboxRecord, TaskStatus, WalletStopCleanup
from tracker.runtime.services import RuntimeServices
from tracker.sandbox import MODAL_ATTEMPT_TAG
from tracker.services.tasks.execute import task_attempt_id

from tracker.services.results import fetch_benchmark_response
from tracker.services import run_holds
from tracker.services import sandboxes as sandbox_module
from tracker.services.run_holds import cleanup_pending

NOW = datetime(2026, 12, 3, 12, tzinfo=UTC)
REASON = "Add funds."


async def _never_stop(*_args: object) -> None:
    raise AssertionError("no run should stop")


def _queued_cleanup_runs(session: Session, count: int) -> list[Benchmark]:
    runs = [make_benchmark(name=f"wallet-cleanup-{index}", status=BenchmarkStatus.STOPPED) for index in range(count)]
    session.add_all(runs)
    session.flush()
    session.add_all(
        [
            WalletStopCleanup(
                run_id=run.id,
                sandbox_ids=[],
                attempt_ids=[],
                attempted_at=NOW + timedelta(seconds=index),
            )
            for index, run in enumerate(runs)
        ]
    )
    session.commit()
    return runs


@pytest.mark.description("Bounded cleanup batches select the oldest jobs and eventually drain every stopped run.")
async def test_held_cleanup_drains_batch(database_session: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    runs = _queued_cleanup_runs(database_session, 20)
    active = 0
    peak = 0
    cleaned: list[UUID] = []

    async def cleanup(_job: WalletStopCleanup, run: Benchmark, _org: Org) -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0)
        cleaned.append(run.id)
        active -= 1

    monkeypatch.setattr(run_holds, "CLEANUP_BATCH_SIZE", 2)
    wallet = (database_session.get_bind(), cleanup)
    await cleanup_pending(*wallet)

    assert set(cleaned) == {run.id for run in runs[:2]}
    assert len(database_session.exec(select(WalletStopCleanup)).all()) == 18
    for _ in range(9):
        await cleanup_pending(*wallet)

    assert set(cleaned) == {run.id for run in runs}
    assert len(cleaned) == len(runs)
    assert peak == 2
    assert not database_session.exec(select(WalletStopCleanup)).all()


@pytest.mark.description("A timed-out cleanup remains queued and rotates behind work that has not received an attempt.")
async def test_held_cleanup_timeout_retains_job(database_session: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    runs = _queued_cleanup_runs(database_session, 2)
    cancelled: list[UUID] = []

    async def blocked(_job: WalletStopCleanup, run: Benchmark, _org: Org) -> None:
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(run.id)

    monkeypatch.setattr(run_holds, "CLEANUP_BATCH_SIZE", 1)
    monkeypatch.setattr(run_holds, "CLEANUP_TIMEOUT_SECONDS", 0.05)
    await cleanup_pending(database_session.get_bind(), blocked)

    assert cancelled == [runs[0].id]
    assert len(database_session.exec(select(WalletStopCleanup)).all()) == 2
    cleaned: list[UUID] = []

    async def cleanup(_job: WalletStopCleanup, run: Benchmark, _org: Org) -> None:
        cleaned.append(run.id)

    await cleanup_pending(database_session.get_bind(), cleanup)
    assert cleaned == [runs[1].id]
    await cleanup_pending(database_session.get_bind(), cleanup)

    assert cleaned == [runs[1].id, runs[0].id]
    assert not database_session.exec(select(WalletStopCleanup)).all()


@pytest.mark.description("Oldest-first batches rotate persistent failures so later cleanup jobs complete.")
async def test_held_cleanup_late_job_gets_full_retry(
    database_session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = _queued_cleanup_runs(database_session, 3)
    started: list[UUID] = []
    cleaned: list[UUID] = []

    async def cleanup(_job: WalletStopCleanup, run: Benchmark, _org: Org) -> None:
        started.append(run.id)
        await asyncio.sleep(0.4)
        if run.id != runs[2].id:
            raise RuntimeError("Provider credentials remain unavailable")
        cleaned.append(run.id)

    monkeypatch.setattr(run_holds, "CLEANUP_BATCH_SIZE", 1)
    wallet = (database_session.get_bind(), cleanup)
    for _ in range(3):
        await cleanup_pending(*wallet)

    assert started == [run.id for run in runs]
    assert cleaned == [runs[2].id]
    assert len(database_session.exec(select(WalletStopCleanup)).all()) == 2


@pytest.mark.description(
    "An empty-wallet stop preserves existing failures and keeps run metadata readable during captured cleanup."
)
@pytest.mark.parametrize("existing_error", [None, "Agent failed before the wallet stop."])
async def test_held_stop_persists_reason_and_cleans_up(
    database_session: Session, monkeypatch: pytest.MonkeyPatch, existing_error: str | None
) -> None:
    initial_status = BenchmarkStatus.ERROR if existing_error else BenchmarkStatus.IN_PROGRESS
    run = make_benchmark(name="wallet-run", status=initial_status)
    run.error_message = existing_error
    database_session.add(run)
    task = make_task(run, "wallet-task", status=TaskStatus.IN_PROGRESS, started_at=NOW)
    database_session.add(task)
    database_session.commit()
    database_session.add(
        SandboxRecord(
            provider="daytona",
            sandbox_id="original-sandbox",
            benchmark_id=run.id,
            attempt_id=task_attempt_id(task.id, task.started_at),
        )
    )
    database_session.commit()
    run_id = run.id
    org = database_session.get(Org, TEST_ORG_ID)
    assert org is not None
    cleaned: list[tuple[UUID, str, str]] = []
    captured: list[Sandbox] = [Mock(id="original-sandbox")]

    async def list_sandboxes(_query: SandboxQuery) -> AsyncGenerator[Sandbox, None]:
        database_session.refresh(run)
        assert run.status == BenchmarkStatus.STOPPED
        for sandbox in captured:
            yield sandbox

    async def stop_sandboxes(
        stopped: Benchmark, _runtime: RuntimeServices, _org: Org, *, sandboxes: list[Sandbox], strict: bool
    ) -> None:
        assert sandboxes == captured
        assert strict
        cleaned.append((stopped.id, stopped.name, stopped.arguments.contract.name))

    monkeypatch.setattr(main_module, "engine", database_session.get_bind())
    monkeypatch.setattr(sandbox_module, "engine", database_session.get_bind())
    monkeypatch.setattr(sandbox_module, "force_stop_sandboxes", stop_sandboxes)
    provider = MagicMock()
    provider.__aenter__.return_value = provider
    provider.list_sandboxes = list_sandboxes
    runtime = cast(
        RuntimeServices,
        SimpleNamespace(
            get_sandbox_provider_config=AsyncMock(
                return_value=SimpleNamespace(type="daytona", create_provider=lambda: provider)
            )
        ),
    )
    monkeypatch.setattr(main_module, "_force_stop_runtime", lambda *_args: runtime)

    await main_module._stop_held_run(run, org, REASON)
    assert not cleaned
    await cleanup_pending(database_session.get_bind(), main_module._cleanup_wallet_run)

    database_session.expire_all()
    stopped = database_session.get(Benchmark, run_id)
    assert stopped is not None
    assert stopped.status == BenchmarkStatus.STOPPED
    assert stopped.error_message == (
        existing_error or ("Run stopped automatically because its organization is on hold. Add funds.")
    )
    assert cleaned == [(run_id, "wallet-run", "a")]
    assert fetch_benchmark_response(stopped, database_session, "", None).error_message == stopped.error_message


@pytest.mark.description(
    "Wallet stops retry cleanup after provider failures without probing historical sandboxes or deleting resumed attempts."
)
@pytest.mark.parametrize(
    ("failed_phase", "recording_phase"),
    [(phase, "discovery") for phase in ["runtime", "config", "list", "timeout", "lookup", "delete"]]
    + [("runtime", "ownership")],
)
async def test_held_stop_retries_failed_cleanup(
    database_session: Session, monkeypatch: pytest.MonkeyPatch, failed_phase: str, recording_phase: str
) -> None:
    run = make_benchmark(name="wallet-retry", status=BenchmarkStatus.IN_PROGRESS)
    if failed_phase == "runtime":
        run.arguments = run.arguments.model_copy(update={"sandbox_provider_secret_name": None})
    database_session.add(run)
    task = make_task(run, "wallet-task", status=TaskStatus.IN_PROGRESS, started_at=NOW)
    database_session.add(task)
    database_session.commit()
    attempt_id = task_attempt_id(task.id, task.started_at)
    database_session.add(
        SandboxRecord(provider="daytona", sandbox_id="wallet-sandbox", benchmark_id=run.id, attempt_id=attempt_id)
    )
    if recording_phase == "ownership":
        database_session.add_all(
            [
                SandboxRecord(
                    provider="daytona",
                    sandbox_id=f"historical-{index}",
                    benchmark_id=run.id,
                    attempt_id=f"prior-attempt-{index}",
                )
                for index in range(2000)
            ]
        )
        monkeypatch.setattr(run_holds, "CLEANUP_TIMEOUT_SECONDS", 1)
    database_session.commit()
    org = database_session.get(Org, TEST_ORG_ID)
    assert org is not None
    labels = {"Benchmark": run.name, "Id": str(run.id)}
    sandbox = cast(Sandbox, Mock(id="wallet-sandbox", name="wallet-sandbox", labels=labels))
    live_sandboxes = {sandbox.id: sandbox}
    recovered = False

    def record_late_sandbox() -> None:
        with Session(database_session.get_bind()) as session:
            session.add(
                SandboxRecord(provider="daytona", sandbox_id=recorded.id, benchmark_id=run.id, attempt_id=attempt_id)
            )
            session.commit()

    async def list_sandboxes(_query: SandboxQuery) -> AsyncGenerator[Sandbox, None]:
        if not recovered and failed_phase in {"list", "timeout"}:
            raise TimeoutError("discovery timed out") if failed_phase == "timeout" else RuntimeError("provider offline")
        if recovered and recording_phase == "discovery":
            record_late_sandbox()
        if failed_phase != "lookup" or recovered:
            for item in live_sandboxes.values():
                if all((item.labels or {}).get(key) == value for key, value in (_query.labels or {}).items()):
                    yield item

    async def get_sandbox(sandbox_id: str) -> Sandbox:
        if not recovered and failed_phase == "lookup":
            raise RuntimeError("provider offline")
        if sandbox_id.startswith("historical-"):
            await asyncio.Event().wait()

        return live_sandboxes[sandbox_id]

    async def delete_sandbox(sandbox_id: str) -> None:
        if not recovered and failed_phase == "delete":
            raise RuntimeError("provider offline")
        live_sandboxes.pop(sandbox_id)

    provider = MagicMock()
    provider.__aenter__.return_value = provider
    provider.list_sandboxes = list_sandboxes
    provider.get_sandbox = get_sandbox
    provider.delete_sandbox = delete_sandbox

    async def get_config() -> SimpleNamespace:
        if not recovered and failed_phase == "config":
            raise RuntimeError("provider credentials unavailable")
        return SimpleNamespace(type="daytona", create_provider=lambda: provider)

    runtime = cast(RuntimeServices, SimpleNamespace(get_sandbox_provider_config=get_config))
    original_runtime = main_module._force_stop_runtime

    def stop_runtime(stopped: Benchmark, stopped_org: Org) -> RuntimeServices:
        if not recovered and failed_phase == "runtime":
            return original_runtime(stopped, stopped_org)
        return runtime

    monkeypatch.setattr(main_module, "_force_stop_runtime", stop_runtime)
    monkeypatch.setattr(main_module, "engine", database_session.get_bind())
    monkeypatch.setattr(sandbox_module, "engine", database_session.get_bind())
    monkeypatch.setattr(sandbox_module, "FORCE_STOP_RETRY_DELAY_S", 0)
    original_recorded_ids = sandbox_module.recorded_sandbox_ids

    def recorded_ids(benchmark_id: UUID, provider_type: str, owned_attempts: set[str] | None = None) -> list[str]:
        if recovered and recording_phase == "ownership" and owned_attempts is not None:
            record_late_sandbox()
        return original_recorded_ids(benchmark_id, provider_type, owned_attempts)

    monkeypatch.setattr(sandbox_module, "recorded_sandbox_ids", recorded_ids)

    await main_module._stop_held_run(run, org, REASON)

    database_session.refresh(run)
    database_session.refresh(task)
    assert run.status == BenchmarkStatus.STOPPED
    assert task.status == TaskStatus.STOPPED
    assert run.error_message is not None
    assert sandbox.id in live_sandboxes
    late = cast(
        Sandbox,
        Mock(id="late-sandbox", name="late-sandbox", labels={**labels, MODAL_ATTEMPT_TAG: attempt_id}),
    )
    recorded = cast(Sandbox, Mock(id="late-recorded", name="late-recorded", labels=None))
    live_sandboxes.update({late.id: late, recorded.id: recorded})
    await cleanup_pending(database_session.get_bind(), main_module._cleanup_wallet_run)
    assert len(database_session.exec(select(WalletStopCleanup)).all()) == 1
    assert set(live_sandboxes) == {sandbox.id, late.id, recorded.id}

    run.status = BenchmarkStatus.IN_PROGRESS
    task.status = TaskStatus.IN_PROGRESS
    task.started_at = NOW + timedelta(minutes=1)
    database_session.add(run)
    database_session.add(task)
    replacement = cast(
        Sandbox,
        Mock(
            id="resumed-sandbox",
            name="resumed-sandbox",
            labels={**labels, MODAL_ATTEMPT_TAG: task_attempt_id(task.id, task.started_at)},
        ),
    )
    live_sandboxes[replacement.id] = replacement
    database_session.add(SandboxRecord(provider="daytona", sandbox_id=replacement.id, benchmark_id=run.id))
    database_session.commit()
    recovered = True
    await cleanup_pending(database_session.get_bind(), main_module._cleanup_wallet_run)

    database_session.refresh(run)
    database_session.refresh(task)
    assert run.status == BenchmarkStatus.IN_PROGRESS
    assert task.status == TaskStatus.IN_PROGRESS
    assert set(live_sandboxes) == {replacement.id}
    assert not database_session.exec(select(WalletStopCleanup)).all()


@pytest.mark.description("A failed stop rolls back its queued sandbox cleanup and reason together.")
async def test_held_stop_cleanup_is_atomic(database_session: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    run = make_benchmark(name="wallet-rollback", status=BenchmarkStatus.IN_PROGRESS)
    database_session.add(run)
    database_session.commit()
    org = database_session.get(Org, TEST_ORG_ID)
    assert org is not None

    def fail_stop(*_args: object) -> list[str]:
        raise RuntimeError("stop transaction failed")

    monkeypatch.setattr(main_module, "engine", database_session.get_bind())
    monkeypatch.setattr(main_module, "commit_stop_benchmark", fail_stop)
    with pytest.raises(RuntimeError, match="stop transaction failed"):
        await main_module._stop_held_run(run, org, REASON)

    database_session.refresh(run)
    assert run.status == BenchmarkStatus.IN_PROGRESS
    assert run.error_message is None
    assert not database_session.exec(select(WalletStopCleanup)).all()


@pytest.mark.description("An unavailable provider does not prevent the next queued cleanup from being retried.")
async def test_held_cleanup_rotates_failed_jobs(database_session: Session) -> None:
    runs = _queued_cleanup_runs(database_session, 2)
    cleaned: list[UUID] = []

    async def cleanup(_job: WalletStopCleanup, run: Benchmark, _org: Org) -> None:
        cleaned.append(run.id)
        if run.id == runs[0].id:
            raise RuntimeError("provider offline")

    wallet = (database_session.get_bind(), cleanup)
    await cleanup_pending(*wallet)

    assert cleaned == [run.id for run in runs]
    assert [job.run_id for job in database_session.exec(select(WalletStopCleanup)).all()] == [runs[0].id]
