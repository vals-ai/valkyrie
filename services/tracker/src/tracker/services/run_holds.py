import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import Any

import sentry_sdk
from sqlalchemy import Engine
from sqlmodel import Session

from tracker.database.models import Benchmark, Org, WalletStopCleanup
from tracker.database.session import engine
from tracker.leader_loop import LeaderLoop
from tracker.logging import get_logger
from tracker.observability.metrics import incr
from tracker.repositories.advisory_lock import run_hold_lock
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.organization import OrganizationRepository
from tracker.repositories.run_hold import RunHoldRepository
from tracker.repositories.wallet import WalletRepository
from tracker.services.wallet.price import runs_on_own_keys

logger = get_logger(__name__)

TICK_SECONDS = 60
CLEANUP_BATCH_SIZE = 8
CLEANUP_TIMEOUT_SECONDS = 15

StopRun = Callable[[Benchmark, Org, str], Awaitable[None]]
CleanupRun = Callable[[WalletStopCleanup, Benchmark, Org], Awaitable[None]]


class OrgRunsHeldError(Exception):
    pass


def ensure_not_held(session: Session, org: Org, arguments: Mapping[str, Any]) -> None:
    if runs_on_own_keys(arguments, org):
        return
    hold = RunHoldRepository(session).get(org.id)
    if hold is not None:
        raise OrgRunsHeldError(hold.reason)


def _held_runs(bind: Engine) -> list[tuple[Benchmark, Org]]:
    with Session(bind, expire_on_commit=False) as session:
        organizations = OrganizationRepository(session)
        runs = BenchmarkRepository(session)
        held: list[tuple[Benchmark, Org]] = []
        for org_id in RunHoldRepository(session).held_org_ids():
            org = organizations.get(org_id)
            if org is not None:
                held.extend(
                    (run, org)
                    for run in runs.list_in_progress(org_id)
                    if not runs_on_own_keys(
                        run.arguments.model_dump(mode="json")
                        | {"uses_default_sandbox_provider": run.arguments.uses_default_sandbox_provider},
                        org,
                    )
                )
    return held


def _hold_reason(bind: Engine, org: Org) -> str | None:
    with Session(bind) as session:
        hold = RunHoldRepository(session).get(org.id)
        return hold.reason if hold is not None else None


async def cleanup_pending(bind: Engine, cleanup_run: CleanupRun | None) -> None:
    if cleanup_run is None:
        return

    async def attempt(cleanup: WalletStopCleanup, run: Benchmark, org: Org) -> None:
        try:
            await asyncio.wait_for(cleanup_run(cleanup, run, org), timeout=CLEANUP_TIMEOUT_SECONDS)
            with Session(bind) as session:
                WalletRepository(session).complete_stop_cleanup(cleanup.id)
        except Exception as error:
            logger.error("Retrying a held run's sandbox cleanup failed", exc_info=error)
            sentry_sdk.capture_exception(error)

    try:
        with Session(bind, expire_on_commit=False) as session:
            pending = WalletRepository(session).claim_stop_cleanups(CLEANUP_BATCH_SIZE)
        await asyncio.gather(*(attempt(cleanup, run, org) for cleanup, run, org in pending))
    except Exception as error:
        logger.error("Retrying a held run's sandbox cleanup failed", exc_info=error)
        sentry_sdk.capture_exception(error)


async def stop_held_runs(bind: Engine, stop_run: StopRun) -> None:
    for run, org in _held_runs(bind):
        reason = _hold_reason(bind, org)
        if reason is None:
            continue
        logger.info("Stopping a run because its org is on hold", extra={"run_id": str(run.id)})
        incr("valkyrie.run_holds.runs_stopped")
        try:
            await stop_run(run, org, reason)
        except Exception as error:
            logger.error("Stopping a held org's run failed", extra={"run_id": str(run.id)}, exc_info=error)
            sentry_sdk.capture_exception(error)


class AutomaticRunHolds(LeaderLoop):
    name = "run-holds"
    failure_message = "Stopping held runs failed"

    def __init__(
        self, stop_run: StopRun, cleanup_run: CleanupRun | None = None, *, tick_seconds: float = TICK_SECONDS
    ) -> None:
        super().__init__(run_hold_lock(engine), interval_seconds=tick_seconds)
        self._stop_run = stop_run
        self._cleanup_run = cleanup_run

    async def work(self) -> None:
        try:
            await stop_held_runs(engine, self._stop_run)
        finally:
            await cleanup_pending(engine, self._cleanup_run)

    def failed(self, error: Exception) -> None:
        super().failed(error)
        sentry_sdk.capture_exception(error)


def held_now() -> datetime:
    return datetime.now(UTC)
