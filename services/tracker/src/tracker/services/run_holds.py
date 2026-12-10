import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from threading import Event, Thread
from typing import Any

import sentry_sdk
from sqlalchemy import Engine
from sqlmodel import Session

from tracker.database.models import Benchmark, Org, WalletStopCleanup
from tracker.database.session import engine
from tracker.logging import get_logger
from tracker.observability.metrics import incr
from tracker.repositories.advisory_lock import PostgresAdvisoryLock, run_hold_lock
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.organization import OrganizationRepository
from tracker.repositories.run_hold import RunHoldRepository
from tracker.repositories.wallet import WalletRepository
from tracker.services.wallet.price import runs_on_own_keys

logger = get_logger(__name__)

TICK_SECONDS = 60
CLEANUP_BATCH_SIZE = 8
CLEANUP_TIMEOUT_SECONDS = 15
_SHUTDOWN_TIMEOUT_SECONDS = 5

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


async def stop_as_leader(
    leader: PostgresAdvisoryLock, bind: Engine, stop_run: StopRun, cleanup_run: CleanupRun | None = None
) -> bool:
    if not await leader.still_held() and not await leader.acquire():
        return False
    try:
        await stop_held_runs(bind, stop_run)
    finally:
        await cleanup_pending(bind, cleanup_run)
    return True


def run_hold_loop(
    stop_event: Event, stop_run: StopRun, *, tick_seconds: float, cleanup_run: CleanupRun | None = None
) -> None:
    leader = run_hold_lock(engine)
    try:
        while not stop_event.is_set():
            try:
                asyncio.run(stop_as_leader(leader, engine, stop_run, cleanup_run))
            except Exception as error:
                logger.error("Stopping held runs failed", exc_info=error)
                sentry_sdk.capture_exception(error)
            stop_event.wait(tick_seconds)
    finally:
        asyncio.run(leader.release())


class AutomaticRunHolds:
    def __init__(
        self, stop_run: StopRun, cleanup_run: CleanupRun | None = None, *, tick_seconds: float = TICK_SECONDS
    ) -> None:
        self._stop_event = Event()
        self._thread = Thread(
            target=run_hold_loop,
            args=(self._stop_event, stop_run),
            kwargs={"tick_seconds": tick_seconds, "cleanup_run": cleanup_run},
            name="run-holds",
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread.is_alive():
            self._thread.join(_SHUTDOWN_TIMEOUT_SECONDS)


def held_now() -> datetime:
    return datetime.now(UTC)
