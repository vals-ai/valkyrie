from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from time import monotonic
from uuid import UUID

from benchmark_service import Checkpoint, CheckpointKind, SandboxNotFoundError, SandboxProvider
from sqlalchemy import Connection, Engine
from sqlmodel import Session

from tracker.config import SANDBOX_CHECKPOINT_SWEEP_INTERVAL_SECONDS
from tracker.database.models import Benchmark, Org, SandboxCheckpointRecord
from tracker.database.session import database_call, engine
from tracker.leader_loop import LeaderLoop
from tracker.logging import get_logger
from tracker.repositories.advisory_lock import sandbox_checkpoint_sweep_lock
from tracker.repositories.sandbox_checkpoint import CHECKPOINT_TTL, SandboxCheckpointRepository
from tracker.secret_access import runs_on_own_sandbox_account
from tracker.services.checkpoints.capture import CHECKPOINT_NAME_PREFIX, named_attempt

logger = get_logger(__name__)

LISTING_INTERVAL = timedelta(hours=1)
LISTED_ACCOUNT_LOOKBACK = timedelta(days=7)
SCAN_LIMIT = 5000
DELETES_PER_SWEEP = 500
SWEEP_TIME_BUDGET = timedelta(minutes=10)
DELETE_TIMEOUT_SECONDS = 15.0
DELETE_RETRY_DELAY = timedelta(hours=1)
OVERDUE_AFTER = timedelta(hours=3)
LISTING_TIMEOUT_SECONDS = 300.0
SWEEP_COMPLETE_EVENT = "Sandbox checkpoint sweep complete"
_SHUTDOWN_TIMEOUT_SECONDS = 5.0
OUTCOMES = (
    "deleted",
    "already_absent",
    "delete_failed",
    "account_unavailable",
    "deferred",
    "orphan_deleted",
    "orphan_delete_failed",
    "listing_failed",
    "overdue",
)

ProviderOpener = Callable[[Benchmark, Org], AbstractAsyncContextManager[SandboxProvider]]


@asynccontextmanager
async def open_run_provider(benchmark: Benchmark, org: Org) -> AsyncGenerator[SandboxProvider]:
    from tracker.api.dependencies import get_run_runtime

    runtime = await get_run_runtime(benchmark, org)
    config = await runtime.get_sandbox_provider_config()
    async with config.create_provider() as provider:
        yield provider


@dataclass(frozen=True)
class _Account:
    org_id: UUID
    environment: str
    provider: str | None
    secret_name: str | None


def _account_of(benchmark: Benchmark) -> _Account:
    arguments = benchmark.arguments
    return _Account(
        org_id=benchmark.org_id,
        environment=arguments.environment,
        provider=arguments.sandbox_provider,
        secret_name=arguments.sandbox_provider_secret_name,
    )


def _customer_account(benchmark: Benchmark, org: Org) -> bool:
    arguments = benchmark.arguments
    return runs_on_own_sandbox_account(
        {
            "sandbox_provider_secret_name": arguments.sandbox_provider_secret_name,
            "uses_default_sandbox_provider": arguments.uses_default_sandbox_provider,
        },
        org_id=org.id,
        org_name=org.name,
    )


@dataclass(frozen=True)
class _ListedSnapshot:
    checkpoint: Checkpoint
    name: str
    attempt_id: str


@dataclass
class _Plan:
    due: list[SandboxCheckpointRecord]
    accounts: dict[UUID, tuple[Benchmark, Org]]
    listed: list[tuple[Benchmark, Org]]


def _plan(bind: Engine | Connection, now: datetime, discover: bool) -> _Plan:
    with Session(bind) as session:
        checkpoints = SandboxCheckpointRepository(session)
        due = list(checkpoints.expired(now, SCAN_LIMIT))
        recent: set[UUID] = checkpoints.benchmarks_since(now - LISTED_ACCOUNT_LOOKBACK) if discover else set()
        accounts = {run.id: (run, org) for run, org in checkpoints.accounts({row.benchmark_id for row in due} | recent)}
    listed: dict[_Account, tuple[Benchmark, Org]] = {}
    for run, org in accounts.values():
        if run.id in recent and not _customer_account(run, org):
            listed.setdefault(_account_of(run), (run, org))
    return _Plan(due, accounts, list(listed.values()))


def _overdue(bind: Engine | Connection, now: datetime) -> int:
    with Session(bind) as session:
        return SandboxCheckpointRepository(session).count_undeleted(now - OVERDUE_AFTER)


def _mark_deleted(bind: Engine | Connection, row: SandboxCheckpointRecord, deleted_at: datetime) -> None:
    with Session(bind) as session:
        SandboxCheckpointRepository(session).mark_deleted(row.provider, row.ref, deleted_at)
        session.commit()


def _postpone(bind: Engine | Connection, row: SandboxCheckpointRecord, until: datetime) -> None:
    with Session(bind) as session:
        SandboxCheckpointRepository(session).postpone_deletion(row.provider, row.ref, until)
        session.commit()


def _orphans(bind: Engine | Connection, snapshots: list[_ListedSnapshot]) -> list[_ListedSnapshot]:
    if not snapshots:
        return []
    with Session(bind) as session:
        orphaned = SandboxCheckpointRepository(session).orphaned_refs(
            snapshots[0].checkpoint.provider,
            {snapshot.checkpoint.ref: snapshot.attempt_id for snapshot in snapshots},
        )
    return [snapshot for snapshot in snapshots if snapshot.checkpoint.ref in orphaned]


async def _delete(provider: SandboxProvider, checkpoint: Checkpoint, attempt_id: str) -> str:
    try:
        async with asyncio.timeout(DELETE_TIMEOUT_SECONDS):
            await provider.delete_checkpoint(checkpoint)
    except SandboxNotFoundError:
        return "already_absent"
    except Exception as error:
        logger.warning(
            "Failed to delete sandbox checkpoint",
            extra={
                "checkpoint_ref": checkpoint.ref,
                "attempt_id": attempt_id,
                "error_type": type(error).__name__,
                "error": str(error),
            },
        )
        return "delete_failed"
    return "deleted"


class _CheckpointSweep:
    def __init__(
        self, bind: Engine | Connection, plan: _Plan, stack: AsyncExitStack, open_provider: ProviderOpener
    ) -> None:
        self.bind = bind
        self.plan = plan
        self.stack = stack
        self.open_provider = open_provider
        self.deadline = monotonic() + SWEEP_TIME_BUDGET.total_seconds()
        self.outcomes: Counter[str] = Counter()
        self.providers: dict[_Account, SandboxProvider | None] = {}

    @property
    def deletes(self) -> int:
        return sum(
            self.outcomes[outcome]
            for outcome in (
                "deleted",
                "already_absent",
                "delete_failed",
                "orphan_deleted",
                "orphan_delete_failed",
            )
        )

    @property
    def out_of_budget(self) -> bool:
        return self.deletes >= DELETES_PER_SWEEP or monotonic() >= self.deadline

    async def provider(self, benchmark: Benchmark, org: Org) -> SandboxProvider | None:
        account = _account_of(benchmark)
        if account not in self.providers:
            try:
                self.providers[account] = await self.stack.enter_async_context(self.open_provider(benchmark, org))
            except Exception as error:
                logger.warning(
                    "Sandbox checkpoint account unavailable",
                    extra={
                        "org_id": str(org.id),
                        "sandbox_provider": account.provider,
                        "benchmark_id": str(benchmark.id),
                        "error_type": type(error).__name__,
                    },
                )
                self.providers[account] = None
        return self.providers[account]

    async def sweep_recorded(self, now: datetime) -> None:
        for index, row in enumerate(self.plan.due):
            if self.out_of_budget:
                self.outcomes["deferred"] += len(self.plan.due) - index
                return
            account = self.plan.accounts.get(row.benchmark_id)
            provider = None if account is None else await self.provider(*account)
            if provider is None:
                self.outcomes["account_unavailable"] += 1
                await database_call(lambda row=row: _postpone(self.bind, row, now + DELETE_RETRY_DELAY))
                continue
            checkpoint = Checkpoint(provider=row.provider, kind=CheckpointKind.MEMORY, ref=row.ref)
            outcome = await _delete(provider, checkpoint, row.attempt_id)
            if outcome == "delete_failed":
                await database_call(lambda row=row: _postpone(self.bind, row, now + DELETE_RETRY_DELAY))
            else:
                await database_call(lambda row=row: _mark_deleted(self.bind, row, datetime.now(UTC)))
                logger.info(
                    "Deleted expired sandbox checkpoint",
                    extra={
                        "checkpoint_ref": row.ref,
                        "attempt_id": row.attempt_id,
                        "benchmark_id": str(row.benchmark_id),
                        "outcome": outcome,
                    },
                )
            self.outcomes[outcome] += 1

    async def sweep_orphans(self, now: datetime) -> None:
        for benchmark, org in self.plan.listed:
            if self.out_of_budget:
                return
            provider = await self.provider(benchmark, org)
            if provider is None or CheckpointKind.MEMORY not in provider.capabilities.checkpoint_listing:
                continue
            try:
                snapshots = await self._expired_snapshots(provider, now - CHECKPOINT_TTL)
            except Exception as error:
                self.outcomes["listing_failed"] += 1
                logger.warning(
                    "Sandbox checkpoint listing failed",
                    extra={"org_id": str(org.id), "error_type": type(error).__name__},
                )
                continue
            for orphan in await database_call(lambda snapshots=snapshots: _orphans(self.bind, snapshots)):
                if self.out_of_budget:
                    return
                if await _delete(provider, orphan.checkpoint, orphan.attempt_id) == "delete_failed":
                    self.outcomes["orphan_delete_failed"] += 1
                    continue
                self.outcomes["orphan_deleted"] += 1
                logger.info(
                    "Deleted orphaned sandbox checkpoint",
                    extra={
                        "checkpoint_ref": orphan.checkpoint.ref,
                        "checkpoint_name": orphan.name,
                        "attempt_id": orphan.attempt_id,
                        "org_id": str(org.id),
                    },
                )

    async def _expired_snapshots(self, provider: SandboxProvider, created_before: datetime) -> list[_ListedSnapshot]:
        async with asyncio.timeout(min(LISTING_TIMEOUT_SECONDS, max(self.deadline - monotonic(), 0.0))):
            return [
                _ListedSnapshot(saved.checkpoint, saved.name, attempt_id)
                async for saved in provider.list_checkpoints(CheckpointKind.MEMORY, CHECKPOINT_NAME_PREFIX)
                if saved.created_at <= created_before and (attempt_id := named_attempt(saved.name)) is not None
            ]


async def sweep_checkpoints(
    bind: Engine | Connection,
    *,
    now: datetime,
    open_provider: ProviderOpener = open_run_provider,
    discover: bool = True,
) -> Counter[str]:
    plan = await database_call(lambda: _plan(bind, now, discover))
    async with AsyncExitStack() as stack:
        sweep = _CheckpointSweep(bind, plan, stack, open_provider)
        await sweep.sweep_recorded(now)
        await sweep.sweep_orphans(now)
    sweep.outcomes["overdue"] = await database_call(lambda: _overdue(bind, now))
    logger.info(
        SWEEP_COMPLETE_EVENT,
        extra={
            "checkpoints_scanned": len(plan.due),
            "accounts_listed": len(plan.listed),
            **{f"checkpoints_{outcome}": sweep.outcomes[outcome] for outcome in OUTCOMES},
        },
    )
    return sweep.outcomes


class AutomaticCheckpointSweep(LeaderLoop):
    name = "sandbox-checkpoint-sweep"
    failure_message = "Sandbox checkpoint sweep failed"

    def __init__(self, *, interval_seconds: float = SANDBOX_CHECKPOINT_SWEEP_INTERVAL_SECONDS) -> None:
        super().__init__(sandbox_checkpoint_sweep_lock(engine), interval_seconds=interval_seconds)
        self._next_listing = 0.0

    async def work(self) -> None:
        discover = monotonic() >= self._next_listing
        outcomes = await sweep_checkpoints(engine, now=datetime.now(UTC), discover=discover)
        if discover and not outcomes["deferred"]:
            self._next_listing = monotonic() + LISTING_INTERVAL.total_seconds()

    def start(self) -> None:
        if self.interval_seconds > 0:
            super().start()
