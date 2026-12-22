from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from threading import Event
from time import monotonic
from typing import cast
from uuid import UUID

import httpx
from benchmark_service import SandboxCapacity, SandboxError, SandboxNotFoundError, SandboxProvider
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import DBAPIError
from sqlmodel import Session

from model_budget_wire import HistoryCursor
from tracker.aws.resolver import resolve_run_aws_runtime
from tracker.aws.services import CloudRuntimeFactory
from tracker.clients import model_budget as budget_client
from tracker.clients.model_budget import (
    AdmissionClaim,
    AdmissionCycleRequest,
    budget_configured,
    next_budget_claim_sequence,
    request_admission_cycle,
)
from tracker.config import SANDBOX_BUILD_RATE_PER_MINUTE
from tracker.database.models import Benchmark, Org
from tracker.database.session import budget_cycle_engine, database_call
from tracker.database.session import engine as tracker_engine
from tracker.executor.control_queue import (
    is_reserved_queue_pool_id,
    queue_pool_id,
    queue_pool_lock_id,
    queued_sandbox_name,
)
from tracker.local.runtime import LocalRuntimeFactory
from tracker.logging import get_logger
from tracker.repositories.advisory_lock import PostgresAdvisoryLock, task_build_lock_resource_id
from tracker.repositories.executor_release import ExecutorReleaseRepository
from tracker.repositories.model_budget import ModelBudgetRepository, history_attempts
from tracker.repositories.scheduler import SchedulerRepository
from tracker.sandbox import delete_sandbox
from tracker.scheduler.admissions import (
    budget_policy_keys,
    grant_prepared_tasks,
    retire_abandoned_builds,
    retire_expired_grants,
    uncapped_budget_runs,
)
from tracker.services.model_budgets.admission import PoolBudgetAdmission
from tracker.services.model_budgets.policy import (
    BudgetState,
    apply_claim_cycle_policies,
    dispatch_budget_keys,
    pause_unreachable_quotas,
    preflight_budget_policies,
    report_quota_pauses,
)
from tracker.types import OrgContext

logger = get_logger(__name__)
_POLL_SECONDS = 1.0
_CAPACITY_FAILURE_LIMIT = 3
_RECOVERY_SECONDS = 30.0
_ADMISSION_BATCH_SIZE = 100
_READINESS_BATCH_SIZE = 10
_CAPACITY_CACHE_SECONDS = 2.0
_ORPHAN_CLEANUP_GRACE = timedelta(minutes=5)
_RELEASED_RESERVATION_RETENTION = timedelta(minutes=2)
_SCHEDULER_LEADER_RESOURCE_ID = "shared-pool-scheduler"
_SCHEDULER_WRITEBACK_FENCE = "shared-pool-scheduler-writeback"
_POLICY_PREFLIGHT_SECONDS = 2.0
_LEASE_RENEW_SECONDS = 10.0
_BUDGET_CYCLE_SECONDS = 9.0
_BUDGET_FAULT_WRITEBACK_SECONDS = 0.75


def _log_late_budget_cycle(cycle: asyncio.Task[None]) -> None:
    if not cycle.cancelled() and (error := cycle.exception()) is not None:
        logger.warning("Expired Model Budget admission cycle failed", exc_info=error)


@dataclass(frozen=True)
class _PoolContext:
    provider: SandboxProvider
    pool_id: str
    engine: Engine


@dataclass(frozen=True)
class _AbandonedReservation:
    task_row_id: UUID
    attempt_started_at: datetime
    executor_dispatch_id: UUID
    reserved_at: datetime
    phase_dispatch_id: UUID | None
    phase_token: UUID | None


async def _cleanup_orphan_sandbox(provider: SandboxProvider, name: str) -> bool:
    try:
        sandbox = await provider.get_sandbox(name)
        if sandbox.name != name:
            logger.error("sandbox.admission.recovery_identity_mismatch", extra={"sandbox_name": name})
            return False
        return await delete_sandbox(sandbox, provider, initiated_by="orphan_cleanup")
    except SandboxNotFoundError:
        return True
    except SandboxError:
        logger.warning("sandbox.admission.recovery_failed", extra={"sandbox_name": name}, exc_info=True)
        return False


def _pending_recovery_tasks(context: _PoolContext) -> dict[UUID, str] | None:
    with Session(context.engine) as session:
        admission = ExecutorReleaseRepository(session).shared_admission()
        if admission is None or admission.maintenance_target_sha is not None:
            return None
        pending = SchedulerRepository(session).pending_owned_ecs_task_arns(context.pool_id)
        session.rollback()
        return pending


def _prepare_abandoned_reservations(
    context: _PoolContext, pending: dict[UUID, str], stopped: set[str]
) -> tuple[list[_AbandonedReservation], datetime] | None:
    with Session(context.engine) as session:
        admission = ExecutorReleaseRepository(session).shared_admission()
        if admission is None or admission.maintenance_target_sha is not None:
            return None
        repository = SchedulerRepository(session)
        repository.handoff_terminal_local_dispatch_phases(context.pool_id)
        for dispatch_id, task_arn in pending.items():
            if task_arn in stopped:
                repository.handoff_dispatch_phases(dispatch_id)
        leak_cutoff = repository.database_now() - _ORPHAN_CLEANUP_GRACE
        reservations = [
            _AbandonedReservation(
                task_row_id=reservation.task_row_id,
                attempt_started_at=reservation.attempt_started_at,
                executor_dispatch_id=cast(UUID, reservation.executor_dispatch_id),
                reserved_at=reservation.reserved_at,
                phase_dispatch_id=reservation.phase_dispatch_id,
                phase_token=reservation.phase_token,
            )
            for reservation in repository.lock_abandoned_reservations(context.pool_id)
        ]
        repository.purge_released_reservations(
            context.pool_id, repository.database_now() - _RELEASED_RESERVATION_RETENTION
        )
        session.commit()
        return reservations, leak_cutoff


def _reservation_still_abandoned(
    connection: Connection, context: _PoolContext, reservation: _AbandonedReservation
) -> bool:
    with Session(connection) as session:
        admission = ExecutorReleaseRepository(session).shared_admission()
        if admission is None or admission.maintenance_target_sha is not None:
            return False
        return (
            SchedulerRepository(session).abandoned_reservation(
                context.pool_id,
                reservation.task_row_id,
                reservation.attempt_started_at,
                reservation.executor_dispatch_id,
                reservation.reserved_at,
                reservation.phase_dispatch_id,
                reservation.phase_token,
            )
            is not None
        )


def _release_abandoned_reservation(
    connection: Connection, context: _PoolContext, reservation: _AbandonedReservation
) -> None:
    with Session(connection) as session:
        admission = ExecutorReleaseRepository(session).shared_admission()
        if admission is None or admission.maintenance_target_sha is not None:
            return
        repository = SchedulerRepository(session)
        if (
            repository.abandoned_reservation(
                context.pool_id,
                reservation.task_row_id,
                reservation.attempt_started_at,
                reservation.executor_dispatch_id,
                reservation.reserved_at,
                reservation.phase_dispatch_id,
                reservation.phase_token,
            )
            is not None
        ):
            repository.release_reservation(reservation.task_row_id, reservation.attempt_started_at)
            session.commit()


async def _reconcile_abandoned_reservations(context: _PoolContext) -> None:
    pending = await database_call(lambda: _pending_recovery_tasks(context))
    if pending is None:
        return
    stopped: set[str] = set()
    if pending:
        from tracker.executor.dispatch_recovery import describe_executor_tasks

        task_arns = list(pending.values())
        for offset in range(0, len(task_arns), 100):
            response = await asyncio.to_thread(describe_executor_tasks, task_arns[offset : offset + 100])
            stopped.update(task["taskArn"] for task in response["tasks"] if task["lastStatus"] == "STOPPED")
    prepared = await database_call(lambda: _prepare_abandoned_reservations(context, pending, stopped))
    if prepared is None:
        return
    reservations, leak_cutoff = prepared
    for reservation in reservations:
        lock = PostgresAdvisoryLock(context.engine, resource_id=task_build_lock_resource_id(reservation.task_row_id))
        async with lock as acquired:
            if not acquired:
                continue
            if not await database_call(lambda: _reservation_still_abandoned(lock.connection, context, reservation)):
                continue
            name = queued_sandbox_name(reservation.task_row_id, reservation.attempt_started_at)
            cleaned = await _cleanup_orphan_sandbox(context.provider, name)
            if not cleaned:
                if reservation.reserved_at.replace(tzinfo=UTC) > leak_cutoff:
                    continue
                logger.error(
                    "sandbox.admission.reservation_leaked",
                    extra={"sandbox_name": name, "reserved_at": reservation.reserved_at.isoformat()},
                )
            await database_call(lambda: _release_abandoned_reservation(lock.connection, context, reservation))


@dataclass(frozen=True)
class CapacitySnapshot:
    capacities: dict[tuple[str, str], SandboxCapacity]
    read_at: datetime
    fetched_at: float


class CapacityCache:
    def __init__(self, provider: SandboxProvider, engine: Engine, ttl_seconds: float = _CAPACITY_CACHE_SECONDS) -> None:
        self._provider = provider
        self._engine = engine
        self._ttl = ttl_seconds
        self._snapshot: CapacitySnapshot | None = None
        self._failures = 0

    def _database_now(self) -> datetime:
        with Session(self._engine) as session:
            return SchedulerRepository(session).database_now()

    def is_fresh(self, snapshot: CapacitySnapshot) -> bool:
        return monotonic() - snapshot.fetched_at < self._ttl

    async def get(self) -> CapacitySnapshot | None:
        snapshot = self._snapshot
        if snapshot is not None and self.is_fresh(snapshot):
            return snapshot
        read_at = await asyncio.to_thread(self._database_now)
        try:
            domains = await self._provider.get_capacity_domains()
        except SandboxError:
            self._failures += 1
            if self._failures >= _CAPACITY_FAILURE_LIMIT:
                raise
            logger.warning("sandbox.admission.capacity_failed", exc_info=True)
            return None
        if domains is None:
            return None
        fetched_at = monotonic()
        self._failures = 0
        self._snapshot = CapacitySnapshot(
            {(domain.target_id, domain.sandbox_class): domain.capacity for domain in domains}, read_at, fetched_at
        )
        return self._snapshot


@dataclass(frozen=True)
class PoolReference:
    pool_id: str
    benchmark: Benchmark
    org: Org


ProviderFactory = Callable[[PoolReference], Awaitable[SandboxProvider]]


def read_pool_references(engine: Engine) -> list[PoolReference]:
    with Session(engine) as session:
        rows = SchedulerRepository(session).contributing_runs()
        references: list[PoolReference] = []
        for benchmark, org in rows:
            stored_pool_id = benchmark.arguments.queue_pool_id
            assert stored_pool_id is not None
            if is_reserved_queue_pool_id(stored_pool_id):
                references.append(PoolReference(stored_pool_id, benchmark, org))
        return references


async def open_pool_provider(reference: PoolReference) -> SandboxProvider:
    arguments = reference.benchmark.arguments
    if arguments.environment == "local":
        runtime = LocalRuntimeFactory.create_runtime(
            arguments.properties,
            reference.org.id,
            sandbox_provider=arguments.sandbox_provider,
            sandbox_provider_secret_name=arguments.sandbox_provider_secret_name,
        )
    else:
        runtime = CloudRuntimeFactory.create_runtime(
            resolve_run_aws_runtime(
                properties=arguments.properties,
                org=OrgContext(id=reference.org.id, name=reference.org.name, storage_key=reference.org.storage_key),
            ),
            sandbox_provider=arguments.sandbox_provider,
            sandbox_provider_secret_name=arguments.sandbox_provider_secret_name,
        )
    config = await runtime.get_sandbox_provider_config()
    provider = config.create_provider()
    provider_pool_id = provider.admission_pool_id
    if provider_pool_id is None or queue_pool_id(provider_pool_id) != queue_pool_lock_id(reference.pool_id):
        await provider.close()
        raise ValueError("Scheduler provider does not match the persisted admission pool")
    return provider


class PoolCoordinator:
    def __init__(
        self,
        engine: Engine,
        reference: PoolReference,
        *,
        provider_factory: ProviderFactory = open_pool_provider,
        interval_seconds: float = _POLL_SECONDS,
        rate_per_minute: int = SANDBOX_BUILD_RATE_PER_MINUTE,
    ) -> None:
        self.engine = engine
        self.reference = reference
        self.provider_factory = provider_factory
        self.interval_seconds = interval_seconds
        self.rate_per_minute = rate_per_minute
        self._budget_admission = PoolBudgetAdmission()

    async def run(self) -> None:
        while True:
            lock = PostgresAdvisoryLock(self.engine, resource_id=queue_pool_lock_id(self.reference.pool_id))
            async with lock as acquired:
                if acquired:
                    provider = await self.provider_factory(self.reference)
                    try:
                        context = _PoolContext(provider, self.reference.pool_id, self.engine)
                        cache = CapacityCache(provider, self.engine)
                        recovery = asyncio.create_task(self._recover(context), name=f"pool-recovery:{context.pool_id}")
                        try:
                            next_readiness = 0.0
                            while True:
                                if recovery.done():
                                    await recovery
                                now = asyncio.get_running_loop().time()
                                request_readiness = now >= next_readiness
                                states = await database_call(
                                    lambda: self._maintain(
                                        lock.connection, context, request_readiness=request_readiness
                                    )
                                )
                                if request_readiness:
                                    next_readiness = now + self.interval_seconds
                                granted = await self.admit(lock.connection, context, cache, states=states)
                                if granted < _ADMISSION_BATCH_SIZE:
                                    await asyncio.sleep(self.interval_seconds)
                        finally:
                            recovery.cancel()
                            await asyncio.gather(recovery, return_exceptions=True)
                    finally:
                        await provider.close()
            await asyncio.sleep(self.interval_seconds)

    def _maintain(
        self, connection: Connection, context: _PoolContext, *, request_readiness: bool
    ) -> dict[str, BudgetState] | None:
        with Session(connection) as session:
            repository = SchedulerRepository(session)
            releases = ExecutorReleaseRepository(session)
            admission = releases.admission()
            if admission is None or admission.maintenance_target_sha is not None:
                return None
            keys: set[str] = budget_policy_keys(repository, context.pool_id) if request_readiness else set()
        states = (
            preflight_budget_policies(keys, context.engine, wait_seconds=_POLICY_PREFLIGHT_SECONDS)
            if request_readiness
            else None
        )
        with Session(connection) as session:
            repository = SchedulerRepository(session)
            releases = ExecutorReleaseRepository(session)
            admission = releases.shared_admission()
            if admission is None or admission.maintenance_target_sha is not None:
                return None
            retire_expired_grants(session, context.pool_id)
            retire_abandoned_builds(session, context.pool_id, repository.database_now())
            repository.purge_stale_admission_candidates(context.pool_id)
            if states is not None:
                repository.request_readiness_checks(
                    context.pool_id,
                    limit=_READINESS_BATCH_SIZE,
                    retry_delay=timedelta(seconds=self.interval_seconds),
                    uncapped_runs=uncapped_budget_runs(repository, context.pool_id, states),
                )
            session.commit()
            return states

    async def _recover(self, context: _PoolContext) -> None:
        while True:
            await _reconcile_abandoned_reservations(context)
            await asyncio.sleep(_RECOVERY_SECONDS)

    async def admit(
        self,
        connection: Connection,
        context: _PoolContext,
        cache: CapacityCache,
        *,
        states: Mapping[str, BudgetState] | None = None,
    ) -> int:
        granted = 0
        remaining = _ADMISSION_BATCH_SIZE
        while remaining:
            if self.rate_per_minute and not await database_call(
                lambda: self._rate_available(connection, context.pool_id)
            ):
                break
            snapshot = await cache.get()
            if snapshot is None:
                break
            claimed, remaining = await self._grant_snapshot(connection, context, cache, snapshot, states, remaining)
            granted += claimed
        return granted

    async def _grant_snapshot(
        self,
        connection: Connection,
        context: _PoolContext,
        cache: CapacityCache,
        snapshot: CapacitySnapshot,
        states: Mapping[str, BudgetState] | None,
        limit: int,
    ) -> tuple[int, int]:
        cancelled = Event()
        remaining = 0

        def can_start(processed: int) -> bool:
            nonlocal remaining
            if cancelled.is_set():
                return False
            if cache.is_fresh(snapshot):
                return True
            if processed:
                remaining = limit - processed
            return False

        worker = asyncio.create_task(
            asyncio.to_thread(self._commit_grants, connection, context, snapshot, states, limit, can_start)
        )
        cancellation: asyncio.CancelledError | None = None
        while not worker.done():
            try:
                await asyncio.wait({worker})
            except asyncio.CancelledError as error:
                cancelled.set()
                cancellation = error
        granted = worker.result()
        if cancellation is not None:
            raise cancellation
        return granted, remaining

    def _rate_available(self, connection: Connection, pool_id: str) -> bool:
        with Session(connection) as session:
            repository = SchedulerRepository(session)
            used = repository.admissions_since(pool_id, repository.database_now() - timedelta(minutes=1))
            return used < self.rate_per_minute

    def _commit_grants(
        self,
        connection: Connection,
        context: _PoolContext,
        snapshot: CapacitySnapshot,
        states: Mapping[str, BudgetState] | None,
        limit: int,
        can_start: Callable[[int], bool],
    ) -> int:
        if states is None:
            with Session(connection) as session:
                admission = ExecutorReleaseRepository(session).admission()
                if admission is None or admission.maintenance_target_sha is not None:
                    return 0
                keys = budget_policy_keys(SchedulerRepository(session), context.pool_id)
            states = preflight_budget_policies(keys, context.engine, wait_seconds=_POLICY_PREFLIGHT_SECONDS)
        with Session(connection) as session:
            repository = SchedulerRepository(session)
            releases = ExecutorReleaseRepository(session)
            admission = releases.admission()
            if admission is None or admission.maintenance_target_sha is not None:
                return 0

            def available_limit() -> int:
                if not self.rate_per_minute:
                    return limit
                used = repository.admissions_since(context.pool_id, repository.database_now() - timedelta(minutes=1))
                return min(limit, max(0, self.rate_per_minute - used))

            def claim_limit() -> int:
                admission = releases.shared_admission()
                if admission is None or admission.maintenance_target_sha is not None:
                    return 0
                return available_limit()

            previous_wait = self._budget_admission.wait

            def can_continue(processed: int) -> bool:
                self._budget_admission.clear_previous_wait(previous_wait, processed)
                return can_start(processed)

            granted = grant_prepared_tasks(
                session,
                context.pool_id,
                snapshot.capacities,
                snapshot.read_at,
                available_limit(),
                states=states,
                claim_limit=claim_limit,
                can_start=can_continue,
                reserve_permission=partial(
                    self._budget_admission.reserve, session, database_now=repository.database_now, clock=monotonic
                ),
            )
            session.commit()
            self._budget_admission.clear_previous_wait(previous_wait, granted)
            return granted


class SharedPoolScheduler:
    def __init__(
        self,
        engine: Engine = tracker_engine,
        *,
        provider_factory: ProviderFactory = open_pool_provider,
        interval_seconds: float = _POLL_SECONDS,
        rate_per_minute: int = SANDBOX_BUILD_RATE_PER_MINUTE,
    ) -> None:
        self.engine = engine
        self._budget_engine = budget_cycle_engine if engine is tracker_engine else engine
        self.provider_factory = provider_factory
        self.interval_seconds = interval_seconds
        self.rate_per_minute = rate_per_minute
        self._task: asyncio.Task[None] | None = None
        self._pools: dict[str, asyncio.Task[None]] = {}
        self._last_references: dict[str, UUID] = {}
        self._leader = PostgresAdvisoryLock(
            engine, resource_id=_SCHEDULER_LEADER_RESOURCE_ID, acquisition_fence=_SCHEDULER_WRITEBACK_FENCE
        )
        self._leader_probe = asyncio.Lock()
        self._renewal: asyncio.Task[None] | None = None
        self._budget_cycle: asyncio.Task[None] | None = None
        self._history_sync: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="shared-pool-scheduler")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _lead(self) -> bool:
        try:
            if await self._still_leading():
                return True
        except Exception:
            logger.warning("Shared pool scheduler could not confirm leadership", exc_info=True)
            await self._stop_renewal()
            return False
        await self._stop_renewal()
        try:
            return await self._leader.acquire()
        except Exception:
            logger.warning("Shared pool scheduler could not acquire leadership", exc_info=True)
            return False

    async def _still_leading(self) -> bool:
        async with self._leader_probe:
            probe = asyncio.create_task(self._leader.still_held())
            try:
                return await asyncio.shield(probe)
            except asyncio.CancelledError:
                await asyncio.gather(probe, return_exceptions=True)
                raise

    async def _stop_renewal(self) -> None:
        for task in (self._renewal, self._history_sync):
            if task is not None:
                if not task.cancelling():
                    task.cancel()
                await asyncio.shield(asyncio.gather(task, return_exceptions=True))
        self._renewal = self._history_sync = None

    async def _stop_pools(self) -> None:
        tasks = list(self._pools.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._pools.clear()

    def _run_budget_admission_cycle(
        self,
        cancelled: Event | None = None,
        still_leading: Callable[[], bool] | None = None,
        *,
        deadline: float | None = None,
    ) -> None:
        if cancelled is None:
            cancelled = Event()
        if cancelled.is_set() or (deadline is not None and monotonic() >= deadline):
            return
        try:
            sequence = next_budget_claim_sequence()
        except httpx.TimeoutException:
            raise
        except (httpx.TransportError, httpx.HTTPStatusError, httpx.InvalidURL, ValueError):
            self._pause_unreachable_budget(cancelled, still_leading, self._fault_writeback_deadline(deadline))
            raise
        if cancelled.is_set():
            return
        with Session(self._budget_engine, expire_on_commit=False) as session:
            repository = ModelBudgetRepository(session)
            repository.set_cycle_timeouts(deadline)
            repository.fence_claim_batch(shared=False)
            if not self._fence_writeback(repository, still_leading):
                return
            repository.set_cycle_timeouts(deadline)
            snapshot_captured_at = SchedulerRepository(session).database_now()
            attempts = repository.claim_attempts()
            repository.set_cycle_timeouts(deadline)
            finishes = repository.pending_finishes()
            repository.set_cycle_timeouts(deadline)
            outcomes, outcomes_complete = repository.pending_outcomes()
            repository.set_cycle_timeouts(deadline)
            model_keys = dispatch_budget_keys(repository.active_dispatch_scopes())
            repository.set_cycle_timeouts(deadline)
            session.commit()
        claims = [
            AdmissionClaim(
                run_id=str(run_id), task_id=task_id, attempt_id=binding.attempt_id, model_key=binding.model_key
            )
            for run_id, task_id, binding in attempts
        ]
        if cancelled.is_set():
            return
        if deadline is not None and monotonic() >= deadline:
            raise TimeoutError("Model Budget admission cycle exceeded its deadline")
        try:
            cycle = request_admission_cycle(
                AdmissionCycleRequest(
                    tracker_id=budget_client.TRACKER_ID,
                    sequence=sequence,
                    snapshot_captured_at=snapshot_captured_at,
                    attempts=claims,
                    finishes=[finish for _, finish in finishes],
                    outcomes=[outcome for _, outcome in outcomes],
                    outcomes_complete=outcomes_complete,
                    model_keys=sorted(model_keys),
                )
            )
        except httpx.TimeoutException:
            raise
        except (httpx.TransportError, httpx.HTTPStatusError, httpx.InvalidURL, ValueError) as error:
            if not isinstance(error, httpx.HTTPStatusError) or error.response.status_code != 409:
                self._pause_unreachable_budget(cancelled, still_leading, self._fault_writeback_deadline(deadline))
            raise
        if cancelled.is_set():
            return
        if deadline is not None and monotonic() >= deadline:
            raise TimeoutError("Model Budget admission cycle exceeded its deadline")
        if (
            not cancelled.is_set()
            and (deadline is None or monotonic() < deadline)
            and (finishes or outcomes or cycle.policies)
        ):
            with Session(self._budget_engine) as session:
                repository = ModelBudgetRepository(session)
                repository.set_cycle_timeouts(deadline)
                repository.acknowledge_finishes([(row_id, finish.attempt_id) for row_id, finish in finishes])
                repository.set_cycle_timeouts(deadline)
                if cycle.outcomes_applied:
                    repository.acknowledge_outcomes([(row_id, outcome.attempt_id) for row_id, outcome in outcomes])
                alerts = apply_claim_cycle_policies(session, repository, cycle.policies, model_keys, deadline=deadline)
                if not cancelled.is_set():
                    repository.set_cycle_timeouts(deadline)
                    session.flush()
                    self._commit_budget_writeback(session, repository, alerts, cancelled, still_leading, deadline)

    @staticmethod
    def _fault_writeback_deadline(deadline: float | None) -> float | None:
        if deadline is None:
            return None
        return min(deadline, monotonic() + _BUDGET_FAULT_WRITEBACK_SECONDS)

    @staticmethod
    def _fence_writeback(repository: ModelBudgetRepository, still_leading: Callable[[], bool] | None) -> bool:
        return still_leading is None or (
            repository.try_fence_scheduler_writeback(_SCHEDULER_WRITEBACK_FENCE) and still_leading()
        )

    def _commit_budget_writeback(
        self,
        session: Session,
        repository: ModelBudgetRepository,
        alerts: Mapping[str, str],
        cancelled: Event,
        still_leading: Callable[[], bool] | None,
        deadline: float | None,
    ) -> None:
        repository.set_cycle_timeouts(deadline)
        if not self._fence_writeback(repository, still_leading):
            return
        if cancelled.is_set() or (deadline is not None and monotonic() >= deadline):
            return
        session.commit()
        report_quota_pauses(alerts)

    def _pause_unreachable_budget(
        self, cancelled: Event, still_leading: Callable[[], bool] | None, deadline: float | None
    ) -> None:
        if (
            cancelled.is_set()
            or (deadline is not None and monotonic() >= deadline)
            or (still_leading is not None and not still_leading())
        ):
            return
        with Session(self._budget_engine) as session:
            repository = ModelBudgetRepository(session)
            repository.set_cycle_timeouts(deadline)
            alerts = pause_unreachable_quotas(
                repository, dispatch_budget_keys(repository.active_dispatch_scopes()), deadline=deadline
            )
            repository.set_cycle_timeouts(deadline)
            session.flush()
            if not cancelled.is_set() and (deadline is None or monotonic() < deadline):
                self._commit_budget_writeback(session, repository, alerts, cancelled, still_leading, deadline)

    async def _run_budget_admission_cycle_once(self, still_leading: Callable[[], bool] | None = None) -> None:
        if self._budget_cycle is not None and not self._budget_cycle.done():
            return
        cancelled = Event()
        deadline = monotonic() + _BUDGET_CYCLE_SECONDS
        admission_deadline = deadline - min(_BUDGET_FAULT_WRITEBACK_SECONDS, _BUDGET_CYCLE_SECONDS / 4)

        def run() -> None:
            try:
                with budget_client.admission_cycle_deadline(admission_deadline):
                    self._run_budget_admission_cycle(cancelled, still_leading, deadline=admission_deadline)
            except (TimeoutError, httpx.TimeoutException):
                self._pause_unreachable_budget(cancelled, still_leading, self._fault_writeback_deadline(deadline))
                raise
            except DBAPIError as error:
                if getattr(error.orig, "pgcode", None) in {"57014", "55P03"}:
                    self._pause_unreachable_budget(cancelled, still_leading, self._fault_writeback_deadline(deadline))
                raise

        cycle = asyncio.create_task(asyncio.to_thread(run))
        self._budget_cycle = cycle
        try:
            async with asyncio.timeout(max(0, deadline - monotonic())):
                await asyncio.shield(cycle)
        except TimeoutError:
            cancelled.set()
            logger.warning("Model Budget admission cycle exceeded its deadline")
            cycle.add_done_callback(_log_late_budget_cycle)
        except asyncio.CancelledError:
            cancelled.set()
            await asyncio.gather(cycle, return_exceptions=True)
            raise
        except Exception:
            logger.warning("Model Budget claim batch was not confirmed", exc_info=True)

    async def _renew_budget_loop(self) -> None:
        loop = asyncio.get_running_loop()
        leadership = self._leader.connection

        while True:
            started = monotonic()

            async def still_owns_leadership() -> bool:
                return await self._still_leading() and self._leader.connection is leadership

            def still_leading() -> bool:
                probe = asyncio.run_coroutine_threadsafe(still_owns_leadership(), loop)
                try:
                    return probe.result(timeout=max(0, started + _BUDGET_CYCLE_SECONDS - monotonic()))
                except TimeoutError:
                    probe.cancel()
                    return False

            await self._run_budget_admission_cycle_once(still_leading)
            await asyncio.sleep(max(0, started + _LEASE_RENEW_SECONDS - monotonic()))

    def _send_history_page(self, cursor: HistoryCursor | None) -> HistoryCursor | None:
        attempts = []
        if cursor is not None:
            with Session(self.engine) as session:
                attempts = history_attempts(session, cursor, budget_client.GATEWAY_SOURCE)
        return budget_client.send_history_page(cursor, attempts)

    async def _sync_history_loop(self) -> None:
        while True:
            try:
                cursor = await asyncio.to_thread(self._send_history_page, None)
                while cursor is not None:
                    cursor = await asyncio.to_thread(self._send_history_page, cursor)
                return
            except (httpx.HTTPError, DBAPIError):
                logger.warning("Model Budget historical snapshot upload failed", exc_info=True)
                await asyncio.sleep(_LEASE_RENEW_SECONDS)

    async def _run(self) -> None:
        try:
            while True:
                try:
                    if not await self._lead():
                        await self._stop_pools()
                        await asyncio.sleep(self.interval_seconds)
                        continue
                    if budget_configured():
                        if self._renewal is None:
                            self._renewal = asyncio.create_task(
                                self._renew_budget_loop(), name="model-budget-admission-cycle"
                            )
                            self._history_sync = asyncio.create_task(
                                self._sync_history_loop(), name="model-budget-history-sync"
                            )
                    else:
                        await self._stop_renewal()
                    references = await asyncio.to_thread(read_pool_references, self.engine)
                    by_pool: dict[str, list[PoolReference]] = {}
                    for reference in references:
                        by_pool.setdefault(reference.pool_id, []).append(reference)
                    for pool_id, task in list(self._pools.items()):
                        if task.done() or pool_id not in by_pool:
                            task.cancel()
                            (result,) = await asyncio.shield(asyncio.gather(task, return_exceptions=True))
                            if isinstance(result, Exception):
                                logger.error(
                                    "Shared admission coordinator failed for pool %s", pool_id, exc_info=result
                                )
                            del self._pools[pool_id]
                            if pool_id not in by_pool:
                                del self._last_references[pool_id]
                    for pool_id, alternatives in by_pool.items():
                        if pool_id not in self._pools:
                            previous = self._last_references.get(pool_id)
                            previous_index = next(
                                (
                                    index
                                    for index, reference in enumerate(alternatives)
                                    if reference.benchmark.id == previous
                                ),
                                -1,
                            )
                            reference = alternatives[(previous_index + 1) % len(alternatives)]
                            coordinator = PoolCoordinator(
                                self.engine,
                                reference,
                                provider_factory=self.provider_factory,
                                interval_seconds=self.interval_seconds,
                                rate_per_minute=self.rate_per_minute,
                            )
                            self._pools[pool_id] = asyncio.create_task(
                                coordinator.run(), name=f"pool-admission:{pool_id}"
                            )
                            self._last_references[pool_id] = reference.benchmark.id
                except Exception:
                    logger.exception("Shared admission pool discovery failed")
                await asyncio.sleep(self.interval_seconds)
        finally:
            await self._stop_renewal()
            tasks = list(self._pools.values())
            for task in tasks:
                if not task.cancelling():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._pools.clear()
            self._last_references.clear()
            try:
                await self._leader.release()
            except Exception:
                logger.warning("Shared pool scheduler leader release failed", exc_info=True)
