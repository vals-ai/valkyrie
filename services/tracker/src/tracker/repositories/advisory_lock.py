import asyncio
from hashlib import sha256
from types import TracebackType
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlmodel import Session

from tracker.executor.control_queue import queue_pool_lock_id

_TASK_EVALUATION_LOCK_SCOPE = "task-evaluation"
_TASK_BUILD_LOCK_SCOPE = "task-build"
_SANDBOX_COST_SWEEP_LOCK_RESOURCE_ID = "sandbox-cost-sweep"
_PERSONAL_KEY_SWEEP_LOCK_RESOURCE_ID = "personal-key-sweep"
_SANDBOX_CHECKPOINT_SWEEP_LOCK_RESOURCE_ID = "sandbox-checkpoint-sweep"
_LOCAL_TRACKER_LOCK_RESOURCE_ID = "local-tracker"
_RUN_HOLD_LOCK_RESOURCE_ID = "run-hold"


def advisory_lock_key(resource_id: str) -> int:
    return int.from_bytes(
        sha256(resource_id.encode()).digest()[:8],
        byteorder="big",
        signed=True,
    )


def task_evaluation_lock_resource_id(task_row_id: UUID) -> str:
    return f"{_TASK_EVALUATION_LOCK_SCOPE}:{task_row_id}"


def task_build_lock_resource_id(task_row_id: UUID) -> str:
    return f"{_TASK_BUILD_LOCK_SCOPE}:{task_row_id}"


class QueuePoolAdvisoryLock:
    def __init__(self, session: Session) -> None:
        self._session = session

    def lock(self, pool_id: str) -> None:
        self._session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:pool_id, 0))"),
            {"pool_id": queue_pool_lock_id(pool_id)},
        )


class PostgresAdvisoryLock:
    def __init__(self, engine: Engine, *, resource_id: str, acquisition_fence: str | None = None) -> None:
        self._engine = engine
        self._lock_key = advisory_lock_key(resource_id)
        self._acquisition_fence = advisory_lock_key(acquisition_fence) if acquisition_fence is not None else None
        self._connection: Connection | None = None

    @property
    def held(self) -> bool:
        return self._connection is not None

    @property
    def connection(self) -> Connection:
        if self._connection is None:
            raise RuntimeError("PostgreSQL advisory lock is not held")
        return self._connection

    async def __aenter__(self) -> bool:
        return await self.acquire()

    async def __aexit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc_value: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        await self.release()

    async def acquire(self) -> bool:
        acquire_task = asyncio.create_task(asyncio.to_thread(self._try_acquire))
        try:
            return await asyncio.shield(acquire_task)
        except asyncio.CancelledError as cancellation:
            try:
                acquired = await acquire_task
                if acquired:
                    await asyncio.to_thread(self._release)
            finally:
                raise cancellation

    async def still_held(self) -> bool:
        if self._connection is None:
            return False
        return await asyncio.to_thread(self._check_connection)

    async def release(self) -> None:
        if self._connection is None:
            return

        release_task = asyncio.create_task(asyncio.to_thread(self._release))
        try:
            await asyncio.shield(release_task)
        except asyncio.CancelledError:
            await release_task
            raise

    def _try_acquire(self) -> bool:
        connection = self._engine.connect()
        try:
            if (
                self._acquisition_fence is not None
                and not connection.execute(
                    text("SELECT pg_try_advisory_xact_lock(:key)"), {"key": self._acquisition_fence}
                ).scalar_one()
            ):
                connection.close()
                return False
            acquired = bool(
                connection.execute(
                    text("SELECT pg_try_advisory_lock(:lock_key)"),
                    {"lock_key": self._lock_key},
                ).scalar_one()
            )
            connection.commit()
            if acquired:
                self._connection = connection

                return True
        except BaseException:
            connection.close()
            raise

        connection.close()

        return False

    def _check_connection(self) -> bool:
        connection = self.connection
        try:
            connection.execute(text("SELECT 1"))
            connection.commit()
        except Exception:
            self._connection = None
            connection.invalidate()
            connection.close()
            return False
        return True

    def _release(self) -> None:
        connection = self.connection
        self._connection = None
        try:
            unlocked = bool(
                connection.execute(
                    text("SELECT pg_advisory_unlock(:lock_key)"),
                    {"lock_key": self._lock_key},
                ).scalar_one()
            )
            if not unlocked:
                raise RuntimeError("PostgreSQL advisory lock ownership was lost before release")
            connection.commit()
        except BaseException:
            connection.invalidate()
            raise
        finally:
            connection.close()


def task_evaluation_lock(engine: Engine, task_row_id: UUID) -> PostgresAdvisoryLock:
    return PostgresAdvisoryLock(engine, resource_id=task_evaluation_lock_resource_id(task_row_id))


def sandbox_cost_sweep_lock(engine: Engine) -> PostgresAdvisoryLock:
    return PostgresAdvisoryLock(engine, resource_id=_SANDBOX_COST_SWEEP_LOCK_RESOURCE_ID)


def personal_key_sweep_lock(engine: Engine) -> PostgresAdvisoryLock:
    return PostgresAdvisoryLock(engine, resource_id=_PERSONAL_KEY_SWEEP_LOCK_RESOURCE_ID)


def sandbox_checkpoint_sweep_lock(engine: Engine) -> PostgresAdvisoryLock:
    return PostgresAdvisoryLock(engine, resource_id=_SANDBOX_CHECKPOINT_SWEEP_LOCK_RESOURCE_ID)


def local_tracker_lock(engine: Engine) -> PostgresAdvisoryLock:
    return PostgresAdvisoryLock(engine, resource_id=_LOCAL_TRACKER_LOCK_RESOURCE_ID)


def run_hold_lock(engine: Engine) -> PostgresAdvisoryLock:
    return PostgresAdvisoryLock(engine, resource_id=_RUN_HOLD_LOCK_RESOURCE_ID)


def task_build_lock(engine: Engine, task_row_id: UUID) -> PostgresAdvisoryLock:
    return PostgresAdvisoryLock(engine, resource_id=task_build_lock_resource_id(task_row_id))
