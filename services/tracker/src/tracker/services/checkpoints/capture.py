import asyncio
import re
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime

from benchmark_service import SandboxProvider, SandboxSource
from benchmark_service.sandbox import (
    Checkpoint,
    CheckpointKind,
    Sandbox,
    SandboxAccountRejectedError,
    SandboxNotFoundError,
    SandboxRejectedError,
)

from tracker.config import (
    SANDBOX_CHECKPOINT_COOLDOWN_SECONDS,
    SANDBOX_CHECKPOINT_INTERVAL_SECONDS,
    SANDBOX_CHECKPOINT_RETAIN,
)
from tracker.logging import get_logger

logger = get_logger(__name__)

MAX_BACKOFF_SECONDS = 900.0
_MAX_BACKOFF_DOUBLINGS = 10
_FINAL_REFUSALS = (SandboxRejectedError, SandboxAccountRejectedError, SandboxNotFoundError)
_NAME_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")
CHECKPOINT_NAME_PREFIX = "valkyrie-"
_NAMED_ATTEMPT = re.compile(rf"{CHECKPOINT_NAME_PREFIX}([0-9a-f-]+)-[0-9]+")


@dataclass(frozen=True)
class CheckpointPolicy:
    interval_seconds: float
    retain: int
    cooldown_seconds: float

    @property
    def enabled(self) -> bool:
        return self.interval_seconds > 0 and self.retain > 0


def configured_checkpoint_policy() -> CheckpointPolicy:
    return CheckpointPolicy(
        interval_seconds=SANDBOX_CHECKPOINT_INTERVAL_SECONDS,
        retain=SANDBOX_CHECKPOINT_RETAIN,
        cooldown_seconds=SANDBOX_CHECKPOINT_COOLDOWN_SECONDS,
    )


@dataclass(frozen=True)
class KeptCheckpoint:
    checkpoint: Checkpoint
    sandbox_id: str
    reason: str
    created_at: datetime


RecordCheckpoint = Callable[[KeptCheckpoint], Awaitable[None]]


def takes_checkpoints(
    policy: CheckpointPolicy, provider: SandboxProvider | None, source: SandboxSource, *, customer_account: bool
) -> bool:
    return (
        policy.enabled
        and provider is not None
        and not customer_account
        and CheckpointKind.MEMORY in provider.capabilities.checkpoints
        and not (isinstance(source, Checkpoint) and source.kind == CheckpointKind.FILES)
    )


def checkpoint_name(attempt_id: str, suffix: int) -> str:
    return _NAME_UNSAFE.sub("-", f"{CHECKPOINT_NAME_PREFIX}{attempt_id}-{suffix}")[:128]


def capture_delay(cooldown_seconds: float, failures: int) -> float:
    backoff = cooldown_seconds * 2 ** min(failures, _MAX_BACKOFF_DOUBLINGS)
    return max(cooldown_seconds, min(backoff, MAX_BACKOFF_SECONDS))


def named_attempt(name: str) -> str | None:
    match = _NAMED_ATTEMPT.fullmatch(name)
    return match.group(1) if match else None


@dataclass
class _Keeper:
    sandbox: Sandbox
    attempt_id: str
    policy: CheckpointPolicy
    record: RecordCheckpoint

    async def run(self) -> None:
        failures = 0
        delay = self.policy.interval_seconds
        while True:
            await asyncio.sleep(delay)
            try:
                await self._capture()
            except _FINAL_REFUSALS as error:
                logger.warning(
                    "Sandbox checkpoints stopped for this attempt",
                    extra={"attempt_id": self.attempt_id, "sandbox_id": self.sandbox.id, "error": str(error)},
                )
                return
            except Exception as error:
                failures += 1
                logger.warning(
                    "Sandbox checkpoint failed",
                    extra={"attempt_id": self.attempt_id, "sandbox_id": self.sandbox.id, "error": str(error)},
                )
            else:
                failures = 0
            delay = max(self.policy.interval_seconds, capture_delay(self.policy.cooldown_seconds, failures))

    async def _capture(self) -> None:
        started = time.monotonic()
        checkpoint = await self.sandbox.checkpoint(
            CheckpointKind.MEMORY, checkpoint_name(self.attempt_id, time.time_ns())
        )
        kept = KeptCheckpoint(checkpoint, self.sandbox.id, "timer", datetime.now(UTC))
        logger.info(
            "Sandbox checkpoint ready",
            extra={
                "attempt_id": self.attempt_id,
                "sandbox_id": self.sandbox.id,
                "checkpoint_ref": checkpoint.ref,
                "capture_seconds": round(time.monotonic() - started, 3),
            },
        )
        await self.record(kept)


@asynccontextmanager
async def keep_checkpoints(
    sandbox: Sandbox,
    *,
    attempt_id: str,
    policy: CheckpointPolicy,
    enabled: bool,
    record: RecordCheckpoint,
) -> AsyncGenerator[None]:
    if not enabled:
        yield
        return
    keeper = _Keeper(sandbox, attempt_id, policy, record)
    capturing = asyncio.create_task(keeper.run(), name=f"checkpoints-{attempt_id}")
    try:
        yield
    finally:
        capturing.cancel()
        await asyncio.gather(capturing, return_exceptions=True)
