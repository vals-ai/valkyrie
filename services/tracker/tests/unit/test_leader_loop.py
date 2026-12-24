from threading import Semaphore
from typing import cast

import pytest

from tracker.leader_loop import LeaderLoop
from tracker.repositories.advisory_lock import PostgresAdvisoryLock


class FakeLock:
    def __init__(self, *, free: bool = True) -> None:
        self.free = free
        self.held = False
        self.acquires = 0

    async def still_held(self) -> bool:
        return self.held

    async def acquire(self) -> bool:
        self.acquires += 1
        self.held = self.free
        return self.held

    async def release(self) -> None:
        self.held = False


class FailingLoop(LeaderLoop):
    name = "failing-loop"
    failure_message = "Failing loop failed"

    def __init__(self, lock: FakeLock) -> None:
        super().__init__(cast(PostgresAdvisoryLock, lock), interval_seconds=0.01)
        self.passes = 0
        self.failures = Semaphore(0)

    async def work(self) -> None:
        self.passes += 1
        raise RuntimeError("provider unavailable")

    def failed(self, error: Exception) -> None:
        self.failures.release()


@pytest.mark.description("A worker that cannot get the lock does no work.")
async def test_a_follower_does_no_work() -> None:
    loop = FailingLoop(FakeLock(free=False))

    assert not await loop.tick()
    assert loop.passes == 0


@pytest.mark.description("A failed pass keeps the loop and its lock, and stopping the loop releases the lock.")
def test_a_failing_leader_leads_until_stopped() -> None:
    lock = FakeLock()
    loop = FailingLoop(lock)

    loop.start()
    assert loop.failures.acquire(timeout=5) and loop.failures.acquire(timeout=5)
    assert lock.held
    loop.stop()

    assert not loop.thread.is_alive()
    assert (lock.acquires, lock.held) == (1, False)
