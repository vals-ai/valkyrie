import asyncio
import os
from abc import ABC, abstractmethod
from threading import Event, Thread

from tracker.logging import get_logger
from tracker.repositories.advisory_lock import PostgresAdvisoryLock

logger = get_logger(__name__)


class LeaderLoop(ABC):
    name: str
    failure_message: str

    def __init__(
        self, lock: PostgresAdvisoryLock, *, interval_seconds: float, shutdown_timeout_seconds: float = 5.0
    ) -> None:
        self.lock = lock
        self.interval_seconds = interval_seconds
        self.stop_event = Event()
        self.thread = Thread(target=self.run, name=self.name, daemon=True)
        self._shutdown_timeout_seconds = shutdown_timeout_seconds

    @abstractmethod
    async def work(self) -> None: ...

    def failed(self, error: Exception) -> None:
        logger.error(self.failure_message, exc_info=error)

    async def tick(self) -> bool:
        if not await self.lock.still_held():
            if not await self.lock.acquire():
                return False
            logger.info("Loop leadership acquired", extra={"loop": self.name, "pid": os.getpid()})
        await self.work()
        return True

    def run(self) -> None:
        try:
            while not self.stop_event.is_set():
                try:
                    asyncio.run(self.tick())
                except Exception as error:
                    self.failed(error)
                self.stop_event.wait(self.interval_seconds)
        finally:
            asyncio.run(self.lock.release())

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread.is_alive():
            self.thread.join(self._shutdown_timeout_seconds)
            if self.thread.is_alive():
                logger.error("Loop did not stop before shutdown", extra={"loop": self.name})
