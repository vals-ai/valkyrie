import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import aclosing
from dataclasses import dataclass
from typing import Protocol


class CheckpointTrigger(Protocol):
    def signals(self) -> AsyncGenerator[str]: ...


@dataclass(frozen=True)
class TimerTrigger:
    interval_seconds: float

    async def signals(self) -> AsyncGenerator[str]:
        while True:
            await asyncio.sleep(self.interval_seconds)
            yield "timer"


async def merged_signals(triggers: Sequence[CheckpointTrigger]) -> AsyncGenerator[str]:
    queue: asyncio.Queue[str | BaseException] = asyncio.Queue()

    async def forward(trigger: CheckpointTrigger) -> None:
        try:
            async with aclosing(trigger.signals()) as signals:
                async for reason in signals:
                    queue.put_nowait(reason)
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            queue.put_nowait(error)

    forwarders = [asyncio.create_task(forward(trigger)) for trigger in triggers]
    try:
        while True:
            item = await queue.get()
            if isinstance(item, BaseException):
                raise item
            yield item
    finally:
        for forwarder in forwarders:
            forwarder.cancel()
        await asyncio.gather(*forwarders, return_exceptions=True)
