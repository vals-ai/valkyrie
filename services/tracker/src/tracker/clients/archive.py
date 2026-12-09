import asyncio
import io
import time
from collections.abc import Callable
from concurrent.futures import TimeoutError as FutureTimeoutError

from tracker.runtime.storage import ObjectStore

MAX_ARCHIVE_READ_BYTES = 32 * 1024 * 1024
MAX_ARCHIVE_READ_REQUESTS = 64
ARCHIVE_READ_AHEAD_BYTES = 64 * 1024
ARCHIVE_READ_LIMIT_MESSAGE = "Archive inspection exceeds its read budget; download the task to inspect it"
ARCHIVE_READ_SECONDS = 20


class ArchiveReadLimitError(Exception):
    pass


class ArchiveReadTimeoutError(Exception):
    pass


class RangeReader(io.RawIOBase):
    def __init__(self, fetch: Callable[[int, int], bytes], size: int) -> None:
        super().__init__()
        self._fetch = fetch
        self._size = size
        self._position = 0
        self._remaining = MAX_ARCHIVE_READ_BYTES
        self._requests = MAX_ARCHIVE_READ_REQUESTS
        self._buffer_start = 0
        self._buffer = b""

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._position

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        if whence == io.SEEK_SET:
            position = offset
        elif whence == io.SEEK_CUR:
            position = self._position + offset
        elif whence == io.SEEK_END:
            position = self._size + offset
        else:
            raise ValueError("Invalid seek origin")
        if position < 0:
            raise ValueError("Cannot seek before the archive")
        self._position = position

        return position

    def read(self, size: int = -1) -> bytes:
        available = max(0, self._size - self._position)
        length = available if size < 0 else min(size, available)
        if length == 0:
            return b""
        if length > self._remaining:
            raise ArchiveReadLimitError(ARCHIVE_READ_LIMIT_MESSAGE)
        self._remaining -= length
        offset = self._position - self._buffer_start
        if offset < 0 or offset + length > len(self._buffer):
            end = min(self._size, self._position + max(length, ARCHIVE_READ_AHEAD_BYTES))
            start = max(0, min(self._position, end - ARCHIVE_READ_AHEAD_BYTES))
            if self._requests == 0:
                raise ArchiveReadLimitError(ARCHIVE_READ_LIMIT_MESSAGE)
            self._requests -= 1
            content = self._fetch(start, end - start)
            if len(content) != end - start:
                raise OSError("Storage returned an incomplete archive range")
            self._buffer = content
            self._buffer_start = start
            offset = self._position - start
        self._position += length

        return self._buffer[offset : offset + length]


class ObjectRangeReader(RangeReader):
    def __init__(self, objects: ObjectStore, key: str, size: int, loop: asyncio.AbstractEventLoop) -> None:
        deadline = time.monotonic() + ARCHIVE_READ_SECONDS

        async def get_range(start: int, length: int) -> bytes:
            async with asyncio.timeout(deadline - time.monotonic()):
                return await objects.get_range(key, start, length)

        def fetch(start: int, length: int) -> bytes:
            if time.monotonic() >= deadline:
                raise ArchiveReadTimeoutError("Archive inspection timed out")
            try:
                return asyncio.run_coroutine_threadsafe(get_range(start, length), loop).result()
            except FutureTimeoutError as error:
                raise ArchiveReadTimeoutError("Archive inspection timed out") from error

        super().__init__(fetch, size)
