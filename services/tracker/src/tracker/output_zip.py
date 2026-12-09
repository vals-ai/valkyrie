import asyncio
import io
import stat
import tarfile
import tempfile
import threading
import time
import zipfile
from collections.abc import AsyncGenerator, AsyncIterable, Coroutine
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
from contextlib import suppress
from dataclasses import dataclass
from typing import IO, Any, TypeVar

_COPY_BYTES = 1024 * 1024
_QUEUE_DEPTH = 8
_POLL_SECONDS = 0.5
_IN_MEMORY_KEPT_BYTES = 8 * 1024 * 1024
_MAX_KEPT_BYTES = 1024 * 1024 * 1024
_EARLIEST_ZIP_TIME = (1980, 1, 1, 0, 0, 0)

_T = TypeVar("_T")


@dataclass
class ZipSummary:
    files: int = 0
    directories: int = 0
    left_out: int = 0


class _Stopped(Exception):
    pass


class _Bridge:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.stop = threading.Event()
        self.incoming: asyncio.Queue[bytes | None] = asyncio.Queue(_QUEUE_DEPTH)
        self.outgoing: asyncio.Queue[bytes | BaseException | None] = asyncio.Queue(_QUEUE_DEPTH)

    def wait(self, coroutine: Coroutine[Any, Any, _T]) -> _T:
        future: Future[_T] = asyncio.run_coroutine_threadsafe(coroutine, self.loop)
        while True:
            try:
                return future.result(timeout=_POLL_SECONDS)
            except FutureTimeoutError:
                if self.stop.is_set():
                    future.cancel()
                    raise _Stopped from None


class _Reader(io.RawIOBase):
    def __init__(self, bridge: _Bridge) -> None:
        self._bridge = bridge
        self._pending = memoryview(b"")
        self._ended = False

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        while not self._pending and not self._ended:
            chunk = self._bridge.wait(self._bridge.incoming.get())
            if chunk is None:
                self._ended = True
            else:
                self._pending = memoryview(chunk)
        size = min(len(buffer), len(self._pending))
        buffer[:size] = self._pending[:size]
        self._pending = self._pending[size:]
        return size


class _Writer(io.RawIOBase):
    def __init__(self, bridge: _Bridge) -> None:
        self._bridge = bridge

    def writable(self) -> bool:
        return True

    def write(self, data: Any) -> int:
        self._bridge.wait(self._bridge.outgoing.put(bytes(data)))
        return len(data)


def _zip_time(mtime: float) -> tuple[int, int, int, int, int, int]:
    moment = time.localtime(max(mtime, 0))
    stamp = (moment.tm_year, moment.tm_mon, moment.tm_mday, moment.tm_hour, moment.tm_min, moment.tm_sec)
    return max(stamp, _EARLIEST_ZIP_TIME)


def _copy(source: IO[bytes], targets: list[IO[bytes]], size: int) -> None:
    remaining = size
    while remaining:
        chunk = source.read(min(_COPY_BYTES, remaining))
        if not chunk:
            raise EOFError("The tarball ended inside a file")
        for target in targets:
            target.write(chunk)
        remaining -= len(chunk)


def _write_file(
    archive: zipfile.ZipFile, name: str, member: tarfile.TarInfo, content: IO[bytes], kept: IO[bytes] | None = None
) -> None:
    info = zipfile.ZipInfo(name, _zip_time(member.mtime))
    info.external_attr = (stat.S_IFREG | stat.S_IMODE(member.mode)) << 16
    info.compress_type = zipfile.ZIP_STORED
    info.file_size = member.size
    with archive.open(info, "w") as stream:
        _copy(content, [stream] if kept is None else [stream, kept], member.size)


def _rewrite(source: IO[bytes], target: IO[bytes], summary: ZipSummary) -> None:
    kept_files: dict[str, tuple[int, tarfile.TarInfo]] = {}
    kept_bytes = 0
    with (
        tempfile.SpooledTemporaryFile(_IN_MEMORY_KEPT_BYTES) as kept,
        zipfile.ZipFile(target, "w", zipfile.ZIP_STORED) as archive,
        tarfile.open(fileobj=source, mode="r|gz") as tar,
    ):
        for member in tar:
            if member.isdir():
                info = zipfile.ZipInfo(f"{member.name.rstrip('/')}/", _zip_time(member.mtime))
                info.external_attr = (stat.S_IFDIR | stat.S_IMODE(member.mode)) << 16 | 0x10
                archive.writestr(info, b"")
                summary.directories += 1
            elif member.isfile():
                extracted = tar.extractfile(member)
                if extracted is None:
                    raise tarfile.ReadError(f"{member.name} has no contents")
                keep = kept_bytes + member.size <= _MAX_KEPT_BYTES
                if keep:
                    kept.seek(0, io.SEEK_END)
                    kept_files[member.name] = (kept.tell(), member)
                    kept_bytes += member.size
                with extracted:
                    _write_file(archive, member.name, member, extracted, kept if keep else None)
                summary.files += 1
            elif member.islnk() and member.linkname in kept_files:
                offset, linked = kept_files[member.linkname]
                kept.seek(offset)
                _write_file(archive, member.name, linked, kept)
                summary.files += 1
            else:
                summary.left_out += 1
    target.flush()


async def tar_gz_to_zip(source: AsyncIterable[bytes], summary: ZipSummary) -> AsyncGenerator[bytes, None]:
    bridge = _Bridge(asyncio.get_running_loop())

    async def feed() -> None:
        try:
            async for chunk in source:
                if chunk:
                    await bridge.incoming.put(chunk)
        except Exception as error:
            await bridge.outgoing.put(error)
        else:
            await bridge.incoming.put(None)

    def work() -> None:
        outcome: BaseException | None = None
        try:
            with io.BufferedReader(_Reader(bridge), _COPY_BYTES) as reader:
                with io.BufferedWriter(_Writer(bridge), _COPY_BYTES) as target:
                    _rewrite(reader, target, summary)
        except _Stopped:
            return
        except BaseException as error:
            outcome = error
        with suppress(_Stopped, RuntimeError):
            bridge.wait(bridge.outgoing.put(outcome))

    feeder = asyncio.create_task(feed())
    worker = threading.Thread(target=work, name="agent-output-zip", daemon=True)
    worker.start()
    try:
        while (item := await bridge.outgoing.get()) is not None:
            if isinstance(item, BaseException):
                raise item
            yield item
    finally:
        bridge.stop.set()
        feeder.cancel()
        await asyncio.gather(feeder, return_exceptions=True)
        while worker.is_alive():
            await asyncio.sleep(_POLL_SECONDS / 10)
