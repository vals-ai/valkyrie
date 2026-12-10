import asyncio
import os
import tempfile
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Callable
from contextlib import ExitStack, asynccontextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import BinaryIO, ParamSpec, TypeVar

from tracker.exceptions import ExecutionAuthorityRevoked
from tracker.runtime.lifecycle import finish_cleanup
from tracker.runtime.storage import STREAM_CHUNK_BYTES, ObjectStart, StoredObject, StoredObjectCopy

P = ParamSpec("P")
T = TypeVar("T")


def local_path(root: Path, key: str, *, prefix: bool = False) -> Path:
    parts = PurePosixPath(key).parts
    if (not key and not prefix) or key.startswith("/") or ".." in parts or "\x00" in key:
        raise ValueError("Local artifact keys must be relative paths without traversal")
    root = root.resolve()
    path = (root / key).resolve()
    if not path.is_relative_to(root) or (path == root and not prefix):
        raise ValueError("Local artifact path escapes its storage directory")
    return path


async def _io(operation: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
    return await finish_cleanup(asyncio.create_task(asyncio.to_thread(operation, *args, **kwargs)))


def _etag(stat: os.stat_result) -> str:
    return f'"{stat.st_mtime_ns:x}-{stat.st_size:x}"'


class FilesystemObjectStore:
    def __init__(self, root: Path, staging: Path) -> None:
        if not root.is_absolute():
            raise ValueError("Local artifact root must be absolute")
        self.root = root.resolve()
        self.staging = staging.resolve()
        if self.staging.is_relative_to(self.root):
            raise ValueError("Local staging directory must sit outside the artifact root")

    @asynccontextmanager
    async def _staging_file(self) -> AsyncGenerator[tuple[BinaryIO, Path]]:
        stack = ExitStack()

        def create() -> tuple[BinaryIO, Path]:
            self.staging.mkdir(parents=True, exist_ok=True)
            directory = stack.enter_context(tempfile.TemporaryDirectory(dir=self.staging))
            temporary = Path(directory) / "upload"
            return stack.enter_context(temporary.open("wb")), temporary

        try:
            yield await _io(create)
        finally:
            await _io(stack.close)

    def _publish(
        self,
        stream: BinaryIO,
        temporary: Path,
        key: str,
        should_continue: Callable[[], bool] | None,
        overwrite: bool,
    ) -> None:
        stream.close()
        if should_continue is not None and not should_continue():
            raise ExecutionAuthorityRevoked("Local stream upload authority was revoked")
        destination = local_path(self.root, key)
        destination.parent.mkdir(parents=True, exist_ok=True)
        if overwrite:
            temporary.replace(destination)
        else:
            os.link(temporary, destination)

    async def put_bytes(self, key: str, content: bytes) -> None:
        async def chunks() -> AsyncIterator[bytes]:
            yield content

        await self.put_stream(key, chunks())

    async def put_stream(
        self,
        key: str,
        chunks: AsyncIterable[bytes],
        *,
        should_continue: Callable[[], bool] | None = None,
        overwrite: bool = True,
    ) -> int:
        await asyncio.to_thread(local_path, self.root, key)
        async with self._staging_file() as (stream, temporary):
            size = 0
            async for chunk in chunks:
                await _io(stream.write, chunk)
                size += len(chunk)
            await _io(self._publish, stream, temporary, key, should_continue, overwrite)
            return size

    async def get_bytes(self, key: str) -> bytes:
        return await asyncio.to_thread(lambda: local_path(self.root, key).read_bytes())

    async def get_range(self, key: str, start: int, length: int) -> bytes:
        if start < 0 or length < 0:
            raise ValueError("Object ranges must be nonnegative")

        def read() -> bytes:
            with local_path(self.root, key).open("rb") as stream:
                stream.seek(start)

                return stream.read(length)

        return await asyncio.to_thread(read)

    def _start(self, key: str, length: int, if_none_match: str | None) -> ObjectStart:
        if length < 1:
            raise ValueError("An object start must cover at least one byte")
        try:
            stream = local_path(self.root, key).open("rb")
        except (IsADirectoryError, NotADirectoryError) as error:
            raise FileNotFoundError(key) from error
        with stream:
            stat = os.fstat(stream.fileno())
            etag = _etag(stat)
            if if_none_match == etag:
                return ObjectStart(b"", stat.st_size, etag, not_modified=True)
            return ObjectStart(stream.read(length), stat.st_size, etag)

    async def get_start(self, key: str, length: int, *, if_none_match: str | None = None) -> ObjectStart:
        return await asyncio.to_thread(self._start, key, length, if_none_match)

    async def get_starts(self, keys: list[str], length: int) -> dict[str, ObjectStart]:
        def read() -> dict[str, ObjectStart]:
            starts: dict[str, ObjectStart] = {}
            for key in keys:
                with suppress(FileNotFoundError):
                    starts[key] = self._start(key, length, None)
            return starts

        return await asyncio.to_thread(read)

    async def get_stream(self, key: str) -> AsyncIterator[bytes]:
        stream = await asyncio.to_thread(local_path(self.root, key).open, "rb")
        try:
            while chunk := await asyncio.to_thread(stream.read, STREAM_CHUNK_BYTES):
                yield chunk
        finally:
            await asyncio.to_thread(stream.close)

    async def get_many(self, keys: AsyncIterable[str]) -> AsyncIterator[tuple[str, bytes]]:
        async for key in keys:
            try:
                content = await self.get_bytes(key)
            except FileNotFoundError:
                continue
            yield key, content

    async def delete(self, key: str, *, deletion_token: str | None = None) -> None:
        await _io(lambda: local_path(self.root, key).unlink(missing_ok=True))

    async def copy(self, source_key: str, destination_key: str) -> StoredObjectCopy:
        await self.put_bytes(destination_key, await self.get_bytes(source_key))
        return StoredObjectCopy(deletion_token=None)

    async def exists(self, key: str) -> bool:
        return await asyncio.to_thread(lambda: local_path(self.root, key).is_file())

    def _stat(self, key: str) -> StoredObject:
        path = local_path(self.root, key)
        if not path.is_file():
            raise FileNotFoundError(key)
        stat = path.stat()
        return StoredObject(key, datetime.fromtimestamp(stat.st_mtime, UTC), size=stat.st_size, etag=_etag(stat))

    async def list_objects(self, prefix: str) -> AsyncIterator[StoredObject]:
        def list_files() -> list[StoredObject]:
            local_path(self.root, prefix, prefix=True)
            objects: list[StoredObject] = []
            for path in (self.root / prefix.rpartition("/")[0]).rglob("*"):
                key = path.relative_to(self.root).as_posix()
                if key.startswith(prefix):
                    with suppress(FileNotFoundError):
                        objects.append(self._stat(key))
            return sorted(objects, key=lambda stored: stored.key)

        for stored in await asyncio.to_thread(list_files):
            yield stored

    async def stat(self, key: str) -> StoredObject:
        return await asyncio.to_thread(self._stat, key)

    async def list_objects_page(
        self, prefix: str, *, cursor: str | None, limit: int
    ) -> tuple[list[StoredObject], str | None]:
        if cursor is not None and not cursor.startswith(prefix):
            raise ValueError("Artifact cursor does not match the requested prefix")
        entries: list[StoredObject] = []
        async for stored in self.list_objects(prefix):
            if cursor is not None and stored.key <= cursor:
                continue
            if len(entries) == limit:
                return entries, entries[-1].key
            entries.append(stored)
        return entries, None

    async def temporary_download_url(self, key: str, *, expires_in: int, filename: str | None = None) -> None:
        return None

    async def temporary_upload_form(self, key: str, *, size: int, sha256: str, expires_in: int) -> None:
        return None

    def object_location(self, key: str) -> str:
        return str(local_path(self.root, key))

    def prefix_location(self, prefix: str) -> str:
        return str(local_path(self.root, prefix, prefix=True))
