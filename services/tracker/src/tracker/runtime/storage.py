from collections.abc import AsyncIterable, AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

STREAM_CHUNK_BYTES = 1024 * 1024


@dataclass(frozen=True)
class StoredObject:
    key: str
    last_modified: datetime | None = None
    size: int = field(kw_only=True)
    etag: str | None = field(default=None, kw_only=True)


@dataclass(frozen=True)
class ObjectStart:
    content: bytes
    size: int
    etag: str | None = None
    not_modified: bool = False


@dataclass(frozen=True)
class StoredObjectCopy:
    deletion_token: str | None


@dataclass(frozen=True)
class UploadForm:
    url: str
    fields: dict[str, str]
    expires_in: int


class ObjectStore(Protocol):
    async def put_bytes(self, key: str, content: bytes) -> None:
        raise NotImplementedError  # pragma: no cover

    async def put_stream(
        self,
        key: str,
        chunks: AsyncIterable[bytes],
        *,
        should_continue: Callable[[], bool] | None = None,
        overwrite: bool = True,
    ) -> int:
        raise NotImplementedError  # pragma: no cover

    async def get_bytes(self, key: str) -> bytes:
        raise NotImplementedError  # pragma: no cover

    async def get_range(self, key: str, start: int, length: int) -> bytes:
        raise NotImplementedError  # pragma: no cover

    async def get_start(self, key: str, length: int, *, if_none_match: str | None = None) -> ObjectStart:
        raise NotImplementedError  # pragma: no cover

    async def get_starts(self, keys: list[str], length: int) -> dict[str, ObjectStart]:
        raise NotImplementedError  # pragma: no cover

    def get_stream(self, key: str) -> AsyncIterator[bytes]:
        raise NotImplementedError  # pragma: no cover

    def get_many(self, keys: AsyncIterable[str]) -> AsyncIterator[tuple[str, bytes]]:
        raise NotImplementedError  # pragma: no cover

    async def delete(self, key: str, *, deletion_token: str | None = None) -> None:
        raise NotImplementedError  # pragma: no cover

    async def copy(self, source_key: str, destination_key: str) -> StoredObjectCopy:
        raise NotImplementedError  # pragma: no cover

    async def exists(self, key: str) -> bool:
        raise NotImplementedError  # pragma: no cover

    def list_objects(self, prefix: str) -> AsyncIterator[StoredObject]:
        raise NotImplementedError  # pragma: no cover

    async def stat(self, key: str) -> StoredObject:
        raise NotImplementedError  # pragma: no cover

    async def list_objects_page(
        self, prefix: str, *, cursor: str | None, limit: int
    ) -> tuple[list[StoredObject], str | None]:
        raise NotImplementedError  # pragma: no cover

    async def temporary_download_url(self, key: str, *, expires_in: int, filename: str | None = None) -> str | None:
        raise NotImplementedError  # pragma: no cover

    async def temporary_upload_form(self, key: str, *, size: int, sha256: str, expires_in: int) -> UploadForm | None:
        raise NotImplementedError  # pragma: no cover


class ArtifactLocations(Protocol):
    def object_location(self, key: str) -> str:
        raise NotImplementedError  # pragma: no cover

    def prefix_location(self, prefix: str) -> str:
        raise NotImplementedError  # pragma: no cover
