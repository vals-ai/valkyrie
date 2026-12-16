import io
import zipfile
from collections.abc import Generator
from contextlib import contextmanager
from typing import IO

_DIRECTORY_READ_BYTES = 32 * 1024**2


class _ArchiveReader(io.RawIOBase):
    def __init__(self, source: IO[bytes], limit_error: type[Exception]) -> None:
        super().__init__()
        self._source = source
        self._size = source.seek(0, io.SEEK_END)
        self._limit_error = limit_error
        self._remaining: int | None = _DIRECTORY_READ_BYTES

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        return self._source.seek(offset, whence)

    def tell(self) -> int:
        return self._source.tell()

    def read(self, size: int = -1) -> bytes:
        available = max(0, self._size - self.tell())
        length = available if size < 0 else min(size, available)
        if self._remaining is not None:
            if length > self._remaining:
                raise self._limit_error("The ZIP directory exceeds the inspection limit")
            self._remaining -= length
        return self._source.read(length)

    def allow_contents(self) -> None:
        self._remaining = None


@contextmanager
def open_archive(source: IO[bytes], *, limit_error: type[Exception]) -> Generator[zipfile.ZipFile]:
    with _ArchiveReader(source, limit_error) as reader, zipfile.ZipFile(reader) as archive:
        reader.allow_contents()
        yield archive
