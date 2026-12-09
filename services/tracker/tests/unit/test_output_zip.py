import asyncio
import io
import os
import stat
import tarfile
import threading
import time
import zipfile
from collections.abc import AsyncIterator

import pytest

from tracker import output_zip
from tracker.output_zip import ZipSummary, tar_gz_to_zip


def _tar_gz(build: "list[tuple[tarfile.TarInfo, bytes | None]]") -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for info, content in build:
            tar.addfile(info, io.BytesIO(content) if content is not None else None)
    return buffer.getvalue()


def _file(name: str, content: bytes, mode: int = 0o644) -> "tuple[tarfile.TarInfo, bytes]":
    info = tarfile.TarInfo(name)
    info.size = len(content)
    info.mode = mode
    info.mtime = 1_700_000_000
    return info, content


def _entry(name: str, kind: bytes, linkname: str = "") -> "tuple[tarfile.TarInfo, None]":
    info = tarfile.TarInfo(name)
    info.type = kind
    info.linkname = linkname
    return info, None


async def _chunks(data: bytes, size: int) -> AsyncIterator[bytes]:
    for start in range(0, len(data), size):
        yield data[start : start + size]
        await asyncio.sleep(0)


async def _rewrite(data: bytes, size: int = 7) -> tuple[bytes, ZipSummary]:
    summary = ZipSummary()
    zipped = b"".join([chunk async for chunk in tar_gz_to_zip(_chunks(data, size), summary)])
    return zipped, summary


def _zip_threads() -> list[threading.Thread]:
    return [thread for thread in threading.enumerate() if thread.name == "agent-output-zip"]


@pytest.mark.description("Rewriting the agent's tar.gz output as a zip while it streams.")
class TestTarGzToZip:
    @pytest.mark.description(
        "Files and directories carry over uncompressed with their contents, modes and times, and symbolic links and special files are left out."
    )
    async def test_carries_files_and_directories(self) -> None:
        directory = _entry("logs", tarfile.DIRTYPE)
        directory[0].mode = 0o700
        tarball = _tar_gz(
            [
                directory,
                _file("logs/agent.log", b"done\n"),
                _file("logs/run.sh", b"#!/bin/sh\n", mode=0o755),
                _file("logs/empty.txt", b""),
                _entry("logs/latest", tarfile.SYMTYPE, "agent.log"),
                _entry("logs/fifo", tarfile.FIFOTYPE),
            ]
        )

        zipped, summary = await _rewrite(tarball)

        assert summary == ZipSummary(files=3, directories=1, left_out=2)
        with zipfile.ZipFile(io.BytesIO(zipped)) as archive:
            assert archive.namelist() == ["logs/", "logs/agent.log", "logs/run.sh", "logs/empty.txt"]
            assert archive.testzip() is None
            assert {info.compress_type for info in archive.infolist()} == {zipfile.ZIP_STORED}
            assert stat.S_IMODE(archive.getinfo("logs/").external_attr >> 16) == 0o700
            assert archive.read("logs/agent.log") == b"done\n"
            assert archive.read("logs/empty.txt") == b""
            assert archive.getinfo("logs/").is_dir()
            run = archive.getinfo("logs/run.sh")
            assert stat.S_ISREG(run.external_attr >> 16)
            assert stat.S_IMODE(run.external_attr >> 16) == 0o755
            assert run.date_time == time.localtime(1_700_000_000)[:6]

    @pytest.mark.description(
        "Every path of a hard-linked file becomes a regular file with the target's contents, in the same pass."
    )
    async def test_hard_links_become_regular_files(self) -> None:
        target = _file("logs/a.txt", b"shared contents", mode=0o640)
        tarball = _tar_gz(
            [
                target,
                _file("logs/other.txt", b"other"),
                _entry("logs/b.txt", tarfile.LNKTYPE, "logs/a.txt"),
                _entry("logs/c.txt", tarfile.LNKTYPE, "logs/a.txt"),
                _entry("logs/d.txt", tarfile.LNKTYPE, "logs/other.txt"),
                _entry("logs/gone.txt", tarfile.LNKTYPE, "logs/missing.txt"),
            ]
        )

        zipped, summary = await _rewrite(tarball)

        assert summary == ZipSummary(files=5, directories=0, left_out=1)
        with zipfile.ZipFile(io.BytesIO(zipped)) as archive:
            assert archive.testzip() is None
            assert sorted(archive.namelist()) == [
                "logs/a.txt",
                "logs/b.txt",
                "logs/c.txt",
                "logs/d.txt",
                "logs/other.txt",
            ]
            for name in ("logs/a.txt", "logs/b.txt", "logs/c.txt"):
                assert archive.read(name) == b"shared contents"
                assert stat.S_IMODE(archive.getinfo(name).external_attr >> 16) == 0o640
            assert archive.read("logs/d.txt") == b"other"

    @pytest.mark.description("Hundreds of hard links to one file all get its contents.")
    async def test_many_hard_links(self) -> None:
        tarball = _tar_gz(
            [
                _file("cache/blob", b"blob"),
                *[_entry(f"cache/link-{index}", tarfile.LNKTYPE, "cache/blob") for index in range(300)],
            ]
        )

        zipped, summary = await _rewrite(tarball, 64 * 1024)

        assert summary == ZipSummary(files=301, directories=0, left_out=0)
        with zipfile.ZipFile(io.BytesIO(zipped)) as archive:
            assert {archive.read(name) for name in archive.namelist()} == {b"blob"}

    @pytest.mark.description(
        "Links to files read after the kept copy is full are counted as left out. Earlier files still get theirs."
    )
    async def test_hard_links_past_the_kept_limit_are_left_out(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(output_zip, "_MAX_KEPT_BYTES", 4)
        tarball = _tar_gz(
            [
                _file("logs/small", b"tiny"),
                _file("logs/big.bin", b"too large"),
                _entry("logs/one", tarfile.LNKTYPE, "logs/small"),
                _entry("logs/two", tarfile.LNKTYPE, "logs/big.bin"),
            ]
        )

        zipped, summary = await _rewrite(tarball)

        assert summary == ZipSummary(files=3, directories=0, left_out=1)
        with zipfile.ZipFile(io.BytesIO(zipped)) as archive:
            assert sorted(archive.namelist()) == ["logs/big.bin", "logs/one", "logs/small"]
            assert archive.read("logs/one") == b"tiny"

    @pytest.mark.description("A file larger than the copy buffer streams through intact, whatever the chunk sizes.")
    @pytest.mark.parametrize("chunk_size", [1024, 64 * 1024, 8 * 1024 * 1024])
    async def test_streams_large_files(self, chunk_size: int) -> None:
        content = os.urandom(3 * 1024 * 1024 + 17)
        tarball = _tar_gz([_file("logs/big.bin", content)])

        zipped, _ = await _rewrite(tarball, chunk_size)

        with zipfile.ZipFile(io.BytesIO(zipped)) as archive:
            assert archive.read("logs/big.bin") == content

    @pytest.mark.description("Input that isn't a tar.gz raises, and the worker thread stops.")
    async def test_raises_on_bad_input(self) -> None:
        with pytest.raises(tarfile.ReadError):
            await _rewrite(b"not a tarball at all")

        assert _zip_threads() == []

    @pytest.mark.description("A source stream that fails midway raises its error, and the worker thread stops.")
    async def test_raises_source_failure(self) -> None:
        tarball = _tar_gz([_file("logs/big.bin", os.urandom(256 * 1024))])

        async def failing() -> AsyncIterator[bytes]:
            yield tarball[:1024]
            raise ConnectionError("download interrupted")

        with pytest.raises(ConnectionError, match="download interrupted"):
            async for _chunk in tar_gz_to_zip(failing(), ZipSummary()):
                pass

        assert _zip_threads() == []

    @pytest.mark.description("A truncated tar.gz raises instead of producing a partial zip.")
    async def test_raises_on_truncated_input(self) -> None:
        tarball = _tar_gz([_file("logs/big.bin", os.urandom(256 * 1024))])

        with pytest.raises((tarfile.ReadError, EOFError, zipfile.BadZipFile, OSError)):
            await _rewrite(tarball[: len(tarball) // 2], 4096)

        assert _zip_threads() == []

    @pytest.mark.description("A consumer that stops reading early closes the stream, and the worker thread stops.")
    async def test_consumer_stopping_early_stops_the_worker(self) -> None:
        tarball = _tar_gz([_file(f"logs/{index}.bin", os.urandom(512 * 1024)) for index in range(8)])
        stream = tar_gz_to_zip(_chunks(tarball, 64 * 1024), ZipSummary())

        await anext(stream)
        await stream.aclose()

        assert _zip_threads() == []
