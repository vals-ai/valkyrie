"""Bounded extraction of run output archives into a new directory."""

import stat
import tarfile
import tempfile
import zipfile
from collections.abc import Callable
from pathlib import Path, PurePosixPath
from typing import IO, BinaryIO

_COLLISION_ERRORS = (FileExistsError, NotADirectoryError)
_NESTED_ARCHIVES = ("agent_output.tar.gz", "agent_output.zip")
_ZIP_ENCRYPTED_FLAG = 0x1


def extract_output_archive(stream: BinaryIO, output_dir: Path, *, max_expanded_bytes: int, max_entries: int) -> Path:
    """Extract regular files and directories, including one layer of task output archives.

    A task output archive is ``agent_output.tar.gz`` or ``agent_output.zip`` and unpacks into ``agent_output/``.
    New runs hold both archives and older runs only the tarball. When both are present only the zip is unpacked
    and the tarball is kept as a file. Zip links, special files and encrypted members are refused like unsafe tar members.
    """
    if output_dir.exists() or output_dir.is_symlink():
        raise FileExistsError(f"Output directory already exists: {output_dir}")
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    expanded = 0
    entries = 0

    def place(
        destination: Path,
        seen: set[str],
        name: str,
        *,
        size: int,
        is_dir: bool,
        is_file: bool,
        mode: int,
        open_content: Callable[[], IO[bytes] | None],
    ) -> None:
        nonlocal expanded, entries
        entries += 1
        expanded += size
        if entries > max_entries or expanded > max_expanded_bytes:
            raise ValueError("Run outputs exceed extraction limits")
        path = PurePosixPath(name)
        if path == PurePosixPath(".") and is_dir:
            return
        if (
            path.is_absolute()
            or ".." in path.parts
            or "\\" in name
            or ":" in name
            or not (is_file or is_dir)
            or str(path).casefold() in seen
        ):
            raise ValueError(f"Unsafe output archive member: {name!r}")
        seen.add(str(path).casefold())
        target = destination / path
        try:
            if is_dir:
                target.mkdir(parents=True, exist_ok=True)
                return
            target.parent.mkdir(parents=True, exist_ok=True)
            content = open_content()
            if content is None:
                raise ValueError("Output archive member has no content")
            with content, target.open("xb") as output:
                while chunk := content.read(1024 * 1024):
                    output.write(chunk)
        except _COLLISION_ERRORS as error:
            raise ValueError(f"Output archive member collides with another path: {name!r}") from error
        target.chmod(mode & 0o777 | 0o600)

    def extract(source: BinaryIO, destination: Path) -> None:
        seen: set[str] = set()
        with tarfile.open(fileobj=source, mode="r|*") as archive:
            for member in archive:
                place(
                    destination,
                    seen,
                    member.name,
                    size=member.size,
                    is_dir=member.isdir(),
                    is_file=member.isfile(),
                    mode=member.mode,
                    open_content=lambda member=member: archive.extractfile(member),
                )

    def extract_zip(source: BinaryIO, destination: Path) -> None:
        seen: set[str] = set()
        with zipfile.ZipFile(source) as archive:
            for member in archive.infolist():
                kind = stat.S_IFMT(member.external_attr >> 16)
                is_dir = member.is_dir()
                place(
                    destination,
                    seen,
                    member.filename.rstrip("/") if is_dir else member.filename,
                    size=member.file_size,
                    is_dir=is_dir,
                    is_file=not is_dir and kind in (0, stat.S_IFREG) and not member.flag_bits & _ZIP_ENCRYPTED_FLAG,
                    mode=(member.external_attr >> 16) or 0o600,
                    open_content=lambda member=member: archive.open(member),
                )

    with tempfile.TemporaryDirectory(dir=output_dir.parent) as temporary:
        staging = Path(temporary) / "outputs"
        staging.mkdir()
        extract(stream, staging)
        nested_archives = sorted(path for name in _NESTED_ARCHIVES for path in staging.rglob(name))
        for nested in nested_archives:
            if nested.name.endswith(".tar.gz") and nested.with_name("agent_output.zip").exists():
                continue
            destination = nested.parent / nested.name.split(".", 1)[0]
            if not nested.is_file():
                raise ValueError(f"Output archive member collides with another path: {nested.name!r}")
            try:
                destination.mkdir(exist_ok=True)
            except FileExistsError as error:
                raise ValueError(f"Output archive member collides with another path: {destination.name!r}") from error
            with nested.open("rb") as source:
                (extract_zip if nested.name.endswith(".zip") else extract)(source, destination)
            nested.unlink()
        if output_dir.exists() or output_dir.is_symlink():
            raise FileExistsError(f"Output directory already exists: {output_dir}")
        staging.rename(output_dir)
    return output_dir
