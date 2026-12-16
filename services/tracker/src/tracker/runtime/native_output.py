import binascii
from contextlib import aclosing
from dataclasses import dataclass
from pathlib import PurePosixPath
from shlex import quote

from benchmark_service import Sandbox, SandboxError

MAX_NATIVE_FILE_BYTES = 25 * 1024 * 1024
MAX_NATIVE_LIST_BYTES = 1024 * 1024
MAX_NATIVE_FILES = 10_000


class NativeListingTooLarge(SandboxError):
    pass


@dataclass(frozen=True)
class NativeFile:
    remote_path: str
    size_bytes: int


async def read_native_file(sandbox: Sandbox, file: NativeFile) -> bytes | None:
    if file.size_bytes > MAX_NATIVE_FILE_BYTES:
        return None

    content = await _transfer(sandbox, f'{_set_target(file.remote_path)} base64 < "$target"', MAX_NATIVE_FILE_BYTES, 60)
    if content is not None and len(content) < file.size_bytes:
        raise SandboxError("Incomplete native output download")
    return content


def _set_target(path: str) -> str:
    encoded = binascii.b2a_base64(path.encode() + b".", newline=False).decode("ascii")
    return f"target=$(printf %s {encoded} | base64 -d) || exit 1; target=${{target%.}};"


async def _transfer(sandbox: Sandbox, script: str, limit: int, timeout: int) -> bytes | None:
    wire_limit = 2 * limit + 1024
    command = (
        f"{{ printf '\\n:%s:\\n' begin; {script} && printf '\\n:%s:\\n' end; }} 2>/dev/null | head -c {wire_limit + 1}"
    )
    encoded = bytearray()
    received = 0
    async with aclosing(sandbox.command(command, timeout=timeout)) as stream:
        async for chunk in stream:
            wire = chunk.encode()
            received += len(wire)
            if received > wire_limit:
                return None
            encoded.extend(wire.translate(None, b"\r\n"))
    start = encoded.rfind(b":begin:")
    end = encoded.find(b":end:", start)
    if start < 0 or end < 0:
        raise SandboxError("Incomplete native output download")
    payload = memoryview(encoded)[start + len(b":begin:") : end]
    if len(payload) > 4 * ((limit + 2) // 3):
        return None
    try:
        content = binascii.a2b_base64(payload, strict_mode=True)
    except binascii.Error:
        raise SandboxError("Invalid native output encoding") from None
    return content if len(content) <= limit else None


def valid_native_path(path: str) -> bool:
    return (
        bool(path)
        and "\\" not in path
        and "\0" not in path
        and all(part not in ("", ".", "..") for part in path.split("/"))
    )


async def discover_native_files(sandbox: Sandbox, output_path: str) -> dict[str, NativeFile] | None:
    target = str(PurePosixPath(output_path))
    if not target.startswith("/"):
        target = f"./{target}"
    metadata = (
        "for path do "
        'metadata=$(LC_ALL=C ls -dn "$path" 2>/dev/null) || { '
        '  if [ ! -e "$path" ] && [ ! -L "$path" ] && [ -x "${path%/*}/" ]; then continue; fi; '
        "  exit 1; "
        "}; "
        "size=$(printf '%s\\n' \"$metadata\" | awk 'NR == 1 {print $5}') || exit 1; "
        'printf "%s\\0%s\\0" "$path" "$size"; '
        "done"
    )
    command = (
        f"{_set_target(target)} "
        'if [ -L "$target" ]; then exit 0; '
        'elif [ -f "$target" ]; then printf "f\\0"; '
        'elif [ -d "$target" ]; then printf "d\\0"; '
        "else exit 0; fi; "
        f'find "$target" -type f -exec sh -c {quote(metadata)} sh {{}} +'
    )
    data = await _transfer(sandbox, f"( ( {command} ) && printf . ) | base64", MAX_NATIVE_LIST_BYTES, 30)
    if data is None:
        raise NativeListingTooLarge
    if data == b".":
        return None
    if not data.endswith(b"\0.") or not data.startswith((b"f\0", b"d\0")):
        raise SandboxError("Native output discovery failed")
    if data.count(b"\0") > 2 * MAX_NATIVE_FILES + 1:
        raise NativeListingTooLarge

    files: dict[str, NativeFile] = {}
    try:
        kind, *fields = data[:-2].decode().split("\0")
        for remote_path, size in zip(fields[::2], fields[1::2], strict=True):
            relative = (
                PurePosixPath(remote_path).name
                if kind == "f"
                else str(PurePosixPath(remote_path).relative_to(PurePosixPath(target)))
            )
            files[relative] = NativeFile(remote_path=remote_path, size_bytes=int(size))
    except ValueError:
        raise SandboxError("Invalid native file listing") from None

    return files
