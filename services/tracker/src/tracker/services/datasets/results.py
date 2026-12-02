import json
import math
from collections.abc import AsyncGenerator, Callable
from contextlib import aclosing
from typing import Protocol, cast

MAX_RESULT_BYTES = 512 * 1024
MAX_RESULT_VALUES = 10_000
MAX_RESULT_DEPTH = 32


class ResultFileError(ValueError):
    pass


class ResultSandbox(Protocol):
    def stream_download(self, remote_path: str) -> AsyncGenerator[bytes, None]: ...


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ResultFileError("The verifier result contains a duplicate field name")
        result[key] = value
    return result


def parse_result(content: bytes, redact: Callable[[str], str]) -> dict[str, object]:
    if len(content) > MAX_RESULT_BYTES:
        raise ResultFileError(f"The verifier result is larger than {MAX_RESULT_BYTES} bytes")
    try:
        loaded: object = json.loads(content.decode("utf-8"), object_pairs_hook=_object)
    except (ValueError, RecursionError):
        raise ResultFileError(
            "The verifier result must be a valid UTF-8 JSON object with distinct field names"
        ) from None
    if not isinstance(loaded, dict):
        raise ResultFileError("The verifier result must be a JSON object")
    remaining = MAX_RESULT_VALUES

    def clean(value: object, depth: int) -> object:
        nonlocal remaining
        remaining -= 1
        if remaining < 0 or depth > MAX_RESULT_DEPTH:
            raise ResultFileError("The verifier result exceeds the value-count or nesting limit")
        if isinstance(value, dict):
            result: dict[str, object] = {}
            for key, item in cast(dict[str, object], value).items():
                if redact(key) != key:
                    raise ResultFileError("The verifier result contains a secret in a field name")
                key.encode("utf-8")
                result[key] = clean(item, depth + 1)
            return result
        if isinstance(value, list):
            return [clean(item, depth + 1) for item in cast(list[object], value)]
        if isinstance(value, str):
            redacted = redact(value)
            redacted.encode("utf-8")
            return redacted
        if isinstance(value, float) and not math.isfinite(value):
            raise ResultFileError("The verifier result contains a nonfinite number")
        return value

    try:
        result = cast(dict[str, object], clean(cast(dict[str, object], loaded), 0))
    except UnicodeEncodeError:
        raise ResultFileError("The verifier result contains invalid Unicode") from None
    if len(json.dumps(result, allow_nan=False).encode()) > MAX_RESULT_BYTES:
        raise ResultFileError(f"The saved verifier result is larger than {MAX_RESULT_BYTES} bytes")
    return result


async def read_result(sandbox: ResultSandbox, path: str, redact: Callable[[str], str]) -> dict[str, object]:
    content = bytearray()
    async with aclosing(sandbox.stream_download(path)) as stream:
        async for chunk in stream:
            if len(content) + len(chunk) > MAX_RESULT_BYTES:
                raise ResultFileError(f"The verifier result is larger than {MAX_RESULT_BYTES} bytes")
            content.extend(chunk)
    return parse_result(bytes(content), redact)
