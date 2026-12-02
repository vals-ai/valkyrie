"""Rules for the files a grader writes to `/logs/verifier`, shared by Harbor datasets and the Valkyrie Tracker.

`details.json` must be a UTF-8 JSON object with distinct field names, finite numbers, and no more than
`MAX_RESULT_BYTES` bytes, `MAX_RESULT_VALUES` values, and `MAX_RESULT_DEPTH` levels of nesting. These are
the limits the Tracker reads it with. `reward.json` must be a non-empty JSON object of finite numbers.
"""

import json
import math
from typing import cast

RESULT_FILE = "details.json"
REWARD_FILE = "reward.json"
MAX_RESULT_BYTES = 512 * 1024
MAX_RESULT_VALUES = 10_000
MAX_RESULT_DEPTH = 32


class _DuplicateField(ValueError):
    pass


def finite_number(value: object) -> bool:
    """Whether `value` is an int or float that is finite and not a bool."""
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def result_problems(content: bytes) -> list[str]:
    """Every way the bytes of a `details.json` break the rules above, or an empty list."""
    if len(content) > MAX_RESULT_BYTES:
        return [f"larger than {MAX_RESULT_BYTES} bytes, the Tracker's limit"]
    try:
        loaded: object = json.loads(content.decode("utf-8"), object_pairs_hook=_object)
    except _DuplicateField:
        return ["contains a duplicate field name"]
    except (ValueError, RecursionError):
        return ["must be valid UTF-8 JSON"]
    if not isinstance(loaded, dict):
        return ["must be a JSON object"]
    try:
        _walk(cast(dict[str, object], loaded))
    except ValueError as error:
        return [str(error)]
    return []


def reward_problems(rewards: object) -> list[str]:
    """Every way a `reward.json` value breaks the rules above, or an empty list."""
    if not isinstance(rewards, dict):
        return ["must be a JSON object of rewards"]
    if not rewards:
        return ["must hold at least one reward"]
    values = cast(dict[str, object], rewards)
    bad = sorted(key for key, value in values.items() if not finite_number(value))
    return [f"rewards {bad} are not a finite number"] if bad else []


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _DuplicateField(key)
        result[key] = value
    return result


def _walk(root: object) -> None:
    remaining = MAX_RESULT_VALUES
    stack: list[tuple[object, int]] = [(root, 0)]
    while stack:
        value, depth = stack.pop()
        remaining -= 1
        if remaining < 0 or depth > MAX_RESULT_DEPTH:
            raise ValueError("exceeds the Tracker's value-count or nesting limit")
        if isinstance(value, dict):
            for key, item in cast(dict[str, object], value).items():
                _check_text(key)
                stack.append((item, depth + 1))
        elif isinstance(value, list):
            stack.extend((item, depth + 1) for item in cast(list[object], value))
        elif isinstance(value, str):
            _check_text(value)
        elif isinstance(value, float) and not math.isfinite(value):
            raise ValueError("contains a nonfinite number")


def _check_text(text: str) -> None:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("contains invalid Unicode") from None
