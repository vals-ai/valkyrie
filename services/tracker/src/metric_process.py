import ctypes
import errno
import functools
import json
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import TypedDict, cast

CONTRACT = 1
TASK_RESULTS_CONTRACT = 2
FINAL_SCORE_CONTRACT = 3
REWARDS_INPUT = "rewards-v1"
TASK_RESULTS_INPUT = "task-results-v1"
METRICS_OUTPUT = "metrics-v1"
FINAL_SCORE_OUTPUT = "final-score-v1"
MAX_TASK_RESULTS = 10_000
MAX_TASK_RESULT_BYTES = 256 * 1024
SCRIPT_BLOCK = re.compile(r"(?m)^# /// (?P<type>[a-zA-Z0-9-]+)$\s(?P<content>(^#(| .*)$\s)+)^# ///$")
MAX_SCRIPT_BYTES = 256 * 1024
MAX_REWARDS_BYTES = 5 * 1024 * 1024
MAX_OUTPUT_BYTES = 64 * 1024
MAX_FINAL_SCORE_BYTES = 5 * 1024 * 1024
MAX_METADATA_DEPTH = 32
STDERR_TAIL_BYTES = 64 * 1024
SCRIPT_TIMEOUT_SECONDS = 300
WHEEL_DIRECTORY = Path("/opt/wheels")
PR_SET_DUMPABLE = 4


class MetricError(Exception):
    pass


class FinalScore(TypedDict):
    score: float | None
    metadata: dict[str, object]


def script_env(work: Path) -> dict[str, str]:
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(work),
        "TMPDIR": str(work),
        "LANG": "C.UTF-8",
        "UV_CACHE_DIR": "/tmp/uv-cache",
        "UV_PYTHON_DOWNLOADS": "never",
        "UV_NO_PROGRESS": "1",
        "UV_EXCLUDE_NEWER": "7 days",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    if WHEEL_DIRECTORY.is_dir():
        env["UV_FIND_LINKS"] = str(WHEEL_DIRECTORY)
        env["UV_OFFLINE"] = "1"
    elif os.environ.get("UV_OFFLINE") == "1":
        env["UV_OFFLINE"] = "1"
    return env


def _disable_process_dumpable() -> None:
    if sys.platform != "linux":
        return
    prctl = ctypes.CDLL("libc.so.6", use_errno=True).prctl
    prctl.argtypes = [ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong]
    prctl.restype = ctypes.c_int
    if prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) != 0:
        error = ctypes.get_errno()
        if error in (errno.EPERM, errno.ENOSYS):
            return
        raise MetricError(f"Could not disable process dumpability before running metric.py: {os.strerror(error)}")


def tail(path: Path, limit: int) -> str:
    size = path.stat().st_size
    with path.open("rb") as stream:
        stream.seek(max(0, size - limit))
        return stream.read().decode(errors="replace")


def kill_group(process: subprocess.Popen[bytes]) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def read_metrics(path: Path) -> dict[str, float]:
    if not path.is_file():
        raise MetricError("The script wrote no output file")
    if path.stat().st_size > MAX_OUTPUT_BYTES:
        raise MetricError(f"The output is larger than {MAX_OUTPUT_BYTES} bytes")
    try:
        loaded = cast(object, json.loads(path.read_text()))
    except ValueError as error:
        raise MetricError(f"The output is not JSON: {error}") from error
    if not isinstance(loaded, dict) or not loaded:
        raise MetricError("The output must be a non-empty JSON object")
    metrics: dict[str, float] = {}
    for key, value in cast(dict[object, object], loaded).items():
        if (
            not isinstance(key, str)
            or isinstance(value, bool)
            or not isinstance(value, int | float)
            or not math.isfinite(value)
        ):
            raise MetricError(f"The value for {key!r} is not a finite number")
        metrics[key] = float(value)
    return metrics


def _script_settings(script: str) -> dict[str, object]:
    lines = script.replace("\r\n", "\n").replace("\r", "\n")
    blocks = [match for match in SCRIPT_BLOCK.finditer(lines) if match.group("type") == "script"]
    if len(blocks) > 1:
        raise MetricError("metric.py has more than one `# /// script` block")
    if not blocks:
        return {}
    header = "".join(
        line[2:] if line.startswith("# ") else line[1:] for line in blocks[0].group("content").splitlines(keepends=True)
    )
    try:
        metadata = tomllib.loads(header)
    except tomllib.TOMLDecodeError as error:
        raise MetricError(f"The `# /// script` block of metric.py is not valid TOML: {error}") from error
    tool = metadata.get("tool", {})
    valkyrie = cast(dict[str, object], tool).get("valkyrie", {}) if isinstance(tool, dict) else None
    if not isinstance(valkyrie, dict):
        raise MetricError("The metric script needs a `tool.valkyrie` table")
    return cast(dict[str, object], valkyrie)


@functools.lru_cache(maxsize=16)
def _script_formats(script: str) -> tuple[str, str]:
    settings = _script_settings(script)
    input_format = settings.get("metric-input", REWARDS_INPUT)
    if input_format not in (REWARDS_INPUT, TASK_RESULTS_INPUT):
        raise MetricError(f"Unsupported metric input format: {input_format!r}")
    output_format = settings.get("metric-output", METRICS_OUTPUT)
    if output_format not in (METRICS_OUTPUT, FINAL_SCORE_OUTPUT):
        raise MetricError(f"Unsupported metric output format: {output_format!r}")
    return str(input_format), str(output_format)


def metric_input_format(script: str) -> str:
    return _script_formats(script)[0]


def metric_output_format(script: str) -> str:
    return _script_formats(script)[1]


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise MetricError(f"Duplicate score output key: {key!r}")
        result[key] = value
    return result


def validate_final_score(value: object) -> FinalScore:
    if not isinstance(value, dict):
        raise MetricError("The final score output needs exactly `score` and `metadata`")
    output = cast(dict[str, object], value)
    if set(output) != {"score", "metadata"}:
        raise MetricError("The final score output needs exactly `score` and `metadata`")
    score = output["score"]
    headline: float | None = None
    if score is not None:
        if type(score) not in (int, float):
            raise MetricError("The final score must be a finite number or null")
        try:
            headline = float(cast(float, score))
        except OverflowError as error:
            raise MetricError("The final score must be a finite number or null") from error
        if not math.isfinite(headline):
            raise MetricError("The final score must be a finite number or null")
    if not isinstance(output["metadata"], dict):
        raise MetricError("The final score metadata must be an object")
    pending: list[tuple[object, int]] = [(output["metadata"], 0)]
    while pending:
        item, depth = pending.pop()
        if depth > MAX_METADATA_DEPTH:
            raise MetricError(f"The score metadata exceeds depth {MAX_METADATA_DEPTH}")
        if isinstance(item, dict):
            mapping = cast(dict[object, object], item)
            if any(not isinstance(key, str) for key in mapping):
                raise MetricError("The score metadata keys must be strings")
            try:
                for key in cast(dict[str, object], mapping):
                    key.encode("utf-8")
            except UnicodeEncodeError as error:
                raise MetricError("The score metadata must contain valid Unicode") from error
            pending.extend((child, depth + 1) for child in mapping.values())
        elif isinstance(item, list):
            pending.extend((child, depth + 1) for child in cast(list[object], item))
        elif item is not None and type(item) not in (str, bool, int, float):
            raise MetricError("The score metadata must contain JSON values")
        elif isinstance(item, str):
            try:
                item.encode("utf-8")
            except UnicodeEncodeError as error:
                raise MetricError("The score metadata must contain valid Unicode") from error
    try:
        size = len(json.dumps(output, allow_nan=False).encode())
    except (ValueError, OverflowError, RecursionError) as error:
        raise MetricError(f"The final score output must contain finite JSON values: {error}") from error
    if size > MAX_FINAL_SCORE_BYTES:
        raise MetricError(f"The final score output is larger than {MAX_FINAL_SCORE_BYTES} bytes")
    return {"score": headline, "metadata": cast(dict[str, object], output["metadata"])}


def read_final_score(path: Path) -> FinalScore:
    if not path.is_file():
        raise MetricError("The script wrote no output file")
    with path.open("rb") as stream:
        content = stream.read(MAX_FINAL_SCORE_BYTES + 1)
    if len(content) > MAX_FINAL_SCORE_BYTES:
        raise MetricError(f"The final score output is larger than {MAX_FINAL_SCORE_BYTES} bytes")
    try:
        value = cast(object, json.loads(content.decode("utf-8"), object_pairs_hook=_unique_object))
    except (ValueError, RecursionError) as error:
        raise MetricError(f"The final score output is not valid UTF-8 JSON: {error}") from error
    return validate_final_score(value)


def _task_result(row: object, seen: set[str]) -> None:
    if not isinstance(row, dict):
        raise MetricError("Each task result must be an object")
    task = cast(dict[str, object], row)
    task_id = task.get("task_id")
    if set(task) != {"task_id", "result"} or not isinstance(task_id, str) or not task_id:
        raise MetricError("Each task result needs a non-empty task ID and a result")
    if task_id in seen:
        raise MetricError(f"Duplicate task ID: {task_id!r}")
    seen.add(task_id)
    if task["result"] is not None and not isinstance(task["result"], dict):
        raise MetricError("Each saved result must be an object or null")


def input_lines(event: Mapping[str, object]) -> tuple[str, str]:
    contract = event.get("contract")
    if type(contract) is not int or contract not in (CONTRACT, TASK_RESULTS_CONTRACT, FINAL_SCORE_CONTRACT):
        raise MetricError(f"Unsupported metric event contract: {contract!r}")
    script = event.get("script")
    if not isinstance(script, str):
        raise MetricError(
            "The event needs a script and a list of rewards"
            if contract == CONTRACT
            else "The event needs a script and task results"
        )
    if len(script.encode()) > MAX_SCRIPT_BYTES:
        raise MetricError(f"The script is larger than {MAX_SCRIPT_BYTES} bytes")
    input_format, output_format = _script_formats(script)
    structured_output = output_format == FINAL_SCORE_OUTPUT
    if structured_output != (contract == FINAL_SCORE_CONTRACT):
        raise MetricError("The event contract does not match the metric script output format")
    task_results = input_format == TASK_RESULTS_INPUT if structured_output else contract == TASK_RESULTS_CONTRACT
    expected_input = TASK_RESULTS_INPUT if task_results else REWARDS_INPUT
    if input_format != expected_input:
        raise MetricError("The event contract does not match the metric script input format")
    rows = event.get("tasks" if task_results else "rewards")
    if not isinstance(rows, list):
        raise MetricError(
            "The event needs a list of task results"
            if task_results
            else "The event needs a script and a list of rewards"
        )
    if task_results and len(cast(list[object], rows)) > MAX_TASK_RESULTS:
        raise MetricError(f"The input contains more than {MAX_TASK_RESULTS} task results")
    lines: list[str] = []
    seen: set[str] = set()
    total_bytes = 0
    for row in cast(list[object], rows):
        if task_results:
            _task_result(row, seen)
        elif row is not None and not isinstance(row, dict):
            raise MetricError("Each reward must be an object or null")
        try:
            line = json.dumps(row, allow_nan=not task_results) + "\n"
        except (TypeError, ValueError, RecursionError) as error:
            raise MetricError("The metric input must contain finite JSON values") from error
        size = len(line.encode())
        if task_results and size > MAX_TASK_RESULT_BYTES:
            task_id = cast(dict[str, object], row)["task_id"]
            raise MetricError(f"The result of task {task_id!r} is larger than {MAX_TASK_RESULT_BYTES} bytes")
        total_bytes += size
        if total_bytes > MAX_REWARDS_BYTES:
            label = "metric input is" if task_results else "rewards are"
            raise MetricError(f"The {label} larger than {MAX_REWARDS_BYTES} bytes")
        lines.append(line)
    return script, "".join(lines)


def run(event: Mapping[str, object]) -> dict[str, object]:
    script, rewards = input_lines(event)
    work = Path(tempfile.mkdtemp(prefix="metric-"))
    try:
        (work / "metric.py").write_text(script)
        (work / "input.jsonl").write_text(rewards)
        _disable_process_dumpable()
        started = time.monotonic()
        with (work / "stderr.txt").open("wb") as err:
            try:
                process = subprocess.Popen(
                    ["uv", "run", "--script", "metric.py", "-i", "input.jsonl", "-o", "output.json"],
                    cwd=work,
                    env=script_env(work),
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=err,
                    start_new_session=True,
                )
            except OSError as error:
                raise MetricError(f"uv could not be started to run metric.py: {error}") from error
            try:
                process.wait(timeout=SCRIPT_TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired as error:
                raise MetricError(f"The script ran longer than {SCRIPT_TIMEOUT_SECONDS} seconds") from error
            finally:
                kill_group(process)
        duration = time.monotonic() - started
        if process.returncode != 0:
            stderr_tail = tail(work / "stderr.txt", STDERR_TAIL_BYTES)
            raise MetricError(f"The script exited with status {process.returncode}: {stderr_tail[-2000:]}")
        if metric_output_format(script) == FINAL_SCORE_OUTPUT:
            return {"final_score": read_final_score(work / "output.json"), "duration": duration}
        return {"metrics": read_metrics(work / "output.json"), "duration": duration}
    finally:
        shutil.rmtree(work, ignore_errors=True)


def handler(event: Mapping[str, object], context: object) -> dict[str, object]:
    try:
        return run(event)
    except MetricError as error:
        return {"error": str(error)}
