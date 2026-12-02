"""Run a dataset's `metric.py` the way Harbor's `UvScript` metric does.

Harbor writes the reward maps to `rewards.jsonl`, one JSON object or `null` per line, and runs
`uv run <script> -i rewards.jsonl -o metric.json` from the folder `harbor run` starts in.
"""

import json
import os
import signal
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import cast

from valkyrie.sdk.grader_output import finite_number

HARBOR_VERSION = "0.27.0"


def uv_script_command(script: Path, input_path: Path, output_path: Path) -> list[str]:
    """The command Harbor's `UvScript.compute` runs."""
    return ["uv", "run", str(script), "-i", str(input_path), "-o", str(output_path)]


def write_rewards_file(path: Path, rewards: Sequence[Mapping[str, float] | None]) -> None:
    """Write `rewards` as Harbor does: one JSON object per line, or `null` for a trial with no reward."""
    path.write_text("".join(f"{json.dumps(reward)}\n" for reward in rewards))


def run_uv_script(
    script: Path, rewards: Sequence[Mapping[str, float] | None], timeout_sec: float, cwd: Path
) -> str | None:
    """Run `script` on `rewards` from `cwd`, and return why it failed, or `None` when it passed.

    It passes when it exits 0 within `timeout_sec` and writes a non-empty JSON object of finite
    numbers. An interrupt stops the script's whole process group before it is raised again.
    """
    with tempfile.TemporaryDirectory() as temp:
        input_path = Path(temp) / "rewards.jsonl"
        output_path = Path(temp) / "metric.json"
        stderr_path = Path(temp) / "stderr.log"
        write_rewards_file(input_path, rewards)
        with stderr_path.open("wb") as stderr_file:
            process = subprocess.Popen(
                uv_script_command(script, input_path, output_path),
                cwd=cwd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=stderr_file,
                text=True,
                start_new_session=True,
            )
            try:
                process.wait(timeout=timeout_sec)
            except subprocess.TimeoutExpired:
                _kill(process)
                return f"did not finish within {timeout_sec:g} seconds"
            except BaseException:
                _kill(process)
                raise
        stderr = _file_tail(stderr_path)
        if process.returncode != 0:
            return f"exited with status {process.returncode}: {_tail(stderr)}"
        try:
            output: object = json.loads(output_path.read_text())
        except (OSError, ValueError) as error:
            return f"wrote no JSON to the output path: {error}. {_tail(stderr)}".rstrip(". ")
    if not isinstance(output, dict) or not output:
        return f"must write a non-empty JSON object of numbers, got {_tail(json.dumps(output))}"
    values = cast(dict[str, object], output)
    bad = sorted(key for key, value in values.items() if not finite_number(value))
    return f"wrote values that are not finite numbers: {bad}" if bad else None


def _kill(process: subprocess.Popen[str]) -> None:
    if sys.platform == "win32":
        process.kill()
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    process.wait()


def _file_tail(path: Path, limit: int = 4096) -> str:
    with path.open("rb") as file:
        file.seek(max(path.stat().st_size - limit, 0))
        return file.read().decode(errors="replace")


def _tail(text: str, limit: int = 600) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else f"...{text[-limit:]}"
