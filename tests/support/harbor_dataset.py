import json
import shutil
from collections.abc import Mapping
from pathlib import Path

import pytest

from valkyrie.sdk.harbor_dataset import HarborTask, ScoreType, Verifier, write_dataset

GRADER = "ghcr.io/vals-ai/a2j-grader@sha256:" + "a" * 64
SCORE_TYPES = {"accuracy": ScoreType(unit="percent")}


def make_task(**overrides: object) -> HarborTask:
    fields: dict[str, object] = {
        "task_id": "both__case-001",
        "name": "vals/a2j-both-case-001",
        "instruction": "Help the client.\n",
        "category": "housing",
        "tags": ["eviction"],
        "environment_dockerfile": "FROM python:3.12-slim\nCOPY conductor /task/agent/conductor\n",
        "environment_files": {"conductor/conductor.json": '{"condition": "both"}\n'},
        "metadata": {"benchmark": "a2j"},
        "agent_timeout_sec": 10800.0,
        "agent_network_mode": "no-network",
        "verifier": Verifier(
            image=GRADER,
            command="a2j-grade --generation /logs/artifacts/generation.json",
            files={"rubric.json": "{}\n"},
            env={"MODEL_GATEWAY_URL": "${MODEL_GATEWAY_URL:-}"},
        ),
    }
    return HarborTask.model_validate({k: v for k, v in (fields | overrides).items() if k in HarborTask.model_fields})


def save_sample(root: Path, score_types: Mapping[str, ScoreType] = SCORE_TYPES) -> Path:
    path = root / "samples/details.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"status": "success", "scores": {key: {"value": 1.0} for key in score_types}}))
    return path


def save_sample_rewards(root: Path, score_types: Mapping[str, ScoreType] = SCORE_TYPES) -> Path:
    path = root / "samples/reward.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"reward": 1.0} | {key: 1.0 for key in score_types}))
    return path


def write(root: Path, *tasks: HarborTask, sample: bool = True) -> Path:
    write_dataset(root, tasks or (make_task(),), metric="print(1)\n", score_types=SCORE_TYPES)
    if sample:
        save_sample(root)
    return root


METRICS = Path(__file__).parents[1] / "fixtures" / "harbor_metric"
SCRIPT_HEADER = '# /// script\n# requires-python = ">=3.9"\n# dependencies = []\n# ///\n'
REWARD_ONLY_METRIC = SCRIPT_HEADER + (
    "import argparse, json\n"
    "parser = argparse.ArgumentParser()\n"
    'parser.add_argument("-i")\n'
    'parser.add_argument("-o")\n'
    "args = parser.parse_args()\n"
    "rewards = [json.loads(line) for line in open(args.i) if line.strip()]\n"
    'values = [(reward or {}).get("reward", 0.0) for reward in rewards]\n'
    'json.dump({"mean": sum(values) / len(values)}, open(args.o, "w"))\n'
)
NULL_METRIC = SCRIPT_HEADER + (
    "import argparse, json\n"
    "parser = argparse.ArgumentParser()\n"
    'parser.add_argument("-i")\n'
    'parser.add_argument("-o")\n'
    'json.dump({"score": None}, open(parser.parse_args().o, "w"))\n'
)
NULL_CRASH_METRIC = REWARD_ONLY_METRIC.replace('(reward or {}).get("reward", 0.0)', 'reward["reward"]')
SLOW_METRIC = SCRIPT_HEADER + "import time\ntime.sleep(60)\n"
RELATIVE_FILE_METRIC = REWARD_ONLY_METRIC.replace(
    "import argparse, json\n", 'import argparse, json\nopen("score_types.json").read()\n'
)
TASK_ID_METRIC = SCRIPT_HEADER + (
    "import json, sys\n"
    "for line in open(sys.argv[sys.argv.index('-i') + 1]):\n"
    "    if not isinstance(json.loads(line), dict) or 'task_id' not in json.loads(line):\n"
    "        sys.exit('each input line must be a task result object')\n"
)
NOISY_METRIC = SCRIPT_HEADER + 'import sys\nsys.stderr.write("x" * 5_000_000 + " last words")\nsys.exit(1)\n'
needs_uv = pytest.mark.skipif(shutil.which("uv") is None, reason="needs uv on PATH")


def write_with_metric(root: Path, metric: str, score_types: dict[str, ScoreType] | None = None) -> Path:
    tasks = [
        make_task(task_id=f"task-{index}", name=f"vals/port-{index}", category=category)
        for index, category in enumerate(["cat-a", "cat-b"])
    ]
    write_dataset(root, tasks, metric=metric, score_types=score_types or SCORE_TYPES)
    save_sample(root, score_types or SCORE_TYPES)
    save_sample_rewards(root, score_types or SCORE_TYPES)
    return root
