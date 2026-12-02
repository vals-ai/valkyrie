import asyncio
import json
import shlex
import sys
from pathlib import Path
from uuid import UUID

import pytest

from tests.unit.datasets.support import ShellSandbox
from tracker.clients.metric_runner import LocalMetricInvoker
from tracker.sandbox import create_agent_error_redactor
from tracker.services.datasets import grading
from tracker.services.datasets.config import TaskConfig
from tracker.services.datasets.scoring import ScriptScorer


class LocalGradingSandbox(ShellSandbox):
    async def download_file(self, remote_path: str) -> bytes:
        return await asyncio.to_thread(Path(remote_path).read_bytes)


@pytest.mark.description(
    "A real verifier and metric process retain redacted records in numeric metrics or structured score exports."
)
@pytest.mark.parametrize("structured_output", [False, True])
async def test_verifier_results_reach_metric(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, structured_output: bool
) -> None:
    uploaded_tests = tmp_path / "uploaded-tests"
    logs = tmp_path / "verifier"
    for name, path in {
        "TESTS_DIR": uploaded_tests,
        "TEST_SCRIPT_PATH": uploaded_tests / "test.sh",
        "VERIFIER_DIR": logs,
        "REWARD_JSON_PATH": logs / "reward.json",
        "REWARD_TEXT_PATH": logs / "reward.txt",
        "VERIFIER_OUTPUT_PATH": logs / "test-stdout.txt",
    }.items():
        monkeypatch.setattr(grading, name, str(path))
    source = tmp_path / "source"
    source.mkdir()
    (source / "test.sh").write_text(
        f"#!/bin/bash\n{shlex.quote(sys.executable)} - <<'PY'\n"
        "import json, os\n"
        "from pathlib import Path\n"
        "logs = Path(os.environ['OUTPUT_DIR'])\n"
        "(logs / 'reward.json').write_text(json.dumps({'reward': 1}))\n"
        "(logs / 'result.json').write_text(json.dumps({\n"
        "    'status': 'success',\n"
        "    'evidence': 'kept in the stored record only',\n"
        "    'metric_context': {\n"
        "        'schema': 'example.result.v1',\n"
        "        'items': [{'probability': 0.8, 'detail': os.environ['TEST_SECRET']}],\n"
        "    },\n"
        "}))\n"
        "PY\n"
    )
    config = TaskConfig.parse(
        '[verifier]\nresult_file = "result.json"\n[environment]\nworkdir = ' + json.dumps(str(tmp_path))
    )
    result = await grading.grade_task(
        "claim-a",
        config,
        {"OUTPUT_DIR": str(logs), "TEST_SECRET": "local-test-secret"},
        source,
        LocalGradingSandbox(),
        redact=create_agent_error_redactor(["local-test-secret"]),
    )
    script = (
        '# /// script\n# [tool.valkyrie]\n# metric-input = "task-results-v1"\n# ///\n'
        "import argparse, json\n"
        "parser = argparse.ArgumentParser()\n"
        "parser.add_argument('-i')\n"
        "parser.add_argument('-o')\n"
        "args = parser.parse_args()\n"
        "rows = [json.loads(line) for line in open(args.i)]\n"
        "assert len(rows) == 1 and rows[0]['task_id'] == 'claim-a'\n"
        "result = rows[0]['result']\n"
        "assert result['rewards'] == {'reward': 1}\n"
        "details = result['verifier_result']['details']\n"
        "assert details['schema'] == 'example.result.v1'\n"
        "assert details['items'][0]['detail'] == '[REDACTED]'\n"
    )
    if structured_output:
        script = script.replace(
            '# metric-input = "task-results-v1"',
            '# metric-input = "task-results-v1"\n# metric-output = "final-score-v1"',
        )
        script += (
            "json.dump({'score': details['items'][0]['probability'] * 100, "
            "'metadata': {'tasks': details['items'], 'missing': None, 'export': 'x' * 3000000}}, open(args.o, 'w'))\n"
        )
    else:
        script += "json.dump({'reward': details['items'][0]['probability']}, open(args.o, 'w'))\n"

    async def load_script() -> str:
        return script

    score = await ScriptScorer(load_script, "sha256:test", UUID(int=1), LocalMetricInvoker()).score({"claim-a": result})

    assert score.final_score == 80.0
    if structured_output:
        assert score.properties["tasks"] == [{"probability": 0.8, "detail": "[REDACTED]"}]
        assert score.properties["missing"] is None
        assert len(score.properties["export"]) == 3000000
    else:
        assert score.properties["metrics"] == [{"reward": 0.8}]
    assert "local-test-secret" not in json.dumps(result)
    assert result["verifier_result"]["details"]["evidence"] == "kept in the stored record only"
