#!/bin/bash
set -euo pipefail
mkdir -p /logs/verifier
python3 - << 'EOF'
import json
from pathlib import Path

summary_path = Path("/workspace/summary.json")
expected = {
    "auth": {"errors": 1, "avg_latency_ms": 85.0},
    "billing": {"errors": 2, "avg_latency_ms": 275.0},
}
passed = False
if summary_path.is_file():
    try:
        passed = json.loads(summary_path.read_text(encoding="utf-8")) == expected
    except (json.JSONDecodeError, OSError):
        passed = False

reward = 1.0 if passed else 0.0
Path("/logs/verifier/reward.txt").write_text(f"{int(reward)}\n", encoding="utf-8")
Path("/logs/verifier/reward.json").write_text(json.dumps({"reward": reward}) + "\n", encoding="utf-8")
Path("/logs/verifier/details.json").write_text(
    json.dumps({"status": "success", "scores": {"pass_rate": {"value": reward}}, "metadata": {}}) + "\n",
    encoding="utf-8",
)
EOF
