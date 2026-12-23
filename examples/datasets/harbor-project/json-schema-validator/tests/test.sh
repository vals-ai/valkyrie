#!/bin/bash
set -euo pipefail
mkdir -p /logs/verifier
python3 - << 'EOF'
import json
from pathlib import Path

output_path = Path("/workspace/valid_ids.json")
passed = False
if output_path.is_file():
    try:
        passed = json.loads(output_path.read_text(encoding="utf-8")) == ["t1", "t4"]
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
