#!/bin/bash
set -euo pipefail
python3 - << 'EOF'
import json
from pathlib import Path

records = json.loads(Path("/workspace/input/records.json").read_text(encoding="utf-8"))
valid_ids = sorted(
    record["id"]
    for record in records
    if isinstance(record.get("id"), str)
    and record["id"]
    and isinstance(record.get("score"), (int, float))
    and not isinstance(record.get("score"), bool)
    and 0.0 <= float(record["score"]) <= 1.0
    and isinstance(record.get("passed"), bool)
)
Path("/workspace/valid_ids.json").write_text(json.dumps(valid_ids) + "\n", encoding="utf-8")
EOF
