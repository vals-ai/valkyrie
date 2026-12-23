#!/bin/bash
set -euo pipefail
python3 - << 'EOF'
import json
from collections import defaultdict
from pathlib import Path

latencies: dict[str, list[float]] = defaultdict(list)
for line in Path("/workspace/data/events.jsonl").read_text(encoding="utf-8").splitlines():
    event = json.loads(line)
    if event.get("level") == "ERROR":
        latencies[event["service"]].append(float(event["latency_ms"]))

summary = {
    service: {
        "errors": len(values),
        "avg_latency_ms": round(sum(values) / len(values), 1),
    }
    for service, values in sorted(latencies.items())
}
Path("/workspace/summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
EOF
