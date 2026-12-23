#!/bin/bash
set -euo pipefail

cat > /app/aggregator.py << 'EOF'
import csv
from pathlib import Path


def aggregate_revenue(path: Path) -> dict[str, float]:
    totals: dict[str, float] = {}
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            region = (row.get("region") or "").strip()
            raw_amount = (row.get("amount") or "").strip()
            if not region or not raw_amount:
                continue
            try:
                amount = float(raw_amount)
            except ValueError:
                continue
            totals[region] = totals.get(region, 0.0) + amount
    return {region: round(totals[region], 2) for region in sorted(totals)}
EOF
