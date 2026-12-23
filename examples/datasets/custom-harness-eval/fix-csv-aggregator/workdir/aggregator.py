import csv
from pathlib import Path


def aggregate_revenue(path: Path) -> dict[str, float]:
    totals: dict[str, float] = {}
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            region = row["region"]
            totals[region] = totals.get(region, 0.0) + float(row["amount"])
    return totals
