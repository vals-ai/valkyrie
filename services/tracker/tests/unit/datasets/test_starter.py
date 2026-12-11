import io
import re
import subprocess
import zipfile
from pathlib import Path

import pytest

from tracker.runtime.artifacts import TASK_ID_PATTERN
from tracker.services.datasets.digest import archive_digest
from tracker.services.datasets.starter import starter_task_archives
from tracker.services.datasets.validate import validate_archive

_SOLUTIONS: dict[str, tuple[str, str]] = {
    "01-invoice-reconciliation": (
        "reconcile.py",
        """import csv
import json
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

count = 0
total = Decimal("0.00")
with Path("data/invoices.csv").open(newline="", encoding="utf-8") as handle:
    for row in csv.DictReader(handle):
        if row["status"] == "void":
            continue
        subtotal = Decimal(row["subtotal"])
        discounted = subtotal * (Decimal("1") - Decimal(row["discount_pct"]) / Decimal("100"))
        with_tax = discounted * (Decimal("1") + Decimal(row["tax_pct"]) / Decimal("100"))
        total += with_tax.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        count += 1
Path("summary.json").write_text(
    json.dumps({"invoice_count": count, "grand_total": float(total.quantize(Decimal("0.01")))}),
    encoding="utf-8",
)
""",
    ),
    "02-log-incident-triage": (
        "triage.py",
        """import json
from pathlib import Path

counts: dict[str, int] = {}
first: str | None = None
total = 0
for line in Path("logs/api.log").read_text(encoding="utf-8").splitlines():
    parts = line.split()
    if len(parts) < 3:
        continue
    ts, service, status = parts[0], parts[1], int(parts[2])
    if status >= 500:
        counts[service] = counts.get(service, 0) + 1
        total += 1
        if first is None:
            first = ts
Path("incident_report.json").write_text(
    json.dumps({"errors_by_service": counts, "total_5xx": total, "first_5xx_at": first}),
    encoding="utf-8",
)
""",
    ),
    "03-config-migration": (
        "migrate.py",
        """import json
from pathlib import Path

legacy = json.loads(Path("config/legacy.json").read_text(encoding="utf-8"))
v2 = {
    "schema_version": 2,
    "service_name": legacy["service_name"],
    "timeout_seconds": legacy["timeout_ms"] / 1000.0,
    "retry_policy": {
        "max_attempts": legacy["retries"] + 1,
        "backoff_seconds": legacy["backoff_ms"] / 1000.0,
    },
}
Path("config/v2.json").write_text(json.dumps(v2, indent=2) + "\\n", encoding="utf-8")
""",
    ),
    "04-markdown-toc": (
        "build_toc.py",
        """import re
from pathlib import Path

entries: list[str] = []
in_fence = False
for line in Path("docs/guide.md").read_text(encoding="utf-8").splitlines():
    stripped = line.strip()
    if stripped.startswith("```"):
        in_fence = not in_fence
        continue
    if in_fence:
        continue
    match = re.match(r"^(#{2,3})\\s+(.+?)\\s*$", stripped)
    if not match:
        continue
    hashes, title = match.groups()
    slug = re.sub(r"[^a-z0-9\\s-]", "", title.lower())
    slug = re.sub(r"[\\s-]+", "-", slug.strip())
    indent = "" if len(hashes) == 2 else "  "
    entries.append(f"{indent}- [{title}](#{slug})")
Path("toc.md").write_text("\\n".join(entries) + "\\n", encoding="utf-8")
""",
    ),
    "05-csv-dedupe-merge": (
        "merge_customers.py",
        """import csv
from pathlib import Path

latest: dict[str, dict[str, str]] = {}
for filename in ("data/customers_a.csv", "data/customers_b.csv"):
    with Path(filename).open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            email = row["email"].strip().lower()
            normalized = {
                "email": email,
                "name": row["name"].strip(),
                "plan": row["plan"].strip(),
                "updated_at": row["updated_at"].strip(),
            }
            existing = latest.get(email)
            if existing is None or normalized["updated_at"] >= existing["updated_at"]:
                latest[email] = normalized
with Path("merged_customers.csv").open("w", newline="", encoding="utf-8") as handle:
    writer = csv.DictWriter(handle, fieldnames=["email", "name", "plan", "updated_at"])
    writer.writeheader()
    for email in sorted(latest):
        writer.writerow(latest[email])
""",
    ),
    "06-schedule-conflict-finder": (
        "conflicts.py",
        """import json
from pathlib import Path


def _minutes(hhmm: str) -> int:
    hours, minutes = hhmm.split(":")
    return int(hours) * 60 + int(minutes)


meetings = [m for m in json.loads(Path("data/meetings.json").read_text(encoding="utf-8")) if not m.get("canceled")]
pairs: list[list[str]] = []
for index, first in enumerate(meetings):
    for second in meetings[index + 1 :]:
        if (
            first["room"] == second["room"]
            and _minutes(first["start"]) < _minutes(second["end"])
            and _minutes(second["start"]) < _minutes(first["end"])
        ):
            pairs.append(sorted([first["id"], second["id"]]))
Path("conflicts.json").write_text(json.dumps(sorted(pairs)), encoding="utf-8")
""",
    ),
    "07-changelog-release-notes": (
        "changelog.py",
        """from pathlib import Path

sections: dict[str, list[str]] = {"Features": [], "Fixes": [], "Other": []}
for raw in Path("data/commits.txt").read_text(encoding="utf-8").splitlines():
    line = raw.strip()
    if not line or line.startswith("chore:"):
        continue
    if line.startswith("feat:"):
        sections["Features"].append(line.removeprefix("feat:").strip())
    elif line.startswith("fix:"):
        sections["Fixes"].append(line.removeprefix("fix:").strip())
    else:
        sections["Other"].append(line)
blocks = [
    "\\n".join([f"## {heading}", *(f"- {item}" for item in items)])
    for heading, items in sections.items()
    if items
]
Path("RELEASE_NOTES.md").write_text("\\n\\n".join(blocks) + "\\n", encoding="utf-8")
""",
    ),
    "08-inventory-restock": (
        "restock.py",
        """import csv
import json
import math
from pathlib import Path

order: dict[str, int] = {}
with Path("data/inventory.csv").open(newline="", encoding="utf-8") as handle:
    for row in csv.DictReader(handle):
        available = int(row["on_hand"]) + int(row["incoming"])
        if available >= int(row["reorder_point"]):
            continue
        needed = int(row["target_stock"]) - available
        pack = int(row["pack_size"])
        order[row["sku"]] = math.ceil(needed / pack) * pack
Path("restock_order.json").write_text(json.dumps(order), encoding="utf-8")
""",
    ),
    "09-text-redactor": (
        "redact.py",
        """import re
from pathlib import Path

text = Path("docs/support_ticket.txt").read_text(encoding="utf-8")
text = re.sub(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}", "[EMAIL]", text)
text = re.sub(r"\\b\\d{3}-\\d{3}-\\d{4}\\b", "[PHONE]", text)
text = re.sub(r"\\bACCT-\\d{4,}\\b", "[ACCOUNT]", text)
Path("redacted_ticket.txt").write_text(text, encoding="utf-8")
""",
    ),
    "10-metrics-rollup": (
        "rollup.py",
        """import csv
import json
from pathlib import Path

total_visits = 0
total_signups = 0
best_day = ""
best_rate = -1.0
with Path("data/daily_metrics.csv").open(newline="", encoding="utf-8") as handle:
    for row in csv.DictReader(handle):
        visits = int(row["visits"])
        if visits <= 0:
            continue
        signups = int(row["signups"])
        total_visits += visits
        total_signups += signups
        rate = signups / visits
        if rate > best_rate or (rate == best_rate and row["date"] < best_day):
            best_rate = rate
            best_day = row["date"]
Path("kpi_report.json").write_text(
    json.dumps(
        {
            "total_visits": total_visits,
            "total_signups": total_signups,
            "conversion_rate": round(total_signups / total_visits, 4),
            "best_day": best_day,
        }
    ),
    encoding="utf-8",
)
""",
    ),
}


def _run_verifier(archive_bytes: bytes, tmp_path: Path, solution: tuple[str, str] | None = None) -> str:
    workspace = tmp_path / "workspace"
    logs = tmp_path / "logs" / "verifier"
    workspace.mkdir(parents=True, exist_ok=True)
    logs.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        for member in archive.namelist():
            if member.startswith("workdir/"):
                target = workspace / member.removeprefix("workdir/")
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(archive.read(member))
        script = archive.read("tests/test.sh").decode("utf-8")
    if solution is not None:
        filename, content = solution
        (workspace / filename).write_text(content)
    adapted = script.replace("/workspace", str(workspace)).replace("/logs/verifier", str(logs))
    completed = subprocess.run(["bash", "-c", adapted], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr
    return (logs / "reward.txt").read_text().strip()


@pytest.mark.description(
    (
        "The starter benchmark defines ten valid, deterministic task archives with documents and Python files.\n"
        "\n"
        "Test cases:\n"
        "- Ten unique task IDs match `TASK_ID_PATTERN` and return identical digests across calls.\n"
        "- Every archive passes `validate_archive` with no errors or warnings.\n"
        "- Every archive contains at least one document file and one Python file under `workdir/`."
    )
)
def test_starter_task_archives_are_valid_and_deterministic() -> None:
    archives = starter_task_archives()
    assert len(archives) == 10
    assert len({task.task_id for task in archives}) == 10
    assert starter_task_archives() == archives

    for task in archives:
        assert re.fullmatch(TASK_ID_PATTERN, task.task_id)
        assert task.size_bytes == len(task.archive)
        with zipfile.ZipFile(io.BytesIO(task.archive)) as reader:
            assert task.digest == archive_digest(reader)
            report = validate_archive(reader)
            assert report.errors == ()
            assert report.warnings == ()
            assert report.config is not None
            assert report.config.environment.docker_image == "python:3.12-slim"
            assert report.config.environment.workdir == "/workspace"
            workdir_files = [name for name in reader.namelist() if name.startswith("workdir/")]
            assert any(name.endswith(".py") for name in workdir_files)
            assert any(not name.endswith(".py") for name in workdir_files)


@pytest.mark.description(
    "Every starter task starts failing with reward 0 and passes with reward 1 once its Python module is fixed."
)
def test_starter_tasks_fail_before_fix_and_pass_after_fix(tmp_path: Path) -> None:
    archives = starter_task_archives()
    assert {task.task_id for task in archives} == set(_SOLUTIONS)
    for task in archives:
        assert _run_verifier(task.archive, tmp_path / f"{task.task_id}-initial") == "0"
        assert _run_verifier(task.archive, tmp_path / f"{task.task_id}-fixed", _SOLUTIONS[task.task_id]) == "1"
