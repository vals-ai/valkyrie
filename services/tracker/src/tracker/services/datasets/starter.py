import io
import stat
import zipfile
from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache

from tracker.services.datasets.digest import archive_digest

STARTER_BENCHMARK_NAME = "starter-benchmark"
STARTER_BENCHMARK_DESCRIPTION = (
    "A 10-task starter benchmark with documents and Python files to try your first Valkyrie run."
)
STARTER_DATASET_NAME = "starter"
STARTER_DATASET_DESCRIPTION = "Ten self-contained Python and document tasks for onboarding runs."
STARTER_DATASET_TAG = "v1"

_TASK_TOML = """schema_version = "1.4"

[environment]
docker_image = "python:3.12-slim"
workdir = "/workspace"

[agent]
timeout_sec = 300.0

[verifier]
timeout_sec = 120.0
"""

_ZIP_TIMESTAMP = (2026, 1, 1, 0, 0, 0)


@dataclass(frozen=True)
class StarterTaskArchive:
    task_id: str
    digest: str
    archive: bytes
    size_bytes: int


def _test_script(check_python: str) -> str:
    return (
        "#!/bin/bash\n"
        "set -u\n"
        "mkdir -p /logs/verifier\n"
        "if python3 - <<'PY'\n"
        f"{check_python.strip()}\n"
        "PY\n"
        "then\n"
        "  echo 1 > /logs/verifier/reward.txt\n"
        "else\n"
        "  echo 0 > /logs/verifier/reward.txt\n"
        "fi\n"
    )


def _starter_task_files() -> tuple[tuple[str, dict[str, str]], ...]:
    return (
        (
            "01-invoice-reconciliation",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Invoice Reconciliation\n\n"
                    "Read `docs/billing_policy.md` and `data/invoices.csv`, then fix `reconcile.py` so running "
                    "`python3 reconcile.py` writes `summary.json` matching the billing policy.\n"
                ),
                "workdir/docs/billing_policy.md": (
                    "# Billing Policy\n\n"
                    "- Skip rows whose status is `void`.\n"
                    "- Apply `discount_pct` to `subtotal` first, then apply `tax_pct` to the discounted amount.\n"
                    "- Round each invoice total to 2 decimal places using half-up rounding before summing.\n"
                    "- Write `summary.json` with keys `invoice_count` (int) and `grand_total` (float rounded to 2 decimals).\n"
                ),
                "workdir/data/invoices.csv": (
                    "invoice_id,status,subtotal,discount_pct,tax_pct\n"
                    "INV-101,paid,100.00,10,8.25\n"
                    "INV-102,void,250.00,0,8.25\n"
                    "INV-103,paid,49.95,5,7.5\n"
                    "INV-104,paid,120.00,15,5.0\n"
                ),
                "workdir/reconcile.py": (
                    "import csv\n"
                    "import json\n"
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    "    total = 0.0\n"
                    "    count = 0\n"
                    '    with Path("data/invoices.csv").open(newline="", encoding="utf-8") as handle:\n'
                    "        for row in csv.DictReader(handle):\n"
                    '            subtotal = float(row["subtotal"])\n'
                    '            discount = float(row["discount_pct"]) / 100.0\n'
                    '            tax = float(row["tax_pct"]) / 100.0\n'
                    "            total += subtotal * (1.0 - discount + tax)\n"
                    "            count += 1\n"
                    '    Path("summary.json").write_text(\n'
                    '        json.dumps({"invoice_count": count, "grand_total": round(total, 2)}, indent=2),\n'
                    '        encoding="utf-8",\n'
                    "    )\n\n\n"
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import json
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/reconcile.py"], cwd="/workspace", check=True)
data = json.loads(Path("/workspace/summary.json").read_text(encoding="utf-8"))
assert data == {"invoice_count": 3, "grand_total": 255.54}, data
"""
                ),
            },
        ),
        (
            "02-log-incident-triage",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Log Incident Triage\n\n"
                    "Read `docs/runbook.md` and `logs/api.log`, then fix `triage.py` so running "
                    "`python3 triage.py` writes `incident_report.json` with the required counts and timestamp.\n"
                ),
                "workdir/docs/runbook.md": (
                    "# Incident Triage Runbook\n\n"
                    "- Each log line has the format `<timestamp> <service> <status_code> <path>`.\n"
                    "- Count only HTTP 5xx responses (status codes 500 through 599).\n"
                    "- Write `incident_report.json` with:\n"
                    "  - `errors_by_service`: object mapping each service with at least one 5xx error to its count.\n"
                    "  - `total_5xx`: total number of 5xx lines.\n"
                    "  - `first_5xx_at`: timestamp string of the earliest 5xx line.\n"
                ),
                "workdir/logs/api.log": (
                    "2026-03-01T10:00:01Z auth 200 /login\n"
                    "2026-03-01T10:00:04Z billing 404 /invoices/99\n"
                    "2026-03-01T10:00:09Z billing 502 /charge\n"
                    "2026-03-01T10:00:12Z search 500 /query\n"
                    "2026-03-01T10:00:15Z billing 503 /charge\n"
                    "2026-03-01T10:00:20Z auth 401 /token\n"
                    "2026-03-01T10:00:25Z search 504 /query\n"
                ),
                "workdir/triage.py": (
                    "import json\n"
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    "    counts: dict[str, int] = {}\n"
                    '    for line in Path("logs/api.log").read_text(encoding="utf-8").splitlines():\n'
                    "        parts = line.split()\n"
                    "        if len(parts) < 3:\n"
                    "            continue\n"
                    "        service = parts[1]\n"
                    "        status = int(parts[2])\n"
                    "        if status >= 400:\n"
                    "            counts[service] = counts.get(service, 0) + 1\n"
                    '    Path("incident_report.json").write_text(\n'
                    '        json.dumps({"errors_by_service": counts, "total_5xx": sum(counts.values())}, indent=2),\n'
                    '        encoding="utf-8",\n'
                    "    )\n\n\n"
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import json
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/triage.py"], cwd="/workspace", check=True)
data = json.loads(Path("/workspace/incident_report.json").read_text(encoding="utf-8"))
assert data == {
    "errors_by_service": {"billing": 2, "search": 2},
    "total_5xx": 4,
    "first_5xx_at": "2026-03-01T10:00:09Z",
}, data
"""
                ),
            },
        ),
        (
            "03-config-migration",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Config Schema Migration\n\n"
                    "Read `docs/migration_guide.md` and `config/legacy.json`, then fix `migrate.py` so running "
                    "`python3 migrate.py` writes the v2 config to `config/v2.json`.\n"
                ),
                "workdir/docs/migration_guide.md": (
                    "# Config v2 Migration Guide\n\n"
                    "- Set `schema_version` to `2`.\n"
                    "- Rename `timeout_ms` to `timeout_seconds` as a float (`timeout_ms / 1000`).\n"
                    "- Move `retries` and `backoff_ms` into a nested `retry_policy` object with `max_attempts` (`retries + 1`) and `backoff_seconds` (`backoff_ms / 1000`).\n"
                    "- Keep `service_name` unchanged and drop deprecated `enable_legacy_mode`.\n"
                ),
                "workdir/config/legacy.json": (
                    "{\n"
                    '  "service_name": "checkout-worker",\n'
                    '  "timeout_ms": 2500,\n'
                    '  "retries": 3,\n'
                    '  "backoff_ms": 500,\n'
                    '  "enable_legacy_mode": true\n'
                    "}\n"
                ),
                "workdir/migrate.py": (
                    "import json\n"
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    '    legacy = json.loads(Path("config/legacy.json").read_text(encoding="utf-8"))\n'
                    "    migrated = {\n"
                    '        "schema_version": 1,\n'
                    '        "service_name": legacy["service_name"],\n'
                    '        "timeout_ms": legacy["timeout_ms"],\n'
                    "    }\n"
                    '    Path("config/v2.json").write_text(json.dumps(migrated, indent=2), encoding="utf-8")\n\n\n'
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import json
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/migrate.py"], cwd="/workspace", check=True)
data = json.loads(Path("/workspace/config/v2.json").read_text(encoding="utf-8"))
assert data == {
    "schema_version": 2,
    "service_name": "checkout-worker",
    "timeout_seconds": 2.5,
    "retry_policy": {"max_attempts": 4, "backoff_seconds": 0.5},
}, data
"""
                ),
            },
        ),
        (
            "04-markdown-toc",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Markdown Table of Contents\n\n"
                    "Read `docs/toc_rules.txt` and `docs/guide.md`, then fix `build_toc.py` so running "
                    "`python3 build_toc.py` writes `toc.md`.\n"
                ),
                "workdir/docs/toc_rules.txt": (
                    "Table of Contents Rules:\n"
                    "1. Skip level-1 (#) headings.\n"
                    "2. Include level-2 (##) and level-3 (###) headings in document order.\n"
                    "3. Indent level-2 items by 0 spaces (`- [Title](#slug)`) and level-3 items by 2 spaces (`  - [Title](#slug)`).\n"
                    "4. Build slugs by lowercasing the heading, removing punctuation except spaces and hyphens, and collapsing consecutive spaces and hyphens into a single hyphen.\n"
                    "5. Ignore headings inside fenced code blocks (```).\n"
                ),
                "workdir/docs/guide.md": (
                    "# Platform Guide\n\n"
                    "## Getting Started\n\n"
                    "### Install CLI\n\n"
                    "```markdown\n"
                    "## Not a real heading\n"
                    "```\n\n"
                    "### Sign In & Verify\n\n"
                    "## Running Tasks\n"
                ),
                "workdir/build_toc.py": (
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    '    lines = Path("docs/guide.md").read_text(encoding="utf-8").splitlines()\n'
                    "    items: list[str] = []\n"
                    "    for line in lines:\n"
                    '        if line.startswith("#"):\n'
                    '            title = line.lstrip("#").strip()\n'
                    '            slug = title.lower().replace(" ", "-")\n'
                    '            items.append(f"- [{title}](#{slug})")\n'
                    '    Path("toc.md").write_text("\\n".join(items) + "\\n", encoding="utf-8")\n\n\n'
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/build_toc.py"], cwd="/workspace", check=True)
actual = Path("/workspace/toc.md").read_text(encoding="utf-8").strip().splitlines()
expected = [
    "- [Getting Started](#getting-started)",
    "  - [Install CLI](#install-cli)",
    "  - [Sign In & Verify](#sign-in-verify)",
    "- [Running Tasks](#running-tasks)",
]
assert actual == expected, actual
"""
                ),
            },
        ),
        (
            "05-csv-dedupe-merge",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Customer CSV Deduplication\n\n"
                    "Read `docs/schema_notes.md`, `data/customers_a.csv`, and `data/customers_b.csv`, then fix "
                    "`merge_customers.py` so running `python3 merge_customers.py` writes `merged_customers.csv`.\n"
                ),
                "workdir/docs/schema_notes.md": (
                    "# Customer Merge Rules\n\n"
                    "- Combine all rows from `data/customers_a.csv` and `data/customers_b.csv`.\n"
                    "- Normalize `email` by stripping whitespace and lowercasing.\n"
                    "- When the same normalized email appears more than once, keep the row with the latest `updated_at` ISO timestamp.\n"
                    "- Write `merged_customers.csv` with header `email,name,plan,updated_at`, sorted ascending by `email`.\n"
                ),
                "workdir/data/customers_a.csv": (
                    "email,name,plan,updated_at\n"
                    "Alice@Example.com,Alice,free,2026-01-10T09:00:00Z\n"
                    "bob@example.com,Bob,pro,2026-01-12T14:30:00Z\n"
                ),
                "workdir/data/customers_b.csv": (
                    "email,name,plan,updated_at\n"
                    " alice@example.com ,Alice Smith,pro,2026-02-01T08:15:00Z\n"
                    "carol@example.com,Carol,team,2026-01-20T12:00:00Z\n"
                    "BOB@EXAMPLE.COM,Bob Old,free,2026-01-05T10:00:00Z\n"
                ),
                "workdir/merge_customers.py": (
                    "import csv\n"
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    "    rows: list[dict[str, str]] = []\n"
                    '    for name in ("data/customers_a.csv", "data/customers_b.csv"):\n'
                    '        with Path(name).open(newline="", encoding="utf-8") as handle:\n'
                    "            rows.extend(csv.DictReader(handle))\n"
                    '    with Path("merged_customers.csv").open("w", newline="", encoding="utf-8") as handle:\n'
                    '        writer = csv.DictWriter(handle, fieldnames=["email", "name", "plan", "updated_at"])\n'
                    "        writer.writeheader()\n"
                    "        writer.writerows(rows)\n\n\n"
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import csv
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/merge_customers.py"], cwd="/workspace", check=True)
with Path("/workspace/merged_customers.csv").open(newline="", encoding="utf-8") as handle:
    rows = list(csv.DictReader(handle))
assert rows == [
    {"email": "alice@example.com", "name": "Alice Smith", "plan": "pro", "updated_at": "2026-02-01T08:15:00Z"},
    {"email": "bob@example.com", "name": "Bob", "plan": "pro", "updated_at": "2026-01-12T14:30:00Z"},
    {"email": "carol@example.com", "name": "Carol", "plan": "team", "updated_at": "2026-01-20T12:00:00Z"},
], rows
"""
                ),
            },
        ),
        (
            "06-schedule-conflict-finder",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Schedule Conflict Finder\n\n"
                    "Read `docs/scheduling_rules.md` and `data/meetings.json`, then fix `conflicts.py` so running "
                    "`python3 conflicts.py` writes `conflicts.json`.\n"
                ),
                "workdir/docs/scheduling_rules.md": (
                    "# Room Scheduling Rules\n\n"
                    "- Ignore meetings where `canceled` is `true`.\n"
                    "- Two meetings conflict if they share the same `room` and strictly overlap in time (`start_a < end_b` and `start_b < end_a`).\n"
                    "- Back-to-back meetings (where one ends at the exact time the next starts) do NOT conflict.\n"
                    "- Write `conflicts.json` as a JSON list of `[id_a, id_b]` pairs (each pair sorted alphabetically, and the list sorted lexicographically).\n"
                ),
                "workdir/data/meetings.json": (
                    "[\n"
                    '  {"id": "M1", "room": "Atlas", "start": "09:00", "end": "10:00", "canceled": false},\n'
                    '  {"id": "M2", "room": "Atlas", "start": "10:00", "end": "11:00", "canceled": false},\n'
                    '  {"id": "M3", "room": "Atlas", "start": "09:30", "end": "10:30", "canceled": false},\n'
                    '  {"id": "M4", "room": "Atlas", "start": "09:45", "end": "10:15", "canceled": true},\n'
                    '  {"id": "M5", "room": "Beacon", "start": "09:00", "end": "10:00", "canceled": false},\n'
                    '  {"id": "M6", "room": "Beacon", "start": "09:30", "end": "10:30", "canceled": false}\n'
                    "]\n"
                ),
                "workdir/conflicts.py": (
                    "import json\n"
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    '    meetings = json.loads(Path("data/meetings.json").read_text(encoding="utf-8"))\n'
                    "    pairs: list[list[str]] = []\n"
                    "    for i, first in enumerate(meetings):\n"
                    "        for second in meetings[i + 1 :]:\n"
                    '            if first["room"] == second["room"] and first["start"] <= second["end"] and second["start"] <= first["end"]:\n'
                    '                pairs.append(sorted([first["id"], second["id"]]))\n'
                    '    Path("conflicts.json").write_text(json.dumps(sorted(pairs), indent=2), encoding="utf-8")\n\n\n'
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import json
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/conflicts.py"], cwd="/workspace", check=True)
data = json.loads(Path("/workspace/conflicts.json").read_text(encoding="utf-8"))
assert data == [["M1", "M3"], ["M2", "M3"], ["M5", "M6"]], data
"""
                ),
            },
        ),
        (
            "07-changelog-release-notes",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Release Notes Generator\n\n"
                    "Read `docs/release_policy.md` and `data/commits.txt`, then fix `changelog.py` so running "
                    "`python3 changelog.py` writes `RELEASE_NOTES.md`.\n"
                ),
                "workdir/docs/release_policy.md": (
                    "# Release Notes Policy\n\n"
                    "- Parse each non-empty line in `data/commits.txt`.\n"
                    "- `feat: <msg>` goes under `## Features` as `- <msg>`.\n"
                    "- `fix: <msg>` goes under `## Fixes` as `- <msg>`.\n"
                    "- Skip `chore:` commits completely.\n"
                    "- Any other commit line goes under `## Other` as `- <line>`.\n"
                    "- Omit any section that has zero entries, and preserve input order within each section.\n"
                ),
                "workdir/data/commits.txt": (
                    "feat: add CSV export\n"
                    "chore: bump ruff version\n"
                    "fix: handle empty webhook payload\n"
                    "feat: support dark theme\n"
                    "docs: update quickstart examples\n"
                    "fix: retry transient 503 responses\n"
                ),
                "workdir/changelog.py": (
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    '    lines = [line.strip() for line in Path("data/commits.txt").read_text(encoding="utf-8").splitlines() if line.strip()]\n'
                    '    body = "## Changes\\n" + "\\n".join(f"- {line}" for line in lines) + "\\n"\n'
                    '    Path("RELEASE_NOTES.md").write_text(body, encoding="utf-8")\n\n\n'
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/changelog.py"], cwd="/workspace", check=True)
actual = Path("/workspace/RELEASE_NOTES.md").read_text(encoding="utf-8").strip()
expected = (
    "## Features\\n"
    "- add CSV export\\n"
    "- support dark theme\\n\\n"
    "## Fixes\\n"
    "- handle empty webhook payload\\n"
    "- retry transient 503 responses\\n\\n"
    "## Other\\n"
    "- docs: update quickstart examples"
)
assert actual == expected, actual
"""
                ),
            },
        ),
        (
            "08-inventory-restock",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Warehouse Inventory Restock\n\n"
                    "Read `docs/warehouse_policy.md` and `data/inventory.csv`, then fix `restock.py` so running "
                    "`python3 restock.py` writes `restock_order.json`.\n"
                ),
                "workdir/docs/warehouse_policy.md": (
                    "# Warehouse Restock Policy\n\n"
                    "- Compute `available = on_hand + incoming`.\n"
                    "- Only reorder SKUs where `available < reorder_point`.\n"
                    "- Order enough units to reach `target_stock` (`needed = target_stock - available`), rounded UP to the nearest multiple of `pack_size`.\n"
                    "- Write `restock_order.json` as an object mapping `sku` to `order_qty` (int) for reordered SKUs only.\n"
                ),
                "workdir/data/inventory.csv": (
                    "sku,on_hand,incoming,reorder_point,target_stock,pack_size\n"
                    "SKU-A,10,5,20,40,12\n"
                    "SKU-B,15,10,20,40,10\n"
                    "SKU-C,3,0,10,25,6\n"
                    "SKU-D,20,0,20,30,5\n"
                ),
                "workdir/restock.py": (
                    "import csv\n"
                    "import json\n"
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    "    order: dict[str, int] = {}\n"
                    '    with Path("data/inventory.csv").open(newline="", encoding="utf-8") as handle:\n'
                    "        for row in csv.DictReader(handle):\n"
                    '            on_hand = int(row["on_hand"])\n'
                    '            reorder_point = int(row["reorder_point"])\n'
                    '            target = int(row["target_stock"])\n'
                    "            if on_hand <= reorder_point:\n"
                    '                order[row["sku"]] = target - on_hand\n'
                    '    Path("restock_order.json").write_text(json.dumps(order, indent=2), encoding="utf-8")\n\n\n'
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import json
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/restock.py"], cwd="/workspace", check=True)
data = json.loads(Path("/workspace/restock_order.json").read_text(encoding="utf-8"))
assert data == {"SKU-A": 36, "SKU-C": 24}, data
"""
                ),
            },
        ),
        (
            "09-text-redactor",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Support Ticket PII Redactor\n\n"
                    "Read `docs/redaction_policy.md` and `docs/support_ticket.txt`, then fix `redact.py` so running "
                    "`python3 redact.py` writes `redacted_ticket.txt`.\n"
                ),
                "workdir/docs/redaction_policy.md": (
                    "# PII Redaction Policy\n\n"
                    "Replace sensitive tokens in `docs/support_ticket.txt` and write the result to `redacted_ticket.txt`:\n"
                    "- Email addresses -> `[EMAIL]`\n"
                    "- US phone numbers in `XXX-XXX-XXXX` format -> `[PHONE]`\n"
                    "- Account IDs matching `ACCT-` followed by 4 digits -> `[ACCOUNT]`\n"
                    "- Leave all other text and whitespace unchanged.\n"
                ),
                "workdir/docs/support_ticket.txt": (
                    "Customer: Dana Lee (dana.lee@example.org)\n"
                    "Phone: 415-555-0199\n"
                    "Account: ACCT-4821\n"
                    "Notes: Unable to download receipt #90210; backup contact ops+alerts@company.io.\n"
                ),
                "workdir/redact.py": (
                    "import re\n"
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    '    text = Path("docs/support_ticket.txt").read_text(encoding="utf-8")\n'
                    '    text = re.sub(r"[A-Za-z0-9._-]+@[A-Za-z0-9.-]+", "[EMAIL]", text)\n'
                    '    Path("redacted_ticket.txt").write_text(text, encoding="utf-8")\n\n\n'
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/redact.py"], cwd="/workspace", check=True)
actual = Path("/workspace/redacted_ticket.txt").read_text(encoding="utf-8")
expected = (
    "Customer: Dana Lee ([EMAIL])\\n"
    "Phone: [PHONE]\\n"
    "Account: [ACCOUNT]\\n"
    "Notes: Unable to download receipt #90210; backup contact [EMAIL].\\n"
)
assert actual == expected, actual
"""
                ),
            },
        ),
        (
            "10-metrics-rollup",
            {
                "task.toml": _TASK_TOML,
                "instruction.md": (
                    "# Daily Metrics Rollup\n\n"
                    "Read `docs/kpi_definitions.md` and `data/daily_metrics.csv`, then fix `rollup.py` so running "
                    "`python3 rollup.py` writes `kpi_report.json`.\n"
                ),
                "workdir/docs/kpi_definitions.md": (
                    "# KPI Definitions\n\n"
                    "- Ignore rows where `visits` is `0`.\n"
                    "- `total_visits`: sum of `visits` across included days.\n"
                    "- `total_signups`: sum of `signups` across included days.\n"
                    "- `conversion_rate`: `total_signups / total_visits`, rounded to 4 decimal places.\n"
                    "- `best_day`: the `date` with the highest daily conversion rate (`signups / visits`).\n"
                    "- Write these four fields to `kpi_report.json`.\n"
                ),
                "workdir/data/daily_metrics.csv": (
                    "date,visits,signups\n"
                    "2026-03-01,200,10\n"
                    "2026-03-02,0,0\n"
                    "2026-03-03,250,20\n"
                    "2026-03-04,350,21\n"
                    "2026-03-05,200,12\n"
                ),
                "workdir/rollup.py": (
                    "import csv\n"
                    "import json\n"
                    "from pathlib import Path\n\n\n"
                    "def main() -> None:\n"
                    "    visits = 0\n"
                    "    signups = 0\n"
                    '    with Path("data/daily_metrics.csv").open(newline="", encoding="utf-8") as handle:\n'
                    "        for row in csv.DictReader(handle):\n"
                    '            visits += int(row["visits"])\n'
                    '            signups += int(row["signups"])\n'
                    '    Path("kpi_report.json").write_text(\n'
                    '        json.dumps({"total_visits": visits, "total_signups": signups}, indent=2),\n'
                    '        encoding="utf-8",\n'
                    "    )\n\n\n"
                    'if __name__ == "__main__":\n'
                    "    main()\n"
                ),
                "tests/test.sh": _test_script(
                    """
import json
import subprocess
from pathlib import Path

subprocess.run(["python3", "/workspace/rollup.py"], cwd="/workspace", check=True)
data = json.loads(Path("/workspace/kpi_report.json").read_text(encoding="utf-8"))
assert data == {
    "total_visits": 1000,
    "total_signups": 63,
    "conversion_rate": 0.063,
    "best_day": "2026-03-03",
}, data
"""
                ),
            },
        ),
    )


def _build_archive(files: Mapping[str, str]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in sorted(files.items()):
            info = zipfile.ZipInfo(name, date_time=_ZIP_TIMESTAMP)
            info.compress_type = zipfile.ZIP_DEFLATED
            mode = 0o755 if name.endswith(".sh") else 0o644
            info.external_attr = (stat.S_IFREG | mode) << 16
            archive.writestr(info, content.encode("utf-8"))
    return buffer.getvalue()


@cache
def starter_task_archives() -> tuple[StarterTaskArchive, ...]:
    archives: list[StarterTaskArchive] = []
    for task_id, files in _starter_task_files():
        payload = _build_archive(files)
        with zipfile.ZipFile(io.BytesIO(payload)) as reader:
            digest = archive_digest(reader)
        archives.append(StarterTaskArchive(task_id=task_id, digest=digest, archive=payload, size_bytes=len(payload)))
    return tuple(archives)
