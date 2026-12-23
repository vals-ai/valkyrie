from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from valkyrie.sdk.models import FailureCategory, SingleTaskResponse, TaskSummary


_EXECUTION_LABELS = {
    "COMPLETED": "Completed",
    "TIMEOUT": "Timed out",
    "OS_KILLED": "Killed",
    "FAILED": "Generation failed",
    "STOPPED": "Stopped",
}
_GRADING_LABELS = {
    "GRADED": "Graded",
    "GRADING": "Grading",
    "FAILED": "Grading failed",
    "NOT_GRADED": "Not graded",
}


def task_outcome_text(task: TaskSummary | SingleTaskResponse) -> str:
    parts: list[str] = []
    if task.execution_outcome:
        parts.append(_EXECUTION_LABELS[task.execution_outcome])
    if task.grading_outcome:
        parts.append(_GRADING_LABELS[task.grading_outcome])
    if task.score is not None:
        parts.append(f"{task.score:.2f}")
    return " · ".join(parts)


def ago(moment: datetime, now: datetime, *, compact: bool = False) -> str:
    seconds = max(int((now - moment).total_seconds()), 0)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h" if compact else f"{seconds // 3600}h {seconds % 3600 // 60:02}m"
    return f"{seconds // 86400}d"


def terminal_safe(value: str, *, preserve_newlines: bool) -> str:
    escaped: list[str] = []
    for character in value:
        if character == "\n" and preserve_newlines:
            escaped.append(character)
        elif character == "\t":
            escaped.append("    ")
        elif character.isprintable():
            escaped.append(character)
        else:
            escaped.append(character.encode("unicode_escape").decode("ascii"))

    return "".join(escaped)


def group_task_errors(
    task_errors: Mapping[str, str],
    task_failure_categories: Mapping[str, FailureCategory] | None = None,
) -> list[tuple[FailureCategory | None, str, tuple[str, ...]]]:
    categories = task_failure_categories or {}
    grouped: defaultdict[tuple[FailureCategory | None, str], list[str]] = defaultdict(list)
    for task_id, message in task_errors.items():
        grouped[(categories.get(task_id), message)].append(task_id)

    groups = [(category, message, tuple(sorted(task_ids))) for (category, message), task_ids in grouped.items()]
    return sorted(groups, key=lambda group: (-len(group[2]), group[2][0]))
