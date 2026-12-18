from uuid import UUID

from tracker.database.models import Task
from tracker.executor.control_queue import task_attempt_id
from tracker.types import DaytonaCreateMarker


def _current_marker(task: Task) -> DaytonaCreateMarker | None:
    marker = task.daytona_create_marker
    if (
        marker is not None
        and marker.attempt_id == task_attempt_id(task.id, task.started_at)
        and marker.grant_generation == task.model_budget_grant_generation
    ):
        return marker
    return None


def offer_daytona_create(task: Task, *, first_phase: bool) -> None:
    attempt_id = task_attempt_id(task.id, task.started_at)
    marker = task.daytona_create_marker
    if marker is not None and marker.attempt_id == attempt_id:
        task.daytona_create_marker = marker.model_copy(update={"state": "tainted"})
    elif first_phase and task.model_budget_grant_generation == 1:
        task.daytona_create_marker = DaytonaCreateMarker(attempt_id=attempt_id, grant_generation=1, state="offered")


def begin_daytona_create(task: Task, phase_token: UUID, *, worker_supports_witness: bool) -> bool:
    marker = _current_marker(task)
    if marker is None:
        return False
    if worker_supports_witness and marker.state == "offered":
        task.daytona_create_marker = marker.model_copy(update={"state": "begun", "phase_token": phase_token})
        return True
    task.daytona_create_marker = marker.model_copy(update={"state": "tainted"})
    return False


def _begun_marker(task: Task, phase_token: UUID) -> DaytonaCreateMarker | None:
    marker = _current_marker(task)
    if marker is not None and marker.state == "begun" and marker.phase_token == phase_token:
        return marker
    return None


def daytona_first_create_begun(task: Task, phase_token: UUID) -> bool:
    return _begun_marker(task, phase_token) is not None


def reopen_daytona_create(task: Task, phase_token: UUID) -> None:
    marker = _begun_marker(task, phase_token)
    if marker is not None:
        task.daytona_create_marker = marker.model_copy(update={"state": "offered", "phase_token": None})


def taint_daytona_create(task: Task, phase_token: UUID) -> bool:
    marker = _current_marker(task)
    if (
        marker is None
        or marker.state == "tainted"
        or (marker.phase_token is not None and marker.phase_token != phase_token)
    ):
        return False
    task.daytona_create_marker = marker.model_copy(update={"state": "tainted"})
    return True


def settle_daytona_first_create(task: Task, phase_token: UUID, sandbox_id: str) -> bool:
    marker = _current_marker(task)
    if marker is None or marker.phase_token != phase_token:
        return False
    if marker.state == "begun":
        task.daytona_create_marker = marker.model_copy(update={"state": "settled", "sandbox_id": sandbox_id})
        return True
    if marker.state == "settled":
        if marker.sandbox_id == sandbox_id:
            return True
        taint_daytona_create(task, phase_token)
    return False
