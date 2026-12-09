import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from threading import Event, Thread
from uuid import UUID

from sqlmodel import Session

from tracker.database.models import Benchmark, RunVariant
from tracker.database.session import engine
from tracker.domain import FailurePhase, TaskStatus
from tracker.logging import get_logger
from tracker.repositories.run_group import ActiveTaskRow, RunGroupRepository
from tracker.types import LongRunningTask

logger = get_logger(__name__)

PHASE_DURATION_WINDOW = timedelta(days=30)
PHASE_DURATION_REFRESH_SECONDS = 3600.0
_TASK_PHASES = {
    TaskStatus.BUILDING: FailurePhase.SANDBOX,
    TaskStatus.IN_PROGRESS: FailurePhase.AGENT,
    TaskStatus.EVALUATING: FailurePhase.EVALUATION,
}


def variant_of(group_id: UUID, run: Benchmark) -> RunVariant:
    arguments = run.arguments.with_dataset_metadata()
    release = arguments.contract.agent_release
    settings = {
        **arguments.contract.model_dump(mode="json", include={"kwargs", "install_cmd", "run_cmd", "turns"}),
        "agent_configuration": {**release.prescribed_configuration, **release.overrides} if release else {},
        "task_ids": arguments.task_ids,
        "slice": arguments.slice_str,
        "sandbox_provider": arguments.sandbox_provider,
        "lambda_function": arguments.lambda_function,
        "benchmark_service": run.custom_benchmark_service,
    }
    variant = RunVariant(
        group_id=group_id,
        identity="",
        benchmark_name=run.name,
        dataset=arguments.dataset,
        dataset_version=arguments.dataset_version.id if arguments.dataset_version else None,
        agent_name=arguments.contract.name,
        agent_release_id=release.reference if release else None,
        model=arguments.contract.model,
        settings=settings,
    )
    identity = variant.model_dump(mode="json", exclude={"id", "group_id", "identity"})
    variant.identity = sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    return variant


def _phase_age(task: ActiveTaskRow, now: datetime) -> float:
    started = task.phase_started_at
    return max((now - started.replace(tzinfo=started.tzinfo or UTC)).total_seconds(), 0.0)


def long_running_tasks(
    repository: RunGroupRepository, org_id: UUID, group_id: UUID, *, limit: int
) -> list[LongRunningTask]:
    tasks = repository.active_tasks(group_id)
    usual = repository.phase_durations(org_id, sorted({task.benchmark_name for task in tasks}))
    now = datetime.now(UTC)
    slow = [
        LongRunningTask(
            run_id=task.run_id,
            task_id=task.task_id,
            benchmark_name=task.benchmark_name,
            phase=phase,
            phase_age_seconds=age,
            usual_p50_seconds=duration.p50_seconds,
            usual_p90_seconds=duration.p90_seconds,
        )
        for task in tasks
        if (duration := usual.get((task.benchmark_name, phase := _TASK_PHASES[task.status]))) is not None
        and (age := _phase_age(task, now)) > duration.p90_seconds
    ]
    return sorted(slow, key=lambda task: task.phase_age_seconds / max(task.usual_p90_seconds, 1.0), reverse=True)[
        :limit
    ]


def refresh_phase_durations() -> None:
    with Session(engine) as session:
        RunGroupRepository(session).refresh_phase_durations(datetime.now(UTC) - PHASE_DURATION_WINDOW)


def _refresh_loop(stop_event: Event, interval_seconds: float) -> None:
    while not stop_event.is_set():
        try:
            refresh_phase_durations()
        except Exception:
            logger.exception("Failed to refresh usual phase durations")
        stop_event.wait(interval_seconds)


class AutomaticPhaseDurations:
    def __init__(self, *, interval_seconds: float = PHASE_DURATION_REFRESH_SECONDS) -> None:
        self._stop_event = Event()
        self._thread = Thread(
            target=_refresh_loop,
            args=(self._stop_event, interval_seconds),
            name="phase-duration-refresh",
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._thread.join(5)
