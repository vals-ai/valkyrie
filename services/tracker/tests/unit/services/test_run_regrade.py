from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlmodel import Session

from tests.factories import make_benchmark
from tracker.auth.identity import RequestIdentity
from tracker.database.models import Org, Task
from tracker.domain import BenchmarkStatus, TaskStatus
from tracker.services.datasets.artifacts import SAVED_ARTIFACTS_RUN
from tracker.services.datasets.ref import HostedDataset
from tracker.services.runs.regrade import regrade_run, regrade_tasks

STARTED_AT = datetime(2026, 11, 21, tzinfo=UTC)


@pytest.mark.description("Regrades preserve the source concurrency mode only when no explicit cap is requested.")
@pytest.mark.parametrize(("concurrency", "expected"), [(None, (5, True)), (5, (5, False)), (3, (3, False))])
def test_regrade_concurrency(concurrency: int | None, expected: tuple[int, bool]) -> None:
    source = make_benchmark(concurrency=5)
    source.arguments = source.arguments.model_copy(update={"use_default_concurrency": True})

    run = regrade_run(source, regrade_tasks([]), RequestIdentity(org=None), concurrency=concurrency)

    assert (run.arguments.concurrency, run.arguments.use_default_concurrency) == expected


def task(
    task_id: str,
    status: TaskStatus,
    *,
    evaluation_phase_token: UUID | None = None,
    eval_resume_state: dict[str, Any] | None = None,
) -> Task:
    return Task(
        org_id=uuid4(),
        benchmark=uuid4(),
        task_id=task_id,
        status=status,
        started_at=STARTED_AT,
        evaluation_phase_token=evaluation_phase_token,
        eval_resume_state=eval_resume_state,
    )


@pytest.mark.description(
    "A dataset run's regrade copies the tasks that reached grading and points them at its artifacts."
)
class TestDatasetRegrade:
    @pytest.mark.description(
        "Finished tasks and those that failed while grading are regraded, and the rest are skipped."
    )
    def test_tasks_that_reached_grading_are_regraded(self) -> None:
        source_run = uuid4()
        earlier = {SAVED_ARTIFACTS_RUN: str(uuid4())}

        tasks = regrade_tasks(
            [
                task("graded", TaskStatus.FINISHED),
                task("failed-grading", TaskStatus.ERROR, evaluation_phase_token=uuid4()),
                task("failed-agent", TaskStatus.ERROR),
                task("regraded-before", TaskStatus.ERROR, eval_resume_state=earlier),
            ],
            source_run,
        )

        assert tasks.eval_resume_states == {
            "graded": {SAVED_ARTIFACTS_RUN: str(source_run)},
            "failed-grading": {SAVED_ARTIFACTS_RUN: str(source_run)},
            "regraded-before": earlier,
        }
        assert tasks.skipped_task_ids == ["failed-agent"]

    @pytest.mark.description("A benchmark service run's regrade copies only tasks that saved evaluation state.")
    def test_a_service_run_copies_only_saved_states(self) -> None:
        tasks = regrade_tasks([task("graded", TaskStatus.FINISHED)])

        assert (tasks.eval_resume_states, tasks.skipped_task_ids) == ({}, ["graded"])

    @pytest.mark.description("Regrading a run with an out-of-range saved concurrency uses the normal run default.")
    def test_legacy_concurrency(self, database_session: Session) -> None:
        source = make_benchmark(status=BenchmarkStatus.FINISHED)
        source.arguments = source.arguments.model_copy(update={"concurrency": 2**63})
        database_session.add(source)
        database_session.commit()
        database_session.refresh(source)
        org = database_session.get(Org, source.org_id)
        assert org is not None

        run = regrade_run(
            source,
            regrade_tasks([task("graded", TaskStatus.FINISHED)], source.id),
            RequestIdentity(org=org),
        )

        assert run.arguments.concurrency == run.managed_start_benchmark_request().concurrency == 5

    @pytest.mark.description("The new run takes its benchmark, dataset and version from the pinned dataset.")
    def test_the_new_run_takes_the_pinned_dataset(self) -> None:
        source = make_benchmark(
            "ioi",
            status=BenchmarkStatus.FINISHED,
            dataset_ref=HostedDataset(benchmark="ioi", dataset="2024", dataset_id=uuid4(), revision=1),
        )
        target = HostedDataset(benchmark="ioi-fixed", dataset="2024", dataset_id=uuid4(), revision=2)

        run = regrade_run(
            source,
            regrade_tasks([task("graded", TaskStatus.FINISHED)], source.id),
            RequestIdentity(org=None),
            dataset_ref=target,
        )

        shown = run.arguments.with_dataset_metadata()
        assert run.name == "ioi-fixed"
        assert run.arguments.dataset_ref == target
        assert (run.arguments.dataset, run.arguments.dataset_version) == (None, None)
        assert shown.dataset_version is not None
        assert (shown.dataset, shown.dataset_version.id) == ("2024", "ioi-fixed/2024@2")
        assert run.arguments.task_ids == ["graded"]
