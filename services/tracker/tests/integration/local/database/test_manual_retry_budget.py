from datetime import UTC, datetime

import pytest
from sqlmodel import Session, col, select

from tests.factories import make_benchmark, make_task
from tracker.database.models import ErrorResult, Org
from tracker.domain import FailureCategory, RetryMode, TaskStatus
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.services.runs.retry import prepare_retry_state, reset_to_in_progress_status


@pytest.mark.description(
    "A manual retry starts a fresh budget of 3 automatic retries, and the earlier attempt's retry rows stay as history."
)
@pytest.mark.parametrize("retry_mode", [RetryMode.FROM_SCRATCH, RetryMode.AUTO])
def test_manual_retry_starts_a_fresh_auto_retry_budget(
    control_postgres_session: Session, retry_mode: RetryMode
) -> None:
    session = control_postgres_session
    benchmark = make_benchmark(session=session)
    task = make_task(benchmark, "task", status=TaskStatus.ERROR, started_at=datetime(2026, 9, 17, 12, tzinfo=UTC))
    session.add(task)
    session.commit()
    for number in range(3):
        session.add(
            ErrorResult(
                org_id=task.org_id,
                task=task.id,
                error_message=f"sandbox lost {number}",
                category=FailureCategory.INFRASTRUCTURE,
                retry_scheduled=True,
            )
        )
    session.commit()
    repository = BenchmarkRepository(session)
    assert repository.count_auto_retries(task.id) == 3
    org = session.get(Org, task.org_id)
    assert org is not None

    benchmark = repository.lock(org.id, benchmark.id)
    assert benchmark is not None
    state = prepare_retry_state(benchmark, session, True, [task.task_id], org, for_update=True)
    reset_to_in_progress_status(benchmark, session, state, retry_mode, org, [task.task_id])
    session.commit()

    assert repository.count_auto_retries(task.id) == 0
    session.add(
        ErrorResult(
            org_id=task.org_id,
            task=task.id,
            error_message="sandbox lost again",
            category=FailureCategory.INFRASTRUCTURE,
            retry_scheduled=True,
        )
    )
    session.commit()
    assert repository.count_auto_retries(task.id) == 1
    assert len(session.exec(select(ErrorResult).where(col(ErrorResult.task) == task.id)).all()) == 4
