from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlmodel import Session

from tests.factories import make_benchmark, make_task
from tracker.clients import model_budget as budget_client
from tracker.database.models import Task
from tracker.domain import TaskStatus
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.services.model_budgets.delivery import record_attempt_finish
from tracker.types import ModelBudgetBinding, ModelBudgetDispatchScope


@pytest.mark.description("A Budget-off finish records one outbox observation without depending on a successful write.")
@pytest.mark.parametrize("failed_write", [False, True])
def test_budget_off_finish(
    control_postgres_session: Session, monkeypatch: pytest.MonkeyPatch, failed_write: bool
) -> None:
    session = control_postgres_session
    benchmark = make_benchmark(session=session)
    started_at = datetime.now(UTC)
    task = make_task(benchmark, "task", status=TaskStatus.IN_PROGRESS, started_at=started_at)
    session.add(task)
    session.commit()
    task_id = task.id
    scope = ModelBudgetDispatchScope(
        selected_model="provider/model",
        agent_model=None,
        inference_settings_attested=True,
        binding=ModelBudgetBinding(
            model_key="provider/model",
            workload_key="workload:v1:tracker",
            gateway_source="dev",
            gateway_minter_id=uuid4(),
        ),
    )
    monkeypatch.setattr(budget_client, "budget_configured", lambda: True)
    if failed_write:

        def fail_record(repository: ModelBudgetRepository, *_: object) -> None:
            session.connection().execute(text("SELECT 1 / 0"))

        monkeypatch.setattr(ModelBudgetRepository, "record_finish", fail_record)
    task.status = TaskStatus.FINISHED
    record_attempt_finish(session, task, started_at, benchmark.name, scope)
    record_attempt_finish(session, task, started_at, benchmark.name, scope)
    session.commit()

    persisted = session.get(Task, task_id)
    assert persisted is not None and persisted.status == TaskStatus.FINISHED
    assert persisted.model_budget_grant_binding is None
    pending = [finish for row_id, finish in ModelBudgetRepository(session).pending_finishes() if row_id == task_id]
    if failed_write:
        assert pending == []
    else:
        [finish] = pending
        assert finish.startup_history is not None
        assert finish.startup_history.workload_key == "workload:v1:tracker"
        assert finish.startup_history.started_at == started_at
