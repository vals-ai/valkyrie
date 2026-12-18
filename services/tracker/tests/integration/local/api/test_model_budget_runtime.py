from collections.abc import Callable
from datetime import UTC, timedelta
from functools import partial
from uuid import UUID, uuid4

import pytest
from sqlmodel import Session

from tests.integration.local.conftest import BudgetPolicyServer
from tracker.database.models import Benchmark, Task
from tracker.domain import TaskStatus
from tracker.executor.control_protocol import PhaseRef, TaskRef
from tracker.executor.control_queue import task_attempt_id
from tracker.executor.control_tasks import SandboxLink, TaskControl
from tracker.types import ModelBudgetDispatchScope, ModelBudgetGrantBinding, ModelBudgetGrantHandoff


@pytest.mark.description("A sandbox link makes the current build phase visible again after its Budget grant changes.")
async def test_witness_refreshes_generation(
    control_postgres_session: Session,
    budget_task: tuple[Task, TaskControl],
    budget_scope: ModelBudgetDispatchScope,
    budget_policy_server: BudgetPolicyServer,
    probe_budget_locks: Callable[[UUID], None],
) -> None:
    task, control = budget_task
    binding = budget_scope.binding
    assert binding is not None
    attempt_id = task_attempt_id(task.id, task.started_at)
    phase = uuid4()
    task.status = TaskStatus.BUILDING
    task.build_phase_dispatch_id = task.model_budget_dispatch_id = control.ref.dispatch_id
    task.build_phase_token = phase
    task.model_budget_grant_generation = 1
    task.model_budget_grant_binding = ModelBudgetGrantBinding(
        attempt_id=attempt_id,
        model_key=binding.model_key,
        workload_key=binding.workload_key,
        gateway_source=binding.gateway_source,
        gateway_minter_id=str(binding.gateway_minter_id),
        handoff=ModelBudgetGrantHandoff(
            dispatch_id=control.ref.dispatch_id,
            valid_until=task.started_at.replace(tzinfo=UTC) + timedelta(hours=1),
            verified=True,
            phase_delivery="sealed",
        ),
    )
    control_postgres_session.commit()
    budget_policy_server.before_resolve = partial(probe_budget_locks, task.id)
    link = SandboxLink(
        control.ref.benchmark_id, "docker", attempt_id, task.id, PhaseRef(token=phase, runtime_witness=True)
    )

    await control.record_sandbox(link, "sandbox")
    assert budget_policy_server.locks_were_free is None
    assert (await control.monitor([task.task_id])).tasks[task.task_id].build_phase is not None
    assert budget_policy_server.locks_were_free is True

    task.model_budget_grant_generation = 2
    control_postgres_session.commit()
    assert (await control.monitor([task.task_id])).tasks[task.task_id].build_phase is None

    for _ in range(2):
        await control.record_sandbox(link, "sandbox")

        build_phase = (await control.monitor([task.task_id])).tasks[task.task_id].build_phase
        assert build_phase is not None and build_phase.token == phase


@pytest.mark.description(
    "Task monitoring reports Budget-controlled concurrency during a policy outage after task detail resolves the policy."
)
async def test_read_and_monitor_share_budget_policy(
    budget_task: tuple[Task, TaskControl], budget_policy_server: BudgetPolicyServer
) -> None:
    task, control = budget_task
    task_ref = TaskRef(org_id=task.org_id, task_row_id=task.id, task_id=task.task_id)
    assert (await control.read(task_ref)).benchmark.concurrency == 1

    budget_policy_server.available = False

    assert (await control.monitor([task.task_id])).concurrency == 1


@pytest.mark.description("Task detail and monitoring report a fixed concurrency cap without resolving Budget policy.")
async def test_read_and_monitor_skip_budget_for_fixed_concurrency(
    control_postgres_session: Session,
    budget_task: tuple[Task, TaskControl],
    budget_policy_server: BudgetPolicyServer,
) -> None:
    task, control = budget_task
    benchmark = control_postgres_session.get(Benchmark, task.benchmark)
    assert benchmark is not None
    benchmark.arguments = benchmark.arguments.model_copy(update={"use_default_concurrency": False, "concurrency": 5})
    control_postgres_session.commit()
    budget_policy_server.available = False
    budget_policy_server.before_resolve = lambda: None
    task_ref = TaskRef(org_id=task.org_id, task_row_id=task.id, task_id=task.task_id)

    detail = await control.read(task_ref)
    monitor = await control.monitor([task.task_id])

    assert detail.benchmark.concurrency == monitor.concurrency == 5
    assert budget_policy_server.locks_were_free is None
