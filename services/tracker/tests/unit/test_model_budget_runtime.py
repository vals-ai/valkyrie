from datetime import UTC, datetime
from uuid import uuid4

import pytest

from tests.factories import make_benchmark, make_task
from tracker.domain import TaskStatus
from tracker.executor.control_queue import task_attempt_id
from tracker.services.model_budgets import runtime as model_budget_runtime
from tracker.types import ModelBudgetGrantBinding, ModelBudgetGrantHandoff


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("Supported builds request runtime attestation outside legacy pools.")
@pytest.mark.parametrize("provider", ["docker", "daytona_v2"])
def test_supported_build_requests_witness_only_outside_legacy_pool(provider: str) -> None:
    benchmark = make_benchmark()
    benchmark.arguments = benchmark.arguments.model_copy(update={"sandbox_provider": provider})
    task = make_task(benchmark, "build", status=TaskStatus.BUILDING)
    task.model_budget_grant_generation = 1
    task.model_budget_grant_binding = ModelBudgetGrantBinding(
        attempt_id=task_attempt_id(task.id, task.started_at),
        model_key="test-model",
        workload_key="test-workload",
        gateway_source="dev",
        gateway_minter_id=str(uuid4()),
        handoff=ModelBudgetGrantHandoff(
            dispatch_id=uuid4(), valid_until=datetime(2026, 1, 1, tzinfo=UTC), verified=True, phase_delivery="sealed"
        ),
    )
    assert model_budget_runtime.runtime_witness_requested(benchmark, task)
    benchmark.arguments = benchmark.arguments.model_copy(update={"queue_pool_id": "legacy-pool"})
    assert not model_budget_runtime.runtime_witness_requested(benchmark, task)
