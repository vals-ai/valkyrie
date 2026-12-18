from uuid import uuid4

import pytest

from tests.factories import make_benchmark, make_task
from tracker.domain import TaskStatus
from tracker.executor.control_task_api import _begin_direct_phase
from tracker.services.model_budgets.daytona import begin_daytona_create, offer_daytona_create, reopen_daytona_create


@pytest.mark.description("Reusing a Daytona build phase without a witness prevents later first-create authorization.")
def test_direct_phase_reuse_taints_reopened_daytona_offer() -> None:
    benchmark = make_benchmark()
    task = make_task(benchmark, "task", status=TaskStatus.BUILDING)
    phase = uuid4()
    task.build_phase_token = phase
    task.model_budget_grant_generation = 1
    offer_daytona_create(task, first_phase=True)
    assert begin_daytona_create(task, phase, worker_supports_witness=True)
    reopen_daytona_create(task, phase)

    reused = _begin_direct_phase(benchmark, task, new_build_phase=False, worker_supports_witness=True)

    assert not reused.runtime_witness
    assert not begin_daytona_create(task, phase, worker_supports_witness=True)
