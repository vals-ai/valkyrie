from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime
from functools import partial
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from benchmark_service import ResourceCapacity, Sandbox, SandboxCapacity, SandboxReservationDemand

from tracker.executor.control_protocol import AttemptRef, PhaseRef
from tracker.executor.control_queue import (
    QueueBuildResponse,
    QueueClaimResponse,
    QueueStateResponse,
    queue_pool_id,
    reserved_queue_pool_id,
)
from tracker.sandbox import SandboxCreationState
from tracker.scheduler import admission, store


@pytest.mark.parametrize("reserved", [True, False], ids=["reserved", "legacy"])
@pytest.mark.description(
    "A queued worker waits for its build phase before creating a sandbox and publishes the phase after creation."
)
async def test_claim_phase_surrounds_sandbox_creation(reserved: bool) -> None:
    phase = PhaseRef(token=uuid4())
    attempt = AttemptRef(
        org_id=uuid4(), task_row_id=uuid4(), task_id="queued", started_at=datetime(2026, 7, 27, tzinfo=UTC)
    )
    provider = Mock()
    provider.check_admission = AsyncMock(return_value=True)
    provider.reservable_demand = AsyncMock(
        return_value=SandboxReservationDemand(
            target_id="region-a",
            sandbox_class="sysbox",
            vcpu=1,
            memory=2,
            disk=3,
            gpu=0,
        )
    )
    pool_id = reserved_queue_pool_id(queue_pool_id("pool")) if reserved else queue_pool_id("pool")
    remaining_claims = iter([False, True])
    prepared: set[UUID] = set()
    granted = False
    sandbox_exists = False
    worker_phase: PhaseRef | None = None
    published = False
    released = False

    async def prepare(_pool: str, preparing: AttemptRef, *_args: object) -> None:
        prepared.add(preparing.task_row_id)

    async def clear(_pool: str, preparing: AttemptRef) -> None:
        prepared.remove(preparing.task_row_id)

    async def state(_pool: str, checking: AttemptRef) -> QueueStateResponse:
        return QueueStateResponse(
            status="BUILDING" if checking.task_row_id in prepared else "PENDING", readiness_requested_at=None
        )

    async def claim(operation: str, pool: str, claiming: AttemptRef) -> QueueClaimResponse:
        nonlocal granted
        if (
            pool != pool_id
            or claiming != attempt
            or operation != ("accept" if reserved else "claim")
            or (reserved and claiming.task_row_id not in prepared)
        ):
            return QueueClaimResponse(phase=None, waiting=False)
        granted = next(remaining_claims)

        return QueueClaimResponse(phase=phase if granted else None, waiting=not granted)

    async def build(action: str, pool: str, claiming: AttemptRef, completed: PhaseRef) -> QueueBuildResponse:
        nonlocal published
        published = sandbox_exists and (action, pool, claiming, completed) == ("queue-finish", pool_id, attempt, phase)

        return QueueBuildResponse(started=published)

    control = Mock(
        eligibility=AsyncMock(return_value=True),
        state=state,
        prepare=prepare,
        claim=partial(claim, "claim"),
        accept=partial(claim, "accept"),
        build=build,
        clear=clear,
    )
    context = admission.SandboxQueueContext(
        provider=provider,
        pool_id=pool_id,
        control=control,
        poll_interval_seconds=0,
    )
    sandbox = Mock(spec=Sandbox)

    @asynccontextmanager
    async def create() -> AsyncGenerator[Sandbox, None]:
        nonlocal sandbox_exists
        assert granted and worker_phase == phase
        sandbox_exists = True
        try:
            yield sandbox
        finally:
            sandbox_exists = False

    def adopt_phase(claimed: PhaseRef) -> None:
        nonlocal worker_phase
        worker_phase = claimed

    def release_phase(started: bool) -> None:
        nonlocal released
        assert published and started
        released = True

    async with AsyncExitStack() as stack, AsyncExitStack() as preparation_stack:
        await preparation_stack.enter_async_context(context.preparation_slots)
        result = await admission.enter_queued_sandbox(
            stack=stack,
            context=context,
            attempt=attempt,
            source=Mock(),
            resources=Mock(),
            creation_state=SandboxCreationState(cleanup_pending=False),
            create=create,
            preparation_stack=preparation_stack,
            on_phase_claimed=adopt_phase,
            on_phase_released=release_phase,
            on_phase_abandon=lambda _phase: None,
        )
        assert result is sandbox
        assert sandbox_exists and released

    assert not sandbox_exists
    assert not prepared


@pytest.mark.description("Zero-charge resource dimensions do not block otherwise fitting CPU or GPU work.")
@pytest.mark.parametrize("gpu_work", [False, True], ids=["cpu", "gpu"])
def test_unrelated_quota_exhaustion_does_not_block_zero_charge_dimensions(gpu_work: bool) -> None:
    demand = SandboxReservationDemand(
        target_id="region-a",
        sandbox_class="sysbox",
        vcpu=0 if gpu_work else 1,
        memory=0 if gpu_work else 2,
        disk=0 if gpu_work else 3,
        gpu=1 if gpu_work else 0,
    )
    capacity = SandboxCapacity(
        cpu=ResourceCapacity(total=8, used=8 if gpu_work else 0),
        memory=ResourceCapacity(total=16, used=16 if gpu_work else 0),
        disk=ResourceCapacity(total=24, used=24 if gpu_work else 0),
        gpu=ResourceCapacity(total=1, used=0 if gpu_work else 1),
    )
    held = store.ActiveReservations(
        count=1,
        vcpu=8 if gpu_work else 0,
        memory=16 if gpu_work else 0,
        disk=24 if gpu_work else 0,
        gpu=0 if gpu_work else 1,
    )

    assert store.fits_in_capacity(demand, capacity, held)
