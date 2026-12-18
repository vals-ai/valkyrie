from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from hmac import compare_digest
from typing import Literal, TypeVar
from uuid import UUID

from fastapi import HTTPException, Request
from pydantic import BaseModel
from sqlmodel import Session

from executor_protocol import ExecutorDispatchStatus
from tracker.database.models import (
    Benchmark,
    ExecutorAdmission,
    ExecutorDispatch,
    Task,
)
from tracker.exceptions import ExecutionAuthorityRevoked
from tracker.executor.control_protocol import MAINTENANCE_ADMISSION_PAUSED, DispatchRef, PhaseRef
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.services.model_budgets.delivery import grant_handoff_pending

ResponseT = TypeVar("ResponseT", bound=BaseModel)


def complete_response(session: Session, response: ResponseT) -> ResponseT:
    session.rollback()
    return response


def park_new_build_admission(admission: ExecutorAdmission) -> None:
    if admission.maintenance_target_sha is not None:
        raise HTTPException(
            status_code=423,
            detail={"code": MAINTENANCE_ADMISSION_PAUSED, "message": "New build admission is parked"},
        )


def dispatch_storage_time(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None)


def dispatch_is_live(dispatch: ExecutorDispatch, clock_timestamp: Callable[[], datetime]) -> bool:
    return dispatch.status == ExecutorDispatchStatus.RUNNING and (
        dispatch.ecs_task_arn is not None
        or (
            dispatch.lease_expires_at is not None
            and dispatch.lease_expires_at > dispatch_storage_time(clock_timestamp())
        )
    )


@dataclass(frozen=True)
class Invocation:
    dispatch_id: UUID
    invocation_key: str


def invocation_digest(key: str) -> bytes:
    return sha256(key.encode()).digest()


def authenticated_invocation(request: Request) -> Invocation:
    dispatch_id = request.headers.get("X-Executor-Dispatch-ID")
    authorization = request.headers.get("Authorization")
    if dispatch_id is None or authorization is None or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401)
    try:
        return Invocation(UUID(dispatch_id), authorization.removeprefix("Bearer "))
    except ValueError as error:
        raise HTTPException(status_code=401) from error


def require_invocation_key(digest: bytes | None, invocation_key: str) -> None:
    if digest is None or not compare_digest(digest, invocation_digest(invocation_key)):
        raise HTTPException(status_code=403)


def verify_invocation(
    session: Session, invocation: Invocation, ref: DispatchRef, *, pool_id: str | None = None
) -> None:
    if invocation.dispatch_id != ref.dispatch_id:
        raise HTTPException(status_code=403)
    require_invocation_key(
        ExecutorDispatchRepository(session).invocation_key_digest(ref.dispatch_id, ref.benchmark_id, pool_id),
        invocation.invocation_key,
    )


def require_dispatch_owner(
    session: Session,
    dispatch_id: UUID,
    invocation_key: str,
    *,
    lock: bool,
    require_live: bool,
    shared: bool = False,
) -> ExecutorDispatch:
    repository = ExecutorDispatchRepository(session)
    dispatch = repository.lock(dispatch_id, shared=shared) if lock else repository.get_current(dispatch_id)
    if dispatch is None:
        raise HTTPException(status_code=403)
    require_invocation_key(dispatch.invocation_key_digest, invocation_key)
    if require_live and not dispatch_is_live(dispatch, repository.clock_timestamp):
        raise ExecutionAuthorityRevoked("Dispatch authority expired")
    return dispatch


def preview_dispatch_owner(
    session: Session, invocation: Invocation, ref: DispatchRef, *, live: bool = True
) -> ExecutorDispatch:
    if invocation.dispatch_id != ref.dispatch_id:
        raise HTTPException(status_code=403)
    dispatch = require_dispatch_owner(
        session, ref.dispatch_id, invocation.invocation_key, lock=False, require_live=live
    )
    if dispatch.benchmark_id != ref.benchmark_id:
        raise HTTPException(status_code=403)
    return dispatch


def require_task_phase_owner(
    dispatch_id: UUID,
    phase_ref: PhaseRef,
    *,
    scope: Literal["build", "evaluation"],
    task: Task,
) -> None:
    if (
        getattr(task, f"{scope}_phase_dispatch_id") != dispatch_id
        or getattr(task, f"{scope}_phase_token") != phase_ref.token
        or (scope == "build" and grant_handoff_pending(task))
    ):
        raise ExecutionAuthorityRevoked("Task phase authority changed")


def require_publication_phase_owner(
    dispatch_id: UUID,
    phase_ref: PhaseRef,
    *,
    benchmark: Benchmark,
) -> None:
    if benchmark.publication_phase_dispatch_id != dispatch_id or benchmark.publication_phase_token != phase_ref.token:
        raise ExecutionAuthorityRevoked("Publication authority changed")
