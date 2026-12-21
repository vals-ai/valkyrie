from __future__ import annotations

import asyncio
import logging
import os
from threading import Event, Thread

from pydantic import BaseModel, Field
from sqlmodel import Session

from tracker.auth import descope
from tracker.clients.model_gateway.machine import legacy_gateway_retired
from tracker.database.session import engine
from tracker.observability.metrics import incr
from tracker.repositories.advisory_lock import PostgresAdvisoryLock, personal_key_sweep_lock
from tracker.repositories.project import ProjectRepository
from tracker.types import PersonalKeyOwner

SWEEP_INTERVAL_SECONDS = 60.0
CHECK_FAILED_EVENT = "personal_key_owner_check_failed"
CHECK_FAILED_METRIC = "valkyrie.personal_key_sweep.check_failed"
PASS_FAILED_EVENT = "personal_key_sweep_failed"
PASS_FAILED_METRIC = "valkyrie.personal_key_sweep.pass_failed"
UNCONFIGURED_EVENT = "personal_key_sweep_without_login_lookup"
_SHUTDOWN_TIMEOUT_SECONDS = 5.0
_logger = logging.getLogger(__name__)


class UserTenant(BaseModel):
    tenantId: str


class DescopeUser(BaseModel, hide_input_in_errors=True):
    userId: str
    status: str
    userTenants: list[UserTenant]
    permissions: list[str] = Field(default_factory=list)


def personal_key_owner_sweep_enabled() -> bool:
    value = os.environ.get("PERSONAL_KEY_OWNER_SWEEP", "")
    if value not in ("", "false", "true"):
        raise ValueError("Set PERSONAL_KEY_OWNER_SWEEP to true or false.")
    return value != "false"


async def sweep_personal_key_owners(session: Session) -> None:
    projects = ProjectRepository(session)
    owners = projects.personal_key_owners()
    session.commit()
    eligibility: dict[tuple[str | None, str], bool] = {}
    for owner in owners:
        try:
            identity = (owner.owner_issuer, owner.owner_subject)
            if identity not in eligibility:
                eligibility[identity] = await _eligible(owner)
            projects.record_owner_eligibility(owner, eligibility[identity])
        except Exception:
            _logger.exception(
                CHECK_FAILED_EVENT, extra={"event": CHECK_FAILED_EVENT, "org_id": str(owner.org_id), "suspended": False}
            )
            incr(CHECK_FAILED_METRIC, tags={"suspended": False})


async def _eligible(owner: PersonalKeyOwner) -> bool:
    tenant = os.environ["DESCOPE_ORGANIZATION_ID"]
    if not tenant or not owner.owner_issuer or owner.owner_issuer != os.environ["DESCOPE_EXPECTED_ISSUER"]:
        raise ValueError("Missing company tenant or mismatched Descope issuer")
    raw = await descope.live_personal_key_owner(owner.owner_subject)
    if raw is None:
        return False
    user = DescopeUser.model_validate(raw)
    if user.userId != owner.owner_subject:
        raise ValueError("Descope returned a different human identity")
    return user.status == "enabled" and any(item.tenantId == tenant for item in user.userTenants)


async def sweep_personal_key_owners_as_leader(leader: PostgresAdvisoryLock, session: Session) -> bool:
    if not await leader.still_held() and not await leader.acquire():
        return False
    await sweep_personal_key_owners(session)
    return True


def run_personal_key_sweep_loop(stop_event: Event, *, interval_seconds: float = SWEEP_INTERVAL_SECONDS) -> None:
    leader = personal_key_sweep_lock(engine)
    try:
        while not stop_event.is_set():
            try:
                with Session(engine) as session:
                    _ = asyncio.run(sweep_personal_key_owners_as_leader(leader, session))
            except Exception:
                _logger.exception(PASS_FAILED_EVENT, extra={"event": PASS_FAILED_EVENT})
                incr(PASS_FAILED_METRIC)
            stop_event.wait(interval_seconds)
    finally:
        asyncio.run(leader.release())


class AutomaticPersonalKeySweep:
    def __init__(self, *, interval_seconds: float = SWEEP_INTERVAL_SECONDS) -> None:
        self._stop_event = Event()
        self._thread = Thread(
            target=run_personal_key_sweep_loop,
            args=(self._stop_event,),
            kwargs={"interval_seconds": interval_seconds},
            name="personal-key-sweep",
            daemon=True,
        )

    def start(self) -> None:
        if not legacy_gateway_retired() or not personal_key_owner_sweep_enabled():
            return
        if not descope.personal_key_owner_lookup_configured():
            _logger.error(UNCONFIGURED_EVENT, extra={"event": UNCONFIGURED_EVENT})
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread.is_alive():
            self._thread.join(_SHUTDOWN_TIMEOUT_SECONDS)
