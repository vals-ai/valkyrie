import asyncio
import hmac
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID

import httpx
import sentry_sdk
from fastapi import APIRouter, Depends, Header, HTTPException, Response
from pydantic import AwareDatetime, BaseModel, Field
from sqlalchemy import Engine
from sqlmodel import Session

import tracker.config as config
from tracker.clients.model_gateway.machine import retry_after_seconds
from tracker.database.session import engine
from tracker.exceptions import GatewayUnavailableError
from tracker.logging import get_logger
from tracker.repositories.organization import OrganizationRepository, OrganizationRepositoryDependency
from tracker.repositories.project import ProjectRepositoryDependency
from tracker.repositories.run_hold import RunHoldRepositoryDependency
from tracker.repositories.wallet import WalletRepository
from tracker.secret_access import is_valsmith_org, may_use_shared_secrets
from tracker.services.costs import as_utc
from tracker.services.gateway.keys import sync_default_project_budget
from tracker.services.run_holds import held_now
from tracker.services.wallet.charges import charge_runs

logger = get_logger(__name__)

RECENT_RUNS = 50
_GATEWAY_COOLDOWN_SECONDS = 15.0
_GATEWAY_COOLDOWN_MAX_SECONDS = 30.0


@dataclass
class _GatewayCooldown:
    until: float = 0.0
    clock: Callable[[], float] = time.monotonic
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def is_open(self) -> bool:
        with self._lock:
            return self.clock() < self.until

    def trip(self, seconds: float) -> bool:
        with self._lock:
            now = self.clock()
            was_open = now < self.until
            self.until = max(self.until, now + seconds)
            return not was_open

    def reset(self) -> None:
        with self._lock:
            self.until = 0.0


_gateway_cooldown = _GatewayCooldown()


def _outage_cooldown_seconds(error: GatewayUnavailableError) -> float:
    cause = error.__cause__
    if isinstance(cause, httpx.HTTPStatusError):
        header_delay = retry_after_seconds(cause.response, maximum=_GATEWAY_COOLDOWN_MAX_SECONDS)
        if header_delay is not None:
            return max(header_delay, _GATEWAY_COOLDOWN_SECONDS)
    return _GATEWAY_COOLDOWN_SECONDS


def usage_export_caller(authorization: Annotated[str, Header()] = "") -> None:
    token = config.USAGE_EXPORT_TOKEN
    if not token or not hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode()):
        raise HTTPException(status_code=401, detail="Invalid usage export token")


router = APIRouter(prefix="/usage-export", include_in_schema=False, dependencies=[Depends(usage_export_caller)])


class ContactOrg(BaseModel):
    org_id: UUID
    name: str
    email: str
    since: datetime
    has_payment_method: bool = False


class ContactOrgs(BaseModel):
    orgs: list[ContactOrg]
    held_org_ids: list[UUID]


class UsageQuery(BaseModel):
    org_id: UUID
    since: AwareDatetime = Field(description="Runs that started before this moment are left out.")


class UsageRequest(BaseModel):
    orgs: list[UsageQuery]


class RunUsage(BaseModel):
    run_id: UUID
    run_name: str
    usd: Decimal
    updated_at: datetime


class OrgUsage(BaseModel):
    org_id: UUID
    name: str
    email: str | None
    internal: bool
    since: datetime
    total_usd: Decimal
    runs: list[RunUsage]


class UsageResponse(BaseModel):
    orgs: list[OrgUsage]
    unknown_org_ids: list[UUID]


class HoldRequest(BaseModel):
    reason: str = Field(min_length=1, max_length=500, description="Shown to callers whose run start is refused.")


class PaymentMethodRequest(BaseModel):
    has_payment_method: bool = Field(description="Whether the org has a saved payment method on file.")


class DefaultProjectBudgetRequest(BaseModel):
    budget_usd: Decimal = Field(gt=0, description="Cumulative funded wallet balance in USD for the default project.")


def usage_engine() -> Engine:
    return engine


@router.get(
    "/orgs",
    description="List the orgs with a usage contact, with each contact's email and start, and the orgs on hold.",
)
def contact_orgs(organizations: OrganizationRepositoryDependency, holds: RunHoldRepositoryDependency) -> ContactOrgs:
    return ContactOrgs(
        held_org_ids=holds.held_org_ids(),
        orgs=[
            ContactOrg(
                org_id=org.id,
                name=org.name,
                email=contact.email,
                since=as_utc(contact.started_at),
                has_payment_method=contact.has_payment_method,
            )
            for org, contact in organizations.billing_contacts()
            if not is_valsmith_org(org.name)
        ],
    )


async def _org_usage(
    bind: Engine, query: UsageQuery, now: datetime, *, skip_gateway: bool = False
) -> tuple[OrgUsage | None, bool]:
    with Session(bind, expire_on_commit=False) as session:
        organizations = OrganizationRepository(session)
        org = organizations.get(query.org_id)
        contact = organizations.billing_contact(query.org_id) if org is not None else None
    if org is None or is_valsmith_org(org.name):
        return None, False
    gateway_failed = False
    try:
        for run_id, error in (
            await charge_runs(bind, org, query.since, now, skip_gateway=skip_gateway or _gateway_cooldown.is_open())
        ).items():
            logger.error("Pricing a run failed", extra={"run_id": str(run_id)}, exc_info=error)
    except GatewayUnavailableError as error:
        gateway_failed = True
        if _gateway_cooldown.trip(_outage_cooldown_seconds(error)):
            logger.error("Pricing an org's runs failed", extra={"org_id": str(org.id)}, exc_info=error)
            sentry_sdk.capture_exception(error)
        else:
            logger.warning("Skipping Sentry capture during active Gateway outage", extra={"org_id": str(org.id)})
    except Exception as error:
        logger.error("Pricing an org's runs failed", extra={"org_id": str(org.id)}, exc_info=error)
        sentry_sdk.capture_exception(error)
    with Session(bind) as session:
        usage = WalletRepository(session)
        total_usd = usage.charged_usd(org.id)
        runs = usage.recent_run_charges(org.id, RECENT_RUNS)
    return (
        OrgUsage(
            org_id=org.id,
            name=org.name,
            email=contact.email if contact is not None else None,
            internal=may_use_shared_secrets(org.name),
            since=query.since,
            total_usd=total_usd,
            runs=[
                RunUsage(
                    run_id=run.run_id, run_name=run.run_name, usd=run.billed_usd, updated_at=as_utc(run.updated_at)
                )
                for run in runs
            ],
        ),
        gateway_failed,
    )


async def _export_usage(bind: Engine, queries: list[UsageQuery], now: datetime) -> UsageResponse:
    found: list[OrgUsage] = []
    unknown: list[UUID] = []
    gateway_down = False
    for query in queries:
        usage, gateway_failed = await _org_usage(bind, query, now, skip_gateway=gateway_down)
        gateway_down = gateway_down or gateway_failed
        if usage is None:
            unknown.append(query.org_id)
        else:
            found.append(usage)
    return UsageResponse(orgs=found, unknown_org_ids=unknown)


@router.post(
    "/usage",
    description="Price each org's runs since its start and return its all-time total with its newest runs. "
    "Orgs that don't exist are listed in `unknown_org_ids`.",
)
def org_usage(request: UsageRequest, bind: Annotated[Engine, Depends(usage_engine)]) -> UsageResponse:
    return asyncio.run(_export_usage(bind, request.orgs, held_now()))


@router.put(
    "/orgs/{org_id}/hold",
    status_code=204,
    description="Hold an org's runs. New runs are refused with the reason, and running runs are stopped.",
)
def hold_org(
    org_id: UUID,
    request: HoldRequest,
    organizations: OrganizationRepositoryDependency,
    holds: RunHoldRepositoryDependency,
) -> Response:
    if organizations.get(org_id) is None:
        raise HTTPException(status_code=404, detail="Organization not found")
    holds.hold(org_id, request.reason, held_now())
    return Response(status_code=204)


@router.delete("/orgs/{org_id}/hold", status_code=204, description="Release an org's run hold.")
def release_org(org_id: UUID, holds: RunHoldRepositoryDependency) -> Response:
    holds.release(org_id)
    return Response(status_code=204)


@router.put(
    "/orgs/{org_id}/payment-method",
    status_code=204,
    description="Record whether an org has a saved payment method.",
)
def set_org_payment_method(
    org_id: UUID,
    request: PaymentMethodRequest,
    organizations: OrganizationRepositoryDependency,
) -> Response:
    if not organizations.set_payment_method(org_id, request.has_payment_method):
        raise HTTPException(status_code=404, detail="Organization billing contact not found")
    return Response(status_code=204)


@router.put(
    "/orgs/{org_id}/default-project-budget",
    status_code=204,
    description="Provision the default project's Gateway key and sync its budget to the org's funded wallet total.",
)
def sync_org_default_project_budget(
    org_id: UUID,
    request: DefaultProjectBudgetRequest,
    organizations: OrganizationRepositoryDependency,
    projects: ProjectRepositoryDependency,
) -> Response:
    org = organizations.get(org_id)
    if org is None:
        raise HTTPException(status_code=404, detail="Organization not found")
    contact = organizations.billing_contact(org_id)
    _ = sync_default_project_budget(org, request.budget_usd, projects, contact.email if contact is not None else None)
    return Response(status_code=204)
