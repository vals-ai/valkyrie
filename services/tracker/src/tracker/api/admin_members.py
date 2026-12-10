import asyncio
import itertools
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from typing import Annotated, Any

from cachetools import TTLCache
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from tracker.api.admin import REPORTING_ZONE, STAFF_ONLY, StaffLogin, is_staff_email
from tracker.auth.descope import descope_call, descope_management
from tracker.types import ErrorMessage

router = APIRouter(prefix="/admin/members", tags=["admin"])

MEMBERS_TTL_SECONDS = 600
USERS_PAGE_SIZE = 500
TOP_ORGANIZATIONS = 10
UNAVAILABLE = {"model": ErrorMessage, "description": "Descope is not configured or could not be reached."}


class MemberWeek(BaseModel):
    week_start: date
    new_members: int
    total_members: int


class MemberOrganization(BaseModel):
    id: str
    name: str
    members: int


class AdminMembersResponse(BaseModel):
    generated_at: datetime
    total_members: int
    staff_members: int
    organizations: int
    organizations_with_members: int
    weeks: list[MemberWeek]
    top_organizations: list[MemberOrganization]


members_cache = TTLCache[int, AdminMembersResponse](maxsize=4, ttl=MEMBERS_TTL_SECONDS)


def _load_directory(management: Any) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    users: list[dict[str, Any]] = []
    for page in itertools.count():
        batch: list[dict[str, Any]] = management.user.search_all(limit=USERS_PAGE_SIZE, page=page).get("users") or []
        users.extend(batch)
        if len(batch) < USERS_PAGE_SIZE:
            break
    return users, management.tenant.load_all().get("tenants") or []


def _joined(user: dict[str, Any]) -> date:
    return datetime.fromtimestamp(user.get("createdTime") or 0, UTC).astimezone(REPORTING_ZONE).date()


def build_members(
    users: list[dict[str, Any]], tenants: list[dict[str, Any]], weeks: int, now: datetime
) -> AdminMembersResponse:
    members = [user for user in users if user.get("status") != "disabled" and user.get("userTenants")]
    per_tenant = Counter(tenant["tenantId"] for user in members for tenant in user["userTenants"])
    joined = sorted(_joined(user) for user in members)
    today = now.astimezone(REPORTING_ZONE).date()
    starts = [today - timedelta(days=today.weekday() + 7 * back) for back in reversed(range(weeks))]
    ranked = sorted(tenants, key=lambda tenant: (-per_tenant[tenant["id"]], tenant.get("name") or tenant["id"]))
    return AdminMembersResponse(
        generated_at=now,
        total_members=len(members),
        staff_members=sum(is_staff_email(user.get("email")) for user in members),
        organizations=len(tenants),
        organizations_with_members=sum(per_tenant[tenant["id"]] > 0 for tenant in tenants),
        weeks=[
            MemberWeek(
                week_start=start,
                new_members=sum(start <= day < start + timedelta(days=7) for day in joined),
                total_members=sum(day < start + timedelta(days=7) for day in joined),
            )
            for start in starts
        ],
        top_organizations=[
            MemberOrganization(
                id=tenant["id"], name=tenant.get("name") or tenant["id"], members=per_tenant[tenant["id"]]
            )
            for tenant in ranked[:TOP_ORGANIZATIONS]
            if per_tenant[tenant["id"]]
        ],
    )


@router.get(
    "",
    response_model=AdminMembersResponse,
    responses={404: STAFF_ONLY, 503: UNAVAILABLE},
    description=(
        "Return Descope member totals, weekly member growth over the last `weeks` weeks, "
        "and how many organizations have members."
    ),
)
async def admin_members(
    _login: StaffLogin,
    weeks: Annotated[int, Query(ge=1, le=52, description="Number of trailing weeks of member growth.")] = 12,
) -> AdminMembersResponse:
    cached = members_cache.get(weeks)
    if cached is None:
        management = descope_management()
        if management is None:
            raise HTTPException(status_code=503, detail="Descope is not configured")
        with descope_call("load organization members"):
            users, tenants = await asyncio.to_thread(_load_directory, management)
        cached = members_cache[weeks] = build_members(users, tenants, weeks, datetime.now(UTC))
    return cached
