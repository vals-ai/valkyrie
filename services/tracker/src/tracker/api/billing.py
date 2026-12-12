import asyncio
from uuid import UUID

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from tracker import config
from tracker.api.admin import is_staff_email
from tracker.auth import descope
from tracker.auth.descope import is_org_admin
from tracker.auth.identity import RequestIdentity, get_current_identity

router = APIRouter(prefix="/billing")


class BillingOrg(BaseModel):
    org_id: UUID
    billing_admin: bool = Field(description="Whether the caller may change how the organization pays.")
    org_console: bool = Field(description="Whether the organization usage console is open to the caller.")
    user_id: str | None = Field(default=None, description="Authenticated Descope user ID when present.")


async def is_billing_admin(identity: RequestIdentity) -> bool:
    return await is_org_admin(identity.user_id, identity.org.name)


async def org_console_open(identity: RequestIdentity) -> bool:
    if config.ORG_CONSOLE_ENABLED:
        return True
    email = identity.email
    if email is None and identity.user_id is not None:
        email = (await asyncio.to_thread(descope.load_user_profile, identity.user_id)).email
    return is_staff_email(email)


async def _billing_org(identity: RequestIdentity) -> BillingOrg:
    return BillingOrg(
        org_id=identity.org.id,
        billing_admin=identity.access_key_id is None and await is_billing_admin(identity),
        org_console=await org_console_open(identity),
        user_id=identity.user_id,
    )


@router.get(
    "/org",
    response_model=BillingOrg,
    description="Return the caller's organization and whether they may change how it pays.",
)
async def read_billing_org(identity: RequestIdentity = Depends(get_current_identity)) -> BillingOrg:
    return await _billing_org(identity)


@router.post(
    "/org",
    response_model=BillingOrg,
    description="Return the caller's organization and whether they may change how it pays. "
    "Write checks such as the request origin apply.",
)
async def change_billing_org(identity: RequestIdentity = Depends(get_current_identity)) -> BillingOrg:
    return await _billing_org(identity)
