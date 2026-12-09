from uuid import UUID

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from tracker.auth.descope import has_tenant_role, is_platform_org_admin
from tracker.auth.identity import RequestIdentity, get_current_identity
from tracker.config import DESCOPE_ORG_ADMIN_ROLE

router = APIRouter(prefix="/billing")


class BillingOrg(BaseModel):
    org_id: UUID
    billing_admin: bool = Field(description="Whether the caller may change how the organization pays.")


async def is_billing_admin(identity: RequestIdentity) -> bool:
    org_name = identity.org.name
    return await has_tenant_role(identity.user_id, org_name, DESCOPE_ORG_ADMIN_ROLE) or await is_platform_org_admin(
        identity.user_id, org_name
    )


async def _billing_org(identity: RequestIdentity) -> BillingOrg:
    return BillingOrg(org_id=identity.org.id, billing_admin=await is_billing_admin(identity))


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
