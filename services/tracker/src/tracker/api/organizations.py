from __future__ import annotations

import contextlib
import itertools
import re
import secrets
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field, StringConstraints
from sqlmodel import Session

from tracker import config
from tracker.api.usage_tokens import OptionalUsageTokenIssuerDependency, UsageTokenResponse
from tracker.auth.identity import (
    LoginIdentity,
    get_current_login,
    get_or_create_org,
    require_install_provisioning_client,
)
from tracker.auth.descope import (
    descope_call,
    descope_management,
    invalidate_user_cache,
    primary_login_id,
    user_tenant_roles,
)
from tracker.auth.oidc import INSTALL_ORG_SLUG
from tracker.aws.tenant_storage import TenantBucketError, ensure_org_bucket
from tracker.config import DESCOPE_ORG_ADMIN_ROLE
from tracker.database.models import DEFAULT_ORG_NAME, OrganizationInvite
from tracker.database.session import get_session
from tracker.repositories.organization import OrganizationRepository, OrganizationRepositoryDependency
from tracker.repositories.organization_invite import OrganizationInviteRepositoryDependency
from tracker.logging import get_logger
from tracker.secret_access import may_use_shared_secrets
from tracker.services.usage_tokens import UsageTokenIssuer

logger = get_logger(__name__)
router = APIRouter(tags=["organizations"])

_RESERVED_IDS = frozenset({DEFAULT_ORG_NAME, "admin", "api", "root", "support", "system"})
_RESERVED_PREFIXES = ("vals", "valkyrie", "interview-")
_PLATFORM_PATHS = frozenset({"assets", "fonts", "tracker", "payments", "usage"})
_MEMBERS_PAGE_SIZE = 100
_MAX_ADMIN_ORGANIZATIONS = 10
_FIRST_ORGANIZATION_ID_LENGTH = 52
_FIRST_ORGANIZATION_ATTEMPTS = 15


class OrganizationEntry(BaseModel):
    id: str
    admin: bool
    current: bool


class OrganizationsResponse(BaseModel):
    email: str | None
    organizations: list[OrganizationEntry]
    invitations: list[str]
    usage_token: UsageTokenResponse | None = None


class CreateOrganizationRequest(BaseModel):
    id: str = Field(
        pattern=r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$",
        description="Lowercase letters, digits, dots, and hyphens. 3 to 63 characters.",
    )
    name: str | None = Field(default=None, max_length=100)


class OrganizationResponse(BaseModel):
    id: str
    name: str


class InstallOrganizationRequest(BaseModel):
    id: str = Field(pattern=rf"^{INSTALL_ORG_SLUG}$")


class InviteRequest(BaseModel):
    email: Annotated[
        str,
        StringConstraints(strip_whitespace=True, to_lower=True, max_length=254, pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$"),
    ]


class InviteResponse(BaseModel):
    organization: str
    email: str


class MemberEntry(BaseModel):
    email: str | None
    name: str | None
    admin: bool
    status: Literal["active", "invited"]


class MembersResponse(BaseModel):
    organization: str
    members: list[MemberEntry]


def _find_user(management: Any, email: str) -> dict[str, Any] | None:
    users = management.user.search_all(emails=[email], limit=1).get("users")
    return users[0] if users else None


def _require_admin(login: LoginIdentity) -> str:
    organization = login.current_organization
    if DESCOPE_ORG_ADMIN_ROLE not in login.organizations[organization]:
        raise HTTPException(status_code=403, detail="Only organization admins can manage members")
    return organization


def _verified_email(login: LoginIdentity) -> str:
    if login.email is None:
        raise HTTPException(status_code=403, detail="Verify your email address with Descope first")
    return login.email


def _reserved(organization: str) -> bool:
    return (
        organization in _RESERVED_IDS
        or organization == config.DEFAULT_AGENTS_ORG
        or organization.startswith(_RESERVED_PREFIXES)
        or may_use_shared_secrets(organization)
    )


@router.post(
    "/install/orgs",
    status_code=204,
    include_in_schema=False,
    dependencies=[Depends(require_install_provisioning_client)],
    description="Provision an organization and its storage for a SaaS installation.",
)
def provision_install_organization(
    request: InstallOrganizationRequest,
    organizations: OrganizationRepositoryDependency,
    session: Session = Depends(get_session),
) -> None:
    if request.id in _RESERVED_IDS or request.id == config.DEFAULT_AGENTS_ORG or may_use_shared_secrets(request.id):
        raise HTTPException(status_code=409, detail="Organization ID is reserved")
    get_or_create_org(request.id, session)
    org = organizations.lock_by_name(request.id)
    if org is None:
        raise HTTPException(status_code=503, detail="Organization is not ready")
    if org.storage_key is None:
        try:
            ensure_org_bucket(session, org)
        except TenantBucketError as error:
            raise HTTPException(status_code=503, detail="Organization storage is not ready") from error


def _issue_current_usage_token(
    organizations: OrganizationRepository,
    issuer: UsageTokenIssuer | None,
    user_id: str,
    current: str | None,
) -> UsageTokenResponse | None:
    if issuer is None or current is None:
        return None
    org = organizations.get_by_name(current)
    if org is None:
        return None
    try:
        token = issuer.issue(subject=user_id, org_id=org.id, project_ids=None, now=datetime.now(UTC))
    except Exception:
        logger.warning(
            "Failed to issue usage token while listing organizations",
            extra={"organization": current},
            exc_info=True,
        )
        return None
    return UsageTokenResponse(token=token.token, expires_at=token.expires_at)


@router.get(
    "/orgs",
    response_model=OrganizationsResponse,
    description=(
        "List this login's organizations and the invitations waiting for its verified email. "
        "Pass `include_usage_token=true` to also return a usage token for the current organization."
    ),
)
def list_organizations(
    invites: OrganizationInviteRepositoryDependency,
    organizations: OrganizationRepositoryDependency,
    issuer: OptionalUsageTokenIssuerDependency,
    include_usage_token: bool = False,
    login: LoginIdentity = Depends(get_current_login),
) -> OrganizationsResponse:
    memberships, current = login.organizations, login.organization
    if not memberships and config.SELF_SERVE_ORGS_ENABLED and login.email is not None:
        memberships = _ensure_first_organization(organizations, login, login.email)
        current = next(iter(memberships)) if len(memberships) == 1 else None
    usage_token = (
        _issue_current_usage_token(organizations, issuer, login.user_id, current)
        if include_usage_token and current in memberships
        else None
    )
    return OrganizationsResponse(
        email=login.email,
        organizations=[
            OrganizationEntry(
                id=organization,
                admin=DESCOPE_ORG_ADMIN_ROLE in roles,
                current=organization == current,
            )
            for organization, roles in memberships.items()
        ],
        invitations=invites.list_organizations(login.email),
        usage_token=usage_token,
    )


@router.post(
    "/orgs",
    response_model=OrganizationResponse,
    status_code=201,
    description="Create an organization with the caller as its admin, on a Tracker that allows self-serve organizations.",
)
def create_organization(
    request: CreateOrganizationRequest,
    organizations: OrganizationRepositoryDependency,
    login: LoginIdentity = Depends(get_current_login),
) -> OrganizationResponse:
    if not config.SELF_SERVE_ORGS_ENABLED:
        raise HTTPException(
            status_code=403,
            detail="Organization creation is disabled. Ask an organization admin to run `valkyrie org invite EMAIL`.",
        )
    email = _verified_email(login)
    if request.id in _PLATFORM_PATHS:
        raise HTTPException(
            status_code=409,
            detail=f"Organization ID {request.id!r} is reserved because Valkyrie uses /{request.id}/ for its own URLs. "
            "Choose another ID.",
        )
    if _reserved(request.id) or organizations.get_by_name(request.id) is not None:
        raise HTTPException(status_code=409, detail=f"Organization {request.id!r} already exists")
    if sum(DESCOPE_ORG_ADMIN_ROLE in roles for roles in login.organizations.values()) >= _MAX_ADMIN_ORGANIZATIONS:
        raise HTTPException(
            status_code=403, detail=f"A login can be the admin of at most {_MAX_ADMIN_ORGANIZATIONS} organizations"
        )
    name = request.name or request.id
    management: Any = descope_management()
    with descope_call("create the organization"):
        if management.tenant.search_all(ids=[request.id]).get("tenants"):
            raise HTTPException(status_code=409, detail=f"Organization {request.id!r} already exists")
        if management.tenant.search_all(names=[name]).get("tenants"):
            raise HTTPException(status_code=409, detail=f"An organization is already named {name!r}")
        _create_with_admin(management, organizations, login, request.id, name, email)
    logger.info("Created organization", extra={"organization": request.id})
    return OrganizationResponse(id=request.id, name=name)


def _create_with_admin(
    management: Any,
    organizations: OrganizationRepository,
    login: LoginIdentity,
    organization: str,
    name: str,
    email: str,
) -> None:
    management.tenant.create(name=name, id=organization)
    try:
        management.user.add_tenant(login.login_id, organization)
        management.user.add_tenant_roles(login.login_id, organization, [DESCOPE_ORG_ADMIN_ROLE])
        organizations.start_billing(organization, email, datetime.now(UTC))
    except Exception:
        try:
            management.tenant.delete(organization)
        except Exception as rollback_error:
            logger.error(
                "Failed to delete an organization whose creation failed: %s",
                type(rollback_error).__name__,
                extra={"organization": organization},
            )
        with contextlib.suppress(Exception):
            management.user.remove_tenant(login.login_id, organization)
        raise
    finally:
        invalidate_user_cache(login.user_id)


def _first_organization_ids(email: str) -> Iterator[str]:
    base = re.sub(r"[^a-z0-9]+", "-", email.lower()).strip("-")[:_FIRST_ORGANIZATION_ID_LENGTH].strip("-")
    if len(base) < 3 or _reserved(base):
        base = f"org-{base}".strip("-")
    yield base
    for number in range(2, 10):
        yield f"{base}-{number}"
    while True:
        yield f"{base}-{secrets.token_hex(3)}"


def _organization_id_free(management: Any, organizations: OrganizationRepository, organization: str) -> bool:
    return (
        not _reserved(organization)
        and organizations.get_by_name(organization) is None
        and not management.tenant.search_all(ids=[organization]).get("tenants")
        and not management.tenant.search_all(names=[organization]).get("tenants")
    )


def _ensure_first_organization(
    organizations: OrganizationRepository, login: LoginIdentity, email: str
) -> dict[str, tuple[str, ...]]:
    organizations.lock_first_organization(login.user_id)
    management: Any = descope_management()
    with descope_call("create your first organization"):
        memberships = user_tenant_roles(management.user.load_by_user_id(login.user_id).get("user") or {})
        if memberships:
            invalidate_user_cache(login.user_id)
            return memberships
        candidates = itertools.islice(_first_organization_ids(email), _FIRST_ORGANIZATION_ATTEMPTS)
        organization = next(
            (candidate for candidate in candidates if _organization_id_free(management, organizations, candidate)),
            None,
        )
        if organization is None:
            raise HTTPException(
                status_code=503,
                detail="Could not pick an organization ID. Run `valkyrie org create ORGANIZATION` to choose one.",
            )
        _create_with_admin(management, organizations, login, organization, organization, email)
    logger.info("Created a first organization", extra={"organization": organization})
    return {organization: (DESCOPE_ORG_ADMIN_ROLE,)}


@router.get(
    "/orgs/members",
    response_model=MembersResponse,
    description="List the members and pending invitations of the organization this login acts for.",
)
def list_members(
    invites: OrganizationInviteRepositoryDependency, login: LoginIdentity = Depends(get_current_login)
) -> MembersResponse:
    organization = login.current_organization
    management: Any = descope_management()
    members: list[MemberEntry] = []
    with descope_call("list the members"):
        for page in itertools.count():
            response = management.user.search_all(tenant_ids=[organization], limit=_MEMBERS_PAGE_SIZE, page=page)
            users = response.get("users") or []
            members.extend(
                MemberEntry(
                    email=user.get("email"),
                    name=user.get("name"),
                    admin=DESCOPE_ORG_ADMIN_ROLE in user_tenant_roles(user).get(organization, ()),
                    status="active",
                )
                for user in users
            )
            if len(users) < _MEMBERS_PAGE_SIZE:
                break
    members.extend(
        MemberEntry(email=email, name=None, admin=False, status="invited")
        for email in invites.list_emails(organization)
    )
    return MembersResponse(organization=organization, members=members)


@router.post(
    "/orgs/members",
    response_model=InviteResponse,
    description=(
        "Invite someone to the organization this admin acts for. They join only after signing in and accepting.\n"
        "\n"
        "An invitee without a login gets one, so they can sign in. Inviting again restarts the invitation's 14 days."
    ),
)
def invite_member(
    request: InviteRequest,
    invites: OrganizationInviteRepositoryDependency,
    login: LoginIdentity = Depends(get_current_login),
) -> InviteResponse:
    organization = _require_admin(login)
    management: Any = descope_management()
    with descope_call("invite the member"):
        user = _find_user(management, request.email)
        if user is None:
            management.user.create(login_id=request.email, email=request.email)
    if user is not None and organization in user_tenant_roles(user):
        raise HTTPException(status_code=409, detail=f"{request.email} is already a member")
    invites.save(OrganizationInvite(organization=organization, email=request.email, invited_by=login.user_id))
    return InviteResponse(organization=organization, email=request.email)


@router.delete(
    "/orgs/members/{email}",
    status_code=204,
    description=(
        "Remove a member, or cancel an invitation, in the organization this admin acts for.\n"
        "\n"
        "A removed member's access keys for the organization are deleted and their login sessions ended. "
        "Repeating the request after a 503 finishes a partial removal."
    ),
)
def remove_member(
    email: str, invites: OrganizationInviteRepositoryDependency, login: LoginIdentity = Depends(get_current_login)
) -> None:
    organization = _require_admin(login)
    email = email.strip().lower()
    management: Any = descope_management()
    with descope_call("remove the member"):
        user = _find_user(management, email)
    member = user if user is not None and organization in user_tenant_roles(user) else None
    if member is not None and member["userId"] == login.user_id:
        raise HTTPException(status_code=400, detail="You can't remove yourself from the organization")
    cancelled = invites.delete(organization, email)
    invites.commit()
    if member is None:
        if not cancelled:
            raise HTTPException(status_code=404, detail=f"{email} is not a member of this organization")
        return
    with descope_call("remove the member"):
        for key in management.access_key.search_all_access_keys(tenant_ids=[organization]).get("keys") or []:
            if (key.get("customClaims") or {}).get("user_id") == member["userId"]:
                management.access_key.delete(key["id"])
        management.user.logout_user_by_user_id(member["userId"])
        try:
            management.user.remove_tenant(primary_login_id(member) or email, organization)
        finally:
            invalidate_user_cache(member["userId"])


@router.post(
    "/orgs/invitations/{organization}/accept",
    status_code=204,
    description="Join an organization that invited this login's verified email.",
)
def accept_invitation(
    organization: str,
    invites: OrganizationInviteRepositoryDependency,
    login: LoginIdentity = Depends(get_current_login),
) -> None:
    email = _verified_email(login)
    if not invites.delete(organization, email):
        raise HTTPException(status_code=404, detail=f"No invitation to {organization} for {email}")
    management: Any = descope_management()
    with descope_call("join the organization"):
        exists = bool(management.tenant.search_all(ids=[organization]).get("tenants"))
        if exists and organization not in login.organizations:
            try:
                management.user.add_tenant(login.login_id, organization)
            finally:
                invalidate_user_cache(login.user_id)
    invites.commit()
    if not exists:
        raise HTTPException(status_code=404, detail=f"Organization {organization!r} does not exist")


@router.delete(
    "/orgs/invitations/{organization}",
    status_code=204,
    description="Decline an invitation to this login's verified email.",
)
def decline_invitation(
    organization: str,
    invites: OrganizationInviteRepositoryDependency,
    login: LoginIdentity = Depends(get_current_login),
) -> None:
    email = _verified_email(login)
    if not invites.delete(organization, email):
        raise HTTPException(status_code=404, detail=f"No invitation to {organization} for {email}")
    invites.commit()
