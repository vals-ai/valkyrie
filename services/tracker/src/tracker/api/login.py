from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime
from typing import Any, Literal, cast

from descope.exceptions import AuthException
from descope.management.common import AssociatedTenant
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, Field

from tracker.auth.identity import LoginIdentity, RequestIdentity, get_current_login, get_current_starter
from tracker.auth.descope import KeyClaim, descope_access_keys, descope_call
from tracker.config import AUTH_REQUIRED, DESCOPE_BASE_URL, DESCOPE_CLI_CLIENT_ID, DESCOPE_PROJECT_ID
from tracker.database.session import database_call
from tracker.repositories.access_key_listing import AccessKeyListingRepositoryDependency
from tracker.repositories.access_key_revocation import AccessKeyRevocationRepositoryDependency
from tracker.repositories.access_key_usage import AccessKeyUsageRepositoryDependency
from tracker.services.access_keys import (
    invalidate_access_key_listing,
    listing_is_stale,
    refresh_access_key_listing,
    search_user_access_keys,
)
from tracker.services.gateway.keys import allows_own_model_keys, selects_project_gateway_key

router = APIRouter(tags=["login"])


class LoginSettingsResponse(BaseModel):
    device_url: str
    token_url: str
    client_id: str
    project_id: str
    refresh_url: str


class IdentityResponse(BaseModel):
    organization: str
    requires_project: bool = False
    project_gateway_enabled: bool = False
    own_model_keys: bool = Field(
        default=False, description="Whether runs may use the org's saved model keys instead of the project Gateway key."
    )
    email: str | None
    name: str | None
    credential: Literal["login", "access_key", "none"]


class CreateAccessKeyRequest(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    expires_in_days: int | None = Field(default=30, ge=1, le=90)
    read_only: bool = Field(default=False, description="Refuse the key for anything but GET and HEAD requests.")


class AccessKeyResponse(BaseModel):
    key_id: str
    key: str = Field(repr=False)
    expires_at: datetime | None


class AccessKeySummary(BaseModel):
    key_id: str
    name: str
    created_by: str | None
    created_at: datetime | None
    expires_at: datetime | None
    last_used_at: datetime | None
    read_only: bool


class AccessKeysResponse(BaseModel):
    keys: list[AccessKeySummary]


def _key_timestamp(value: Any) -> datetime | None:
    return datetime.fromtimestamp(value, UTC) if isinstance(value, (int, float)) and value > 0 else None


@router.get(
    "/access-keys",
    response_model=AccessKeysResponse,
    description="List the logged-in user's access keys for the current organization, without their secret values.",
)
def list_access_keys(
    listings: AccessKeyListingRepositoryDependency,
    usage: AccessKeyUsageRepositoryDependency,
    background: BackgroundTasks,
    login: LoginIdentity = Depends(get_current_login),
) -> AccessKeysResponse:
    organization = login.current_organization
    now = datetime.now(UTC)
    listing = listings.get(organization)
    if listing is not None and listing.keys is not None:
        keys = listing.keys
        if listing_is_stale(listing, now):
            background.add_task(refresh_access_key_listing, listings.bind, organization, listing.generation)
    else:
        with descope_call("list the access keys"):
            keys = search_user_access_keys(organization)
        listings.save(organization, listing.generation if listing else None, keys, now)
    mine = [key for key in keys if key["user_id"] == login.user_id]
    used = usage.last_used(organization, [key["id"] for key in mine])
    return AccessKeysResponse(
        keys=[
            AccessKeySummary(
                key_id=key["id"],
                name=key["name"],
                created_by=key["created_by"],
                created_at=_key_timestamp(key["created_time"]),
                expires_at=_key_timestamp(key["expire_time"]),
                last_used_at=used.get(key["id"]),
                read_only=key["read_only"],
            )
            for key in sorted(mine, key=lambda key: key["created_time"] or 0, reverse=True)
        ]
    )


@router.get(
    "/auth/cli",
    response_model=LoginSettingsResponse,
    description="Tell the CLI where to sign in. Returns 404 when this Tracker has no CLI login.",
)
def login_settings() -> LoginSettingsResponse:
    if not (AUTH_REQUIRED and DESCOPE_PROJECT_ID and DESCOPE_CLI_CLIENT_ID):
        raise HTTPException(status_code=404, detail="This Tracker does not support `valkyrie login`")
    return LoginSettingsResponse(
        device_url=f"{DESCOPE_BASE_URL}/oauth2/v1/{DESCOPE_PROJECT_ID}/device",
        token_url=f"{DESCOPE_BASE_URL}/oauth2/v1/{DESCOPE_PROJECT_ID}/token",
        client_id=DESCOPE_CLI_CLIENT_ID,
        project_id=DESCOPE_PROJECT_ID,
        refresh_url=f"{DESCOPE_BASE_URL}/v1/auth/refresh",
    )


@router.get(
    "/auth/me",
    response_model=IdentityResponse,
    description="Return the organization and user behind the request's credential.",
)
def current_identity(identity: RequestIdentity = Depends(get_current_starter)) -> IdentityResponse:
    return IdentityResponse(
        organization=identity.org.name,
        requires_project=identity.org.requires_project,
        project_gateway_enabled=selects_project_gateway_key(identity.org),
        own_model_keys=allows_own_model_keys(identity.org),
        email=identity.email,
        name=identity.name,
        credential="access_key" if identity.access_key_id else "login" if identity.user_id else "none",
    )


@router.post(
    "/access-keys",
    response_model=AccessKeyResponse,
    description="Create an access key for the logged-in user's organization, for CI and other headless use.",
)
async def create_access_key(
    request: CreateAccessKeyRequest,
    listings: AccessKeyListingRepositoryDependency,
    login: LoginIdentity = Depends(get_current_login),
) -> AccessKeyResponse:
    organization = login.current_organization
    access_keys: Any = descope_access_keys()
    expires_at = int(time.time()) + request.expires_in_days * 86400 if request.expires_in_days is not None else 0
    claims = {
        "user_id": login.user_id,
        KeyClaim.USER: True,
        **({"email": login.email} if login.email else {}),
        **({KeyClaim.READ_ONLY: True} if request.read_only else {}),
    }
    with descope_call("create the access key"):
        response = await asyncio.to_thread(
            access_keys.create,
            name=request.name,
            expire_time=expires_at,
            key_tenants=[AssociatedTenant(organization)],
            custom_claims=claims,
            description="Created with `valkyrie token create`",
        )
    await asyncio.to_thread(invalidate_access_key_listing, listings, organization)
    return AccessKeyResponse(
        key_id=str(response["key"]["id"]),
        key=str(response["cleartext"]),
        expires_at=datetime.fromtimestamp(expires_at).astimezone() if expires_at else None,
    )


@router.delete(
    "/access-keys/{key_id}",
    status_code=204,
    description="Delete an access key the logged-in user created for this organization.",
)
async def revoke_access_key(
    key_id: str,
    listings: AccessKeyListingRepositoryDependency,
    revocations: AccessKeyRevocationRepositoryDependency,
    login: LoginIdentity = Depends(get_current_login),
) -> None:
    organization = login.current_organization
    access_keys: Any = descope_access_keys()
    with descope_call("load the access key"):
        try:
            key = cast(dict[str, Any], (await asyncio.to_thread(access_keys.load, key_id)).get("key") or {})
        except AuthException as exc:
            if exc.status_code != 404:
                raise
            raise HTTPException(status_code=404, detail="Access key does not exist") from exc
    claims = key.get("customClaims")
    tenants = {tenant.get("tenantId") for tenant in cast(list[dict[str, Any]], key.get("keyTenants") or [])}
    if (
        not isinstance(claims, dict)
        or cast(dict[str, Any], claims).get("user_id") != login.user_id
        or tenants != {organization}
    ):
        raise HTTPException(status_code=404, detail="Access key does not exist")
    await database_call(lambda: revocations.revoke([key_id]))
    with descope_call("delete the access key"):
        await asyncio.to_thread(access_keys.delete, key_id)
    await asyncio.to_thread(invalidate_access_key_listing, listings, organization)
