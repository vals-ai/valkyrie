import asyncio
from datetime import UTC, datetime
from functools import lru_cache
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel, Field

from tracker.api.billing import is_billing_admin, org_console_open
from tracker.auth.identity import RequestIdentity, get_current_identity, get_current_org
from tracker.clients.kms_signing_key import KmsSigningKey
from tracker.config import (
    TRACKER_PUBLIC_URL,
    USAGE_TOKEN_KMS_KEY_ID,
    USAGE_TOKEN_PREVIOUS_KMS_KEY_ID,
    VALKYRIE_STAGE,
)
from tracker.database.models import Org
from tracker.database.session import database_call
from tracker.logging import get_logger
from tracker.repositories.project import ProjectRepositoryDependency
from tracker.services.usage_tokens import JWKS_PATH, UsageTokenIssuer
from tracker.types import ErrorMessage

router = APIRouter(tags=["usage"])
logger = get_logger(__name__)

NOT_ISSUING = "This Tracker does not issue usage tokens"
NO_CALLER = "Usage tokens need a login or an access key"
DISCOVERY_CACHE_CONTROL = "public, max-age=3600"


class UsageTokenRequest(BaseModel):
    project_ids: list[UUID] | None = Field(
        default=None, min_length=1, description="Projects the token is limited to. Omit for every project."
    )


class UsageTokenResponse(BaseModel):
    token: str = Field(repr=False)
    expires_at: datetime


class OpenIDConfigurationResponse(BaseModel):
    issuer: str
    jwks_uri: str


class JSONWebKey(BaseModel):
    kty: str
    n: str
    e: str
    kid: str
    use: str
    alg: str


class JSONWebKeySetResponse(BaseModel):
    keys: list[JSONWebKey]


@lru_cache(maxsize=1)
def _kms_issuer() -> UsageTokenIssuer:
    return UsageTokenIssuer(
        url=TRACKER_PUBLIC_URL,
        env=VALKYRIE_STAGE,
        key=KmsSigningKey(USAGE_TOKEN_KMS_KEY_ID),
        previous_key=KmsSigningKey(USAGE_TOKEN_PREVIOUS_KMS_KEY_ID) if USAGE_TOKEN_PREVIOUS_KMS_KEY_ID else None,
    )


def optional_usage_token_issuer() -> UsageTokenIssuer | None:
    if not (TRACKER_PUBLIC_URL and USAGE_TOKEN_KMS_KEY_ID):
        return None
    return _kms_issuer()


def usage_token_issuer() -> UsageTokenIssuer:
    issuer = optional_usage_token_issuer()
    if issuer is None:
        raise HTTPException(status_code=404, detail=NOT_ISSUING)
    return issuer


UsageTokenIssuerDependency = Annotated[UsageTokenIssuer, Depends(usage_token_issuer)]
OptionalUsageTokenIssuerDependency = Annotated[UsageTokenIssuer | None, Depends(optional_usage_token_issuer)]
NOT_ISSUING_RESPONSE: dict[int | str, dict[str, Any]] = {
    404: {"model": ErrorMessage, "description": "This Tracker has no usage token signing key."}
}


@router.post(
    "/usage-tokens",
    response_model=UsageTokenResponse,
    responses={
        403: {"model": ErrorMessage, "description": "The request has no login or access key."},
        404: {"model": ErrorMessage, "description": "A project isn't in the organization, or the Tracker has no key."},
    },
    description=(
        "Issue a 15-minute `usage:read` token for the current organization's usage data. "
        "Org admins get `usage:admin` only without `project_ids` and with write access."
    ),
)
async def create_usage_token(
    issuer: UsageTokenIssuerDependency,
    projects: ProjectRepositoryDependency,
    request: UsageTokenRequest | None = None,
    org: Org = Depends(get_current_org),
    identity: RequestIdentity = Depends(get_current_identity),
) -> UsageTokenResponse:
    subject = identity.user_id or identity.access_key_id
    if subject is None:
        raise HTTPException(status_code=403, detail=NO_CALLER)
    project_ids = request.project_ids if request else None
    if project_ids:
        known = {
            project.id for project in await database_call(lambda: projects.list_all(org.id, include_archived=True))
        }
        if unknown := [str(project_id) for project_id in project_ids if project_id not in known]:
            raise HTTPException(status_code=404, detail=f"Projects not in this organization: {', '.join(unknown)}")
    token = await asyncio.to_thread(
        issuer.issue,
        subject=subject,
        org_id=org.id,
        project_ids=project_ids,
        now=datetime.now(UTC),
        admin=not identity.read_only
        and project_ids is None
        and await org_console_open(identity)
        and await is_billing_admin(identity),
    )
    logger.info(
        "Issued usage token for %s <%s>",
        subject,
        identity.email,
        extra={"event": "usage.token", "actor": subject, "actor_email": identity.email},
    )
    return UsageTokenResponse(token=token.token, expires_at=token.expires_at)


@router.get(
    "/.well-known/openid-configuration",
    response_model=OpenIDConfigurationResponse,
    responses=NOT_ISSUING_RESPONSE,
    description="Return the usage token issuer and the URL of its signing keys.",
)
def openid_configuration(issuer: UsageTokenIssuerDependency, response: Response) -> OpenIDConfigurationResponse:
    response.headers["Cache-Control"] = DISCOVERY_CACHE_CONTROL
    return OpenIDConfigurationResponse(issuer=issuer.url, jwks_uri=f"{issuer.url}{JWKS_PATH}")


@router.get(
    JWKS_PATH,
    response_model=JSONWebKeySetResponse,
    responses=NOT_ISSUING_RESPONSE,
    description="Return the current and any previous public key that verify usage tokens as a JSON Web Key Set.",
)
def json_web_key_set(issuer: UsageTokenIssuerDependency, response: Response) -> JSONWebKeySetResponse:
    response.headers["Cache-Control"] = DISCOVERY_CACHE_CONTROL
    return JSONWebKeySetResponse(keys=[JSONWebKey.model_validate(jwk) for jwk in issuer.jwks])
