import asyncio
import json
import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Request
from pydantic import BaseModel

from tracker.auth.identity import _Credentials, _get_credentials, LoginIdentity, get_current_login, get_current_org
from tracker.aws.clients import AWSClientProvider
from tracker.aws.resolver import resolve_org_aws_runtime
from tracker.aws.secrets import ListedSecret, SecretBeingDeletedError, SecretsManagerStore
from tracker.aws.tags import ORG_ID_TAG
from tracker.database.models import DEFAULT_ORG_NAME, Org
from tracker.config import AUTH_REQUIRED, DESCOPE_ORG_ADMIN_ROLE, VALKYRIE_STAGE
from tracker.exceptions import SecretAccessDeniedError, SecretNotFoundError
from tracker.local import config as local_config
from tracker.outbound_security import validate_custom_service_destination, validate_service_url_syntax
from tracker.services.gateway.keys import automatic_project_gateway
from tracker.repositories.benchmark import BenchmarkRepositoryDependency
from tracker.secret_access import (
    is_generated_project_gateway_secret_name,
    may_use_shared_secrets,
    resolve_secret_name,
    tenant_secret_prefix,
)
from tracker.types import OrgContext, SecretEntry, SecretsResponse, SecretValueRequest

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/secrets")
SecretName = Annotated[str, Path(pattern=r"^[A-Za-z0-9_+=.@-]{1,128}$")]
_MAX_VALUE_BYTES = 65536
_PROVIDER_URL_FIELDS = ("DAYTONA_API_URL",)
ADMINS_ONLY = {"description": "This organization lets only signed-in admins change its secrets"}


class SecretUse(BaseModel):
    agent: str
    env: str


class SecretUsesResponse(BaseModel):
    secrets: dict[str, list[SecretUse]]


async def secret_writer_login(
    request: Request, credentials: _Credentials | None = Depends(_get_credentials)
) -> LoginIdentity | None:
    org = Org(name=credentials.tenant_name if credentials is not None else DEFAULT_ORG_NAME)
    name = str(request.path_params.get("name", ""))
    if (VALKYRIE_STAGE, org.name) == ("bench", "vals.ai") or (
        is_generated_project_gateway_secret_name(name) and await asyncio.to_thread(automatic_project_gateway, org)
    ):
        return await get_current_login(request)
    return None


def _require_org_secret_admin(login: LoginIdentity | None, org: Org) -> None:
    if login is None or DESCOPE_ORG_ADMIN_ROLE not in login.organizations.get(org.name, ()):
        logger.info("Refused a secret change from a non-admin", extra={"org_id": str(org.id)})
        raise HTTPException(
            status_code=403, detail=f"Only {DESCOPE_ORG_ADMIN_ROLE}s of {org.name} can change its secrets."
        )


def require_secret_writer(
    login: LoginIdentity | None = Depends(secret_writer_login), org: Org = Depends(get_current_org)
) -> Org:
    if (VALKYRIE_STAGE, org.name) == ("bench", "vals.ai"):
        _require_org_secret_admin(login, org)
    return org


def require_named_secret_writer(
    name: SecretName,
    login: LoginIdentity | None = Depends(secret_writer_login),
    org: Org = Depends(require_secret_writer),
) -> Org:
    if is_generated_project_gateway_secret_name(name) and automatic_project_gateway(org):
        _require_org_secret_admin(login, org)
    return org


def _check_provider_urls(value: str, org: Org) -> None:
    try:
        fields = json.loads(value)
    except ValueError:
        return
    if not isinstance(fields, dict):
        return
    for field in _PROVIDER_URL_FIELDS:
        url = fields.get(field)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        if url is None:
            continue
        try:
            validate_custom_service_destination(
                validate_service_url_syntax(str(url)),  # pyright: ignore[reportUnknownArgumentType]
                org_name=org.name,
                auth_required=AUTH_REQUIRED,
                restrict_vals_hosts=False,
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=f"{field} is not an allowed destination") from error


def _entry(name: str, org: Org, listed: ListedSecret | None = None) -> SecretEntry:
    stored = f"{tenant_secret_prefix(org.id)}{name}"
    resolved = resolve_secret_name(name, org_id=org.id, org_name=org.name, auth_required=AUTH_REQUIRED)
    return SecretEntry(
        name=name,
        reference=name if resolved == stored else stored,
        created_at=listed.created_at if listed else None,
        updated_at=listed.updated_at if listed else None,
        created_by=listed.created_by if listed else None,
    )


def secret_store(org: Org) -> SecretsManagerStore:
    resources = local_config.resources
    if resources is None:
        return SecretsManagerStore(
            resolve_org_aws_runtime(OrgContext(id=org.id, name=org.name, storage_key=org.storage_key)).clients
        )
    if resources.secrets_manager_region is None:
        raise HTTPException(status_code=400, detail="This Valkyrie server reads secrets from its secrets file")
    return SecretsManagerStore(AWSClientProvider(resources.secrets_manager_region))


async def require_own_secret(name: str, org: Org) -> None:
    if not AUTH_REQUIRED or may_use_shared_secrets(org.name):
        return
    reference = resolve_secret_name(name, org_id=org.id, org_name=org.name, auth_required=True)
    try:
        if not reference.startswith(tenant_secret_prefix(org.id)):
            raise SecretNotFoundError(reference)
        await secret_store(org).get(reference)
    except (SecretNotFoundError, SecretAccessDeniedError) as error:
        raise HTTPException(
            status_code=404, detail=f"Secret '{name}' does not exist; create it with `valkyrie secret set {name}`"
        ) from error


@router.get(
    "",
    response_model=SecretsResponse,
    responses={400: {"description": "This Tracker reads secrets from its secrets file"}},
    description=(
        "List the organization's secrets by name, never their values. "
        "Entries include when each was created and last changed, and who created it, when known."
    ),
)
async def list_secrets_endpoint(org: Org = Depends(get_current_org)) -> SecretsResponse:
    prefix = tenant_secret_prefix(org.id)
    secrets = await secret_store(org).list_secrets(prefix)
    return SecretsResponse(secrets=[_entry(secret.name.removeprefix(prefix), org, secret) for secret in secrets])


@router.get(
    "/usage",
    response_model=SecretUsesResponse,
    description="List agent and environment-variable references to secrets in the organization's recorded run contracts.",
)
def list_secret_uses(
    repository: BenchmarkRepositoryDependency, org: Org = Depends(get_current_org)
) -> SecretUsesResponse:
    prefix = tenant_secret_prefix(org.id)
    references: dict[str, set[tuple[str, str]]] = {}
    for agent, secrets in repository.recorded_secret_uses(org.id):
        for env, reference in secrets.items():
            references.setdefault(reference.removeprefix(prefix), set()).add((agent, env))
    return SecretUsesResponse(
        secrets={
            name: [SecretUse(agent=agent, env=env) for agent, env in sorted(uses)] for name, uses in references.items()
        }
    )


@router.put(
    "/{name}",
    response_model=SecretEntry,
    responses={
        400: {"description": "Invalid secret value"},
        403: ADMINS_ONLY,
        409: {"description": "A secret with this name is still being deleted"},
    },
    description=(
        "Create the secret or replace its value. Runs reference it by the returned reference. "
        "A new secret records the saver's email as its creator."
    ),
)
async def set_secret_endpoint(
    name: SecretName,
    body: SecretValueRequest,
    org: Org = Depends(require_named_secret_writer),
    credentials: _Credentials | None = Depends(_get_credentials),
) -> SecretEntry:
    try:
        size = len(body.value.encode())
    except UnicodeEncodeError:
        size = 0
    if not 0 < size <= _MAX_VALUE_BYTES:
        raise HTTPException(status_code=400, detail=f"Secret values are 1 to {_MAX_VALUE_BYTES} bytes of UTF-8")
    _check_provider_urls(body.value, org)
    reference = f"{tenant_secret_prefix(org.id)}{name}"
    try:
        await secret_store(org).put(
            reference,
            body.value,
            tags={ORG_ID_TAG: str(org.id)},
            created_by=credentials.email if credentials is not None else None,
        )
    except SecretBeingDeletedError as error:
        raise HTTPException(status_code=409, detail=f"Secret '{name}' is still being deleted; retry shortly") from error
    logger.info("Saved secret %s", reference)
    return _entry(name, org)


@router.delete(
    "/{name}",
    response_model=SecretEntry,
    responses={403: ADMINS_ONLY, 404: {"description": "Secret does not exist"}},
    description=(
        "Delete the secret immediately. It cannot be recovered.\n"
        "\n"
        "Without a tenant access role, AWS can't tell a missing name apart, so deleting one also succeeds."
    ),
)
async def remove_secret_endpoint(name: SecretName, org: Org = Depends(require_named_secret_writer)) -> SecretEntry:
    reference = f"{tenant_secret_prefix(org.id)}{name}"
    if not await secret_store(org).delete(reference):
        raise HTTPException(status_code=404, detail=f"Secret '{name}' does not exist")
    logger.info("Deleted secret %s", reference)
    return _entry(name, org)
