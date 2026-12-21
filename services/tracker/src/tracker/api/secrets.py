import json
import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path
from pydantic import BaseModel

from tracker.auth.descope import is_org_admin
from tracker.auth.identity import (
    _Credentials,
    _get_credentials,
    RequestIdentity,
    get_current_org,
    get_current_starter,
)
from tracker.aws.clients import AWSClientProvider
from tracker.aws.resolver import resolve_org_aws_runtime
from tracker.aws.secrets import ListedSecret, SecretBeingDeletedError, SecretsManagerStore
from tracker.aws.tags import ORG_ID_TAG
from tracker.database.models import Org
from tracker.config import AUTH_REQUIRED, DESCOPE_ORG_ADMIN_ROLE
from tracker.exceptions import SecretAccessDeniedError, SecretNotFoundError
from tracker.local import config as local_config
from tracker.outbound_security import validate_custom_service_destination, validate_service_url_syntax
from tracker.repositories.benchmark import BenchmarkRepositoryDependency
from tracker.repositories.provider_secret import ProviderSecretRepository, ProviderSecretRepositoryDependency
from tracker.runtime.secrets import SecretValue, validate_sandbox_provider_secret
from tracker.secret_access import (
    is_generated_project_gateway_secret_name,
    may_use_shared_secrets,
    reject_managed_secret,
    resolve_secret_name,
    tenant_secret_prefix,
)
from tracker.services.gateway.tokens import validate_gateway_destination
from tracker.types import OrgContext, SecretEntry, SecretsResponse, SecretValueRequest

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/secrets")
SecretName = Annotated[str, Path(pattern=r"^[A-Za-z0-9_+=.@-]{1,128}$")]
_MAX_VALUE_BYTES = 65536
_PROVIDER_URL_FIELDS = ("DAYTONA_API_URL", "MODEL_GATEWAY_URL", "VALS_SANDBOX_API_URL")
ADMINS_ONLY = {"description": "Only organization admins can change secrets"}


class UncheckedSecret:
    pass


UNCHECKED_SECRET = UncheckedSecret()


class SecretUse(BaseModel):
    agent: str
    env: str


class SecretUsesResponse(BaseModel):
    secrets: dict[str, list[SecretUse]]


async def _authorize_secret_writer(credentials: _Credentials | None = Depends(_get_credentials)) -> None:
    if credentials is None or credentials.self_hosted:
        return
    if not await is_org_admin(credentials.user_id, credentials.tenant_name):
        logger.info("Refused a secret change from a non-admin", extra={"org": credentials.tenant_name})
        raise HTTPException(
            status_code=403,
            detail=f"Only {DESCOPE_ORG_ADMIN_ROLE}s of {credentials.tenant_name} can change its secrets.",
        )


async def require_secret_writer(
    _authorized: None = Depends(_authorize_secret_writer),
    org: Org = Depends(get_current_org),
) -> Org:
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
            if field == "MODEL_GATEWAY_URL":
                validate_gateway_destination(str(url), org_name=org.name)  # pyright: ignore[reportUnknownArgumentType]
            else:
                validate_custom_service_destination(
                    validate_service_url_syntax(str(url)),  # pyright: ignore[reportUnknownArgumentType]
                    org_name=org.name,
                    auth_required=AUTH_REQUIRED,
                    restrict_vals_hosts=False,
                )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=f"{field} is not an allowed destination") from error


def _check_mapped_provider_secret(name: str, value: str, org: Org, provider_secrets: ProviderSecretRepository) -> None:
    reference = f"{tenant_secret_prefix(org.id)}{name}"
    mapped_providers = [
        provider
        for provider, secret_name in provider_secrets.list_all(org.id).items()
        if secret_name in {name, reference}
    ]
    if not mapped_providers:
        return
    try:
        parsed: SecretValue = json.loads(value)
    except ValueError:
        parsed = value
    for provider in mapped_providers:
        validate_sandbox_provider_secret(parsed, provider, reference, pin_public_ips=AUTH_REQUIRED)


def _reject_managed_gateway_secret(name: str) -> None:
    if is_generated_project_gateway_secret_name(name):
        raise HTTPException(
            status_code=400,
            detail=f"Secret '{name}' is a managed Gateway credential and cannot be changed.",
        )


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


async def require_own_secret(name: str, org: Org) -> SecretValue | UncheckedSecret:
    reference = resolve_secret_name(name, org_id=org.id, org_name=org.name, auth_required=AUTH_REQUIRED)
    try:
        reject_managed_secret(reference)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    prefix = tenant_secret_prefix(org.id)
    if not AUTH_REQUIRED or (may_use_shared_secrets(org.name) and not reference.startswith(prefix)):
        return UNCHECKED_SECRET
    try:
        if not reference.startswith(prefix):
            raise SecretNotFoundError(reference)
        return await secret_store(org).get(reference)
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
    return SecretsResponse(
        secrets=[
            _entry(secret.name.removeprefix(prefix), org, secret)
            for secret in secrets
            if not is_generated_project_gateway_secret_name(secret.name)
        ]
    )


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
            name = reference.removeprefix(prefix)
            if is_generated_project_gateway_secret_name(name):
                continue
            references.setdefault(name, set()).add((agent, env))
    return SecretUsesResponse(
        secrets={
            name: [SecretUse(agent=agent, env=env) for agent, env in sorted(uses)] for name, uses in references.items()
        }
    )


@router.put(
    "/{name}",
    response_model=SecretEntry,
    responses={
        400: {"description": "Invalid secret value or managed Gateway secret name"},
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
    provider_secrets: ProviderSecretRepositoryDependency,
    org: Org = Depends(require_secret_writer),
    identity: RequestIdentity = Depends(get_current_starter),
) -> SecretEntry:
    _reject_managed_gateway_secret(name)
    try:
        size = len(body.value.encode())
    except UnicodeEncodeError:
        size = 0
    if not 0 < size <= _MAX_VALUE_BYTES:
        raise HTTPException(status_code=400, detail=f"Secret values are 1 to {_MAX_VALUE_BYTES} bytes of UTF-8")
    _check_provider_urls(body.value, org)
    _check_mapped_provider_secret(name, body.value, org, provider_secrets)
    reference = f"{tenant_secret_prefix(org.id)}{name}"
    try:
        await secret_store(org).put(
            reference,
            body.value,
            tags={ORG_ID_TAG: str(org.id)},
            created_by=identity.email,
        )
    except SecretBeingDeletedError as error:
        raise HTTPException(status_code=409, detail=f"Secret '{name}' is still being deleted; retry shortly") from error
    logger.info("Saved secret %s", reference)
    return _entry(name, org)


@router.delete(
    "/{name}",
    response_model=SecretEntry,
    responses={
        400: {"description": "Managed Gateway secret cannot be changed"},
        403: ADMINS_ONLY,
        404: {"description": "Secret does not exist"},
    },
    description=(
        "Delete the secret immediately. It cannot be recovered.\n"
        "\n"
        "Without a tenant access role, AWS can't tell a missing name apart, so deleting one also succeeds."
    ),
)
async def remove_secret_endpoint(name: SecretName, org: Org = Depends(require_secret_writer)) -> SecretEntry:
    _reject_managed_gateway_secret(name)
    reference = f"{tenant_secret_prefix(org.id)}{name}"
    if not await secret_store(org).delete(reference):
        raise HTTPException(status_code=404, detail=f"Secret '{name}' does not exist")
    logger.info("Deleted secret %s", reference)
    return _entry(name, org)
