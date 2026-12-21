import asyncio
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from starlette.concurrency import run_in_threadpool

from tracker import config
from tracker.api import secrets
from tracker.api.secrets import ADMINS_ONLY, UncheckedSecret, require_own_secret, require_secret_writer
from tracker.auth.identity import get_current_org
from tracker.database.models import Org
from tracker.logging import get_logger
from tracker.repositories.provider_secret import ProviderSecretRepository, ProviderSecretRepositoryDependency
from tracker.runtime.secrets import validate_provider_secret_type, validate_sandbox_provider_secret
from tracker.sandbox_cost import DAYTONA_PROVIDER, DaytonaUsageAccessError, check_daytona_usage_access
from tracker.secret_access import may_use_shared_secrets, resolve_secret_name, validate_secret_names
from tracker.types import ProviderName, ProviderSecretRequest, ProvidersResponse

logger = get_logger(__name__)

router = APIRouter(prefix="/sandbox-providers")
_REGION_LOOKUP_TIMEOUT = 5
_REGION_FIELDS = {"daytona": "DAYTONA_TARGET", "daytona_v2": "DAYTONA_V2_REGION"}


def _listed_providers(repository: ProviderSecretRepository, org_id: UUID) -> dict[str, str]:
    providers = repository.list_all(org_id)
    if (default_provider := config.default_sandbox_provider_name()) and default_provider not in providers:
        return {default_provider: config.PLATFORM_DEFAULT_PROVIDER_SECRET_LABEL, **providers}
    return providers


async def _provider_region(provider: str, secret_name: str, org: Org) -> dict[str, str | None]:
    if provider == "modal":
        return {provider: None}
    if provider not in _REGION_FIELDS:
        return {}
    try:
        default = config.default_sandbox_provider()
        if default and provider == default[0] and secret_name == config.PLATFORM_DEFAULT_PROVIDER_SECRET_LABEL:
            reference = default[1]
        else:
            reference = resolve_secret_name(
                secret_name, org_id=org.id, org_name=org.name, auth_required=config.AUTH_REQUIRED
            )
            validate_secret_names([reference], org_id=org.id, org_name=org.name, auth_required=config.AUTH_REQUIRED)
        async with asyncio.timeout(_REGION_LOOKUP_TIMEOUT):
            value = await secrets.secret_store(org).get(reference)
        if not isinstance(value, dict):
            raise ValueError("Provider configuration is not an object")
        region = value.get(_REGION_FIELDS[provider])
        if region is not None and not isinstance(region, str):
            raise ValueError("Provider region is not a string")
        region = region.strip() if region else None
        if provider == "daytona" and not region:
            raise ValueError("Legacy Daytona configuration has no target")
        return {provider: region or None}
    except Exception as error:
        logger.warning(
            "Sandbox provider region is unavailable",
            extra={"org_id": str(org.id), "provider": provider, "error_type": type(error).__name__},
        )
        return {}


async def _require_daytona_usage_access(org: Org, secret_name: str) -> None:
    try:
        await check_daytona_usage_access(org, secret_name)
    except DaytonaUsageAccessError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except Exception as error:
        logger.warning(
            "Daytona usage access check unavailable, mapping the secret anyway",
            extra={"org_id": str(org.id), "error_type": type(error).__name__},
        )


@router.get(
    "",
    response_model=ProvidersResponse,
    response_model_exclude_unset=True,
    description="List each sandbox provider's secret name and optionally its configured region without returning credentials.",
)
async def list_providers(
    repository: ProviderSecretRepositoryDependency,
    org: Org = Depends(get_current_org),
    include_regions: bool = Query(default=False, description="Include configured regions when available."),
) -> ProvidersResponse:
    providers = await run_in_threadpool(_listed_providers, repository, org.id)
    if not include_regions:
        return ProvidersResponse(providers=providers)
    regions = await asyncio.gather(*(_provider_region(provider, secret, org) for provider, secret in providers.items()))
    return ProvidersResponse(
        providers=providers, regions={provider: region for item in regions for provider, region in item.items()}
    )


@router.put(
    "/{provider}",
    response_model=ProvidersResponse,
    response_model_exclude_unset=True,
    responses={
        403: ADMINS_ONLY,
        404: {"description": "Secret does not exist"},
        400: {
            "description": "Secret value is invalid for this sandbox provider or Daytona credentials cannot read costs"
        },
    },
    description="Use the named secret for this sandbox provider's runs. A Daytona secret must be able to read sandbox costs.",
)
async def set_provider(
    provider: ProviderName,
    body: ProviderSecretRequest,
    repository: ProviderSecretRepositoryDependency,
    org: Org = Depends(require_secret_writer),
) -> ProvidersResponse:
    reference = resolve_secret_name(
        body.secret_name, org_id=org.id, org_name=org.name, auth_required=config.AUTH_REQUIRED
    )
    validate_provider_secret_type(provider, reference, org.id, operator_approved=may_use_shared_secrets(org.name))
    secret_value = await require_own_secret(body.secret_name, org)
    if not isinstance(secret_value, UncheckedSecret):
        validate_sandbox_provider_secret(secret_value, provider, reference)
    if provider == DAYTONA_PROVIDER:
        await _require_daytona_usage_access(org, body.secret_name)
    repository.set(org.id, provider, body.secret_name)
    return ProvidersResponse(providers=_listed_providers(repository, org.id))


@router.delete(
    "/{provider}",
    response_model=ProvidersResponse,
    response_model_exclude_unset=True,
    responses={403: ADMINS_ONLY, 404: {"description": "Provider is not mapped"}},
    description="Stop using a secret for this sandbox provider.",
)
def remove_provider(
    provider: ProviderName, repository: ProviderSecretRepositoryDependency, org: Org = Depends(require_secret_writer)
) -> ProvidersResponse:
    if not repository.delete(org.id, provider):
        raise HTTPException(status_code=404, detail=f"Provider '{provider}' has no secret")
    return ProvidersResponse(providers=_listed_providers(repository, org.id))
