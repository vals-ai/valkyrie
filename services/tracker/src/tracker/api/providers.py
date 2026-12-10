from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException

from tracker import config
from tracker.api.secrets import ADMINS_ONLY, require_own_secret, require_secret_writer
from tracker.auth.identity import get_current_org
from tracker.database.models import Org
from tracker.logging import get_logger
from tracker.repositories.provider_secret import ProviderSecretRepository, ProviderSecretRepositoryDependency
from tracker.sandbox_cost import DAYTONA_PROVIDER, DaytonaUsageAccessError, check_daytona_usage_access
from tracker.types import ProviderName, ProviderSecretRequest, ProvidersResponse

logger = get_logger(__name__)

router = APIRouter(prefix="/sandbox-providers")


def _listed_providers(repository: ProviderSecretRepository, org_id: UUID) -> dict[str, str]:
    providers = repository.list_all(org_id)
    if (default_provider := config.default_sandbox_provider_name()) and default_provider not in providers:
        return {default_provider: config.PLATFORM_DEFAULT_PROVIDER_SECRET_LABEL, **providers}
    return providers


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
    description="List which secret holds each sandbox provider's configuration, by name.",
)
def list_providers(
    repository: ProviderSecretRepositoryDependency, org: Org = Depends(get_current_org)
) -> ProvidersResponse:
    return ProvidersResponse(providers=_listed_providers(repository, org.id))


@router.put(
    "/{provider}",
    response_model=ProvidersResponse,
    responses={
        403: ADMINS_ONLY,
        404: {"description": "Secret does not exist"},
        400: {"description": "Daytona credentials in the secret cannot read the account's sandbox costs"},
    },
    description="Use the named secret for this sandbox provider's runs. A Daytona secret must be able to read sandbox costs.",
)
async def set_provider(
    provider: ProviderName,
    body: ProviderSecretRequest,
    repository: ProviderSecretRepositoryDependency,
    org: Org = Depends(require_secret_writer),
) -> ProvidersResponse:
    await require_own_secret(body.secret_name, org)
    if provider == DAYTONA_PROVIDER:
        await _require_daytona_usage_access(org, body.secret_name)
    repository.set(org.id, provider, body.secret_name)
    return ProvidersResponse(providers=_listed_providers(repository, org.id))


@router.delete(
    "/{provider}",
    response_model=ProvidersResponse,
    responses={403: ADMINS_ONLY, 404: {"description": "Provider is not mapped"}},
    description="Stop using a secret for this sandbox provider.",
)
def remove_provider(
    provider: ProviderName, repository: ProviderSecretRepositoryDependency, org: Org = Depends(require_secret_writer)
) -> ProvidersResponse:
    if not repository.delete(org.id, provider):
        raise HTTPException(status_code=404, detail=f"Provider '{provider}' has no secret")
    return ProvidersResponse(providers=_listed_providers(repository, org.id))
