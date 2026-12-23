import re
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any
from uuid import UUID

from tracker import config
from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.exceptions import SecretAccessDeniedError, SecretNotFoundError
from tracker.runtime.secrets import (
    TENANT_SECRET_ROOT,
    SecretStore,
    SecretValue,
    secret_display_name,
    stage_secret_name,
)

if TYPE_CHECKING:
    from tracker.database.models import Org

GATEWAY_SECRET_NAME_PREFIX = "model-gateway-"
PROJECT_SERVICE_GATEWAY_SECRET_PREFIX = "projects/gateway-keys/"
_GENERATED_GATEWAY_SECRET = re.compile(
    rf"(?:^|/)(?:{GATEWAY_SECRET_NAME_PREFIX}|{PROJECT_SERVICE_GATEWAY_SECRET_PREFIX})"
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
_SECRET_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_secret_env_names(secrets: Mapping[str, str]) -> None:
    invalid = [name for name in secrets if _SECRET_ENV_NAME.fullmatch(name) is None]
    if invalid:
        names = ", ".join(repr(name) for name in invalid)
        raise ValueError(
            f"Invalid secret environment variable name(s): {names}. Each name must match ^[A-Za-z_][A-Za-z0-9_]*$."
        )


def is_generated_project_gateway_secret_name(name: str) -> bool:
    return _GENERATED_GATEWAY_SECRET.search(name) is not None


def tenant_secret_prefix(org_id: UUID) -> str:
    return f"{TENANT_SECRET_ROOT}{org_id}/"


def is_valsmith_org(org_name: str) -> bool:
    return re.fullmatch(r"vals-smith-(?:dev|prod)-gh-[1-9][0-9]*", org_name) is not None


def may_use_shared_secrets(org_name: str) -> bool:
    if is_valsmith_org(org_name):
        return False

    for entry in config.AWS_SHARED_SECRET_TENANTS.split(","):
        entry = entry.strip()
        if entry.endswith("*") and len(entry) > 1 and org_name.startswith(entry[:-1]):
            return True
        if entry and org_name == entry:
            return True
    return False


def is_other_tenant_secret(name: str, org_id: UUID) -> bool:
    return name.startswith(TENANT_SECRET_ROOT) and not name.startswith(tenant_secret_prefix(org_id))


def resolve_secret_name(name: str, *, org_id: UUID, org_name: str, auth_required: bool) -> str:
    name = stage_secret_name(name)
    if not auth_required or may_use_shared_secrets(org_name) or name.startswith(TENANT_SECRET_ROOT):
        return name
    return f"{tenant_secret_prefix(org_id)}{name}"


def runs_on_own_sandbox_account(arguments: Mapping[str, Any], *, org_id: UUID, org_name: str) -> bool:
    if arguments.get("uses_default_sandbox_provider") is True:
        return False
    secret_name = arguments.get("sandbox_provider_secret_name")
    if not isinstance(secret_name, str) or config.is_default_sandbox_provider_secret(secret_name):
        return False
    resolved = resolve_secret_name(secret_name, org_id=org_id, org_name=org_name, auth_required=config.AUTH_REQUIRED)
    return resolved.startswith(tenant_secret_prefix(org_id))


def secret_name_candidates(name: str, *, org_id: UUID, org_name: str, auth_required: bool) -> list[str]:
    name = stage_secret_name(name)
    if auth_required and may_use_shared_secrets(org_name) and not name.startswith(TENANT_SECRET_ROOT):
        return [f"{tenant_secret_prefix(org_id)}{name}", name]
    return [resolve_secret_name(name, org_id=org_id, org_name=org_name, auth_required=auth_required)]


class OrgSecretStore:
    def __init__(
        self, store: SecretStore, names: Iterable[str], *, org_id: UUID, org_name: str, auth_required: bool
    ) -> None:
        self._store = store
        self._names = frozenset(names)
        self._org_id = org_id
        self._org_name = org_name
        self._auth_required = auth_required

    @property
    def store(self) -> SecretStore:
        return self._store

    async def get(self, name: str) -> SecretValue:
        if name not in self._names:
            return await self._store.get(name)
        candidates = secret_name_candidates(
            name, org_id=self._org_id, org_name=self._org_name, auth_required=self._auth_required
        )
        if self._auth_required and any(is_other_tenant_secret(candidate, self._org_id) for candidate in candidates):
            raise SecretNotFoundError(f"Secret '{secret_display_name(name)}' does not exist")
        tenant_missing: SecretNotFoundError | None = None
        for candidate in candidates[:-1]:
            try:
                return await self._store.get(candidate)
            except SecretNotFoundError as error:
                if candidate.startswith(tenant_secret_prefix(self._org_id)):
                    tenant_missing = error
            except SecretAccessDeniedError:
                pass
        try:
            return await self._store.get(candidates[-1])
        except (SecretNotFoundError, SecretAccessDeniedError):
            if tenant_missing is not None and candidates[-1] == name:
                raise tenant_missing from None
            raise


def validate_secret_names(names: Iterable[str], *, org_id: UUID, org_name: str, auth_required: bool) -> None:
    if not auth_required:
        return

    prefix = tenant_secret_prefix(org_id)
    shared = may_use_shared_secrets(org_name)
    for name in names:
        if is_other_tenant_secret(name, org_id) or (
            not name.startswith(prefix) and (not shared or is_generated_project_gateway_secret_name(name))
        ):
            raise ValueError(f"Secret '{secret_display_name(name)}' does not exist")


def is_managed_secret(name: str) -> bool:
    return is_generated_project_gateway_secret_name(name) or config.is_default_sandbox_provider_secret(name)


def reject_managed_secret(name: str) -> None:
    if is_managed_secret(name):
        raise ValueError(f"Secret '{secret_display_name(name)}' does not exist")


def validate_contract_secrets(
    secrets: Mapping[str, str],
    *,
    org_id: UUID,
    provider_secret_names: Iterable[str],
    allowed_gateway_secrets: Mapping[str, str] | None = None,
) -> None:
    prefix = tenant_secret_prefix(org_id)
    blocked_provider: set[str] = set()
    for name in map(stage_secret_name, provider_secret_names):
        display = secret_display_name(name)
        blocked_provider.update({name, display, f"{prefix}{display}"})
    allowed_gateway = allowed_gateway_secrets or {}
    for env_name, name in secrets.items():
        display = secret_display_name(name)
        if name.startswith("arn:"):
            raise ValueError(
                f"Secret '{display}' cannot be passed as an ARN in contract.secrets. "
                "Reference the secret by name instead."
            )
        if name in blocked_provider or display in blocked_provider:
            raise ValueError(
                f"Secret '{display}' is a sandbox provider credential and cannot be passed in contract.secrets. "
                "Valkyrie supplies this credential automatically; remove it from contract.secrets."
            )
        if is_generated_project_gateway_secret_name(name) and allowed_gateway.get(env_name) != name:
            raise ValueError(
                f"Secret '{display}' is a managed gateway credential and cannot be passed in contract.secrets. "
                "Valkyrie supplies this credential automatically; remove it from contract.secrets."
            )


def selected_project_gateway_reference(
    secret_names: dict[str, str],
    org: "Org",
    selected_project_gateway_secret_ref: str | None,
    benchmark_name: str,
    custom_benchmark_service: str | None,
    *,
    dataset_task: bool = False,
) -> str | None:
    reference = secret_names.get(MODEL_GATEWAY_API_KEY)
    prefix = tenant_secret_prefix(org.id)
    if (
        (
            dataset_task
            or config.classify_benchmark_service_destination(benchmark_name, custom_benchmark_service)
            == config.BenchmarkServiceDestination.HOSTED
        )
        and selected_project_gateway_secret_ref is not None
        and reference == selected_project_gateway_secret_ref
        and reference == secret_names.get(MODEL_GATEWAY_URL)
        and reference.startswith(prefix)
        and is_generated_project_gateway_secret_name(reference.removeprefix(prefix))
    ):
        return reference
    return None
