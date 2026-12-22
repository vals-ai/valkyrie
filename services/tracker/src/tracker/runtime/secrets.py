import os
import re
from typing import Protocol, TypeAlias
from uuid import UUID

from benchmark_service import ModalProviderConfig, SandboxProviderConfig, sandbox_provider_config_from_mapping
from benchmark_service.sandbox.vals_sandbox import ValsSandboxProviderConfig
from pydantic import ValidationError

from tracker import config
from tracker.clients.vals_sandbox import PublicValsSandboxProviderConfig
from tracker.exceptions import InvalidSandboxConfigurationError, SecretConfigurationError


JsonScalar: TypeAlias = str | int | float | bool | None
JsonValue: TypeAlias = JsonScalar | list["JsonValue"] | dict[str, "JsonValue"]
SecretValue: TypeAlias = JsonValue
GA_TENANT_SECRET_ROOT = "valkyrie/tenants/"
TENANT_SECRET_ROOT = os.environ.get("TENANT_SECRET_ROOT", GA_TENANT_SECRET_ROOT)


def stage_secret_name(name: str) -> str:
    if not name.startswith(GA_TENANT_SECRET_ROOT):
        return name
    return f"{TENANT_SECRET_ROOT}{name.removeprefix(GA_TENANT_SECRET_ROOT)}"


def secret_display_name(name: str) -> str:
    if not name.startswith(TENANT_SECRET_ROOT):
        return name
    return name.removeprefix(TENANT_SECRET_ROOT).partition("/")[2] or name


def secret_set_instruction(name: str) -> str:
    display = secret_display_name(name)
    if re.fullmatch(r"[A-Za-z0-9_+=.@-]{1,128}", display):
        return f"Run `valkyrie secret set {display}`."
    return "Set it with `valkyrie secret set` and use the printed reference."


def is_vals_sandbox_credential(name: str, org_id: UUID | None = None) -> bool:
    if not config.AUTH_REQUIRED:
        return False
    if org_id is not None and not name.startswith(TENANT_SECRET_ROOT):
        name = f"{TENANT_SECRET_ROOT}{org_id}/{name}"
    return name in config.MANAGED_VALS_SANDBOX_SECRETS


def validate_provider_secret_type(
    provider_type: str, secret_name: str, managed_org_id: UUID | None, *, operator_approved: bool = False
) -> None:
    if not config.AUTH_REQUIRED:
        return
    if provider_type == config.VALS_SANDBOX_POOL_PROVIDER:
        provider_type = "vals_sandbox"
    if is_vals_sandbox_credential(secret_name):
        if (
            provider_type == "vals_sandbox"
            and managed_org_id is not None
            and secret_name.startswith(f"{TENANT_SECRET_ROOT}{managed_org_id}/")
            and config.MANAGED_VALS_SANDBOX_URL
        ):
            return
    elif provider_type in {"daytona", "daytona_v2", "modal"} or (provider_type == "vals_sandbox" and operator_approved):
        return
    raise SecretConfigurationError("Sandbox provider secrets do not support this provider for this organization.")


def _validate_modal_token_format(provider_config: ModalProviderConfig) -> None:
    problems: list[str] = []
    if not provider_config.MODAL_TOKEN_ID.startswith("ak-"):
        problems.append("MODAL_TOKEN_ID must start with 'ak-'")
    if not provider_config.MODAL_TOKEN_SECRET.startswith("as-"):
        problems.append("MODAL_TOKEN_SECRET must start with 'as-'")
    if problems:
        raise InvalidSandboxConfigurationError(f"Invalid modal settings: {'; '.join(problems)}")


def sandbox_provider_config_from_secret(
    secret: SecretValue, provider_type: str, *, pin_public_ips: bool = False
) -> SandboxProviderConfig:
    if not isinstance(secret, dict):
        raise InvalidSandboxConfigurationError("Expected sandbox provider secret to be a JSON object")
    mapping = {**secret, "type": provider_type}
    try:
        provider_config = (
            PublicValsSandboxProviderConfig.model_validate(mapping)
            if provider_type == "vals_sandbox" and pin_public_ips
            else sandbox_provider_config_from_mapping(mapping)
        )
    except ValidationError as error:
        details = "; ".join(
            f"{'.'.join(map(str, detail['loc']))}: {detail['msg']}" for detail in error.errors(include_input=False)
        )
        raise InvalidSandboxConfigurationError(f"Invalid {provider_type} settings: {details}") from None
    if isinstance(provider_config, ModalProviderConfig):
        _validate_modal_token_format(provider_config)
    return provider_config


class SecretStore(Protocol):
    async def get(self, name: str) -> SecretValue:
        raise NotImplementedError


def require_host_pool(provider_config: SandboxProviderConfig | None) -> None:
    if not isinstance(provider_config, ValsSandboxProviderConfig) or provider_config.VALS_SANDBOX_BACKEND != "hostpool":
        raise InvalidSandboxConfigurationError(
            f"A {config.VALS_SANDBOX_POOL_PROVIDER} secret must set VALS_SANDBOX_BACKEND to hostpool"
        )


def validate_sandbox_provider_secret(
    secret: SecretValue,
    provider_type: str,
    secret_name: str,
    *,
    pin_public_ips: bool | None = None,
) -> SandboxProviderConfig:
    if provider_type == config.VALS_SANDBOX_POOL_PROVIDER:
        provider_config = validate_sandbox_provider_secret(
            secret, "vals_sandbox", secret_name, pin_public_ips=pin_public_ips
        )
        require_host_pool(provider_config)
        return provider_config
    if config.AUTH_REQUIRED and is_vals_sandbox_credential(secret_name):
        url = config.MANAGED_VALS_SANDBOX_URL
        if not url or not isinstance(secret, dict) or secret.get("VALS_SANDBOX_API_URL", url) != url:
            raise SecretConfigurationError("Vals Sandbox requires the deployment's configured API URL.")
        secret = {**secret, "VALS_SANDBOX_API_URL": url}
    return sandbox_provider_config_from_secret(
        secret,
        provider_type,
        pin_public_ips=config.AUTH_REQUIRED if pin_public_ips is None else pin_public_ips,
    )


async def fetch_sandbox_provider_config(
    secret_name: str,
    secret_store: SecretStore,
    provider_type: str,
    managed_org_id: UUID | None = None,
    *,
    operator_approved: bool = False,
) -> SandboxProviderConfig:
    validate_provider_secret_type(provider_type, secret_name, managed_org_id, operator_approved=operator_approved)
    return validate_sandbox_provider_secret(await secret_store.get(secret_name), provider_type, secret_name)


async def resolve_secrets(secrets: dict[str, str], secret_store: SecretStore) -> dict[str, str]:
    resolved: dict[str, str] = {}
    fetched: dict[str, SecretValue] = {}
    for env_name, secret_name in secrets.items():
        if is_vals_sandbox_credential(secret_name):
            raise SecretConfigurationError("The Vals Sandbox credential can only be used by its provider.")
        if secret_name not in fetched:
            fetched[secret_name] = await secret_store.get(secret_name)
        secret_value = fetched[secret_name]
        if isinstance(secret_value, dict):
            if env_name not in secret_value:
                raise SecretConfigurationError(
                    f"Key '{env_name}' not found in JSON secret '{secret_display_name(secret_name)}'. "
                    f"Add it to the JSON value. {secret_set_instruction(secret_name)}"
                )
            resolved[env_name] = str(secret_value[env_name])
        else:
            resolved[env_name] = str(secret_value)
    return resolved
