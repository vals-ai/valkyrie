import asyncio
import json
from collections.abc import Mapping
from pathlib import Path
from typing import cast

from benchmark_service import SandboxProviderConfig
from benchmark_service.sandbox import (
    DaytonaProviderConfig,
    DaytonaV2ProviderConfig,
    ModalProviderConfig,
    ValsSandboxProviderConfig,
)
from dotenv import dotenv_values

from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.exceptions import InvalidSandboxConfigurationError, SecretNotFoundError, SecretsError
from tracker.runtime.secrets import SecretValue, sandbox_provider_config_from_secret

PROVIDER_SETTING_NAMES = frozenset(
    name
    for config in (DaytonaProviderConfig, DaytonaV2ProviderConfig, ModalProviderConfig, ValsSandboxProviderConfig)
    for name in config.model_fields
    if name.isupper()
)


GATEWAY_SETTING_NAMES = frozenset({MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL})


class InMemorySecretStore:
    def __init__(self, references: Mapping[str, str], values: Mapping[str, str]) -> None:
        missing = references.keys() - values.keys()
        if missing:
            raise SecretsError(
                f"The secrets file has no value for {', '.join(sorted(missing))}. Add it, then retry the run."
            )
        self._values: dict[str, dict[str, SecretValue]] = {}
        for name, reference in references.items():
            self._values.setdefault(reference, {})[name] = values[name]

    async def get(self, name: str) -> SecretValue:
        try:
            return self._values[name]
        except KeyError:
            raise SecretNotFoundError(f"Local execution has no values for secret reference '{name}'") from None


class SecretsFile:
    def __init__(self, path: Path) -> None:
        self._path = path

    async def get(self, name: str) -> SecretValue:
        if name in PROVIDER_SETTING_NAMES | GATEWAY_SETTING_NAMES:
            raise SecretsError(f"Tasks cannot read sandbox provider or model gateway settings: {name}")
        values = await asyncio.to_thread(dotenv_values, self._path, interpolate=False)
        if (value := values.get(name)) is None:
            raise SecretNotFoundError(f"The local secrets file has no value for '{name}'")
        return value


def load_execution_secrets(path: Path | None, references: Mapping[str, str]) -> dict[str, str]:
    if not references or path is None:
        return {}
    if reserved := sorted(references.keys() & PROVIDER_SETTING_NAMES):
        raise SecretsError(f"Agent secrets cannot read sandbox provider settings: {', '.join(reserved)}")
    if not path.is_file():
        raise SecretsError("Configured local secrets file does not exist")
    values = dotenv_values(path, interpolate=False)
    return {name: value for name in references if (value := values.get(name)) is not None}


def load_sandbox_provider_config(path: Path | None, provider: str) -> SandboxProviderConfig:
    if path is None:
        raise InvalidSandboxConfigurationError(f"Local {provider} execution requires a secrets_file")
    values: dict[str, SecretValue] = {
        name: value for name, value in dotenv_values(path, interpolate=False).items() if value is not None
    }
    return sandbox_provider_config_from_secret(values, provider)


def load_sandbox_provider_file(path: Path, provider: str | None = None) -> SandboxProviderConfig:
    if not path.is_absolute():
        raise InvalidSandboxConfigurationError("SANDBOX_PROVIDER_FILE must be an absolute path")
    try:
        values = cast(SecretValue, json.loads(path.read_text()))
    except (OSError, ValueError):
        raise InvalidSandboxConfigurationError("Cannot read SANDBOX_PROVIDER_FILE as JSON") from None
    if not isinstance(values, dict):
        raise InvalidSandboxConfigurationError("Expected sandbox provider secret to be a JSON object")
    file_provider = values.get("type")
    if file_provider is not None and file_provider != provider and provider is not None:
        raise InvalidSandboxConfigurationError("Requested sandbox provider does not match SANDBOX_PROVIDER_FILE")
    if provider is None:
        if not isinstance(file_provider, str) or not file_provider:
            raise InvalidSandboxConfigurationError("SANDBOX_PROVIDER_FILE requires a provider type")
        provider = file_provider
    return sandbox_provider_config_from_secret(values, provider)
