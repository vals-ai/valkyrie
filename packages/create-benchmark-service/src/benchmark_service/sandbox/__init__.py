from __future__ import annotations

import logging
from collections.abc import Mapping
from functools import cache
from importlib.metadata import EntryPoint, entry_points
from typing import Annotated, Any, Literal, cast, get_args, get_origin

from pydantic import Field, PlainValidator, SerializeAsAny, TypeAdapter

from benchmark_service.sandbox.compose import ComposeSandbox
from benchmark_service.sandbox.daytona import DaytonaProviderConfig
from benchmark_service.sandbox.daytona_v2 import DaytonaV2ProviderConfig
from benchmark_service.sandbox.local.docker import DockerProviderConfig
from benchmark_service.sandbox.modal import ModalProviderConfig
from benchmark_service.sandbox.vals_sandbox import ValsSandboxProviderConfig
from benchmark_service.sandbox.types import (
    ProviderConfig,
    Checkpoint,
    CheckpointKind,
    SavedCheckpoint,
    ComposeSource,
    DockerfileSource,
    ExecResult,
    ImageSource,
    MissingSandboxConfigError,
    ResourceCapacity,
    Resources,
    Sandbox,
    SandboxCapacity,
    SandboxBuildError,
    SandboxCapabilities,
    SandboxCapacityDomain,
    SandboxCommandError,
    SandboxConnectionError,
    SandboxAccountRejectedError,
    SandboxRejectedError,
    SandboxCreateRequest,
    SandboxError,
    UnsupportedSandboxConfigError,
    SandboxNotFoundError,
    SandboxProvider,
    SandboxQuery,
    SandboxReservationDemand,
    SandboxSource,
    SnapshotSource,
    TargetedSnapshotSource,
    VolumeMount,
)

_BuiltinProviderConfig = Annotated[
    DaytonaProviderConfig
    | DaytonaV2ProviderConfig
    | ModalProviderConfig
    | DockerProviderConfig
    | ValsSandboxProviderConfig,
    Field(discriminator="type"),
]

logger = logging.getLogger(__name__)


@cache
def _provider_config_entries() -> dict[str, type[ProviderConfig[str]] | EntryPoint]:
    configs: dict[str, type[ProviderConfig[str]] | EntryPoint] = {
        "daytona": DaytonaProviderConfig,
        "daytona_v2": DaytonaV2ProviderConfig,
        "modal": ModalProviderConfig,
        "docker": DockerProviderConfig,
        "vals_sandbox": ValsSandboxProviderConfig,
    }
    for entry in entry_points(group="benchmark_service.sandbox_providers"):
        if entry.name in configs:
            raise ValueError(f"Duplicate sandbox provider {entry.name!r}")
        configs[entry.name] = entry
    return configs


@cache
def _load_provider_config(entry: EntryPoint) -> type[ProviderConfig[str]] | None:
    try:
        config = entry.load()
    except ImportError:
        logger.warning("Cannot import sandbox provider %r", entry.name)
        return None
    if not isinstance(config, type) or not issubclass(config, ProviderConfig):
        raise ValueError(f"Sandbox provider {entry.name!r} must extend ProviderConfig")
    field = config.model_fields.get("type")
    if (
        field is None
        or get_origin(field.annotation) is not Literal
        or get_args(field.annotation) != (entry.name,)
        or field.default != entry.name
    ):
        raise ValueError(f"Sandbox provider {entry.name!r} must declare a matching literal type and default")
    return cast(type[ProviderConfig[str]], config)


def _provider_config_type(name: str) -> type[ProviderConfig[str]] | None:
    entry = _provider_config_entries().get(name)
    return _load_provider_config(entry) if isinstance(entry, EntryPoint) else entry


def _validate_provider_config(data: Any) -> ProviderConfig[str]:
    if isinstance(data, ProviderConfig):
        return cast(ProviderConfig[str], data)
    if not isinstance(data, Mapping):
        raise ValueError("Sandbox provider configuration must be a mapping")
    provider_type = cast(Mapping[str, Any], data).get("type")
    if not isinstance(provider_type, str) or (config := _provider_config_type(provider_type)) is None:
        raise ValueError(f"Unknown sandbox provider type {provider_type!r}")
    return config.model_validate(data)


SandboxProviderConfig = Annotated[
    SerializeAsAny[ProviderConfig[str]],
    PlainValidator(_validate_provider_config, json_schema_input_type=_BuiltinProviderConfig),
]

_provider_config_adapter: TypeAdapter[SandboxProviderConfig] = TypeAdapter(SandboxProviderConfig)


def sandbox_provider_config_from_mapping(data: Mapping[str, Any]) -> SandboxProviderConfig:
    return _provider_config_adapter.validate_python(data)


def priced_provider_types() -> list[str]:
    """Provider types whose sandboxes price themselves through ``Sandbox.cost_usd``."""
    return [
        name for name in _provider_config_entries() if getattr(_provider_config_type(name), "prices_sandboxes", False)
    ]


__all__ = [
    "ProviderConfig",
    "Checkpoint",
    "CheckpointKind",
    "SavedCheckpoint",
    "ComposeSource",
    "ComposeSandbox",
    "DaytonaProviderConfig",
    "DaytonaV2ProviderConfig",
    "DockerProviderConfig",
    "DockerfileSource",
    "ExecResult",
    "ImageSource",
    "MissingSandboxConfigError",
    "ModalProviderConfig",
    "ResourceCapacity",
    "Resources",
    "Sandbox",
    "SandboxAccountRejectedError",
    "SandboxBuildError",
    "SandboxCapabilities",
    "SandboxCapacity",
    "SandboxCapacityDomain",
    "SandboxCommandError",
    "SandboxConnectionError",
    "SandboxAccountRejectedError",
    "SandboxRejectedError",
    "SandboxCreateRequest",
    "SandboxError",
    "UnsupportedSandboxConfigError",
    "SandboxNotFoundError",
    "SandboxProvider",
    "SandboxProviderConfig",
    "SandboxQuery",
    "SandboxReservationDemand",
    "SandboxSource",
    "SnapshotSource",
    "TargetedSnapshotSource",
    "ValsSandboxProviderConfig",
    "VolumeMount",
    "priced_provider_types",
    "sandbox_provider_config_from_mapping",
]
