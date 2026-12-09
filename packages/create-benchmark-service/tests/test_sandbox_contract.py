"""Tests for concrete sandbox contract implementations.

Run: uv run pytest tests/test_sandbox_contract.py
"""

import pytest
from pydantic import TypeAdapter

from benchmark_service import SandboxCapacityDomain as RootSandboxCapacityDomain
from benchmark_service.sandbox import (
    DaytonaProviderConfig,
    DaytonaV2ProviderConfig,
    DockerProviderConfig,
    ModalProviderConfig,
    ResourceCapacity,
    Resources,
    Sandbox,
    SandboxCapacity,
    SandboxCapacityDomain,
    SandboxProvider,
    SandboxProviderConfig,
    ValsSandboxProviderConfig,
)


_SANDBOX_IMPLEMENTATIONS = tuple(
    implementation
    for contract in (Sandbox, SandboxProvider)
    for implementation in contract.__subclasses__()
    if implementation.__module__.startswith("benchmark_service.sandbox.")
)


def test_sandbox_implementations_are_concrete() -> None:
    """Verify every loaded production implementation satisfies its abstract contract.

    Test cases:
    - Sandbox implementations have no missing abstract methods.
    - SandboxProvider implementations have no missing abstract methods.
    """
    incomplete = {
        implementation.__name__: sorted(implementation.__abstractmethods__)
        for implementation in _SANDBOX_IMPLEMENTATIONS
        if implementation.__abstractmethods__
    }

    assert not incomplete, f"Sandbox implementations are missing abstract methods: {incomplete}"


def test_capacity_contract_is_exported_and_backward_compatible() -> None:
    assert RootSandboxCapacityDomain is SandboxCapacityDomain
    resource = ResourceCapacity(total=1, used=0)
    capacity = SandboxCapacity(cpu=resource, memory=resource, disk=resource)

    assert capacity.gpu is None
    assert capacity.allowed_gpu_types is None


async def test_provider_capacity_defaults_to_unsupported() -> None:
    provider = ModalProviderConfig(MODAL_TOKEN_ID="id", MODAL_TOKEN_SECRET="secret").create_provider()

    assert await provider.get_capacity() is None
    assert await provider.get_capacity_domains() is None


_CONFORMANCE_CONFIGS = {
    config.type: config
    for config in (
        DaytonaProviderConfig(DAYTONA_API_KEY="key", DAYTONA_API_URL="https://app.daytona.io/api", DAYTONA_TARGET="us"),
        DaytonaV2ProviderConfig(DAYTONA_V2_API_KEY="key"),
        ModalProviderConfig(MODAL_TOKEN_ID="id", MODAL_TOKEN_SECRET="secret"),
        DockerProviderConfig(),
        ValsSandboxProviderConfig(VALS_SANDBOX_API_URL="https://vals-sandbox.example.com", VALS_SANDBOX_API_KEY="key"),
    )
}


@pytest.mark.description("Every provider config type has a provider in the conformance suite below.")
def test_every_provider_config_is_in_the_conformance_suite() -> None:
    configs = set(TypeAdapter(SandboxProviderConfig).json_schema()["discriminator"]["mapping"])

    assert configs == set(_CONFORMANCE_CONFIGS)


@pytest.mark.description("Every production provider defines `fit` rather than inheriting the pass-through default.")
def test_every_provider_defines_fit() -> None:
    inherited = [
        implementation.__name__
        for implementation in SandboxProvider.__subclasses__()
        if implementation.__module__.startswith("benchmark_service.sandbox.")
        and implementation.fit is SandboxProvider.fit
    ]

    assert not inherited


@pytest.mark.description(
    "Only the vals_sandbox provider prepares images; every other provider keeps the no-op default."
)
def test_only_vals_sandbox_prepares_images() -> None:
    preparing = [
        implementation.__name__
        for implementation in SandboxProvider.__subclasses__()
        if implementation.__module__.startswith("benchmark_service.sandbox.")
        and implementation.prepare_image is not SandboxProvider.prepare_image
    ]

    assert preparing == ["ValsSandboxProvider"]


@pytest.mark.description("A fitted shape never shrinks the request, and fitting it again returns the same shape.")
@pytest.mark.parametrize("provider_type", sorted(_CONFORMANCE_CONFIGS))
@pytest.mark.parametrize(
    "resources",
    [
        Resources(vcpu=0.25, memory=1, disk=1),
        Resources(vcpu=1.5, memory=2, disk=10),
        Resources(vcpu=2, memory=16, disk=20),
        Resources(vcpu=8, memory=64, disk=100),
    ],
)
async def test_fit_never_shrinks_and_is_stable(provider_type: str, resources: Resources) -> None:
    provider = _CONFORMANCE_CONFIGS[provider_type].create_provider()
    fitted = provider.fit(resources)

    assert fitted.vcpu >= resources.vcpu
    assert fitted.memory >= resources.memory and fitted.disk >= resources.disk and fitted.gpu == resources.gpu
    assert provider.fit(fitted) == fitted
