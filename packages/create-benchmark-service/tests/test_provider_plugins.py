from collections.abc import Iterator
from importlib import metadata, reload
from importlib.metadata import EntryPoint
from typing import Literal, cast
from unittest.mock import MagicMock

from pydantic import BaseModel, Field
import pytest

import benchmark_service.sandbox as sandbox
from benchmark_service.sandbox import SandboxProviderConfig, sandbox_provider_config_from_mapping
from benchmark_service.sandbox.types import ProviderConfig, SandboxProvider


class ExampleProviderConfig(ProviderConfig[Literal["example"]]):
    type: Literal["example"] = Field(default="example", frozen=True)
    token: str = Field(min_length=4, repr=False)
    endpoint: str

    def accepts_service_requests(self) -> bool:
        return False

    def create_provider(self) -> SandboxProvider:
        return cast(SandboxProvider, MagicMock(spec=SandboxProvider))


class ProviderRequest(BaseModel):
    sandbox_provider: SandboxProviderConfig


@pytest.fixture
def plugin(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[EntryPoint]]:
    configs = [
        EntryPoint(
            name="example",
            value=f"{__name__}:ExampleProviderConfig",
            group="benchmark_service.sandbox_providers",
        )
    ]

    def entries(*, group: str) -> list[EntryPoint]:
        assert group == "benchmark_service.sandbox_providers"
        return configs

    try:
        with monkeypatch.context() as patch:
            patch.setattr(metadata, "entry_points", entries)
            reload(sandbox)
            yield configs
    finally:
        reload(sandbox)


@pytest.mark.usefixtures("plugin")
class TestProviderPlugins:
    @pytest.mark.description(
        "An installed provider validates its own fields and retains them through a request round trip."
    )
    def test_plugin_request_round_trip(self) -> None:
        data = {"type": "example", "token": "test-token", "endpoint": "http://example.invalid"}
        request = ProviderRequest(sandbox_provider=sandbox_provider_config_from_mapping(data))

        restored = ProviderRequest.model_validate_json(request.model_dump_json())

        assert isinstance(restored.sandbox_provider, ExampleProviderConfig)
        assert restored.model_dump() == {"sandbox_provider": data}
        assert "test-token" not in repr(restored.sandbox_provider)

    @pytest.mark.description("A provider extension rejects a request that omits its required credential.")
    def test_plugin_validates_fields(self) -> None:
        with pytest.raises(ValueError, match="token"):
            sandbox_provider_config_from_mapping({"type": "example", "endpoint": "http://example.invalid"})

    @pytest.mark.description("A provider configuration declares that service requests are disabled.")
    def test_plugin_service_opt_in(self) -> None:
        config = ExampleProviderConfig(token="test-token", endpoint="http://example.invalid")

        assert not config.accepts_service_requests()

    @pytest.mark.description("An unknown provider type fails validation without creating a sandbox.")
    def test_unknown_provider(self) -> None:
        with pytest.raises(ValueError, match="Unknown sandbox provider"):
            sandbox_provider_config_from_mapping({"type": "not-installed"})

    @pytest.mark.description(
        "A leftover provider registration does not block available providers in a reused environment."
    )
    def test_stale_provider_registration(self, plugin: list[EntryPoint]) -> None:
        plugin.insert(
            0,
            EntryPoint(
                name="retired",
                value="missing_sandbox_provider:RetiredProviderConfig",
                group="benchmark_service.sandbox_providers",
            ),
        )

        assert isinstance(sandbox_provider_config_from_mapping({"type": "docker"}), sandbox.DockerProviderConfig)
        assert isinstance(
            sandbox_provider_config_from_mapping(
                {"type": "example", "token": "test-token", "endpoint": "http://example.invalid"}
            ),
            ExampleProviderConfig,
        )
        assert sandbox.priced_provider_types() == ["daytona_v2", "vals_sandbox"]


@pytest.mark.description("An installed extension cannot replace a built-in provider.")
def test_duplicate_provider_is_rejected(plugin: list[EntryPoint]) -> None:
    plugin[:] = [
        EntryPoint(
            name="docker",
            value="benchmark_service.sandbox.local.docker:DockerProviderConfig",
            group="benchmark_service.sandbox_providers",
        )
    ]
    with pytest.raises(ValueError, match="Duplicate sandbox provider"):
        sandbox_provider_config_from_mapping({"type": "docker"})
