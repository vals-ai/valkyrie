from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import UUID

from benchmark_service import SandboxProviderConfig

from tracker.exceptions import InvalidSandboxConfigurationError
from tracker.runtime.logs import BenchmarkLogLocations, BenchmarkLogSink, LogProvider
from tracker.runtime.secrets import SecretStore, fetch_sandbox_provider_config
from tracker.runtime.storage import ArtifactLocations, ObjectStore


if TYPE_CHECKING:
    from tracker.types import FinalViewResponse, StartBenchmarkRequest


@dataclass
class RuntimeServices(ABC):
    objects: ObjectStore
    secrets: SecretStore
    logs: BenchmarkLogSink
    log_reader: LogProvider
    log_locations: BenchmarkLogLocations
    artifacts: ArtifactLocations
    sandbox_provider: str = "daytona"
    sandbox_provider_secret_name: str | None = None
    managed_org_id: UUID | None = None
    operator_approved_org: bool = False

    @abstractmethod
    async def prepare_execution(self, request: "StartBenchmarkRequest", benchmark_id: UUID) -> None:
        raise NotImplementedError

    @abstractmethod
    async def run_completion_callback(self, final_view: "FinalViewResponse") -> None:
        raise NotImplementedError

    async def request_trajectory_conversion(
        self, archive_key: str, agent: str, model: str | None, task_id: str, attempt_id: str
    ) -> None:
        return None

    async def get_sandbox_provider_config(self) -> SandboxProviderConfig:
        if not self.sandbox_provider_secret_name:
            raise InvalidSandboxConfigurationError("Sandbox access requires a provider secret name")

        return await fetch_sandbox_provider_config(
            self.sandbox_provider_secret_name,
            self.secrets,
            self.sandbox_provider,
            self.managed_org_id,
            operator_approved=self.operator_approved_org,
        )
