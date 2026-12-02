from collections.abc import Callable, Mapping
from typing import Protocol, TypeAlias

from benchmark_service.client import BenchmarkServiceClient
from benchmark_service.remote_grading import RemoteGradingAuthorization
from benchmark_service.sandbox import SandboxProviderConfig
from benchmark_service.schemas import ChildEgress, SetupTaskResponse

from tracker.clients.dataset_tasks import DatasetTaskService

TaskService: TypeAlias = BenchmarkServiceClient | DatasetTaskService


class SetupTaskService(Protocol):
    async def setup_task(
        self,
        task_id: str,
        instance_id: str,
        sandbox_provider: SandboxProviderConfig | None = None,
        on_message: Callable[[str], None] | None = None,
        dataset: str | None = None,
        child_egress: dict[str, ChildEgress] | None = None,
        remote_grading_authorization: RemoteGradingAuthorization | None = None,
        env_vars: Mapping[str, str] | None = None,
    ) -> SetupTaskResponse: ...
