from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from importlib.metadata import version
from typing import Any, Protocol, cast
from urllib.parse import quote, urlparse
from uuid import UUID

from valkyrie.sdk import LoginSession, ValkyrieAPIError, ValkyrieClient, ValkyrieConfig, ValkyrieSDKError, device_login
from valkyrie.sdk.models import (
    BenchmarkStatus,
    BenchmarkStatusEntry,
    BenchmarkTableRow,
    DatasetResponse,
    DatasetTaskResponse,
    FetchBenchmarkResponse,
    FetchBenchmarksRequest,
    FetchTasksRequest,
    LogEvent,
    SingleTaskResponse,
    TaskArtifactsResponse,
    TasksResponse,
    TaskStatus,
)

RUN_PAGE_LIMIT = 500
TASK_PAGE_LIMIT = 500
URGENT_TASKS = [TaskStatus.ERROR, TaskStatus.EVALUATING, TaskStatus.IN_PROGRESS, TaskStatus.BUILDING]
ACTIVE_TASKS = (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)
OTHER_TASKS = [TaskStatus.PENDING, TaskStatus.STOPPED, TaskStatus.FINISHED]
TRIAGE_ORDER = URGENT_TASKS + OTHER_TASKS
FINAL_STATUSES = frozenset({BenchmarkStatus.FINISHED, BenchmarkStatus.ERROR, BenchmarkStatus.STOPPED})
LIVE_STATUSES = [status for status in BenchmarkStatus if status not in FINAL_STATUSES]


@dataclass(frozen=True)
class Environment:
    name: str
    url: str
    cache_key: str = ""

    @classmethod
    def of(cls, url: str, *, cache_key: str = "") -> Environment:
        return cls(urlparse(url).netloc or url, url, cache_key)

    @property
    def label(self) -> str:
        return self.url if self.name == Environment.of(self.url).name else f"{self.name}  {self.url}"


@dataclass(frozen=True)
class TaskTrace:
    path: str
    steps: list[dict[str, Any]]
    final_metrics: dict[str, Any]
    agent: dict[str, Any]


class RunSource(Protocol):
    environment: Environment

    async def runs(self, since: datetime, limit: int) -> list[BenchmarkTableRow]: ...

    async def statuses(self, run_ids: Sequence[UUID]) -> list[BenchmarkStatusEntry]: ...

    async def datasets(self) -> list[DatasetResponse]: ...

    async def dataset_tasks(self, benchmark: str, dataset: str) -> list[DatasetTaskResponse]: ...

    async def agents(self) -> list[str]: ...

    async def benchmarks(self) -> list[str]: ...

    def watch_run(self, run_id: UUID) -> AsyncIterator[FetchBenchmarkResponse]: ...

    async def tasks(self, run_id: UUID) -> TasksResponse: ...

    async def task(self, run_id: UUID, task_id: str) -> SingleTaskResponse: ...

    async def trajectory(self, run_id: UUID, task_id: str) -> TaskTrace | None: ...

    async def task_artifacts(self, run_id: UUID, task_id: str) -> TaskArtifactsResponse | None: ...

    async def fetch_logs(self, run_id: UUID, task_id: str) -> list[LogEvent]: ...

    def stream_logs(self, run_id: UUID, task_id: str) -> AsyncIterator[LogEvent]: ...

    async def start_run(
        self,
        *,
        benchmark: str,
        agent: str,
        model: str | None = None,
        provider: str | None = None,
        concurrency: int = 5,
        dataset: str | None = None,
        label: str | None = None,
    ) -> BenchmarkTableRow: ...

    async def stop_run(self, run_id: UUID, *, force: bool = False, task_ids: Sequence[str] | None = None) -> str: ...

    async def retry_run(
        self, run_id: UUID, *, task_ids: Sequence[str] | None = None, from_scratch: bool = False
    ) -> str: ...

    async def resume_run(self, run_id: UUID, *, task_ids: Sequence[str] | None = None) -> str: ...

    async def close(self) -> None: ...


class TrackerSource:
    def __init__(self, client: ValkyrieClient, environment: Environment) -> None:
        self._client = client
        self.environment = environment

    @classmethod
    def from_config(cls, config: ValkyrieConfig) -> TrackerSource:
        scope = config.url
        if config.api_key is not None:
            scope = f"{config.url}\0key\0{config.api_key.get_secret_value()}"
        else:
            try:
                session = LoginSession.load(config.url)
            except ValkyrieSDKError:
                session = None
            if session is not None:
                scope = f"{config.url}\0tenant\0{session.tenant or ''}\0{session.project_id}"
        cache_key = hashlib.sha256(scope.encode("utf-8")).hexdigest()[:16]
        return cls(
            ValkyrieClient(config, user_agent=f"valkyrie-cli/{version('valkyrie-cli')}"),
            Environment.of(config.url, cache_key=cache_key),
        )

    async def runs(self, since: datetime, limit: int) -> list[BenchmarkTableRow]:
        recent = FetchBenchmarksRequest(started_after=since, limit=min(limit, RUN_PAGE_LIMIT))
        live = FetchBenchmarksRequest(status=LIVE_STATUSES, limit=RUN_PAGE_LIMIT)
        runs, still_going = await asyncio.gather(
            _take(self._client.runs.iter(recent), limit), _take(self._client.runs.iter(live))
        )
        return list({run.id: run for run in runs + still_going}.values())

    async def statuses(self, run_ids: Sequence[UUID]) -> list[BenchmarkStatusEntry]:
        response = await self._client.benchmarks.statuses(run_ids)
        return response.entries

    async def datasets(self) -> list[DatasetResponse]:
        benchmarks = (await self._client.benchmark_definitions.list()).benchmarks
        listings = await asyncio.gather(*(self._client.datasets.list(benchmark.name) for benchmark in benchmarks))
        return [dataset for listing in listings for dataset in listing.datasets]

    async def dataset_tasks(self, benchmark: str, dataset: str) -> list[DatasetTaskResponse]:
        return await self._client.datasets.versions.tasks(benchmark, dataset)

    async def agents(self) -> list[str]:
        return sorted(entry.name for entry in (await self._client.agents.list()).agents)

    async def benchmarks(self) -> list[str]:
        return sorted(entry.name for entry in (await self._client.benchmark_definitions.list()).benchmarks)

    def watch_run(self, run_id: UUID) -> AsyncIterator[FetchBenchmarkResponse]:
        return self._client.runs.stream(run_id)

    async def tasks(self, run_id: UUID) -> TasksResponse:
        urgent, rest = await asyncio.gather(
            self._client.benchmarks.tasks(
                run_id, FetchTasksRequest(status=URGENT_TASKS, sort="status", limit=TASK_PAGE_LIMIT)
            ),
            self._client.benchmarks.tasks(run_id, FetchTasksRequest(status=OTHER_TASKS, limit=TASK_PAGE_LIMIT)),
        )
        room = max(TASK_PAGE_LIMIT - len(urgent.tasks), 0)
        return TasksResponse(tasks=urgent.tasks + rest.tasks[:room], total_count=urgent.total_count + rest.total_count)

    async def task(self, run_id: UUID, task_id: str) -> SingleTaskResponse:
        try:
            return await self._client.benchmarks.task(run_id, task_id)
        except ValueError as error:
            raise ValkyrieSDKError(f"No detail for this task: {error}") from error

    async def trajectory(self, run_id: UUID, task_id: str) -> TaskTrace | None:
        try:
            payload = await self._client.request_json(
                "GET", f"/benchmarks/{run_id}/tasks/{quote(task_id, safe='')}/trajectory"
            )
        except ValkyrieAPIError as error:
            if error.status_code in (204, 404):
                return None
            raise
        except ValueError:
            return None
        if not isinstance(payload, dict):
            return None
        payload_dict = cast(dict[str, Any], payload)
        raw = payload_dict.get("trajectory")
        if not isinstance(raw, dict):
            return None
        raw_dict = cast(dict[str, Any], raw)
        raw_steps = raw_dict.get("steps")
        steps: list[dict[str, Any]] = (
            [cast(dict[str, Any], step) for step in raw_steps if isinstance(step, dict)]
            if isinstance(raw_steps, list)
            else []
        )
        metrics: dict[str, Any] = (
            cast(dict[str, Any], raw_dict["final_metrics"]) if isinstance(raw_dict.get("final_metrics"), dict) else {}
        )
        agent: dict[str, Any] = (
            cast(dict[str, Any], raw_dict["agent"]) if isinstance(raw_dict.get("agent"), dict) else {}
        )
        return TaskTrace(path=str(payload_dict.get("path", "")), steps=steps, final_metrics=metrics, agent=agent)

    async def task_artifacts(self, run_id: UUID, task_id: str) -> TaskArtifactsResponse | None:
        try:
            return await self._client.benchmarks.artifacts(run_id, task_id)
        except ValkyrieAPIError as error:
            if error.status_code == 404:
                return None
            raise

    async def fetch_logs(self, run_id: UUID, task_id: str) -> list[LogEvent]:
        return await self._client.logs.fetch_task(run_id, task_id)

    def stream_logs(self, run_id: UUID, task_id: str) -> AsyncIterator[LogEvent]:
        return self._client.logs.stream_task(run_id, task_id)

    async def start_run(
        self,
        *,
        benchmark: str,
        agent: str,
        model: str | None = None,
        provider: str | None = None,
        concurrency: int = 5,
        dataset: str | None = None,
        label: str | None = None,
    ) -> BenchmarkTableRow:
        started = await self._client.runs.start(
            agent,
            benchmark,
            model=model or None,
            provider=provider or None,
            concurrency=concurrency,
            dataset=dataset or None,
            label=label or None,
        )
        return BenchmarkTableRow(
            id=started.benchmark_id,
            name=started.benchmark_name,
            agent_name=started.agent_name,
            model=model or None,
            started_at=started.started_at,
            finished_at=None,
            status=BenchmarkStatus.IN_PROGRESS,
            total_tasks=started.task_count,
            finished_tasks=0,
            task_state_counts={TaskStatus.PENDING.value: started.task_count},
            started_by_email=None,
            label=label or None,
        )

    async def stop_run(self, run_id: UUID, *, force: bool = False, task_ids: Sequence[str] | None = None) -> str:
        return (await self._client.runs.stop(run_id, force=force, task_ids=task_ids)).status

    async def retry_run(
        self, run_id: UUID, *, task_ids: Sequence[str] | None = None, from_scratch: bool = False
    ) -> str:
        return (await self._client.runs.retry(run_id, task_ids=task_ids, from_scratch=from_scratch)).status

    async def resume_run(self, run_id: UUID, *, task_ids: Sequence[str] | None = None) -> str:
        return (await self._client.runs.resume(run_id, task_ids=task_ids)).status

    async def close(self) -> None:
        await self._client.close()


class Switcher(Protocol):
    def choices(self) -> list[Environment]: ...

    def open(self, url: str) -> RunSource: ...

    def login(self, url: str, announce: Callable[[str, str], None]) -> LoginSession: ...


class TrackerSwitcher:
    def __init__(self, profiles: Mapping[str, str] | None = None) -> None:
        self.profiles = {name: url.rstrip("/") for name, url in (profiles or {}).items()}

    def environment(self, url: str) -> Environment:
        url = url.rstrip("/")
        name = next((name for name, saved in self.profiles.items() if saved == url), None)
        return Environment(name, url) if name else Environment.of(url)

    def choices(self) -> list[Environment]:
        urls = [*self.profiles.values(), *(login.tracker_url.rstrip("/") for login in LoginSession.saved())]
        return [self.environment(url) for url in dict.fromkeys(urls)]

    def open(self, url: str) -> RunSource:
        source = TrackerSource.from_config(ValkyrieConfig(url=url))
        source.environment = replace(self.environment(source.environment.url), cache_key=source.environment.cache_key)
        return source

    def login(self, url: str, announce: Callable[[str, str], None]) -> LoginSession:
        return device_login(url, announce)


async def _take(rows: AsyncIterator[BenchmarkTableRow], count: int | None = None) -> list[BenchmarkTableRow]:
    taken: list[BenchmarkTableRow] = []
    async for row in rows:
        taken.append(row)
        if len(taken) == count:
            break
    return taken
