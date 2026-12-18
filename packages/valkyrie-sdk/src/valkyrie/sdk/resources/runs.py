"""Run lifecycle operations for the async Valkyrie SDK."""

from __future__ import annotations

import asyncio
import json
import tempfile
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, TypedDict, cast, overload
from uuid import UUID, uuid4

from valkyrie.sdk._sse import error_detail, server_sent_events
from valkyrie.sdk._transfer import finish_before_cancelling
from valkyrie.sdk.errors import ValkyrieInputError, ValkyrieSDKError, ValkyrieRunError, ValkyrieStreamError
from valkyrie.sdk.models import (
    AgentContractRequest,
    AgentReleaseSelection,
    AnalyzeBenchmarkRequest,
    AnalyzeEvent,
    BenchmarkTableRow,
    FetchBenchmarkResponse,
    FetchBenchmarkMetadataResponse,
    FetchBenchmarksRequest,
    FetchBenchmarksResponse,
    FilterOptionsResponse,
    FinalViewResponse,
    RetrieveResultsResponse,
    ResultsExistResponse,
    RetryMode,
    RegradeBenchmarkRequest,
    RegradeBenchmarkResponse,
    RetryOrResumeBenchmarkResponse,
    ProjectResponse,
    RunSnapshot,
    RunStreamEvent,
    S3UploadResultsResponse,
    RunMonitoring,
    StartBenchmarkRequest,
    StartBenchmarkResponse,
    RescoreBenchmarkResponse,
    StopBenchmarkResponse,
    ShedBenchmarkRequest,
    ShedBenchmarkResponse,
    UpdateBenchmarkConcurrencyRequest,
    UpdateBenchmarkConcurrencyResponse,
)
from valkyrie.sdk.output_archive import extract_output_archive

if TYPE_CHECKING:
    from valkyrie.sdk.client import ValkyrieClient


class RunsResource:
    """Async operations for the Valkyrie run lifecycle."""

    def __init__(self, client: ValkyrieClient) -> None:
        self._sdk = client

    def request(
        self,
        agent: str | AgentContractRequest,
        benchmark: str,
        *,
        model: str | None = None,
        agent_release: AgentReleaseSelection | None = None,
        admission_id: UUID | None = None,
        concurrency: int | None = None,
        priority: int | None = None,
        task_ids: Sequence[str] | None = None,
        slice_str: str | None = None,
        dataset: str | None = None,
        dataset_version: str | None = None,
        label: str | None = None,
        lambda_function: str | None = None,
        provider: str | None = None,
        agent_kwargs: Mapping[str, str] | None = None,
        secrets: Mapping[str, str] | None = None,
        service_headers: Mapping[str, str] | None = None,
        ignore_custom_services: bool = False,
        project: str | None = None,
        monitoring: RunMonitoring | None = None,
    ) -> StartBenchmarkRequest:
        """Build the request `start()` sends, to pass to a run group launch."""
        check_start_options(concurrency, priority, task_ids, slice_str)
        if not benchmark.strip():
            raise ValkyrieRunError("benchmark must not be blank")

        contract = normalize_contract(agent, model=model, agent_kwargs=agent_kwargs, secrets=secrets)

        if agent_release is not None:
            contract.agent_release = agent_release

        return StartBenchmarkRequest(
            admission_id=(admission_id or uuid4()) if contract.agent_release else admission_id,
            contract=contract,
            benchmark_name=benchmark,
            priority=priority,
            task_ids=list(task_ids) if task_ids else None,
            slice_str=slice_str,
            dataset=dataset,
            dataset_version=dataset_version,
            label=label,
            lambda_function=lambda_function,
            service_headers=dict(service_headers or {}),
            sandbox_provider=provider,
            ignore_custom_services=ignore_custom_services,
            project=project,
            monitoring=monitoring,
            **start_concurrency_fields(concurrency),
        )

    async def start(
        self,
        agent: str | AgentContractRequest,
        benchmark: str,
        *,
        model: str | None = None,
        agent_release: AgentReleaseSelection | None = None,
        admission_id: UUID | None = None,
        concurrency: int | None = None,
        priority: int | None = None,
        task_ids: Sequence[str] | None = None,
        slice_str: str | None = None,
        dataset: str | None = None,
        dataset_version: str | None = None,
        label: str | None = None,
        lambda_function: str | None = None,
        provider: str | None = None,
        agent_kwargs: Mapping[str, str] | None = None,
        secrets: Mapping[str, str] | None = None,
        service_headers: Mapping[str, str] | None = None,
        ignore_custom_services: bool = False,
        project: str | None = None,
        monitoring: RunMonitoring | None = None,
    ) -> StartBenchmarkResponse:
        """Start a run from an uploaded agent name or complete contract, in the project whose handle is ``project``."""
        return await post_start(
            self._sdk,
            self.request(
                agent,
                benchmark,
                model=model,
                agent_release=agent_release,
                admission_id=admission_id,
                concurrency=concurrency,
                priority=priority,
                task_ids=task_ids,
                slice_str=slice_str,
                dataset=dataset,
                dataset_version=dataset_version,
                label=label,
                lambda_function=lambda_function,
                provider=provider,
                agent_kwargs=agent_kwargs,
                secrets=secrets,
                service_headers=service_headers,
                ignore_custom_services=ignore_custom_services,
                project=project,
                monitoring=monitoring,
            ),
        )

    async def fetch(self, run_id: UUID) -> FetchBenchmarkResponse:
        """Fetch the latest state of a run."""
        return await self._sdk.request_model(
            "GET",
            "/fetch-benchmark",
            FetchBenchmarkResponse,
            params={"benchmark_id": str(run_id)},
        )

    async def filter_options(self, *, project: str | None = None) -> FilterOptionsResponse:
        """Discover valid run-filter values from this organization's run history.

        `project` narrows the values to runs in that project, given by its handle.
        """
        return await self._sdk.request_model(
            "GET",
            "/benchmarks/filter-options",
            FilterOptionsResponse,
            params=None if project is None else {"project": project},
        )

    async def list(self, request: FetchBenchmarksRequest | None = None) -> FetchBenchmarksResponse:
        """List runs using typed filters and pagination."""
        resolved_request = request or FetchBenchmarksRequest()
        return await self._sdk.request_model(
            "GET",
            "/fetch-benchmarks",
            FetchBenchmarksResponse,
            params=resolved_request.model_dump(exclude_none=True, mode="json"),
        )

    async def iter(self, request: FetchBenchmarksRequest | None = None) -> AsyncIterator[BenchmarkTableRow]:
        """Iterate matching runs using cursor pagination, starting at the supplied cursor.

        Use list() for explicit offset pagination. Filters and page size are preserved.
        """
        request = request or FetchBenchmarksRequest()
        if request.offset:
            raise ValkyrieInputError("Run iteration uses cursors; use list() for offset pagination")
        cursor = request.cursor or ""
        seen: set[str] = set()
        while True:
            if cursor in seen:
                raise ValkyrieStreamError("Tracker returned a repeated run-list cursor")
            seen.add(cursor)
            page = await self.list(request.model_copy(update={"cursor": cursor}))
            for run in page.benchmarks:
                yield run
            if page.next_cursor is None:
                return
            cursor = page.next_cursor

    async def stream(self, run_id: UUID) -> AsyncIterator[FetchBenchmarkResponse]:
        """Yield the run's state as it changes until the run completes or the server disconnects.

        Raises ValkyrieStreamError if the server sends an `error` event; use events() to see how
        the stream ended.
        """
        async for event in self.events(run_id):
            if event.event == "error":
                raise ValkyrieStreamError(f"Valkyrie run stream returned an error: {event.detail}")
            if event.run is not None:
                yield event.run

    async def events(self, run_id: UUID) -> AsyncIterator[RunStreamEvent]:
        """Yield each update, then the `complete`, `error` or `disconnect` event that ends the stream.

        Events with other names are skipped. If the body ends without one of those, iteration stops
        after the last update.
        """
        async with self._sdk.stream_response(
            "GET",
            "/fetch-benchmark",
            params={"benchmark_id": str(run_id), "connect": "true"},
        ) as response:
            async for event_name, data in server_sent_events(response):
                if (event := _run_stream_event(event_name, data)) is None:
                    continue
                yield event
                if event.event != "update":
                    return

    @overload
    async def results(
        self,
        run_id: UUID,
        *,
        task_ids: Sequence[str] | None = None,
        upload_to_s3: Literal[False] = False,
    ) -> FinalViewResponse: ...

    @overload
    async def results(
        self,
        run_id: UUID,
        *,
        task_ids: Sequence[str] | None = None,
        upload_to_s3: Literal[True],
    ) -> S3UploadResultsResponse: ...

    @overload
    async def results(
        self,
        run_id: UUID,
        *,
        task_ids: Sequence[str] | None = None,
        upload_to_s3: bool,
    ) -> RetrieveResultsResponse: ...

    async def results(
        self,
        run_id: UUID,
        *,
        task_ids: Sequence[str] | None = None,
        upload_to_s3: bool = False,
    ) -> RetrieveResultsResponse:
        """Fetch final results or upload them and return S3 links."""
        params = {"benchmark_id": str(run_id), "s3": upload_to_s3, **_task_ids_param(task_ids)}
        response_model = S3UploadResultsResponse if upload_to_s3 else FinalViewResponse
        return await self._sdk.request_model("GET", "/retrieve-results", response_model, params=params)

    async def preview(
        self,
        run_id: UUID,
        *,
        task_ids: Sequence[str] | None = None,
    ) -> S3UploadResultsResponse:
        """Archive the current S3 results, replace them with a fresh snapshot, and run the optional callback."""
        params = {"benchmark_id": str(run_id), **_task_ids_param(task_ids)}
        return await self._sdk.request_model("GET", "/preview-results", S3UploadResultsResponse, params=params)

    async def metadata(self, run_id: UUID) -> FetchBenchmarkMetadataResponse:
        """Fetch the stored launch metadata for a run."""
        return await self._sdk.request_model(
            "GET",
            f"/fetch-benchmark-metadata/{run_id}",
            FetchBenchmarkMetadataResponse,
        )

    async def snapshot(self, run_id: UUID) -> RunSnapshot:
        """Fetch a run's current state and its launch metadata together.

        `metadata` is None when its request fails, so the run still loads.
        """

        async def metadata() -> FetchBenchmarkMetadataResponse | None:
            try:
                return await self.metadata(run_id)
            except ValkyrieSDKError:
                return None

        run, found = await asyncio.gather(self.fetch(run_id), metadata())
        return RunSnapshot(run=run, metadata=found)

    async def results_exist(self, run_id: UUID) -> ResultsExistResponse:
        """Check whether the canonical result file already exists in S3."""
        return await self._sdk.request_model(
            "GET",
            "/check-results-exist",
            ResultsExistResponse,
            params={"benchmark_id": str(run_id)},
        )

    async def analyze(
        self,
        run_id: UUID,
        *,
        no_cache: bool = False,
        lambda_function: str | None = None,
    ) -> AsyncIterator[AnalyzeEvent]:
        """Yield typed progress events while analyzing a finished run, ending with `done`.

        A cached result arrives as a single `done` event. Raises ValkyrieStreamError when the
        analyzer reports an error.
        """
        payload = AnalyzeBenchmarkRequest(no_cache=no_cache, lambda_function=lambda_function)
        async with self._sdk.stream_response(
            "POST",
            f"/analyze-benchmark/{run_id}",
            json=payload.model_dump(mode="json"),
        ) as response:
            if "text/event-stream" not in response.headers.get("content-type", ""):
                await response.aread()
                cached_payload: Any = response.json()
                if not isinstance(cached_payload, dict):
                    raise ValkyrieStreamError("Invalid Valkyrie analysis response")
                yield AnalyzeEvent(event="done", data=cast(dict[str, Any], cached_payload))
                return

            async for event_name, data in server_sent_events(response):
                event = _analysis_event(event_name, data)
                yield event
                if event.event == "done":
                    return

    async def stream_outputs(
        self,
        run_id: UUID,
        *,
        task_ids: Sequence[str] | None = None,
    ) -> AsyncIterator[bytes]:
        """Yield chunks from the tar archive containing run outputs."""
        async with self._sdk.stream_response(
            "GET",
            f"/fetch-run-outputs/{run_id}",
            params=_task_ids_param(task_ids),
        ) as response:
            async for chunk in response.aiter_bytes():
                yield chunk

    async def download_outputs(
        self,
        run_id: UUID,
        output_dir: str | Path,
        *,
        task_ids: Sequence[str] | None = None,
        max_archive_bytes: int = 1024**3,
        max_expanded_bytes: int = 5 * 1024**3,
        max_entries: int = 100_000,
    ) -> Path:
        """Download run outputs into a new directory and unpack nested task tarballs.

        Existing directories are refused. Extraction accepts only regular files and directories.
        Positive limits bound the downloaded archive, expanded bytes, and total member count.
        """
        if min(max_archive_bytes, max_expanded_bytes, max_entries) <= 0:
            raise ValkyrieInputError("Output archive limits must be positive")
        output_dir = Path(output_dir)
        if await asyncio.to_thread(lambda: output_dir.exists() or output_dir.is_symlink()):
            raise FileExistsError(f"Output directory already exists: {output_dir}")
        with tempfile.TemporaryFile() as stream:
            size = 0
            async for chunk in self.stream_outputs(run_id, task_ids=task_ids):
                size += len(chunk)
                if size > max_archive_bytes:
                    raise ValueError("Run outputs exceed max_archive_bytes")
                await asyncio.to_thread(stream.write, chunk)
            await asyncio.to_thread(stream.seek, 0)
            await asyncio.to_thread(output_dir.parent.mkdir, parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=output_dir.parent) as temporary:
                staging = Path(temporary) / "outputs"
                await finish_before_cancelling(
                    asyncio.to_thread(
                        extract_output_archive,
                        stream,
                        staging,
                        max_expanded_bytes=max_expanded_bytes,
                        max_entries=max_entries,
                    )
                )

                def publish() -> Path:
                    if output_dir.exists() or output_dir.is_symlink():
                        raise FileExistsError(f"Output directory already exists: {output_dir}")
                    return staging.rename(output_dir)

                return await finish_before_cancelling(asyncio.to_thread(publish))

    async def update_concurrency(self, run_id: UUID, *, concurrency: int) -> UpdateBenchmarkConcurrencyResponse:
        """Change an active run's concurrency limit. Existing tasks continue running."""
        request = UpdateBenchmarkConcurrencyRequest(concurrency=concurrency)
        return await self._sdk.request_model(
            "PATCH",
            f"/benchmarks/{run_id}/concurrency",
            UpdateBenchmarkConcurrencyResponse,
            json=request.model_dump(mode="json"),
        )

    async def retag(self, run_id: UUID, project: str) -> ProjectResponse:
        """Put a run in the project whose handle is ``project``, in any run state. Earlier project links are kept."""
        return await self._sdk.request_model(
            "POST", f"/benchmarks/{run_id}/project", ProjectResponse, json={"project": project}
        )

    async def shed(self, run_id: UUID, *, concurrency: int, dry_run: bool = False) -> ShedBenchmarkResponse:
        """Lower an active run's concurrency and force stop the newest tasks above the new limit."""
        request = ShedBenchmarkRequest(concurrency=concurrency, dry_run=dry_run)
        return await self._sdk.request_model(
            "POST",
            f"/benchmarks/{run_id}/shed",
            ShedBenchmarkResponse,
            json=request.model_dump(mode="json"),
        )

    async def rescore(self, run_id: UUID) -> RescoreBenchmarkResponse:
        """Run a finished dataset run's metric script again and replace its stored score."""
        return await self._sdk.request_model("POST", f"/rescore-benchmark/{run_id}", RescoreBenchmarkResponse)

    async def stop(
        self,
        run_id: UUID,
        *,
        force: bool = False,
        task_ids: Sequence[str] | None = None,
    ) -> StopBenchmarkResponse:
        """Stop a run or selected tasks."""
        return await self._sdk.request_model(
            "POST",
            f"/stop-benchmark/{run_id}",
            StopBenchmarkResponse,
            params={"force": force},
            json={"task_ids": list(task_ids)} if task_ids is not None else None,
        )

    async def resume(
        self,
        run_id: UUID,
        *,
        concurrency: int | None = None,
        task_ids: Sequence[str] | None = None,
        secrets: Mapping[str, str] | None = None,
        service_headers: Mapping[str, str] | None = None,
        from_scratch: bool = False,
        update_agent: bool = False,
        agent_release: AgentReleaseSelection | None = None,
        benchmark_url: str | None = None,
        lambda_function: str | None = None,
    ) -> RetryOrResumeBenchmarkResponse:
        """Resume unfinished work for a run; `lambda_function` replaces its post-run Lambda."""
        return await self._retry_or_resume(
            run_id,
            retry=False,
            concurrency=concurrency,
            task_ids=task_ids,
            secrets=secrets,
            service_headers=service_headers,
            from_scratch=from_scratch,
            update_agent=update_agent,
            agent_release=agent_release,
            benchmark_url=benchmark_url,
            lambda_function=lambda_function,
        )

    async def retry(
        self,
        run_id: UUID,
        *,
        concurrency: int | None = None,
        task_ids: Sequence[str] | None = None,
        secrets: Mapping[str, str] | None = None,
        service_headers: Mapping[str, str] | None = None,
        from_scratch: bool = False,
        force: bool = False,
        update_agent: bool = False,
        agent_release: AgentReleaseSelection | None = None,
        benchmark_url: str | None = None,
        lambda_function: str | None = None,
    ) -> RetryOrResumeBenchmarkResponse:
        """Retry failed or selected work for a run. Set `force=True` with `task_ids` to retry finished tasks mid-run."""
        return await self._retry_or_resume(
            run_id,
            retry=True,
            concurrency=concurrency,
            task_ids=task_ids,
            secrets=secrets,
            service_headers=service_headers,
            from_scratch=from_scratch,
            force=force,
            update_agent=update_agent,
            agent_release=agent_release,
            benchmark_url=benchmark_url,
            lambda_function=lambda_function,
        )

    async def regrade(
        self,
        run_id: UUID,
        *,
        dataset: str,
        dataset_version: str | None = None,
        concurrency: int | None = None,
        service_headers: Mapping[str, str] | None = None,
    ) -> RegradeBenchmarkResponse:
        """Regrade a finished run's saved task states into a new run on `dataset`; the source run stays unchanged."""
        body = RegradeBenchmarkRequest(
            dataset=dataset,
            dataset_version=dataset_version,
            concurrency=concurrency,
            service_headers=dict(service_headers or {}),
        )
        return await self._sdk.request_model(
            "POST",
            f"/regrade-benchmark/{run_id}",
            RegradeBenchmarkResponse,
            json=body.model_dump(mode="json"),
        )

    async def _retry_or_resume(
        self,
        run_id: UUID,
        *,
        retry: bool,
        concurrency: int | None,
        task_ids: Sequence[str] | None,
        secrets: Mapping[str, str] | None,
        service_headers: Mapping[str, str] | None,
        from_scratch: bool,
        force: bool = False,
        update_agent: bool,
        agent_release: AgentReleaseSelection | None,
        benchmark_url: str | None,
        lambda_function: str | None,
    ) -> RetryOrResumeBenchmarkResponse:
        if concurrency is not None and concurrency < 1:
            raise ValkyrieRunError("concurrency must be greater than 0")
        if force and not task_ids:
            raise ValkyrieRunError("force requires task_ids")

        params: dict[str, Any] = {
            "retry": retry,
            "update_agent": update_agent,
            "retry_mode": RetryMode.FROM_SCRATCH.value if from_scratch else RetryMode.AUTO.value,
        }
        if force:
            params["force"] = True
        if concurrency is not None:
            params["concurrency"] = concurrency

        body: dict[str, Any] = {
            "task_ids": list(task_ids or []),
            "service_headers": dict(service_headers or {}),
            "secrets": dict(secrets or {}),
        }
        if agent_release is not None:
            body["agent_release"] = agent_release.model_dump(mode="json")
        optional = {"benchmark_url": benchmark_url, "lambda_function": lambda_function}
        body |= {key: value for key, value in optional.items() if value is not None}

        return await self._sdk.request_model(
            "POST",
            f"/retry-or-resume-benchmark/{run_id}",
            RetryOrResumeBenchmarkResponse,
            params=params,
            json=body,
        )


class _StartConcurrencyFields(TypedDict, total=False):
    concurrency: int


def start_concurrency_fields(concurrency: int | None) -> _StartConcurrencyFields:
    return {} if concurrency is None else {"concurrency": concurrency}


def check_start_options(
    concurrency: int | None, priority: int | None, task_ids: Sequence[str] | None, slice_str: str | None
) -> None:
    if concurrency is not None and concurrency < 1:
        raise ValkyrieRunError("concurrency must be greater than 0")
    if priority is not None and (type(priority) is not int or priority not in range(5)):
        raise ValkyrieRunError("priority must be an integer from 0 to 4")
    if task_ids and slice_str:
        raise ValkyrieRunError("task_ids and slice_str are mutually exclusive")


def normalize_contract(
    agent: str | AgentContractRequest,
    *,
    model: str | None,
    agent_kwargs: Mapping[str, str] | None,
    secrets: Mapping[str, str] | None,
) -> AgentContractRequest:
    if isinstance(agent, str):
        if not agent.strip():
            raise ValkyrieRunError("agent must not be blank")
        contract = AgentContractRequest(name=agent)
    else:
        contract = agent

    updates: dict[str, Any] = {
        "kwargs": {**contract.kwargs, **dict(agent_kwargs or {})},
        "secrets": {**contract.secrets, **dict(secrets or {})},
    }
    if model is not None:
        updates["model"] = model
    return contract.model_copy(update=updates)


def start_exclude(payload: StartBenchmarkRequest) -> set[str]:
    exclude = {"environment"}
    if "concurrency" not in payload.model_fields_set:
        exclude.add("concurrency")
    return exclude


async def post_start(sdk: ValkyrieClient, payload: StartBenchmarkRequest) -> StartBenchmarkResponse:
    return await sdk.request_model(
        "POST",
        "/start-benchmark",
        StartBenchmarkResponse,
        json=payload.model_dump(mode="json", exclude=start_exclude(payload), exclude_none=True),
    )


def _task_ids_param(task_ids: Sequence[str] | None) -> dict[str, Any]:
    return {"task_ids": list(task_ids)} if task_ids else {}


def _run_stream_event(event_name: str, data: str) -> RunStreamEvent | None:
    if event_name == "error":
        return RunStreamEvent(event="error", detail=str(error_detail(data, "error")))
    if event_name in {"complete", "disconnect"}:
        return RunStreamEvent.model_validate({"event": event_name})
    if event_name not in {"", "message", "update"} or not data:
        return None
    try:
        return RunStreamEvent(event="update", run=FetchBenchmarkResponse.model_validate_json(data))
    except (ValueError, TypeError) as exc:
        raise ValkyrieStreamError(f"Invalid Valkyrie run stream event: {data}") from exc


def _analysis_event(event_name: str, data: str) -> AnalyzeEvent:
    try:
        payload: Any = json.loads(data) if data else {}
    except json.JSONDecodeError as exc:
        raise ValkyrieStreamError(f"Invalid Valkyrie analysis event: {data}") from exc
    if not isinstance(payload, dict):
        raise ValkyrieStreamError(f"Invalid Valkyrie analysis event: {data}")
    if event_name == "error":
        raise ValkyrieStreamError(f"Valkyrie analysis failed: {payload.get('message', payload)}")
    return AnalyzeEvent(event=event_name or "message", data=cast(dict[str, Any], payload))
