from __future__ import annotations

import json
import re
from uuid import UUID

from benchmark_service.sandbox.types import SandboxNotFoundError
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sqlmodel import Session

from tracker.api.dependencies import (
    RunBenchmarkDependency,
    RunRuntimeDependency,
    TrackedBenchmarkId,
    load_task_for_benchmark_or_404,
)
from tracker.api.download import resolve_download_url
from tracker.api.storage_errors import storage_errors
from tracker.auth.identity import get_current_org
from tracker.runtime.logs import task_log_stream_name
from tracker.aws.s3 import S3_BENCHMARKS_PREFIX
from tracker.aws.services import CloudRuntimeServices
from tracker.database.models import (
    Benchmark,
    Org,
    Task,
)
from tracker.domain import TaskStatus, budget_wait_label
from tracker.database.session import database_call, get_session
from tracker.repositories.benchmark import BenchmarkRepository, BenchmarkRepositoryDependency
from tracker.types import (
    ErrorMessage,
    ActiveNativeOutput,
    NativeOutputFile,
    NativeOutputFilesResponse,
    SingleTaskResponse,
    TaskArtifactsResponse,
    TaskBreakdown as TaskBreakdownResponse,
    TaskTrajectoryResponse,
)
from tracker.runtime.artifacts import (
    AGENT_OUTPUT,
    AGENT_OUTPUT_ZIP,
    EPOCH,
    latest_step_output,
    zip_output_key,
)
from tracker.runtime.native_output import (
    NativeListingTooLarge,
    discover_native_files,
    read_native_file,
    valid_native_path,
)
from tracker.sandbox import runtime_sandbox

router = APIRouter(prefix="/benchmarks")

MAX_TRAJECTORY_BYTES = 25 * 1024 * 1024
_TRAJECTORY_PATH = re.compile(r"(?:steps/[^/]+/)?atif/(?:converted/(?:[^/]+/)?)?trajectory\.json")


def _load_task_or_404(
    benchmark_id: UUID, task_id: str, org: Org, repository: BenchmarkRepository
) -> tuple[Benchmark, Task]:
    benchmark = repository.get(org.id, benchmark_id)

    if benchmark is None:
        raise HTTPException(status_code=404, detail="Benchmark not found")

    return benchmark, load_task_for_benchmark_or_404(benchmark, task_id, org, repository)


def _task_prefix(benchmark_id: UUID, task_id: str) -> str:
    return f"{S3_BENCHMARKS_PREFIX}/{benchmark_id}/{task_id}/"


@router.get(
    "/{benchmark_id}/tasks/{task_id}",
    response_model=SingleTaskResponse,
    description="Return a task's status and evaluation result.",
)
def get_single_task(
    repository: BenchmarkRepositoryDependency,
    benchmark_id: TrackedBenchmarkId,
    task_id: str,
    org: Org = Depends(get_current_org),
) -> SingleTaskResponse:
    _, task = _load_task_or_404(benchmark_id, task_id, org, repository)

    eval_row = repository.latest_evaluation(org.id, task.id) if task.status == TaskStatus.FINISHED else None
    error = repository.latest_error(org.id, task.id) if task.status == TaskStatus.ERROR else None
    task_breakdown_row = repository.get_task_breakdown(task.task_breakdown) if task.task_breakdown is not None else None

    return SingleTaskResponse(
        id=task.id,
        task_id=task.task_id,
        status=task.status,
        started_at=task.started_at,
        finished_at=task.finished_at,
        last_log_at=task.last_log_at,
        error_message=error[0] if error else None,
        failure_category=error[1] if error else None,
        admission_wait_reason=budget_wait_label(task.status, task.admission_wait_reason),
        evaluation_result=eval_row.result if eval_row else None,
        agent_caused_exit_reason=(
            eval_row.agent_caused_exit_reason.value if eval_row and eval_row.agent_caused_exit_reason else None
        ),
        task_breakdown=(
            TaskBreakdownResponse.model_validate(task_breakdown_row) if task_breakdown_row is not None else None
        ),
    )


@router.get(
    "/{benchmark_id}/tasks/{task_id}/artifacts",
    response_model=TaskArtifactsResponse,
    description="Return log and agent output locations for the task detail page.",
)
async def get_task_artifacts(
    repository: BenchmarkRepositoryDependency,
    benchmark_id: TrackedBenchmarkId,
    task_id: str,
    benchmark: RunBenchmarkDependency,
    runtime: RunRuntimeDependency,
    request: Request,
    org: Org = Depends(get_current_org),
) -> TaskArtifactsResponse:
    task = load_task_for_benchmark_or_404(benchmark, task_id, org, repository)
    cloudwatch_url: str | None
    if benchmark.arguments.environment == "local":
        cloudwatch_url = str(
            request.url_for("get_logs", benchmark_id=benchmark_id).include_query_params(task_id=task_id)
        )
    elif isinstance(runtime, CloudRuntimeServices) and not (
        runtime.aws_runtime.resources.log_group and runtime.aws_runtime.resources.region
    ):
        cloudwatch_url = None
    elif any(character in task.task_id for character in ":*%"):
        cloudwatch_url = runtime.log_locations.benchmark_location(str(benchmark_id))
    else:
        cloudwatch_url = runtime.log_locations.task_location(
            str(benchmark_id), task_log_stream_name(task.task_id, task.started_at)
        )

    prefix = _task_prefix(benchmark_id, task_id)
    tarball_path = await _latest_output(runtime, benchmark_id, task_id, prefix, AGENT_OUTPUT)
    zip_path: str | None
    if tarball_path is None:
        zip_path = await _latest_output(runtime, benchmark_id, task_id, prefix, AGENT_OUTPUT_ZIP)
    else:
        zip_path = zip_output_key(f"/{tarball_path}").removeprefix("/")
        if not await runtime.objects.exists(f"{prefix}{zip_path}"):
            zip_path = None
    agent_output_url, ttl_seconds = await _download_link(runtime, benchmark_id, task_id, prefix, request, tarball_path)
    agent_output_zip_url, zip_ttl_seconds = await _download_link(
        runtime, benchmark_id, task_id, prefix, request, zip_path
    )

    return TaskArtifactsResponse(
        cloudwatch_url=cloudwatch_url,
        agent_output_url=agent_output_url,
        agent_output_expires_in=ttl_seconds,
        agent_output_zip_url=agent_output_zip_url,
        agent_output_zip_expires_in=zip_ttl_seconds,
    )


async def _latest_output(
    runtime: RunRuntimeDependency, benchmark_id: TrackedBenchmarkId, task_id: str, prefix: str, archive_name: str
) -> str | None:
    if await runtime.objects.exists(f"{prefix}{archive_name}"):
        return archive_name
    return await latest_step_output(runtime.objects, str(benchmark_id), task_id, archive_name)


async def _download_link(
    runtime: RunRuntimeDependency,
    benchmark_id: TrackedBenchmarkId,
    task_id: str,
    prefix: str,
    request: Request,
    output_path: str | None,
) -> tuple[str | None, int | None]:
    if output_path is None:
        return None, None
    return await resolve_download_url(
        runtime.objects,
        f"{prefix}{output_path}",
        request=request,
        route_name="get_run_artifact_url",
        route_params={"benchmark_id": benchmark_id},
        query_params={"path": f"{task_id}/{output_path}"},
        expires_in=30,
    )


def _active_native_output(task: Task) -> ActiveNativeOutput | None:
    descriptor = task.active_native_output
    if (
        descriptor is None
        or task.status not in (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)
        or not descriptor.matches_attempt(task.started_at)
    ):
        return None
    return descriptor


def _recheck_native_generation(session: Session, task: Task, generation: str) -> None:
    try:
        current_task = BenchmarkRepository(session).get_task(task.org_id, task.benchmark, task.task_id, refresh=True)
        current = _active_native_output(current_task) if current_task is not None else None
        if current is None or current.generation != generation:
            raise HTTPException(status_code=409, detail="Native output generation changed")
    finally:
        session.rollback()


@router.get(
    "/{benchmark_id}/tasks/{task_id}/native-output/files",
    response_model=NativeOutputFilesResponse,
    responses={
        204: {"description": "No active native output target"},
        404: {"description": "Task not found"},
        409: {"description": "Native output generation changed"},
        413: {"model": ErrorMessage, "description": "The native file listing is too large to return."},
    },
    description="List current native files directly from the exact execution sandbox.",
)
async def get_native_output_files(
    repository: BenchmarkRepositoryDependency,
    benchmark_id: TrackedBenchmarkId,
    task_id: str,
    benchmark: RunBenchmarkDependency,
    runtime: RunRuntimeDependency,
    response: Response,
    org: Org = Depends(get_current_org),
    session: Session = Depends(get_session),
) -> NativeOutputFilesResponse | Response:
    task = await database_call(lambda: load_task_for_benchmark_or_404(benchmark, task_id, org, repository))
    descriptor = _active_native_output(task)
    if descriptor is None:
        return Response(status_code=204, headers={"Cache-Control": "no-store"})
    await database_call(session.rollback)

    config = await runtime.get_sandbox_provider_config()
    try:
        async with config.create_provider() as provider:
            sandbox = runtime_sandbox(await provider.get_sandbox(descriptor.sandbox_id), descriptor.runtime_source)
            files = await discover_native_files(sandbox, descriptor.output_path)
    except NativeListingTooLarge:
        raise HTTPException(status_code=413, detail="Native file listing is too large to return") from None
    except SandboxNotFoundError:
        return Response(status_code=204, headers={"Cache-Control": "no-store"})
    await database_call(lambda: _recheck_native_generation(session, task, descriptor.generation))
    if files is None:
        return Response(status_code=204, headers={"Cache-Control": "no-store"})

    response.headers["Cache-Control"] = "no-store"
    return NativeOutputFilesResponse(
        generation=descriptor.generation,
        files=[NativeOutputFile(path=path, size_bytes=file.size_bytes) for path, file in sorted(files.items())],
    )


@router.get(
    "/{benchmark_id}/tasks/{task_id}/native-output/file",
    response_class=Response,
    responses={
        200: {
            "content": {"application/octet-stream": {"schema": {"type": "string", "format": "binary"}}},
            "headers": {"X-Native-Output-Generation": {"schema": {"type": "string"}}},
        },
        204: {"description": "No active native output target"},
        400: {"description": "Malformed relative path"},
        404: {"description": "Task or native file not found"},
        409: {"description": "Native output generation changed"},
        413: {"model": ErrorMessage, "description": "The native file or listing is too large to return."},
    },
    description="Read one allowed file and discard bytes if its execution generation changes.",
)
async def get_native_output_file(
    repository: BenchmarkRepositoryDependency,
    benchmark_id: TrackedBenchmarkId,
    task_id: str,
    path: str,
    generation: str,
    benchmark: RunBenchmarkDependency,
    runtime: RunRuntimeDependency,
    org: Org = Depends(get_current_org),
    session: Session = Depends(get_session),
) -> Response:
    task = await database_call(lambda: load_task_for_benchmark_or_404(benchmark, task_id, org, repository))
    if not valid_native_path(path):
        raise HTTPException(status_code=400, detail="Expected a nonempty POSIX-relative file path")
    descriptor = _active_native_output(task)
    if descriptor is None:
        return Response(status_code=204, headers={"Cache-Control": "no-store"})
    if descriptor.generation != generation:
        raise HTTPException(status_code=409, detail="Native output generation changed")
    await database_call(session.rollback)

    config = await runtime.get_sandbox_provider_config()
    try:
        async with config.create_provider() as provider:
            sandbox = runtime_sandbox(await provider.get_sandbox(descriptor.sandbox_id), descriptor.runtime_source)
            files = await discover_native_files(sandbox, descriptor.output_path)
            await database_call(lambda: _recheck_native_generation(session, task, generation))
            if files is None:
                return Response(status_code=204, headers={"Cache-Control": "no-store"})
            if path not in files:
                raise HTTPException(status_code=404, detail="Native file not found")
            content = await read_native_file(sandbox, files[path])
    except NativeListingTooLarge:
        raise HTTPException(status_code=413, detail="Native file listing is too large to return") from None
    except SandboxNotFoundError:
        return Response(status_code=204, headers={"Cache-Control": "no-store"})
    await database_call(lambda: _recheck_native_generation(session, task, generation))

    if content is None:
        raise HTTPException(status_code=413, detail="Native file is too large to return")
    return Response(
        content=content,
        media_type="application/octet-stream",
        headers={"X-Native-Output-Generation": generation, "Cache-Control": "no-store"},
    )


@router.get(
    "/{benchmark_id}/tasks/{task_id}/trajectory",
    response_model=TaskTrajectoryResponse,
    responses={
        204: {"description": "No trajectory is saved for the task."},
        404: {"model": ErrorMessage, "description": "The task is not found."},
        413: {"model": ErrorMessage, "description": "The trajectory is too large to return."},
        502: {"model": ErrorMessage, "description": "The saved trajectory is not a JSON object."},
    },
    description="Return the newest ATIF trajectory saved for a task.",
)
async def get_task_trajectory(
    repository: BenchmarkRepositoryDependency,
    benchmark_id: TrackedBenchmarkId,
    task_id: str,
    benchmark: RunBenchmarkDependency,
    runtime: RunRuntimeDependency,
    org: Org = Depends(get_current_org),
) -> TaskTrajectoryResponse | Response:
    await database_call(lambda: load_task_for_benchmark_or_404(benchmark, task_id, org, repository))
    prefix = _task_prefix(benchmark_id, task_id)
    with storage_errors("Trajectory"):
        saved = [
            stored
            async for stored in runtime.objects.list_objects(prefix)
            if _TRAJECTORY_PATH.fullmatch(stored.key.removeprefix(prefix))
        ]
        if not saved:
            return Response(status_code=204)
        latest = max(saved, key=lambda stored: (stored.last_modified or EPOCH, stored.key))
        if latest.size > MAX_TRAJECTORY_BYTES:
            raise HTTPException(status_code=413, detail="Trajectory is too large to show")
        content = await runtime.objects.get_bytes(latest.key)
    try:
        trajectory = json.loads(content)
    except ValueError as error:
        raise HTTPException(status_code=502, detail="Saved trajectory is not valid JSON") from error
    if not isinstance(trajectory, dict):
        raise HTTPException(status_code=502, detail="Saved trajectory is not a JSON object")
    return TaskTrajectoryResponse(
        path=f"{task_id}/{latest.key.removeprefix(prefix)}",
        size_bytes=latest.size,
        trajectory=trajectory,
    )
