import codecs
import re
from time import monotonic
from typing import Annotated

from datetime import datetime
from pathlib import Path

from fastapi import APIRouter, Header, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, ConfigDict, Field

from tracker.api.dependencies import RunRuntimeDependency, TrackedBenchmarkId
from tracker.api.download import local_file_response, resolve_download_url
from tracker.api.storage_errors import storage_errors
from tracker.observability import elapsed_ms
from tracker.runtime.artifacts import benchmark_prefix, run_attempts_prefix
from tracker.runtime.storage import ObjectStart
from tracker.types import ErrorMessage

router = APIRouter(prefix="/benchmarks")


class RunArtifactEntry(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={"description": "An object stored beneath one run's artifact directory."}
    )
    path: str
    size: int
    last_modified: datetime | None = None
    etag: str | None = Field(default=None, description="The storage version tag of the object.")
    content: str | None = Field(
        default=None, description="The whole file as UTF-8 text when `inline` was requested and the file is small text."
    )


class RunArtifactsResponse(BaseModel):
    model_config = ConfigDict(json_schema_extra={"description": "One page of run artifacts."})
    artifacts: list[RunArtifactEntry]
    next_cursor: str | None = None


class RunArtifactDownloadResponse(BaseModel):
    model_config = ConfigDict(json_schema_extra={"description": "A temporary URL for a single run artifact."})
    path: str
    download_url: str
    expires_in: int
    size: int


class RunArtifactPreview(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={"description": "The start of one run artifact, decoded as UTF-8 text when it is text."}
    )
    path: str
    size: int
    content: str | None
    truncated: bool


MAX_ARTIFACT_PREVIEW_BYTES = 64 * 1024
INLINE_ARTIFACT_BYTES = 16 * 1024
MAX_INLINE_ARTIFACTS = 32
INLINE_TEXT = re.compile(
    r"\.(?:json|jsonl|md|txt|log|ya?ml|toml|py|csv|tsv|sh|xml|html?|js|ts|diff|patch|ini|cfg|out|err)$", re.IGNORECASE
)
REVALIDATE_CACHE = "private, no-cache"

AttemptsQuery = Annotated[bool, Query(description="Read artifacts kept from task attempts replaced by a retry.")]


def _root(benchmark_id: str, attempts: bool) -> str:
    return run_attempts_prefix(benchmark_id) if attempts else benchmark_prefix(benchmark_id)


def _path(value: str, *, allow_empty: bool = False) -> str:
    if not value and allow_empty:
        return value
    if "\\" in value or any(part in {"", ".", ".."} for part in value.split("/")):
        raise HTTPException(status_code=400, detail="Artifact path must be a relative file or directory path")
    return value


@router.get(
    "/{benchmark_id}/artifacts",
    response_model=RunArtifactsResponse,
    description="List an exact artifact path or its descendants within the authorized run. With `inline`, small text "
    "files also return their content.",
)
async def list_run_artifacts(
    benchmark_id: TrackedBenchmarkId,
    run_context: RunRuntimeDependency,
    response: Response,
    prefix: str = "",
    cursor: str | None = None,
    limit: int = Query(default=100, ge=1, le=1000),
    attempts: AttemptsQuery = False,
    inline: bool = Query(
        default=False, description="Return the text of up to 32 text files of at most 16 KiB each in `content`."
    ),
) -> RunArtifactsResponse:
    prefix = _path(prefix.rstrip("/"), allow_empty=True)
    root = _root(str(benchmark_id), attempts)
    started = monotonic()
    with storage_errors("Artifact"):
        objects, next_cursor = await run_context.objects.list_objects_page(root + prefix, cursor=cursor, limit=limit)
    timings = [f"list;dur={elapsed_ms(started):.1f}"]
    entries = [
        RunArtifactEntry(path=path, size=item.size, last_modified=item.last_modified, etag=item.etag)
        for item in objects
        if not item.key.endswith("/")
        and (path := item.key.removeprefix(root))
        and (not prefix or path == prefix or path.startswith(prefix + "/"))
    ]
    if inline:
        started = monotonic()
        small = [
            root + entry.path
            for entry in entries
            if entry.size <= INLINE_ARTIFACT_BYTES and INLINE_TEXT.search(entry.path)
        ][:MAX_INLINE_ARTIFACTS]
        with storage_errors("Artifact"):
            starts = await run_context.objects.get_starts(small, INLINE_ARTIFACT_BYTES)
        entries = [_inline(entry, starts.get(root + entry.path)) for entry in entries]
        timings.append(f"inline;dur={elapsed_ms(started):.1f}")
    response.headers["Server-Timing"] = ", ".join(timings)
    return RunArtifactsResponse(artifacts=entries, next_cursor=next_cursor)


def _inline(entry: RunArtifactEntry, start: ObjectStart | None) -> RunArtifactEntry:
    if start is None or start.size != entry.size or (entry.etag is not None and start.etag != entry.etag):
        return entry
    return entry.model_copy(update={"content": _preview_text(start.content, False)})


@router.get(
    "/{benchmark_id}/artifacts/download-url",
    response_model=RunArtifactDownloadResponse,
    description="Return a temporary download URL for an exact artifact in the authorized run.",
)
async def get_run_artifact_url(
    benchmark_id: TrackedBenchmarkId,
    run_context: RunRuntimeDependency,
    request: Request,
    path: str = Query(min_length=1),
    download: bool = False,
    attempts: AttemptsQuery = False,
) -> RunArtifactDownloadResponse | FileResponse:
    path = _path(path)
    key = _root(str(benchmark_id), attempts) + path
    with storage_errors("Artifact"):
        metadata = await run_context.objects.stat(key)
        if download:
            response = local_file_response(run_context.objects, key, filename=Path(path).name)
            if response is not None:
                return response
        url, ttl = await resolve_download_url(
            run_context.objects,
            key,
            request=request,
            route_name="get_run_artifact_url",
            route_params={"benchmark_id": benchmark_id},
            query_params={"path": path, "attempts": "true"} if attempts else {"path": path},
            expires_in=300,
            filename=Path(path).name,
        )
    return RunArtifactDownloadResponse(path=path, download_url=url, expires_in=ttl, size=metadata.size)


def _preview_text(content: bytes, truncated: bool) -> str | None:
    if b"\x00" in content:
        return None
    try:
        return codecs.getincrementaldecoder("utf-8")().decode(content, final=not truncated)
    except UnicodeDecodeError:
        return None


@router.get(
    "/{benchmark_id}/artifacts/preview",
    response_model=RunArtifactPreview,
    responses={
        304: {"model": None, "description": "The artifact still matches the `If-None-Match` ETag."},
        400: {"model": ErrorMessage, "description": "The artifact path is not a relative file path."},
        404: {"model": ErrorMessage, "description": "The artifact is not found."},
    },
    description="Preview up to 64 KiB of an exact artifact in the authorized run. Binary files return no content.",
)
async def preview_run_artifact(
    benchmark_id: TrackedBenchmarkId,
    run_context: RunRuntimeDependency,
    response: Response,
    path: str = Query(min_length=1),
    attempts: AttemptsQuery = False,
    if_none_match: str | None = Header(default=None),
) -> RunArtifactPreview | Response:
    path = _path(path)
    key = _root(str(benchmark_id), attempts) + path
    started = monotonic()
    with storage_errors("Artifact"):
        start = await run_context.objects.get_start(
            key, MAX_ARTIFACT_PREVIEW_BYTES, if_none_match=_strong_etag(if_none_match)
        )
    headers = {
        "Server-Timing": f"storage;dur={elapsed_ms(started):.1f}",
        "Cache-Control": REVALIDATE_CACHE,
        **({"ETag": start.etag} if start.etag else {}),
    }
    if start.not_modified:
        return Response(status_code=304, headers=headers)
    response.headers.update(headers)
    truncated = start.size > MAX_ARTIFACT_PREVIEW_BYTES
    return RunArtifactPreview(
        path=path, size=start.size, content=_preview_text(start.content, truncated), truncated=truncated
    )


def _strong_etag(value: str | None) -> str | None:
    if value is None or "," in value or value.strip() == "*":
        return None
    return value.strip().removeprefix("W/")
