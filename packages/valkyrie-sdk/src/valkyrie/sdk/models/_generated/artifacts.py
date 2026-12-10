from __future__ import annotations
from valkyrie.sdk.models._base import ResponseModel
from datetime import datetime
from typing import Annotated
from pydantic import Field


class RunArtifactDownloadResponse(ResponseModel):
    """A temporary URL for a single run artifact."""

    path: str
    download_url: str
    expires_in: int
    size: int


class RunArtifactEntry(ResponseModel):
    """An object stored beneath one run's artifact directory."""

    path: str
    size: int
    last_modified: datetime | None = None
    etag: Annotated[str | None, Field(description="The storage version tag of the object.")] = None
    content: Annotated[
        str | None,
        Field(description="The whole file as UTF-8 text when `inline` was requested and the file is small text."),
    ] = None


class RunArtifactsResponse(ResponseModel):
    """One page of run artifacts."""

    artifacts: list[RunArtifactEntry]
    next_cursor: str | None = None
