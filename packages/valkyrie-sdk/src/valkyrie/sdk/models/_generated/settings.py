from __future__ import annotations
from typing import Annotated
from pydantic import Field
from valkyrie.sdk.models._base import ResponseModel


class ProvidersResponse(ResponseModel):
    """The organization's sandbox provider secret names and optional regions, without credentials."""

    providers: dict[str, str]
    regions: Annotated[
        dict[str, str | None],
        Field(
            description="Configured regions when requested. Null means automatic placement. Missing entries mean the region is unavailable."
        ),
    ] = {}


class SavedBenchmarkService(ResponseModel):
    """A benchmark service URL saved for your runs, and the secret Tracker sends to it as a header."""

    url: str
    auth_header_name: str | None
    auth_secret_name: str | None


class RunSettingsResponse(ResponseModel):
    """Your default sandbox provider and saved benchmark services; empty for access keys without a user."""

    default_provider: str | None
    benchmark_services: dict[str, SavedBenchmarkService]
