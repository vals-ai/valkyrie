"""Tracker-backed projects that runs are started in."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import TYPE_CHECKING

from valkyrie.sdk.models import (
    GatewaySessionRequest,
    GatewaySessionResponse,
    NewProjectRequest,
    ProjectBudget,
    ProjectCreateRequest,
    ProjectResponse,
    ProjectsResponse,
    SpendType,
)
from valkyrie.sdk.resources._path import encode_path_segment

if TYPE_CHECKING:
    from valkyrie.sdk.client import ValkyrieClient


def _project_path(handle: str) -> str:
    return f"/projects/{encode_path_segment(handle, label='project handle')}"


class ProjectsResource:
    def __init__(self, client: ValkyrieClient) -> None:
        self._sdk = client

    async def create(
        self,
        handle: str,
        *,
        name: str,
        spend_type: SpendType | str,
        subcategory: str,
        customer: str | None = None,
        extra_tags: Mapping[str, str] | None = None,
        budget: Decimal | None = None,
        budget_reason: str | None = None,
    ) -> ProjectResponse:
        """Create a project that runs can be started in; the ``handle`` is unique within the organization."""
        request = NewProjectRequest(
            handle=handle,
            name=name,
            spend_type=spend_type.value if isinstance(spend_type, SpendType) else spend_type,
            subcategory=subcategory,
            customer=customer,
            extra_tags=dict(extra_tags or {}),
            budget=budget,
            budget_reason=budget_reason,
        )
        return await self._sdk.request_model("POST", "/projects", ProjectResponse, json=request.model_dump(mode="json"))

    async def list(self, *, include_archived: bool = False) -> ProjectsResponse:
        """List the organization's projects by handle, leaving out archived ones unless ``include_archived`` is set."""
        params = {"include_archived": True} if include_archived else None
        return await self._sdk.request_model("GET", "/projects", ProjectsResponse, params=params)

    async def get(self, handle: str) -> ProjectResponse:
        """Return one of the organization's projects by handle, archived ones included."""
        return await self._sdk.request_model("GET", _project_path(handle), ProjectResponse)

    async def budget(self, handle: str) -> ProjectBudget:
        """Return the project's budget-period spend and limit for the current Tracker environment.

        `limit_usd` and `remaining_usd` are `None` for uncapped projects. `remaining_usd` never goes
        below zero. `data_through` marks how current the spend is.
        """
        return await self._sdk.request_model("GET", f"{_project_path(handle)}/budget", ProjectBudget)

    async def update(
        self,
        handle: str,
        *,
        name: str,
        spend_type: SpendType | str,
        subcategory: str,
        customer: str | None = None,
        extra_tags: Mapping[str, str] | None = None,
    ) -> ProjectResponse:
        """Replace a project's shared spend metadata without changing its handle."""
        request = ProjectCreateRequest(
            handle=handle,
            name=name,
            spend_type=spend_type.value if isinstance(spend_type, SpendType) else spend_type,
            subcategory=subcategory,
            customer=customer,
            extra_tags=dict(extra_tags or {}),
        )
        return await self._sdk.request_model(
            "PUT",
            _project_path(handle),
            ProjectResponse,
            json=request.model_dump(mode="json"),
        )

    async def delete(self, handle: str) -> ProjectResponse:
        """Delete an unused project; Tracker rejects projects with run history."""
        return await self._sdk.request_model(
            "DELETE",
            _project_path(handle),
            ProjectResponse,
        )

    async def create_gateway_session(self, handle: str, *, models: Sequence[str]) -> GatewaySessionResponse:
        """Mint a 12-hour pass-through Model Gateway session token backed by a project's key."""
        return await self._sdk.request_model(
            "POST",
            f"{_project_path(handle)}/gateway-session",
            GatewaySessionResponse,
            json=GatewaySessionRequest(models=list(models)).model_dump(mode="json"),
        )
