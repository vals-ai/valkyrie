from __future__ import annotations
from typing import Annotated
from pydantic import BaseModel, ConfigDict, Field
from decimal import Decimal
from uuid import UUID
from valkyrie.sdk.models._base import ResponseModel, UTCDateTime


class ProjectCreateRequest(BaseModel):
    """
    A new project: its immutable handle, name, spend type and subcategory, and optional customer and extra tags.

    ``handle`` is the string runs are started with (lowercase letters, digits and hyphens, e.g. ``my-project``) and
    ``name`` is the label people read (``My Project``). Default subcategories for built-in spend types live in
    ``SPEND_SUBCATEGORIES``; organizations with fixed spend rules validate against them.
    """

    model_config = ConfigDict(
        extra="forbid",
    )
    handle: str
    name: Annotated[str, Field(min_length=1)]
    spend_type: Annotated[str, Field(min_length=1)]
    subcategory: Annotated[str, Field(min_length=1)]
    customer: str | None = None
    extra_tags: dict[str, str] = {}


class NewProjectRequest(ProjectCreateRequest):
    """A project to create with its main key's budget and reason."""

    model_config = ConfigDict(
        extra="forbid",
    )
    budget: Annotated[Decimal | None, Field(gt=0)] = None
    budget_reason: Annotated[str | None, Field(min_length=1)] = None


class ProjectResponse(ResponseModel):
    """One saved project."""

    id: UUID
    handle: str
    name: str
    spend_type: str
    subcategory: str | None = None
    customer: str | None = None
    extra_tags: dict[str, str] = {}
    created_at: UTCDateTime
    created_by_email: str | None = None
    archived_at: UTCDateTime | None = None


class ProjectsResponse(ResponseModel):
    """The organization's projects, by handle."""

    projects: list[ProjectResponse]


class ProjectBudget(ResponseModel):
    """A project's limit and its all-time spend in total and per cost type."""

    limit_dollars: float | None
    limit_reason: str | None
    limit_applied: bool
    total_usd: float
    by_type_usd: dict[str, float]
    model_spend_available: bool
    model_grading_usd: float | None = None
    model_through: UTCDateTime | None


class GatewaySessionRequest(BaseModel):
    """Models requested for an interactive pass-through Model Gateway session."""

    model_config = ConfigDict(
        extra="forbid",
    )
    models: Annotated[list[str], Field(min_length=1)]


class GatewaySessionResponse(ResponseModel):
    """A 12-hour pass-through Model Gateway session token backed by a project's key."""

    gateway_url: str
    token: Annotated[str, Field(repr=False)]
    lease_id: str
    expires_at: float
    provider_models: dict[str, str] = {}
