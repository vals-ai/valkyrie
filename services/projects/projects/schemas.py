from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, NamedTuple
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, PlainSerializer

from projects.models import LimitRequestStatus


def _utc(value: datetime) -> str:
    return (value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)).isoformat()


UTCDateTime = Annotated[datetime, PlainSerializer(_utc, return_type=str)]


LimitedProject = NamedTuple(
    "LimitedProject", [("id", UUID), ("org_id", UUID), ("since", datetime), ("limit", Decimal | None)]
)


class ProjectCopy(BaseModel):
    id: UUID
    handle: str
    name: str
    spend_type: str = Field(min_length=1)
    subcategory: str | None = None
    customer: str | None = None
    extra_tags: dict[str, str] = Field(default_factory=dict)
    gateway_request_id: UUID | None = None
    gateway_key_id: UUID | None = None
    created_at: datetime
    created_by_email: str | None = None
    archived_at: datetime | None = None


class ProjectRecord(ProjectCopy):
    model_config = ConfigDict(from_attributes=True)

    created_at: UTCDateTime
    archived_at: UTCDateTime | None = None


class ProjectChanges(BaseModel):
    name: str
    spend_type: str = Field(min_length=1)
    subcategory: str | None = None
    customer: str | None = None
    extra_tags: dict[str, str] = Field(default_factory=dict)


class Archive(BaseModel):
    archived_at: datetime


class GatewayKey(BaseModel):
    gateway_key_id: UUID


class GatewayRequest(BaseModel):
    gateway_request_id: UUID


class ProjectResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    handle: str
    name: str
    spend_type: str
    subcategory: str | None = None
    customer: str | None = None
    extra_tags: dict[str, str] = Field(default_factory=dict)
    created_at: UTCDateTime
    created_by_email: str | None = None
    archived_at: UTCDateTime | None = None


class ProjectsResponse(BaseModel):
    projects: list[ProjectResponse]


class CatalogProject(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    org_id: UUID
    handle: str
    name: str
    spend_type: str
    created_at: UTCDateTime
    archived_at: UTCDateTime | None
    deleted_at: UTCDateTime | None


class ProjectCatalog(BaseModel):
    projects: list[CatalogProject]


class LimitInput(BaseModel):
    limit_dollars: Decimal = Field(gt=0)
    reason: str | None = None


class LimitRecord(BaseModel):
    limit_dollars: Decimal | None
    reason: str | None
    applied: bool
    updated_at: UTCDateTime | None


class OrgLimit(BaseModel):
    handle: str
    limit_dollars: Decimal
    reason: str | None
    applied: bool
    since: UTCDateTime


class OrgLimits(BaseModel):
    limits: list[OrgLimit]


class LimitRequestInput(BaseModel):
    limit_dollars: Decimal = Field(gt=0)
    reason: str = Field(min_length=1)
    requested_by_email: str | None = None


class LimitDecision(BaseModel):
    decided_by_email: str | None = None


class LimitRequestRecord(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    project_id: UUID
    limit_dollars: Decimal
    reason: str
    status: LimitRequestStatus
    requested_by_email: str | None
    decided_by_email: str | None
    created_at: UTCDateTime
    decided_at: UTCDateTime | None


class GatewayKeySecret(BaseModel):
    gateway_key_id: UUID
    secret: str


class QueuedLimitRequest(LimitRequestRecord):
    org_id: UUID


class RawKey(BaseModel):
    provider: str = Field(min_length=1)
    account: str = Field(min_length=1)
    key_id: str = Field(min_length=1)


class RawKeyLinkInput(RawKey):
    project_handle: str = Field(min_length=1)


class RawKeyLinkRecord(RawKey):
    project_id: UUID
    handle: str


class ModelsResponse(BaseModel):
    models: list[str]
    labels: dict[str, str] = Field(default_factory=dict)
