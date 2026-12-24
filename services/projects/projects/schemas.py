from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal, NamedTuple
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, PlainSerializer, StringConstraints, TypeAdapter

from projects.models import LimitRequestStatus, ProjectKeyKind, ProjectKeyStatus


def _utc(value: datetime) -> str:
    return (value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)).isoformat()


UTCDateTime = Annotated[datetime, PlainSerializer(_utc, return_type=str)]


LimitedProject = NamedTuple(
    "LimitedProject", [("id", UUID), ("org_id", UUID), ("since", datetime), ("limit", Decimal | None)]
)


def project_budget_start(created_at: datetime, gateway_started_at: datetime | None) -> datetime:
    start = gateway_started_at if gateway_started_at is not None else created_at
    start = start.replace(tzinfo=start.tzinfo or UTC).astimezone(UTC)
    return start if gateway_started_at is not None else start.replace(hour=0, minute=0, second=0, microsecond=0)


class GatewayLimitPeriod(StrEnum):
    DAILY = "daily"
    WEEKLY = "weekly"
    MONTHLY = "monthly"


class ManagedKeyCap(BaseModel):
    model_config = ConfigDict(extra="forbid")

    limit_dollars: Decimal = Field(ge=0)
    period: GatewayLimitPeriod


class ActiveGatewayKey(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    id: UUID
    project_id: UUID
    verifier_hash: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
    status: Literal["active"]
    created_at: AwareDatetime
    key_limit_period: GatewayLimitPeriod | None
    key_limit_usd: Decimal | None
    owner_kind: Literal["personal", "service"]
    owner_subject: str | None
    service_id: UUID | None
    owner_issuer: str | None = None
    owner_enabled: bool | None = None
    display_name: str | None = None
    description: str | None = None


ActiveGatewayKeys = TypeAdapter(list[ActiveGatewayKey], config=ConfigDict(hide_input_in_errors=True))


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
    id: UUID
    org_id: UUID
    handle: str
    name: str
    spend_type: str
    created_at: UTCDateTime
    archived_at: UTCDateTime | None
    deleted_at: UTCDateTime | None
    limit_dollars: Decimal | None
    budget_started_at: AwareDatetime | None
    spend_usd: Decimal | None = None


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
    spend_usd: Decimal | None = None


class OrgLimits(BaseModel):
    limits: list[OrgLimit]


class LimitRequestInput(BaseModel):
    limit_dollars: Decimal = Field(gt=0)
    reason: str = Field(min_length=1)
    requested_by_email: str | None = None


class LimitDecision(BaseModel):
    decided_by_email: str | None = None


class KeyApproval(LimitDecision):
    initial_limit_dollars: Decimal | None = Field(default=None, gt=0)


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


class KeyRequestRecord(LimitRequestRecord):
    key_id: UUID | None


class QueuedKeyRequest(KeyRequestRecord):
    org_id: UUID
    project_name: str
    project_archived: bool
    has_project_limit: bool


class RawKey(BaseModel):
    provider: str = Field(min_length=1)
    account: str = Field(min_length=1)
    key_id: str = Field(min_length=1)


class RawKeyLinkInput(RawKey):
    project_handle: str = Field(min_length=1)


class RawKeyLinkRecord(RawKey):
    project_id: UUID
    handle: str


class ProjectDirectoryAllowance(BaseModel):
    limit_dollars: Decimal
    spend_dollars: Decimal | None
    remaining_dollars: Decimal | None


class ProjectDirectoryEntry(BaseModel):
    project_id: UUID
    active_key_names: list[str]
    pending_key_names: list[str]
    awaiting_project_approval: bool
    allowance: ProjectDirectoryAllowance | None


class ProjectDirectoryResponse(BaseModel):
    projects: list[ProjectDirectoryEntry]


class ProjectKeyRecord(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    project_id: UUID
    kind: ProjectKeyKind
    owner_subject: str | None
    status: ProjectKeyStatus
    gateway_sync_pending: bool = Field(
        description="A Gateway update is queued. Read the key again to check for acknowledgment."
    )
    revision: int
    display_name: str | None
    description: str | None
    service_id: UUID | None
    created_at: UTCDateTime
    suspended_at: UTCDateTime | None


class ListedProjectKey(ProjectKeyRecord):
    owner_issuer: str | None
    service_name: str | None
    rotation_ready: bool
    revoke_pending: bool


class ProjectKeysRecord(BaseModel):
    project_name: str
    project_archived: bool
    project_approved: bool
    project_ready: bool
    owner_mode: bool
    personal_key_issuer: str | None
    project_limit_dollars: str | None
    key_requests: list[KeyRequestRecord]
    keys: list[ListedProjectKey]


class ProjectKeySecret(BaseModel):
    key: ProjectKeyRecord
    secret: str


class PersonalKeyInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    owner_subject: str = Field(min_length=1)


class NamedKeyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    display_name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    key_limit: ManagedKeyCap | None = None


class PersonalKeyRequest(PersonalKeyInput, NamedKeyRequest):
    owner_issuer: str = Field(min_length=1)


class KeyRevision(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_revision: int = Field(ge=1)


class OwnerInOrg(PersonalKeyInput):
    owner_issuer: str | None = None
    org_id: UUID
    observed_at: AwareDatetime


class OwnerSweep(PersonalKeyInput):
    owner_issuer: str | None = None
    org_id: UUID | None = None
    observed_at: AwareDatetime


class PersonalKeyOwner(BaseModel):
    owner_issuer: str | None = None
    org_id: UUID
    owner_subject: str
    observed_at: UTCDateTime


class OwnerRevision(PersonalKeyInput, KeyRevision):
    owner_issuer: str = Field(min_length=1)


class ServiceKeyRequest(NamedKeyRequest):
    service_id: UUID


class ServiceRecord(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str


class ServiceInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
    created_by_subject: str = Field(min_length=1)


class ModelsResponse(BaseModel):
    models: list[str]
    labels: dict[str, str] = Field(default_factory=dict)
