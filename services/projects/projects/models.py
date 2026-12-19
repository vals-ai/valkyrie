from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from sqlalchemy import JSON, BigInteger, DateTime, ForeignKey, Index, Numeric, String, false, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class SpendType(StrEnum):
    DEVELOPMENT = "development"
    INTERNAL = "internal"
    CUSTOMER = "customer"


class Base(DeclarativeBase):
    pass


class Project(Base):
    __tablename__ = "project"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    org_id: Mapped[UUID]
    handle: Mapped[str]
    name: Mapped[str]
    spend_type: Mapped[str] = mapped_column(String)
    subcategory: Mapped[str | None]
    customer: Mapped[str | None]
    extra_tags: Mapped[dict[str, str]] = mapped_column(JSON)
    gateway_request_id: Mapped[UUID | None]
    gateway_key_id: Mapped[UUID | None]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_by_email: Mapped[str | None]
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class LimitRequestStatus(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    DENIED = "denied"


class ProjectLimit(Base):
    __tablename__ = "project_limit"

    project_id: Mapped[UUID] = mapped_column(primary_key=True)
    limit_dollars: Mapped[Decimal] = mapped_column(Numeric())
    gateway_confirmed_limit: Mapped[Decimal | None] = mapped_column(Numeric())
    gateway_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    version: Mapped[int]
    reason: Mapped[str | None] = mapped_column(String)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ManagedKeyLimit(Base):
    __tablename__ = "managed_key_limit"

    key_id: Mapped[UUID] = mapped_column(primary_key=True)
    project_id: Mapped[UUID] = mapped_column(index=True)
    limit_dollars: Mapped[Decimal | None] = mapped_column(Numeric())
    period: Mapped[str]
    revision: Mapped[int] = mapped_column(server_default="1")


class ProjectLimitRequest(Base):
    __tablename__ = "project_limit_request"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    project_id: Mapped[UUID]
    limit_dollars: Mapped[Decimal] = mapped_column(Numeric())
    reason: Mapped[str]
    status: Mapped[LimitRequestStatus] = mapped_column(String)
    requested_by_email: Mapped[str | None]
    decided_by_email: Mapped[str | None]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class RawKeyLink(Base):
    __tablename__ = "raw_key_link"

    org_id: Mapped[UUID] = mapped_column(primary_key=True)
    provider: Mapped[str] = mapped_column(primary_key=True)
    account: Mapped[str] = mapped_column(primary_key=True)
    key_id: Mapped[str] = mapped_column(primary_key=True)
    project_id: Mapped[UUID]


class ProjectKeyStatus(StrEnum):
    PENDING_COLLECTION = "pending_collection"
    ACTIVE = "active"
    REVOKED = "revoked"


class ProjectKeyKind(StrEnum):
    PROJECT = "project"
    PERSONAL = "personal"
    SERVICE = "service"


class GatewayKeyOperation(StrEnum):
    ACTIVATE = "activate"
    ARCHIVE = "archive"
    REVOKE = "revoke"


class ProjectKey(Base):
    __tablename__ = "project_key"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    project_id: Mapped[UUID] = mapped_column(index=True)
    verifier_hash: Mapped[str | None] = mapped_column(String, unique=True)
    status: Mapped[ProjectKeyStatus] = mapped_column(String)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    gateway_sync_pending: Mapped[bool] = mapped_column(server_default=false())
    kind: Mapped[ProjectKeyKind] = mapped_column(String, server_default=ProjectKeyKind.PROJECT.value)
    owner_subject: Mapped[str | None] = mapped_column(index=True)
    root_service_id: Mapped[UUID | None]
    owner_issuer: Mapped[str | None]
    owner_verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revision: Mapped[int] = mapped_column(server_default="1")
    display_name: Mapped[str | None]
    description: Mapped[str | None]
    gateway_changed_at_us: Mapped[int | None] = mapped_column(BigInteger)
    gateway_operation: Mapped[GatewayKeyOperation | None] = mapped_column(String)
    gateway_previous_binding: Mapped[str | None]
    suspended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    service_id: Mapped[UUID | None] = mapped_column(ForeignKey("service.id"))
    issued_in_projects: Mapped[bool | None]


class PersonalKeyOwnerLock(Base):
    __tablename__ = "personal_key_owner_lock"

    subject: Mapped[str] = mapped_column(primary_key=True)


class ProjectKeyRequest(Base):
    __tablename__ = "project_key_request"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    project_id: Mapped[UUID]
    limit_dollars: Mapped[Decimal] = mapped_column(Numeric())
    reason: Mapped[str]
    status: Mapped[LimitRequestStatus] = mapped_column(String)
    requested_by_email: Mapped[str | None]
    decided_by_email: Mapped[str | None]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Service(Base):
    __tablename__ = "service"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str]
    created_by_subject: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


LIVE = Project.deleted_at.is_(None)
LIVE_PERSONAL_KEY = (ProjectKey.kind == ProjectKeyKind.PERSONAL) & ProjectKey.status.in_(
    [ProjectKeyStatus.PENDING_COLLECTION, ProjectKeyStatus.ACTIVE]
)
OPEN_KEY_REQUEST = ProjectKeyRequest.status == LimitRequestStatus.PENDING


_ = Index(
    "one_open_key_request_per_project",
    ProjectKeyRequest.project_id,
    unique=True,
    postgresql_where=OPEN_KEY_REQUEST,
    sqlite_where=OPEN_KEY_REQUEST,
)
_ = Index(
    "unique_project_handle_per_org",
    Project.org_id,
    Project.handle,
    unique=True,
    postgresql_where=LIVE,
    sqlite_where=LIVE,
)
_ = Index(
    "uq_project_org_name",
    Project.org_id,
    func.lower(func.trim(Project.name)),
    unique=True,
    postgresql_where=LIVE,
    sqlite_where=LIVE,
)
_ = Index("ix_project_org_id", Project.org_id, Project.id)
_ = Index("ix_limit_request_project_created", ProjectLimitRequest.project_id, ProjectLimitRequest.created_at)
_ = Index("ix_limit_request_project_status", ProjectLimitRequest.project_id, ProjectLimitRequest.status)
