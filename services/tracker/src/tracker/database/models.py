from decimal import Decimal
from datetime import datetime
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

from pydantic import BaseModel, field_serializer
from sqlalchemy import (
    BigInteger,
    Boolean,
    Computed,
    Connection,
    DateTime,
    Dialect,
    Enum as SAEnum,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    LargeBinary,
    Numeric,
    String,
    event,
    text,
)
from sqlalchemy.orm import Mapped, Mapper, deferred
from sqlmodel import (
    JSON,
    CheckConstraint,
    Column,
    Field,
    Relationship,
    Session,
    SQLModel,
    TypeDecorator,
    UniqueConstraint,
    func,
)

from tracker.database.utils import has_field_changed
from tracker.domain import (
    AgentCausedExitReason,
    BenchmarkStatus,
    DatasetUploadStatus,
    DocentReadingStatus,
    ExecutorDispatchKind,
    ExecutorReleaseStatus,
    FailureCategory,
    FailurePhase,
    RetryMode as RetryMode,
    SpendType as SpendType,
    TaskStatus,
)
from executor_protocol import ExecutorDispatchStatus as ExecutorDispatchStatus
from model_budget_wire import StartupHistoryFinish
from tracker.types import (
    ActiveNativeOutput,
    BenchmarkArguments,
    DaytonaCreateMarker,
    ModelBudgetBinding,
    ModelBudgetDispatchScope,
    ModelBudgetGrantBinding,
    benchmark_arguments_adapter,
)

if TYPE_CHECKING:
    from benchmark_service.client import BenchmarkServiceClient

    from tracker.types import (
        FetchBenchmarkMetadataResponse,
        RunExecutionRequest,
    )


DEFAULT_ORG_NAME = "default"
FINISHED_BENCHMARK_STATUSES = (BenchmarkStatus.FINISHED, BenchmarkStatus.ERROR, BenchmarkStatus.STOPPED)


class DescopeMembership(SQLModel, table=True):
    project_id: str = Field(primary_key=True)
    user_id: str = Field(primary_key=True)
    tenant_roles: dict[str, list[str]] | None = Field(default=None, sa_column=Column(JSON(none_as_null=True)))
    fetched_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))
    cooldown_until: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))


class Org(SQLModel, table=True):
    id: UUID = Field(default_factory=uuid4, primary_key=True)
    name: str = Field(unique=True, index=True)
    storage_key: str | None = Field(default=None, unique=True)
    requires_project: bool = Field(
        default=False,
        sa_column=Column(Boolean, nullable=False, server_default=text("false")),
    )


class FinalEvaluation(SQLModel, table=True):
    id: UUID = Field(default_factory=uuid4, primary_key=True)
    org_id: UUID = Field(foreign_key="org.id")
    benchmark: UUID = Field(foreign_key="benchmark.id")
    final_score: float | None = None
    properties: dict[str, Any] = Field(default_factory=dict, sa_column=Column(JSON, nullable=False))

    @field_serializer("id", "benchmark")
    def serialize_uuid(self, value: UUID | str) -> str:
        return str(value)

    def fetch_evaluation_results(self, session: Session) -> dict[str, dict[str, Any]]:
        from tracker.services.results import fetch_evaluation_results

        return fetch_evaluation_results(self.benchmark, session, self.org_id)


class BenchmarkArgumentsType(TypeDecorator[BenchmarkArguments]):
    impl = JSON
    cache_ok = True

    def process_bind_param(self, value: BenchmarkArguments | None, dialect: Dialect) -> dict[str, Any] | None:
        if value is None:
            return None
        excluded_fields = {
            "priority",
            "queue_pool_id",
            "selected_project_gateway_secret_ref",
            "uses_default_sandbox_provider",
        }
        if value.dataset_version is None:
            excluded_fields.add("dataset_version")
        serialized = value.model_dump(mode="json", exclude=excluded_fields)
        if value.priority is not None:
            serialized["priority"] = value.priority
        if value.dataset_ref is not None:
            serialized["dataset_ref"] = value.dataset_ref.model_dump(mode="json")
        if value.queue_pool_id is not None:
            serialized["queue_pool_id"] = value.queue_pool_id
        if value.use_default_concurrency:
            serialized["use_default_concurrency"] = True
        if value.selected_project_gateway_secret_ref is not None:
            serialized["selected_project_gateway_secret_ref"] = value.selected_project_gateway_secret_ref
        if value.uses_default_sandbox_provider:
            serialized["uses_default_sandbox_provider"] = True
        if value.regraded_from_run_id is not None:
            serialized["regraded_from_run_id"] = str(value.regraded_from_run_id)
            serialized["regrade_skipped_task_ids"] = value.regrade_skipped_task_ids

        return serialized

    def process_result_value(self, value: dict[str, Any] | None, dialect: Dialect) -> BenchmarkArguments | None:
        if value is None:
            return None
        return benchmark_arguments_adapter.validate_python({"environment": "aws", **value})


_Model = TypeVar("_Model", bound=BaseModel)


class _PydanticJSON(TypeDecorator[_Model]):
    impl = JSON
    cache_ok = True

    def __init__(self, model: type[_Model]) -> None:
        super().__init__()
        self.model = model

    def process_bind_param(self, value: _Model | None, dialect: Dialect) -> dict[str, Any] | None:
        return value.model_dump(mode="json") if value is not None else None

    def process_result_value(self, value: dict[str, Any] | None, dialect: Dialect) -> _Model | None:
        return self.model.model_validate(value) if value is not None else None


class ExecutorRelease(SQLModel, table=True):
    id: str = Field(primary_key=True)
    artifact_uri: str
    artifact_digest: str
    protocol_version: str
    task_definition_arn: str | None = None
    status: ExecutorReleaseStatus = Field(default=ExecutorReleaseStatus.CANDIDATE)
    created_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))
    activated_at: datetime | None = None
    draining_at: datetime | None = None
    retired_at: datetime | None = None
    artifact_retention_until: datetime | None = None


class ExecutorAdmission(SQLModel, table=True):
    id: int = Field(default=1, primary_key=True)
    release_id: str | None = Field(default=None, foreign_key="executorrelease.id")
    maintenance_target_sha: str | None = None
    updated_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))


class ModelBudgetPolicyState(SQLModel, table=True):
    __tablename__ = "model_budget_policy_state"

    model_key: str = Field(primary_key=True)
    enabled: bool
    policy_revision: int | None = Field(default=None, sa_column=Column(BigInteger, nullable=True))
    quota_key: str | None = None
    pause_reason: str | None = None
    pause_observed_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))


class ExecutorDispatch(SQLModel, table=True):
    __table_args__ = (
        Index("ix_executordispatch_release_status", "executor_release_id", "status"),
        Index("ix_executordispatch_benchmark_kind", "benchmark_id", "kind"),
        Index("ix_executordispatch_status_lease_expires", "status", "lease_expires_at"),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    benchmark_id: UUID = Field(foreign_key="benchmark.id")
    kind: ExecutorDispatchKind
    status: ExecutorDispatchStatus = Field(default=ExecutorDispatchStatus.QUEUED)
    executor_release_id: str = Field(foreign_key="executorrelease.id")
    executor_artifact_uri: str
    executor_artifact_digest: str
    executor_protocol_version: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))
    started_at: datetime | None = None
    finished_at: datetime | None = None
    assigned_task_ids: list[str] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    claim_deadline_at: datetime | None = None
    lease_expires_at: datetime | None = None
    invocation_key_digest: bytes | None = Field(default=None, sa_column=Column(LargeBinary, nullable=True))
    claim_receipt_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    failure_reason: str | None = None
    ecs_task_arn: str | None = None
    lease_expires_at: datetime | None = None
    relaunch_count: int = Field(default=0, sa_column=Column(Integer, nullable=False, server_default=text("0")))
    last_relaunch_reason: str | None = None
    model_budget_scope: ModelBudgetDispatchScope | None = Field(
        default=None, exclude=True, sa_column=Column(_PydanticJSON(ModelBudgetDispatchScope), nullable=True)
    )


class OrganizationInvite(SQLModel, table=True):
    __tablename__ = "organization_invite"

    organization: str = Field(primary_key=True)
    email: str = Field(primary_key=True, index=True)
    invited_by: str
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class OrganizationInviteEvent(SQLModel, table=True):
    __tablename__ = "organization_invite_event"

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    organization: str = Field(index=True)
    invited_by: str = Field(index=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False, index=True),
    )


class AccessKeyRevocation(SQLModel, table=True):
    key_id: str = Field(primary_key=True)


class AccessKeyUsage(SQLModel, table=True):
    __tablename__ = "access_key_usage"

    organization: str = Field(primary_key=True)
    key_id: str = Field(primary_key=True)
    last_used_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


class AccessKeyListing(SQLModel, table=True):
    __tablename__ = "access_key_listing"

    organization: str = Field(primary_key=True)
    generation: int = Field(default=0)
    keys: list[dict[str, Any]] | None = Field(default=None, sa_column=Column(JSON(none_as_null=True)))
    refreshed_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))


class RunAccessKey(SQLModel, table=True):
    __tablename__ = "run_access_key"

    key_id: str = Field(primary_key=True)
    benchmark_id: UUID = Field(foreign_key="benchmark.id")
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    last_attempt_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))


class EgressProxyPolicy(SQLModel, table=True):
    __tablename__ = "egress_proxy_policy"

    key_id: str = Field(primary_key=True)
    benchmark_id: UUID = Field(foreign_key="benchmark.id", index=True)
    token_sha256: str
    methods: list[str] = Field(sa_column=Column(JSON, nullable=False))
    domains: list[str] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    expires_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    inspect_domains: list[str] = Field(
        default_factory=list,
        sa_column=Column(JSON, nullable=False, server_default=text("'[]'")),
    )
    held_domains: list[str] = Field(
        default_factory=list,
        sa_column=Column(JSON, nullable=False, server_default=text("'[]'")),
    )
    gateway_url: str | None = None
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now()),
    )


class SandboxRecord(SQLModel, table=True):
    __tablename__ = "sandbox"
    __table_args__ = (Index("ix_sandbox_benchmark_id", "benchmark_id"),)

    provider: str = Field(primary_key=True)
    sandbox_id: str = Field(primary_key=True)
    benchmark_id: UUID = Field(foreign_key="benchmark.id")
    last_seen_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    created_at: datetime | None = Field(
        default=None, sa_column=Column(DateTime(timezone=True), nullable=True, server_default=func.now())
    )
    attempt_id: str | None = None


class SandboxCheckpointRecord(SQLModel, table=True):
    __tablename__ = "sandbox_checkpoint"
    __table_args__ = (
        Index("ix_sandbox_checkpoint_benchmark_id_attempt_id", "benchmark_id", "attempt_id"),
        Index("ix_sandbox_checkpoint_created_at", "created_at"),
        Index("ix_sandbox_checkpoint_expiry", "expires_at", postgresql_where=text("deleted_at IS NULL")),
    )

    provider: str = Field(primary_key=True)
    ref: str = Field(primary_key=True)
    benchmark_id: UUID = Field(foreign_key="benchmark.id")
    attempt_id: str
    sandbox_id: str
    kind: str
    reason: str
    created_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    expires_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    next_delete_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    deleted_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))


class ModelBudgetAttemptFinish(SQLModel, table=True):
    __tablename__ = "model_budget_attempt_finish"

    task_row_id: UUID = Field(primary_key=True, foreign_key="task.id", ondelete="CASCADE")
    attempt_id: str = Field(primary_key=True)
    finished_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    startup_history: StartupHistoryFinish | None = Field(
        default=None, sa_column=Column(_PydanticJSON(StartupHistoryFinish), nullable=True)
    )


class ModelBudgetAttemptOutcome(SQLModel, table=True):
    __tablename__ = "model_budget_attempt_outcome"

    task_row_id: UUID = Field(primary_key=True, foreign_key="task.id", ondelete="CASCADE")
    attempt_id: str = Field(primary_key=True)
    model_key: str
    workload_key: str
    adopted: bool


class WalletStopCleanup(SQLModel, table=True):
    __tablename__ = "wallet_stop_cleanup"
    __table_args__ = (Index("ix_wallet_stop_cleanup_attempted_at_id", "attempted_at", "id"),)

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    run_id: UUID = Field(foreign_key="benchmark.id", ondelete="CASCADE", index=True)
    sandbox_ids: list[str] = Field(sa_column=Column(JSON, nullable=False))
    attempt_ids: list[str] = Field(sa_column=Column(JSON, nullable=False))
    attempted_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class RunCost(SQLModel, table=True):
    __tablename__ = "run_cost"
    __table_args__ = (
        Index("ix_run_cost_benchmark_id", "benchmark_id"),
        Index("ix_run_cost_updated_at_benchmark_id", "updated_at", "benchmark_id"),
        Index(
            "uq_run_cost_sandbox_provider_source_id",
            "provider",
            "source_id",
            "resource",
            unique=True,
            postgresql_nulls_not_distinct=True,
            postgresql_where=text("cost_type = 'sandbox'"),
            sqlite_where=text("cost_type = 'sandbox'"),
        ),
        Index(
            "uq_run_cost_search_benchmark_provider_source_id",
            "benchmark_id",
            "provider",
            "source_id",
            unique=True,
            postgresql_where=text("cost_type = 'search'"),
            sqlite_where=text("cost_type = 'search'"),
        ),
        Index(
            "uq_run_cost_reported_source_id",
            "benchmark_id",
            "attempt_id",
            "provider",
            "source_id",
            "cost_type",
            unique=True,
            postgresql_where=text("reporter IS NOT NULL"),
            sqlite_where=text("reporter IS NOT NULL"),
        ),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    benchmark_id: UUID = Field(foreign_key="benchmark.id")
    attempt_id: str | None = None
    cost_type: str
    resource: str | None = None
    source_id: str | None = None
    provider: str
    amount_usd: float
    quantity: float | None = None
    unit: str | None = None
    usage_end: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    reporter: str | None = None
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now()),
    )


class RunCostReportToken(SQLModel, table=True):
    __tablename__ = "run_cost_report_token"

    token_hash: str = Field(primary_key=True)
    benchmark_id: UUID = Field(foreign_key="benchmark.id", index=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class OrgBillingContact(SQLModel, table=True):
    __tablename__ = "org_billing_contact"

    org_id: UUID = Field(primary_key=True, foreign_key="org.id")
    email: str
    started_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    has_payment_method: bool = Field(default=False)


class OrgRunHold(SQLModel, table=True):
    __tablename__ = "org_run_hold"

    org_id: UUID = Field(primary_key=True, foreign_key="org.id")
    reason: str
    held_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


class RunCharge(SQLModel, table=True):
    __tablename__ = "run_charge"

    run_id: UUID = Field(primary_key=True, foreign_key="benchmark.id")
    part: str = Field(primary_key=True)
    org_id: UUID = Field(foreign_key="org.id", index=True)
    cost_usd: Decimal = Field(sa_column=Column(Numeric(20, 10), nullable=False))
    billed_usd: Decimal = Field(sa_column=Column(Numeric(20, 10), nullable=False))
    updated_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


class RunCostUsageEndBackfill(SQLModel, table=True):
    __tablename__ = "run_cost_usage_end_backfill"

    run_cost_id: UUID = Field(foreign_key="run_cost.id", primary_key=True)
    backfilled_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


class SandboxCostCursor(SQLModel, table=True):
    __tablename__ = "sandbox_cost_cursor"

    org_id: UUID = Field(foreign_key="org.id", primary_key=True)
    secret_name: str = Field(primary_key=True)
    next_hour: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


class SandboxUnmatchedUsage(SQLModel, table=True):
    __tablename__ = "sandbox_unmatched_usage"
    __table_args__ = (Index("ix_sandbox_unmatched_usage_updated_at", "updated_at", "org_id", "secret_name", "hour"),)

    org_id: UUID = Field(foreign_key="org.id", primary_key=True)
    secret_name: str = Field(primary_key=True)
    hour: datetime = Field(sa_column=Column(DateTime(timezone=True), primary_key=True))
    amount_usd: float
    sandboxes: int
    unpriced_sandboxes: int
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now()),
    )


class OrgProviderSecret(SQLModel, table=True):
    __tablename__ = "org_provider_secret"

    org_id: UUID = Field(foreign_key="org.id", primary_key=True)
    provider: str = Field(primary_key=True)
    secret_name: str


class AgentLibraryEntry(SQLModel, table=True):
    __tablename__ = "agent_library_entry"
    __table_args__ = (Index("uq_agent_library_builtin", "org_id", "builtin_key", unique=True),)

    builtin_key: str | None = None

    org_id: UUID = Field(foreign_key="org.id", primary_key=True)
    name: str = Field(primary_key=True)
    secret_names: list[str] = Field(sa_column=Column(JSON, nullable=False))
    uploaded_by_email: str
    source_url: str | None = None
    last_modified: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))


class UserDefaultProvider(SQLModel, table=True):
    __tablename__ = "user_default_provider"

    org_id: UUID = Field(foreign_key="org.id", primary_key=True)
    user_id: str = Field(primary_key=True)
    provider: str


class UserBenchmarkService(SQLModel, table=True):
    __tablename__ = "user_benchmark_service"

    org_id: UUID = Field(foreign_key="org.id", primary_key=True)
    user_id: str = Field(primary_key=True)
    benchmark: str = Field(primary_key=True)
    url: str
    auth_header_name: str | None = None
    auth_secret_name: str | None = None


class ExecutorDispatchPayload(SQLModel, table=True):
    __tablename__ = "executor_dispatch_payload"

    dispatch_id: UUID = Field(primary_key=True, foreign_key="executordispatch.id")
    ciphertext: bytes
    encrypted_data_key: bytes
    nonce: bytes
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class SandboxBuildReservation(SQLModel, table=True):
    __table_args__ = (
        CheckConstraint(
            "requested_vcpu >= 0 AND requested_memory >= 0 AND requested_disk >= 0 AND requested_gpu >= 0",
            name="sandbox_build_reservation_resources_nonnegative",
        ),
        Index("ix_sandboxbuildreservation_pool", "pool_id"),
        Index("ix_sandboxbuildreservation_pool_released_at", "pool_id", "released_at"),
    )

    task_row_id: UUID = Field(primary_key=True, foreign_key="task.id")
    attempt_started_at: datetime = Field(primary_key=True)
    reserved_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))
    released_at: datetime | None = None
    phase_dispatch_id: UUID | None = Field(default=None, foreign_key="executordispatch.id")
    phase_token: UUID | None = None
    executor_dispatch_id: UUID | None = Field(default=None, foreign_key="executordispatch.id")
    accepted_at: datetime | None = None
    pool_id: str
    target_id: str
    sandbox_class: str
    requested_vcpu: float
    requested_memory: float
    requested_disk: float
    requested_gpu: float


class SandboxGradingReservation(SQLModel, table=True):
    __table_args__ = (Index("ix_sandboxgradingreservation_pool", "pool_id"),)

    task_row_id: UUID = Field(primary_key=True, foreign_key="task.id")
    attempt_started_at: datetime = Field(primary_key=True)
    released_at: datetime | None = None
    pool_id: str
    target_id: str
    sandbox_class: str
    requested_vcpu: float
    requested_memory: float
    requested_disk: float
    requested_gpu: float


class BenchmarkServiceWake(SQLModel, table=True):
    name: str = Field(primary_key=True)
    requested_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))


class SandboxAdmissionCandidate(SQLModel, table=True):
    __table_args__ = (Index("ix_sandboxadmissioncandidate_pool", "pool_id"),)

    task_row_id: UUID = Field(primary_key=True, foreign_key="task.id")
    attempt_started_at: datetime = Field(primary_key=True)
    executor_dispatch_id: UUID = Field(foreign_key="executordispatch.id")
    admission_ready: bool
    readiness_checked_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))
    readiness_requested_at: datetime | None = None
    pool_id: str
    target_id: str
    sandbox_class: str
    requested_vcpu: float
    requested_memory: float
    requested_disk: float
    requested_gpu: float


class RunGroup(SQLModel, table=True):
    __tablename__ = "run_group"
    __table_args__ = (Index("ix_run_group_org_created_at_id", "org_id", text("created_at DESC"), "id"),)

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    org_id: UUID = Field(foreign_key="org.id")
    project_id: UUID = Field(index=True)
    name: str
    created_by_email: str | None = None
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    archived_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))


class RunVariant(SQLModel, table=True):
    __tablename__ = "run_variant"
    __table_args__ = (UniqueConstraint("group_id", "identity", name="uq_run_variant_group_identity"),)

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    group_id: UUID = Field(foreign_key="run_group.id")
    identity: str
    benchmark_name: str
    dataset: str | None = None
    dataset_version: str | None = None
    agent_name: str
    agent_release_id: str | None = None
    model: str | None = None
    settings: dict[str, Any] = Field(default_factory=dict, sa_column=Column(JSON, nullable=False))


class RunLaunch(SQLModel, table=True):
    __tablename__ = "run_launch"

    id: UUID = Field(primary_key=True)
    org_id: UUID = Field(foreign_key="org.id")
    group_id: UUID = Field(foreign_key="run_group.id", index=True)
    request_digest: str
    created_by_email: str | None = None
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class PhaseDuration(SQLModel, table=True):
    __tablename__ = "phase_duration"

    org_id: UUID = Field(primary_key=True)
    benchmark_name: str = Field(primary_key=True)
    phase: FailurePhase = Field(primary_key=True)
    p50_seconds: float
    p90_seconds: float
    samples: int
    computed_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))


SHOWN_DATASET_SQL = (
    "COALESCE(NULLIF(CASE WHEN (arguments -> 'dataset_ref') ->> 'revision' IS NOT NULL "
    "THEN (arguments -> 'dataset_ref') ->> 'dataset' ELSE arguments ->> 'dataset' END, ''), 'default')"
)


class Benchmark(SQLModel, table=True):
    __table_args__ = (
        CheckConstraint(
            "(status != 'FINISHED' AND status != 'ERROR') OR (finished_at IS NOT NULL)",
            name="benchmark_finished_requires_timestamp",
        ),
        CheckConstraint(
            "(executor_release_id IS NULL AND executor_artifact_uri IS NULL AND executor_artifact_digest IS NULL "
            "AND executor_protocol_version IS NULL) OR "
            "(executor_release_id IS NOT NULL AND executor_artifact_uri IS NOT NULL "
            "AND executor_artifact_digest IS NOT NULL AND executor_protocol_version IS NOT NULL)",
            name="benchmark_executor_ownership_complete",
        ),
        ForeignKeyConstraint(
            ["publication_phase_dispatch_id"],
            ["executordispatch.id"],
            name="fk_benchmark_publication_dispatch",
            use_alter=True,
        ),
        Index(
            "ix_benchmark_org_started_at_id",
            "org_id",
            text("started_at DESC"),
            "id",
        ),
        Index("ix_benchmark_queue_pool_id", "queue_pool_id", postgresql_where=text("queue_pool_id IS NOT NULL")),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    org_id: UUID = Field(foreign_key="org.id")
    name: str
    started_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))
    finished_at: datetime | None = None
    updated_at: datetime | None = Field(
        default=None, sa_column=Column(DateTime(timezone=True), nullable=True, onupdate=func.now())
    )
    status: BenchmarkStatus = Field(default=BenchmarkStatus.IN_PROGRESS)
    label: str | None = Field(default=None, index=True)
    archived_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    executor_release_id: str | None = Field(default=None, foreign_key="executorrelease.id", index=True)
    current_execution_release_id: str | None = Field(default=None, foreign_key="executorrelease.id", index=True)
    executor_artifact_uri: str | None = None
    executor_artifact_digest: str | None = None
    executor_protocol_version: str | None = None
    publication_phase_dispatch_id: UUID | None = Field(default=None)
    publication_phase_token: UUID | None = None
    publication_phase_fingerprint: str | None = None
    publication_status: str | None = None

    error_message: str | None = Field(default=None)
    custom_benchmark_service: str | None = Field(default=None)
    arguments: BenchmarkArguments = Field(
        sa_column=Column(BenchmarkArgumentsType),
    )
    model_budget_binding: ModelBudgetBinding | None = Field(
        default=None, exclude=True, sa_column=Column(_PydanticJSON(ModelBudgetBinding), nullable=True)
    )
    queue_pool_id: str | None = Field(
        default=None, sa_column=Column(String, Computed("arguments ->> 'queue_pool_id'", persisted=True))
    )
    agent_name: str | None = Field(
        default=None, sa_column=Column(String, Computed("(arguments -> 'contract') ->> 'name'", persisted=True))
    )
    agent_model: str | None = Field(
        default=None, sa_column=Column(String, Computed("(arguments -> 'contract') ->> 'model'", persisted=True))
    )
    dataset: str | None = Field(
        default=None, sa_column=Column(String, Computed("arguments ->> 'dataset'", persisted=True))
    )
    shown_dataset: str | None = Field(
        default=None, sa_column=Column(String, Computed(SHOWN_DATASET_SQL, persisted=True))
    )
    started_by_id: str | None = Field(default=None)
    started_by_email: str | None = Field(default=None, index=True)
    docent_reading_status: DocentReadingStatus = Field(default=DocentReadingStatus.IDLE)
    docent_reading_url: str | None = Field(default=None)
    group_id: UUID | None = Field(default=None, foreign_key="run_group.id", index=True)
    variant_id: UUID | None = Field(default=None, foreign_key="run_variant.id", index=True)
    final_evaluation: Mapped[FinalEvaluation | None] = Relationship(
        sa_relationship_kwargs={"foreign_keys": "[FinalEvaluation.benchmark]"}
    )

    def fetch_evaluation_results(self, session: Session) -> dict[str, dict[str, Any]]:
        from tracker.services.results import fetch_evaluation_results

        return fetch_evaluation_results(self.id, session, self.org_id)

    def local_start_benchmark_request(
        self,
        service_headers: dict[str, str],
        *,
        restrict_custom_destination: bool = True,
    ) -> "RunExecutionRequest":
        from tracker.types import RunExecutionRequest

        return RunExecutionRequest(
            **self.arguments.model_dump(exclude={"dataset_version"}),
            resolved_dataset_version=self.arguments.dataset_version,
            dataset_ref=self.arguments.dataset_ref,
            benchmark_name=self.name,
            label=self.label,
            custom_benchmark_service=self.custom_benchmark_service,
            service_headers=service_headers,
            restrict_custom_destination=restrict_custom_destination,
        )

    def managed_start_benchmark_request(
        self,
        service_headers: dict[str, str] | None = None,
        *,
        restrict_custom_destination: bool = True,
        concurrency: int | None = None,
    ) -> "RunExecutionRequest":
        from tracker.types import RunExecutionRequest

        if self.arguments.environment == "aws" and not self.arguments.sandbox_provider_secret_name:
            raise ValueError("Managed runs require a sandbox provider secret name")

        return RunExecutionRequest(
            environment=self.arguments.environment,
            properties=self.arguments.properties,
            contract=self.arguments.contract,
            benchmark_name=self.name,
            concurrency=self.arguments.concurrency if concurrency is None else concurrency,
            label=self.label,
            task_ids=self.arguments.task_ids,
            slice_str=self.arguments.slice_str,
            lambda_function=self.arguments.lambda_function,
            dataset=self.arguments.dataset,
            resolved_dataset_version=self.arguments.dataset_version,
            dataset_ref=self.arguments.dataset_ref,
            sandbox_provider=self.arguments.sandbox_provider,
            sandbox_provider_secret_name=self.arguments.sandbox_provider_secret_name,
            custom_benchmark_service=self.custom_benchmark_service,
            service_headers=service_headers or {},
            restrict_custom_destination=restrict_custom_destination,
        )

    def benchmark_service(
        self,
        service_headers: dict[str, str] | None = None,
        *,
        benchmark_url: str | None = None,
        restrict_custom_destination: bool = True,
    ) -> "BenchmarkServiceClient":
        from tracker.clients.benchmark_service import create_benchmark_service_client
        from tracker.config import (
            AUTH_REQUIRED,
            BenchmarkServiceDestination,
            classify_benchmark_service_destination,
            create_benchmark_service_url,
        )

        custom_url = benchmark_url if benchmark_url is not None else self.custom_benchmark_service
        url = custom_url or create_benchmark_service_url(self.name)
        return create_benchmark_service_client(
            url=url,
            service_headers=service_headers,
            dataset_version=self.arguments.dataset_version,
            sandbox_provider=self.arguments.sandbox_provider,
            pin_public_ips=restrict_custom_destination
            and AUTH_REQUIRED
            and classify_benchmark_service_destination(self.name, custom_url) is BenchmarkServiceDestination.CUSTOM,
        )

    @property
    def benchmark_metadata(self) -> "FetchBenchmarkMetadataResponse":
        from tracker.types import FetchBenchmarkMetadataResponse

        return FetchBenchmarkMetadataResponse(
            benchmark_id=self.id,
            benchmark_name=self.name,
            benchmark_arguments=self.arguments.with_dataset_metadata(),
            storage_bucket=None,
            started_by_email=self.started_by_email,
            group_id=self.group_id,
            variant_id=self.variant_id,
            executor_release_id=self.executor_release_id,
            current_execution_release_id=self.current_execution_release_id,
            executor_artifact_uri=self.executor_artifact_uri,
            executor_artifact_digest=self.executor_artifact_digest,
            executor_protocol_version=self.executor_protocol_version,
            regraded_from_run_id=self.arguments.regraded_from_run_id,
            regrade_skipped_task_ids=self.arguments.regrade_skipped_task_ids,
        )


class Project(SQLModel):
    id: UUID = Field(default_factory=uuid4)
    org_id: UUID
    handle: str
    name: str
    spend_type: str
    subcategory: str | None = None
    customer: str | None = None
    extra_tags: dict[str, str] = Field(default_factory=dict)
    gateway_request_id: UUID | None = None
    gateway_key_id: UUID | None = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))
    created_by_email: str | None = None
    archived_at: datetime | None = None


class RunProject(SQLModel, table=True):
    __tablename__ = "run_project"

    id: int | None = Field(default=None, sa_column=Column(Integer, Identity(), primary_key=True))
    benchmark_id: UUID = Field(foreign_key="benchmark.id", index=True)
    project_id: UUID = Field(index=True)
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    created_by_email: str | None = None


class BenchmarkDefinition(SQLModel, table=True):
    __tablename__ = "benchmark_definition"
    __table_args__ = (
        Index("uq_benchmark_definition_org_name", "org_id", "name", unique=True),
        Index("uq_benchmark_definition_builtin", "org_id", "builtin_key", unique=True),
    )

    builtin_key: str | None = None

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    org_id: UUID = Field(foreign_key="org.id")
    name: str
    description: str = ""
    created_by_email: str | None = None
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    archived_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))


class Dataset(SQLModel, table=True):
    builtin_key: str | None = None
    __table_args__ = (Index("uq_dataset_benchmark_name", "benchmark_definition_id", "name", unique=True),)

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    benchmark_definition_id: UUID = Field(foreign_key="benchmark_definition.id")
    name: str
    description: str = ""
    created_by_email: str | None = None
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )
    archived_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    pending: bool = Field(default=False, sa_column=Column(Boolean, nullable=False, server_default=text("false")))


class DatasetVersion(SQLModel, table=True):
    __tablename__ = "dataset_version"
    __table_args__ = (
        UniqueConstraint("dataset_id", "revision", name="uq_dataset_version_revision"),
        UniqueConstraint("dataset_id", "digest", name="uq_dataset_version_digest"),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    dataset_id: UUID = Field(foreign_key="dataset.id")
    revision: int
    digest: str
    task_count: int
    metric_digest: str | None = None
    manifest: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    created_by_email: str | None = None
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(ZoneInfo("UTC")),
        sa_column=Column(DateTime(timezone=True), nullable=False),
    )


class DatasetVersionTask(SQLModel, table=True):
    __tablename__ = "dataset_version_task"

    version_id: UUID = Field(foreign_key="dataset_version.id", primary_key=True)
    task_id: str = Field(primary_key=True)
    digest: str
    size_bytes: int = Field(sa_column=Column(BigInteger, nullable=False))
    source_name: str | None = None


class DatasetTag(SQLModel, table=True):
    __tablename__ = "dataset_tag"

    dataset_id: UUID = Field(foreign_key="dataset.id", primary_key=True)
    tag: str = Field(primary_key=True)
    version_id: UUID = Field(foreign_key="dataset_version.id", index=True)


_upload_review = Column[dict[str, Any]]("review", JSON, nullable=True)


class DatasetUpload(SQLModel, table=True):
    __mapper_args__ = {"properties": {"review": deferred(_upload_review)}}
    __tablename__ = "dataset_upload"
    __table_args__ = (
        Index("ix_dataset_upload_dataset_created", "dataset_id", "created_at"),
        Index("ix_dataset_upload_status_lease", "status", "lease_expires_at"),
        Index("ix_dataset_upload_expires", "expires_at"),
        Index("ix_dataset_upload_cleanup", "archive_cleanup_at"),
        CheckConstraint("archive_size > 0", name="ck_dataset_upload_positive_size"),
    )

    id: UUID = Field(primary_key=True)
    dataset_id: UUID = Field(foreign_key="dataset.id")
    owner: str
    created_by_email: str | None = None
    archive_sha256: str
    archive_size: int = Field(sa_column=Column(BigInteger, nullable=False))
    status: DatasetUploadStatus = Field(
        default=DatasetUploadStatus.UPLOADING,
        sa_column=Column(SAEnum(DatasetUploadStatus, native_enum=False), nullable=False),
    )
    created_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    updated_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    expires_at: datetime = Field(sa_column=Column(DateTime(timezone=True), nullable=False))
    attempts: int = 0
    lease_id: UUID | None = None
    lease_expires_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))
    processing_deadline: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))
    review: dict[str, Any] | None = Field(default=None, sa_column=_upload_review)
    review_digest: str | None = None
    task_count: int | None = None
    total_task_bytes: int | None = Field(default=None, sa_column=Column(BigInteger, nullable=True))
    metric_digest: str | None = None
    tags: list[str] = Field(default_factory=list, sa_column=Column(JSON, nullable=False))
    warnings: list[str] = Field(default_factory=list, sa_column=Column(JSON, nullable=False))
    error: str | None = None
    published_version_id: UUID | None = Field(default=None, foreign_key="dataset_version.id")
    archive_cleanup_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))


@event.listens_for(Benchmark, "before_insert")
@event.listens_for(Benchmark, "before_update")
def set_finished_at_when_benchmark_finished(_mapper: Mapper[Benchmark], _connection: Connection, target: Benchmark):
    finished_states = [BenchmarkStatus.FINISHED, BenchmarkStatus.ERROR]

    status_changed = has_field_changed(target, "status")

    if status_changed and target.status in finished_states:
        target.finished_at = datetime.now(ZoneInfo("UTC"))


class Task(SQLModel, table=True):
    __table_args__: tuple[CheckConstraint, UniqueConstraint, Index, Index, Index, Index] = (
        CheckConstraint(
            "(status != 'FINISHED' AND status != 'ERROR') OR (finished_at IS NOT NULL)",
            name="task_finished_requires_timestamp",
        ),
        UniqueConstraint("benchmark", "task_id", name="unique_task_per_benchmark"),
        Index(
            "ix_task_benchmark_org_started_at",
            "benchmark",
            "org_id",
            text("started_at DESC"),
        ),
        Index("ix_task_finished_at", "finished_at", postgresql_include=["status", "started_at", "org_id"]),
        Index("ix_task_started_at", "started_at"),
        Index(
            "ix_task_unsettled_status",
            "status",
            "started_at",
            postgresql_where=text("status IN ('PENDING', 'BUILDING', 'IN_PROGRESS', 'EVALUATING')"),
        ),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    org_id: UUID = Field(foreign_key="org.id")
    task_id: str
    status: TaskStatus = Field(default=TaskStatus.PENDING)
    started_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))
    finished_at: datetime | None = None
    last_log_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    phase_started_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True), nullable=True))
    build_phase_dispatch_id: UUID | None = Field(default=None, foreign_key="executordispatch.id")
    build_phase_token: UUID | None = None
    model_budget_direct_grant_token: UUID | None = Field(default=None, exclude=True)
    model_budget_grant_generation: int | None = Field(default=None, exclude=True)
    admission_wait_reason: str | None = Field(default=None, exclude=True)
    model_budget_grant_binding: ModelBudgetGrantBinding | None = Field(
        default=None, exclude=True, sa_column=Column(_PydanticJSON(ModelBudgetGrantBinding), nullable=True)
    )
    model_budget_dispatch_id: UUID | None = Field(default=None, exclude=True)
    daytona_create_marker: DaytonaCreateMarker | None = Field(
        default=None, exclude=True, sa_column=Column(_PydanticJSON(DaytonaCreateMarker), nullable=True)
    )
    evaluation_phase_dispatch_id: UUID | None = Field(default=None, foreign_key="executordispatch.id")
    evaluation_phase_token: UUID | None = None
    eval_resume_state: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    active_native_output: ActiveNativeOutput | None = Field(
        default=None, exclude=True, sa_column=Column(_PydanticJSON(ActiveNativeOutput), nullable=True)
    )
    credited_wall_deadline_at: datetime | None = Field(
        default=None, sa_column=Column(DateTime(timezone=True), nullable=True)
    )
    auto_retries_counted_from: datetime | None = Field(
        default=None, sa_column=Column(DateTime(timezone=True), nullable=True)
    )
    benchmark: UUID = Field(foreign_key="benchmark.id")
    task_breakdown: UUID | None = Field(default=None, foreign_key="taskbreakdown.id")


@event.listens_for(Task, "before_insert")
@event.listens_for(Task, "before_update")
def set_finished_at_when_task_finished(_mapper: Mapper[Task], _connection: Connection, target: Task):
    finished_states = [TaskStatus.FINISHED, TaskStatus.ERROR]

    if not has_field_changed(target, "status"):
        return
    target.phase_started_at = datetime.now(ZoneInfo("UTC"))
    if target.status in finished_states:
        target.finished_at = target.phase_started_at


class RemoteGraderGrant(SQLModel, table=True):
    __table_args__ = (
        UniqueConstraint("task_row_id", "attempt_id", "worker_service", name="uq_remote_grader_grant_attempt_service"),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    token_digest: str = Field(unique=True)
    token_ciphertext: bytes | None = Field(default=None, repr=False, sa_column=Column(LargeBinary, nullable=True))
    org_id: UUID = Field(foreign_key="org.id")
    task_row_id: UUID = Field(foreign_key="task.id")
    attempt_id: str
    worker_service: str
    gateway_secret_ref: str
    identity: dict[str, str] = Field(sa_column=Column(JSON, nullable=False))
    closed_at: datetime | None = None


class RemoteGraderRegistration(SQLModel, table=True):
    __table_args__ = (
        UniqueConstraint(
            "worker_service", "job_id", "task_id", "attempt_id", name="uq_remote_grader_registration_remote_attempt"
        ),
    )

    id: UUID = Field(default_factory=uuid4, primary_key=True)
    grant_id: UUID = Field(foreign_key="remotegradergrant.id")
    worker_service: str
    job_id: str
    task_id: str
    attempt_id: str
    allowed_models: list[str] = Field(sa_column=Column(JSON, nullable=False))
    first_pickup_deadline: float
    gateway_url: str | None = None
    gateway_lease_id: str | None = None
    token_ciphertext: bytes | None = Field(default=None, repr=False, sa_column=Column(LargeBinary, nullable=True))
    expires_at: float | None = None
    stopped_at: datetime | None = None
    revoked_at: datetime | None = None


class TaskBreakdown(SQLModel, table=True):
    id: UUID = Field(default_factory=uuid4, primary_key=True, exclude=True)
    sandbox_build_duration: float | None = Field(default=None)
    agent_run_duration: float | None = Field(default=None)
    agent_caused_exit_reason: AgentCausedExitReason | None = Field(default=None, exclude=True)
    evaluation_run_duration: float | None = Field(default=None)
    sandbox_run_duration: float | None = Field(default=None)
    accounting_id: str | None = Field(default=None)
    base_generation_allowance_seconds: float | None = Field(default=None)
    cumulative_time_credit_cap_seconds: float | None = Field(default=None)
    external_service_overhead_seconds: float | None = Field(default=None)
    external_service_credit_applied_seconds: float | None = Field(default=None)
    external_service_credit_revision: int | None = Field(default=None)
    generation_elapsed_seconds: float | None = Field(default=None)


class ResultBase(SQLModel):
    id: UUID = Field(default_factory=uuid4, primary_key=True)
    org_id: UUID = Field(foreign_key="org.id")
    task: UUID = Field(foreign_key="task.id")
    created_at: datetime = Field(default_factory=lambda: datetime.now(ZoneInfo("UTC")))


class EvaluationResult(ResultBase, table=True):
    __table_args__ = (
        Index(
            "ix_evaluationresult_org_task_created_at_id",
            "org_id",
            "task",
            text("created_at DESC"),
            text("id DESC"),
        ),
    )

    instance_id: str | None = Field(default=None, unique=True)
    agent_caused_exit_reason: AgentCausedExitReason | None = Field(default=None)
    result: dict[str, Any] = Field(default_factory=dict, sa_column=Column(JSON, nullable=False))


class ErrorResult(ResultBase, table=True):
    __table_args__ = (Index("ix_errorresult_org_task_created_at", "org_id", "task", "created_at"),)

    error_message: str = Field(nullable=False)
    producer: str | None = Field(default=None)
    operation: str | None = Field(default=None)
    error_type: str | None = Field(default=None)
    cause_code: str | None = Field(default=None)
    category: FailureCategory | None = Field(default=None)
    phase: FailurePhase | None = Field(default=None)
    transient: bool | None = Field(default=None)
    sandbox_provider: str | None = Field(default=None)
    retry_scheduled: bool = Field(
        default=False,
        sa_column=Column(Boolean, nullable=False, server_default=text("false")),
    )
    failed_attempt_number: int | None = Field(default=None)
    attempt_started_at: datetime | None = Field(default=None, sa_column=Column(DateTime(timezone=True)))
    sandbox_source: str | None = Field(default=None)
    attempt_id: str | None = Field(default=None)
