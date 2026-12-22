from datetime import datetime, timedelta
from typing import Annotated, Generic, Literal, Self, TypeVar
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    StrictBool,
    field_serializer,
    model_validator,
)

MODEL_NAME_PATTERN = r"^[a-z][a-z0-9_-]*[-_]v[1-9][0-9]*$"
POLICY_ESTIMATOR_NAME_PATTERN = r"^(trained|[a-z][a-z0-9_-]*[-_]v[1-9][0-9]*)$"
DEFAULT_ESTIMATOR = "trained"
NO_BUDGET_HISTORY = "no_budget_history"
OPENING_HISTORY_UNAVAILABLE = "opening_history_unavailable"
ESTIMATE_EXCEEDS_BUDGET = "estimate_exceeds_budget"
TASK_ERROR_REASONS = frozenset({NO_BUDGET_HISTORY, ESTIMATE_EXCEEDS_BUDGET})
POSTGRES_BIGINT_MAX = 2**63 - 1

PolicyTpm = Annotated[int, Field(gt=0, le=POSTGRES_BIGINT_MAX, description="Set the tokens-per-minute override.")]
TargetFraction = Annotated[float, Field(gt=0, le=1, allow_inf_nan=False)]
PolicyTarget = Annotated[TargetFraction, Field(description="Set the target fraction of quota capacity.")]
PolicyCacheReads = Annotated[bool, Field(description="Set whether cached reads count toward the quota.")]
PolicyEnabled = Annotated[bool, Field(description="Turn admission on or off.")]
PolicyEstimator = Annotated[
    str, Field(pattern=POLICY_ESTIMATOR_NAME_PATTERN, max_length=80, description="Choose the peak estimator.")
]
PolicyRunningEstimator = Annotated[str, Field(pattern=MODEL_NAME_PATTERN, max_length=80)]
PacingShare = Annotated[TargetFraction, Field(description="Set the bucket capacity as a fraction of current room.")]
PacingRefillSeconds = Annotated[
    int, Field(gt=0, le=86400, description="Set the number of seconds to refill the pacing bucket.")
]


class PolicyOptions(BaseModel):
    enabled: PolicyEnabled = False
    estimator: PolicyEstimator = DEFAULT_ESTIMATOR
    running_estimator: Annotated[PolicyRunningEstimator | None, Field(description="Choose the running estimator.")] = (
        None
    )
    pacing_share: PacingShare = 0.5
    pacing_refill_seconds: PacingRefillSeconds = 300


class EffectiveModelPolicy(PolicyOptions):
    tpm: PolicyTpm | None = None
    target: PolicyTarget = 0.70
    count_cache_reads: PolicyCacheReads | None = None


DEFAULT_POLICY = EffectiveModelPolicy()


class BudgetPolicySettings(BaseModel):
    enabled: bool
    tpm: int | None
    target: float = DEFAULT_POLICY.target
    count_cache_reads: bool | None
    estimator: str = DEFAULT_POLICY.estimator
    running_estimator: str | None = DEFAULT_POLICY.running_estimator
    pacing_share: float = DEFAULT_POLICY.pacing_share
    pacing_refill_seconds: int = DEFAULT_POLICY.pacing_refill_seconds


_WireDatetime = Annotated[AwareDatetime, PlainSerializer(datetime.isoformat, return_type=str, when_used="json")]


class AttemptKey(BaseModel):
    run_id: str
    task_id: str
    attempt_id: str


class ClaimOwner(BaseModel):
    tracker_id: str


class OpeningHistoryRequest(ClaimOwner):
    benchmark_name: str


class HistoryAttempt(AttemptKey):
    task_row_id: UUID
    model_key: str
    benchmark_name: str
    started_at: _WireDatetime
    finished_at: _WireDatetime


class HistoryCursor(BaseModel):
    through: _WireDatetime
    after_finished_at: _WireDatetime | None
    after_task_id: UUID | None


class HistoryPage(ClaimOwner):
    source: Literal["dev", "prod"]
    cursor: HistoryCursor | None
    attempts: list[HistoryAttempt]


class ClaimAttempt(AttemptKey):
    model_key: str

    @property
    def identity(self) -> tuple[str, str, str, str]:
        return self.run_id, self.task_id, self.attempt_id, self.model_key


class ReservationIdentity(ClaimAttempt, ClaimOwner):
    workload_key: str


class StartupHistoryFinish(BaseModel):
    model_key: str
    workload_key: str
    benchmark_name: str
    gateway_source: Literal["dev", "prod"]
    gateway_minter_id: UUID
    started_at: _WireDatetime


class ClaimFinish(AttemptKey):
    task_finished_at: _WireDatetime
    startup_history: StartupHistoryFinish | None = Field(default=None, exclude_if=lambda value: value is None)


class ClaimOutcome(ClaimAttempt):
    workload_key: str
    adopted: bool


class ReservationRequest(ReservationIdentity):
    gateway_source: Literal["dev", "prod"]
    gateway_minter_id: UUID
    grant_generation: int = Field(gt=0, le=POSTGRES_BIGINT_MAX, strict=True)
    reconfirm_existing: bool = Field(default=False, exclude_if=lambda value: not value)
    task_started_at: _WireDatetime
    benchmark_name: str
    claim_token: UUID | None = None
    claim_started_at: _WireDatetime | None = None

    @model_validator(mode="after")
    def validate_claim(self) -> Self:
        if (self.claim_token is None) != (self.claim_started_at is None):
            raise ValueError("claim_token and claim_started_at must be supplied together")
        return self


class BudgetPolicyUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool | None = None
    tpm: int | None = Field(default=None, gt=0, le=POSTGRES_BIGINT_MAX)
    target: float | None = Field(default=None, gt=0, le=1)
    count_cache_reads: bool | None = None
    estimator: str | None = Field(default=None, pattern=POLICY_ESTIMATOR_NAME_PATTERN, max_length=80)
    running_estimator: str | None = Field(default=None, pattern=MODEL_NAME_PATTERN, max_length=80)
    pacing_share: PacingShare | None = None
    pacing_refill_seconds: PacingRefillSeconds | None = None


class BudgetGatewayPolicy(BaseModel):
    tpm: int | None
    count_cache_reads: bool


class GatewayModelPolicy(BudgetGatewayPolicy):
    tpm: int | None = Field(gt=0, strict=True)
    count_cache_reads: bool = Field(strict=True)


class BudgetEstimatorScore(BaseModel):
    estimator: str
    scored_attempts: int
    miss_rate: float


EstimatorScore = BudgetEstimatorScore


_Gateway = TypeVar("_Gateway", bound=BudgetGatewayPolicy)
_Settings = TypeVar("_Settings", BudgetPolicySettings, EffectiveModelPolicy)
_Overrides = TypeVar("_Overrides", dict[str, bool | int | float | str], BudgetPolicyUpdate)


class _ModelPolicy(BaseModel, Generic[_Gateway, _Settings, _Overrides]):
    model_key: str
    quota_key: str
    quota_members: list[str]
    pending_quota_changes: dict[str, str]
    registry_observed_at: AwareDatetime
    registry_stale: bool | None = None
    registry_policy_invalid: bool
    gateway: _Gateway | None
    effective: _Settings | None
    used_tpm: int | None
    defaults: _Settings
    overrides: _Overrides
    estimator_available: bool = True
    running_estimator_available: bool | None = None
    estimator_scores: list[BudgetEstimatorScore] = Field(default_factory=list)


class BudgetModelPolicy(_ModelPolicy[BudgetGatewayPolicy, BudgetPolicySettings, dict[str, bool | int | float | str]]):
    pass


class ModelPolicyView(_ModelPolicy[GatewayModelPolicy, EffectiveModelPolicy, BudgetPolicyUpdate]):
    used_tpm: int | None = None
    defaults: EffectiveModelPolicy = DEFAULT_POLICY
    policy_revision: int | None = None
    pending_enabled_members: list[str] = Field(default_factory=list)

    @field_serializer("overrides")
    def serialize_overrides(self, overrides: BudgetPolicyUpdate) -> dict[str, object]:
        return overrides.model_dump(exclude_none=True)


class ModelPolicyResolutionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model_key: str
    run_ids: tuple[UUID, ...] = ()


class ModelPolicyCapacity(BaseModel):
    enabled: bool
    tpm: int | None = None
    quota_members: tuple[str, ...]
    quota_key: str | None = None
    policy_revision: int | None = None
    used_tpm: int | None = None
    admission_limit_tpm: int | None = None
    holding_tasks: dict[UUID, int] = Field(default_factory=dict)


class ReservationResponse(BaseModel):
    admitted: StrictBool
    shared_meter_unavailable: StrictBool = False
    valid_for: timedelta | None = None
    reason: str | None = None
    quota_key: str | None = None
    quota_pause: str | None = None
    policy: ModelPolicyCapacity | None = None


class AdmissionCycleRequest(ClaimOwner):
    sequence: int = Field(gt=0, le=POSTGRES_BIGINT_MAX, strict=True)
    snapshot_captured_at: _WireDatetime
    attempts: list[ClaimAttempt]
    finishes: list[ClaimFinish]
    outcomes: list[ClaimOutcome] = Field(default_factory=list, max_length=1000)
    outcomes_complete: bool = True
    model_keys: list[str] = Field(default_factory=list)


class AdmissionCycleResponse(BaseModel):
    sequence: int
    policies: dict[str, ModelPolicyCapacity | None]
    outcomes_applied: bool = False


class PolicyErrorResponse(BaseModel):
    detail: str


class PolicyValidationError(BaseModel):
    loc: tuple[str | int, ...]
    msg: str
    type: str


class PolicyInvalidRequestResponse(BaseModel):
    detail: list[PolicyValidationError]
