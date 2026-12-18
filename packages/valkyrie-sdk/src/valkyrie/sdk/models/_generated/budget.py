from __future__ import annotations
from valkyrie.sdk.models._base import ResponseModel
from typing import Annotated
from pydantic import BaseModel, ConfigDict, Field
from datetime import datetime


class BudgetGatewayPolicy(ResponseModel):
    tpm: int | None
    count_cache_reads: bool


class BudgetPolicySettings(ResponseModel):
    enabled: bool
    tpm: int | None
    target: float = 0.7
    count_cache_reads: bool | None
    estimator: str = "trained"
    running_estimator: str | None = None
    pacing_share: float = 0.5
    pacing_refill_seconds: int = 300


class BudgetPolicyUpdate(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
    )
    enabled: bool | None = None
    tpm: Annotated[int | None, Field(gt=0, le=9223372036854775807)] = None
    target: Annotated[float | None, Field(gt=0.0, le=1.0)] = None
    count_cache_reads: bool | None = None
    estimator: Annotated[
        str | None,
        Field(max_length=80, pattern="^(trained|[a-z][a-z0-9_-]*[-_]v[1-9][0-9]*)$"),
    ] = None
    running_estimator: Annotated[str | None, Field(max_length=80, pattern="^[a-z][a-z0-9_-]*[-_]v[1-9][0-9]*$")] = None
    pacing_share: Annotated[
        float | None,
        Field(
            description="Set the bucket capacity as a fraction of current room.",
            gt=0.0,
            le=1.0,
        ),
    ] = None
    pacing_refill_seconds: Annotated[
        int | None,
        Field(
            description="Set the number of seconds to refill the pacing bucket.",
            gt=0,
            le=86400,
        ),
    ] = None


class BudgetEstimatorScore(ResponseModel):
    estimator: str
    scored_attempts: int
    miss_rate: float


class BudgetModelPolicy(ResponseModel):
    model_key: str
    quota_key: str
    quota_members: list[str]
    pending_quota_changes: dict[str, str]
    registry_observed_at: datetime
    registry_stale: bool | None = None
    registry_policy_invalid: bool
    gateway: BudgetGatewayPolicy | None
    effective: BudgetPolicySettings | None
    used_tpm: int | None
    defaults: BudgetPolicySettings
    overrides: dict[str, bool | int | float | str]
    estimator_available: bool = True
    running_estimator_available: bool | None = None
    estimator_scores: Annotated[list[BudgetEstimatorScore], Field(validate_default=True)] = []


class BudgetModelPolicyDetail(BudgetModelPolicy):
    running_tasks: int
    held_tasks: int
