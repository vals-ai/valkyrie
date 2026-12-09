from __future__ import annotations
from typing import Annotated, Any
from pydantic import BaseModel, ConfigDict, Field
from . import datasets, runs as runs_1
from valkyrie.sdk.models._base import ResponseModel, UTCDateTime
from enum import Enum
from uuid import UUID


class LaunchBenchmark(BaseModel):
    """A benchmark, or a dataset, that a launch runs."""

    benchmark_name: str
    dataset: str | None = None
    dataset_version: Annotated[str | None, Field(max_length=1024, min_length=1)] = None
    dataset_ref: datasets.HostedDataset | datasets.LocalDataset | None = None


type Model = Annotated[str, Field(min_length=1)]


class LaunchOutcome(str, Enum):
    """Whether a launched run started, already existed, or failed to start."""

    STARTED = "started"
    EXISTING = "existing"
    FAILED = "failed"


class RunGroupResponse(ResponseModel):
    """A run group with its run counts by status and its cost."""

    id: UUID
    name: str
    project_id: UUID
    created_by_email: str | None
    created_at: UTCDateTime
    archived_at: UTCDateTime | None
    status: runs_1.BenchmarkStatus | None
    run_count: int
    variant_count: int
    status_counts: dict[runs_1.BenchmarkStatus, int]
    cost_usd: float
    model_spend_available: bool
    benchmarks: list[str]
    models: list[str]


class RunGroupsResponse(ResponseModel):
    """A page of run groups and the total that match the filters."""

    groups: list[RunGroupResponse]
    total_count: int


class RunVariantRun(ResponseModel):
    """One trial in a run group variant, with its status and final score."""

    id: UUID
    status: runs_1.BenchmarkStatus
    final_score: float | None


class RunVariantResponse(ResponseModel):
    """One configuration in a run group, with its trials, score mean and standard error, and cost."""

    id: UUID
    benchmark_name: str
    dataset: str | None
    dataset_version: str | None
    agent_name: str
    agent_release_id: str | None
    model: str | None
    settings: dict[str, Any]
    runs: list[RunVariantRun]
    status_counts: dict[runs_1.BenchmarkStatus, int]
    scored_trials: int
    score_mean: float | None
    score_stderr: float | None
    cost_usd: float


class RunGroupDetailResponse(RunGroupResponse):
    """A run group with each of its variants."""

    variants: list[RunVariantResponse]
    error_count: Annotated[
        int | None,
        Field(
            description="Number of distinct error signatures before the list limit. None when the server omits the count.",
            ge=0,
        ),
    ] = None
    long_running_count: Annotated[
        int | None,
        Field(
            description="Number of active tasks over their phase p90 before the list limit. None when the server omits the count.",
            ge=0,
        ),
    ] = None


class RunGroupError(ResponseModel):
    """Task errors in a run group that share one signature."""

    signature: str
    message: str
    phase: runs_1.FailurePhase | None
    category: runs_1.FailureCategory | None
    task_count: int
    run_count: int
    occurrences: int
    first_seen: UTCDateTime
    last_seen: UTCDateTime


class RunGroupErrorsResponse(ResponseModel):
    """A run group's errors, most frequent first."""

    errors: list[RunGroupError]


class LongRunningTask(ResponseModel):
    """An active task whose current phase is past its usual p90 duration."""

    run_id: UUID
    task_id: str
    benchmark_name: str
    phase: runs_1.FailurePhase
    phase_age_seconds: float
    usual_p50_seconds: float
    usual_p90_seconds: float


class LongRunningTasksResponse(ResponseModel):
    """A run group's long-running tasks, slowest first."""

    tasks: list[LongRunningTask]


class RunActionResult(ResponseModel):
    """Whether a group action succeeded for one run."""

    run_id: UUID
    ok: bool
    detail: str | None = None


class RunGroupActionResponse(ResponseModel):
    """The result of a group action for each run it reached."""

    runs: list[RunActionResult]


class RunGroupLaunchRequest(BaseModel):
    """Runs to start in a group: `run` repeated `repeats` times for each benchmark and model."""

    model_config = ConfigDict(
        extra="forbid",
    )
    launch_id: UUID
    run: runs_1.StartBenchmarkRequest
    benchmarks: Annotated[list[LaunchBenchmark], Field(validate_default=True)] = []
    models: list[Model] = []
    repeats: Annotated[int, Field(ge=1)] = 1


class NewRunGroupRequest(RunGroupLaunchRequest):
    """A named group and the first launch of runs into it."""

    model_config = ConfigDict(
        extra="forbid",
    )
    name: Annotated[str, Field(min_length=1)]


class LaunchedRun(ResponseModel):
    """One run of a launch with its trial number and outcome."""

    run_id: UUID
    benchmark_name: str
    model: str | None
    trial: int
    outcome: LaunchOutcome
    variant_id: UUID | None = None
    error: str | None = None
    start: runs_1.StartBenchmarkResponse | None = None


class RunGroupLaunchResponse(ResponseModel):
    """A run group and the outcome of each run a launch asked for."""

    group: RunGroupResponse
    runs: list[LaunchedRun]
