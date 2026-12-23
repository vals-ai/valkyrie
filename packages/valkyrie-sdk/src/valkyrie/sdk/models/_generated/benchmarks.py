from __future__ import annotations
from valkyrie.sdk.models._base import ResponseModel, UTCDateTime
from uuid import UUID
from . import runs
from typing import Annotated, Any
from pydantic import Field


class TaskArtifactsResponse(ResponseModel):
    """Temporary artifact and log links for one task."""

    cloudwatch_url: str | None
    agent_output_url: str | None
    agent_output_expires_in: int | None
    agent_output_zip_url: str | None = None
    agent_output_zip_expires_in: int | None = None


class TaskBreakdown(ResponseModel):
    """Per-task runtime and generation accounting metadata."""

    sandbox_build_duration: float | None
    agent_run_duration: float | None
    evaluation_run_duration: float | None
    sandbox_run_duration: float | None
    accounting_id: str | None
    base_generation_allowance_seconds: float | None
    cumulative_time_credit_cap_seconds: float | None
    external_service_overhead_seconds: float | None
    external_service_credit_applied_seconds: float | None
    external_service_credit_revision: int | None
    generation_elapsed_seconds: float | None


class BenchmarkStatusEntry(ResponseModel):
    """Lightweight status and task counts for one run."""

    id: UUID
    status: runs.BenchmarkStatus
    finished_at: UTCDateTime | None
    total_tasks: int
    executor_release_id: str | None = None
    current_execution_release_id: str | None = None
    executor_artifact_digest: str | None = None
    executor_protocol_version: str | None = None
    finished_tasks: int
    task_state_counts: dict[str, int] = {}
    admission_wait_reason: str | None = None


class BenchmarkStatusResponse(ResponseModel):
    """Status entries returned for a group of runs."""

    entries: list[BenchmarkStatusEntry]


class SingleBenchmarkResponse(ResponseModel):
    """Hosted run detail used by benchmark inspection views."""

    id: UUID
    name: str
    agent_name: str
    model: str | None
    executor_release_id: str | None = None
    current_execution_release_id: str | None = None
    executor_artifact_digest: str | None = None
    executor_protocol_version: str | None = None
    started_at: UTCDateTime
    finished_at: UTCDateTime | None
    status: runs.BenchmarkStatus
    total_tasks: int
    finished_tasks: int
    task_state_counts: dict[str, int] = {}
    started_by_email: str | None = None
    final_score: float | None = None
    error_message: str | None = None
    admission_wait_reason: str | None = None
    cloudwatch_url: str | None = None
    s3_bucket_url: str | None = None
    storage_bucket: str | None = None


class SingleTaskResponse(ResponseModel):
    """Detailed state and evaluation output for one task."""

    id: UUID
    task_id: str
    status: runs.TaskStatus
    started_at: UTCDateTime
    finished_at: UTCDateTime | None
    last_log_at: UTCDateTime | None = None
    error_message: str | None
    failure_category: runs.FailureCategory | None = None
    failure_phase: runs.FailurePhase | None = None
    admission_wait_reason: str | None = None
    agent_caused_exit_reason: str | None
    reward: Annotated[
        float | None,
        Field(description="Headline reward from a finished task's latest evaluation."),
    ] = None
    score: float | None = None
    execution_outcome: runs.ExecutionOutcome | None = None
    grading_outcome: runs.GradingOutcome | None = None
    task_breakdown: TaskBreakdown | None = None
    evaluation_result: dict[str, Any] | None


class TaskSummary(ResponseModel):
    """Summary information for one task in a paginated run."""

    id: UUID
    task_id: str
    status: runs.TaskStatus
    started_at: UTCDateTime
    finished_at: UTCDateTime | None
    last_log_at: UTCDateTime | None = None
    error_message: str | None = None
    failure_category: runs.FailureCategory | None = None
    failure_phase: runs.FailurePhase | None = None
    admission_wait_reason: str | None = None
    agent_caused_exit_reason: str | None = None
    reward: Annotated[
        float | None,
        Field(description="Headline reward from a finished task's latest evaluation."),
    ] = None
    score: float | None = None
    execution_outcome: runs.ExecutionOutcome | None = None
    grading_outcome: runs.GradingOutcome | None = None
    task_breakdown: TaskBreakdown | None = None


class TasksResponse(ResponseModel):
    """Paginated task summaries for one run."""

    tasks: list[TaskSummary]
    total_count: int
    solved_count: Annotated[int, Field(description="Tasks in the run whose headline reward is 1 or more.")] = 0
    unsolved_count: Annotated[int, Field(description="Tasks in the run whose headline reward is below 1.")] = 0
    score_stderr: Annotated[
        float | None,
        Field(
            description="Standard error of a final score that is the mean headline reward, counting unscored tasks as 0."
        ),
    ] = None
    issue_counts: dict[runs.TaskIssue, int] = {}


class TaskErrorEvent(ResponseModel):
    """One task failure and whether Valkyrie scheduled an automatic retry."""

    id: UUID
    task_id: str
    task_status: Annotated[
        runs.TaskStatus,
        Field(description="Current task status, even if the task recovered after this error."),
    ]
    attempt_id: Annotated[
        str | None,
        Field(description="Task attempt ID, shared by grading retries on the same attempt."),
    ]
    created_at: UTCDateTime
    retry_scheduled: bool
    failed_attempt_number: int | None
    error_type: str | None
    cause_code: str | None
    phase: runs.FailurePhase | None
    category: runs.FailureCategory | None


class RunErrorHistoryPage(ResponseModel):
    """One page of task failures for a run, oldest first. `next_offset` is `None` on the last page."""

    benchmark_id: UUID
    status: runs.BenchmarkStatus
    events: list[TaskErrorEvent]
    next_offset: int | None
