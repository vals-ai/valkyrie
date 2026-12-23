from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from tracker.api.dependencies import RunBenchmarkDependency
from tracker.api.parsing import parse_csv
from tracker.api.single_task import summarize_task
from tracker.auth.identity import get_current_org
from tracker.aws.cloudwatch_logs import CloudWatchBenchmarkLogLocations
from tracker.aws.resolver import resolve_run_metadata_aws_runtime
from tracker.aws.s3 import create_benchmark_url
from tracker.database.models import Org
from tracker.domain import (
    ExecutionOutcome,
    FailureCategory,
    GradingOutcome,
    TaskIssue,
    TaskStatus,
    count_finished_tasks,
)
from tracker.repositories.benchmark import BenchmarkRepositoryDependency, TaskSort
from tracker.repositories.cost import CostRepositoryDependency
from tracker.repositories.model_budget import ModelBudgetRepositoryDependency
from tracker.services.costs import RunCosts, run_spend
from tracker.services.results import run_admission_waits
from tracker.types import (
    OrgContext,
    RunErrorHistoryPage,
    SingleBenchmarkResponse,
    TasksResponse,
)

router = APIRouter(prefix="/benchmarks")


@router.get(
    "/{benchmark_id}",
    response_model=SingleBenchmarkResponse,
    description="Return a run with its task counts and final score.",
)
async def get_single_benchmark(
    benchmark: RunBenchmarkDependency,
    request: Request,
    repository: BenchmarkRepositoryDependency,
    policies: ModelBudgetRepositoryDependency,
    org: Org = Depends(get_current_org),
) -> SingleBenchmarkResponse:
    task_state_counts = repository.task_state_counts([benchmark.id]).get(benchmark.id, {})

    cloudwatch_url: str | None = None
    s3_bucket_url: str | None = None
    storage_bucket: str | None = None
    if benchmark.arguments.environment == "local":
        cloudwatch_url = str(request.url_for("get_logs", benchmark_id=benchmark.id))
        s3_bucket_url = str(request.url_for("list_run_artifacts", benchmark_id=benchmark.id))
    else:
        aws_runtime = resolve_run_metadata_aws_runtime(
            properties=benchmark.arguments.properties,
            org=OrgContext(id=org.id, name=org.name, storage_key=org.storage_key),
        )
        if aws_runtime:
            aws_resources = aws_runtime.resources
            s3_bucket_url = create_benchmark_url(str(benchmark.id), aws_resources)
            storage_bucket = aws_resources.s3_bucket
            if aws_resources.log_group:
                cloudwatch_url = CloudWatchBenchmarkLogLocations(aws_resources).benchmark_location(str(benchmark.id))

    return SingleBenchmarkResponse(
        id=benchmark.id,
        name=benchmark.name,
        agent_name=benchmark.arguments.contract.name,
        model=benchmark.arguments.contract.model,
        executor_release_id=benchmark.executor_release_id,
        current_execution_release_id=benchmark.current_execution_release_id,
        executor_artifact_digest=benchmark.executor_artifact_digest,
        executor_protocol_version=benchmark.executor_protocol_version,
        started_at=benchmark.started_at,
        finished_at=benchmark.finished_at,
        status=benchmark.status,
        total_tasks=sum(task_state_counts.values()),
        finished_tasks=count_finished_tasks(task_state_counts),
        task_state_counts={status.value: count for status, count in task_state_counts.items()},
        started_by_email=benchmark.started_by_email,
        final_score=repository.final_score(benchmark),
        error_message=benchmark.error_message,
        admission_wait_reason=run_admission_waits([benchmark], repository, policies).get(benchmark.id, (0, None))[1],
        cloudwatch_url=cloudwatch_url,
        s3_bucket_url=s3_bucket_url,
        storage_bucket=storage_bucket,
    )


@router.get(
    "/{benchmark_id}/costs",
    response_model=RunCosts,
    description=(
        "Return a run's counted dollars in total and per cost type.\n"
        "\n"
        "`resources` splits each cost type by provider, resource and unit, with the summed quantity.\n"
        "\n"
        "Model spend comes from the model Gateway as the `model` cost type.\n"
        "\n"
        "When the Gateway is unavailable, model spend is left out and `model_spend_available` is false.\n"
        "\n"
        "`model_through` is the time the Gateway's usage data runs to."
    ),
)
async def get_benchmark_costs(benchmark: RunBenchmarkDependency, costs: CostRepositoryDependency) -> RunCosts:
    return await run_spend(costs, benchmark.id)


@router.get(
    "/{benchmark_id}/error-history",
    response_model=RunErrorHistoryPage,
    description="List a run's recorded task failures, oldest first, even for tasks that later succeeded.",
)
def get_run_error_history(
    benchmark: RunBenchmarkDependency,
    repository: BenchmarkRepositoryDependency,
    limit: int = Query(default=500, ge=1, le=500),
    offset: int = Query(default=0, ge=0, le=2**63 - 1),
) -> RunErrorHistoryPage:
    events = repository.task_error_history(benchmark, limit + 1, offset)
    return RunErrorHistoryPage(
        benchmark_id=benchmark.id,
        status=benchmark.status,
        events=events[:limit],
        next_offset=offset + limit if len(events) > limit else None,
    )


@router.get(
    "/{benchmark_id}/tasks",
    response_model=TasksResponse,
    description=(
        "List a run's tasks a page at a time, filtered by status or task ID.\n"
        "\n"
        "sort=status desc puts errors first. The default order is newest started first.\n"
        "\n"
        "`outcome` keeps solved tasks with a headline reward of 1 or more, unsolved ones below 1, or unscored ones.\n"
        "\n"
        "Returns 422 when `status` names an unknown task status."
    ),
)
def get_benchmark_tasks(
    benchmark: RunBenchmarkDependency,
    repository: BenchmarkRepositoryDependency,
    status: str = Query(default=""),
    task_id_search: str | None = None,
    sort: TaskSort = Query(default="started_at"),
    sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0, le=2**63 - 1),
    outcome: Literal["solved", "unsolved", "unscored"] | None = Query(default=None),
    issue: TaskIssue | None = Query(default=None),
    org: Org = Depends(get_current_org),
) -> TasksResponse:
    try:
        statuses = parse_csv(status, TaskStatus)
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    solved: set[str] = set()
    unsolved: set[str] = set()
    issues: dict[TaskIssue, set[str]] = {key: set() for key in TaskIssue}
    for result in repository.task_outcomes(org.id, benchmark.id):
        task_id = result.task_id
        if result.reward is not None:
            (solved if result.reward >= 1 else unsolved).add(task_id)
        if result.execution_outcome == ExecutionOutcome.TIMEOUT:
            issues[TaskIssue.TIMED_OUT].add(task_id)
            if result.grading_outcome == GradingOutcome.GRADED:
                issues[TaskIssue.TIMED_OUT_GRADED].add(task_id)
        elif result.execution_outcome == ExecutionOutcome.OS_KILLED:
            issues[TaskIssue.KILLED].add(task_id)
        if result.grading_outcome == GradingOutcome.FAILED:
            issues[TaskIssue.GRADING_FAILED].add(task_id)
        if result.failure_category == FailureCategory.INFRASTRUCTURE:
            issues[TaskIssue.INFRASTRUCTURE].add(task_id)

    task_ids = {"solved": solved, "unsolved": unsolved}.get(outcome) if outcome else None
    if issue is not None:
        task_ids = issues[issue] if task_ids is None else task_ids & issues[issue]
    rows, total = repository.page_tasks(
        org.id,
        benchmark.id,
        statuses,
        task_id_search,
        sort,
        sort_dir,
        limit,
        offset,
        task_ids,
        solved | unsolved if outcome == "unscored" else (),
    )

    return TasksResponse(
        tasks=[summarize_task(row) for row in rows],
        total_count=total,
        solved_count=len(solved),
        unsolved_count=len(unsolved),
        score_stderr=repository.final_score_stderr(benchmark),
        issue_counts={key: len(ids) for key, ids in issues.items()},
    )
