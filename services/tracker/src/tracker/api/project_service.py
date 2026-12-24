import base64
import binascii
import hmac
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from collections import Counter
from itertools import groupby
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from pydantic import AwareDatetime, BaseModel, BeforeValidator, Field, PlainSerializer, TypeAdapter, ValidationError

import tracker.config as config
from tracker.domain import BenchmarkStatus, TaskStatus
from tracker.repositories.benchmark import BenchmarkRepositoryDependency, TaskFact
from tracker.repositories.cost import CostRepository, CostRepositoryDependency
from tracker.repositories.project import ProjectRepositoryDependency
from tracker.services.costs import as_utc
from tracker.services.results import InvalidCursorError, decode_cursor, encode_cursor
from tracker.services.wallet.bill import bill_cost_rows
from tracker.services.wallet.price import Part, markup
from tracker.types import ErrorMessage

RUN_FEED_SETTLE_TIME = timedelta(minutes=5)


def project_service_caller(request: Request, authorization: Annotated[str, Header()] = "") -> None:
    tokens = [config.PROJECT_SERVICE_TOKEN, config.USAGE_FEED_TOKEN if request.method == "GET" else ""]
    if not any(token and hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode()) for token in tokens):
        raise HTTPException(status_code=401, detail="Invalid project service token")


router = APIRouter(prefix="/project-service", include_in_schema=False, dependencies=[Depends(project_service_caller)])


def project_service_environment(environment: Annotated[str, Query()]) -> str:
    if environment != config.VALKYRIE_STAGE:
        raise HTTPException(status_code=409, detail=f"This Tracker serves {config.VALKYRIE_STAGE!r}")
    return environment


class ProjectRunCost(BaseModel):
    run_id: UUID
    cost_usd: float
    by_type: dict[str, float]


class ProjectRunCostsResponse(BaseModel):
    org_id: UUID
    project_id: UUID
    environment: str
    runs: list[ProjectRunCost]


@router.get(
    "/orgs/{org_id}/projects/{project_id}/run-costs",
    description="List the org's runs whose newest project link is this project, with each run's all-time counted dollars, in total and by cost type. "
    "Returns 409 when `environment` is not the one this Tracker serves.",
)
def project_run_costs(
    org_id: UUID,
    project_id: UUID,
    environment: Annotated[str, Depends(project_service_environment)],
    repository: CostRepositoryDependency,
) -> ProjectRunCostsResponse:
    return ProjectRunCostsResponse(
        org_id=org_id,
        project_id=project_id,
        environment=environment,
        runs=[
            ProjectRunCost(
                run_id=run_id,
                cost_usd=sum(row.cost_usd for row in rows),
                by_type={row.cost_type: row.cost_usd for row in rows if row.cost_type is not None},
            )
            for run_id, rows in groupby(repository.project_run_costs(org_id, project_id), key=lambda row: row.run_id)
            for rows in [list(rows)]
        ],
    )


_BUDGET_TRIPLES = TypeAdapter(
    list[tuple[UUID, UUID, Annotated[AwareDatetime, BeforeValidator(datetime.fromisoformat)]]]
)
BudgetSpendAmount = Annotated[Decimal, PlainSerializer(lambda amount: format(amount, "f"), return_type=str)]


def _budget_starts(
    project_entries: Annotated[list[str], Query(alias="p", max_length=100)] = [],
) -> dict[UUID, tuple[UUID, datetime]]:
    try:
        triples = _BUDGET_TRIPLES.validate_python([entry.split(",") for entry in project_entries])
    except ValidationError as error:
        raise HTTPException(
            status_code=422, detail="Each p must be a project ID, org ID and timezone-aware ISO date-time"
        ) from error
    starts = {project: (org, since) for project, org, since in triples}
    if len(starts) != len(triples):
        raise HTTPException(status_code=422, detail="Each project ID must appear only once")
    return starts


@router.get(
    "/budget-spend",
    dependencies=[Depends(project_service_environment)],
    description="Return sandbox and search spend as decimal strings for up to 100 projects. "
    "Each `p` is `<project_id>,<org_id>,<since>`. Return zero for any project with no matching spend in that org.",
)
def project_budget_spend(
    starts: Annotated[dict[UUID, tuple[UUID, datetime]], Depends(_budget_starts)],
    repository: CostRepositoryDependency,
) -> dict[UUID, BudgetSpendAmount]:
    return repository.project_budget_spend(starts)


class LinkedRunsRequest(BaseModel):
    run_ids: list[str] = Field(max_length=10000)


class LinkedRunsResponse(BaseModel):
    org_id: UUID
    run_ids: list[UUID]


@router.get(
    "/orgs/{org_id}/linked-runs",
    dependencies=[Depends(project_service_caller)],
    description="Return which of up to 128 run IDs belong to the org and are linked to a project.",
)
def linked_runs(
    org_id: UUID, run_ids: Annotated[list[str], Query(max_length=128)], repository: CostRepositoryDependency
) -> LinkedRunsResponse:
    return _linked_runs(org_id, run_ids, repository)


@router.post(
    "/orgs/{org_id}/linked-runs",
    description="Return which of the given run IDs belong to the org and are linked to any project. "
    "IDs that are not UUIDs are never linked.",
)
def legacy_linked_runs(
    org_id: UUID, body: LinkedRunsRequest, repository: CostRepositoryDependency
) -> LinkedRunsResponse:
    return _linked_runs(org_id, body.run_ids, repository)


def _linked_runs(org_id: UUID, run_ids: list[str], repository: CostRepository) -> LinkedRunsResponse:
    candidates: list[UUID] = []
    for run_id in run_ids:
        try:
            candidates.append(UUID(run_id))
        except ValueError:
            continue
    return LinkedRunsResponse(org_id=org_id, run_ids=repository.linked_run_ids(org_id, candidates))


def _feed_cursor(after: str | None) -> tuple[datetime, UUID] | None:
    if not after:
        return None
    try:
        return decode_cursor(after)
    except InvalidCursorError as error:
        raise HTTPException(status_code=400, detail="Invalid cursor") from error


def _encode_unmatched_cursor(updated_at: datetime, org_id: UUID, secret_name: str, hour: datetime) -> str:
    payload = json.dumps(
        {
            "updated_at": as_utc(updated_at).isoformat(),
            "org_id": str(org_id),
            "secret_name": secret_name,
            "hour": as_utc(hour).isoformat(),
        }
    )
    return base64.urlsafe_b64encode(payload.encode()).decode().rstrip("=")


def _decode_unmatched_cursor(after: str | None) -> tuple[datetime, UUID, str, datetime] | None:
    if not after:
        return None
    try:
        padded = after + "=" * (-len(after) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded))
        return (
            datetime.fromisoformat(data["updated_at"]),
            UUID(data["org_id"]),
            str(data["secret_name"]),
            datetime.fromisoformat(data["hour"]),
        )
    except (binascii.Error, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
        raise HTTPException(status_code=400, detail="Invalid cursor") from error


class RunProjectRow(BaseModel):
    run_id: UUID
    project_id: UUID | None
    group_id: UUID | None
    benchmark: str
    agent: str | None
    member: str | None
    updated_at: datetime
    started_at: datetime
    finished_at: datetime | None


class RunProjectsPage(BaseModel):
    runs: list[RunProjectRow]
    next: str | None


@router.get(
    "/run-projects",
    description="List every run's project ID, group ID, benchmark, agent, and starter in `updated_at` and `run_id` order after `after`. "
    "A run's `updated_at` is its newest project link or its start.",
    responses={400: {"model": ErrorMessage, "description": "The `after` cursor is not one this route returned."}},
)
def run_projects(
    repository: BenchmarkRepositoryDependency,
    after: str | None = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
) -> RunProjectsPage:
    rows = repository.project_changes(_feed_cursor(after), datetime.now(UTC) - RUN_FEED_SETTLE_TIME, limit)
    return RunProjectsPage(
        runs=[
            RunProjectRow(
                run_id=row.run_id,
                project_id=row.project_id,
                group_id=row.group_id,
                benchmark=row.benchmark,
                agent=row.agent,
                member=row.member,
                updated_at=as_utc(row.updated_at),
                started_at=as_utc(row.started_at),
                finished_at=row.finished_at and as_utc(row.finished_at),
            )
            for row in rows
        ],
        next=encode_cursor(rows[-1].updated_at, rows[-1].run_id) if rows else after,
    )


class RunFactRow(BaseModel):
    run_id: UUID
    org_id: UUID
    project_id: UUID | None
    member: str | None
    agent: str | None
    model: str | None
    dataset: str | None
    status: BenchmarkStatus
    started_at: datetime
    finished_at: datetime | None
    updated_at: datetime
    tasks_total: int


class RunFactsPage(BaseModel):
    runs: list[RunFactRow]
    next: str | None


@router.get(
    "/run-facts",
    description="List every run's analytics dimensions, status, and task count in `updated_at` and `run_id` order after `after`. "
    "A run's `updated_at` is its newest project link, finish, or start.",
    responses={400: {"model": ErrorMessage, "description": "The `after` cursor is not one this route returned."}},
)
def run_facts(
    repository: BenchmarkRepositoryDependency,
    after: str | None = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
) -> RunFactsPage:
    rows = repository.run_fact_changes(_feed_cursor(after), datetime.now(UTC) - RUN_FEED_SETTLE_TIME, limit)
    return RunFactsPage(
        runs=[
            RunFactRow(
                run_id=row.run_id,
                org_id=row.org_id,
                project_id=row.project_id,
                member=row.member,
                agent=row.agent,
                model=row.model,
                dataset=row.dataset,
                status=row.status,
                started_at=as_utc(row.started_at),
                finished_at=row.finished_at and as_utc(row.finished_at),
                updated_at=as_utc(row.updated_at),
                tasks_total=row.tasks_total,
            )
            for row in rows
        ],
        next=encode_cursor(rows[-1].updated_at, rows[-1].run_id) if rows else after,
    )


class TaskFactRow(BaseModel):
    task_id: UUID
    run_id: UUID
    org_id: UUID
    status: TaskStatus
    failure_cause: str | None
    failed_attempts_by_cause: dict[str, int]
    attempts: int
    failed_attempts: int
    queued_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    turnaround_seconds: float | None
    updated_at: datetime


class TaskFactsPage(BaseModel):
    tasks: list[TaskFactRow]
    next: str | None


def _task_fact_row(row: TaskFact) -> TaskFactRow:
    failed = len(row.failed_attempt_causes)
    started_at = as_utc(row.started_at)
    finished_at = row.finished_at and as_utc(row.finished_at)
    return TaskFactRow(
        task_id=row.task_id,
        run_id=row.run_id,
        org_id=row.org_id,
        status=row.status,
        failure_cause=row.failed_attempt_causes[-1] if failed else None,
        failed_attempts_by_cause=dict(Counter(row.failed_attempt_causes)),
        attempts=max(failed if row.status == TaskStatus.ERROR else failed + 1, 1),
        failed_attempts=failed,
        queued_at=started_at,
        started_at=started_at,
        finished_at=finished_at,
        turnaround_seconds=(finished_at - started_at).total_seconds()
        if finished_at and row.status == TaskStatus.FINISHED
        else None,
        updated_at=as_utc(row.updated_at),
    )


@router.get(
    "/task-facts",
    description="List every task's latest status, failed attempts, and timing in `updated_at` and task ID order after `after`. "
    "A task's `updated_at` is its newest attempt start, status change, or finish.",
    responses={400: {"model": ErrorMessage, "description": "The `after` cursor is not one this route returned."}},
)
def task_facts(
    repository: BenchmarkRepositoryDependency,
    after: str | None = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
) -> TaskFactsPage:
    rows = repository.task_fact_changes(_feed_cursor(after), datetime.now(UTC) - RUN_FEED_SETTLE_TIME, limit)
    return TaskFactsPage(
        tasks=[_task_fact_row(row) for row in rows],
        next=encode_cursor(rows[-1].updated_at, rows[-1].task_id) if rows else after,
    )


class RunCostItem(BaseModel):
    id: UUID
    cost_type: str
    provider: str
    resource: str | None
    amount_usd: float
    billed_usd: float
    quantity: float | None
    unit: str | None
    placed_at: datetime


class RunCostsEntry(BaseModel):
    run_id: UUID
    org_id: UUID
    updated_at: datetime
    costs: list[RunCostItem]


class RunCostsPage(BaseModel):
    runs: list[RunCostsEntry]
    next: str | None


class BillingMarkups(BaseModel):
    markup_percent: dict[Part, float]


@router.get(
    "/billing-markups",
    description="Return the customer markup percent for each pricing part. A part with no configured markup is 0.",
)
def billing_markups() -> BillingMarkups:
    rates = markup()
    return BillingMarkups(markup_percent={part: float(rates.get(part, Decimal(0)) * 100) for part in Part})


@router.get(
    "/run-costs",
    description="List each changed run's current counted costs in `updated_at` and `run_id` order after `after`. "
    "A run's `updated_at` is its newest cost row or run update. `billed_usd` is the customer charge.",
    responses={400: {"model": ErrorMessage, "description": "The `after` cursor is not one this route returned."}},
)
def run_costs(
    repository: CostRepositoryDependency,
    after: str | None = None,
    limit: Annotated[int, Query(ge=1, le=2000)] = 500,
) -> RunCostsPage:
    changes = repository.cost_changes(_feed_cursor(after), datetime.now(UTC) - RUN_FEED_SETTLE_TIME, limit)
    billed = bill_cost_rows(repository, list(dict.fromkeys(row.run_id for row in changes)))
    entries = [
        RunCostsEntry(
            run_id=run_id,
            org_id=group[0].org_id,
            updated_at=as_utc(group[0].updated_at),
            costs=[
                RunCostItem(
                    id=row.id,
                    cost_type=row.cost_type,
                    provider=row.provider,
                    resource=row.resource,
                    amount_usd=row.amount_usd,
                    billed_usd=float(billed[row.id]),
                    quantity=row.quantity,
                    unit=row.unit,
                    placed_at=as_utc(row.placed_at),
                )
                for row in group
            ],
        )
        for run_id, rows in groupby(changes, key=lambda row: row.run_id)
        for group in [list(rows)]
    ]
    return RunCostsPage(
        runs=entries,
        next=encode_cursor(entries[-1].updated_at, entries[-1].run_id) if entries else after,
    )


class UnmatchedSandboxCostRow(BaseModel):
    org_id: UUID
    secret_name: str
    provider: str
    hour: datetime
    amount_usd: float
    sandboxes: int
    unpriced_sandboxes: int
    updated_at: datetime


class UnmatchedSandboxCostsPage(BaseModel):
    rows: list[UnmatchedSandboxCostRow]
    next: str | None


@router.get(
    "/unmatched-sandbox-costs",
    description="List unmatched sandbox cost rows in `updated_at`, `org_id`, `secret_name`, and `hour` order after `after`.",
    responses={400: {"model": ErrorMessage, "description": "The `after` cursor is not one this route returned."}},
)
def unmatched_sandbox_costs(
    repository: CostRepositoryDependency,
    after: str | None = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
) -> UnmatchedSandboxCostsPage:
    rows = repository.unmatched_cost_changes(
        _decode_unmatched_cursor(after), datetime.now(UTC) - RUN_FEED_SETTLE_TIME, limit
    )
    return UnmatchedSandboxCostsPage(
        rows=[
            UnmatchedSandboxCostRow(
                org_id=row.org_id,
                secret_name=row.secret_name,
                provider=row.provider,
                hour=as_utc(row.hour),
                amount_usd=row.amount_usd,
                sandboxes=row.sandboxes,
                unpriced_sandboxes=row.unpriced_sandboxes,
                updated_at=as_utc(row.updated_at),
            )
            for row in rows
        ],
        next=(
            _encode_unmatched_cursor(rows[-1].updated_at, rows[-1].org_id, rows[-1].secret_name, rows[-1].hour)
            if rows
            else after
        ),
    )


class CatalogProject(BaseModel):
    id: UUID
    org_id: UUID
    handle: str
    name: str
    spend_type: str
    created_at: datetime
    archived_at: datetime | None
    deleted_at: datetime | None
    limit_dollars: Decimal | None
    budget_started_at: AwareDatetime | None
    spend_usd: Decimal | None = None


class ProjectCatalog(BaseModel):
    projects: list[CatalogProject]


@router.get(
    "/projects",
    response_model_exclude_unset=True,
    description="List every project in every org with its org ID, handle and name, archived and deleted ones included. "
    "Opt in to budget spend for nondeleted projects with limits.",
    responses={503: {"model": ErrorMessage, "description": "The project service is unavailable."}},
)
def project_catalog(repository: ProjectRepositoryDependency, include_spend: bool = False) -> ProjectCatalog:
    return ProjectCatalog(projects=[CatalogProject.model_validate(row) for row in repository.catalog(include_spend)])
