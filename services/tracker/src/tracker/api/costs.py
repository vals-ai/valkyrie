from __future__ import annotations

from datetime import date, datetime, time
from enum import Enum
from typing import Annotated, Any
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, PlainValidator

from tracker.api.projects import PROJECT_NOT_FOUND
from tracker.auth.identity import get_current_org
from tracker.database.models import Org
from tracker.database.session import database_call
from tracker.domain import SandboxResource
from tracker.exceptions import GatewayUnavailableError
from tracker.logging import get_logger
from tracker.repositories.cost import DAYTONA_PROVIDER, CostRepositoryDependency
from tracker.repositories.project import ProjectRepositoryDependency
from tracker.services.costs import (
    ProjectModelCosts,
    ProjectsModelCosts,
    as_utc,
    project_model_spend,
    projects_model_spend,
)
from tracker.types import ErrorMessage

router = APIRouter(prefix="/costs")
logger = get_logger(__name__)


def _parse_window_bound(value: Any) -> date | datetime:
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(value)
    except ValueError:
        pass
    moment = datetime.fromisoformat(value)
    if moment.tzinfo is None:
        raise ValueError("a datetime bound must carry a timezone, e.g. 2026-10-30T21:00:00Z")
    try:
        moment.astimezone(ZoneInfo("UTC"))
    except OverflowError as exc:
        raise ValueError("datetime bound is out of range") from exc
    return moment


WindowBound = Annotated[date | datetime, PlainValidator(_parse_window_bound, json_schema_input_type=date | datetime)]


def _window_moment(bound: date | datetime) -> datetime:
    utc = ZoneInfo("UTC")
    if isinstance(bound, datetime):
        return bound.astimezone(utc)
    return datetime.combine(bound, time(), tzinfo=utc)


def _window(start: date | datetime, end: date | datetime) -> tuple[datetime, datetime]:
    window_start, window_end = _window_moment(start), _window_moment(end)
    if window_end <= window_start:
        raise HTTPException(status_code=422, detail="end must be after start")
    return window_start, window_end


class EmailCost(BaseModel):
    email: str
    cost_type: str
    provider: str
    amount_usd: float
    run_count: int


class CostsByEmailResponse(BaseModel):
    start: datetime
    end: datetime
    costs: list[EmailCost]


@router.get(
    "/by-email",
    response_model=CostsByEmailResponse,
    description="List each starter's recorded run costs in this organization, per cost type and provider, for runs started in [start, end).",
)
def get_costs_by_email(
    repository: CostRepositoryDependency,
    start: Annotated[
        WindowBound,
        Query(description="First UTC date, or timezone-aware ISO-8601 datetime, whose runs are counted."),
    ],
    end: Annotated[
        WindowBound,
        Query(description="UTC date, or timezone-aware ISO-8601 datetime, at which counting stops (excluded)."),
    ],
    org: Org = Depends(get_current_org),
) -> CostsByEmailResponse:
    window_start, window_end = _window(start, end)
    rows = repository.by_email(org.id, window_start, window_end)
    return CostsByEmailResponse(
        start=window_start,
        end=window_end,
        costs=[EmailCost(**row._asdict()) for row in rows],
    )


class ProjectCostRow(BaseModel):
    month: str
    cost_type: str | None = None
    vendor: str
    spend_type: str | None
    subcategory: str | None
    project_handle: str | None
    project_name: str | None
    customer: str | None
    amount_usd: float
    run_count: int


class ProjectRun(BaseModel):
    project_handle: str | None
    run_id: UUID
    started_at: datetime


class CostsByProjectResponse(BaseModel):
    start: datetime
    end: datetime
    rows: list[ProjectCostRow]
    runs: list[ProjectRun]


def _vendor(provider: str) -> str:
    return provider.title()


@router.get(
    "/by-project",
    response_model=CostsByProjectResponse,
    description=(
        "List recorded run costs per month, cost type, vendor, and project for costs that ended in the `[start, end)`\n"
        "window.\n"
        "\n"
        "A cost is placed in the UTC month it ended. That is its `usage_end`, else its run's `finished_at`, else its run's\n"
        "`started_at`.\n"
        "\n"
        "A cost counts under its run's newest project link. Runs with no project return null project fields.\n"
        "\n"
        "`runs` lists every run alive during the window or holding a cost in it, with its project. Model spend dated in the\n"
        "window can then join to its project whatever day its run started.\n"
        "\n"
        "A run is alive if it started before `end` and finished on or after `start`, or is still in progress or stopping."
    ),
)
def get_costs_by_project(
    repository: CostRepositoryDependency,
    start: Annotated[
        WindowBound,
        Query(description="First UTC date, or timezone-aware ISO-8601 datetime, whose costs and runs are counted."),
    ],
    end: Annotated[
        WindowBound,
        Query(description="UTC date, or timezone-aware ISO-8601 datetime, at which counting stops (excluded)."),
    ],
    org: Org = Depends(get_current_org),
) -> CostsByProjectResponse:
    window_start, window_end = _window(start, end)
    run_rows, cost_rows = repository.by_project(org.id, window_start, window_end)
    grouped: dict[tuple[str, str, str | None, str], dict[str, Any]] = {}
    for cost in cost_rows:
        key = (cost.month, _vendor(cost.provider), cost.handle, cost.cost_type)
        group = grouped.setdefault(key, {"project": cost, "amount_usd": 0.0, "run_count": 0})
        group["amount_usd"] += cost.amount_usd
        group["run_count"] += cost.run_count
    rows = [
        ProjectCostRow(
            month=month,
            cost_type=cost_type,
            vendor=vendor,
            spend_type=getattr(group["project"].spend_type, "value", group["project"].spend_type),
            subcategory=group["project"].subcategory,
            project_handle=handle,
            project_name=group["project"].name,
            customer=group["project"].customer,
            amount_usd=group["amount_usd"],
            run_count=group["run_count"],
        )
        for (month, vendor, handle, cost_type), group in sorted(
            grouped.items(), key=lambda item: (item[0][0], item[0][1], item[0][2] or "", item[0][3])
        )
    ]
    return CostsByProjectResponse(
        start=window_start,
        end=window_end,
        rows=rows,
        runs=[
            ProjectRun(project_handle=row.handle, run_id=row.run_id, started_at=as_utc(row.started_at))
            for row in run_rows
        ],
    )


@router.get(
    "/project-model",
    response_model=ProjectModelCosts,
    description=(
        "Return one project's model spend per UTC month from the model Gateway, for its runs placed in `[start, end)`.\n"
        "\n"
        "A run counts under its newest project link and in the UTC month it finished, or started if it has not finished.\n"
        "\n"
        "`unattributed_usd` is the project key's all-time spend outside any run or on runs with no project.\n"
        "`through` is the time the Gateway's usage data runs to."
    ),
    responses={
        **PROJECT_NOT_FOUND,
        503: {"model": ErrorMessage, "description": "The model Gateway is unavailable."},
    },
)
async def get_project_model_costs(
    repository: CostRepositoryDependency,
    projects: ProjectRepositoryDependency,
    project: Annotated[str, Query(description="Handle of the project whose model spend is returned.")],
    start: Annotated[
        WindowBound,
        Query(description="First UTC date, or timezone-aware ISO-8601 datetime, whose runs are counted."),
    ],
    end: Annotated[
        WindowBound,
        Query(description="UTC date, or timezone-aware ISO-8601 datetime, at which counting stops (excluded)."),
    ],
    org: Org = Depends(get_current_org),
) -> ProjectModelCosts:
    window_start, window_end = _window(start, end)
    try:
        return await project_model_spend(
            repository,
            org.id,
            await database_call(lambda: projects.resolve(org.id, project).id),
            window_start,
            window_end,
        )
    except GatewayUnavailableError as error:
        cause = error.__cause__
        logger.warning(
            "Model Gateway is unavailable: %s status=%s",
            type(cause).__name__,
            cause.response.status_code if isinstance(cause, httpx.HTTPStatusError) else None,
        )
        raise HTTPException(status_code=503, detail="The model Gateway is unavailable") from error


@router.get(
    "/model-by-project",
    response_model=ProjectsModelCosts,
    description=(
        "Return each project's model spend from the model Gateway for its runs placed in `[start, end)`.\n"
        "\n"
        "A run counts under its newest project link when it finished, or started if it has not finished, in the window.\n"
        "`through` is the time the Gateway's usage data runs to."
    ),
    responses={503: {"model": ErrorMessage, "description": "The model Gateway is unavailable."}},
)
async def get_projects_model_costs(
    repository: CostRepositoryDependency,
    start: Annotated[
        WindowBound,
        Query(description="First UTC date, or timezone-aware ISO-8601 datetime, whose runs are counted."),
    ],
    end: Annotated[
        WindowBound,
        Query(description="UTC date, or timezone-aware ISO-8601 datetime, at which counting stops (excluded)."),
    ],
    org: Org = Depends(get_current_org),
) -> ProjectsModelCosts:
    window_start, window_end = _window(start, end)
    try:
        return await projects_model_spend(repository, org.id, window_start, window_end)
    except GatewayUnavailableError as error:
        logger.warning("Model Gateway is unavailable: %s", type(error.__cause__).__name__)
        raise HTTPException(status_code=503, detail="The model Gateway is unavailable") from error


class ProjectDaytonaRow(BaseModel):
    project_id: UUID
    total_usd: float


class ProjectDaytonaResponse(BaseModel):
    start: str
    end: str
    rows: list[ProjectDaytonaRow]


class ProjectSandboxRow(BaseModel):
    project_id: UUID
    provider: str
    total_usd: float


class ProjectSandboxResponse(BaseModel):
    start: str
    end: str
    rows: list[ProjectSandboxRow]


@router.get(
    "/project-daytona",
    response_model=ProjectDaytonaResponse,
    description="List Daytona sandbox charges by each run's newest project link in this organization, for [start, end).",
)
def get_project_daytona_costs(
    repository: CostRepositoryDependency,
    start: Annotated[
        WindowBound,
        Query(description="First UTC date, or timezone-aware ISO-8601 datetime, whose runs are counted."),
    ],
    end: Annotated[
        WindowBound,
        Query(description="UTC date, or timezone-aware ISO-8601 datetime, at which counting stops (excluded)."),
    ],
    org: Org = Depends(get_current_org),
) -> ProjectDaytonaResponse:
    window_start, window_end = _window(start, end)
    rows = repository.project_daytona_totals(org.id, window_start, window_end)
    return ProjectDaytonaResponse(
        start=start.isoformat(),
        end=end.isoformat(),
        rows=[ProjectDaytonaRow(**row._asdict()) for row in rows],
    )


@router.get(
    "/project-sandbox",
    response_model=ProjectSandboxResponse,
    description="List sandbox charges per provider by each run's newest project link in this organization, for [start, end).",
)
def get_project_sandbox_costs(
    repository: CostRepositoryDependency,
    start: Annotated[
        WindowBound,
        Query(description="First UTC date, or timezone-aware ISO-8601 datetime, whose runs are counted."),
    ],
    end: Annotated[
        WindowBound,
        Query(description="UTC date, or timezone-aware ISO-8601 datetime, at which counting stops (excluded)."),
    ],
    org: Org = Depends(get_current_org),
) -> ProjectSandboxResponse:
    window_start, window_end = _window(start, end)
    rows = repository.project_sandbox_totals(org.id, window_start, window_end)
    return ProjectSandboxResponse(
        start=start.isoformat(),
        end=end.isoformat(),
        rows=[ProjectSandboxRow(**row._asdict()) for row in rows],
    )


class DaytonaUnmatchedResponse(BaseModel):
    start: str
    end: str
    total_usd: float
    unpriced_sandboxes: int


@router.get(
    "/daytona-unmatched",
    response_model=DaytonaUnmatchedResponse,
    description=(
        "Sum Daytona usage in this organization's accounts from sandboxes no run recorded, "
        "over the usage hours in [start, end), and count the listed sandboxes that had no price."
    ),
)
def get_daytona_unmatched_costs(
    repository: CostRepositoryDependency,
    start: Annotated[
        WindowBound,
        Query(description="First UTC date, or timezone-aware ISO-8601 datetime, whose usage hours are counted."),
    ],
    end: Annotated[
        WindowBound,
        Query(description="UTC date, or timezone-aware ISO-8601 datetime, at which counting stops (excluded)."),
    ],
    org: Org = Depends(get_current_org),
) -> DaytonaUnmatchedResponse:
    window_start, window_end = _window(start, end)
    total_usd, unpriced_sandboxes = repository.unmatched_usage(org.id, window_start, window_end)
    return DaytonaUnmatchedResponse(
        start=start.isoformat(),
        end=end.isoformat(),
        total_usd=total_usd,
        unpriced_sandboxes=unpriced_sandboxes,
    )


class SandboxRowKind(str, Enum):
    HOURLY = "hourly"
    LIFETIME = "lifetime"


SANDBOX_ROWS_PAGE_SIZE = 5_000
SANDBOX_ROWS_MAX_PAGE_SIZE = 20_000


class SandboxCostEntry(BaseModel):
    source_id: str | None
    resource: SandboxResource | None
    kind: SandboxRowKind
    placed_at: datetime
    amount_usd: float
    usage_end: datetime | None
    run_id: UUID
    project_handle: str | None


class SandboxDayTotal(BaseModel):
    day: date
    hourly_usd: float
    lifetime_usd: float
    total_usd: float


class SandboxCostRowsResponse(BaseModel):
    start: datetime
    end: datetime
    provider: str
    limit: int
    offset: int
    total_rows: int
    rows: list[SandboxCostEntry]
    days: list[SandboxDayTotal]


@router.get(
    "/sandbox-rows",
    response_model=SandboxCostRowsResponse,
    description="Read out every sandbox cost row of one provider in this organization placed in [start, end), with per-UTC-day totals.",
)
def get_sandbox_cost_rows(
    repository: CostRepositoryDependency,
    start: Annotated[
        WindowBound,
        Query(description="First UTC date, or timezone-aware ISO-8601 datetime, whose costs are listed."),
    ],
    end: Annotated[
        WindowBound,
        Query(description="UTC date, or timezone-aware ISO-8601 datetime, at which listing stops (excluded)."),
    ],
    provider: Annotated[str, Query(description="Sandbox provider whose cost rows are listed.")] = DAYTONA_PROVIDER,
    limit: Annotated[
        int,
        Query(ge=1, le=SANDBOX_ROWS_MAX_PAGE_SIZE, description="Most rows returned in one page."),
    ] = SANDBOX_ROWS_PAGE_SIZE,
    offset: Annotated[int, Query(ge=0, le=2**63 - 1, description="Rows skipped before the page starts.")] = 0,
    org: Org = Depends(get_current_org),
) -> SandboxCostRowsResponse:
    window_start, window_end = _window(start, end)
    rows = repository.sandbox_rows(org.id, provider, window_start, window_end, limit=limit, offset=offset)
    days: dict[date, dict[SandboxRowKind, float]] = {}
    total_rows = 0
    for total in repository.sandbox_day_totals(org.id, provider, window_start, window_end):
        amounts = days.setdefault(total.day, dict.fromkeys(SandboxRowKind, 0.0))
        amounts[SandboxRowKind.HOURLY if total.hourly else SandboxRowKind.LIFETIME] += total.amount_usd
        total_rows += total.row_count
    return SandboxCostRowsResponse(
        start=window_start,
        end=window_end,
        provider=provider,
        limit=limit,
        offset=offset,
        total_rows=total_rows,
        rows=[
            SandboxCostEntry(
                source_id=row.source_id,
                resource=row.resource,
                kind=SandboxRowKind.HOURLY if row.hourly else SandboxRowKind.LIFETIME,
                placed_at=as_utc(row.placed_at),
                amount_usd=row.amount_usd,
                usage_end=None if row.usage_end is None else as_utc(row.usage_end),
                run_id=row.run_id,
                project_handle=row.handle,
            )
            for row in rows
        ],
        days=[
            SandboxDayTotal(
                day=day,
                hourly_usd=amounts[SandboxRowKind.HOURLY],
                lifetime_usd=amounts[SandboxRowKind.LIFETIME],
                total_usd=sum(amounts.values()),
            )
            for day, amounts in sorted(days.items())
        ],
    )
