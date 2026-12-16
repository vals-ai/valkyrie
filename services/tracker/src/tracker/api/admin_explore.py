from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import UTC, datetime, time, timedelta
from typing import Annotated, Any

from cachetools import TTLCache
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from tracker.api.admin import REPORTING_ZONE, STAFF_ONLY, StaffLogin
from tracker.domain import BenchmarkStatus
from tracker.repositories.fleet import (
    DURATION_BINS,
    Audience,
    Dimension,
    FleetFilters,
    FleetRepository,
    FleetRepositoryDependency,
    FleetRunRow,
    FleetSpan,
    Step,
)

router = APIRouter(prefix="/admin/explore", tags=["admin"])

EXPLORE_TTL_SECONDS = 30
DEFAULT_SPAN = timedelta(days=7)
MAX_SPAN = timedelta(days=400)
MIN_SPAN = timedelta(minutes=5)
TOP_BREAKDOWN = 25
MAX_BREAKDOWN = 200
RUN_PAGE = 50
MAX_RUN_PAGE = 200
SPEND_CATEGORIES = ("generation", "search", "daytona", "modal", "compute")
STEP_SIZES: dict[Step, timedelta] = {
    "5m": timedelta(minutes=5),
    "1h": timedelta(hours=1),
    "1d": timedelta(days=1),
    "1w": timedelta(days=7),
}
explore_cache = TTLCache[tuple[Any, ...], BaseModel](maxsize=64, ttl=EXPLORE_TTL_SECONDS)


class ExploreSeries(BaseModel):
    runs_started: list[int]
    runs_errored: list[int]
    active_users: list[int]
    tasks_finished: list[int]
    tasks_errored: list[int]
    task_p50_seconds: list[float | None]
    task_p90_seconds: list[float | None]
    task_p99_seconds: list[float | None]
    task_samples: list[int]
    spend_usd: dict[str, list[float]]


class ExploreTotals(BaseModel):
    runs_started: int
    runs_errored: int
    active_users: int
    active_organizations: int
    tasks_finished: int
    tasks_errored: int
    spend_usd: float
    task_p50_seconds: float | None
    task_p90_seconds: float | None
    task_p99_seconds: float | None
    task_samples: int


class ExploreHeatmap(BaseModel):
    bin_seconds: list[int]
    counts: list[list[int]]


class AdminExploreResponse(BaseModel):
    generated_at: datetime
    start: datetime
    end: datetime
    step: Step
    buckets: list[datetime]
    previous_start: datetime
    current: ExploreSeries
    previous: ExploreSeries
    totals: ExploreTotals
    previous_totals: ExploreTotals
    errors_by_category: dict[str, list[int]]
    heatmap: ExploreHeatmap
    model_spend_pending: int = 0


class ExploreBreakdownRow(BaseModel):
    key: str
    label: str
    runs_started: int
    runs_errored: int
    active_users: int
    tasks_finished: int
    tasks_errored: int
    spend_usd: float
    previous_spend_usd: float
    task_p90_seconds: float | None
    task_samples: int
    runs_series: list[int]


class AdminBreakdownResponse(BaseModel):
    generated_at: datetime
    dimension: Dimension
    step: Step
    buckets: list[datetime]
    rows: list[ExploreBreakdownRow]


class ExploreRun(BaseModel):
    id: str
    name: str
    organization_id: str
    organization: str
    user: str | None
    agent: str | None
    model: str | None
    dataset: str | None
    status: BenchmarkStatus
    started_at: datetime
    finished_at: datetime | None
    tasks_finished: int
    tasks_errored: int
    tasks_total: int
    spend_usd: float


class AdminRunsResponse(BaseModel):
    generated_at: datetime
    total: int
    rows: list[ExploreRun]
    model_spend_pending: int = 0


class ExploreOption(BaseModel):
    value: str
    label: str
    runs: int


class AdminExploreOptionsResponse(BaseModel):
    organization: list[ExploreOption]
    user: list[ExploreOption]
    agent: list[ExploreOption]
    model: list[ExploreOption]
    dataset: list[ExploreOption]


@dataclass(frozen=True)
class ExploreQuery:
    start: datetime
    end: datetime
    filters: FleetFilters
    key: tuple[Any, ...]
    audience: Audience = "all"


def _values(values: list[str] | None, lower: bool = False) -> tuple[str, ...]:
    return tuple(sorted({value.lower() if lower else value for value in values or [] if value}))


def explore_query(
    last: Annotated[
        int | None,
        Query(ge=300, le=int(MAX_SPAN.total_seconds()), description="Trailing window in seconds that ends now."),
    ] = None,
    start: Annotated[datetime | None, Query(description="Start of a fixed window. Overrides `last`.")] = None,
    end: Annotated[datetime | None, Query(description="End of a fixed window. Defaults to now.")] = None,
    organization: Annotated[list[str] | None, Query(description="Only count runs from these organization IDs.")] = None,
    user: Annotated[list[str] | None, Query(description="Only count runs started by these emails.")] = None,
    agent: Annotated[list[str] | None, Query(description="Only count runs of these agents.")] = None,
    model: Annotated[list[str] | None, Query(description="Only count runs of these agent models.")] = None,
    dataset: Annotated[list[str] | None, Query(description="Only count runs of these datasets.")] = None,
    audience: Annotated[
        Audience,
        Query(description="Limit runs to external users, internal Vals staff, or all users. Defaults to `all`."),
    ] = "all",
) -> ExploreQuery:
    now = datetime.now(UTC)
    window_end = (end or now).astimezone(UTC) if start else now
    window_start = start.astimezone(UTC) if start else now - (timedelta(seconds=last) if last else DEFAULT_SPAN)
    if window_end - window_start < MIN_SPAN or window_end - window_start > MAX_SPAN:
        raise HTTPException(status_code=422, detail="The window must span 5 minutes to 400 days")
    filters: dict[Dimension, tuple[str, ...]] = {
        "organization": _values(organization),
        "user": _values(user, lower=True),
        "agent": _values(agent),
        "model": _values(model),
        "dataset": _values(dataset),
    }
    filters = {dimension: values for dimension, values in filters.items() if values}
    window = ("last", last or int(DEFAULT_SPAN.total_seconds())) if not start else ("fixed", window_start, window_end)
    return ExploreQuery(
        window_start,
        window_end,
        filters,
        (window, tuple(sorted(filters.items())), audience),
        audience,
    )


ExploreQueryDependency = Annotated[ExploreQuery, Depends(explore_query)]


def step_for(span: timedelta) -> Step:
    if span <= timedelta(hours=6):
        return "5m"
    if span <= timedelta(days=3):
        return "1h"
    if span <= timedelta(days=120):
        return "1d"
    return "1w"


def bucket_axis(start: datetime, end: datetime, step: Step) -> list[datetime]:
    size = STEP_SIZES[step]
    if step in ("5m", "1h"):
        seconds = size.total_seconds()
        first = datetime.fromtimestamp(start.timestamp() // seconds * seconds, UTC)
        return [first + size * offset for offset in range(int((end - first) / size) + 1) if first + size * offset < end]
    day = start.astimezone(REPORTING_ZONE).date()
    if step == "1w":
        day -= timedelta(days=day.weekday())
    axis: list[datetime] = []
    while (moment := datetime.combine(day, time(), REPORTING_ZONE)) < end:
        axis.append(moment.astimezone(UTC))
        day += size
    return axis


def _slots(axis: list[datetime]) -> dict[datetime, int]:
    return {moment: index for index, moment in enumerate(axis)}


def _slot(slots: dict[datetime, int], bucket: datetime | None) -> int | None:
    return None if bucket is None else slots.get(bucket.astimezone(UTC))


def _series(repository: FleetRepository, span: FleetSpan, axis: list[datetime], size: int) -> ExploreSeries:
    slots = {moment: max(0, index - len(axis) + size) for index, moment in enumerate(axis)}
    series = ExploreSeries(
        runs_started=[0] * size,
        runs_errored=[0] * size,
        active_users=[0] * size,
        tasks_finished=[0] * size,
        tasks_errored=[0] * size,
        task_p50_seconds=[None] * size,
        task_p90_seconds=[None] * size,
        task_p99_seconds=[None] * size,
        task_samples=[0] * size,
        spend_usd={category: [0.0] * size for category in SPEND_CATEGORIES},
    )
    for run in repository.run_counts(span):
        if (index := _slot(slots, run.bucket)) is not None:
            series.runs_started[index] += run.runs
            series.runs_errored[index] += run.errored
            series.active_users[index] += run.users
    for task in repository.task_counts(span):
        if (index := _slot(slots, task.bucket)) is not None:
            series.tasks_finished[index] += task.finished
            series.tasks_errored[index] += task.errored
    for percentiles in repository.task_percentiles(span):
        index = _slot(slots, percentiles.bucket)
        if index is not None and percentiles.samples >= series.task_samples[index]:
            series.task_p50_seconds[index] = percentiles.p50_seconds
            series.task_p90_seconds[index] = percentiles.p90_seconds
            series.task_p99_seconds[index] = percentiles.p99_seconds
            series.task_samples[index] = percentiles.samples
    for cost in repository.spend_amounts(span):
        if (index := _slot(slots, cost.bucket)) is not None:
            series.spend_usd.setdefault(cost.group, [0.0] * size)[index] += cost.amount
    return series


def _totals(repository: FleetRepository, span: FleetSpan) -> ExploreTotals:
    total = replace(span, step=None)
    runs = repository.run_counts(total)
    tasks = repository.task_counts(total)
    percentiles = repository.task_percentiles(total)
    return ExploreTotals(
        runs_started=sum(row.runs for row in runs),
        runs_errored=sum(row.errored for row in runs),
        active_users=sum(row.users for row in runs),
        active_organizations=sum(row.organizations for row in runs),
        tasks_finished=sum(row.finished for row in tasks),
        tasks_errored=sum(row.errored for row in tasks),
        spend_usd=sum(row.amount for row in repository.spend_amounts(total)),
        task_p50_seconds=percentiles[0].p50_seconds if percentiles else None,
        task_p90_seconds=percentiles[0].p90_seconds if percentiles else None,
        task_p99_seconds=percentiles[0].p99_seconds if percentiles else None,
        task_samples=percentiles[0].samples if percentiles else 0,
    )


def build_explore(repository: FleetRepository, query: ExploreQuery, now: datetime) -> AdminExploreResponse:
    step = step_for(query.end - query.start)
    span = FleetSpan(query.start, query.end, step, query.filters, audience=query.audience)
    previous = FleetSpan(
        query.start - (query.end - query.start), query.start, step, query.filters, audience=query.audience
    )
    axis = bucket_axis(span.start, span.end, step)
    slots = _slots(axis)
    errors: defaultdict[str, list[int]] = defaultdict(lambda: [0] * len(axis))
    for error in repository.error_counts(span):
        if (index := _slot(slots, error.bucket)) is not None:
            errors[error.group][index] += int(error.amount)
    heatmap = [[0] * DURATION_BINS for _ in axis]
    for cell in repository.duration_histogram(span):
        if (index := _slot(slots, cell.bucket)) is not None:
            heatmap[index][int(cell.group)] += int(cell.amount)
    return AdminExploreResponse(
        generated_at=now,
        start=span.start,
        end=span.end,
        step=step,
        buckets=axis,
        previous_start=previous.start,
        current=_series(repository, span, axis, len(axis)),
        previous=_series(repository, previous, bucket_axis(previous.start, previous.end, step), len(axis)),
        totals=_totals(repository, span),
        previous_totals=_totals(repository, previous),
        errors_by_category=dict(sorted(errors.items(), key=lambda item: -sum(item[1]))),
        heatmap=ExploreHeatmap(bin_seconds=[2**index for index in range(DURATION_BINS)], counts=heatmap),
    )


def _labels(repository: FleetRepository, dimension: Dimension, keys: list[str]) -> dict[str, str]:
    if dimension != "organization":
        return {key: key for key in keys}
    names = {str(org_id): name for org_id, name in repository.organization_names().items()}
    return {key: names.get(key, key) for key in keys}


def build_breakdown(
    repository: FleetRepository,
    query: ExploreQuery,
    dimension: Dimension,
    now: datetime,
    limit: int | None = TOP_BREAKDOWN,
) -> AdminBreakdownResponse:
    step = step_for(query.end - query.start)
    span = FleetSpan(query.start, query.end, None, query.filters, dimension, audience=query.audience)
    previous = replace(span, start=query.start - (query.end - query.start), end=query.start)
    runs = {row.key: row for row in repository.run_counts(span) if row.key}
    tasks = {row.key: row for row in repository.task_counts(span) if row.key}
    percentiles = {row.key: row for row in repository.task_percentiles(span) if row.key}
    spend: defaultdict[str, float] = defaultdict(float)
    for cost in repository.spend_amounts(span):
        if cost.key:
            spend[cost.key] += cost.amount
    previous_spend: defaultdict[str, float] = defaultdict(float)
    for cost in repository.spend_amounts(previous):
        if cost.key:
            previous_spend[cost.key] += cost.amount
    keys = sorted(
        set(runs) | set(tasks) | set(spend),
        key=lambda key: (-spend[key], -(runs[key].runs if key in runs else 0), key),
    )[:limit]
    axis = bucket_axis(query.start, query.end, step)
    slots = _slots(axis)
    sparks: defaultdict[str, list[int]] = defaultdict(lambda: [0] * len(axis))
    if keys:
        spark_span = FleetSpan(
            query.start, query.end, step, {**query.filters, dimension: keys}, dimension, audience=query.audience
        )
        for row in repository.run_counts(spark_span):
            if row.key and (index := _slot(slots, row.bucket)) is not None:
                sparks[row.key][index] = row.runs
    labels = _labels(repository, dimension, keys)
    rows: list[ExploreBreakdownRow] = []
    for key in keys:
        run = runs.get(key)
        task = tasks.get(key)
        percentile = percentiles.get(key)
        rows.append(
            ExploreBreakdownRow(
                key=key,
                label=labels[key],
                runs_started=run.runs if run else 0,
                runs_errored=run.errored if run else 0,
                active_users=run.users if run else 0,
                tasks_finished=task.finished if task else 0,
                tasks_errored=task.errored if task else 0,
                spend_usd=spend[key],
                previous_spend_usd=previous_spend[key],
                task_p90_seconds=percentile.p90_seconds if percentile else None,
                task_samples=percentile.samples if percentile else 0,
                runs_series=sparks[key],
            )
        )
    return AdminBreakdownResponse(generated_at=now, dimension=dimension, step=step, buckets=axis, rows=rows)


def _utc(moment: datetime | None) -> datetime | None:
    return moment.replace(tzinfo=UTC) if moment and moment.tzinfo is None else moment


def _run(row: FleetRunRow, names: dict[str, str]) -> ExploreRun:
    return ExploreRun(
        id=str(row.id),
        name=row.name,
        organization_id=str(row.org_id),
        organization=names.get(str(row.org_id), str(row.org_id)),
        user=row.email,
        agent=row.agent,
        model=row.model,
        dataset=row.dataset,
        status=row.status,
        started_at=_utc(row.started_at) or row.started_at,
        finished_at=_utc(row.finished_at),
        tasks_finished=row.tasks_finished,
        tasks_errored=row.tasks_errored,
        tasks_total=row.tasks_total,
        spend_usd=row.spend_usd,
    )


def build_runs(
    repository: FleetRepository,
    query: ExploreQuery,
    status: BenchmarkStatus | None,
    limit: int,
    offset: int,
    now: datetime,
) -> AdminRunsResponse:
    rows, total = repository.run_list(
        FleetSpan(query.start, query.end, None, query.filters, audience=query.audience), status, limit, offset
    )
    names = {str(org_id): name for org_id, name in repository.organization_names().items()}
    return AdminRunsResponse(generated_at=now, total=total, rows=[_run(row, names) for row in rows])


def build_options(repository: FleetRepository, query: ExploreQuery) -> AdminExploreOptionsResponse:
    span = FleetSpan(query.start, query.end, None, query.filters, audience=query.audience)

    def options(dimension: Dimension) -> list[ExploreOption]:
        values = repository.dimension_values(span, dimension)
        labels = _labels(repository, dimension, [value for value, _ in values])
        return [ExploreOption(value=value, label=labels[value], runs=runs) for value, runs in values]

    return AdminExploreOptionsResponse(
        organization=options("organization"),
        user=options("user"),
        agent=options("agent"),
        model=options("model"),
        dataset=options("dataset"),
    )


@router.get(
    "",
    response_model=AdminExploreResponse,
    responses={404: STAFF_ONLY},
    description=(
        "Return fleet time series for a window, with the window before it, filtered by organization, user, "
        "agent, model, and dataset."
    ),
)
def admin_explore(
    _login: StaffLogin, repository: FleetRepositoryDependency, query: ExploreQueryDependency
) -> AdminExploreResponse:
    key = ("explore", *query.key)
    cached = explore_cache.get(key)
    if not isinstance(cached, AdminExploreResponse):
        cached = explore_cache[key] = build_explore(repository, query, datetime.now(UTC))
    return cached


@router.get(
    "/breakdown",
    response_model=AdminBreakdownResponse,
    responses={404: STAFF_ONLY},
    description="Return the top organizations, users, agents, models, or datasets in a window by spend and runs.",
)
def admin_breakdown(
    _login: StaffLogin,
    repository: FleetRepositoryDependency,
    query: ExploreQueryDependency,
    dimension: Annotated[Dimension, Query(description="What to group runs by.")] = "organization",
    limit: Annotated[int, Query(ge=1, le=MAX_BREAKDOWN, description="How many rows to return.")] = TOP_BREAKDOWN,
) -> AdminBreakdownResponse:
    key = ("breakdown", dimension, limit, *query.key)
    cached = explore_cache.get(key)
    if not isinstance(cached, AdminBreakdownResponse):
        cached = explore_cache[key] = build_breakdown(repository, query, dimension, datetime.now(UTC), limit)
    return cached


@router.get(
    "/runs",
    response_model=AdminRunsResponse,
    responses={404: STAFF_ONLY},
    description="List runs started in a window across every organization, newest first, with task counts and spend.",
)
def admin_runs(
    _login: StaffLogin,
    repository: FleetRepositoryDependency,
    query: ExploreQueryDependency,
    status: Annotated[BenchmarkStatus | None, Query(description="Only list runs in this status.")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_RUN_PAGE, description="How many runs to return.")] = RUN_PAGE,
    offset: Annotated[int, Query(ge=0, le=2**63 - 1, description="How many runs to skip.")] = 0,
) -> AdminRunsResponse:
    key = ("runs", status, limit, offset, *query.key)
    cached = explore_cache.get(key)
    if not isinstance(cached, AdminRunsResponse):
        cached = explore_cache[key] = build_runs(repository, query, status, limit, offset, datetime.now(UTC))
    return cached


@router.get(
    "/options",
    response_model=AdminExploreOptionsResponse,
    responses={404: STAFF_ONLY},
    description="List the organizations, users, agents, models, and datasets with runs in a window, busiest first.",
)
def admin_explore_options(
    _login: StaffLogin, repository: FleetRepositoryDependency, query: ExploreQueryDependency
) -> AdminExploreOptionsResponse:
    key = ("options", *query.key)
    cached = explore_cache.get(key)
    if not isinstance(cached, AdminExploreOptionsResponse):
        cached = explore_cache[key] = build_options(repository, query)
    return cached
