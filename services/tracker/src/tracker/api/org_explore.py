from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query

from tracker import config
from tracker.api.admin_explore import (
    MAX_BREAKDOWN,
    MAX_RUN_PAGE,
    RUN_PAGE,
    TOP_BREAKDOWN,
    AdminBreakdownResponse,
    AdminExploreOptionsResponse,
    AdminExploreResponse,
    AdminRunsResponse,
    ExploreQuery,
    ExploreQueryDependency,
    bucket_axis,
    build_breakdown,
    build_explore,
    build_options,
    build_runs,
    explore_cache,
)
from tracker.api.billing import is_billing_admin, org_console_open
from tracker.auth.identity import RequestIdentity, get_current_identity
from tracker.config import DESCOPE_ORG_ADMIN_ROLE
from tracker.database.models import Org
from tracker.database.session import database_call
from tracker.domain import BenchmarkStatus
from tracker.repositories.cost import CostRepository, CostRepositoryDependency
from tracker.repositories.fleet import Dimension, FleetRepository, FleetRepositoryDependency, FleetSpan
from tracker.services.wallet.bill import Bills, bill_rows, read_billing_rows
from tracker.services.wallet.price import ModelCalls, Part

router = APIRouter(prefix="/org/explore", tags=["org"])

ORG_ADMIN_ONLY: dict[int | str, dict[str, Any]] = {
    403: {"description": "The caller is not an admin of the organization"},
    404: {"description": "The organization usage console is not open on this Tracker"},
}
OrgDimension = Literal["user", "agent", "model", "dataset"]
RunKeys = list[tuple[UUID, datetime | None, str | None]]
Billed = dict[UUID, dict[Part, Decimal]]


async def get_org_admin(identity: RequestIdentity = Depends(get_current_identity)) -> Org:
    if not await org_console_open(identity):
        raise HTTPException(status_code=404, detail="Not Found")
    if config.AUTH_REQUIRED and not await is_billing_admin(identity):
        raise HTTPException(
            status_code=403, detail=f"Only {DESCOPE_ORG_ADMIN_ROLE}s of {identity.org.name} can see its usage."
        )
    return identity.org


OrgAdmin = Annotated[Org, Depends(get_org_admin)]


def org_query(query: ExploreQueryDependency, org: OrgAdmin) -> ExploreQuery:
    filters: dict[Dimension, Sequence[str]] = {**query.filters, "organization": (str(org.id),)}
    return ExploreQuery(query.start, query.end, filters, ("org", str(org.id), *query.key))


OrgQuery = Annotated[ExploreQuery, Depends(org_query)]


def _read_runs(fleet: FleetRepository, costs: CostRepository, org: Org, spans: Sequence[FleetSpan]) -> Any:
    keyed = [fleet.run_keys(span) for span in spans]
    run_ids = sorted({run_id for runs in keyed for run_id, _, _ in runs})
    rows = read_billing_rows(costs, costs.org_runs(org.id, run_ids))
    costs.end_read()
    return keyed, rows


def _pending(bills: Bills) -> set[UUID]:
    return {bill.run.id for bill in bills.priced if bill.model_calls == ModelCalls.UNAVAILABLE} | set(bills.failed)


async def _billed_runs(
    fleet: FleetRepository, costs: CostRepository, org: Org, spans: Sequence[FleetSpan]
) -> tuple[list[RunKeys], Billed, set[UUID]]:
    keyed, rows = await database_call(lambda: _read_runs(fleet, costs, org, spans))
    bills = await bill_rows(rows, org)
    return keyed, {bill.run.id: bill.billed_by_part for bill in bills.priced}, _pending(bills)


def _run_total(billed: Billed, run_id: UUID) -> float:
    return float(sum(billed.get(run_id, {}).values(), Decimal(0)))


def _spend_series(runs: RunKeys, billed: Billed, axis: list[datetime], size: int) -> dict[str, list[float]]:
    slots = {moment: max(0, index - len(axis) + size) for index, moment in enumerate(axis)}
    series = {part.value: [0.0] * size for part in Part}
    for run_id, bucket, _ in runs:
        index = None if bucket is None else slots.get(bucket.astimezone(UTC))
        if index is None:
            continue
        for part, amount in billed.get(run_id, {}).items():
            series[part.value][index] += float(amount)
    return series


def _key_totals(runs: RunKeys, billed: Billed) -> defaultdict[str, float]:
    totals: defaultdict[str, float] = defaultdict(float)
    for run_id, _, key in runs:
        if key:
            totals[key] += _run_total(billed, run_id)
    return totals


@router.get(
    "",
    response_model=AdminExploreResponse,
    responses=ORG_ADMIN_ONLY,
    description=(
        "Return the caller's organization's time series for a window, with the window before it. "
        "Spend is what the organization is billed for the runs started in each bucket."
    ),
)
async def org_explore(
    org: OrgAdmin, fleet: FleetRepositoryDependency, costs: CostRepositoryDependency, query: OrgQuery
) -> AdminExploreResponse:
    key = ("explore", *query.key)
    cached = explore_cache.get(key)
    if isinstance(cached, AdminExploreResponse):
        return cached
    await database_call(fleet.limit_explore_statement_time)
    response = await database_call(lambda: build_explore(fleet, query, datetime.now(UTC)))
    current = FleetSpan(query.start, query.end, response.step, query.filters)
    previous = FleetSpan(response.previous_start, query.start, response.step, query.filters)
    (current_runs, previous_runs), billed, pending = await _billed_runs(fleet, costs, org, [current, previous])
    size = len(response.buckets)
    response.current.spend_usd = _spend_series(current_runs, billed, response.buckets, size)
    previous_axis = bucket_axis(previous.start, previous.end, response.step)
    response.previous.spend_usd = _spend_series(previous_runs, billed, previous_axis, size)
    response.totals.spend_usd = sum(_run_total(billed, run_id) for run_id, _, _ in current_runs)
    response.previous_totals.spend_usd = sum(_run_total(billed, run_id) for run_id, _, _ in previous_runs)
    response.model_spend_pending = sum(run_id in pending for run_id, _, _ in current_runs)
    explore_cache[key] = response
    return response


@router.get(
    "/breakdown",
    response_model=AdminBreakdownResponse,
    responses=ORG_ADMIN_ONLY,
    description="Return the caller's organization's top users, agents, models, or datasets in a window by billed spend.",
)
async def org_breakdown(
    org: OrgAdmin,
    fleet: FleetRepositoryDependency,
    costs: CostRepositoryDependency,
    query: OrgQuery,
    dimension: Annotated[OrgDimension, Query(description="What to group runs by.")] = "user",
    limit: Annotated[int, Query(ge=1, le=MAX_BREAKDOWN, description="How many rows to return.")] = TOP_BREAKDOWN,
) -> AdminBreakdownResponse:
    key = ("breakdown", dimension, limit, *query.key)
    cached = explore_cache.get(key)
    if isinstance(cached, AdminBreakdownResponse):
        return cached
    await database_call(fleet.limit_explore_statement_time)
    by: Dimension = dimension
    response = await database_call(lambda: build_breakdown(fleet, query, by, datetime.now(UTC), None))
    current = FleetSpan(query.start, query.end, None, query.filters, by)
    previous = FleetSpan(query.start - (query.end - query.start), query.start, None, query.filters, by)
    (current_runs, previous_runs), billed, _ = await _billed_runs(fleet, costs, org, [current, previous])
    spend = _key_totals(current_runs, billed)
    previous_spend = _key_totals(previous_runs, billed)
    for row in response.rows:
        row.spend_usd = spend[row.key]
        row.previous_spend_usd = previous_spend[row.key]
    response.rows = sorted(response.rows, key=lambda row: (-row.spend_usd, -row.runs_started, row.key))[:limit]
    explore_cache[key] = response
    return response


@router.get(
    "/runs",
    response_model=AdminRunsResponse,
    responses=ORG_ADMIN_ONLY,
    description="List the caller's organization's runs started in a window, newest first, with task counts and billed spend.",
)
async def org_runs(
    org: OrgAdmin,
    fleet: FleetRepositoryDependency,
    costs: CostRepositoryDependency,
    query: OrgQuery,
    status: Annotated[BenchmarkStatus | None, Query(description="Only list runs in this status.")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_RUN_PAGE, description="How many runs to return.")] = RUN_PAGE,
    offset: Annotated[int, Query(ge=0, le=2**63 - 1, description="How many runs to skip.")] = 0,
) -> AdminRunsResponse:
    key = ("runs", status, limit, offset, *query.key)
    cached = explore_cache.get(key)
    if isinstance(cached, AdminRunsResponse):
        return cached
    await database_call(fleet.limit_explore_statement_time)

    def read() -> Any:
        page = build_runs(fleet, query, status, limit, offset, datetime.now(UTC))
        rows = read_billing_rows(costs, costs.org_runs(org.id, [UUID(row.id) for row in page.rows]))
        costs.end_read()
        return page, rows

    response, rows = await database_call(read)
    bills = await bill_rows(rows, org)
    billed = {str(bill.run.id): bill.billed_usd for bill in bills.priced}
    for row in response.rows:
        row.spend_usd = float(billed.get(row.id, Decimal(0)))
    response.model_spend_pending = len(_pending(bills))
    explore_cache[key] = response
    return response


@router.get(
    "/options",
    response_model=AdminExploreOptionsResponse,
    responses=ORG_ADMIN_ONLY,
    description="List the caller's organization's users, agents, models, and datasets with runs in a window, busiest first.",
)
async def org_explore_options(
    org: OrgAdmin, fleet: FleetRepositoryDependency, query: OrgQuery
) -> AdminExploreOptionsResponse:
    key = ("options", *query.key)
    cached = explore_cache.get(key)
    if isinstance(cached, AdminExploreOptionsResponse):
        return cached
    await database_call(fleet.limit_explore_statement_time)
    options = await database_call(lambda: build_options(fleet, query))
    options.organization = [option for option in options.organization if option.value == str(org.id)]
    explore_cache[key] = options
    return options
