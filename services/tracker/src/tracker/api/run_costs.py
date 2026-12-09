from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from functools import reduce
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path
from pydantic import BaseModel

from tracker.auth.identity import get_current_org
from tracker.database.models import Org
from tracker.database.session import database_call
from tracker.exceptions import GatewayUnavailableError
from tracker.repositories.cost import CostRepositoryDependency
from tracker.services.wallet.bill import (
    Bills,
    BillingRows,
    bill_attempt,
    bill_runs,
    read_billing_rows,
    read_model_spend,
)
from tracker.services.wallet.price import ModelCalls, Part, PartCost, RunBill, agent_model


def month_start(moment: datetime) -> datetime:
    return moment.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


router = APIRouter(prefix="/costs")

_RUN_NOT_FOUND: dict[int | str, dict[str, Any]] = {404: {"description": "The run is not in this organization"}}


class PartCostResponse(BaseModel):
    part: Part
    cost_usd: Decimal
    customer_account_usd: Decimal
    vals_usd: Decimal
    billed_usd: Decimal


class RunCostsResponse(BaseModel):
    run_id: UUID
    name: str
    agent_model: str | None
    finished_at: datetime | None
    model_calls: ModelCalls
    billed_usd: Decimal
    parts: list[PartCostResponse]


class MonthToDateCostsResponse(BaseModel):
    start: datetime
    billed_usd: Decimal
    parts: list[PartCostResponse]
    runs: list[RunCostsResponse]
    unpriced_run_ids: list[UUID]


def _part_responses(parts: dict[Part, PartCost], billed: Mapping[Part, Decimal]) -> list[PartCostResponse]:
    return [
        PartCostResponse(
            part=part,
            cost_usd=cost.cost_usd,
            customer_account_usd=cost.customer_account_usd,
            vals_usd=cost.vals_usd,
            billed_usd=billed[part],
        )
        for part, cost in parts.items()
    ]


def _run_response(bill: RunBill) -> RunCostsResponse:
    return RunCostsResponse(
        run_id=bill.run.id,
        name=bill.run.name,
        agent_model=agent_model(bill.run),
        finished_at=bill.finished_at,
        model_calls=bill.model_calls,
        billed_usd=bill.billed_usd,
        parts=_part_responses(bill.parts, bill.billed_by_part),
    )


def _summed_parts(bills: Sequence[RunBill]) -> dict[Part, PartCost]:
    return {
        part: reduce(lambda total, bill: total + bill.parts.get(part, PartCost()), bills, PartCost())
        for part in Part
        if any(part in bill.parts for bill in bills)
    }


def _summed_billed(bills: Sequence[RunBill]) -> dict[Part, Decimal]:
    return {
        part: sum((bill.billed_by_part.get(part, Decimal(0)) for bill in bills), Decimal(0))
        for part in Part
        if any(part in bill.parts for bill in bills)
    }


def _org_run_rows(
    repository: CostRepositoryDependency, org: Org, run_id: UUID, attempt_id: str | None = None
) -> BillingRows:
    finished = repository.org_run(org.id, run_id)
    if finished is None:
        raise HTTPException(status_code=404, detail="Run not found")
    if attempt_id is not None and not repository.run_has_attempt(run_id, attempt_id):
        raise HTTPException(status_code=404, detail="Attempt not found")
    rows = read_billing_rows(repository, [finished])
    repository.end_read()
    return rows


async def _bills(rows: BillingRows, org: Org) -> Bills:
    try:
        spend = await read_model_spend(rows)
    except GatewayUnavailableError:
        spend = None
    return bill_runs(rows, org, spend)


@router.get(
    "/runs/{run_id}",
    response_model=RunCostsResponse,
    responses=_RUN_NOT_FOUND,
    description=(
        "Return a run's cost per part, split into what the customer is billed, what it paid its own providers, "
        "and what Vals absorbs. Model calls read `not_tracked` when the run skipped the Gateway."
    ),
)
async def get_run_costs(
    repository: CostRepositoryDependency,
    run_id: Annotated[UUID, Path(description="ID of the run to price.")],
    org: Org = Depends(get_current_org),
) -> RunCostsResponse:
    rows = await database_call(lambda: _org_run_rows(repository, org, run_id))
    bills = await _bills(rows, org)
    for error in bills.failed.values():
        raise error
    return _run_response(bills.priced[0])


@router.get(
    "/runs/{run_id}/attempts/{attempt_id}",
    response_model=RunCostsResponse,
    responses={404: {"description": "The run is not in this organization or has no such attempt"}},
    description=(
        "Return one attempt's sandbox and search cost, split the same way as a run's. "
        "Model calls read `not_split_by_attempt` because the Gateway sums them per run."
    ),
)
async def get_attempt_costs(
    repository: CostRepositoryDependency,
    run_id: Annotated[UUID, Path(description="ID of the run the attempt belongs to.")],
    attempt_id: Annotated[str, Path(description="ID of the attempt to price.")],
    org: Org = Depends(get_current_org),
) -> RunCostsResponse:
    rows = await database_call(lambda: _org_run_rows(repository, org, run_id, attempt_id))
    return _run_response(bill_attempt(rows, org, attempt_id))


def _month_rows(repository: CostRepositoryDependency, org: Org, start: datetime) -> BillingRows:
    rows = read_billing_rows(repository, repository.runs_active_since(org.id, start))
    repository.end_read()
    return rows


@router.get(
    "/month-to-date",
    response_model=MonthToDateCostsResponse,
    description=(
        "Return this organization's cost for runs active since the start of the UTC month, per run and per part.\n\n"
        "Model calls read `unavailable` while the Gateway can't answer. Runs that can't be priced go in `unpriced_run_ids`."
    ),
)
async def get_month_to_date_costs(
    repository: CostRepositoryDependency, org: Org = Depends(get_current_org)
) -> MonthToDateCostsResponse:
    start = month_start(datetime.now(UTC))
    rows = await database_call(lambda: _month_rows(repository, org, start))
    priced = await _bills(rows, org)
    bills = priced.priced
    return MonthToDateCostsResponse(
        start=start,
        billed_usd=sum((bill.billed_usd for bill in bills), Decimal(0)),
        parts=_part_responses(_summed_parts(bills), _summed_billed(bills)),
        runs=[_run_response(bill) for bill in bills],
        unpriced_run_ids=list(priced.failed),
    )
