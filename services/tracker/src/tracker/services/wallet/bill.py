from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from decimal import Decimal
from typing import TypeVar
from uuid import UUID

from tracker.clients.model_gateway.machine import run_sums
from tracker.database.models import Org, RunCost
from tracker.exceptions import GatewayUnavailableError
from tracker.repositories.cost import CostRepository, FinishedRun, InfrastructureFailure
from tracker.secret_access import runs_on_own_sandbox_account
from tracker.services.wallet.price import (
    ModelCalls,
    RunBill,
    RunInputs,
    RunModelSpend,
    billed_by_row,
    price_run,
    uses_gateway,
    waived_attempts,
)

Row = TypeVar("Row")


@dataclass(frozen=True)
class ModelSpend:
    runs: dict[UUID, RunModelSpend] = field(default_factory=lambda: {})
    through: datetime | None = None


@dataclass(frozen=True)
class BillingRows:
    finished_runs: Sequence[FinishedRun]
    cost_rows: defaultdict[UUID, list[RunCost]]
    failures: defaultdict[UUID, list[InfrastructureFailure]]


@dataclass(frozen=True)
class Bills:
    priced: list[RunBill]
    failed: dict[UUID, Exception]


def _by_run(rows: Sequence[Row], run_id_of: Callable[[Row], UUID]) -> defaultdict[UUID, list[Row]]:
    grouped: defaultdict[UUID, list[Row]] = defaultdict(list)
    for row in rows:
        grouped[run_id_of(row)].append(row)
    return grouped


def read_billing_rows(costs: CostRepository, finished_runs: Sequence[FinishedRun]) -> BillingRows:
    run_ids = [finished.id for finished in finished_runs]
    return BillingRows(
        finished_runs=finished_runs,
        cost_rows=_by_run(costs.cost_rows(run_ids), lambda row: row.benchmark_id),
        failures=_by_run(costs.infrastructure_failures(run_ids), lambda failure: failure.run_id),
    )


async def read_model_spend(rows: BillingRows) -> ModelSpend:
    run_ids = [finished.id for finished in rows.finished_runs if uses_gateway(finished.arguments)]
    if not run_ids:
        return ModelSpend()
    sums = await run_sums(run_ids, None)
    return ModelSpend(
        runs={
            row.run_id: RunModelSpend(total_usd=row.amount_usd, grading_usd=row.grading_usd or Decimal(0))
            for row in sums.runs
        },
        through=sums.through,
    )


def _run_inputs(
    rows: BillingRows, org: Org, finished: FinishedRun, cost_rows: Sequence[RunCost], spend: ModelSpend | None
) -> RunInputs:
    model_spend = spend.runs.get(finished.id) if spend is not None else None
    if not uses_gateway(finished.arguments):
        model_calls = ModelCalls.NOT_TRACKED
    else:
        model_calls = ModelCalls.UNAVAILABLE if model_spend is None else ModelCalls.TRACKED
    return RunInputs(
        finished=finished,
        cost_rows=cost_rows,
        waived_attempts=waived_attempts(
            rows.failures[finished.id], (row.attempt_id for row in rows.cost_rows[finished.id] if row.attempt_id)
        ),
        own_sandbox_account=runs_on_own_sandbox_account(finished.arguments, org_id=org.id, org_name=org.name),
        model_spend=model_spend,
        model_calls=model_calls,
    )


def bill_runs(rows: BillingRows, org: Org, spend: ModelSpend | None) -> Bills:
    bills = Bills(priced=[], failed={})
    for finished in rows.finished_runs:
        try:
            bills.priced.append(price_run(_run_inputs(rows, org, finished, rows.cost_rows[finished.id], spend)))
        except Exception as error:
            bills.failed[finished.id] = error
    return bills


async def bill_rows(rows: BillingRows, org: Org) -> Bills:
    try:
        spend = await read_model_spend(rows)
    except GatewayUnavailableError:
        spend = None
    return bill_runs(rows, org, spend)


def bill_attempt(rows: BillingRows, org: Org, attempt_id: str) -> RunBill:
    finished = rows.finished_runs[0]
    attempt_rows = [row for row in rows.cost_rows[finished.id] if row.attempt_id == attempt_id]
    inputs = _run_inputs(rows, org, finished, attempt_rows, None)
    return price_run(replace(inputs, model_spend=None, model_calls=ModelCalls.NOT_SPLIT_BY_ATTEMPT))


def bill_cost_rows(costs: CostRepository, run_ids: Sequence[UUID]) -> dict[UUID, Decimal]:
    runs = costs.runs_with_orgs(run_ids)
    rows = read_billing_rows(costs, [finished for finished, _ in runs])
    billed: dict[UUID, Decimal] = {}
    for finished, org in runs:
        billed |= billed_by_row(_run_inputs(rows, org, finished, rows.cost_rows[finished.id], None))
    return billed
