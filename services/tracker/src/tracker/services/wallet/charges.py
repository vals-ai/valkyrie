from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import Engine
from sqlalchemy.exc import DataError
from sqlmodel import Session

from tracker.database.models import Org, RunCharge
from tracker.repositories.cost import CostRepository
from tracker.repositories.wallet import WalletRepository
from tracker.services.wallet.bill import bill_runs, read_billing_rows, read_model_spend
from tracker.services.wallet.price import ModelCalls, RunBill

CHARGE_WINDOW = timedelta(days=7)
STATEMENT_TIMEOUT_SECONDS = 60


def _charges(bill: RunBill, org: Org, now: datetime) -> list[RunCharge]:
    return [
        RunCharge(
            run_id=bill.run.id,
            part=line.key,
            org_id=org.id,
            cost_usd=cost.owed_usd,
            billed_usd=cost.billed_usd(line.part),
            updated_at=now,
        )
        for line, cost in bill.charges.items()
    ]


def _save_charges(bind: Engine, org: Org, now: datetime, bills: list[RunBill]) -> dict[UUID, Exception]:
    try:
        with Session(bind) as session:
            WalletRepository(session).replace_charges(
                [bill.run.id for bill in bills], [charge for bill in bills for charge in _charges(bill, org, now)]
            )
        return {}
    except DataError as error:
        if len(bills) == 1:
            return {bills[0].run.id: error}

    middle = len(bills) // 2
    return _save_charges(bind, org, now, bills[:middle]) | _save_charges(bind, org, now, bills[middle:])


async def charge_runs(
    bind: Engine, org: Org, billed_from: datetime, now: datetime, *, skip_gateway: bool = False
) -> dict[UUID, Exception]:
    with Session(bind, expire_on_commit=False) as session:
        costs = CostRepository(session)
        costs.limit_statement_time(STATEMENT_TIMEOUT_SECONDS)
        rows = read_billing_rows(costs, costs.runs_to_charge(org.id, billed_from, now - CHARGE_WINDOW))
    bills = bill_runs(rows, org, None if skip_gateway else await read_model_spend(rows))
    current = [bill for bill in bills.priced if bill.model_calls is not ModelCalls.UNAVAILABLE]
    if current:
        bills.failed.update(_save_charges(bind, org, now, current))
    return bills.failed
