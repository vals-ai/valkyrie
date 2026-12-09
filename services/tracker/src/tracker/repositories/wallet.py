from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any, NamedTuple, cast
from uuid import UUID

from fastapi import Depends
from sqlalchemy import delete, func
from sqlmodel import Session, col, select

from tracker.database.models import Benchmark, Org, RunCharge, WalletStopCleanup
from tracker.database.session import get_session

_ZERO = Decimal(0)


class RunChargeTotal(NamedTuple):
    run_id: UUID
    run_name: str
    billed_usd: Decimal
    updated_at: datetime


class WalletRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def add_stop_cleanup(self, cleanup: WalletStopCleanup) -> None:
        self._session.add(cleanup)

    def claim_stop_cleanups(self, limit: int) -> list[tuple[WalletStopCleanup, Benchmark, Org]]:
        statement = (
            select(WalletStopCleanup, Benchmark, Org)
            .join(Benchmark, col(Benchmark.id) == col(WalletStopCleanup.run_id))
            .join(Org, col(Org.id) == col(Benchmark.org_id))
            .order_by(col(WalletStopCleanup.attempted_at), col(WalletStopCleanup.id))
            .limit(limit)
            .with_for_update(of=WalletStopCleanup, skip_locked=True)
        )
        rows = self._session.exec(statement).all()
        for cleanup, _, _ in rows:
            cleanup.attempted_at = datetime.now(UTC)
            self._session.add(cleanup)
        self._session.commit()
        return [(cleanup, run, org) for cleanup, run, org in rows]

    def complete_stop_cleanup(self, cleanup_id: UUID) -> None:
        self._session.exec(delete(WalletStopCleanup).where(col(WalletStopCleanup.id) == cleanup_id))
        self._session.commit()

    def charged_usd(self, org_id: UUID) -> Decimal:
        statement = select(func.coalesce(func.sum(col(RunCharge.billed_usd)), _ZERO)).where(
            col(RunCharge.org_id) == org_id
        )
        return Decimal(self._session.exec(statement).one())

    def replace_charges(self, run_ids: Sequence[UUID], charges: Sequence[RunCharge]) -> None:
        if run_ids:
            self._session.exec(delete(RunCharge).where(col(RunCharge.run_id).in_(run_ids)))
        self._session.add_all(charges)
        self._session.commit()

    def recent_run_charges(self, org_id: UUID, limit: int) -> list[RunChargeTotal]:
        statement = (
            cast(Any, select)(
                col(RunCharge.run_id),
                col(Benchmark.name),
                func.sum(col(RunCharge.billed_usd)),
                func.max(col(RunCharge.updated_at)),
            )
            .join(Benchmark, col(Benchmark.id) == col(RunCharge.run_id))
            .where(col(RunCharge.org_id) == org_id)
            .group_by(col(RunCharge.run_id), col(Benchmark.name), col(Benchmark.started_at))
            .order_by(col(Benchmark.started_at).desc())
            .limit(limit)
        )
        rows = cast(Sequence[tuple[UUID, str, Decimal, datetime]], self._session.exec(statement).all())
        return [RunChargeTotal(*row) for row in rows]


WalletRepositoryDependency = Annotated[WalletRepository, Depends(WalletRepository)]
