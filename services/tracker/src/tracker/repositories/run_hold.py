from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import Depends
from sqlalchemy import delete
from sqlmodel import Session, col, select

from tracker.database.models import OrgRunHold
from tracker.database.session import get_session


class RunHoldRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def get(self, org_id: UUID) -> OrgRunHold | None:
        return self._session.get(OrgRunHold, org_id)

    def held_org_ids(self) -> list[UUID]:
        return list(self._session.exec(select(OrgRunHold.org_id).order_by(col(OrgRunHold.org_id))).all())

    def hold(self, org_id: UUID, reason: str, held_at: datetime) -> None:
        existing = self.get(org_id)
        if existing is None:
            self._session.add(OrgRunHold(org_id=org_id, reason=reason, held_at=held_at))
        else:
            existing.reason = reason
        self._session.commit()

    def release(self, org_id: UUID) -> None:
        self._session.exec(delete(OrgRunHold).where(col(OrgRunHold.org_id) == org_id))
        self._session.commit()


RunHoldRepositoryDependency = Annotated[RunHoldRepository, Depends()]
