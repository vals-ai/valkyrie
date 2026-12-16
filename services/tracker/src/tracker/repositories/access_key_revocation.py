from collections.abc import Sequence
from typing import Annotated

from fastapi import Depends
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlmodel import Session

from tracker.database.models import AccessKeyRevocation
from tracker.database.session import get_session


class AccessKeyRevocationRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def is_revoked(self, key_id: str) -> bool:
        return self._session.get(AccessKeyRevocation, key_id) is not None

    def revoke(self, key_ids: Sequence[str]) -> None:
        if not key_ids:
            return
        self._session.exec(
            (sqlite_insert if self._session.get_bind().dialect.name == "sqlite" else insert)(AccessKeyRevocation)
            .values([{"key_id": key_id} for key_id in key_ids])
            .on_conflict_do_nothing()
        )
        self._session.commit()


AccessKeyRevocationRepositoryDependency = Annotated[
    AccessKeyRevocationRepository, Depends(AccessKeyRevocationRepository)
]
