from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Annotated

from fastapi import Depends
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlmodel import Session, col, select

from tracker.database.models import AccessKeyUsage
from tracker.database.session import get_session


class AccessKeyUsageRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def record_batch(self, entries: Mapping[tuple[str, str], datetime]) -> None:
        statement = (sqlite_insert if self._session.get_bind().dialect.name == "sqlite" else insert)(
            AccessKeyUsage
        ).values(
            [
                {"organization": organization, "key_id": key_id, "last_used_at": last_used}
                for (organization, key_id), last_used in sorted(entries.items())
            ]
        )
        self._session.exec(
            statement.on_conflict_do_update(
                index_elements=["organization", "key_id"],
                set_={"last_used_at": statement.excluded.last_used_at},
                where=col(AccessKeyUsage.last_used_at) < statement.excluded.last_used_at,
            )
        )
        self._session.commit()

    def last_used(self, organization: str, key_ids: Sequence[str]) -> dict[str, datetime]:
        return dict(
            self._session.exec(
                select(AccessKeyUsage.key_id, AccessKeyUsage.last_used_at).where(
                    AccessKeyUsage.organization == organization, col(AccessKeyUsage.key_id).in_(key_ids)
                )
            ).all()
        )


AccessKeyUsageRepositoryDependency = Annotated[AccessKeyUsageRepository, Depends(AccessKeyUsageRepository)]
