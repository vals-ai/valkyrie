from datetime import datetime
from typing import Annotated, Any, cast

from fastapi import Depends
from sqlalchemy import null, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Engine
from sqlmodel import Session, col, select

from tracker.database.models import AccessKeyListing
from tracker.database.session import get_session


class AccessKeyListingRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    @property
    def bind(self) -> Engine:
        return cast(Engine, self._session.get_bind())

    def _insert(self) -> Any:
        return (sqlite_insert if self._session.get_bind().dialect.name == "sqlite" else insert)(AccessKeyListing)

    def get(self, organization: str) -> AccessKeyListing | None:
        return self._session.exec(
            select(AccessKeyListing)
            .where(AccessKeyListing.organization == organization)
            .execution_options(populate_existing=True)
        ).first()

    def save(
        self, organization: str, generation: int | None, keys: list[dict[str, Any]], refreshed_at: datetime
    ) -> None:
        if generation is None:
            self._session.exec(
                self._insert()
                .values(organization=organization, generation=0, keys=keys, refreshed_at=refreshed_at)
                .on_conflict_do_nothing(index_elements=["organization"])
            )
        else:
            self._session.exec(
                update(AccessKeyListing)
                .where(
                    col(AccessKeyListing.organization) == organization,
                    col(AccessKeyListing.generation) == generation,
                )
                .values(keys=keys, refreshed_at=refreshed_at)
            )
        self._session.commit()

    def invalidate(self, organization: str) -> None:
        statement = self._insert().values(organization=organization, generation=1, keys=null(), refreshed_at=None)
        self._session.exec(
            statement.on_conflict_do_update(
                index_elements=["organization"],
                set_={"generation": col(AccessKeyListing.generation) + 1, "keys": null(), "refreshed_at": None},
            )
        )
        self._session.commit()


AccessKeyListingRepositoryDependency = Annotated[AccessKeyListingRepository, Depends(AccessKeyListingRepository)]
