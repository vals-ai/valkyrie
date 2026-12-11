from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from fastapi import Depends
from sqlmodel import Session, col, func, select, update

from tracker.database.session import get_session
from tracker.database.models import BenchmarkDefinition, Dataset
from tracker.exceptions import BenchmarkNameTakenError, ResourceArchivedError
from tracker.repositories.fuzzy import fuzzy_any_column_match, fuzzy_terms, session_dialect


def _now() -> datetime:
    return datetime.now(UTC)


class BenchmarkDefinitionRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def create(
        self,
        org_id: UUID,
        name: str,
        description: str,
        created_by_email: str | None,
        *,
        commit: bool = True,
        builtin_key: str | None = None,
    ) -> BenchmarkDefinition:
        benchmark = BenchmarkDefinition(
            org_id=org_id,
            name=name,
            description=description,
            created_by_email=created_by_email,
            builtin_key=builtin_key,
        )
        self._session.add(benchmark)
        try:
            if commit:
                self._session.commit()
            else:
                self._session.flush()
        except IntegrityError as error:
            if commit:
                self._session.rollback()
            raise BenchmarkNameTakenError(name) from error
        return benchmark

    def get(
        self, org_id: UUID, name: str, lock: Literal["share", "update"] | None = None
    ) -> BenchmarkDefinition | None:
        query = self._owned(org_id).where(col(BenchmarkDefinition.name) == name)
        if lock is not None:
            query = query.with_for_update(read=lock == "share")
        return self._session.exec(query).first()

    def list_all(
        self,
        org_id: UUID,
        include_archived: bool = False,
        archived: bool | None = None,
        q: str | None = None,
    ) -> list[BenchmarkDefinition]:
        query = self._owned(org_id).order_by(col(BenchmarkDefinition.name))
        if archived is True:
            query = query.where(col(BenchmarkDefinition.archived_at).is_not(None))
        elif archived is False or not include_archived:
            query = query.where(col(BenchmarkDefinition.archived_at).is_(None))
        if terms := fuzzy_terms(q):
            dialect = session_dialect(self._session)
            columns = (col(BenchmarkDefinition.name), col(BenchmarkDefinition.description))
            for term in terms:
                query = query.where(fuzzy_any_column_match(columns, term, dialect=dialect))
        return list(self._session.exec(query).all())

    def active_dataset_counts(self, benchmark_ids: Sequence[UUID]) -> dict[UUID, int]:
        return dict(
            self._session.exec(
                select(Dataset.benchmark_definition_id, func.count())
                .where(
                    col(Dataset.benchmark_definition_id).in_(benchmark_ids),
                    col(Dataset.archived_at).is_(None),
                    ~col(Dataset.pending),
                )
                .group_by(col(Dataset.benchmark_definition_id))
            ).all()
        )

    def update_description(self, org_id: UUID, name: str, description: str) -> BenchmarkDefinition | None:
        benchmark = self.get(org_id, name, "update")
        if benchmark is None:
            return None
        if benchmark.archived_at is not None:
            raise ResourceArchivedError("Benchmark", name)
        benchmark.description = description
        benchmark.updated_at = _now()
        self._session.commit()
        return benchmark

    def archive(self, org_id: UUID, name: str) -> BenchmarkDefinition | None:
        benchmark = self.get(org_id, name, "update")
        if benchmark is None or benchmark.archived_at is not None:
            return benchmark
        benchmark.archived_at = benchmark.updated_at = _now()
        self._session.exec(
            update(Dataset)
            .where(col(Dataset.benchmark_definition_id) == benchmark.id, col(Dataset.archived_at).is_(None))
            .values(archived_at=benchmark.archived_at, updated_at=benchmark.updated_at)
        )
        self._session.commit()
        return benchmark

    def restore(self, org_id: UUID, name: str) -> BenchmarkDefinition | None:
        benchmark = self.get(org_id, name, "update")
        if benchmark is None or benchmark.archived_at is None:
            return benchmark
        benchmark.archived_at = None
        benchmark.updated_at = _now()
        self._session.commit()
        return benchmark

    @staticmethod
    def _owned(org_id: UUID):
        return select(BenchmarkDefinition).where(col(BenchmarkDefinition.org_id) == org_id)


BenchmarkDefinitionRepositoryDependency = Annotated[
    BenchmarkDefinitionRepository, Depends(BenchmarkDefinitionRepository)
]
