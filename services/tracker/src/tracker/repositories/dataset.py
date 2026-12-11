from typing import Annotated
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError
from fastapi import Depends
from sqlmodel import Session, col, select

from tracker.database.session import get_session
from tracker.database.models import Dataset
from tracker.repositories.dataset_upload import DatasetUploadRepository
from tracker.exceptions import DatasetNameTakenError, ResourceArchivedError
from tracker.repositories.fuzzy import fuzzy_any_column_match, fuzzy_terms, session_dialect


def _now() -> datetime:
    return datetime.now(UTC)


class DatasetRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def create(
        self,
        benchmark_definition_id: UUID,
        name: str,
        description: str,
        created_by_email: str | None,
        *,
        dataset_id: UUID | None = None,
        commit: bool = True,
        builtin_key: str | None = None,
    ) -> Dataset:
        abandoned = self._session.exec(
            select(Dataset)
            .where(
                col(Dataset.benchmark_definition_id) == benchmark_definition_id,
                col(Dataset.name) == name,
                col(Dataset.pending),
            )
            .with_for_update()
        ).first()
        if abandoned is not None and DatasetUploadRepository(self._session).lock_active_uploads(abandoned.id) == []:
            abandoned.pending = False
            abandoned.description = description
            abandoned.created_by_email = created_by_email
            abandoned.archived_at = None
            abandoned.created_at = abandoned.updated_at = _now()
            if commit:
                self._session.commit()
            else:
                self._session.flush()
            return abandoned
        dataset = Dataset(
            builtin_key=builtin_key,
            benchmark_definition_id=benchmark_definition_id,
            name=name,
            description=description,
            created_by_email=created_by_email,
            id=dataset_id if dataset_id is not None else uuid4(),
        )
        self._session.add(dataset)
        try:
            if commit:
                self._session.commit()
            else:
                self._session.flush()
        except IntegrityError as error:
            if commit:
                self._session.rollback()
            raise DatasetNameTakenError(name) from error
        return dataset

    def get(self, benchmark_definition_id: UUID, name: str, *, include_pending: bool = False) -> Dataset | None:
        return self._session.exec(
            self._of(benchmark_definition_id, include_pending).where(col(Dataset.name) == name)
        ).first()

    def list_all(
        self,
        benchmark_definition_id: UUID,
        include_archived: bool = False,
        archived: bool | None = None,
        q: str | None = None,
    ) -> list[Dataset]:
        query = self._of(benchmark_definition_id).order_by(col(Dataset.name))
        if archived is True:
            query = query.where(col(Dataset.archived_at).is_not(None))
        elif archived is False or not include_archived:
            query = query.where(col(Dataset.archived_at).is_(None))
        if terms := fuzzy_terms(q):
            dialect = session_dialect(self._session)
            columns = (col(Dataset.name), col(Dataset.description))
            for term in terms:
                query = query.where(fuzzy_any_column_match(columns, term, dialect=dialect))
        return list(self._session.exec(query).all())

    def update_description(
        self, benchmark_definition_id: UUID, name: str, description: str, *, allowed_id: UUID | None = None
    ) -> Dataset | None:
        dataset = self.get(benchmark_definition_id, name)
        if dataset is None or (allowed_id is not None and dataset.id != allowed_id):
            return None
        if dataset.archived_at is not None:
            raise ResourceArchivedError("Dataset", name)
        dataset.description = description
        dataset.updated_at = _now()
        self._session.commit()
        return dataset

    def archive(self, benchmark_definition_id: UUID, name: str) -> Dataset | None:
        dataset = self.get(benchmark_definition_id, name)
        if dataset is None or dataset.archived_at is not None:
            return dataset
        dataset.archived_at = dataset.updated_at = _now()
        self._session.commit()
        return dataset

    def restore(self, benchmark_definition_id: UUID, name: str) -> Dataset | None:
        dataset = self.get(benchmark_definition_id, name)
        if dataset is None or dataset.archived_at is None:
            return dataset
        dataset.archived_at = None
        dataset.updated_at = _now()
        self._session.commit()
        return dataset

    @staticmethod
    def _of(benchmark_definition_id: UUID, include_pending: bool = False):
        query = select(Dataset).where(col(Dataset.benchmark_definition_id) == benchmark_definition_id)
        return query if include_pending else query.where(~col(Dataset.pending))


DatasetRepositoryDependency = Annotated[DatasetRepository, Depends(DatasetRepository)]
