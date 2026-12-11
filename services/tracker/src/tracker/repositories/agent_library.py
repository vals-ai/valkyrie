from typing import Annotated
from uuid import UUID

from fastapi import Depends
from sqlmodel import Session, col, delete, select

from tracker.database.models import AgentLibraryEntry
from tracker.database.session import get_session
from tracker.repositories.fuzzy import fuzzy_column_match, fuzzy_terms, session_dialect


class AgentLibraryRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def list_all(self, org_id: UUID, q: str | None = None) -> list[AgentLibraryEntry]:
        query = select(AgentLibraryEntry).where(col(AgentLibraryEntry.org_id) == org_id)
        if terms := fuzzy_terms(q):
            dialect = session_dialect(self._session)
            for term in terms:
                query = query.where(fuzzy_column_match(col(AgentLibraryEntry.name), term, dialect=dialect))
        return list(self._session.exec(query.order_by(col(AgentLibraryEntry.name))))

    def get(self, org_id: UUID, name: str) -> AgentLibraryEntry | None:
        return self._session.get(AgentLibraryEntry, (org_id, name))

    def save(self, entry: AgentLibraryEntry) -> None:
        self._session.merge(entry)
        self._session.commit()

    def record_defaults(self, entries: list[AgentLibraryEntry]) -> None:
        for entry in entries:
            existing = self.get(entry.org_id, entry.name)
            if existing is None:
                self._session.add(entry)
            elif existing.builtin_key is None and existing.uploaded_by_email == entry.uploaded_by_email:
                existing.builtin_key = entry.builtin_key
                existing.secret_names = entry.secret_names
                existing.last_modified = entry.last_modified

    def delete(self, org_id: UUID, name: str) -> None:
        self._session.exec(
            delete(AgentLibraryEntry).where(
                col(AgentLibraryEntry.org_id) == org_id, col(AgentLibraryEntry.name) == name
            )
        )
        self._session.commit()


AgentLibraryRepositoryDependency = Annotated[AgentLibraryRepository, Depends(AgentLibraryRepository)]
