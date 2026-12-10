from typing import Annotated
from datetime import UTC, datetime, timedelta

from sqlalchemy import ColumnElement, func, text
from sqlalchemy.exc import IntegrityError
from fastapi import Depends
from sqlmodel import Session, col, delete, select

from tracker.database.session import get_session
from tracker.database.models import OrganizationInvite, OrganizationInviteEvent

INVITATION_LIFETIME = timedelta(days=14)


class OrganizationInviteRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def _live(self) -> ColumnElement[bool]:
        return col(OrganizationInvite.created_at) > datetime.now(UTC) - INVITATION_LIFETIME

    def acquire_invite_lock(self) -> None:
        bind = self._session.get_bind()
        if bind is not None and bind.dialect.name == "postgresql":
            self._session.exec(text("SELECT pg_advisory_xact_lock(hashtext('org-invite:quota'))"))

    def list_organizations(self, email: str | None) -> list[str]:
        return list(
            self._session.exec(
                select(OrganizationInvite.organization).where(OrganizationInvite.email == email, self._live())
            )
        )

    def list_emails(self, organization: str) -> list[str]:
        return list(
            self._session.exec(
                select(OrganizationInvite.email).where(OrganizationInvite.organization == organization, self._live())
            )
        )

    def has_live(self, organization: str, email: str) -> bool:
        return (
            self._session.exec(
                select(OrganizationInvite.email).where(
                    col(OrganizationInvite.organization) == organization,
                    col(OrganizationInvite.email) == email,
                    self._live(),
                )
            ).first()
            is not None
        )

    def count_live(self, organization: str) -> int:
        return (
            self._session.exec(
                select(func.count())
                .select_from(OrganizationInvite)
                .where(col(OrganizationInvite.organization) == organization, self._live())
            ).one()
            or 0
        )

    def count_events_by_inviter(self, user_id: str, since: datetime) -> int:
        return (
            self._session.exec(
                select(func.count())
                .select_from(OrganizationInviteEvent)
                .where(
                    col(OrganizationInviteEvent.invited_by) == user_id,
                    col(OrganizationInviteEvent.created_at) > since,
                )
            ).one()
            or 0
        )

    def count_events_by_organization(self, organization: str, since: datetime) -> int:
        return (
            self._session.exec(
                select(func.count())
                .select_from(OrganizationInviteEvent)
                .where(
                    col(OrganizationInviteEvent.organization) == organization,
                    col(OrganizationInviteEvent.created_at) > since,
                )
            ).one()
            or 0
        )

    def count_events_since(self, since: datetime) -> int:
        return (
            self._session.exec(
                select(func.count())
                .select_from(OrganizationInviteEvent)
                .where(col(OrganizationInviteEvent.created_at) > since)
            ).one()
            or 0
        )

    def record_event(self, organization: str, invited_by: str) -> None:
        self._session.add(OrganizationInviteEvent(organization=organization, invited_by=invited_by))
        self._session.commit()

    def save(self, invite: OrganizationInvite) -> None:
        self._session.merge(invite)
        try:
            self._session.commit()
        except IntegrityError:
            self._session.rollback()

    def delete(self, organization: str, email: str) -> bool:
        statement = delete(OrganizationInvite).where(
            col(OrganizationInvite.organization) == organization, col(OrganizationInvite.email) == email, self._live()
        )
        return self._session.exec(statement).rowcount > 0

    def commit(self) -> None:
        self._session.commit()


OrganizationInviteRepositoryDependency = Annotated[OrganizationInviteRepository, Depends(OrganizationInviteRepository)]
