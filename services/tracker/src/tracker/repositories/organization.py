from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import Depends
from sqlalchemy import String, cast, func, or_, text
from sqlalchemy.exc import IntegrityError
from sqlmodel import Session, col, select

import tracker.config as config
from tracker.database.models import Benchmark, Org, OrgBillingContact, OrgRunHold
from tracker.database.session import get_session
from tracker.repositories.advisory_lock import advisory_lock_key
from tracker.secret_access import is_valsmith_org, may_use_shared_secrets

_INITIAL_HOLD_REASON = "Your Valkyrie balance is $0.00. Add funds in the console's Credits tab to start runs."


@dataclass(frozen=True)
class OrgDirectoryEntry:
    org_id: UUID
    name: str
    email: str | None
    billing_started_at: datetime | None
    has_payment_method: bool
    runs_count: int
    last_run_at: datetime | None
    held: bool
    hold_reason: str | None
    held_at: datetime | None


class OrganizationRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def get(self, org_id: UUID) -> Org | None:
        return self._session.get(Org, org_id)

    def lock_run_capacity(self, org_id: UUID) -> None:
        if self._session.get_bind().dialect.name == "postgresql":
            self._session.execute(
                text("SELECT pg_advisory_xact_lock(:key)"),
                {"key": advisory_lock_key(f"org-run-capacity:{org_id}")},
            )

    def lock_first_organization(self, user_id: str) -> None:
        if self._session.get_bind().dialect.name == "postgresql":
            self._session.execute(
                text("SELECT pg_advisory_xact_lock(:key)"),
                {"key": advisory_lock_key(f"first-organization:{user_id}")},
            )

    def start_billing(self, name: str, email: str, started_at: datetime) -> Org:
        if self.get_by_name(name) is None:
            self._session.add(Org(name=name))
            try:
                self._session.flush()
            except IntegrityError:
                self._session.rollback()
        org = self._session.exec(select(Org).where(Org.name == name)).one()
        existing_contact = self._session.get(OrgBillingContact, org.id)
        self._session.merge(
            OrgBillingContact(
                org_id=org.id,
                email=email,
                started_at=started_at,
                has_payment_method=False if existing_contact is None else existing_contact.has_payment_method,
            )
        )
        if (
            config.USAGE_EXPORT_TOKEN
            and not is_valsmith_org(org.name)
            and not may_use_shared_secrets(org.name)
            and self._session.get(OrgRunHold, org.id) is None
        ):
            self._session.add(OrgRunHold(org_id=org.id, reason=_INITIAL_HOLD_REASON, held_at=started_at))
        self._session.commit()
        return org

    def set_payment_method(self, org_id: UUID, has_payment_method: bool) -> bool:
        contact = self._session.get(OrgBillingContact, org_id)
        if contact is None:
            return False
        contact.has_payment_method = has_payment_method
        self._session.commit()
        return True

    def billing_contacts(self) -> list[tuple[Org, OrgBillingContact]]:
        statement = select(Org, OrgBillingContact).join(OrgBillingContact, col(Org.id) == col(OrgBillingContact.org_id))
        return list(self._session.exec(statement).all())

    def billing_contact(self, org_id: UUID) -> OrgBillingContact | None:
        return self._session.get(OrgBillingContact, org_id)

    def list_ids(self) -> list[UUID]:
        return list(self._session.exec(select(Org.id).order_by(col(Org.id))).all())

    def get_by_name(self, name: str) -> Org | None:
        return self._session.exec(select(Org).where(Org.name == name)).first()

    def project_limit_org(
        self, name: str | None, org_id: UUID | None, memberships: Collection[str] | None
    ) -> Org | None:
        if org_id is None:
            if memberships is not None and name not in memberships:
                return None
            return self.get_by_name(name) if name is not None else None
        by_id = col(Org.id) == org_id
        statement = select(Org).where(by_id)
        if name is not None:
            selected_id = select(Org.id).where(by_id | (col(Org.name) == name)).order_by(by_id.desc()).limit(1)
            statement = select(Org).where(col(Org.id) == selected_id.scalar_subquery())
        if memberships is not None:
            statement = statement.where(col(Org.name).in_(memberships))
        return self._session.exec(statement).first()

    def lock_by_id(self, org_id: UUID) -> Org | None:
        return self._session.exec(select(Org).where(Org.id == org_id).with_for_update(key_share=True)).first()

    def lock_by_name(self, name: str) -> Org | None:
        return self._session.exec(select(Org).where(Org.name == name).with_for_update()).first()

    def lock(self, org: Org, *, nowait: bool = False) -> None:
        self._session.refresh(org, with_for_update={"nowait": nowait})

    def commit_and_refresh(self, org: Org) -> None:
        self._session.commit()
        self._session.refresh(org)

    def create(self, name: str) -> None:
        self._session.add(Org(name=name))
        try:
            self._session.commit()
        except IntegrityError:
            self._session.rollback()

    def set_storage_key(self, org: Org, storage_key: str) -> None:
        org.storage_key = storage_key
        self._session.add(org)
        self.commit_and_refresh(org)

    def _directory_query(self):
        run_stats = (
            select(
                col(Benchmark.org_id).label("org_id"),
                func.count(col(Benchmark.id)).label("runs_count"),
                func.max(col(Benchmark.started_at)).label("last_run_at"),
            )
            .group_by(col(Benchmark.org_id))
            .subquery()
        )
        return (
            select(
                Org,
                OrgBillingContact,
                OrgRunHold,
                func.coalesce(run_stats.c.runs_count, 0).label("runs_count"),
                run_stats.c.last_run_at.label("last_run_at"),
            )
            .outerjoin(OrgBillingContact, col(Org.id) == col(OrgBillingContact.org_id))
            .outerjoin(OrgRunHold, col(Org.id) == col(OrgRunHold.org_id))
            .outerjoin(run_stats, col(Org.id) == run_stats.c.org_id),
            run_stats,
        )

    @staticmethod
    def _to_directory_entry(
        org: Org,
        contact: OrgBillingContact | None,
        hold: OrgRunHold | None,
        runs_count: int,
        last_run_at: datetime | None,
    ) -> OrgDirectoryEntry:
        return OrgDirectoryEntry(
            org_id=org.id,
            name=org.name,
            email=contact.email if contact is not None else None,
            billing_started_at=contact.started_at if contact is not None else None,
            has_payment_method=contact.has_payment_method if contact is not None else False,
            runs_count=int(runs_count),
            last_run_at=last_run_at,
            held=hold is not None,
            hold_reason=hold.reason if hold is not None else None,
            held_at=hold.held_at if hold is not None else None,
        )

    def list_directory(
        self,
        *,
        q: str | None = None,
        held_only: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[OrgDirectoryEntry], int]:
        statement, run_stats = self._directory_query()
        filters = []
        if held_only:
            filters.append(col(OrgRunHold.org_id).is_not(None))
        needle = q.strip() if q else ""
        if needle:
            pattern = f"%{needle}%"
            filters.append(
                or_(
                    col(Org.name).ilike(pattern),
                    col(OrgBillingContact.email).ilike(pattern),
                    cast(col(Org.id), String).ilike(pattern),
                )
            )
        if filters:
            statement = statement.where(*filters)
        total = int(self._session.exec(select(func.count()).select_from(statement.subquery())).one())
        latest = func.coalesce(col(OrgBillingContact.started_at), run_stats.c.last_run_at)
        rows = self._session.exec(
            statement.order_by(latest.desc().nullslast(), col(Org.name).asc()).offset(offset).limit(limit)
        ).all()
        return [
            self._to_directory_entry(org, contact, hold, runs_count, last_run_at)
            for org, contact, hold, runs_count, last_run_at in rows
        ], total

    def directory_entry(self, org_id: UUID) -> OrgDirectoryEntry | None:
        statement, _ = self._directory_query()
        row = self._session.exec(statement.where(col(Org.id) == org_id)).first()
        if row is None:
            return None
        org, contact, hold, runs_count, last_run_at = row
        return self._to_directory_entry(org, contact, hold, runs_count, last_run_at)


OrganizationRepositoryDependency = Annotated[OrganizationRepository, Depends(OrganizationRepository)]
