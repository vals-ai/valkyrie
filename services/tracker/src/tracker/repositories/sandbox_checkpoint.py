from collections.abc import Collection, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Annotated
from uuid import UUID

from fastapi import Depends
from sqlalchemy import func, or_, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlmodel import Session, col, select

from tracker.config import SANDBOX_CHECKPOINT_RETAIN
from tracker.database.models import Benchmark, Org, SandboxCheckpointRecord, SandboxRecord
from tracker.database.session import get_session


CHECKPOINT_TTL = timedelta(hours=24)


class SandboxCheckpointRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def record(self, checkpoint: SandboxCheckpointRecord) -> None:
        statement = insert(SandboxCheckpointRecord).values(
            provider=checkpoint.provider,
            ref=checkpoint.ref,
            benchmark_id=checkpoint.benchmark_id,
            attempt_id=checkpoint.attempt_id,
            sandbox_id=checkpoint.sandbox_id,
            kind=checkpoint.kind,
            reason=checkpoint.reason,
            created_at=checkpoint.created_at,
            expires_at=checkpoint.created_at + CHECKPOINT_TTL if checkpoint.kind == "memory" else None,
        )
        self._session.exec(statement.on_conflict_do_nothing(index_elements=["provider", "ref"]))
        if checkpoint.kind == "memory":
            self._expire_older(checkpoint)

    def _expire_older(self, checkpoint: SandboxCheckpointRecord) -> None:
        row = SandboxCheckpointRecord
        older = (
            select(row.provider, row.ref)
            .where(
                row.benchmark_id == checkpoint.benchmark_id,
                row.attempt_id == checkpoint.attempt_id,
                row.kind == "memory",
                col(row.deleted_at).is_(None),
                col(row.expires_at) > checkpoint.created_at,
            )
            .order_by(col(row.created_at).desc(), col(row.ref).desc())
            .offset(max(1, SANDBOX_CHECKPOINT_RETAIN))
        )
        self._session.exec(
            update(row)
            .where(tuple_(col(row.provider), col(row.ref)).in_(older))
            .values(expires_at=checkpoint.created_at)
            .execution_options(synchronize_session=False)
        )

    def latest(self, benchmark_id: UUID, attempt_id: str, limit: int) -> Sequence[SandboxCheckpointRecord]:
        row = SandboxCheckpointRecord
        return self._session.exec(
            select(row)
            .where(row.benchmark_id == benchmark_id, row.attempt_id == attempt_id)
            .order_by(col(row.created_at).desc(), col(row.ref).desc())
            .limit(limit)
        ).all()

    def expired(self, now: datetime, limit: int) -> Sequence[SandboxCheckpointRecord]:
        row = SandboxCheckpointRecord
        return self._session.exec(
            select(row)
            .where(
                row.kind == "memory",
                col(row.deleted_at).is_(None),
                col(row.expires_at) <= now,
                or_(col(row.next_delete_at).is_(None), col(row.next_delete_at) <= now),
            )
            .order_by(col(row.expires_at), col(row.provider), col(row.ref))
            .limit(limit)
        ).all()

    def count_undeleted(self, expired_before: datetime) -> int:
        row = SandboxCheckpointRecord
        return self._session.exec(
            select(func.count())
            .select_from(row)
            .where(row.kind == "memory", col(row.deleted_at).is_(None), col(row.expires_at) <= expired_before)
        ).one()

    def accounts(self, ids: Collection[UUID]) -> Sequence[tuple[Benchmark, Org]]:
        if not ids:
            return []
        return self._session.exec(
            select(Benchmark, Org)
            .join(Org, col(Benchmark.org_id) == col(Org.id))
            .where(col(Benchmark.id).in_(ids))
            .order_by(col(Benchmark.started_at).desc())
        ).all()

    def mark_deleted(self, provider: str, ref: str, deleted_at: datetime) -> bool:
        result = self._session.exec(
            update(SandboxCheckpointRecord)
            .where(
                col(SandboxCheckpointRecord.provider) == provider,
                col(SandboxCheckpointRecord.ref) == ref,
                col(SandboxCheckpointRecord.deleted_at).is_(None),
            )
            .values(deleted_at=deleted_at)
        )
        return result.rowcount > 0

    def postpone_deletion(self, provider: str, ref: str, until: datetime) -> None:
        self._session.exec(
            update(SandboxCheckpointRecord)
            .where(
                col(SandboxCheckpointRecord.provider) == provider,
                col(SandboxCheckpointRecord.ref) == ref,
                col(SandboxCheckpointRecord.deleted_at).is_(None),
            )
            .values(next_delete_at=until)
        )

    def orphaned_refs(self, provider: str, attempts_by_ref: Mapping[str, str]) -> set[str]:
        row = SandboxCheckpointRecord
        recorded = self._session.exec(
            select(row.ref).where(row.provider == provider, col(row.ref).in_(attempts_by_ref))
        ).all()
        unrecorded = {ref: attempts_by_ref[ref] for ref in attempts_by_ref.keys() - set(recorded)}
        if not unrecorded:
            return set()
        ours = set(
            self._session.exec(
                select(SandboxRecord.attempt_id).where(col(SandboxRecord.attempt_id).in_(set(unrecorded.values())))
            ).all()
        )
        return {ref for ref, attempt_id in unrecorded.items() if attempt_id in ours}

    def benchmarks_since(self, since: datetime) -> set[UUID]:
        recorded = select(SandboxCheckpointRecord.benchmark_id).where(
            SandboxCheckpointRecord.kind == "memory", col(SandboxCheckpointRecord.created_at) >= since
        )
        sandboxes = select(SandboxRecord.benchmark_id).where(
            SandboxRecord.provider == "daytona_v2", col(SandboxRecord.created_at) >= since
        )
        return set(self._session.exec(recorded.distinct()).all()) | set(self._session.exec(sandboxes.distinct()).all())


SandboxCheckpointRepositoryDependency = Annotated[SandboxCheckpointRepository, Depends(SandboxCheckpointRepository)]
