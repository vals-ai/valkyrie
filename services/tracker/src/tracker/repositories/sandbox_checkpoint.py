from collections.abc import Collection, Sequence
from datetime import datetime, timedelta
from typing import Annotated
from uuid import UUID

from fastapi import Depends
from sqlalchemy import tuple_, update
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

    def expired(self, now: datetime, limit: int) -> Sequence[SandboxCheckpointRecord]:
        row = SandboxCheckpointRecord
        return self._session.exec(
            select(row)
            .where(row.kind == "memory", col(row.deleted_at).is_(None), col(row.expires_at) <= now)
            .order_by(col(row.expires_at), col(row.provider), col(row.ref))
            .limit(limit)
        ).all()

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
            .values(expires_at=until)
        )

    def recorded_refs(self, provider: str, refs: Collection[str]) -> set[str]:
        if not refs:
            return set()
        return set(
            self._session.exec(
                select(SandboxCheckpointRecord.ref).where(
                    col(SandboxCheckpointRecord.provider) == provider, col(SandboxCheckpointRecord.ref).in_(refs)
                )
            ).all()
        )

    def benchmarks_since(self, since: datetime) -> set[UUID]:
        recorded = select(SandboxCheckpointRecord.benchmark_id).where(
            SandboxCheckpointRecord.kind == "memory", col(SandboxCheckpointRecord.created_at) >= since
        )
        sandboxes = select(SandboxRecord.benchmark_id).where(
            SandboxRecord.provider == "daytona_v2", col(SandboxRecord.created_at) >= since
        )
        return set(self._session.exec(recorded.distinct()).all()) | set(self._session.exec(sandboxes.distinct()).all())


SandboxCheckpointRepositoryDependency = Annotated[SandboxCheckpointRepository, Depends(SandboxCheckpointRepository)]
