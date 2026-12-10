from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Annotated, Any, NamedTuple, cast
from uuid import UUID

from fastapi import Depends
from sqlalchemy import Select, and_, asc, case, delete, desc, or_, text
from sqlalchemy import select as sa_select
from sqlmodel import Session, col, func, select

from tracker.database.models import (
    Benchmark,
    ErrorResult,
    FinalEvaluation,
    PhaseDuration,
    RunCost,
    RunGroup,
    RunLaunch,
    RunVariant,
    Task,
    TaskBreakdown,
)
from tracker.database.session import get_session
from tracker.repositories.fuzzy import fuzzy_column_match, fuzzy_terms, session_dialect
from tracker.repositories.advisory_lock import advisory_lock_key
from tracker.domain import BenchmarkStatus, FailureCategory, FailurePhase, TaskStatus
from tracker.types import Order

ACTIVE_RUN_STATUSES = (BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.STOPPING)
PHASE_DURATION_MIN_SAMPLES = 20
_PHASE_COLUMNS = {
    FailurePhase.SANDBOX: col(TaskBreakdown.sandbox_build_duration),
    FailurePhase.AGENT: col(TaskBreakdown.agent_run_duration),
    FailurePhase.EVALUATION: col(TaskBreakdown.evaluation_run_duration),
}


class GroupFilters(NamedTuple):
    project_id: UUID | None = None
    name: str | None = None
    created_by: str | None = None
    statuses: Sequence[BenchmarkStatus] = ()
    created_after: datetime | None = None
    created_before: datetime | None = None
    include_archived: bool = False
    archived: bool = False
    order: Order = Order.DESC


class GroupRollup(NamedTuple):
    run_ids: list[UUID]
    status_counts: dict[BenchmarkStatus, int]
    variant_count: int
    cost_usd: float
    benchmarks: list[str]
    models: list[str]


class VariantRun(NamedTuple):
    id: UUID
    status: BenchmarkStatus
    final_score: float | None
    started_by_email: str | None


class VariantRollup(NamedTuple):
    runs: list[VariantRun]
    status_counts: dict[BenchmarkStatus, int]
    scored_trials: int
    score_sum: float
    score_square_sum: float
    cost_usd: float


class ErrorSignatureRow(NamedTuple):
    phase: FailurePhase | None
    category: FailureCategory | None
    signature: str
    message: str
    task_count: int
    run_count: int
    occurrences: int
    first_seen: datetime
    last_seen: datetime


class ActiveTaskRow(NamedTuple):
    run_id: UUID
    task_id: str
    benchmark_name: str
    status: TaskStatus
    phase_started_at: datetime


def group_status(status_counts: dict[BenchmarkStatus, int]) -> BenchmarkStatus | None:
    if any(status_counts.get(status) for status in ACTIVE_RUN_STATUSES):
        return BenchmarkStatus.IN_PROGRESS
    return next(
        (
            status
            for status in (BenchmarkStatus.ERROR, BenchmarkStatus.STOPPED, BenchmarkStatus.FINISHED)
            if status_counts.get(status)
        ),
        None,
    )


class RunGroupRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def end_transaction(self) -> None:
        self._session.commit()

    def save(self, *rows: RunGroup | RunLaunch) -> None:
        self._session.add_all(rows)
        self._session.flush()

    def get(self, org_id: UUID, group_id: UUID, *, for_update: bool = False) -> RunGroup | None:
        query = select(RunGroup).where(RunGroup.org_id == org_id, RunGroup.id == group_id)
        return self._session.exec(query.with_for_update() if for_update else query).first()

    def launch(self, org_id: UUID, launch_id: UUID) -> RunLaunch | None:
        return self._session.exec(
            select(RunLaunch).where(RunLaunch.org_id == org_id, RunLaunch.id == launch_id)
        ).first()

    def variant(self, candidate: RunVariant) -> RunVariant:
        existing = self._session.exec(
            select(RunVariant).where(
                RunVariant.group_id == candidate.group_id, RunVariant.identity == candidate.identity
            )
        ).first()
        if existing is not None:
            return existing
        self._session.add(candidate)
        self._session.flush()
        return candidate

    def run_variants(self, org_id: UUID, run_ids: Sequence[UUID]) -> dict[UUID, UUID | None]:
        rows = self._session.exec(
            select(Benchmark.id, Benchmark.variant_id).where(Benchmark.org_id == org_id, col(Benchmark.id).in_(run_ids))
        ).all()
        return dict(rows)

    def run_ids(self, group_id: UUID, statuses: Sequence[BenchmarkStatus]) -> list[UUID]:
        return list(
            self._session.exec(
                select(Benchmark.id)
                .where(
                    Benchmark.group_id == group_id,
                    col(Benchmark.status).in_(statuses),
                    col(Benchmark.archived_at).is_(None),
                )
                .order_by(col(Benchmark.started_at), col(Benchmark.id))
            ).all()
        )

    def retryable_run_ids(self, group_id: UUID) -> list[UUID]:
        retryable_task = (
            select(Task.id)
            .where(col(Task.benchmark) == Benchmark.id, col(Task.status).in_([TaskStatus.ERROR, TaskStatus.STOPPED]))
            .exists()
        )
        return list(
            self._session.exec(
                select(Benchmark.id)
                .where(
                    Benchmark.group_id == group_id,
                    col(Benchmark.archived_at).is_(None),
                    or_(
                        col(Benchmark.status) == BenchmarkStatus.ERROR,
                        and_(col(Benchmark.status) == BenchmarkStatus.FINISHED, retryable_task),
                    ),
                )
                .order_by(col(Benchmark.started_at), col(Benchmark.id))
            ).all()
        )

    def archive(self, group: RunGroup) -> RunGroup:
        group.archived_at = group.archived_at or datetime.now(UTC)
        self._session.add(group)
        self._session.commit()
        self._session.refresh(group)
        return group

    def restore(self, group: RunGroup) -> RunGroup:
        group.archived_at = None
        self._session.add(group)
        self._session.commit()
        self._session.refresh(group)
        return group

    def page(self, org_id: UUID, filters: GroupFilters, *, limit: int, offset: int) -> tuple[list[RunGroup], int]:
        query = select(RunGroup).where(RunGroup.org_id == org_id)
        if filters.project_id is not None:
            query = query.where(RunGroup.project_id == filters.project_id)
        if terms := fuzzy_terms(filters.name):
            dialect = session_dialect(self._session)
            for term in terms:
                query = query.where(fuzzy_column_match(col(RunGroup.name), term, dialect=dialect))
        if filters.created_by:
            query = query.where(func.lower(RunGroup.created_by_email) == filters.created_by.strip().lower())
        if filters.created_after is not None:
            query = query.where(RunGroup.created_at > filters.created_after)
        if filters.created_before is not None:
            query = query.where(RunGroup.created_at < filters.created_before)
        if filters.archived:
            query = query.where(col(RunGroup.archived_at).is_not(None))
        elif not filters.include_archived:
            query = query.where(col(RunGroup.archived_at).is_(None))
        if filters.statuses:
            query = query.where(col(RunGroup.id).in_(self._groups_in_status(query, filters.statuses)))
        total = self._session.exec(select(func.count()).select_from(query.subquery())).one()
        direction = desc if filters.order == Order.DESC else asc
        rows = self._session.exec(
            query.order_by(direction(RunGroup.created_at), direction(RunGroup.id)).limit(limit).offset(offset)
        ).all()
        return list(rows), total

    def _groups_in_status(self, groups: Any, statuses: Sequence[BenchmarkStatus]) -> Any:
        def runs_in(*matching: BenchmarkStatus) -> Any:
            return func.sum(case((col(Benchmark.status).in_(matching), 1), else_=0))

        derived = case(
            (runs_in(*ACTIVE_RUN_STATUSES) > 0, BenchmarkStatus.IN_PROGRESS.value),
            (runs_in(BenchmarkStatus.ERROR) > 0, BenchmarkStatus.ERROR.value),
            (runs_in(BenchmarkStatus.STOPPED) > 0, BenchmarkStatus.STOPPED.value),
            else_=BenchmarkStatus.FINISHED.value,
        )
        return (
            select(Benchmark.group_id)
            .where(col(Benchmark.group_id).in_(groups.with_only_columns(col(RunGroup.id))))
            .group_by(col(Benchmark.group_id))
            .having(derived.in_([status.value for status in statuses]))
        )

    def rollups(self, group_ids: Sequence[UUID]) -> dict[UUID, GroupRollup]:
        run_ids: dict[UUID, list[UUID]] = {group_id: [] for group_id in group_ids}
        status_counts: dict[UUID, dict[BenchmarkStatus, int]] = {group_id: {} for group_id in group_ids}
        for group_id, run_id, status in self._session.exec(
            select(Benchmark.group_id, Benchmark.id, Benchmark.status).where(col(Benchmark.group_id).in_(group_ids))
        ).all():
            assert group_id is not None
            run_ids[group_id].append(run_id)
            counts = status_counts[group_id]
            counts[BenchmarkStatus(status)] = counts.get(BenchmarkStatus(status), 0) + 1
        variant_counts = dict(
            self._session.exec(
                select(RunVariant.group_id, func.count())
                .where(col(RunVariant.group_id).in_(group_ids))
                .group_by(col(RunVariant.group_id))
            ).all()
        )
        costs = dict(
            self._session.exec(
                select(Benchmark.group_id, func.sum(RunCost.amount_usd))
                .join(RunCost, col(RunCost.benchmark_id) == col(Benchmark.id))
                .where(col(Benchmark.group_id).in_(group_ids))
                .group_by(col(Benchmark.group_id))
            ).all()
        )
        benchmarks: dict[UUID, set[str]] = {group_id: set() for group_id in group_ids}
        models: dict[UUID, set[str]] = {group_id: set() for group_id in group_ids}
        for group_id, benchmark_name, model in self._session.exec(
            select(RunVariant.group_id, RunVariant.benchmark_name, RunVariant.model)
            .where(col(RunVariant.group_id).in_(group_ids))
            .distinct()
        ).all():
            benchmarks[group_id].add(benchmark_name)
            if model is not None:
                models[group_id].add(model)
        return {
            group_id: GroupRollup(
                run_ids[group_id],
                status_counts[group_id],
                variant_counts.get(group_id, 0),
                costs.get(group_id) or 0.0,
                sorted(benchmarks[group_id]),
                sorted(models[group_id]),
            )
            for group_id in group_ids
        }

    def variants(self, group_id: UUID) -> list[tuple[RunVariant, VariantRollup]]:
        variants = self._session.exec(
            select(RunVariant).where(RunVariant.group_id == group_id).order_by(col(RunVariant.benchmark_name))
        ).all()
        runs: dict[UUID, list[VariantRun]] = {variant.id: [] for variant in variants}
        status_counts: dict[UUID, dict[BenchmarkStatus, int]] = {variant.id: {} for variant in variants}
        for run_id, variant_id, status, final_score, started_by_email in self._session.exec(
            select(
                Benchmark.id,
                Benchmark.variant_id,
                Benchmark.status,
                FinalEvaluation.final_score,
                Benchmark.started_by_email,
            )
            .outerjoin(FinalEvaluation, col(FinalEvaluation.benchmark) == col(Benchmark.id))
            .where(Benchmark.group_id == group_id)
            .order_by(col(Benchmark.started_at), col(Benchmark.id))
        ).all():
            assert variant_id is not None
            runs[variant_id].append(VariantRun(run_id, BenchmarkStatus(status), final_score, started_by_email))
            counts = status_counts[variant_id]
            counts[BenchmarkStatus(status)] = counts.get(BenchmarkStatus(status), 0) + 1
        costs = dict(
            self._session.exec(
                select(Benchmark.variant_id, func.sum(RunCost.amount_usd))
                .join(RunCost, col(RunCost.benchmark_id) == col(Benchmark.id))
                .where(Benchmark.group_id == group_id)
                .group_by(col(Benchmark.variant_id))
            ).all()
        )
        return [
            (
                variant,
                VariantRollup(
                    runs[variant.id],
                    status_counts[variant.id],
                    *_score_sums([run.final_score for run in runs[variant.id] if run.final_score is not None]),
                    costs.get(variant.id) or 0.0,
                ),
            )
            for variant in variants
        ]

    def error_signatures(self, group_id: UUID, *, limit: int) -> list[ErrorSignatureRow]:
        signature = func.coalesce(ErrorResult.cause_code, ErrorResult.error_type, ErrorResult.error_message)
        occurrences = func.count()
        statement = cast(
            Select[ErrorSignatureRow],
            sa_select(
                col(ErrorResult.phase),
                col(ErrorResult.category),
                signature,
                func.max(ErrorResult.error_message),
                func.count(func.distinct(Task.id)),
                func.count(func.distinct(Benchmark.id)),
                occurrences,
                func.min(ErrorResult.created_at),
                func.max(ErrorResult.created_at),
            )
            .join(Task, col(Task.id) == col(ErrorResult.task))
            .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
            .where(Benchmark.group_id == group_id)
            .group_by(col(ErrorResult.phase), col(ErrorResult.category), signature)
            .order_by(occurrences.desc(), signature)
            .limit(limit),
        )
        rows = self._session.exec(statement).all()
        return [ErrorSignatureRow(*row) for row in rows]

    def active_tasks(self, group_id: UUID) -> list[ActiveTaskRow]:
        statement = cast(
            Select[ActiveTaskRow],
            sa_select(
                col(Task.benchmark),
                col(Task.task_id),
                col(Benchmark.name),
                col(Task.status),
                func.coalesce(col(Task.phase_started_at), col(Task.started_at)),
            )
            .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
            .where(
                Benchmark.group_id == group_id,
                col(Task.status).in_([TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING]),
            ),
        )
        rows = self._session.exec(statement).all()
        return [ActiveTaskRow(*row) for row in rows]

    def error_count(self, org_id: UUID, group_id: UUID) -> int:
        signature = func.coalesce(ErrorResult.cause_code, ErrorResult.error_type, ErrorResult.error_message)
        signatures = (
            select(ErrorResult.phase, ErrorResult.category, signature)
            .join(Task, col(Task.id) == col(ErrorResult.task))
            .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
            .where(Benchmark.group_id == group_id, ErrorResult.org_id == org_id)
            .group_by(col(ErrorResult.phase), col(ErrorResult.category), signature)
            .subquery()
        )
        return self._session.exec(select(func.count()).select_from(signatures)).one()

    def long_running_count(self, org_id: UUID, group_id: UUID, *, now: datetime) -> int:
        return self._session.exec(
            select(func.count())
            .select_from(Task)
            .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
            .join(
                PhaseDuration,
                and_(
                    col(PhaseDuration.org_id) == col(Benchmark.org_id),
                    col(PhaseDuration.benchmark_name) == col(Benchmark.name),
                    or_(
                        and_(Task.status == TaskStatus.BUILDING, PhaseDuration.phase == FailurePhase.SANDBOX),
                        and_(Task.status == TaskStatus.IN_PROGRESS, PhaseDuration.phase == FailurePhase.AGENT),
                        and_(Task.status == TaskStatus.EVALUATING, PhaseDuration.phase == FailurePhase.EVALUATION),
                    ),
                ),
            )
            .where(
                Benchmark.group_id == group_id,
                Benchmark.org_id == org_id,
                func.extract("epoch", now - func.coalesce(col(Task.phase_started_at), col(Task.started_at)))
                > col(PhaseDuration.p90_seconds),
            )
        ).one()

    def phase_durations(
        self, org_id: UUID, benchmark_names: Sequence[str]
    ) -> dict[tuple[str, FailurePhase], PhaseDuration]:
        rows = self._session.exec(
            select(PhaseDuration).where(
                PhaseDuration.org_id == org_id, col(PhaseDuration.benchmark_name).in_(benchmark_names)
            )
        ).all()
        return {(row.benchmark_name, row.phase): row for row in rows}

    def refresh_phase_durations(self, since: datetime) -> int:
        if not self._session.execute(
            text("SELECT pg_try_advisory_xact_lock(:key)"), {"key": advisory_lock_key("phase-duration-refresh")}
        ).scalar_one():
            self._session.rollback()
            return 0
        computed_at = datetime.now(UTC)
        rows = [
            PhaseDuration(
                org_id=org_id,
                benchmark_name=name,
                phase=phase,
                p50_seconds=p50,
                p90_seconds=p90,
                samples=samples,
                computed_at=computed_at,
            )
            for phase, duration in _PHASE_COLUMNS.items()
            for org_id, name, p50, p90, samples in self._session.exec(
                cast(
                    Select[tuple[UUID, str, float, float, int]],
                    sa_select(
                        col(Benchmark.org_id),
                        col(Benchmark.name),
                        func.percentile_cont(0.5).within_group(duration),
                        func.percentile_cont(0.9).within_group(duration),
                        func.count(duration),
                    )
                    .select_from(Task)
                    .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
                    .join(TaskBreakdown, col(TaskBreakdown.id) == col(Task.task_breakdown))
                    .where(Task.status == TaskStatus.FINISHED, col(Task.finished_at) >= since, duration.is_not(None))
                    .group_by(col(Benchmark.org_id), col(Benchmark.name))
                    .having(func.count(duration) >= PHASE_DURATION_MIN_SAMPLES),
                )
            ).all()
        ]
        self._session.execute(delete(PhaseDuration))
        self._session.add_all(rows)
        self._session.commit()
        return len(rows)


RunGroupRepositoryDependency = Annotated[RunGroupRepository, Depends(RunGroupRepository)]


def _score_sums(scores: list[float]) -> tuple[int, float, float]:
    return len(scores), sum(scores), sum(score * score for score in scores)
