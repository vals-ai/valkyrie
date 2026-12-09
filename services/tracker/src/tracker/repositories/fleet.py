from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Annotated, Any, Literal, cast
from uuid import UUID

from fastapi import Depends
from sqlalchemy import ColumnElement, String, and_, case, literal_column, or_
from sqlalchemy import cast as sql_cast
from sqlalchemy import select as sa_select
from sqlmodel import Session, col, func, select
from sqlmodel.sql.expression import Select

from tracker.database.models import Benchmark, ErrorResult, Org, PhaseDuration, RunCost, Task
from tracker.database.session import get_session
from tracker.domain import BenchmarkStatus, FailureCategory, FailurePhase, TaskStatus

RUNNING_TASK_STATUSES = (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)
ACTIVE_RUN_STATUSES = (BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.STOPPING)
SETTLED_TASK_STATUSES = (TaskStatus.FINISHED, TaskStatus.ERROR)
REPORTING_ZONE_NAME = "America/Los_Angeles"
DURATION_BINS = 16
OPTION_LIMIT = 200

Step = Literal["5m", "1h", "1d", "1w"]
Dimension = Literal["organization", "user", "agent", "model", "dataset"]
FleetFilters = Mapping[Dimension, Sequence[str]]


@dataclass(frozen=True)
class FleetRun:
    org_id: UUID
    started_by_email: str | None
    status: BenchmarkStatus
    started_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class FleetTask:
    org_id: UUID
    status: TaskStatus
    started_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class FleetCost:
    org_id: UUID
    started_by_email: str | None
    cost_type: str
    provider: str
    amount_usd: float
    incurred_at: datetime


@dataclass(frozen=True)
class FleetFailure:
    category: FailureCategory | None
    phase: FailurePhase | None
    count: int


@dataclass(frozen=True)
class FleetPhase:
    phase: FailurePhase
    p50_seconds: float
    p90_seconds: float
    samples: int


@dataclass(frozen=True)
class FleetLive:
    runs_in_progress: int
    tasks_queued: int
    tasks_running: int
    oldest_queued_at: datetime | None


@dataclass(frozen=True)
class FleetSpan:
    start: datetime
    end: datetime
    step: Step | None = None
    filters: FleetFilters = field(default_factory=dict)
    by: Dimension | None = None


@dataclass(frozen=True)
class FleetRunCounts:
    bucket: datetime | None
    key: str | None
    runs: int
    errored: int
    users: int
    organizations: int


@dataclass(frozen=True)
class FleetTaskCounts:
    bucket: datetime | None
    key: str | None
    finished: int
    errored: int


@dataclass(frozen=True)
class FleetPercentiles:
    bucket: datetime | None
    key: str | None
    p50_seconds: float | None
    p90_seconds: float | None
    p99_seconds: float | None
    samples: int


@dataclass(frozen=True)
class FleetAmount:
    bucket: datetime | None
    key: str | None
    group: str
    amount: float


def _bucket(moment: Any, step: Step, naive: bool) -> ColumnElement[Any]:
    if naive:
        moment = func.timezone("UTC", moment)
    if step == "5m":
        return func.date_bin(literal_column("interval '5 minutes'"), moment, literal_column("timestamptz '2000-01-01'"))
    if step == "1h":
        return func.date_trunc("hour", moment)
    local = func.timezone(REPORTING_ZONE_NAME, moment)
    return func.timezone(REPORTING_ZONE_NAME, func.date_trunc("day" if step == "1d" else "week", local))


def _dimension(dimension: Dimension) -> ColumnElement[Any]:
    match dimension:
        case "organization":
            return sql_cast(col(Benchmark.org_id), String)
        case "user":
            return func.lower(col(Benchmark.started_by_email))
        case "agent":
            return cast(ColumnElement[Any], Benchmark.agent_name)
        case "model":
            return cast(ColumnElement[Any], Benchmark.agent_model)
        case "dataset":
            return cast(ColumnElement[Any], Benchmark.shown_dataset)


def _filters(filters: FleetFilters) -> list[ColumnElement[bool]]:
    return [_dimension(dimension).in_(values) for dimension, values in filters.items() if values]


def _grouping(
    span: FleetSpan, moment: Any, naive: bool = True
) -> tuple[list[ColumnElement[Any]], list[ColumnElement[Any]]]:
    bucket = _bucket(moment, span.step, naive) if span.step else None
    key = _dimension(span.by) if span.by else None
    columns: list[ColumnElement[Any]] = [
        (bucket if bucket is not None else literal_column("NULL")).label("bucket"),
        (key if key is not None else literal_column("NULL")).label("key"),
    ]
    return columns, [expression for expression in (bucket, key) if expression is not None]


def _scope(span: FleetSpan) -> list[ColumnElement[bool]]:
    clauses = _filters(span.filters)
    if span.by:
        clauses.append(_dimension(span.by).is_not(None))
    return clauses


def _task_seconds() -> ColumnElement[Any]:
    return func.extract("epoch", col(Task.finished_at) - col(Task.started_at))


def _spend_category() -> ColumnElement[str]:
    provider = func.lower(col(RunCost.provider))
    return case(
        (col(RunCost.cost_type) == "model", "generation"),
        (col(RunCost.cost_type) == "search", "search"),
        (and_(col(RunCost.cost_type) == "sandbox", provider.in_(("daytona", "modal"))), provider),
        else_="compute",
    )


class FleetRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def organization_names(self) -> dict[UUID, str]:
        return {org_id: name for org_id, name in self._session.exec(select(Org.id, Org.name)).all()}

    def user_count(self) -> int:
        return self._session.exec(
            select(func.count(func.distinct(func.lower(col(Benchmark.started_by_email))))).where(
                col(Benchmark.started_by_email).is_not(None)
            )
        ).one()

    def first_run_by_user(self) -> dict[str, datetime]:
        email = func.lower(col(Benchmark.started_by_email))
        statement = cast(
            Select[tuple[str, datetime]],
            sa_select(email, func.min(col(Benchmark.started_at)))
            .where(col(Benchmark.started_by_email).is_not(None))
            .group_by(email),
        )
        return dict(self._session.exec(statement).all())

    def first_run_by_organization(self) -> dict[UUID, datetime]:
        statement = cast(
            Select[tuple[UUID, datetime]],
            sa_select(col(Benchmark.org_id), func.min(col(Benchmark.started_at))).group_by(col(Benchmark.org_id)),
        )
        return dict(self._session.exec(statement).all())

    def runs_since(self, since: datetime) -> list[FleetRun]:
        statement = cast(
            Select[tuple[UUID, str | None, BenchmarkStatus, datetime, datetime | None]],
            sa_select(
                col(Benchmark.org_id),
                col(Benchmark.started_by_email),
                col(Benchmark.status),
                col(Benchmark.started_at),
                col(Benchmark.finished_at),
            ).where(or_(col(Benchmark.started_at) >= since, col(Benchmark.finished_at) >= since)),
        )
        rows = self._session.exec(statement).all()
        return [
            FleetRun(org_id, email, BenchmarkStatus(status), started_at, finished_at)
            for org_id, email, status, started_at, finished_at in rows
        ]

    def tasks_since(self, since: datetime) -> list[FleetTask]:
        statement = cast(
            Select[tuple[UUID, TaskStatus, datetime, datetime | None]],
            sa_select(col(Task.org_id), col(Task.status), col(Task.started_at), col(Task.finished_at)).where(
                or_(col(Task.started_at) >= since, col(Task.finished_at) >= since)
            ),
        )
        rows = self._session.exec(statement).all()
        return [
            FleetTask(org_id, TaskStatus(status), started_at, finished_at)
            for org_id, status, started_at, finished_at in rows
        ]

    def costs_since(self, since: datetime) -> list[FleetCost]:
        incurred_at = func.coalesce(col(RunCost.usage_end), col(Benchmark.finished_at), col(Benchmark.started_at))
        statement = cast(
            Select[tuple[UUID, str | None, str, str, float, datetime]],
            sa_select(
                col(Benchmark.org_id),
                col(Benchmark.started_by_email),
                col(RunCost.cost_type),
                col(RunCost.provider),
                col(RunCost.amount_usd),
                incurred_at,
            )
            .join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id))
            .where(col(RunCost.updated_at) >= since, incurred_at >= since),
        )
        rows = self._session.exec(statement).all()
        return [
            FleetCost(org_id, email, cost_type, provider, float(amount), incurred)
            for org_id, email, cost_type, provider, amount, incurred in rows
        ]

    def failures_since(self, since: datetime) -> list[FleetFailure]:
        count = func.count()
        rows = self._session.exec(
            select(ErrorResult.category, ErrorResult.phase, count)
            .where(col(ErrorResult.created_at) >= since)
            .group_by(col(ErrorResult.category), col(ErrorResult.phase))
            .order_by(count.desc())
        ).all()
        return [
            FleetFailure(
                FailureCategory(category) if category else None, FailurePhase(phase) if phase else None, int(total)
            )
            for category, phase, total in rows
        ]

    def phase_durations(self) -> list[FleetPhase]:
        samples = func.sum(PhaseDuration.samples)
        rows = self._session.exec(
            select(
                PhaseDuration.phase,
                func.sum(col(PhaseDuration.p50_seconds) * col(PhaseDuration.samples)) / samples,
                func.sum(col(PhaseDuration.p90_seconds) * col(PhaseDuration.samples)) / samples,
                samples,
            )
            .where(col(PhaseDuration.samples) > 0)
            .group_by(col(PhaseDuration.phase))
        ).all()
        return [FleetPhase(FailurePhase(phase), float(p50), float(p90), int(total)) for phase, p50, p90, total in rows]

    def live(self) -> FleetLive:
        runs = self._session.exec(
            select(func.count()).select_from(Benchmark).where(col(Benchmark.status).in_(ACTIVE_RUN_STATUSES))
        ).one()
        queued, oldest = self._session.exec(
            select(func.count(), func.min(Task.started_at)).where(col(Task.status) == TaskStatus.PENDING)
        ).one()
        running = self._session.exec(
            select(func.count()).select_from(Task).where(col(Task.status).in_(RUNNING_TASK_STATUSES))
        ).one()
        return FleetLive(runs, queued, running, oldest)

    def run_counts(self, span: FleetSpan) -> list[FleetRunCounts]:
        columns, grouping = _grouping(span, col(Benchmark.started_at))
        statement = (
            sa_select(
                *columns,
                func.count(),
                func.count().filter(col(Benchmark.status) == BenchmarkStatus.ERROR),
                func.count(func.distinct(func.lower(col(Benchmark.started_by_email)))),
                func.count(func.distinct(col(Benchmark.org_id))),
            )
            .where(col(Benchmark.started_at) >= span.start, col(Benchmark.started_at) < span.end, *_scope(span))
            .group_by(*grouping)
        )
        return [
            FleetRunCounts(bucket, key, int(runs), int(errored), int(users), int(organizations))
            for bucket, key, runs, errored, users, organizations in self._rows(statement)
        ]

    def task_counts(self, span: FleetSpan) -> list[FleetTaskCounts]:
        columns, grouping = _grouping(span, col(Task.finished_at))
        statement = (
            sa_select(
                *columns,
                func.count().filter(col(Task.status) == TaskStatus.FINISHED),
                func.count().filter(col(Task.status) == TaskStatus.ERROR),
            )
            .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
            .where(*self._settled(span), col(Task.status).in_(SETTLED_TASK_STATUSES))
            .group_by(*grouping)
        )
        return [
            FleetTaskCounts(bucket, key, int(finished), int(errored))
            for bucket, key, finished, errored in self._rows(statement)
        ]

    def task_percentiles(self, span: FleetSpan) -> list[FleetPercentiles]:
        columns, grouping = _grouping(span, col(Task.finished_at))
        seconds = _task_seconds()
        statement = (
            sa_select(
                *columns,
                func.percentile_cont(0.5).within_group(seconds),
                func.percentile_cont(0.9).within_group(seconds),
                func.percentile_cont(0.99).within_group(seconds),
                func.count(),
            )
            .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
            .where(*self._settled(span), col(Task.status) == TaskStatus.FINISHED)
            .group_by(*grouping)
        )
        return [
            FleetPercentiles(bucket, key, _float(p50), _float(p90), _float(p99), int(samples))
            for bucket, key, p50, p90, p99, samples in self._rows(statement)
        ]

    def duration_histogram(self, span: FleetSpan) -> list[FleetAmount]:
        columns, grouping = _grouping(span, col(Task.finished_at))
        seconds = func.greatest(_task_seconds(), 1)
        bin_index = func.least(func.floor(func.log(2.0, seconds)), DURATION_BINS - 1)
        statement = (
            sa_select(*columns, sql_cast(bin_index, String), func.count())
            .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
            .where(*self._settled(span), col(Task.status) == TaskStatus.FINISHED)
            .group_by(*grouping, bin_index)
        )
        return [
            FleetAmount(bucket, key, str(int(float(group))), float(count))
            for bucket, key, group, count in self._rows(statement)
        ]

    def error_counts(self, span: FleetSpan) -> list[FleetAmount]:
        columns, grouping = _grouping(span, col(ErrorResult.created_at))
        category = col(ErrorResult.category)
        statement = (
            sa_select(*columns, category, func.count())
            .join(Task, col(Task.id) == col(ErrorResult.task))
            .join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
            .where(
                col(ErrorResult.created_at) >= span.start,
                col(ErrorResult.created_at) < span.end,
                *_scope(span),
            )
            .group_by(*grouping, category)
        )
        return [
            FleetAmount(bucket, key, FailureCategory(group).value if group else "uncategorized", float(count))
            for bucket, key, group, count in self._rows(statement)
        ]

    def spend_amounts(self, span: FleetSpan) -> list[FleetAmount]:
        incurred_at = func.coalesce(col(RunCost.usage_end), col(Benchmark.finished_at), col(Benchmark.started_at))
        columns, grouping = _grouping(span, incurred_at, naive=False)
        category = _spend_category()
        statement = (
            sa_select(*columns, category, func.sum(col(RunCost.amount_usd)))
            .join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id))
            .where(
                col(RunCost.updated_at) >= span.start,
                incurred_at >= span.start,
                incurred_at < span.end,
                *_scope(span),
            )
            .group_by(*grouping, category)
        )
        return [
            FleetAmount(bucket, key, str(group), float(amount or 0))
            for bucket, key, group, amount in self._rows(statement)
        ]

    def dimension_values(self, span: FleetSpan, dimension: Dimension) -> list[tuple[str, int]]:
        value = _dimension(dimension)
        count = func.count()
        statement = (
            sa_select(value, count)
            .where(
                col(Benchmark.started_at) >= span.start,
                col(Benchmark.started_at) < span.end,
                value.is_not(None),
                *_filters({name: values for name, values in span.filters.items() if name != dimension}),
            )
            .group_by(value)
            .order_by(count.desc(), value)
            .limit(OPTION_LIMIT)
        )
        return [(str(key), int(total)) for key, total in self._rows(statement)]

    def _settled(self, span: FleetSpan) -> list[ColumnElement[bool]]:
        return [col(Task.finished_at) >= span.start, col(Task.finished_at) < span.end, *_scope(span)]

    def _rows(self, statement: Any) -> Sequence[Any]:
        return self._session.exec(cast(Select[Any], statement)).all()


def _float(value: Any) -> float | None:
    return None if value is None else float(value)


FleetRepositoryDependency = Annotated[FleetRepository, Depends(FleetRepository)]
