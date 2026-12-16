import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Annotated, Any, Literal, cast
from uuid import UUID

from fastapi import Depends
from sqlalchemy import ColumnElement, Float, String, and_, case, literal_column, not_, or_, text
from sqlalchemy import cast as sql_cast
from sqlalchemy import select as sa_select
from sqlmodel import Session, col, func, select
from sqlmodel.sql.expression import Select

from tracker.database.models import Benchmark, ErrorResult, Org, PhaseDuration, RunCost, Task
from tracker.database.session import get_session
from tracker.repositories.cost import cost_placed_at
from tracker.domain import BenchmarkStatus, FailureCategory, FailurePhase, TaskStatus

RUNNING_TASK_STATUSES = (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)
ACTIVE_RUN_STATUSES = (BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.STOPPING)
SETTLED_TASK_STATUSES = (TaskStatus.FINISHED, TaskStatus.ERROR)
REPORTING_ZONE_NAME = "America/Los_Angeles"
DURATION_BINS = 16
LN2 = math.log(2)
BIN_EPSILON = 1e-9
OPTION_LIMIT = 200

Step = Literal["5m", "1h", "1d", "1w"]
Dimension = Literal["organization", "user", "agent", "model", "dataset"]
Audience = Literal["all", "external", "internal"]
FleetFilters = Mapping[Dimension, Sequence[str]]
STAFF_EMAIL_SUFFIX = "@vals.ai"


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
    audience: Audience = "all"


@dataclass(frozen=True)
class FleetAllTimeTotals:
    runs_total: int
    tasks_total: int
    tasks_finished: int
    tasks_errored: int
    active_organizations: int
    active_users: int
    spend_usd: float


@dataclass(frozen=True)
class FleetRunErroredTask:
    task_id: str
    category: str | None
    phase: str | None
    cause_code: str | None
    error_message: str | None
    duration_seconds: float | None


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


@dataclass(frozen=True)
class FleetRunRow:
    id: UUID
    name: str
    org_id: UUID
    email: str | None
    agent: str | None
    model: str | None
    dataset: str | None
    status: BenchmarkStatus
    started_at: datetime
    finished_at: datetime | None
    tasks_finished: int
    tasks_errored: int
    tasks_total: int
    spend_usd: float


@dataclass(frozen=True)
class FleetRunDetail:
    run: FleetRunRow
    organization: str
    error_message: str | None
    spend_by_type: dict[str, float]
    errored_tasks: list[FleetRunErroredTask]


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


def _audience_clause(audience: Audience) -> list[ColumnElement[bool]]:
    if audience == "internal":
        return [func.lower(func.coalesce(col(Benchmark.started_by_email), "")).like(f"%{STAFF_EMAIL_SUFFIX}")]
    if audience == "external":
        return [not_(func.lower(func.coalesce(col(Benchmark.started_by_email), "")).like(f"%{STAFF_EMAIL_SUFFIX}"))]
    return []


def _scope(span: FleetSpan) -> list[ColumnElement[bool]]:
    clauses = [*_filters(span.filters), *_audience_clause(span.audience)]
    if span.by:
        clauses.append(_dimension(span.by).is_not(None))
    return clauses


def _task_seconds() -> ColumnElement[Any]:
    return sql_cast(func.extract("epoch", col(Task.finished_at) - col(Task.started_at)), Float)


def _with_runs(statement: Any, span: FleetSpan) -> Any:
    if span.filters or span.by or span.audience != "all":
        return statement.join(Benchmark, col(Benchmark.id) == col(Task.benchmark))
    return statement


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

    def limit_explore_statement_time(self) -> None:
        self._session.exec(
            text(
                "SELECT set_config('statement_timeout', least(nullif(setting::int, 0), 15000)::text, true) "
                "FROM pg_settings WHERE name = 'statement_timeout'"
            )
        )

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
        incurred_at = cost_placed_at()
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

    def spend_total(self, start: datetime, end: datetime) -> float:
        incurred_at = cost_placed_at()
        total = self._session.exec(
            cast(
                Select[tuple[Any]],
                sa_select(func.sum(col(RunCost.amount_usd)))
                .join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id))
                .where(col(RunCost.updated_at) >= start, incurred_at >= start, incurred_at < end),
            )
        ).one()[0]
        return float(total or 0)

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
            _with_runs(
                sa_select(
                    *columns,
                    func.count().filter(col(Task.status) == TaskStatus.FINISHED),
                    func.count().filter(col(Task.status) == TaskStatus.ERROR),
                ),
                span,
            )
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
            _with_runs(
                sa_select(
                    *columns,
                    func.percentile_cont(0.5).within_group(seconds),
                    func.percentile_cont(0.9).within_group(seconds),
                    func.percentile_cont(0.99).within_group(seconds),
                    func.count(),
                ),
                span,
            )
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
        bin_index = func.least(func.floor(func.ln(seconds) / LN2 + BIN_EPSILON), DURATION_BINS - 1)
        statement = (
            _with_runs(sa_select(*columns, sql_cast(bin_index, String), func.count()), span)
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
        incurred_at = cost_placed_at()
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

    def run_keys(self, span: FleetSpan) -> list[tuple[UUID, datetime | None, str | None]]:
        columns, _ = _grouping(span, col(Benchmark.started_at))
        statement = sa_select(col(Benchmark.id), *columns).where(
            col(Benchmark.started_at) >= span.start, col(Benchmark.started_at) < span.end, *_scope(span)
        )
        return [(run_id, bucket, key) for run_id, bucket, key in self._rows(statement)]

    def dimension_values(self, span: FleetSpan, dimension: Dimension) -> list[tuple[str, int]]:
        value = _dimension(dimension)
        count = func.count()
        statement = (
            sa_select(value, count)
            .where(
                col(Benchmark.started_at) >= span.start,
                col(Benchmark.started_at) < span.end,
                value.is_not(None),
                *_audience_clause(span.audience),
                *_filters({name: values for name, values in span.filters.items() if name != dimension}),
            )
            .group_by(value)
            .order_by(count.desc(), value)
            .limit(OPTION_LIMIT)
        )
        return [(str(key), int(total)) for key, total in self._rows(statement)]

    def run_list(
        self, span: FleetSpan, status: BenchmarkStatus | None, limit: int, offset: int
    ) -> tuple[list[FleetRunRow], int]:
        scope = [col(Benchmark.started_at) >= span.start, col(Benchmark.started_at) < span.end, *_scope(span)]
        if status:
            scope.append(col(Benchmark.status) == status)
        total = self._session.exec(select(func.count()).select_from(Benchmark).where(*scope)).one()
        newest_first = (col(Benchmark.started_at).desc(), col(Benchmark.id))
        page = (
            sa_select(col(Benchmark.id).label("id"))
            .where(*scope)
            .order_by(*newest_first)
            .limit(limit)
            .offset(offset)
            .subquery()
        )
        tasks = (
            sa_select(
                col(Task.benchmark).label("benchmark_id"),
                func.count().filter(col(Task.status) == TaskStatus.FINISHED).label("finished"),
                func.count().filter(col(Task.status) == TaskStatus.ERROR).label("errored"),
                func.count().label("total"),
            )
            .where(col(Task.benchmark).in_(sa_select(page.c.id)))
            .group_by(col(Task.benchmark))
            .subquery()
        )
        costs = (
            sa_select(col(RunCost.benchmark_id).label("benchmark_id"), func.sum(col(RunCost.amount_usd)).label("spend"))
            .where(col(RunCost.benchmark_id).in_(sa_select(page.c.id)))
            .group_by(col(RunCost.benchmark_id))
            .subquery()
        )
        statement = (
            sa_select(
                col(Benchmark.id),
                col(Benchmark.name),
                col(Benchmark.org_id),
                func.lower(col(Benchmark.started_by_email)),
                col(Benchmark.agent_name),
                col(Benchmark.agent_model),
                col(Benchmark.shown_dataset),
                col(Benchmark.status),
                col(Benchmark.started_at),
                col(Benchmark.finished_at),
                func.coalesce(tasks.c.finished, 0),
                func.coalesce(tasks.c.errored, 0),
                func.coalesce(tasks.c.total, 0),
                func.coalesce(costs.c.spend, 0),
            )
            .join(page, page.c.id == col(Benchmark.id))
            .outerjoin(tasks, tasks.c.benchmark_id == col(Benchmark.id))
            .outerjoin(costs, costs.c.benchmark_id == col(Benchmark.id))
            .order_by(*newest_first)
        )
        rows = [
            FleetRunRow(
                run_id,
                name,
                org_id,
                email,
                agent,
                model,
                dataset,
                BenchmarkStatus(run_status),
                started_at,
                finished_at,
                int(finished),
                int(errored),
                int(task_total),
                float(spend or 0),
            )
            for run_id, name, org_id, email, agent, model, dataset, run_status, started_at, finished_at, finished, errored, task_total, spend in self._rows(
                statement
            )
        ]
        return rows, int(total)

    def all_time_totals(self, audience: Audience = "all") -> FleetAllTimeTotals:
        audience_clauses = _audience_clause(audience)
        runs_total, active_orgs, active_users = self._session.exec(
            select(
                func.count(col(Benchmark.id)),
                func.count(func.distinct(col(Benchmark.org_id))),
                func.count(func.distinct(func.lower(col(Benchmark.started_by_email)))),
            ).where(*audience_clauses)
        ).one()
        task_statement = select(
            func.count(col(Task.id)),
            func.count().filter(col(Task.status) == TaskStatus.FINISHED),
            func.count().filter(col(Task.status) == TaskStatus.ERROR),
        )
        if audience_clauses:
            task_statement = task_statement.join(Benchmark, col(Benchmark.id) == col(Task.benchmark)).where(
                *audience_clauses
            )
        tasks_total, tasks_finished, tasks_errored = self._session.exec(task_statement).one()
        spend_statement = select(func.coalesce(func.sum(col(RunCost.amount_usd)), 0.0))
        if audience_clauses:
            spend_statement = spend_statement.join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id)).where(
                *audience_clauses
            )
        spend_usd = self._session.exec(spend_statement).one()
        return FleetAllTimeTotals(
            runs_total=int(runs_total or 0),
            tasks_total=int(tasks_total or 0),
            tasks_finished=int(tasks_finished or 0),
            tasks_errored=int(tasks_errored or 0),
            active_organizations=int(active_orgs or 0),
            active_users=int(active_users or 0),
            spend_usd=float(spend_usd or 0.0),
        )

    def run_detail(self, run_id: UUID, error_limit: int = 25) -> FleetRunDetail | None:
        row = self._session.exec(
            select(Benchmark, col(Org.name))
            .outerjoin(Org, col(Org.id) == col(Benchmark.org_id))
            .where(col(Benchmark.id) == run_id)
        ).first()
        if row is None:
            return None
        benchmark, org_name = row
        finished, errored, task_total = self._session.exec(
            select(
                func.count().filter(col(Task.status) == TaskStatus.FINISHED),
                func.count().filter(col(Task.status) == TaskStatus.ERROR),
                func.count(col(Task.id)),
            ).where(col(Task.benchmark) == run_id)
        ).one()
        category = _spend_category()
        spend_by_type = {
            str(group): float(amount or 0.0)
            for group, amount in self._rows(
                sa_select(category, func.sum(col(RunCost.amount_usd)))
                .where(col(RunCost.benchmark_id) == run_id)
                .group_by(category)
            )
        }
        errored_rows = self._session.exec(
            select(Task)
            .where(col(Task.benchmark) == run_id, col(Task.status) == TaskStatus.ERROR)
            .order_by(col(Task.finished_at).desc(), col(Task.task_id))
            .limit(error_limit)
        ).all()
        latest_errors: dict[UUID, ErrorResult] = {}
        if errored_rows:
            for err in self._session.exec(
                select(ErrorResult)
                .where(col(ErrorResult.task).in_([task.id for task in errored_rows]))
                .order_by(col(ErrorResult.created_at).desc())
            ).all():
                latest_errors.setdefault(err.task, err)
        errored_tasks: list[FleetRunErroredTask] = []
        for task in errored_rows:
            err = latest_errors.get(task.id)
            duration_seconds = (
                max(0.0, (task.finished_at - task.started_at).total_seconds())
                if task.finished_at is not None and task.started_at is not None
                else None
            )
            errored_tasks.append(
                FleetRunErroredTask(
                    task_id=task.task_id,
                    category=FailureCategory(err.category).value if err and err.category else None,
                    phase=FailurePhase(err.phase).value if err and err.phase else None,
                    cause_code=err.cause_code if err else None,
                    error_message=err.error_message[:300] if err and err.error_message else None,
                    duration_seconds=duration_seconds,
                )
            )
        return FleetRunDetail(
            run=FleetRunRow(
                benchmark.id,
                benchmark.name,
                benchmark.org_id,
                benchmark.started_by_email.lower() if benchmark.started_by_email else None,
                benchmark.agent_name,
                benchmark.agent_model,
                benchmark.shown_dataset,
                BenchmarkStatus(benchmark.status),
                benchmark.started_at,
                benchmark.finished_at,
                int(finished or 0),
                int(errored or 0),
                int(task_total or 0),
                sum(spend_by_type.values()),
            ),
            organization=org_name or str(benchmark.org_id),
            error_message=benchmark.error_message,
            spend_by_type=spend_by_type,
            errored_tasks=errored_tasks,
        )

    def _settled(self, span: FleetSpan) -> list[ColumnElement[bool]]:
        return [col(Task.finished_at) >= span.start, col(Task.finished_at) < span.end, *_scope(span)]

    def _rows(self, statement: Any) -> Sequence[Any]:
        return self._session.exec(cast(Select[Any], statement)).all()


def _float(value: Any) -> float | None:
    return None if value is None else float(value)


FleetRepositoryDependency = Annotated[FleetRepository, Depends(FleetRepository)]
