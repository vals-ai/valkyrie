from collections.abc import Collection, Sequence
from itertools import batched
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, NamedTuple, cast
from uuid import UUID, uuid4

from dataclasses import dataclass

from sqlalchemy import JSON, ColumnElement, case, delete, extract, func, literal, or_, text, tuple_, type_coerce, update
from sqlalchemy import DateTime, Numeric, String, Uuid, cast as sql_cast, column, values
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import InstrumentedAttribute, defer
from fastapi import Depends
from sqlmodel import Session, col, select

from tracker.database.session import get_session
from tracker.domain import FailureCategory, SandboxResource
from tracker.exceptions import ReportedCostLimitExceededError
from tracker.search_cost import SearchCharge, attempt_totals
from tracker.repositories.project import ProjectRepository
from tracker.database.models import (
    FINISHED_BENCHMARK_STATUSES,
    Benchmark,
    Org,
    BenchmarkStatus,
    ErrorResult,
    ExecutorDispatch,
    Project,
    RunCost,
    RunCostReportToken,
    RunProject,
    SandboxCostCursor,
    SandboxUnmatchedUsage,
    SandboxRecord,
    Task,
)

SANDBOX_COST_TYPE = "sandbox"
_RESOURCE_UNITS = {
    SandboxResource.CPU: "vcpu_second",
    SandboxResource.MEMORY: "gib_second",
    SandboxResource.DISK: "gib_second",
    SandboxResource.GPU: "gpu_second",
}
_DAYTONA_USD_PER_SECOND = {
    SandboxResource.CPU: 0.0504 / 3600,
    SandboxResource.MEMORY: 0.0162 / 3600,
    SandboxResource.DISK: 0.000108 / 3600,
}
SEARCH_COST_TYPE = "search"
SEARCH_CREDIT_UNIT = "credit"
PROJECT_COST_TYPES = (SANDBOX_COST_TYPE, SEARCH_COST_TYPE)
MAX_REPORTED_USD_PER_RUN = 1_000_000
MAX_REPORTED_ROWS_PER_RUN = 100_000
_HOUR = timedelta(hours=1)
_LAST_MOMENT_OF_HOUR = _HOUR - timedelta(microseconds=1)
_SANDBOX_HOUR_COST_BATCH = 1000


def sandbox_hour_source_id(sandbox_id: str, hour: datetime) -> str:
    return f"{sandbox_id}:{hour.isoformat()}"


DAYTONA_PROVIDER = "daytona"
MODAL_PROVIDER = "modal"
_PRICED_PROVIDERS = (DAYTONA_PROVIDER,)


class EmailCostRow(NamedTuple):
    email: str
    cost_type: str
    provider: str
    amount_usd: float
    run_count: int


class RunProjectRow(NamedTuple):
    run_id: UUID
    started_at: datetime
    handle: str | None
    name: str | None
    spend_type: Any
    subcategory: str | None
    customer: str | None


class PlacedCostRow(NamedTuple):
    month: str
    cost_type: str
    provider: str
    amount_usd: float
    run_count: int
    handle: str | None
    name: str | None
    spend_type: Any
    subcategory: str | None
    customer: str | None


class SandboxCostRow(NamedTuple):
    source_id: str | None
    resource: str | None
    hourly: bool | None
    placed_at: datetime
    amount_usd: float
    usage_end: datetime | None
    run_id: UUID
    handle: str | None


class SandboxDayTotalRow(NamedTuple):
    day: date
    hourly: bool
    amount_usd: float
    row_count: int


class ProjectDaytonaTotalRow(NamedTuple):
    project_id: UUID
    total_usd: float


class ProjectSandboxTotalRow(NamedTuple):
    project_id: UUID
    provider: str
    total_usd: float


class ProjectRunCostRow(NamedTuple):
    run_id: UUID
    cost_type: str | None
    cost_usd: float


class RunResourceCostRow(NamedTuple):
    cost_type: str
    provider: str
    resource: str | None
    unit: str | None
    quantity: float | None
    amount_usd: float


class RunCostChange(NamedTuple):
    run_id: UUID
    org_id: UUID
    updated_at: datetime
    id: UUID
    cost_type: str
    provider: str
    resource: str | None
    amount_usd: float
    quantity: float | None
    unit: str | None
    placed_at: datetime


class UnmatchedSandboxCostChange(NamedTuple):
    org_id: UUID
    secret_name: str
    provider: str
    hour: datetime
    amount_usd: float
    sandboxes: int
    unpriced_sandboxes: int
    updated_at: datetime


def _counted() -> ColumnElement[bool]:
    return col(RunCost.cost_type).in_(PROJECT_COST_TYPES) | col(RunCost.reporter).is_not(None)


class UnpricedSandbox(NamedTuple):
    org_id: UUID
    provider: str
    secret_name: str
    benchmark_id: UUID
    sandbox_id: str
    last_seen_at: datetime | None


class SandboxAccountUse(NamedTuple):
    org_id: UUID
    secret_name: str
    last_finished_at: datetime | None


class FinishedRun(NamedTuple):
    id: UUID
    name: str
    started_at: datetime
    finished_at: datetime | None
    arguments: dict[str, Any]


class InfrastructureFailure(NamedTuple):
    run_id: UUID
    task_row_id: UUID
    failed_at: datetime
    attempt_id: str | None


@dataclass(frozen=True)
class SandboxUsage:
    sandbox_id: str
    total_price: float
    last_end: datetime | None
    cpu_seconds: float = 0.0
    memory_gib_seconds: float = 0.0
    disk_gib_seconds: float = 0.0
    gpu_seconds: float = 0.0


def daytona_resource_costs(usage: SandboxUsage) -> dict[SandboxResource, tuple[float | None, float]]:
    seconds = {
        SandboxResource.CPU: usage.cpu_seconds,
        SandboxResource.MEMORY: usage.memory_gib_seconds,
        SandboxResource.DISK: usage.disk_gib_seconds,
    }
    list_usd = {resource: used * _DAYTONA_USD_PER_SECOND[resource] for resource, used in seconds.items() if used > 0}
    listed = sum(list_usd.values())
    gpu_usd = max(usage.total_price - listed, 0.0) if usage.gpu_seconds > 0 else 0.0
    shared_usd = usage.total_price - gpu_usd
    costs = {r: (seconds[r], shared_usd * usd / listed) for r, usd in list_usd.items()} if listed else {}
    if usage.gpu_seconds > 0:
        costs[SandboxResource.GPU] = (usage.gpu_seconds, gpu_usd)
    return costs or {SandboxResource.CPU: (None, usage.total_price)}


_EPOCH_DAY = date(1970, 1, 1)
_SECONDS_PER_DAY = 86400


def _labels(projects: dict[UUID, Project], project_id: UUID | None) -> tuple[Any, ...]:
    project = None if project_id is None else projects.get(project_id)
    if project is None:
        return (None, None, None, None, None)
    return (project.handle, project.name, project.spend_type, project.subcategory, project.customer)


def _utc_month_starts(start: datetime, end: datetime) -> list[datetime]:
    month = start.astimezone(UTC).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    starts = [month]
    while (month := (month + timedelta(days=32)).replace(day=1)) < end:
        starts.append(month)
    return starts


def cost_placed_at() -> Any:
    usage_end = col(RunCost.usage_end)
    supported = usage_end.between(datetime.min.replace(tzinfo=UTC), datetime.max.replace(tzinfo=UTC))
    return func.coalesce(case((supported, usage_end)), col(Benchmark.finished_at), col(Benchmark.started_at))


def _is_hourly_source() -> Any:
    return col(RunCost.source_id).contains(":")


def later_of(current: ColumnElement[Any], candidate: Any) -> ColumnElement[Any]:
    return case((or_(current.is_(None), current < candidate), candidate), else_=current)


def _run_last_active_at() -> ColumnElement[datetime | None]:
    last_task_at = (
        select(func.max(func.coalesce(col(Task.finished_at), col(Task.started_at))))
        .where(col(Task.benchmark) == col(Benchmark.id))
        .scalar_subquery()
    )
    return func.coalesce(col(Benchmark.finished_at), last_task_at, col(Benchmark.started_at))


class CostRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def recorded_attempt_ids(self, benchmark_id: UUID) -> set[str]:
        return {
            key
            for key in self._session.exec(
                select(SandboxRecord.attempt_id).where(SandboxRecord.benchmark_id == benchmark_id).distinct()
            )
            if key is not None
        }

    def sandbox_ids(
        self, benchmark_id: UUID, provider_type: str, *, attempt_ids: Collection[str] | None = None
    ) -> list[str]:
        query = select(SandboxRecord.sandbox_id).where(
            SandboxRecord.benchmark_id == benchmark_id, SandboxRecord.provider == provider_type
        )
        if attempt_ids is not None:
            query = query.where(col(SandboxRecord.attempt_id).in_(attempt_ids))
        return list(self._session.exec(query))

    def _projects(self, org_id: UUID) -> dict[UUID, Project]:
        return {project.id: project for project in ProjectRepository(self._session).list_all(org_id, True, True)}

    def _current_projects(self, org_id: UUID, *filters: Any) -> Any:
        return self._latest_project_links(Benchmark.org_id == org_id, *filters)

    def _project_links(self, org_id: UUID, project_id: UUID) -> Any:
        linked = select(col(RunProject.benchmark_id)).where(RunProject.project_id == project_id)
        return self._current_projects(org_id, col(RunProject.benchmark_id).in_(linked))

    def _latest_project_links(self, *filters: Any) -> Any:
        ranked = (
            cast(Any, select)(
                col(RunProject.benchmark_id).label("benchmark_id"),
                col(RunProject.project_id).label("project_id"),
                func.row_number()
                .over(partition_by=col(RunProject.benchmark_id), order_by=col(RunProject.id).desc())
                .label("newest"),
            )
            .join(Benchmark, col(Benchmark.id) == col(RunProject.benchmark_id))
            .where(*filters)
        ).subquery()
        return cast(Any, select)(ranked.c.benchmark_id, ranked.c.project_id).where(ranked.c.newest == 1).subquery()

    def by_email(self, org_id: UUID, start: datetime, end: datetime) -> Sequence[EmailCostRow]:
        email = func.lower(func.trim(col(Benchmark.started_by_email)))
        statement = (
            cast(Any, select)(
                email.label("email"),
                col(RunCost.cost_type).label("cost_type"),
                col(RunCost.provider).label("provider"),
                func.sum(col(RunCost.amount_usd)).label("amount_usd"),
                func.count(func.distinct(col(Benchmark.id))).label("run_count"),
            )
            .join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id))
            .where(Benchmark.org_id == org_id)
            .where(col(Benchmark.started_by_email).is_not(None))
            .where(col(Benchmark.started_at) >= start)
            .where(col(Benchmark.started_at) < end)
            .group_by(email, col(RunCost.cost_type), col(RunCost.provider))
            .order_by(email, col(RunCost.cost_type), col(RunCost.provider))
        )
        return cast(Sequence[EmailCostRow], cast(Any, self._session.exec(statement)).all())

    def by_project(
        self, org_id: UUID, start: datetime, end: datetime
    ) -> tuple[Sequence[RunProjectRow], Sequence[PlacedCostRow]]:
        unfinished = col(Benchmark.finished_at).is_(None)
        alive_in_window = (col(Benchmark.started_at) < end) & or_(
            col(Benchmark.finished_at) >= start,
            unfinished & col(Benchmark.status).in_([BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.STOPPING]),
            unfinished & (col(Benchmark.started_at) >= start),
        )
        current = self._current_projects(org_id)
        placed_at = cost_placed_at()
        runs_with_costs = (
            select(col(RunCost.benchmark_id).label("run_id"))
            .join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id))
            .where(Benchmark.org_id == org_id)
            .where(placed_at >= start)
            .where(placed_at < end)
        )
        alive_runs = select(col(Benchmark.id).label("run_id")).where(Benchmark.org_id == org_id).where(alive_in_window)
        candidates = alive_runs.union(runs_with_costs).subquery()
        runs_statement = (
            cast(Any, select)(
                col(Benchmark.id).label("run_id"),
                col(Benchmark.started_at).label("started_at"),
                current.c.project_id.label("project_id"),
            )
            .select_from(Benchmark)
            .join(candidates, candidates.c.run_id == col(Benchmark.id))
            .outerjoin(current, current.c.benchmark_id == col(Benchmark.id))
            .order_by(col(Benchmark.started_at), col(Benchmark.id))
        )
        months = _utc_month_starts(start, end)
        month = case(
            *[(placed_at < boundary, index) for index, boundary in enumerate([*months[1:], end])],
            else_=len(months) - 1,
        )
        costs_statement = (
            cast(Any, select)(
                month.label("month"),
                col(RunCost.cost_type).label("cost_type"),
                col(RunCost.provider).label("provider"),
                func.sum(col(RunCost.amount_usd)).label("amount_usd"),
                func.count(func.distinct(col(RunCost.benchmark_id))).label("run_count"),
                current.c.project_id.label("project_id"),
            )
            .join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id))
            .outerjoin(current, current.c.benchmark_id == col(Benchmark.id))
            .where(Benchmark.org_id == org_id)
            .where(placed_at >= start)
            .where(placed_at < end)
            .group_by(month, col(RunCost.cost_type), col(RunCost.provider), current.c.project_id)
        )
        projects = self._projects(org_id)
        runs = cast(Any, self._session.exec(runs_statement)).all()
        costs = cast(Any, self._session.exec(costs_statement)).all()
        return (
            [RunProjectRow(row.run_id, row.started_at, *_labels(projects, row.project_id)) for row in runs],
            [
                PlacedCostRow(
                    months[row.month].strftime("%Y-%m"),
                    row.cost_type,
                    row.provider,
                    row.amount_usd,
                    row.run_count,
                    *_labels(projects, row.project_id),
                )
                for row in costs
            ],
        )

    def _placed_sandbox_costs(self, statement: Any, org_id: UUID, provider: str, start: datetime, end: datetime) -> Any:
        return (
            statement.join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id))
            .where(Benchmark.org_id == org_id)
            .where(col(RunCost.cost_type) == SANDBOX_COST_TYPE)
            .where(col(RunCost.provider) == provider)
            .where(cost_placed_at() >= start)
            .where(cost_placed_at() < end)
        )

    def sandbox_rows(
        self, org_id: UUID, provider: str, start: datetime, end: datetime, *, limit: int, offset: int
    ) -> Sequence[SandboxCostRow]:
        placed_at = cost_placed_at()
        current = self._current_projects(org_id)
        statement = (
            self._placed_sandbox_costs(
                cast(Any, select)(
                    col(RunCost.source_id).label("source_id"),
                    col(RunCost.resource).label("resource"),
                    _is_hourly_source().label("hourly"),
                    placed_at.label("placed_at"),
                    col(RunCost.amount_usd).label("amount_usd"),
                    col(RunCost.usage_end).label("usage_end"),
                    col(RunCost.benchmark_id).label("run_id"),
                    current.c.project_id.label("project_id"),
                ),
                org_id,
                provider,
                start,
                end,
            )
            .outerjoin(current, current.c.benchmark_id == col(Benchmark.id))
            .order_by(placed_at, col(RunCost.id))
            .limit(limit)
            .offset(offset)
        )
        projects = self._projects(org_id)
        return [
            SandboxCostRow(
                row.source_id,
                row.resource,
                row.hourly,
                row.placed_at,
                row.amount_usd,
                row.usage_end,
                row.run_id,
                _labels(projects, row.project_id)[0],
            )
            for row in cast(Any, self._session.exec(statement)).all()
        ]

    def sandbox_day_totals(
        self, org_id: UUID, provider: str, start: datetime, end: datetime
    ) -> Sequence[SandboxDayTotalRow]:
        epoch_day = func.floor(extract("epoch", cost_placed_at()) / _SECONDS_PER_DAY)
        hourly = _is_hourly_source()
        statement = self._placed_sandbox_costs(
            cast(Any, select)(
                epoch_day.label("epoch_day"),
                hourly.label("hourly"),
                func.sum(col(RunCost.amount_usd)).label("amount_usd"),
                func.count().label("row_count"),
            ),
            org_id,
            provider,
            start,
            end,
        ).group_by(epoch_day, hourly)
        rows = cast(Sequence[tuple[float, bool | None, float, int]], cast(Any, self._session.exec(statement)).all())
        return sorted(
            SandboxDayTotalRow(
                day=_EPOCH_DAY + timedelta(days=int(day)),
                hourly=bool(is_hourly),
                amount_usd=amount_usd,
                row_count=row_count,
            )
            for day, is_hourly, amount_usd, row_count in rows
        )

    def project_daytona_totals(self, org_id: UUID, start: datetime, end: datetime) -> Sequence[ProjectDaytonaTotalRow]:
        return [
            ProjectDaytonaTotalRow(project_id=row.project_id, total_usd=row.total_usd)
            for row in self.project_sandbox_totals(org_id, start, end)
            if row.provider == DAYTONA_PROVIDER
        ]

    def project_sandbox_totals(self, org_id: UUID, start: datetime, end: datetime) -> Sequence[ProjectSandboxTotalRow]:
        current = self._current_projects(org_id, col(Benchmark.started_at) >= start, col(Benchmark.started_at) < end)
        statement = (
            cast(Any, select)(
                current.c.project_id.label("project_id"),
                col(RunCost.provider).label("provider"),
                func.sum(col(RunCost.amount_usd)).label("total_usd"),
            )
            .select_from(current)
            .join(RunCost, col(RunCost.benchmark_id) == current.c.benchmark_id)
            .where(col(RunCost.cost_type) == SANDBOX_COST_TYPE)
            .group_by(current.c.project_id, col(RunCost.provider))
            .order_by(current.c.project_id, col(RunCost.provider))
        )
        projects = self._projects(org_id)
        rows = cast(Sequence[ProjectSandboxTotalRow], cast(Any, self._session.exec(statement)).all())
        return [ProjectSandboxTotalRow(*row) for row in rows if row.project_id in projects]

    def project_run_costs(self, org_id: UUID, project_id: UUID) -> Sequence[ProjectRunCostRow]:
        current = self._project_links(org_id, project_id)
        statement = (
            cast(Any, select)(
                current.c.benchmark_id.label("run_id"),
                col(RunCost.cost_type).label("cost_type"),
                func.coalesce(func.sum(col(RunCost.amount_usd)), 0.0).label("cost_usd"),
            )
            .select_from(current)
            .outerjoin(
                RunCost,
                (col(RunCost.benchmark_id) == current.c.benchmark_id) & _counted(),
            )
            .where(current.c.project_id == project_id)
            .group_by(current.c.benchmark_id, col(RunCost.cost_type))
            .order_by(current.c.benchmark_id, col(RunCost.cost_type))
        )
        return cast(Sequence[ProjectRunCostRow], cast(Any, self._session.exec(statement)).all())

    def project_budget_spend(self, starts: dict[UUID, tuple[UUID, datetime]]) -> dict[UUID, Decimal]:
        if not starts:
            return {}
        requested = (
            values(column("project_id", Uuid()), column("org_id", Uuid()), column("since", DateTime(timezone=True)))
            .data([(project, org, since) for project, (org, since) in starts.items()])
            .cte("requested")
        )
        candidate_runs = select(col(RunProject.benchmark_id)).where(
            col(RunProject.project_id).in_(select(requested.c.project_id))
        )
        current = self._latest_project_links(col(Benchmark.id).in_(candidate_runs))
        same_org = col(Benchmark.org_id) == requested.c.org_id
        project_cost = col(RunCost.cost_type).in_(PROJECT_COST_TYPES)
        since_start = cost_placed_at() >= requested.c.since
        statement = (
            cast(Any, select)(
                requested.c.project_id,
                func.coalesce(func.sum(sql_cast(sql_cast(col(RunCost.amount_usd), String()), Numeric())), 0),
            )
            .select_from(requested)
            .outerjoin(current, current.c.project_id == requested.c.project_id)
            .outerjoin(Benchmark, (col(Benchmark.id) == current.c.benchmark_id) & same_org)
            .outerjoin(RunCost, (col(RunCost.benchmark_id) == col(Benchmark.id)) & project_cost & since_start)
            .group_by(requested.c.project_id)
        )
        return dict(cast(Sequence[tuple[UUID, Decimal]], cast(Any, self._session.exec(statement)).all()))

    def run_resource_costs(self, run_id: UUID) -> Sequence[RunResourceCostRow]:
        group = (col(RunCost.cost_type), col(RunCost.provider), col(RunCost.resource), col(RunCost.unit))
        statement = (
            cast(Any, select)(*group, func.sum(col(RunCost.quantity)), func.sum(col(RunCost.amount_usd)))
            .where(col(RunCost.benchmark_id) == run_id, _counted())
            .group_by(*group)
            .order_by(*group)
        )
        return [RunResourceCostRow(*row) for row in cast(Any, self._session.exec(statement)).all()]

    def project_runs(self, org_id: UUID, project_id: UUID, start: datetime, end: datetime) -> dict[UUID, datetime]:
        current = self._project_links(org_id, project_id)
        placed_at = func.coalesce(col(Benchmark.finished_at), col(Benchmark.started_at))
        return dict(
            self._session.exec(
                select(col(Benchmark.id), placed_at)
                .select_from(current)
                .join(Benchmark, col(Benchmark.id) == current.c.benchmark_id)
                .where(current.c.project_id == project_id, placed_at >= start, placed_at < end)
                .order_by(placed_at, col(Benchmark.id))
            ).all()
        )

    def projects_runs(self, org_id: UUID, start: datetime, end: datetime) -> dict[UUID, tuple[str, datetime]]:
        current = self._current_projects(org_id)
        placed_at = func.coalesce(col(Benchmark.finished_at), col(Benchmark.started_at))
        rows = self._session.exec(
            select(col(Benchmark.id), current.c.project_id, placed_at)
            .select_from(current)
            .join(Benchmark, col(Benchmark.id) == current.c.benchmark_id)
            .where(placed_at >= start, placed_at < end)
            .order_by(placed_at, col(Benchmark.id))
        ).all()
        projects = self._projects(org_id)
        return {
            run_id: (projects[project_id].handle, run_placed_at)
            for run_id, project_id, run_placed_at in rows
            if project_id in projects
        }

    def rollback(self) -> None:
        self._session.rollback()

    def end_read(self) -> None:
        self._session.expunge_all()
        self._session.rollback()

    def linked_run_ids(self, org_id: UUID, run_ids: list[UUID]) -> list[UUID]:
        if not run_ids:
            return []
        statement = (
            select(col(RunProject.benchmark_id))
            .join(Benchmark, col(Benchmark.id) == col(RunProject.benchmark_id))
            .where(col(Benchmark.org_id) == org_id, col(RunProject.benchmark_id).in_(run_ids))
            .distinct()
            .order_by(col(RunProject.benchmark_id))
        )
        return list(self._session.exec(statement).all())

    def record_sandbox(self, provider: str, sandbox_id: str, benchmark_id: UUID) -> None:
        self._session.exec(
            insert(SandboxRecord)
            .values(provider=provider, sandbox_id=sandbox_id, benchmark_id=benchmark_id)
            .on_conflict_do_nothing(index_elements=["provider", "sandbox_id"])
        )

    def add_sandbox_hour_costs(
        self, *, provider: str, hour: datetime, usages: Sequence[tuple[UUID, SandboxUsage]]
    ) -> int:
        last_moment = hour + _LAST_MOMENT_OF_HOUR
        attempts = self._sandbox_attempts(provider, [usage.sandbox_id for _, usage in usages])
        rows = [
            {
                "benchmark_id": benchmark_id,
                "attempt_id": attempts.get(usage.sandbox_id),
                "cost_type": SANDBOX_COST_TYPE,
                "resource": resource.value,
                "source_id": sandbox_hour_source_id(usage.sandbox_id, hour),
                "provider": provider,
                "amount_usd": amount_usd,
                "quantity": quantity,
                "unit": None if quantity is None else _RESOURCE_UNITS[resource],
                "usage_end": min(usage.last_end, last_moment) if usage.last_end else last_moment,
            }
            for benchmark_id, usage in usages
            for resource, (quantity, amount_usd) in daytona_resource_costs(usage).items()
        ]
        return self._add_resource_costs(rows)

    def _add_resource_costs(self, rows: list[dict[str, Any]]) -> int:
        written = 0
        now = datetime.now(UTC)
        stamped = [{"updated_at": now, **row} for row in rows]
        for batch in batched(stamped, _SANDBOX_HOUR_COST_BATCH):
            result = self._session.exec(
                insert(RunCost)
                .values(list(batch))
                .on_conflict_do_nothing(
                    index_elements=["provider", "source_id", "resource"],
                    index_where=col(RunCost.cost_type) == SANDBOX_COST_TYPE,
                )
            )
            written += result.rowcount
        return written

    def _sandbox_attempts(self, provider: str, sandbox_ids: list[str]) -> dict[str, str | None]:
        rows = self._session.exec(
            select(SandboxRecord.sandbox_id, SandboxRecord.attempt_id).where(
                col(SandboxRecord.provider) == provider, col(SandboxRecord.sandbox_id).in_(sandbox_ids)
            )
        )
        return dict(rows.all())

    def add_sandbox_cost(
        self, *, benchmark_id: UUID, provider: str, sandbox_id: str, amount_usd: float, usage_end: datetime
    ) -> bool:
        result = self._session.exec(
            insert(RunCost)
            .values(
                benchmark_id=benchmark_id,
                attempt_id=self._sandbox_attempts(provider, [sandbox_id]).get(sandbox_id),
                cost_type=SANDBOX_COST_TYPE,
                source_id=sandbox_id,
                provider=provider,
                amount_usd=amount_usd,
                usage_end=usage_end,
                updated_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(
                index_elements=["provider", "source_id", "resource"],
                index_where=col(RunCost.cost_type) == SANDBOX_COST_TYPE,
            )
        )
        return result.rowcount == 1

    def price_sandbox_up_to(
        self, *, benchmark_id: UUID, provider: str, sandbox_id: str, amount_usd: float, usage_end: datetime
    ) -> bool:
        statement = insert(RunCost).values(
            benchmark_id=benchmark_id,
            attempt_id=self._sandbox_attempts(provider, [sandbox_id]).get(sandbox_id),
            cost_type=SANDBOX_COST_TYPE,
            source_id=sandbox_id,
            provider=provider,
            amount_usd=amount_usd,
            usage_end=usage_end,
            updated_at=datetime.now(UTC),
        )
        result = self._session.exec(
            statement.on_conflict_do_update(
                index_elements=["provider", "source_id", "resource"],
                index_where=col(RunCost.cost_type) == SANDBOX_COST_TYPE,
                set_={
                    "amount_usd": statement.excluded.amount_usd,
                    "usage_end": statement.excluded.usage_end,
                    "updated_at": statement.excluded.updated_at,
                },
                where=col(RunCost.usage_end) < statement.excluded.usage_end,
            )
        )
        return result.rowcount == 1

    def replace_modal_run_costs(
        self, *, benchmark_id: UUID, costs: dict[tuple[str | None, SandboxResource], float], usage_end: datetime
    ) -> bool:
        self._session.exec(
            delete(RunCost).where(
                col(RunCost.benchmark_id) == benchmark_id,
                col(RunCost.provider) == MODAL_PROVIDER,
                col(RunCost.cost_type) == SANDBOX_COST_TYPE,
            )
        )
        rows = [
            {
                "benchmark_id": benchmark_id,
                "attempt_id": attempt_id,
                "cost_type": SANDBOX_COST_TYPE,
                "resource": resource.value,
                "source_id": attempt_id or str(benchmark_id),
                "provider": MODAL_PROVIDER,
                "amount_usd": amount_usd,
                "usage_end": usage_end,
            }
            for (attempt_id, resource), amount_usd in (costs or {(None, SandboxResource.CPU): 0.0}).items()
        ]
        return self._add_resource_costs(rows) > 0

    def add_search_costs(
        self, *, benchmark_id: UUID, attempt_id: str, charges: list[SearchCharge], run_attempt_id: str | None = None
    ) -> int:
        totals = attempt_totals(charges, attempt_id)
        if not totals:
            return 0
        saved_at = datetime.now(UTC)
        result = self._session.exec(
            insert(RunCost)
            .values(
                [
                    {
                        "id": uuid4(),
                        "benchmark_id": benchmark_id,
                        "cost_type": SEARCH_COST_TYPE,
                        "attempt_id": run_attempt_id,
                        "source_id": charge.source_id,
                        "provider": charge.provider,
                        "amount_usd": float(charge.amount_usd),
                        "quantity": None if charge.credits is None else float(charge.credits),
                        "unit": None if charge.credits is None else SEARCH_CREDIT_UNIT,
                        "usage_end": saved_at,
                        "updated_at": saved_at,
                    }
                    for charge in totals
                ]
            )
            .on_conflict_do_nothing(
                index_elements=["benchmark_id", "provider", "source_id"],
                index_where=col(RunCost.cost_type) == SEARCH_COST_TYPE,
            )
        )
        return result.rowcount

    def cost_report_token_run(self, token_hash: str) -> UUID | None:
        return self._session.exec(
            select(RunCostReportToken.benchmark_id).where(col(RunCostReportToken.token_hash) == token_hash)
        ).first()

    def upsert_reported_costs(self, run_id: UUID, rows: Sequence[dict[str, Any]]) -> int:
        now = datetime.now(UTC)
        statement = insert(RunCost).values([{"id": uuid4(), "updated_at": now, **row} for row in rows])
        result = self._session.exec(
            statement.on_conflict_do_update(
                index_elements=["benchmark_id", "attempt_id", "provider", "source_id", "cost_type"],
                index_where=col(RunCost.reporter).is_not(None),
                set_={
                    column: statement.excluded[column]
                    for column in ("amount_usd", "quantity", "unit", "usage_end", "reporter", "updated_at")
                },
            )
        )
        reported_usd, count = self._session.exec(
            select(func.sum(sql_cast(sql_cast(col(RunCost.amount_usd), String()), Numeric())), func.count()).where(
                col(RunCost.benchmark_id) == run_id, col(RunCost.reporter).is_not(None)
            )
        ).one()
        if count > MAX_REPORTED_ROWS_PER_RUN:
            self._session.rollback()
            raise ReportedCostLimitExceededError(
                f"Reported costs cannot exceed {MAX_REPORTED_ROWS_PER_RUN:,} rows per run"
            )
        if reported_usd > MAX_REPORTED_USD_PER_RUN:
            self._session.rollback()
            raise ReportedCostLimitExceededError(f"Reported costs cannot exceed ${MAX_REPORTED_USD_PER_RUN:,} per run")
        self._session.commit()
        return result.rowcount

    def cost_changes(self, after: tuple[datetime, UUID] | None, before: datetime, limit: int) -> list[RunCostChange]:
        settled_run_update = case((col(Benchmark.updated_at) < before, col(Benchmark.updated_at)))
        run_updates = (
            cast(Any, select)(
                col(RunCost.benchmark_id).label("run_id"),
                later_of(func.max(col(RunCost.updated_at)), settled_run_update).label("updated_at"),
            )
            .join(Benchmark, col(Benchmark.id) == col(RunCost.benchmark_id))
            .where(_counted(), col(RunCost.updated_at) < before)
            .group_by(col(RunCost.benchmark_id), col(Benchmark.updated_at))
        ).subquery()
        page_query = (
            cast(Any, select)(run_updates.c.run_id, run_updates.c.updated_at)
            .order_by(run_updates.c.updated_at, run_updates.c.run_id)
            .limit(limit)
        )
        if after is not None:
            page_query = page_query.where(
                tuple_(run_updates.c.updated_at, run_updates.c.run_id) > tuple_(literal(after[0]), literal(after[1]))
            )
        page = page_query.subquery()
        query = (
            cast(Any, select)(
                page.c.run_id,
                col(Benchmark.org_id),
                page.c.updated_at,
                col(RunCost.id),
                col(RunCost.cost_type),
                col(RunCost.provider),
                col(RunCost.resource),
                col(RunCost.amount_usd),
                col(RunCost.quantity),
                col(RunCost.unit),
                cost_placed_at(),
            )
            .join(RunCost, (col(RunCost.benchmark_id) == page.c.run_id) & _counted())
            .join(Benchmark, col(Benchmark.id) == page.c.run_id)
            .order_by(page.c.updated_at, page.c.run_id, col(RunCost.id))
        )
        return [RunCostChange(*row) for row in cast(Any, self._session.exec(query)).all()]

    def modal_runs_to_price(self) -> list[Benchmark]:
        used_modal = select(SandboxRecord.benchmark_id).where(col(SandboxRecord.provider) == MODAL_PROVIDER)
        latest_dispatch_finish = (
            select(func.max(col(ExecutorDispatch.finished_at)))
            .where(col(ExecutorDispatch.benchmark_id) == col(Benchmark.id))
            .scalar_subquery()
        )
        effective_finish = func.coalesce(col(Benchmark.finished_at), latest_dispatch_finish)
        rows = self._session.exec(
            cast(Any, select)(Benchmark, effective_finish.label("effective_finish"))
            .where(col(Benchmark.id).in_(used_modal))
            .where(col(Benchmark.status).in_(FINISHED_BENCHMARK_STATUSES))
            .where(effective_finish.is_not(None))
            .where(
                ~select(RunCost.id)
                .where(
                    col(RunCost.benchmark_id) == col(Benchmark.id),
                    col(RunCost.cost_type) == SANDBOX_COST_TYPE,
                    col(RunCost.provider) == MODAL_PROVIDER,
                    col(RunCost.usage_end) >= effective_finish,
                )
                .exists()
            )
        ).all()
        runs: list[Benchmark] = []
        for run, finish in rows:
            runs.append(run.model_copy(update={"finished_at": finish}))
        return runs

    def modal_runs_in_progress(self) -> list[Benchmark]:
        used_modal = select(SandboxRecord.benchmark_id).where(col(SandboxRecord.provider) == MODAL_PROVIDER)
        statement = select(Benchmark).where(
            col(Benchmark.id).in_(used_modal), col(Benchmark.status).not_in(FINISHED_BENCHMARK_STATUSES)
        )
        return list(self._session.exec(statement).all())

    def priced_source_ids(self, provider: str, source_ids: list[str]) -> set[str]:
        if not source_ids:
            return set()
        return {
            source_id
            for source_id in self._session.exec(
                select(RunCost.source_id).where(
                    col(RunCost.cost_type) == SANDBOX_COST_TYPE,
                    col(RunCost.provider) == provider,
                    col(RunCost.source_id).in_(source_ids),
                )
            )
            if source_id is not None
        }

    def sandbox_owners(self, provider: str, sandbox_ids: list[str]) -> dict[str, UUID]:
        if not sandbox_ids:
            return {}
        rows = self._session.exec(
            select(SandboxRecord.sandbox_id, SandboxRecord.benchmark_id).where(
                col(SandboxRecord.provider) == provider, col(SandboxRecord.sandbox_id).in_(sandbox_ids)
            )
        )
        return dict(rows.all())

    def sandbox_accounts_in_use(self, provider: str, since: datetime) -> list[SandboxAccountUse]:
        secret_name = type_coerce(col(Benchmark.arguments), JSON)["sandbox_provider_secret_name"].as_string()
        active = col(Benchmark.status).not_in(FINISHED_BENCHMARK_STATUSES)
        ended_at = _run_last_active_at()
        has_sandbox = (
            select(SandboxRecord.sandbox_id)
            .where(col(SandboxRecord.provider) == provider, col(SandboxRecord.benchmark_id) == col(Benchmark.id))
            .exists()
        )
        statement = (
            cast(Any, select)(
                col(Benchmark.org_id),
                secret_name,
                func.sum(case((active, 1), else_=0)),
                func.max(ended_at),
            )
            .where(has_sandbox, secret_name.is_not(None), or_(active, ended_at >= since))
            .group_by(col(Benchmark.org_id), secret_name)
        )
        rows = cast(Sequence[tuple[UUID, str, int, datetime | None]], cast(Any, self._session.exec(statement)).all())
        return [
            SandboxAccountUse(org_id=org_id, secret_name=name, last_finished_at=None if active_runs else last_end)
            for org_id, name, active_runs, last_end in rows
        ]

    def unpriced_sandboxes(self, providers: Sequence[str], since: datetime) -> list[UnpricedSandbox]:
        secret_name = type_coerce(col(Benchmark.arguments), JSON)["sandbox_provider_secret_name"].as_string()
        priced = (
            select(RunCost.id)
            .where(
                col(RunCost.cost_type) == SANDBOX_COST_TYPE,
                col(RunCost.provider) == col(SandboxRecord.provider),
                col(RunCost.source_id) == col(SandboxRecord.sandbox_id),
                or_(
                    col(SandboxRecord.last_seen_at).is_(None), col(RunCost.usage_end) >= col(SandboxRecord.last_seen_at)
                ),
            )
            .exists()
        )
        statement = (
            cast(Any, select)(
                col(Benchmark.org_id),
                col(SandboxRecord.provider),
                secret_name,
                col(SandboxRecord.benchmark_id),
                col(SandboxRecord.sandbox_id),
                func.coalesce(col(SandboxRecord.last_seen_at), _run_last_active_at()),
            )
            .join(Benchmark, col(Benchmark.id) == col(SandboxRecord.benchmark_id))
            .where(
                col(SandboxRecord.provider).in_(providers),
                secret_name.is_not(None),
                or_(
                    col(Benchmark.status).not_in(FINISHED_BENCHMARK_STATUSES),
                    col(Benchmark.finished_at) >= since,
                    col(Benchmark.started_at) >= since,
                ),
                ~priced,
            )
            .order_by(col(SandboxRecord.benchmark_id), col(SandboxRecord.sandbox_id))
        )
        return [UnpricedSandbox(*row) for row in cast(Any, self._session.exec(statement)).all()]

    def mark_sandbox_seen(self, provider: str, sandbox_id: str, seen_at: datetime) -> None:
        self._session.exec(
            update(SandboxRecord)
            .where(col(SandboxRecord.provider) == provider, col(SandboxRecord.sandbox_id) == sandbox_id)
            .values(last_seen_at=later_of(col(SandboxRecord.last_seen_at), seen_at))
        )

    def usage_cursor(self, org_id: UUID, secret_name: str, start: datetime) -> datetime:
        self._session.exec(
            insert(SandboxCostCursor)
            .values(org_id=org_id, secret_name=secret_name, next_hour=start)
            .on_conflict_do_nothing(index_elements=["org_id", "secret_name"])
        )
        return self._session.exec(
            select(SandboxCostCursor.next_hour).where(
                col(SandboxCostCursor.org_id) == org_id, col(SandboxCostCursor.secret_name) == secret_name
            )
        ).one()

    def advance_usage_cursor(self, org_id: UUID, secret_name: str, hour: datetime, next_hour: datetime) -> bool:
        result = self._session.exec(
            update(SandboxCostCursor)
            .where(
                col(SandboxCostCursor.org_id) == org_id,
                col(SandboxCostCursor.secret_name) == secret_name,
                col(SandboxCostCursor.next_hour) == hour,
            )
            .values(next_hour=next_hour)
        )
        return result.rowcount == 1

    def record_unmatched_usage(
        self, org_id: UUID, secret_name: str, hour: datetime, usage: Sequence[SandboxUsage | None]
    ) -> None:
        priced = [entry for entry in usage if entry is not None]
        self._session.exec(
            insert(SandboxUnmatchedUsage)
            .values(
                org_id=org_id,
                secret_name=secret_name,
                hour=hour,
                amount_usd=sum(entry.total_price for entry in priced),
                sandboxes=len(usage),
                unpriced_sandboxes=len(usage) - len(priced),
                updated_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(index_elements=["org_id", "secret_name", "hour"])
        )

    def unmatched_cost_changes(
        self, after: tuple[datetime, UUID, str, datetime] | None, before: datetime, limit: int
    ) -> list[UnmatchedSandboxCostChange]:
        query = (
            cast(Any, select)(
                col(SandboxUnmatchedUsage.org_id),
                col(SandboxUnmatchedUsage.secret_name),
                literal(DAYTONA_PROVIDER),
                col(SandboxUnmatchedUsage.hour),
                col(SandboxUnmatchedUsage.amount_usd),
                col(SandboxUnmatchedUsage.sandboxes),
                col(SandboxUnmatchedUsage.unpriced_sandboxes),
                col(SandboxUnmatchedUsage.updated_at),
            )
            .where(col(SandboxUnmatchedUsage.updated_at) < before)
            .order_by(
                col(SandboxUnmatchedUsage.updated_at),
                col(SandboxUnmatchedUsage.org_id),
                col(SandboxUnmatchedUsage.secret_name),
                col(SandboxUnmatchedUsage.hour),
            )
            .limit(limit)
        )
        if after is not None:
            query = query.where(
                tuple_(
                    col(SandboxUnmatchedUsage.updated_at),
                    col(SandboxUnmatchedUsage.org_id),
                    col(SandboxUnmatchedUsage.secret_name),
                    col(SandboxUnmatchedUsage.hour),
                )
                > tuple_(literal(after[0]), literal(after[1]), literal(after[2]), literal(after[3]))
            )
        return [UnmatchedSandboxCostChange(*row) for row in cast(Any, self._session.exec(query)).all()]

    def unmatched_usage(self, org_id: UUID, start: datetime, end: datetime) -> tuple[float, int]:
        total_usd, unpriced_sandboxes = self._session.exec(
            select(
                func.coalesce(func.sum(SandboxUnmatchedUsage.amount_usd), 0.0),
                func.coalesce(func.sum(SandboxUnmatchedUsage.unpriced_sandboxes), 0),
            ).where(
                col(SandboxUnmatchedUsage.org_id) == org_id,
                col(SandboxUnmatchedUsage.hour) >= start,
                col(SandboxUnmatchedUsage.hour) < end,
            )
        ).one()
        return float(total_usd), int(unpriced_sandboxes)

    def _finished_runs(self, *filters: Any) -> list[FinishedRun]:
        last_active_at = _run_last_active_at()
        finished = col(Benchmark.status).in_(FINISHED_BENCHMARK_STATUSES)
        statement = cast(Any, select)(
            col(Benchmark.id),
            col(Benchmark.name),
            col(Benchmark.started_at),
            case((finished, last_active_at), else_=None),
            type_coerce(col(Benchmark.arguments), JSON),
        ).where(*filters)
        rows = cast(Sequence[tuple[Any, ...]], self._session.exec(statement.order_by(last_active_at)).all())
        return [FinishedRun(*row) for row in rows]

    def org_run(self, org_id: UUID, run_id: UUID) -> FinishedRun | None:
        runs = self._finished_runs(col(Benchmark.org_id) == org_id, col(Benchmark.id) == run_id)
        return runs[0] if runs else None

    def org_runs(self, org_id: UUID, run_ids: Sequence[UUID]) -> list[FinishedRun]:
        return self._finished_runs(col(Benchmark.org_id) == org_id, col(Benchmark.id).in_(run_ids)) if run_ids else []

    def runs_active_since(self, org_id: UUID, since: datetime) -> list[FinishedRun]:
        return self._finished_runs(col(Benchmark.org_id) == org_id, _run_last_active_at() >= since)

    def runs_to_charge(self, org_id: UUID, billed_from: datetime, active_since: datetime) -> list[FinishedRun]:
        return self._finished_runs(
            col(Benchmark.org_id) == org_id,
            col(Benchmark.started_at) >= billed_from,
            or_(col(Benchmark.status).not_in(FINISHED_BENCHMARK_STATUSES), _run_last_active_at() >= active_since),
        )

    def runs_with_orgs(self, run_ids: Sequence[UUID]) -> list[tuple[FinishedRun, Org]]:
        orgs = dict(
            cast(
                Sequence[tuple[UUID, Org]],
                self._session.exec(
                    select(Benchmark.id, Org)
                    .join(Org, col(Org.id) == col(Benchmark.org_id))
                    .where(col(Benchmark.id).in_(run_ids))
                ).all(),
            )
        )
        return [(finished, orgs[finished.id]) for finished in self._finished_runs(col(Benchmark.id).in_(run_ids))]

    def cost_rows(self, run_ids: Sequence[UUID]) -> list[RunCost]:
        statement = (
            select(RunCost)
            .options(defer(cast(InstrumentedAttribute[datetime | None], RunCost.usage_end), raiseload=True))
            .where(col(RunCost.benchmark_id).in_(run_ids))
        )
        return list(self._session.exec(statement).all())

    def infrastructure_failures(self, run_ids: Sequence[UUID]) -> list[InfrastructureFailure]:
        statement = (
            cast(Any, select)(
                col(Task.benchmark), col(ErrorResult.task), col(ErrorResult.created_at), col(ErrorResult.attempt_id)
            )
            .join(Task, col(Task.id) == col(ErrorResult.task))
            .where(col(Task.benchmark).in_(run_ids), col(ErrorResult.category) == FailureCategory.INFRASTRUCTURE)
        )
        rows = cast(Sequence[tuple[UUID, UUID, datetime, str | None]], self._session.exec(statement).all())
        return [
            InfrastructureFailure(run_id=run_id, task_row_id=task, failed_at=at, attempt_id=attempt)
            for run_id, task, at, attempt in rows
        ]

    def limit_statement_time(self, seconds: int) -> None:
        self._session.exec(text(f"SET statement_timeout = {seconds * 1000}"))

    def run_has_attempt(self, run_id: UUID, attempt_id: str) -> bool:
        priced = select(RunCost.id).where(col(RunCost.benchmark_id) == run_id, col(RunCost.attempt_id) == attempt_id)
        sandboxes = select(SandboxRecord.sandbox_id).where(
            col(SandboxRecord.benchmark_id) == run_id, col(SandboxRecord.attempt_id) == attempt_id
        )
        failed = (
            select(ErrorResult.id)
            .join(Task, col(Task.id) == col(ErrorResult.task))
            .where(col(Task.benchmark) == run_id, col(ErrorResult.attempt_id) == attempt_id)
        )
        return any(self._session.exec(query.limit(1)).first() is not None for query in (priced, sandboxes, failed))


CostRepositoryDependency = Annotated[CostRepository, Depends(CostRepository)]
