import json
import math
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, NamedTuple, cast
from uuid import UUID

from fastapi import Depends
from sqlalchemy import JSON, ColumnElement, String, case, label, literal, text, tuple_, type_coerce, union_all
from sqlalchemy import cast as sa_cast
from sqlalchemy import select as sa_select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import selectinload
from sqlmodel import Session, SQLModel, asc, col, desc, func, or_, select, update
from sqlmodel.sql.expression import Select, SelectOfScalar

from tracker.database.models import (
    AgentCausedExitReason,
    Benchmark,
    BenchmarkStatus,
    ErrorResult,
    EvaluationResult,
    ExecutorDispatch,
    ExecutorDispatchStatus,
    FailureCategory,
    FinalEvaluation,
    RunGroup,
    RunProject,
    SandboxBuildReservation,
    SandboxRecord,
    Task,
    TaskBreakdown,
    TaskStatus,
)
from tracker.database.session import get_session
from tracker.domain import (
    ACCOUNT_REJECTION_SOURCE,
    RUNNABLE_TASK_STATUSES,
    SANDBOX_REJECTED_CAUSE,
    BudgetWaitReason,
    ExecutionOutcome,
    GradingOutcome,
    classify_task_outcomes,
    failure_cause_key,
)
from tracker.executor.control_queue import is_reserved_queue_pool_id
from tracker.repositories.advisory_lock import advisory_lock_key
from tracker.repositories.cost import later_of
from tracker.repositories.fuzzy import fuzzy_column_match, fuzzy_terms, session_dialect
from tracker.services.datasets.rewards import headline_reward
from tracker.types import BenchmarkFilters, Order, TaskErrorEvent


class RunProjectChange(NamedTuple):
    run_id: UUID
    project_id: UUID | None
    group_id: UUID | None
    benchmark: str
    agent: str | None
    member: str | None
    updated_at: datetime
    started_at: datetime
    finished_at: datetime | None


class BudgetTaskCounts(NamedTuple):
    running_tasks: int
    held_tasks: int


class RunFact(NamedTuple):
    run_id: UUID
    org_id: UUID
    project_id: UUID | None
    member: str | None
    agent: str | None
    model: str | None
    dataset: str | None
    status: BenchmarkStatus
    started_at: datetime
    finished_at: datetime | None
    updated_at: datetime
    tasks_total: int


class TaskFact(NamedTuple):
    task_id: UUID
    run_id: UUID
    org_id: UUID
    status: TaskStatus
    started_at: datetime
    finished_at: datetime | None
    updated_at: datetime
    failed_attempt_causes: list[str]


TaskResultRow = tuple[Task, TaskBreakdown | None, EvaluationResult | None, ErrorResult | None]


class TaskOutcome(NamedTuple):
    task_id: str
    failure_category: FailureCategory | None
    reward: float | None
    execution_outcome: ExecutionOutcome | None
    grading_outcome: GradingOutcome | None


UNCATEGORIZED_FAILURE = "uncategorized"


def _failure_bucket(category: FailureCategory | None) -> str:
    return FailureCategory(category).value if category else UNCATEGORIZED_FAILURE


def _run_feed_updates() -> tuple[Any, ColumnElement[Any]]:
    ranked = (
        cast(Any, select)(
            col(RunProject.benchmark_id).label("benchmark_id"),
            col(RunProject.project_id).label("project_id"),
            col(RunProject.created_at).label("linked_at"),
            func.row_number()
            .over(partition_by=col(RunProject.benchmark_id), order_by=col(RunProject.id).desc())
            .label("newest"),
        )
    ).subquery()
    linked_or_started = func.coalesce(ranked.c.linked_at, col(Benchmark.started_at))
    updated_at = case(
        (col(Benchmark.finished_at) > linked_or_started, col(Benchmark.finished_at)),
        else_=linked_or_started,
    )
    return ranked, later_of(updated_at, col(Benchmark.updated_at))


TaskSort = Literal["task_id", "started_at", "duration", "status", "last_log_at"]

_STATUS_SORT_PRIORITY = case(
    {
        TaskStatus.ERROR: 6,
        TaskStatus.STOPPED: 5,
        TaskStatus.FINISHED: 4,
        TaskStatus.EVALUATING: 3,
        TaskStatus.IN_PROGRESS: 2,
        TaskStatus.BUILDING: 1,
        TaskStatus.PENDING: 0,
    },
    value=col(Task.status),
    else_=-1,
)


_ARGUMENTS = type_coerce(col(Benchmark.arguments), JSON)
_BUDGET_WAIT_BY_PRIORITY = (
    BudgetWaitReason.PENDING,
    BudgetWaitReason.HISTORY,
    BudgetWaitReason.QUOTA,
    BudgetWaitReason.MISCONFIGURED,
    BudgetWaitReason.UNREACHABLE,
)
_BUDGET_WAIT_PRIORITY = {reason.value: rank for rank, reason in enumerate(_BUDGET_WAIT_BY_PRIORITY)}
_SHOWN_DATASET = col(Benchmark.shown_dataset)


FinishedEvaluationRow = tuple[
    UUID, datetime, dict[str, Any], AgentCausedExitReason | None, UUID, str, TaskBreakdown | None
]


class FilterOptions(NamedTuple):
    benchmark_names: list[str]
    agent_names: list[str]
    models: list[str]
    datasets: list[str]
    started_by_emails: list[str]


class BenchmarkRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def recorded_secret_uses(self, org_id: UUID) -> list[tuple[str, dict[str, str]]]:
        contract = type_coerce(col(Benchmark.arguments), JSON)["contract"]
        agent = contract["name"].as_string()
        secrets = contract["secrets"].as_string()
        rows = self._session.exec(
            select(agent, secrets)
            .where(col(Benchmark.org_id) == org_id, agent.is_not(None), secrets.is_not(None))
            .distinct()
        ).all()
        return [(str(agent), json.loads(references)) for agent, references in rows]

    def get(self, org_id: UUID, benchmark_id: UUID) -> Benchmark | None:
        benchmark = self._session.get(Benchmark, benchmark_id)
        return benchmark if benchmark is not None and benchmark.org_id == org_id else None

    def admission_waits(self, benchmark_ids: Sequence[UUID]) -> dict[UUID, tuple[int, str]]:
        return {
            run_id: (waiting_count, _BUDGET_WAIT_BY_PRIORITY[cast(int, rank)].label)
            for run_id, waiting_count, rank in self._session.exec(
                select(
                    col(Task.benchmark),
                    func.count(),
                    func.max(case(_BUDGET_WAIT_PRIORITY, value=col(Task.admission_wait_reason))),
                )
                .where(
                    col(Task.benchmark).in_(benchmark_ids),
                    col(Task.status).in_((TaskStatus.PENDING, TaskStatus.BUILDING)),
                    col(Task.admission_wait_reason).is_not(None),
                )
                .group_by(col(Task.benchmark))
            ).all()
            if rank is not None
        }

    def budget_task_counts(self, quota_members: Sequence[str]) -> BudgetTaskCounts:
        contract = _ARGUMENTS["contract"]
        running_statuses = (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)
        running, held = self._session.exec(
            select(
                func.count().filter(col(Task.status).in_(running_statuses)),
                func.count().filter(
                    col(Task.status) == TaskStatus.PENDING, col(Task.admission_wait_reason).is_not(None)
                ),
            )
            .select_from(Task)
            .join(Benchmark, col(Task.benchmark) == col(Benchmark.id))
            .where(col(Task.status).in_((*running_statuses, TaskStatus.PENDING)))
            .where(
                contract["model"].as_string().in_(quota_members)
                | contract["kwargs"]["model"].as_string().in_(quota_members)
            )
        ).one()
        return BudgetTaskCounts(running_tasks=running, held_tasks=held)

    def clear_capped_budget_waits(self, benchmark: Benchmark) -> None:
        if benchmark.queue_pool_id is None or not is_reserved_queue_pool_id(benchmark.queue_pool_id):
            return
        if (
            self.count_tasks(
                benchmark.org_id, benchmark.id, (TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)
            )
            < benchmark.arguments.concurrency
        ):
            return
        self._session.exec(
            update(Task)
            .where(col(Task.benchmark) == benchmark.id)
            .where(col(Task.status) == TaskStatus.PENDING, col(Task.admission_wait_reason).is_not(None))
            .values(admission_wait_reason=None)
        )

    def get_for_creator(self, org_id: UUID, benchmark_id: UUID, creator: str) -> Benchmark | None:
        benchmark = self.get(org_id, benchmark_id)
        return benchmark if benchmark is not None and benchmark.started_by_id == creator else None

    def lock_admission(self, benchmark_id: UUID) -> None:
        if self._session.get_bind().dialect.name == "postgresql":
            self._session.execute(
                text("SELECT pg_advisory_xact_lock(:key)"),
                {"key": advisory_lock_key(f"run-admission:{benchmark_id}")},
            )

    def get_by_id(self, benchmark_id: UUID, *, for_update: bool = False, for_share: bool = False) -> Benchmark | None:
        return self._session.get(
            Benchmark,
            benchmark_id,
            populate_existing=for_update or for_share,
            with_for_update={"read": True} if for_share else for_update or None,
        )

    def lock_by_id(self, benchmark_id: UUID) -> Benchmark:
        return self._session.exec(
            select(Benchmark)
            .where(Benchmark.id == benchmark_id)
            .execution_options(populate_existing=True)
            .with_for_update()
        ).one()

    def status_by_id(self, benchmark_id: UUID) -> BenchmarkStatus | None:
        return self._session.exec(select(Benchmark.status).where(col(Benchmark.id) == benchmark_id)).one_or_none()

    def lock_pool(self, pool_id: str) -> Sequence[Benchmark]:
        return self._session.exec(
            select(Benchmark)
            .where(col(Benchmark.queue_pool_id) == pool_id)
            .order_by(col(Benchmark.id))
            .with_for_update()
        ).all()

    def archive(self, benchmark: Benchmark) -> None:
        if benchmark.archived_at is None:
            benchmark.archived_at = datetime.now(UTC)
            self._session.commit()

    def restore(self, benchmark: Benchmark) -> None:
        benchmark.archived_at = None
        self._session.commit()

    def lock(self, org_id: UUID, benchmark_id: UUID) -> Benchmark | None:
        return self._session.exec(
            select(Benchmark)
            .where(Benchmark.id == benchmark_id)
            .where(Benchmark.org_id == org_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        ).one_or_none()

    def _current_projects(self, org_id: UUID, *filters: Any) -> Any:
        ranked = (
            cast(Any, select)(
                col(RunProject.benchmark_id).label("benchmark_id"),
                col(RunProject.project_id).label("project_id"),
                func.row_number()
                .over(partition_by=col(RunProject.benchmark_id), order_by=col(RunProject.id).desc())
                .label("newest"),
            )
            .join(Benchmark, col(Benchmark.id) == col(RunProject.benchmark_id))
            .where(Benchmark.org_id == org_id, *filters)
        ).subquery()
        return cast(Any, select)(ranked.c.benchmark_id, ranked.c.project_id).where(ranked.c.newest == 1).subquery()

    def _in_project(self, query: Any, org_id: UUID, project_id: UUID) -> Any:
        linked = select(col(RunProject.benchmark_id)).where(RunProject.project_id == project_id)
        current = self._current_projects(org_id, col(RunProject.benchmark_id).in_(linked))
        return query.join(current, current.c.benchmark_id == col(Benchmark.id)).where(
            current.c.project_id == project_id
        )

    def _search_match(self, org_id: UUID, term: str, project_ids: Collection[UUID]) -> Any:
        dialect = session_dialect(self._session)
        texts = (
            Benchmark.name,
            Benchmark.agent_name,
            Benchmark.agent_model,
            Benchmark.started_by_email,
            Benchmark.label,
        )
        groups = select(RunGroup.id).where(
            RunGroup.org_id == org_id, fuzzy_column_match(col(RunGroup.name), term, dialect=dialect)
        )
        matches = [
            sa_cast(col(Benchmark.id), String).istartswith(term, autoescape=True),
            *(fuzzy_column_match(col(field), term, dialect=dialect) for field in texts),
            fuzzy_column_match(sa_cast(_SHOWN_DATASET, String), term, dialect=dialect),
            col(Benchmark.group_id).in_(groups),
        ]
        if project_ids:
            current = self._current_projects(org_id)
            in_projects = cast(Any, select)(current.c.benchmark_id).where(current.c.project_id.in_(project_ids))
            matches.append(col(Benchmark.id).in_(in_projects))
        return or_(*matches)

    def _filtered(
        self,
        filters: BenchmarkFilters,
        org_id: UUID,
        project_id: UUID | None = None,
        search_projects: Mapping[str, Collection[UUID]] | None = None,
    ) -> SelectOfScalar[Benchmark]:
        query = select(Benchmark).where(Benchmark.org_id == org_id).options(selectinload(Benchmark.final_evaluation))

        if project_id is not None:
            query = self._in_project(query, org_id, project_id)

        if filters.archived is not None:
            query = query.where(
                col(Benchmark.archived_at).is_not(None) if filters.archived else col(Benchmark.archived_at).is_(None)
            )

        for term in (filters.q or "").split():
            query = query.where(self._search_match(org_id, term, (search_projects or {}).get(term, ())))

        if filters.agent_name:
            query = query.where(col(Benchmark.agent_name).in_(filters.agent_name))

        if filters.model:
            query = query.where(col(Benchmark.agent_model) == filters.model)

        if filters.dataset:
            query = query.where(_SHOWN_DATASET == filters.dataset)

        if filters.label is not None:
            query = query.where(func.lower(Benchmark.label) == filters.label.lower())

        if filters.benchmark_name:
            query = query.where(col(Benchmark.name).in_(filters.benchmark_name))

        if filters.status:
            query = query.where(col(Benchmark.status).in_(filters.status))

        if filters.group_id is not None:
            query = query.where(Benchmark.group_id == filters.group_id)

        if filters.variant_id is not None:
            query = query.where(Benchmark.variant_id == filters.variant_id)

        if filters.started_after is not None:
            query = query.where(Benchmark.started_at > filters.started_after)

        if filters.started_before is not None:
            query = query.where(Benchmark.started_at < filters.started_before)

        if filters.started_by:
            normalized_emails = [s.strip().lower() for s in filters.started_by if s and s.strip()]
            if normalized_emails:
                query = query.where(col(Benchmark.started_by_email).in_(normalized_emails))

        direction = desc if filters.order_by == Order.DESC else asc
        return query.order_by(direction(Benchmark.started_at), direction(Benchmark.id))

    def list_filtered(
        self,
        filters: BenchmarkFilters,
        org_id: UUID,
        *,
        limit: int,
        offset: int = 0,
        after: tuple[datetime, UUID] | None = None,
        project_id: UUID | None = None,
        search_projects: Mapping[str, Collection[UUID]] | None = None,
    ) -> Sequence[Benchmark]:
        query = self._filtered(filters, org_id, project_id, search_projects)
        if after is not None:
            position = tuple_(col(Benchmark.started_at), col(Benchmark.id))
            cursor_position = tuple_(literal(after[0]), literal(str(after[1])))
            query = query.where(
                position < cursor_position if filters.order_by == Order.DESC else position > cursor_position
            )
        return self._session.exec(query.limit(limit).offset(offset)).all()

    def count_filtered(
        self,
        filters: BenchmarkFilters,
        org_id: UUID,
        *,
        project_id: UUID | None = None,
        search_projects: Mapping[str, Collection[UUID]] | None = None,
    ) -> int:
        return self._session.exec(
            select(func.count()).select_from(self._filtered(filters, org_id, project_id, search_projects).subquery())
        ).one()

    def list_by_ids(self, org_id: UUID, benchmark_ids: Sequence[UUID]) -> list[Benchmark]:
        return list(
            self._session.exec(
                select(Benchmark).where(Benchmark.org_id == org_id).where(col(Benchmark.id).in_(benchmark_ids))
            ).all()
        )

    def project_changes(
        self, after: tuple[datetime, UUID] | None, before: datetime, limit: int
    ) -> list[RunProjectChange]:
        ranked, updated_at = _run_feed_updates()
        query = (
            cast(Any, select)(
                col(Benchmark.id),
                ranked.c.project_id,
                col(Benchmark.group_id),
                col(Benchmark.name),
                col(Benchmark.agent_name),
                col(Benchmark.started_by_email),
                updated_at,
                col(Benchmark.started_at),
                col(Benchmark.finished_at),
            )
            .outerjoin(ranked, (ranked.c.benchmark_id == col(Benchmark.id)) & (ranked.c.newest == 1))
            .where(updated_at < before)
            .order_by(updated_at, col(Benchmark.id))
            .limit(limit)
        )
        if after is not None:
            query = query.where(tuple_(updated_at, col(Benchmark.id)) > tuple_(literal(after[0]), literal(after[1])))
        return [RunProjectChange(*row) for row in cast(Any, self._session.exec(query)).all()]

    def run_fact_changes(self, after: tuple[datetime, UUID] | None, before: datetime, limit: int) -> list[RunFact]:
        ranked, updated_at = _run_feed_updates()
        tasks_total = (
            select(func.count())
            .select_from(Task)
            .where(col(Task.benchmark) == col(Benchmark.id))
            .correlate(Benchmark)
            .scalar_subquery()
        )
        query = (
            cast(Any, select)(
                col(Benchmark.id),
                col(Benchmark.org_id),
                ranked.c.project_id,
                func.lower(col(Benchmark.started_by_email)),
                col(Benchmark.agent_name),
                col(Benchmark.agent_model),
                col(Benchmark.shown_dataset),
                col(Benchmark.status),
                col(Benchmark.started_at),
                col(Benchmark.finished_at),
                updated_at,
                tasks_total,
            )
            .outerjoin(ranked, (ranked.c.benchmark_id == col(Benchmark.id)) & (ranked.c.newest == 1))
            .where(updated_at < before)
            .order_by(updated_at, col(Benchmark.id))
            .limit(limit)
        )
        if after is not None:
            query = query.where(tuple_(updated_at, col(Benchmark.id)) > tuple_(literal(after[0]), literal(after[1])))
        return [RunFact(*row) for row in cast(Any, self._session.exec(query)).all()]

    def task_fact_changes(self, after: tuple[datetime, UUID] | None, before: datetime, limit: int) -> list[TaskFact]:
        latest_failure = (
            select(func.max(col(ErrorResult.created_at)))
            .where(col(ErrorResult.org_id) == col(Task.org_id), col(ErrorResult.task) == col(Task.id))
            .correlate(Task)
            .scalar_subquery()
        )
        updated_at = later_of(
            later_of(later_of(col(Task.started_at), col(Task.phase_started_at)), col(Task.finished_at)), latest_failure
        )
        query = (
            cast(Any, select)(
                col(Task.id),
                col(Task.benchmark),
                col(Task.org_id),
                col(Task.status),
                col(Task.started_at),
                col(Task.finished_at),
                updated_at,
            )
            .where(updated_at < before)
            .order_by(updated_at, col(Task.id))
            .limit(limit)
        )
        if after is not None:
            query = query.where(tuple_(updated_at, col(Task.id)) > tuple_(literal(after[0]), literal(after[1])))
        tasks = cast(Sequence[tuple[Any, ...]], self._session.exec(query).all())
        failures: defaultdict[UUID, list[FailureCategory | None]] = defaultdict(list)
        if tasks:
            errors = (
                select(ErrorResult.task, col(ErrorResult.category))
                .where(col(ErrorResult.task).in_([task[0] for task in tasks]))
                .order_by(col(ErrorResult.task), col(ErrorResult.created_at), col(ErrorResult.id))
            )
            for task_row_id, category in self._session.exec(errors).all():
                failures[task_row_id].append(category)
        return [
            TaskFact(*task, failed_attempt_causes=[_failure_bucket(category) for category in failures[task[0]]])
            for task in tasks
        ]

    def list_with_final_evaluation(self, benchmark_ids: Sequence[UUID]) -> Sequence[Benchmark]:
        return self._session.exec(
            select(Benchmark)
            .where(col(Benchmark.id).in_(benchmark_ids))
            .options(selectinload(Benchmark.final_evaluation))
        ).all()

    def list_by_status(self, statuses: Sequence[BenchmarkStatus]) -> Sequence[Benchmark]:
        return self._session.exec(
            select(Benchmark)
            .where(col(Benchmark.status).in_(statuses))
            .order_by(col(Benchmark.started_at), col(Benchmark.id))
        ).all()

    def lock_by_status(self, statuses: Sequence[BenchmarkStatus]) -> Sequence[Benchmark]:
        return self._session.exec(
            select(Benchmark).where(col(Benchmark.status).in_(statuses)).order_by(col(Benchmark.id)).with_for_update()
        ).all()

    def list_in_progress(self, org_id: UUID) -> list[Benchmark]:
        return list(
            self._session.exec(
                select(Benchmark)
                .where(col(Benchmark.org_id) == org_id)
                .where(col(Benchmark.status) == BenchmarkStatus.IN_PROGRESS)
                .order_by(col(Benchmark.started_at))
            ).all()
        )

    def count_active(self, org_id: UUID, *, excluding: UUID) -> int:
        return self._session.exec(
            select(func.count())
            .select_from(Benchmark)
            .where(col(Benchmark.org_id) == org_id)
            .where(col(Benchmark.status).in_([BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.STOPPING]))
            .where(col(Benchmark.id) != excluding)
        ).one()

    def task_state_counts(self, benchmark_ids: Sequence[UUID]) -> dict[UUID, dict[TaskStatus, int]]:
        rows = self._session.exec(
            select(Task.benchmark, Task.status, func.count())
            .where(col(Task.benchmark).in_(benchmark_ids))
            .group_by(col(Task.benchmark), col(Task.status))
        ).all()
        counts: dict[UUID, dict[TaskStatus, int]] = {}
        for benchmark_id, status, count in rows:
            counts.setdefault(benchmark_id, {})[TaskStatus(status)] = count
        return counts

    def newest_project_ids(self, org_id: UUID, benchmark_ids: Sequence[UUID]) -> dict[UUID, UUID]:
        current = self._current_projects(org_id, col(RunProject.benchmark_id).in_(benchmark_ids))
        return dict(self._session.exec(select(current.c.benchmark_id, current.c.project_id)).all())

    def final_score(self, benchmark: Benchmark) -> float | None:
        return self._session.exec(
            select(FinalEvaluation.final_score)
            .where(col(FinalEvaluation.benchmark) == benchmark.id)
            .where(col(FinalEvaluation.org_id) == benchmark.org_id)
        ).first()

    def final_score_stderr(self, benchmark: Benchmark) -> float | None:
        properties = self._session.exec(
            select(col(FinalEvaluation.properties))
            .where(col(FinalEvaluation.benchmark) == benchmark.id)
            .where(col(FinalEvaluation.org_id) == benchmark.org_id)
        ).first()
        stderr = properties.get("score_stderr") if isinstance(properties, Mapping) else None
        if isinstance(stderr, bool) or not isinstance(stderr, int | float) or not math.isfinite(stderr):
            return None
        return float(stderr)

    def task_failures(self, benchmark: Benchmark) -> dict[str, tuple[str, FailureCategory | None]]:
        error_rows = self._session.exec(
            select(Task.task_id, col(ErrorResult.error_message), col(ErrorResult.category))
            .outerjoin(
                ErrorResult,
                (col(ErrorResult.task) == col(Task.id))
                & (col(ErrorResult.org_id) == benchmark.org_id)
                & col(ErrorResult.retry_scheduled).is_(False),
            )
            .where(Task.benchmark == benchmark.id)
            .where(Task.org_id == benchmark.org_id)
            .where(Task.status == TaskStatus.ERROR)
            .order_by(col(Task.id), col(ErrorResult.created_at).desc())
        ).all()
        failures: dict[str, tuple[str, FailureCategory | None]] = {}
        for task_id, error_message, category in error_rows:
            failures.setdefault(task_id, (error_message or "No error message was provided", category))
        return failures

    def task_error_history(self, benchmark: Benchmark, limit: int, offset: int) -> list[TaskErrorEvent]:
        statement = (
            sa_select(
                col(ErrorResult.id),
                col(Task.task_id),
                label("task_status", col(Task.status)),
                col(ErrorResult.attempt_id),
                col(ErrorResult.created_at),
                col(ErrorResult.retry_scheduled),
                col(ErrorResult.failed_attempt_number),
                col(ErrorResult.error_type),
                col(ErrorResult.cause_code),
                col(ErrorResult.phase),
                col(ErrorResult.category),
            )
            .join(Task, col(ErrorResult.task) == col(Task.id))
            .where(
                col(Task.benchmark) == benchmark.id,
                col(Task.org_id) == benchmark.org_id,
                col(ErrorResult.org_id) == benchmark.org_id,
            )
            .order_by(col(ErrorResult.created_at), col(ErrorResult.failed_attempt_number), col(ErrorResult.id))
            .limit(limit)
            .offset(offset)
        )
        return [
            TaskErrorEvent.model_validate(row, from_attributes=True)
            for row in self._session.exec(cast(Select[Any], statement))
        ]

    def filter_options(self, org_id: UUID, *, project_id: UUID | None = None) -> FilterOptions:
        columns = {
            "benchmark_names": col(Benchmark.name),
            "agent_names": col(Benchmark.agent_name),
            "models": col(Benchmark.agent_model),
            "datasets": _SHOWN_DATASET,
            "started_by_emails": col(Benchmark.started_by_email),
        }
        branches: list[Any] = []
        for field, value in columns.items():
            branch = (
                sa_select(literal(field).label("field"), value.label("value"))
                .where(col(Benchmark.org_id) == org_id)
                .where(value.is_not(None))
                .where(value != "")
            )
            if project_id is not None:
                branch = self._in_project(branch, org_id, project_id)
            branches.append(branch.group_by(value))
        values: dict[str, list[str]] = {field: [] for field in columns}
        for field, value in self._session.execute(union_all(*branches)):
            values[field].append(value)
        return FilterOptions(**values)

    def get_task(self, org_id: UUID, benchmark_id: UUID, task_id: str, *, refresh: bool = False) -> Task | None:
        return self._session.exec(
            select(Task)
            .where(Task.benchmark == benchmark_id)
            .where(Task.org_id == org_id)
            .where(Task.task_id == task_id)
            .execution_options(populate_existing=refresh)
        ).first()

    def list_tasks(
        self,
        org_id: UUID,
        benchmark_id: UUID,
        *,
        task_ids: Sequence[str] | None = None,
        statuses: Sequence[TaskStatus] | None = None,
    ) -> list[Task]:
        query = select(Task).where(col(Task.benchmark) == benchmark_id).where(col(Task.org_id) == org_id)
        if task_ids is not None:
            query = query.where(col(Task.task_id).in_(task_ids))
        if statuses is not None:
            query = query.where(col(Task.status).in_(statuses))
        return list(self._session.exec(query.order_by(col(Task.task_id))).all())

    def list_tasks_by_start(
        self, org_id: UUID, benchmark_id: UUID, statuses: Sequence[TaskStatus], *, for_update: bool = False
    ) -> list[Task]:
        query = (
            select(Task)
            .where(Task.benchmark == benchmark_id, Task.org_id == org_id)
            .where(col(Task.status).in_(statuses))
            .order_by(asc(Task.started_at), asc(Task.id))
        )
        if for_update:
            query = query.with_for_update()
        return list(self._session.exec(query).all())

    def retry_candidates(
        self,
        benchmark: Benchmark,
        retry: bool,
        rerun_task_ids: Sequence[str],
        *,
        force: bool = False,
        for_update: bool = False,
    ) -> list[Task]:
        query = select(Task).where(col(Task.benchmark) == benchmark.id, col(Task.org_id) == benchmark.org_id)
        if benchmark.status == BenchmarkStatus.IN_PROGRESS:
            query = query.where(
                col(Task.status).in_(
                    [TaskStatus.ERROR, TaskStatus.STOPPED, TaskStatus.FINISHED]
                    if force and retry and rerun_task_ids
                    else [TaskStatus.ERROR, TaskStatus.STOPPED]
                )
            )
            if rerun_task_ids:
                query = query.where(col(Task.task_id).in_(rerun_task_ids))
        elif retry and rerun_task_ids:
            query = query.where(col(Task.task_id).in_(rerun_task_ids))
        else:
            retry_statuses = [TaskStatus.STOPPED, TaskStatus.ERROR] if retry else [TaskStatus.STOPPED]
            query = query.where(or_(col(Task.status).in_(retry_statuses), col(Task.task_id).in_(rerun_task_ids)))
        query = query.order_by(asc(Task.started_at), asc(Task.id))
        if for_update:
            query = query.with_for_update()
        return list(self._session.exec(query).all())

    def lock_newest_tasks(
        self, org_id: UUID, benchmark_id: UUID, statuses: Sequence[TaskStatus], limit: int
    ) -> Sequence[Task]:
        return self._session.exec(
            select(Task)
            .where(col(Task.benchmark) == benchmark_id, col(Task.org_id) == org_id)
            .where(col(Task.status).in_(statuses))
            .order_by(desc(Task.started_at), desc(Task.id))
            .limit(limit)
            .with_for_update()
        ).all()

    def page_tasks(
        self,
        org_id: UUID,
        benchmark_id: UUID,
        statuses: Sequence[TaskStatus],
        task_id_search: str | None,
        sort: TaskSort,
        sort_dir: Literal["asc", "desc"],
        limit: int,
        offset: int,
        task_ids: Collection[str] | None = None,
        excluded_task_ids: Collection[str] = (),
    ) -> tuple[Sequence[TaskResultRow], int]:
        base_filters = [
            col(Task.benchmark) == benchmark_id,
            col(Task.org_id) == org_id,
        ]
        if task_ids is not None:
            base_filters.append(col(Task.task_id).in_(task_ids))
        if excluded_task_ids:
            base_filters.append(col(Task.task_id).not_in(excluded_task_ids))
        if statuses:
            base_filters.append(col(Task.status).in_(statuses))

        if terms := fuzzy_terms(task_id_search):
            dialect = session_dialect(self._session)
            base_filters.extend(fuzzy_column_match(col(Task.task_id), term, dialect=dialect) for term in terms)

        sort_expr = {
            "task_id": col(Task.task_id),
            "started_at": col(Task.started_at),
            "last_log_at": col(Task.last_log_at),
            "duration": func.coalesce(col(Task.finished_at), func.now()) - col(Task.started_at),
            "status": _STATUS_SORT_PRIORITY,
        }[sort]
        primary = sort_expr.asc() if sort_dir == "asc" else sort_expr.desc()
        order_by = [
            primary.nulls_last() if sort == "last_log_at" else primary,
            col(Task.started_at).desc(),
            col(Task.id),
        ]
        page = self._task_results(org_id).where(*base_filters).order_by(*order_by).limit(limit).offset(offset)
        rows = self._session.exec(page).all()
        total = self._session.exec(select(func.count()).select_from(Task).where(*base_filters)).one()
        return rows, total

    def count_auto_retries(self, task_row_id: UUID) -> int:
        return self._session.exec(
            select(func.count())
            .select_from(ErrorResult)
            .join(Task, col(Task.id) == col(ErrorResult.task))
            .where(
                col(ErrorResult.task) == task_row_id,
                col(ErrorResult.retry_scheduled).is_(True),
                or_(
                    col(Task.auto_retries_counted_from).is_(None),
                    col(ErrorResult.created_at) >= col(Task.auto_retries_counted_from),
                ),
            )
        ).one()

    def last_run_failure_causes(self, benchmark: Benchmark, task_id: str) -> list[str]:
        last_run = self._session.exec(
            select(Benchmark.id)
            .where(
                col(Benchmark.org_id) == benchmark.org_id,
                col(Benchmark.name) == benchmark.name,
                col(Benchmark.agent_name) == benchmark.agent_name,
                col(Benchmark.agent_model).is_not_distinct_from(benchmark.agent_model),
                col(Benchmark.dataset).is_not_distinct_from(benchmark.dataset),
                col(Benchmark.id) != benchmark.id,
                col(Benchmark.started_at) < benchmark.started_at,
            )
            .order_by(desc(Benchmark.started_at))
            .limit(1)
        ).first()
        if last_run is None:
            return []
        rows = self._session.exec(
            select(ErrorResult.error_type, ErrorResult.cause_code)
            .join(Task, col(Task.id) == col(ErrorResult.task))
            .where(
                col(Task.benchmark) == last_run,
                col(Task.task_id) == task_id,
                col(Task.status) == TaskStatus.ERROR,
                col(ErrorResult.retry_scheduled).is_(False),
                col(ErrorResult.created_at) >= col(Task.started_at),
            )
        ).all()
        return sorted({failure_cause_key(error_type, cause_code) for error_type, cause_code in rows})

    def get_task_by_id(self, task_row_id: UUID) -> Task | None:
        return self._session.get(Task, task_row_id)

    def lock_task_by_row_id(self, task_row_id: UUID) -> Task:
        return self._session.exec(
            select(Task).where(col(Task.id) == task_row_id).execution_options(populate_existing=True).with_for_update()
        ).one()

    def task_by_row_id(self, task_row_id: UUID) -> Task:
        return self._session.exec(
            select(Task).where(col(Task.id) == task_row_id).execution_options(populate_existing=True)
        ).one()

    def tasks_by_row_ids(self, task_row_ids: Collection[UUID]) -> Sequence[Task]:
        return self._session.exec(
            select(Task)
            .where(col(Task.id).in_(task_row_ids))
            .order_by(col(Task.id))
            .execution_options(populate_existing=True)
        ).all()

    def list_tasks_by_id_for_benchmark(self, benchmark_id: UUID, task_ids: Sequence[str]) -> Sequence[Task]:
        return self._session.exec(
            select(Task).where(col(Task.benchmark) == benchmark_id, col(Task.task_id).in_(task_ids))
        ).all()

    def lock_tasks_by_row_id_for_benchmark(self, benchmark_id: UUID, row_ids: Collection[UUID]) -> Sequence[Task]:
        return self._session.exec(
            select(Task)
            .where(col(Task.benchmark) == benchmark_id, col(Task.id).in_(row_ids))
            .order_by(col(Task.id))
            .with_for_update()
        ).all()

    def record_sandbox_link(
        self, provider: str, sandbox_id: str, benchmark_id: UUID, seen_at: datetime, attempt_id: str | None = None
    ) -> None:
        statement = insert(SandboxRecord).values(
            provider=provider,
            sandbox_id=sandbox_id,
            benchmark_id=benchmark_id,
            last_seen_at=seen_at,
            attempt_id=attempt_id,
        )
        self._session.exec(
            statement.on_conflict_do_update(
                index_elements=["provider", "sandbox_id"],
                set_={
                    "last_seen_at": later_of(col(SandboxRecord.last_seen_at), statement.excluded.last_seen_at),
                    "attempt_id": func.coalesce(col(SandboxRecord.attempt_id), statement.excluded.attempt_id),
                },
                where=col(SandboxRecord.benchmark_id) == statement.excluded.benchmark_id,
            )
        )

    def task_ids(self, org_id: UUID, benchmark_id: UUID, task_ids: Sequence[str] | None = None) -> set[str]:
        query = select(Task.task_id).where(col(Task.benchmark) == benchmark_id).where(col(Task.org_id) == org_id)
        if task_ids is not None:
            query = query.where(col(Task.task_id).in_(task_ids))
        return set(self._session.exec(query).all())

    def source_rejection(self, benchmark_id: UUID, source: str | None) -> str | None:
        return self._session.exec(
            select(ErrorResult.error_message)
            .join(Task, col(Task.id) == col(ErrorResult.task))
            .where(col(Task.benchmark) == benchmark_id)
            .where(col(Task.status) == TaskStatus.ERROR)
            .where(col(ErrorResult.created_at) >= col(Task.started_at))
            .where(col(ErrorResult.cause_code) == SANDBOX_REJECTED_CAUSE)
            .where(col(ErrorResult.sandbox_source).in_((ACCOUNT_REJECTION_SOURCE, source)))
            .limit(1)
        ).first()

    def count_tasks(self, org_id: UUID, benchmark_id: UUID, statuses: Sequence[TaskStatus] | None = None) -> int:
        query = select(func.count(col(Task.id))).where(col(Task.benchmark) == benchmark_id, col(Task.org_id) == org_id)
        if statuses is not None:
            query = query.where(col(Task.status).in_(statuses))
        return self._session.exec(query).one()

    def count_occupied_queued_slots(self, org_id: UUID, benchmark_id: UUID) -> int:
        return self._session.exec(
            select(func.count(col(Task.id)))
            .where(col(Task.benchmark) == benchmark_id, col(Task.org_id) == org_id)
            .where(
                col(Task.status).in_((TaskStatus.BUILDING, TaskStatus.IN_PROGRESS))
                | (
                    (col(Task.status) == TaskStatus.EVALUATING)
                    & (
                        col(Task.evaluation_phase_token).is_not(None)
                        | func.nullif(sa_cast(col(Task.eval_resume_state), String), "null").is_(None)
                    )
                )
            )
        ).one()

    def has_tasks(self, org_id: UUID, benchmark_id: UUID, statuses: Sequence[TaskStatus]) -> bool:
        return (
            self._session.exec(
                select(Task.id)
                .where(Task.benchmark == benchmark_id)
                .where(Task.org_id == org_id)
                .where(col(Task.status).in_(statuses))
                .limit(1)
            ).first()
            is not None
        )

    def lock_tasks(
        self,
        org_id: UUID,
        benchmark_id: UUID,
        *,
        task_ids: Sequence[str] | None = None,
        row_ids: Sequence[UUID] | None = None,
        statuses: Sequence[TaskStatus] | None = None,
        shed_stop_pending: bool = False,
    ) -> Sequence[Task]:
        query = select(Task).where(col(Task.benchmark) == benchmark_id).where(col(Task.org_id) == org_id)
        if task_ids is not None:
            query = query.where(col(Task.task_id).in_(task_ids))
        if row_ids is not None:
            query = query.where(col(Task.id).in_(row_ids))
        if statuses is not None:
            query = query.where(col(Task.status).in_(statuses))
        if shed_stop_pending:
            binding = type_coerce(col(Task.model_budget_grant_binding), JSON)
            query = query.where(binding["shed_stop_pending"].as_boolean().is_(True))
        return self._session.exec(
            query.order_by(col(Task.started_at), col(Task.id))
            .with_for_update()
            .execution_options(populate_existing=True)
        ).all()

    def lock_nonterminal_tasks(self, org_id: UUID, benchmark_id: UUID, task_ids: Sequence[str]) -> Sequence[Task]:
        return self._session.exec(
            select(Task)
            .where(col(Task.benchmark) == benchmark_id, col(Task.org_id) == org_id)
            .where(col(Task.status).notin_((TaskStatus.FINISHED, TaskStatus.ERROR, TaskStatus.STOPPED)))
            .where(col(Task.task_id).in_(task_ids))
            .with_for_update()
        ).all()

    def lock_owned_attempts(self, org_id: UUID, benchmark_id: UUID, row_ids: Sequence[UUID]) -> Sequence[Task]:
        return self._session.exec(
            select(Task)
            .where(col(Task.benchmark) == benchmark_id, col(Task.org_id) == org_id)
            .where(col(Task.id).in_(row_ids))
            .with_for_update()
        ).all()

    def lock_tasks_for_benchmark_by_ids(self, benchmark_id: UUID, task_ids: Sequence[str]) -> Sequence[Task]:
        return self._session.exec(
            select(Task)
            .where(col(Task.benchmark) == benchmark_id, col(Task.task_id).in_(task_ids))
            .order_by(col(Task.id))
            .with_for_update()
        ).all()

    def has_build_in_pool(self, pool_id: str) -> bool:
        return (
            self._session.exec(
                select(Task.id)
                .join(Benchmark, col(Task.benchmark) == col(Benchmark.id))
                .where(col(Task.status) == TaskStatus.BUILDING)
                .where(col(Benchmark.queue_pool_id) == pool_id)
            ).first()
            is not None
        )

    def final_errors(
        self, org_id: UUID, task_row_ids: Sequence[UUID]
    ) -> Sequence[tuple[UUID, datetime, str | None, FailureCategory | None]]:
        return self._session.exec(
            select(ErrorResult.task, ErrorResult.created_at, col(ErrorResult.error_message), col(ErrorResult.category))
            .where(col(ErrorResult.task).in_(task_row_ids))
            .where(col(ErrorResult.org_id) == org_id)
            .where(col(ErrorResult.retry_scheduled).is_(False))
        ).all()

    def finished_evaluations(self, org_id: UUID, benchmark_id: UUID) -> Sequence[FinishedEvaluationRow]:
        statement = cast(
            Select[FinishedEvaluationRow],
            sa_select(
                col(EvaluationResult.id),
                col(EvaluationResult.created_at),
                col(EvaluationResult.result),
                col(EvaluationResult.agent_caused_exit_reason),
                col(Task.id),
                col(Task.task_id),
                TaskBreakdown,
            )
            .join(Task, col(EvaluationResult.task) == col(Task.id))
            .outerjoin(TaskBreakdown, col(Task.task_breakdown) == col(TaskBreakdown.id))
            .where(col(Task.benchmark) == benchmark_id)
            .where(col(Task.org_id) == org_id)
            .where(col(EvaluationResult.org_id) == org_id)
            .where(col(Task.status) == TaskStatus.FINISHED)
            .order_by(col(EvaluationResult.task), desc(EvaluationResult.created_at), desc(EvaluationResult.id)),
        )
        return self._session.exec(statement).all()

    def average_task_breakdown(
        self, org_id: UUID, benchmark_id: UUID
    ) -> tuple[float | None, float | None, float | None, float | None]:
        return self._session.exec(
            select(
                func.avg(TaskBreakdown.sandbox_build_duration),
                func.avg(TaskBreakdown.agent_run_duration),
                func.avg(TaskBreakdown.evaluation_run_duration),
                func.avg(TaskBreakdown.sandbox_run_duration),
            )
            .join(Task, col(Task.task_breakdown) == col(TaskBreakdown.id))
            .where(Task.benchmark == benchmark_id)
            .where(Task.org_id == org_id)
        ).one()

    def task_states(
        self, org_id: UUID, benchmark_id: UUID, task_ids: Sequence[str]
    ) -> Sequence[tuple[str, str, datetime]]:
        return self._session.exec(
            select(Task.task_id, Task.status, Task.started_at)
            .where(col(Task.task_id).in_(task_ids))
            .where(Task.benchmark == benchmark_id)
            .where(Task.org_id == org_id)
        ).all()

    def lock_task(
        self,
        org_id: UUID,
        benchmark_id: UUID,
        task_row_id: UUID,
        *,
        started_at: datetime | None = None,
        statuses: Sequence[TaskStatus] | None = None,
    ) -> Task | None:
        query = (
            select(Task)
            .where(col(Task.id) == task_row_id)
            .where(col(Task.org_id) == org_id)
            .where(col(Task.benchmark) == benchmark_id)
        )
        if started_at is not None:
            query = query.where(col(Task.started_at) == started_at)
        if statuses is not None:
            query = query.where(col(Task.status).in_(statuses))
        return self._session.exec(query.with_for_update()).one_or_none()

    def update_task(
        self,
        task_row_id: UUID,
        org_id: UUID,
        values: dict[str, Any],
        *,
        expected_started_at: datetime | None = None,
        expected_status: TaskStatus | tuple[TaskStatus, ...] | None = None,
    ) -> bool:
        task_update = update(Task).where(col(Task.id) == task_row_id).where(col(Task.org_id) == org_id)
        if expected_started_at is not None:
            task_update = task_update.where(col(Task.started_at) == expected_started_at)
        if expected_status is None:
            task_update = task_update.where(
                col(Task.status).not_in((TaskStatus.FINISHED, TaskStatus.ERROR, TaskStatus.STOPPED))
            )
        elif isinstance(expected_status, tuple):
            task_update = task_update.where(col(Task.status).in_(expected_status))
        else:
            task_update = task_update.where(col(Task.status) == expected_status)
        return self._session.exec(task_update.values(**values)).rowcount > 0

    def lock_runnable_tasks(
        self, benchmark: Benchmark, task_ids: Sequence[str], dispatch: ExecutorDispatch, *, enforce_model_budget: bool
    ) -> Sequence[tuple[Task, UUID | None]]:
        attempt_scope = or_(
            col(Task.started_at) <= dispatch.created_at,
            col(Task.status).in_((TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING))
            & (col(Task.build_phase_dispatch_id) == dispatch.id),
            (col(Task.status) == TaskStatus.EVALUATING) & (col(Task.evaluation_phase_dispatch_id) == dispatch.id),
            col(SandboxBuildReservation.executor_dispatch_id) == dispatch.id,
        )
        if enforce_model_budget:
            attempt_scope = or_(attempt_scope, col(Task.model_budget_dispatch_id) == dispatch.id)
        return self._session.exec(
            select(Task, col(SandboxBuildReservation.executor_dispatch_id))
            .outerjoin(
                SandboxBuildReservation,
                (col(Task.status) == TaskStatus.BUILDING)
                & (col(SandboxBuildReservation.task_row_id) == col(Task.id))
                & (col(SandboxBuildReservation.attempt_started_at) == col(Task.started_at)),
            )
            .where(col(Task.benchmark) == benchmark.id)
            .where(col(Task.org_id) == benchmark.org_id)
            .where(col(Task.task_id).in_(task_ids))
            .where(col(Task.status).in_(RUNNABLE_TASK_STATUSES))
            .where(attempt_scope)
            .with_for_update(of=Task)
        ).all()

    def pending_tasks(self, benchmark: Benchmark) -> Sequence[Task]:
        return self._session.exec(
            select(Task)
            .where(col(Task.benchmark) == benchmark.id)
            .where(col(Task.org_id) == benchmark.org_id)
            .where(col(Task.status) == TaskStatus.PENDING)
            .order_by(col(Task.task_id))
        ).all()

    def final_score_inputs(self, org_id: UUID, benchmark_id: UUID) -> dict[str, dict[str, Any] | None]:
        task_rows = self._session.exec(
            select(Task.id, Task.task_id, Task.status)
            .where(col(Task.benchmark) == benchmark_id, col(Task.org_id) == org_id)
            .order_by(col(Task.id))
        ).all()
        latest_results: dict[UUID, dict[str, Any]] = {}
        for task_row_id, _result_id, result in self.latest_evaluation_results(org_id, benchmark_id):
            latest_results.setdefault(task_row_id, result)
        return {
            task_id: latest_results[task_row_id]
            if status == TaskStatus.FINISHED and task_row_id in latest_results
            else None
            for task_row_id, task_id, status in task_rows
        }

    def _task_results(self, org_id: UUID) -> Select[TaskResultRow]:
        latest_error = (
            select(ErrorResult.id)
            .where(ErrorResult.task == Task.id, ErrorResult.org_id == org_id)
            .where(col(ErrorResult.retry_scheduled).is_(False))
            .order_by(desc(ErrorResult.created_at), desc(ErrorResult.id))
            .limit(1)
            .correlate(Task)
            .scalar_subquery()
        )
        latest_evaluation = (
            select(EvaluationResult.id)
            .where(EvaluationResult.task == Task.id, EvaluationResult.org_id == org_id)
            .order_by(desc(EvaluationResult.created_at), desc(EvaluationResult.id))
            .limit(1)
            .correlate(Task)
            .scalar_subquery()
        )
        return cast(
            Select[TaskResultRow],
            select(Task, TaskBreakdown, EvaluationResult, ErrorResult)
            .select_from(Task)
            .outerjoin(TaskBreakdown, col(Task.task_breakdown) == col(TaskBreakdown.id))
            .outerjoin(ErrorResult, col(ErrorResult.id) == case((col(Task.status) == TaskStatus.ERROR, latest_error)))
            .outerjoin(
                EvaluationResult,
                col(EvaluationResult.id) == case((col(Task.status) == TaskStatus.FINISHED, latest_evaluation)),
            )
            .where(col(Task.org_id) == org_id),
        )

    def task_result(self, org_id: UUID, benchmark_id: UUID, task_id: str) -> TaskResultRow | None:
        query = self._task_results(org_id).where(col(Task.benchmark) == benchmark_id, col(Task.task_id) == task_id)
        return self._session.exec(query).one_or_none()

    def task_outcomes(self, org_id: UUID, benchmark_id: UUID) -> Sequence[TaskOutcome]:
        run_tasks = self._task_results(org_id).where(col(Task.benchmark) == benchmark_id)
        statement = run_tasks.with_only_columns(
            col(Task.task_id),
            col(Task.status),
            col(EvaluationResult.result),
            func.coalesce(col(EvaluationResult.agent_caused_exit_reason), col(TaskBreakdown.agent_caused_exit_reason)),
            col(ErrorResult.category),
            col(ErrorResult.phase),
        )
        outcomes: list[TaskOutcome] = []
        for name, status, result, reason, category, phase in self._session.exec(cast(Select[Any], statement)):
            execution, grading = classify_task_outcomes(status, reason, phase, result is not None)
            outcomes.append(
                TaskOutcome(
                    task_id=name,
                    failure_category=category,
                    reward=headline_reward(result.get("rewards")) if result is not None else None,
                    execution_outcome=execution,
                    grading_outcome=grading,
                )
            )
        return outcomes

    def list_in_progress_with_pending_tasks(self) -> Sequence[Benchmark]:
        return self._session.exec(
            select(Benchmark)
            .where(col(Benchmark.status) == BenchmarkStatus.IN_PROGRESS)
            .where(col(Benchmark.id).in_(select(col(Task.benchmark)).where(col(Task.status) == TaskStatus.PENDING)))
            .order_by(col(Benchmark.id))
        ).all()

    def lock_all_tasks(self, statuses: Sequence[TaskStatus]) -> list[Task]:
        return list(
            self._session.exec(
                select(Task).where(col(Task.status).in_(statuses)).order_by(col(Task.id)).with_for_update()
            ).all()
        )

    def clear_native_output(self, task_row_id: UUID, sandbox_id: str, attempt_started_at: str) -> None:
        stored = type_coerce(col(Task.active_native_output), JSON)
        self._session.exec(
            update(Task)
            .where(col(Task.id) == task_row_id)
            .where(stored["sandbox_id"].as_string() == sandbox_id)
            .where(stored["attempt_started_at"].as_string() == attempt_started_at)
            .values(active_native_output=None)
            .execution_options(synchronize_session=False)
        )

    def get_or_create_task_breakdown(self, task: Task) -> TaskBreakdown:
        if task.task_breakdown is not None:
            return self._session.get_one(TaskBreakdown, task.task_breakdown)
        task_breakdown = TaskBreakdown()
        self._session.add(task_breakdown)
        self._session.flush()
        task.task_breakdown = task_breakdown.id
        return task_breakdown

    def get_task_breakdown(self, task_breakdown_id: UUID) -> TaskBreakdown | None:
        return self._session.get(TaskBreakdown, task_breakdown_id)

    def save(self, *rows: SQLModel) -> None:
        self._session.add_all(rows)
        waived = [
            row.task for row in rows if isinstance(row, ErrorResult) and row.category == FailureCategory.INFRASTRUCTURE
        ]
        if waived:
            runs = select(Task.benchmark).where(col(Task.id).in_(waived))
            self._session.exec(update(Benchmark).where(col(Benchmark.id).in_(runs)).values(updated_at=func.now()))

    def add_tasks_with_errors(self, tasks: Sequence[Task], errors: Sequence[ErrorResult]) -> None:
        self._session.add_all(tasks)
        self._session.flush()
        self._session.add_all(errors)

    def add_tasks(self, org_id: UUID, benchmark_id: UUID, task_ids: Sequence[str]) -> None:
        self._session.add_all(Task(org_id=org_id, benchmark=benchmark_id, task_id=task_id) for task_id in task_ids)

    def assign_model_budget_dispatch(self, benchmark_id: UUID, task_ids: Sequence[str], dispatch_id: UUID) -> None:
        self._session.exec(
            update(Task)
            .where(col(Task.benchmark) == benchmark_id, col(Task.task_id).in_(task_ids))
            .values(model_budget_dispatch_id=dispatch_id)
        )

    def delete_final_evaluation(self, benchmark: Benchmark) -> None:
        evaluation = benchmark.final_evaluation
        if evaluation is not None:
            benchmark.final_evaluation = None
            self._session.delete(evaluation)

    def replace_final_evaluation(self, benchmark: Benchmark, final_evaluation: FinalEvaluation) -> None:
        if benchmark.final_evaluation:
            self._session.delete(benchmark.final_evaluation)
            self._session.flush()
        self._session.add(final_evaluation)

    def task_attempts(
        self, org_id: UUID, benchmark_id: UUID, *, for_update: bool = False
    ) -> Sequence[tuple[UUID, str, datetime, TaskStatus]]:
        query = (
            select(Task.id, Task.task_id, Task.started_at, Task.status)
            .where(col(Task.benchmark) == benchmark_id)
            .where(col(Task.org_id) == org_id)
            .order_by(col(Task.id))
        )
        if for_update:
            query = query.with_for_update()
        return cast(Sequence[tuple[UUID, str, datetime, TaskStatus]], self._session.exec(query).all())

    def latest_evaluation_results(
        self, org_id: UUID, benchmark_id: UUID
    ) -> Sequence[tuple[UUID, UUID, dict[str, Any]]]:
        return cast(
            Sequence[tuple[UUID, UUID, dict[str, Any]]],
            self._session.exec(
                select(EvaluationResult.task, EvaluationResult.id, EvaluationResult.result)  # pyright: ignore[reportUnknownArgumentType]
                .join(Task, col(EvaluationResult.task) == col(Task.id))
                .where(col(Task.benchmark) == benchmark_id)
                .where(col(Task.org_id) == org_id)
                .where(col(EvaluationResult.org_id) == org_id)
                .distinct(col(EvaluationResult.task))
                .order_by(col(EvaluationResult.task), desc(EvaluationResult.created_at), desc(EvaluationResult.id))
            ).all(),
        )

    def stop_tasks(
        self,
        org_id: UUID,
        benchmark_id: UUID,
        statuses: Sequence[TaskStatus],
        task_ids: Sequence[str] | None = None,
    ) -> Sequence[Task]:
        statement = (
            update(Task)
            .where(col(Task.benchmark) == benchmark_id)
            .where(col(Task.org_id) == org_id)
            .where(col(Task.status).in_(statuses))
        )
        if task_ids:
            statement = statement.where(col(Task.task_id).in_(task_ids))
        return (
            self._session.exec(
                statement.values(status=TaskStatus.STOPPED, active_native_output=None, phase_started_at=func.now())
                .returning(Task)
                .execution_options(populate_existing=True)
            )
            .scalars()
            .all()
        )

    def restart_evaluations(self, task_ids: Sequence[UUID], dispatch: ExecutorDispatch) -> int:
        return self._session.exec(
            update(Task)
            .where(col(Task.id).in_(task_ids))
            .where(col(Task.status) == TaskStatus.EVALUATING)
            .values(
                started_at=dispatch.created_at,
                last_log_at=None,
                evaluation_phase_dispatch_id=dispatch.id,
                evaluation_phase_token=None,
            )
        ).rowcount

    def has_active_evaluation_owner(self, dispatch_id: UUID | None) -> bool:
        if dispatch_id is None:
            return False
        return (
            self._session.exec(
                select(ExecutorDispatch.id)
                .where(col(ExecutorDispatch.id) == dispatch_id)
                .where(col(ExecutorDispatch.status) == ExecutorDispatchStatus.RUNNING)
                .where(
                    col(ExecutorDispatch.ecs_task_arn).is_not(None)
                    | (col(ExecutorDispatch.lease_expires_at) > func.clock_timestamp())
                )
            ).first()
            is not None
        )


BenchmarkRepositoryDependency = Annotated[BenchmarkRepository, Depends(BenchmarkRepository)]
