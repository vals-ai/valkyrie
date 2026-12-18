import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from datetime import UTC, date, datetime, time, timedelta
from typing import Annotated, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

from cachetools import TTLCache
from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request
from pydantic import BaseModel

from tracker import config
from tracker.auth.identity import LoginIdentity, get_current_login
from tracker.domain import BenchmarkStatus, TaskStatus
from tracker.logging import get_logger
from tracker.repositories.fleet import (
    Audience,
    FleetCost,
    FleetRepository,
    FleetRepositoryDependency,
    FleetRun,
    FleetTask,
)
from tracker.repositories.organization import OrgDirectoryEntry, OrganizationRepositoryDependency

logger = get_logger(__name__)
router = APIRouter(prefix="/admin", tags=["admin"])

STAFF_EMAIL_DOMAIN = "vals.ai"
STAFF_ONLY = {"description": "The route is hidden from anyone not signed in with a verified Vals AI email"}
REPORTING_ZONE = ZoneInfo("America/Los_Angeles")
TOP_ROWS = 10
TOP_MOVERS = 8
MIN_P90_SAMPLES = 10
OVERVIEW_TTL_SECONDS = 30
_HIDDEN_STATUSES = frozenset({401, 403, 404})


class StaffAccessResponse(BaseModel):
    staff: bool
    email: str | None
    url: str | None = None


class LatencySummary(BaseModel):
    p50_seconds: float | None
    p90_seconds: float | None
    p99_seconds: float | None
    samples: int


class AdminLive(BaseModel):
    runs_in_progress: int
    tasks_queued: int
    tasks_running: int
    oldest_queued_at: datetime | None


class AdminOrgSummary(BaseModel):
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


class AdminOrgDirectoryResponse(BaseModel):
    total: int
    orgs: list[AdminOrgSummary]


class AdminTotals(BaseModel):
    users: int
    active_users: int
    new_users: int
    organizations: int
    active_organizations: int
    new_organizations: int
    runs_started: int
    runs_finished: int
    runs_errored: int
    runs_stopped: int
    tasks_started: int
    tasks_finished: int
    tasks_errored: int
    spend_usd: float


Granularity = Literal["hour", "day"]


class AdminWindow(BaseModel):
    active_users: int
    new_users: int
    active_organizations: int
    new_organizations: int
    runs_started: int
    tasks_finished: int
    tasks_errored: int
    spend_usd: float
    task_p90_seconds: float | None


class AdminBucket(BaseModel):
    start: datetime
    runs_started: int
    active_users: int
    new_users: int
    tasks_finished: int
    tasks_errored: int
    task_p90_seconds: float | None
    spend_usd: float


class AdminSpendCosts(BaseModel):
    generation: float = 0
    search: float = 0
    daytona: float = 0
    modal: float = 0
    compute: float = 0


class AdminSpendDay(BaseModel):
    date: date
    costs: AdminSpendCosts


class AdminMonth(BaseModel):
    month_to_date_usd: float
    previous_month_to_date_usd: float
    previous_month_usd: float
    projected_usd: float
    days_elapsed: int
    days_in_month: int


class AdminMover(BaseModel):
    name: str
    spend_usd: float
    previous_spend_usd: float
    runs: int
    previous_runs: int
    tasks: int
    tasks_errored: int


class AdminCostType(BaseModel):
    cost_type: str
    amount_usd: float


class AdminFailure(BaseModel):
    category: str
    phase: str | None
    count: int


class AdminPhase(BaseModel):
    phase: str
    p50_seconds: float
    p90_seconds: float
    samples: int


class AdminOrganization(BaseModel):
    name: str
    runs: int
    active_users: int
    tasks: int
    tasks_errored: int
    spend_usd: float
    last_run_at: datetime | None


class AdminUser(BaseModel):
    email: str
    organization: str
    runs: int
    spend_usd: float
    last_run_at: datetime | None


class AdminOverviewResponse(BaseModel):
    generated_at: datetime
    days: int
    live: AdminLive
    totals: AdminTotals
    previous: AdminWindow
    month: AdminMonth
    task_latency: LatencySummary
    run_latency: LatencySummary
    phases: list[AdminPhase]
    failures: list[AdminFailure]
    spend_by_type: list[AdminCostType]
    granularity: Granularity
    series: list[AdminBucket]
    spend_days: list[AdminSpendDay]
    movers: list[AdminMover]
    organizations: list[AdminOrganization]
    users: list[AdminUser]


def is_staff_email(email: str | None) -> bool:
    return email is not None and email.lower().rpartition("@")[2] == STAFF_EMAIL_DOMAIN


async def get_staff_login(request: Request) -> LoginIdentity | None:
    if not config.AUTH_REQUIRED:
        return None
    try:
        login = await get_current_login(request)
    except HTTPException as error:
        if error.status_code in _HIDDEN_STATUSES:
            raise HTTPException(status_code=404, detail="Not Found") from error
        raise
    if not is_staff_email(login.email):
        logger.info("Refused an admin request from a non-staff login", extra={"user_id": login.user_id})
        raise HTTPException(status_code=404, detail="Not Found")
    return login


StaffLogin = Annotated[LoginIdentity | None, Depends(get_staff_login)]
overview_cache = TTLCache[int, "AdminOverviewResponse"](maxsize=8, ttl=OVERVIEW_TTL_SECONDS)


def _utc(moment: datetime) -> datetime:
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment


def _seconds(started_at: datetime, finished_at: datetime | None) -> float | None:
    if finished_at is None:
        return None
    return max(0.0, (_utc(finished_at) - _utc(started_at)).total_seconds())


def _percentile(ordered: Sequence[float], quantile: float) -> float | None:
    if not ordered:
        return None
    return ordered[min(len(ordered) - 1, max(0, math.ceil(quantile * len(ordered)) - 1))]


def latency_summary(durations: Iterable[float | None]) -> LatencySummary:
    ordered = sorted(duration for duration in durations if duration is not None)
    return LatencySummary(
        p50_seconds=_percentile(ordered, 0.5),
        p90_seconds=_percentile(ordered, 0.9),
        p99_seconds=_percentile(ordered, 0.99),
        samples=len(ordered),
    )


def _bucket_start(moment: datetime, granularity: Granularity) -> datetime:
    local = _utc(moment).astimezone(REPORTING_ZONE)
    if granularity == "hour":
        return local.replace(minute=0, second=0, microsecond=0)
    return datetime.combine(local.date(), time(), REPORTING_ZONE)


def _bucket_starts(since: datetime, now: datetime, granularity: Granularity) -> list[datetime]:
    if granularity == "day":
        first, last = _bucket_start(since, "day").date(), _bucket_start(now, "day").date()
        return [
            datetime.combine(first + timedelta(days=offset), time(), REPORTING_ZONE)
            for offset in range((last - first).days + 1)
        ]
    first, last = _bucket_start(since, "hour").astimezone(UTC), _bucket_start(now, "hour").astimezone(UTC)
    hours = int((last - first).total_seconds() // 3600)
    return [(first + timedelta(hours=offset)).astimezone(REPORTING_ZONE) for offset in range(hours + 1)]


def _series(
    since: datetime,
    now: datetime,
    granularity: Granularity,
    runs: list[FleetRun],
    tasks: list[FleetTask],
    costs: list[FleetCost],
    first_runs: dict[str, datetime],
) -> list[AdminBucket]:
    def key(moment: datetime) -> datetime:
        return _bucket_start(moment, granularity).astimezone(UTC)

    started = Counter(key(run.started_at) for run in runs)
    users: defaultdict[datetime, set[str]] = defaultdict(set)
    for run in runs:
        if run.started_by_email:
            users[key(run.started_at)].add(run.started_by_email.lower())
    new_users = Counter(key(first) for first in first_runs.values() if since <= _utc(first) <= now)
    finished = Counter(
        key(task.finished_at) for task in tasks if task.finished_at is not None and task.status == TaskStatus.FINISHED
    )
    errored = Counter(
        key(task.finished_at) for task in tasks if task.finished_at is not None and task.status == TaskStatus.ERROR
    )
    durations: defaultdict[datetime, list[float | None]] = defaultdict(list)
    for task in tasks:
        if task.finished_at is not None and task.status == TaskStatus.FINISHED:
            durations[key(task.finished_at)].append(_seconds(task.started_at, task.finished_at))
    spend: defaultdict[datetime, float] = defaultdict(float)
    for cost in costs:
        spend[key(cost.incurred_at)] += cost.amount_usd
    buckets: list[AdminBucket] = []
    for start in _bucket_starts(since, now, granularity):
        utc_start = start.astimezone(UTC)
        buckets.append(
            AdminBucket(
                start=start,
                runs_started=started[utc_start],
                active_users=len(users[utc_start]),
                new_users=new_users[utc_start],
                tasks_finished=finished[utc_start],
                tasks_errored=errored[utc_start],
                task_p90_seconds=_trend_p90(durations[utc_start]),
                spend_usd=round(spend[utc_start], 6),
            )
        )
    return buckets


def _trend_p90(durations: Iterable[float | None]) -> float | None:
    summary = latency_summary(durations)
    return summary.p90_seconds if summary.samples >= MIN_P90_SAMPLES else None


def _spend_category(cost: FleetCost) -> str:
    if cost.cost_type == "model":
        return "generation"
    if cost.cost_type == "search":
        return "search"
    if cost.cost_type == "sandbox" and cost.provider.lower() in ("daytona", "modal"):
        return cost.provider.lower()
    return "compute"


def _spend_days(since: datetime, now: datetime, costs: list[FleetCost]) -> list[AdminSpendDay]:
    days: dict[date, defaultdict[str, float]] = {
        start.date(): defaultdict(float) for start in _bucket_starts(since, now, "day")
    }
    for cost in costs:
        day = _bucket_start(cost.incurred_at, "day").date()
        if day in days:
            days[day][_spend_category(cost)] += cost.amount_usd
    return [
        AdminSpendDay(date=day, costs=AdminSpendCosts(**{name: round(amount, 6) for name, amount in amounts.items()}))
        for day, amounts in days.items()
    ]


def _count_between(firsts: Iterable[datetime], start: datetime, end: datetime) -> int:
    return sum(1 for first in firsts if start <= _utc(first) < end)


def _window(
    start: datetime,
    end: datetime,
    runs: list[FleetRun],
    settled: list[FleetTask],
    costs: list[FleetCost],
    first_users: dict[str, datetime],
    first_organizations: dict[UUID, datetime],
) -> AdminWindow:
    statuses = Counter(task.status for task in settled)
    return AdminWindow(
        active_users=len({run.started_by_email.lower() for run in runs if run.started_by_email}),
        new_users=_count_between(first_users.values(), start, end),
        active_organizations=len({run.org_id for run in runs}),
        new_organizations=_count_between(first_organizations.values(), start, end),
        runs_started=len(runs),
        tasks_finished=statuses[TaskStatus.FINISHED],
        tasks_errored=statuses[TaskStatus.ERROR],
        spend_usd=round(sum(cost.amount_usd for cost in costs), 2),
        task_p90_seconds=_trend_p90(
            _seconds(task.started_at, task.finished_at) for task in settled if task.status == TaskStatus.FINISHED
        ),
    )


def _month_start(moment: datetime) -> datetime:
    local = moment.astimezone(REPORTING_ZONE)
    return datetime.combine(local.date().replace(day=1), time(), REPORTING_ZONE)


def _month(now: datetime, repository: FleetRepository) -> AdminMonth:
    start = _month_start(now)
    previous_start = _month_start(start - timedelta(days=1))
    next_start = _month_start(start + timedelta(days=32))
    elapsed = now - start
    previous_cutoff = min(previous_start + elapsed, start)
    spent = repository.spend_total
    month_to_date = spent(start, now + timedelta(microseconds=1))
    month_seconds = (next_start - start).total_seconds()
    elapsed_seconds = max(elapsed.total_seconds(), 1.0)
    return AdminMonth(
        month_to_date_usd=round(month_to_date, 2),
        previous_month_to_date_usd=round(spent(previous_start, previous_cutoff), 2),
        previous_month_usd=round(spent(previous_start, start), 2),
        projected_usd=round(month_to_date * month_seconds / elapsed_seconds, 2),
        days_elapsed=(now.astimezone(REPORTING_ZONE).date() - start.date()).days + 1,
        days_in_month=(next_start.date() - start.date()).days,
    )


def _movers(
    names: dict[UUID, str],
    runs: list[FleetRun],
    previous_runs: list[FleetRun],
    settled: list[FleetTask],
    costs: list[FleetCost],
    previous_costs: list[FleetCost],
) -> list[AdminMover]:
    spend: defaultdict[UUID, float] = defaultdict(float)
    previous_spend: defaultdict[UUID, float] = defaultdict(float)
    for cost in costs:
        spend[cost.org_id] += cost.amount_usd
    for cost in previous_costs:
        previous_spend[cost.org_id] += cost.amount_usd
    run_counts = Counter(run.org_id for run in runs)
    previous_run_counts = Counter(run.org_id for run in previous_runs)
    tasks = Counter(task.org_id for task in settled)
    errored = Counter(task.org_id for task in settled if task.status == TaskStatus.ERROR)
    rows = [
        AdminMover(
            name=names.get(org_id, str(org_id)),
            spend_usd=round(spend[org_id], 2),
            previous_spend_usd=round(previous_spend[org_id], 2),
            runs=run_counts[org_id],
            previous_runs=previous_run_counts[org_id],
            tasks=tasks[org_id],
            tasks_errored=errored[org_id],
        )
        for org_id in set(spend) | set(previous_spend) | set(run_counts) | set(previous_run_counts)
    ]
    rows = [row for row in rows if row.spend_usd != row.previous_spend_usd or row.runs != row.previous_runs]
    return sorted(
        rows,
        key=lambda row: (-abs(row.spend_usd - row.previous_spend_usd), -abs(row.runs - row.previous_runs), row.name),
    )[:TOP_MOVERS]


def _latest(current: datetime | None, candidate: datetime) -> datetime:
    candidate = _utc(candidate)
    return candidate if current is None or candidate > current else current


def _organizations(
    names: dict[UUID, str], runs: list[FleetRun], tasks: list[FleetTask], costs: list[FleetCost]
) -> list[AdminOrganization]:
    run_counts = Counter(run.org_id for run in runs)
    task_counts = Counter(task.org_id for task in tasks)
    errored = Counter(task.org_id for task in tasks if task.status == TaskStatus.ERROR)
    users: defaultdict[UUID, set[str]] = defaultdict(set)
    last_run: dict[UUID, datetime] = {}
    for run in runs:
        if run.started_by_email:
            users[run.org_id].add(run.started_by_email.lower())
        last_run[run.org_id] = _latest(last_run.get(run.org_id), run.started_at)
    spend: defaultdict[UUID, float] = defaultdict(float)
    for cost in costs:
        spend[cost.org_id] += cost.amount_usd
    org_ids = set(run_counts) | set(task_counts) | set(spend)
    rows = [
        AdminOrganization(
            name=names.get(org_id, str(org_id)),
            runs=run_counts[org_id],
            active_users=len(users[org_id]),
            tasks=task_counts[org_id],
            tasks_errored=errored[org_id],
            spend_usd=round(spend[org_id], 2),
            last_run_at=last_run.get(org_id),
        )
        for org_id in org_ids
    ]
    return sorted(rows, key=lambda row: (-row.spend_usd, -row.runs, row.name))[:TOP_ROWS]


def _users(names: dict[UUID, str], runs: list[FleetRun], costs: list[FleetCost]) -> list[AdminUser]:
    run_counts: Counter[tuple[str, UUID]] = Counter()
    last_run: dict[tuple[str, UUID], datetime] = {}
    for run in runs:
        if run.started_by_email:
            key = (run.started_by_email.lower(), run.org_id)
            run_counts[key] += 1
            last_run[key] = _latest(last_run.get(key), run.started_at)
    spend: defaultdict[tuple[str, UUID], float] = defaultdict(float)
    for cost in costs:
        if cost.started_by_email:
            spend[(cost.started_by_email.lower(), cost.org_id)] += cost.amount_usd
    rows = [
        AdminUser(
            email=email,
            organization=names.get(org_id, str(org_id)),
            runs=run_counts[(email, org_id)],
            spend_usd=round(spend[(email, org_id)], 2),
            last_run_at=last_run.get((email, org_id)),
        )
        for email, org_id in set(run_counts) | set(spend)
    ]
    return sorted(rows, key=lambda row: (-row.spend_usd, -row.runs, row.email))[:TOP_ROWS]


@router.get(
    "/access",
    response_model=StaffAccessResponse,
    responses={404: STAFF_ONLY},
    description="Return whether the signed-in login may open the Valkyrie staff admin page.",
)
def staff_access(login: StaffLogin) -> StaffAccessResponse:
    return StaffAccessResponse(staff=True, email=login.email if login else None, url=config.ADMIN_URL)


@router.post(
    "/access",
    response_model=StaffAccessResponse,
    responses={404: STAFF_ONLY},
    description="Return whether the signed-in login may make staff admin changes. Write checks such as the request origin apply.",
)
def change_staff_access(login: StaffLogin) -> StaffAccessResponse:
    return StaffAccessResponse(staff=True, email=login.email if login else None, url=config.ADMIN_URL)


@router.get(
    "/overview",
    response_model=AdminOverviewResponse,
    responses={404: STAFF_ONLY},
    description=(
        "Return fleet-wide users, runs, task latency, failures, and spend across every organization "
        "for the last `days` days."
    ),
)
def admin_overview(
    _login: StaffLogin,
    repository: FleetRepositoryDependency,
    days: Annotated[int, Query(ge=1, le=90, description="Number of trailing days to summarize.")] = 7,
) -> AdminOverviewResponse:
    cached = overview_cache.get(days)
    if cached is None:
        cached = overview_cache[days] = build_overview(repository, days, datetime.now(UTC))
    return cached


class AdminAllTimeTotals(BaseModel):
    generated_at: datetime
    audience: Audience
    runs_total: int
    tasks_total: int
    tasks_finished: int
    tasks_errored: int
    active_organizations: int
    active_users: int
    spend_usd: float


class AdminRunErroredTask(BaseModel):
    task_id: str
    category: str | None
    phase: str | None
    cause_code: str | None
    error_message: str | None
    duration_seconds: float | None


class AdminRunDetail(BaseModel):
    id: str
    name: str
    organization_id: str
    organization: str
    user: str | None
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
    error_message: str | None
    spend_by_type: dict[str, float]
    errored_tasks: list[AdminRunErroredTask]


totals_cache = TTLCache[Audience, AdminAllTimeTotals](maxsize=8, ttl=60)


@router.get(
    "/totals",
    response_model=AdminAllTimeTotals,
    responses={404: STAFF_ONLY},
    description="Return all-time fleet run, task, user, organization, and spend totals for an audience.",
)
def admin_totals(
    _login: StaffLogin,
    repository: FleetRepositoryDependency,
    audience: Annotated[
        Audience,
        Query(description="Limit totals to external users, internal Vals staff, or all users. Defaults to `all`."),
    ] = "all",
) -> AdminAllTimeTotals:
    cached = totals_cache.get(audience)
    if cached is None:
        totals = repository.all_time_totals(audience)
        cached = totals_cache[audience] = AdminAllTimeTotals(
            generated_at=datetime.now(UTC),
            audience=audience,
            runs_total=totals.runs_total,
            tasks_total=totals.tasks_total,
            tasks_finished=totals.tasks_finished,
            tasks_errored=totals.tasks_errored,
            active_organizations=totals.active_organizations,
            active_users=totals.active_users,
            spend_usd=round(totals.spend_usd, 2),
        )
    return cached


@router.get(
    "/runs/{run_id}",
    response_model=AdminRunDetail,
    responses={404: STAFF_ONLY},
    description="Return cross-tenant run metadata, cost breakdown, and recent errored tasks for one run ID.",
)
def admin_run_detail(
    _login: StaffLogin,
    repository: FleetRepositoryDependency,
    run_id: Annotated[UUID, Path(description="ID of the run to inspect.")],
) -> AdminRunDetail:
    detail = repository.run_detail(run_id)
    if detail is None:
        raise HTTPException(status_code=404, detail="Run not found")
    return AdminRunDetail(
        id=str(detail.run.id),
        name=detail.run.name,
        organization_id=str(detail.run.org_id),
        organization=detail.organization,
        user=detail.run.email,
        agent=detail.run.agent,
        model=detail.run.model,
        dataset=detail.run.dataset,
        status=detail.run.status,
        started_at=_utc(detail.run.started_at),
        finished_at=_utc(detail.run.finished_at) if detail.run.finished_at else None,
        tasks_finished=detail.run.tasks_finished,
        tasks_errored=detail.run.tasks_errored,
        tasks_total=detail.run.tasks_total,
        spend_usd=round(detail.run.spend_usd, 4),
        error_message=detail.error_message,
        spend_by_type={kind: round(amount, 4) for kind, amount in sorted(detail.spend_by_type.items())},
        errored_tasks=[
            AdminRunErroredTask(
                task_id=task.task_id,
                category=task.category,
                phase=task.phase,
                cause_code=task.cause_code,
                error_message=task.error_message,
                duration_seconds=round(task.duration_seconds, 1) if task.duration_seconds is not None else None,
            )
            for task in detail.errored_tasks
        ],
    )


@router.get(
    "/live",
    response_model=AdminLive,
    responses={404: STAFF_ONLY},
    description="Return the runs in progress and the tasks running and queued across every organization right now.",
)
def admin_live(_login: StaffLogin, repository: FleetRepositoryDependency) -> AdminLive:
    return _live(repository)


def _org_summary(entry: OrgDirectoryEntry) -> AdminOrgSummary:
    return AdminOrgSummary(
        org_id=entry.org_id,
        name=entry.name,
        email=entry.email,
        billing_started_at=_utc(entry.billing_started_at) if entry.billing_started_at else None,
        has_payment_method=entry.has_payment_method,
        runs_count=entry.runs_count,
        last_run_at=_utc(entry.last_run_at) if entry.last_run_at else None,
        held=entry.held,
        hold_reason=entry.hold_reason,
        held_at=_utc(entry.held_at) if entry.held_at else None,
    )


@router.get(
    "/orgs",
    response_model=AdminOrgDirectoryResponse,
    responses={404: STAFF_ONLY},
    description="List all organizations with billing contact, run counts, and hold state, including organizations with zero runs.",
)
def admin_org_directory(
    _login: StaffLogin,
    organizations: OrganizationRepositoryDependency,
    q: Annotated[str | None, Query(description="Filter organizations by name, billing email, or ID.")] = None,
    held_only: Annotated[bool, Query(description="Return only organizations currently on a run hold.")] = False,
    limit: Annotated[int, Query(ge=1, le=200, description="Maximum number of organizations to return.")] = 50,
    offset: Annotated[int, Query(ge=0, description="Number of organizations to skip for pagination.")] = 0,
) -> AdminOrgDirectoryResponse:
    entries, total = organizations.list_directory(q=q, held_only=held_only, limit=limit, offset=offset)
    return AdminOrgDirectoryResponse(total=total, orgs=[_org_summary(entry) for entry in entries])


@router.get(
    "/orgs/{org_id}",
    response_model=AdminOrgSummary,
    responses={404: STAFF_ONLY},
    description="Return one organization's billing contact, run counts, and run-hold state by ID.",
)
def admin_org_detail(
    _login: StaffLogin,
    organizations: OrganizationRepositoryDependency,
    org_id: Annotated[UUID, Path(description="ID of the organization to inspect.")],
) -> AdminOrgSummary:
    entry = organizations.directory_entry(org_id)
    if entry is None:
        raise HTTPException(status_code=404, detail="Organization not found")
    return _org_summary(entry)


def _live(repository: FleetRepository) -> AdminLive:
    live = repository.live()
    return AdminLive(
        runs_in_progress=live.runs_in_progress,
        tasks_queued=live.tasks_queued,
        tasks_running=live.tasks_running,
        oldest_queued_at=_utc(live.oldest_queued_at) if live.oldest_queued_at else None,
    )


def build_overview(repository: FleetRepository, days: int, now: datetime) -> AdminOverviewResponse:
    since = now - timedelta(days=days)
    previous_since = since - timedelta(days=days)
    granularity: Granularity = "hour" if days == 1 else "day"
    names = repository.organization_names()
    first_users = repository.first_run_by_user()
    first_organizations = repository.first_run_by_organization()
    horizon_runs = repository.runs_since(previous_since)
    horizon_tasks = repository.tasks_since(previous_since)
    horizon_costs = repository.costs_since(previous_since)

    def settled_between(start: datetime, end: datetime) -> list[FleetTask]:
        return [
            task
            for task in horizon_tasks
            if task.finished_at is not None
            and start <= _utc(task.finished_at) < end
            and task.status in (TaskStatus.FINISHED, TaskStatus.ERROR)
        ]

    until = now + timedelta(microseconds=1)
    runs = [run for run in horizon_runs if _utc(run.started_at) >= since]
    previous_runs = [run for run in horizon_runs if previous_since <= _utc(run.started_at) < since]
    tasks = [task for task in horizon_tasks if _utc(task.started_at) >= since]
    ended_runs = [run for run in horizon_runs if run.finished_at is not None and _utc(run.finished_at) >= since]
    settled = settled_between(since, until)
    previous_settled = settled_between(previous_since, since)
    costs = [cost for cost in horizon_costs if _utc(cost.incurred_at) >= since]
    previous_costs = [cost for cost in horizon_costs if previous_since <= _utc(cost.incurred_at) < since]
    spend_by_type: defaultdict[str, float] = defaultdict(float)
    for cost in costs:
        spend_by_type[cost.cost_type] += cost.amount_usd
    run_statuses = Counter(run.status for run in runs)
    task_statuses = Counter(task.status for task in settled)
    return AdminOverviewResponse(
        generated_at=now,
        days=days,
        live=_live(repository),
        totals=AdminTotals(
            users=repository.user_count(),
            active_users=len({run.started_by_email.lower() for run in runs if run.started_by_email}),
            new_users=_count_between(first_users.values(), since, until),
            organizations=len(names),
            active_organizations=len({run.org_id for run in runs}),
            new_organizations=_count_between(first_organizations.values(), since, until),
            runs_started=len(runs),
            runs_finished=run_statuses[BenchmarkStatus.FINISHED],
            runs_errored=run_statuses[BenchmarkStatus.ERROR],
            runs_stopped=run_statuses[BenchmarkStatus.STOPPED],
            tasks_started=len(tasks),
            tasks_finished=task_statuses[TaskStatus.FINISHED],
            tasks_errored=task_statuses[TaskStatus.ERROR],
            spend_usd=round(sum(spend_by_type.values()), 2),
        ),
        previous=_window(
            previous_since, since, previous_runs, previous_settled, previous_costs, first_users, first_organizations
        ),
        month=_month(now, repository),
        task_latency=latency_summary(
            _seconds(task.started_at, task.finished_at) for task in settled if task.status == TaskStatus.FINISHED
        ),
        run_latency=latency_summary(
            _seconds(run.started_at, run.finished_at) for run in ended_runs if run.status == BenchmarkStatus.FINISHED
        ),
        phases=[
            AdminPhase(
                phase=phase.phase.value,
                p50_seconds=round(phase.p50_seconds, 1),
                p90_seconds=round(phase.p90_seconds, 1),
                samples=phase.samples,
            )
            for phase in repository.phase_durations()
        ],
        failures=[
            AdminFailure(
                category=failure.category.value if failure.category else "unclassified",
                phase=failure.phase.value if failure.phase else None,
                count=failure.count,
            )
            for failure in repository.failures_since(since)[:TOP_ROWS]
        ],
        spend_by_type=sorted(
            (AdminCostType(cost_type=name, amount_usd=round(amount, 2)) for name, amount in spend_by_type.items()),
            key=lambda row: -row.amount_usd,
        ),
        granularity=granularity,
        series=_series(since, now, granularity, runs, settled, costs, first_users),
        spend_days=_spend_days(since, now, costs),
        movers=_movers(names, runs, previous_runs, settled, costs, previous_costs),
        organizations=_organizations(names, runs, settled, costs),
        users=_users(names, runs, costs),
    )
