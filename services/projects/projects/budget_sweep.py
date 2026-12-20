import logging
from collections import defaultdict
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import cache
from uuid import UUID

import httpx
from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import Connection, Engine, or_, select, text
from sqlalchemy.exc import SQLAlchemyError

from projects.gateway import GatewayClient, registry_gateway
from projects.models import LIVE, ManagedKeyLimit, Project, ProjectKey, ProjectKeyStatus, ProjectLimit
from projects.schemas import LimitedProject, project_budget_start
from projects.spend_upstreams import SpendUnavailable
from projects.usage_spend import BudgetTotal, UsageSpend

logger = logging.getLogger(__name__)
SWEEP_LOCK_KEY = 0x50524F4A53574545
MAX_CLEAR_SPEND_AGE = timedelta(minutes=15)
SPEND_ERRORS = (httpx.HTTPError, httpx.InvalidURL, BotoCoreError, ClientError, SpendUnavailable, ValueError)


@cache
def usage_spend() -> UsageSpend:
    reader = UsageSpend(client=httpx.Client(timeout=httpx.Timeout(30, connect=2)))
    reader.batch_limit = 8
    return reader


def all_projects(connection: Connection) -> list[tuple[LimitedProject, bool]]:
    project_columns = select(
        Project.id,
        Project.org_id,
        Project.created_at,
        ProjectLimit.limit_dollars,
        ProjectLimit.gateway_started_at,
        LIVE,
    )
    has_key_cap = select(ManagedKeyLimit.key_id).where(ManagedKeyLimit.project_id == Project.id).exists()
    projects = (
        project_columns.outerjoin(ProjectLimit, ProjectLimit.project_id == Project.id)
        .where(or_(ProjectLimit.project_id.is_not(None), has_key_cap))
        .order_by(Project.id)
    )
    return [
        (LimitedProject(pid, org, project_budget_start(ts, gateway_started_at), limit), live)
        for pid, org, ts, limit, gateway_started_at, live in connection.execute(projects)
    ]


def period_bounds(period: str, evaluated_at: datetime) -> tuple[datetime, datetime]:
    midnight = evaluated_at.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "daily":
        return midnight, midnight + timedelta(days=1)
    if period == "weekly":
        start = midnight - timedelta(days=midnight.weekday())
        return start, start + timedelta(days=7)
    if period == "monthly":
        start = midnight.replace(day=1)
        if start.month == 12:
            return start, start.replace(year=start.year + 1, month=1)
        return start, start.replace(month=start.month + 1)
    raise ValueError(f"Invalid key cap period: {period}")


def acquire_sweep_connection(database: Engine) -> Connection | None:
    connection = database.connect()
    try:
        _ = connection.execution_options(isolation_level="AUTOCOMMIT")
        connection.detach()
        if connection.scalar(text("SELECT pg_try_advisory_lock(:key)"), {"key": SWEEP_LOCK_KEY}):
            return connection
    except BaseException:
        connection.close()
        raise
    connection.close()
    return None


class BudgetSweep:
    def __init__(self) -> None:
        self.connection: Connection | None = None
        self.cleared: dict[tuple[bool, UUID], int | None] = {}

    def close(self) -> None:
        connection, self.connection = self.connection, None
        self.cleared.clear()
        if connection is not None:
            connection.close()

    def sweep_limit_exceeded(self, database: Engine) -> None:
        gw = registry_gateway()
        if self.connection is None:
            self.connection = acquire_sweep_connection(database)
        if self.connection is None:
            return
        try:
            evaluated_at = datetime.now(UTC)
            projects = all_projects(self.connection)
            terminally_revoked = (
                select(ProjectKey.id)
                .where(
                    ProjectKey.id == ManagedKeyLimit.key_id,
                    ProjectKey.status == ProjectKeyStatus.REVOKED,
                    ProjectKey.gateway_sync_pending.is_(False),
                )
                .exists()
            )
            key_caps = self.connection.execute(
                select(
                    ManagedKeyLimit.project_id,
                    ManagedKeyLimit.key_id,
                    ManagedKeyLimit.limit_dollars,
                    ManagedKeyLimit.period,
                    ManagedKeyLimit.revision,
                )
                .where(~terminally_revoked)
                .order_by(ManagedKeyLimit.key_id)
            ).all()
        except SQLAlchemyError:
            self.close()
            raise
        capped_keys: dict[UUID, list[tuple[UUID, Decimal, str, int]]] = defaultdict(list)
        disabled_keys: dict[UUID, list[tuple[UUID, int]]] = defaultdict(list)
        for project_id, key_id, limit, period, revision in key_caps:
            if limit is None:
                disabled_keys[project_id].append((key_id, revision))
            else:
                capped_keys[project_id].append((key_id, limit, period, revision))
        limited_projects = [project for project, _ in projects if project.limit is not None]
        key_periods = {
            key_id: period_bounds(period, evaluated_at)
            for project, _ in projects
            for key_id, limit, period, _ in capped_keys.get(project.id, ())
            if limit != 0
        }

        def spend_totals() -> Iterator[BudgetTotal | None]:
            try:
                yield from usage_spend().iter_budget_totals(
                    limited_projects,
                    {key_id: start for key_id, (start, _) in key_periods.items()},
                    evaluated_at,
                )
            except SPEND_ERRORS:
                logger.exception("Spend source unavailable")

        totals = spend_totals()
        completed = True
        deferred_clears: dict[UUID, datetime] = {}
        for project, live in projects:
            project_id = project.id
            if project.limit is None:
                continue
            project_total = next(totals, None)
            if project_total is None:
                completed = False
                continue
            if project_total.total >= project.limit:
                completed &= self.sync_limit_exceeded(gw, project_id, evaluated_at, exceeded=True)
            elif live:
                if project_id in capped_keys:
                    deferred_clears[project_id] = project_total.data_through
                elif datetime.now(UTC) - project_total.data_through <= MAX_CLEAR_SPEND_AGE:
                    completed &= self.sync_limit_exceeded(gw, project_id, evaluated_at, exceeded=False)
                else:
                    completed = False
        for project, live in projects:
            project_id = project.id
            for key_id, limit, _, revision in capped_keys.get(project_id, ()):
                if limit == 0:
                    completed &= self.sync_limit_exceeded(
                        gw, key_id, evaluated_at, exceeded=True, key_revision=revision
                    )
                    continue
                key_total = next(totals, None)
                if key_total is None:
                    completed = False
                    continue
                exceeded = key_total.total >= limit
                if exceeded or (live and datetime.now(UTC) - key_total.data_through <= MAX_CLEAR_SPEND_AGE):
                    completed &= self.sync_limit_exceeded(
                        gw,
                        key_id,
                        evaluated_at,
                        exceeded=exceeded,
                        key_revision=revision,
                        expires_at=key_periods[key_id][1],
                    )
                elif live:
                    completed = False
            data_through = deferred_clears.get(project_id)
            if data_through is not None:
                if datetime.now(UTC) - data_through <= MAX_CLEAR_SPEND_AGE:
                    completed &= self.sync_limit_exceeded(gw, project_id, evaluated_at, exceeded=False)
                else:
                    completed = False
            for key_id, revision in disabled_keys.get(project_id, ()):
                completed &= self.sync_limit_exceeded(gw, key_id, evaluated_at, exceeded=False, key_revision=revision)

        if completed:
            logging.getLogger("uvicorn.error").info("projects.budget_sweep.completed")

    def sync_limit_exceeded(
        self,
        client: GatewayClient,
        target_id: UUID,
        evaluated_at: datetime,
        exceeded: bool,
        *,
        key_revision: int | None = None,
        expires_at: datetime | None = None,
    ) -> bool:
        key = key_revision is not None
        target = (key, target_id)
        if not exceeded and target in self.cleared and self.cleared[target] == key_revision:
            return True
        try:
            if exceeded:
                _ = self.cleared.pop(target, None)
                client.put_limit_exceeded(target_id, evaluated_at, key=key, expires_at=expires_at)
            else:
                client.delete_limit_exceeded(target_id, evaluated_at, key=key)
                self.cleared[target] = key_revision
        except httpx.HTTPError as error:
            if isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 409:
                logger.info("Limit exceeded write for %s superseded", target_id)
                return True
            logger.exception("Limit exceeded write for %s failed", target_id)
            return False
        return True
