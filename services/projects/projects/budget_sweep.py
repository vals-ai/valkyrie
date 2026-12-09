import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

import httpx
from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import Connection, Engine, select, text
from sqlalchemy.exc import SQLAlchemyError

from projects.gateway import GatewayClient, registry_gateway
from projects.models import LIVE, Project, ProjectLimit
from projects.schemas import LimitedProject
from projects.spend_upstreams import SpendUnavailable
from projects.usage_spend import usage_spend

logger = logging.getLogger(__name__)
SWEEP_LOCK_KEY = 0x50524F4A53574545
MAX_CLEAR_SPEND_AGE = timedelta(minutes=15)
SPEND_ERRORS = (httpx.HTTPError, httpx.InvalidURL, BotoCoreError, ClientError, SpendUnavailable, ValueError)


def all_projects(connection: Connection) -> list[tuple[LimitedProject, bool]]:
    project_columns = select(Project.id, Project.org_id, Project.created_at, ProjectLimit.limit_dollars, LIVE)
    projects = project_columns.join(ProjectLimit, ProjectLimit.project_id == Project.id).order_by(Project.id)
    return [
        (LimitedProject(pid, org, ts.replace(tzinfo=ts.tzinfo or UTC), limit), live)
        for pid, org, ts, limit, live in connection.execute(projects)
    ]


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
        self.cleared: set[UUID] = set()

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
        except SQLAlchemyError:
            self.close()
            raise
        if not projects:
            return
        try:
            data_through, spend = usage_spend().budget_spend([project for project, _ in projects], evaluated_at)
        except SPEND_ERRORS:
            logger.exception("Spend source unavailable")
            return
        fresh = datetime.now(UTC) - data_through <= MAX_CLEAR_SPEND_AGE
        for project, live in projects:
            assert project.limit is not None
            if spend.get(project.id, Decimal(0)) >= project.limit:
                self.sync_limit_exceeded(gw, project.id, evaluated_at, exceeded=True)
            elif live and fresh:
                self.sync_limit_exceeded(gw, project.id, evaluated_at, exceeded=False)

    def sync_limit_exceeded(
        self, client: GatewayClient, project_id: UUID, evaluated_at: datetime, exceeded: bool
    ) -> None:
        if not exceeded and project_id in self.cleared:
            return
        try:
            if exceeded:
                self.cleared.discard(project_id)
                client.put_limit_exceeded(project_id, evaluated_at)
            else:
                client.delete_limit_exceeded(project_id, evaluated_at)
                self.cleared.add(project_id)
        except httpx.HTTPError as error:
            if isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 409:
                logger.info("Limit exceeded write for project %s superseded", project_id)
                return
            logger.exception("Limit exceeded write for project %s failed", project_id)
