import logging
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import batched, groupby
from time import monotonic
from uuid import UUID

import httpx
from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy import Connection, Engine, select, text
from sqlalchemy.exc import SQLAlchemyError

from projects.gateway import GatewayClient, registry_gateway
from projects.models import LIVE, Project, ProjectLimit
from projects.redshift_spend import RedshiftSpend
from projects.schemas import LimitedProject
from projects.spend_upstreams import SpendUnavailable
from projects.tracker_cost import TrackerEnvironmentMismatch, tracker

logger = logging.getLogger(__name__)
SWEEP_LOCK_KEY = 0x50524F4A53574545
MAX_CLEAR_SPEND_AGE = timedelta(minutes=15)
SPEND_ERRORS = (httpx.HTTPError, BotoCoreError, ClientError, SpendUnavailable, ValueError)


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
        self.reader: RedshiftSpend | None = None
        self.renew_reader_at = 0.0
        self.model_scope: tuple[datetime, tuple[str, ...], str, tuple[tuple[UUID, UUID, datetime], ...]] | None = None
        self.model_spend: dict[UUID, Decimal] = {}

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
            self.model_spend.clear()
            return
        environment = os.environ["VALKYRIE_STAGE"]
        data_through = None
        ignored: tuple[str, ...] = ()
        try:
            now = monotonic()
            if self.reader is None or now >= self.renew_reader_at:
                self.reader = RedshiftSpend()
                self.renew_reader_at = now + 12 * 60
            ignored = gw.ignored_cost_models()
            data_through = self.reader.watermark()
        except SPEND_ERRORS:
            logger.exception("Model spend source unavailable")
        if data_through is not None:
            scope = (data_through, ignored, environment, tuple((p.id, p.org_id, p.since) for p, _ in projects))
            if scope != self.model_scope:
                self.model_spend.clear()
                self.model_scope = scope
        for page in batched(sorted(projects, key=lambda row: row[0].org_id), 100):
            self.reconcile_page(gw, page, evaluated_at, environment, data_through, ignored)

    def reconcile_page(
        self,
        gw: GatewayClient,
        page: tuple[tuple[LimitedProject, bool], ...],
        evaluated_at: datetime,
        environment: str,
        data_through: datetime | None,
        ignored: tuple[str, ...],
    ) -> None:
        sandbox_spend: dict[UUID, Decimal] | None = None
        try:
            sandbox_spend = tracker().budget_spend([project for project, _ in page], environment)
        except (httpx.HTTPError, SpendUnavailable, TrackerEnvironmentMismatch):
            logger.exception("Tracker spend read failed for page")
        for org, projects in groupby(page, lambda row: row[0].org_id):
            batch = list(projects)
            if data_through is not None:
                missing = [project for project, _ in batch if project.id not in self.model_spend]
                if missing:
                    assert self.reader is not None
                    try:
                        self.model_spend.update(
                            self.reader.budget_spend(org, missing, environment, ignored, data_through)
                        )
                    except SPEND_ERRORS:
                        logger.exception("Redshift spend read failed for org %s", org)
            for project, live in batch:
                assert project.limit is not None
                sandbox = None if sandbox_spend is None else sandbox_spend.get(project.id, Decimal(0))
                model = None if data_through is None else self.model_spend.get(project.id)
                if (sandbox or 0) + (model or 0) >= project.limit:
                    self.sync_limit_exceeded(gw, project.id, evaluated_at, exceeded=True)
                    continue
                both_read = sandbox is not None and model is not None
                fresh = data_through is not None and datetime.now(UTC) - data_through <= MAX_CLEAR_SPEND_AGE
                can_clear = live and both_read and fresh
                if can_clear:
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
