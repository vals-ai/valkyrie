import logging
import os
import re
import time
from collections.abc import Iterator
from contextlib import suppress
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError

from projects.redshift_client import RedshiftClient
from projects.schemas import LimitedProject
from projects.spend_upstreams import SpendUnavailable

logger = logging.getLogger(__name__)

GRADER_AGENT_NAME = "grader"
RUN_BATCH_SIZE = 1000
STATEMENT_SECONDS = 15
_UNBRACED_RUN_ID = "BTRIM(r.run_id, '{}')"
_RUN_ID_HEX = (
    "LOWER(REPLACE(BTRIM(CASE"
    f" WHEN LOWER(SUBSTRING({_UNBRACED_RUN_ID}, 1, 9)) = 'urn:uuid:' THEN SUBSTRING({_UNBRACED_RUN_ID}, 10)"
    f" ELSE {_UNBRACED_RUN_ID} END, '{{}}'), '-', ''))"
)
_PROJECT_KEY_SCOPE = (
    "LOWER(r.project_id) = :project_id AND LOWER(r.project_org_id) = :project_org_id"
    " AND r.project_environment = :project_environment"
)
_RUN_ORG_OR_LEGACY = "COALESCE(LOWER(r.project_org_id), :project_org_id) = :project_org_id"
READER_SETTINGS = (
    "GATEWAY_USAGE_REDSHIFT_ROLE_ARN",
    "GATEWAY_USAGE_REDSHIFT_READER_SECRET_ARN",
)
SETTINGS = (
    *READER_SETTINGS,
    "GATEWAY_USAGE_REDSHIFT_WORKGROUP_NAME",
    "GATEWAY_USAGE_REDSHIFT_DATABASE_NAME",
    "GATEWAY_USAGE_REDSHIFT_SCHEMA_NAME",
    "GATEWAY_STAGE",
)
SpendRow = tuple[str, str | None, Decimal, Decimal]


def _canonical_run_id(normalized: str | None) -> str | None:
    if normalized is not None and re.fullmatch(r"[0-9a-f]{32}", normalized):
        return str(UUID(hex=normalized))
    return None


def _spend_row(fields: list[dict[str, Any]]) -> SpendRow:
    scope, run_id, amount, grading = fields
    dollars, grading_dollars = Decimal(amount["stringValue"]), Decimal(grading["stringValue"])
    return scope["stringValue"], _canonical_run_id(run_id.get("stringValue")), dollars, grading_dollars


def _cost_expression(ignored_parameters: dict[str, str]) -> str:
    if not ignored_parameters:
        return "r.cost_usd"
    placeholders = ", ".join(f":{name}" for name in ignored_parameters)
    return (
        f"CASE WHEN COALESCE(r.served_model_key, r.requested_model_key) IN ({placeholders}) THEN 0 ELSE r.cost_usd END"
    )


def _sums_query(schema: str, cost: str, project_scope: str, run_parameters: dict[str, str]) -> str:
    run_scope = "FALSE"
    if run_parameters:
        placeholders = ", ".join(f":{name}" for name in run_parameters)
        run_scope = f"{_RUN_ID_HEX} IN ({placeholders}) AND {_RUN_ORG_OR_LEGACY}"
    return (
        f"SELECT CASE WHEN {run_scope} THEN 'run' ELSE 'project' END,"
        f" {_RUN_ID_HEX}, CAST(SUM({cost}) AS VARCHAR(128)),"
        f" CAST(SUM(CASE WHEN r.agent_name = :grader THEN {cost} ELSE 0 END) AS VARCHAR(128))"
        f" FROM {schema}.usage_events r"
        " WHERE r.cost_usd IS NOT NULL AND r.completed_at < CAST(:through AS TIMESTAMPTZ)"
        f" AND (({project_scope}) OR ({run_scope})) GROUP BY 1, 2"
    )


def _statement_failure_reason(error: str | None) -> str:
    message = (error or "").lower().removeprefix("error:").lstrip()
    if message.startswith("permission denied"):
        return "permission denied"
    if message.startswith(("relation ", "schema ")) and " does not exist" in message:
        return "missing relation or schema"
    if message.startswith("syntax error"):
        return "syntax error"
    return "unclassified error"


class RedshiftSpend:
    def __init__(self) -> None:
        role, secret, workgroup, database, self.schema, self.stage = (os.environ[name] for name in SETTINGS)
        if not re.fullmatch(r"[a-z_][a-z_0-9]*", self.schema):
            raise SpendUnavailable("Invalid usage schema")
        arn_parts = secret.split(":", 5)
        if len(arn_parts) != 6 or not arn_parts[3]:
            logger.warning("GATEWAY_USAGE_REDSHIFT_READER_SECRET_ARN must be an ARN with a region")
            raise SpendUnavailable("Invalid reader secret ARN")
        self._client = RedshiftClient(role, arn_parts[3], secret, workgroup, database)

    def _wait_for_statement(self, statement: str, deadline: float) -> None:
        while time.monotonic() < deadline:
            status, error = self._client.status(statement)
            if status == "FINISHED":
                return
            if status in ("FAILED", "ABORTED"):
                if status == "FAILED":
                    logger.warning("Redshift spend query %s failed (%s)", statement, _statement_failure_reason(error))
                raise SpendUnavailable("Redshift spend query failed")
            time.sleep(0.25)
        with suppress(BotoCoreError, ClientError):
            self._client.cancel(statement)
        raise SpendUnavailable("Redshift spend query timed out")

    def _read(self, sql: str, parameters: dict[str, str]) -> Iterator[list[dict[str, Any]]]:
        deadline = time.monotonic() + STATEMENT_SECONDS
        statement = self._client.execute(sql, parameters)
        self._wait_for_statement(statement, deadline)
        rows, token = self._client.result(statement)
        yield from rows
        while token:
            if time.monotonic() >= deadline:
                raise SpendUnavailable("Redshift spend result timed out")
            rows, token = self._client.result(statement, token)
            yield from rows

    def watermark(self) -> datetime:
        rows = list(
            self._read(
                f"select cast(data_through as varchar(64)) from {self.schema}.usage_export_watermark where stage = :stage",
                {"stage": self.stage},
            )
        )
        if not rows:
            raise SpendUnavailable("Usage export watermark is unavailable")
        try:
            through = datetime.fromisoformat(rows[0][0]["stringValue"])
        except (IndexError, KeyError, ValueError, TypeError) as error:
            raise SpendUnavailable("Invalid usage export watermark") from error
        if through.tzinfo is None:
            raise SpendUnavailable("Usage export watermark has no time zone")
        return through.astimezone(UTC)

    def budget_spend(
        self,
        org_id: UUID,
        projects: list[LimitedProject],
        environment: str,
        ignored: tuple[str, ...],
        through: datetime,
    ) -> dict[UUID, Decimal]:
        parameters = {"org_id": str(org_id), "environment": environment, "through": through.isoformat()}
        starts: list[str] = []
        for index, project in enumerate(projects):
            parameters[f"project_{index}"] = str(project.id)
            parameters[f"since_{index}"] = project.since.isoformat()
            starts.append(
                f"SELECT CAST(:project_{index} AS VARCHAR(128)) AS project_id,"
                f" CAST(:since_{index} AS TIMESTAMPTZ) AS since"
            )
        ignored_parameters = {f"ignored_{index}": model for index, model in enumerate(ignored)}
        parameters.update(ignored_parameters)
        cost = _cost_expression(ignored_parameters)
        sql = (
            f"WITH starts AS ({' UNION ALL '.join(starts)})"
            f" SELECT starts.project_id, CAST(SUM({cost}) AS VARCHAR(128))"
            f" FROM {self.schema}.usage_events r JOIN starts ON LOWER(r.project_id) = starts.project_id"
            " WHERE LOWER(r.project_org_id) = :org_id AND r.project_environment = :environment"
            " AND r.completed_at >= starts.since AND r.completed_at < CAST(:through AS TIMESTAMPTZ)"
            " AND r.cost_usd IS NOT NULL GROUP BY starts.project_id"
        )
        spend = dict.fromkeys((project.id for project in projects), Decimal(0))
        for project_id, amount in self._read(sql, parameters):
            try:
                dollars = Decimal(amount["stringValue"])
            except (KeyError, TypeError, InvalidOperation) as error:
                raise SpendUnavailable("Invalid Redshift spend amount") from error
            if not dollars.is_finite():
                raise SpendUnavailable("Invalid Redshift spend amount")
            spend[UUID(project_id["stringValue"])] = dollars
        return spend

    def sums(
        self,
        org_id: UUID,
        project_id: UUID,
        environment: str,
        run_ids: list[str],
        ignored: tuple[str, ...],
        through: datetime,
    ) -> Iterator[SpendRow]:
        parameters = {"through": through.isoformat(), "grader": GRADER_AGENT_NAME, "project_org_id": str(org_id)}
        ignored_parameters = {f"ignored_{index}": model for index, model in enumerate(ignored)}
        parameters.update(ignored_parameters)
        cost = _cost_expression(ignored_parameters)
        for start in range(0, max(len(run_ids), 1), RUN_BATCH_SIZE):
            batch_parameters = parameters.copy()
            project_scope = "FALSE"
            if start == 0:
                batch_parameters.update(project_id=str(project_id), project_environment=environment)
                project_scope = _PROJECT_KEY_SCOPE
            batch = run_ids[start : start + RUN_BATCH_SIZE]
            run_parameters = {f"run_{index}": run.replace("-", "") for index, run in enumerate(batch)}
            batch_parameters.update(run_parameters)
            sql = _sums_query(self.schema, cost, project_scope, run_parameters)
            for fields in self._read(sql, batch_parameters):
                yield _spend_row(fields)
