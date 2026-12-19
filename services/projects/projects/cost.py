import http.client
import json
import os
import urllib.request
from datetime import datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID

import httpx
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import AwareDatetime, BaseModel, ValidationError
from sqlalchemy import Engine, Nullable, select
from sqlalchemy.orm import Session

from projects.database import engine
from projects.gateway import registry_gateway
from projects.models import LIVE, Project, ProjectLimit
from projects.budget_sweep import SPEND_ERRORS
from projects.schemas import LimitedProject, project_budget_start
from projects.spend_upstreams import SpendUnavailable
from projects.tracker_cost import TrackerEnvironmentMismatch, TrackerRun, tracker
from projects.usage_spend import READER_SETTINGS, AggregateRow, read_budget_total, usage_spend
from projects.usage_spend import SETTINGS as USAGE_SETTINGS

GATEWAY_RUN_LIMIT = 1000
TRACKER_LINKED_RUN_LIMIT = 128
UPSTREAM_TIMEOUT_SECONDS = 20
LEGACY_SETTINGS = ("TRACKER_URL", "MODEL_GATEWAY_URL", "PROJECT_SERVICE_TOKEN", "MODEL_GATEWAY_MACHINE_API_KEY")
SpendRow = tuple[str, str | None, Decimal, Decimal]

router = APIRouter()
run_budget_router = APIRouter()


class ProjectCost(BaseModel):
    org_id: UUID
    project_id: UUID
    environment: str
    tracker_usd: Decimal
    tracker_by_type_usd: dict[str, Decimal]
    model_usd: Decimal
    run_model_usd: Decimal
    key_model_usd: Decimal
    grading_model_usd: Decimal
    total_usd: Decimal
    through: datetime


class CostError(BaseModel):
    detail: str


class ProjectBudget(BaseModel):
    limit_usd: Decimal | None
    spend_usd: Decimal
    remaining_usd: Decimal | None
    data_through: datetime


class LegacyRunSum(BaseModel):
    run_id: str | None
    amount_usd: Decimal
    grading_usd: Decimal = Decimal(0)


class LegacyRunSums(BaseModel):
    runs: list[LegacyRunSum]
    project_key: list[LegacyRunSum]
    through: AwareDatetime


def _call(url: str, token: str, body: dict[str, object] | None = None) -> bytes:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, headers={"Authorization": f"Bearer {token}"})
    if data is not None:
        request.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(request, timeout=UPSTREAM_TIMEOUT_SECONDS) as response:
        return response.read()


def _model_totals(spend: list[SpendRow], linked: set[str]) -> tuple[Decimal, Decimal, Decimal]:
    run_model = key_model = grading = Decimal(0)
    for scope, run, amount, grader_amount in spend:
        if scope == "run":
            run_model += amount
        elif run not in linked:
            key_model += amount
        else:
            continue
        grading += grader_amount
    return run_model, key_model, grading


def _legacy_spend(project_id: UUID, environment: str, run_ids: list[str]) -> tuple[datetime, list[SpendRow]]:
    gateway_url = os.environ["MODEL_GATEWAY_URL"]
    gateway_token = os.environ["MODEL_GATEWAY_MACHINE_API_KEY"]
    gateway = f"{gateway_url.rstrip('/')}/admin/managed-auth/machine/usage/run-sums"
    try:
        sums = [
            _call(
                gateway,
                gateway_token,
                {
                    "run_ids": run_ids[start : start + GATEWAY_RUN_LIMIT],
                    "project_id": str(project_id) if start == 0 else None,
                    "project_environment": environment,
                },
            )
            for start in range(0, max(len(run_ids), 1), GATEWAY_RUN_LIMIT)
        ]
        batches = [LegacyRunSums.model_validate_json(part) for part in sums]
    except (OSError, http.client.HTTPException, ValueError) as error:
        raise SpendUnavailable("Legacy Gateway spend is unavailable") from error
    spend = [
        (scope, row.run_id.lower() if row.run_id is not None else None, row.amount_usd, row.grading_usd)
        for batch in batches
        for scope, rows in (("run", batch.runs), ("project", batch.project_key))
        for row in rows
    ]
    return min(batch.through for batch in batches), spend


def _tracker_totals(runs: list[TrackerRun]) -> tuple[Decimal, dict[str, Decimal]]:
    total = sum((run.cost_usd for run in runs), Decimal(0))
    by_type: dict[str, Decimal] = {}
    for run in runs:
        for cost_type, amount in run.by_type.items():
            by_type[cost_type] = by_type.get(cost_type, Decimal(0)) + amount
    return total, by_type


def _read_legacy_project_cost(org_id: UUID, project_id: UUID, environment: str) -> ProjectCost:
    tracker_client = tracker()
    runs = tracker_client.run_costs(org_id, project_id, environment)
    run_ids = list(dict.fromkeys(run.run_id.lower() for run in runs))
    through, spend = _legacy_spend(project_id, environment, run_ids)
    linked = set(run_ids)
    candidates = {run for scope, run, _, _ in spend if scope == "project" and run is not None}
    remaining = sorted(candidates - linked)
    for start in range(0, len(remaining), TRACKER_LINKED_RUN_LIMIT):
        linked.update(tracker_client.linked_run_ids(org_id, remaining[start : start + TRACKER_LINKED_RUN_LIMIT]))
    tracker_total, by_type = _tracker_totals(runs)
    run_model, key_model, grading = _model_totals(spend, linked)
    model = run_model + key_model
    return ProjectCost(
        org_id=org_id,
        project_id=project_id,
        environment=environment,
        tracker_usd=tracker_total,
        tracker_by_type_usd=by_type,
        model_usd=model,
        run_model_usd=run_model,
        key_model_usd=key_model,
        grading_model_usd=grading,
        total_usd=tracker_total + model,
        through=through,
    )


def _cost_from_usage(
    org_id: UUID, project_id: UUID, environment: str, through: datetime, rows: list[AggregateRow]
) -> ProjectCost:
    tracker_total = run_model = key_model = grading = Decimal(0)
    by_type: dict[str, Decimal] = {}
    for row in rows:
        if row.cost is None:
            continue
        if row.source == "tracker":
            tracker_total += row.cost
            if row.cost_category:
                by_type[row.cost_category] = by_type.get(row.cost_category, Decimal(0)) + row.cost
        elif row.source == "gateway":
            if row.attribution == "run":
                run_model += row.cost
            elif row.attribution == "key":
                key_model += row.cost
            else:
                continue
            if row.cost_category == "evaluation":
                grading += row.cost
    model = run_model + key_model
    return ProjectCost(
        org_id=org_id,
        project_id=project_id,
        environment=environment,
        tracker_usd=tracker_total,
        tracker_by_type_usd=by_type,
        model_usd=model,
        run_model_usd=run_model,
        key_model_usd=key_model,
        grading_model_usd=grading,
        total_usd=tracker_total + model,
        through=through,
    )


def _read_project_cost(org_id: UUID, project_id: UUID, environment: str, created_at: datetime) -> ProjectCost:
    stage = os.environ.get("VALKYRIE_STAGE")
    legacy = stage in ("bench", "prod") and not any(os.environ.get(name) for name in READER_SETTINGS)
    required = LEGACY_SETTINGS if legacy else USAGE_SETTINGS
    if not all(os.environ.get(name) for name in required):
        raise HTTPException(status_code=503, detail="Project spend sources are not configured")
    if legacy:
        return _read_legacy_project_cost(org_id, project_id, environment)
    if stage and environment != stage:
        raise HTTPException(status_code=409, detail="Tracker serves another environment")
    through, rows = usage_spend().project_cost(org_id, project_id, created_at)
    return _cost_from_usage(org_id, project_id, environment, through, rows)


@router.get(
    "/orgs/{org_id}/projects/{project_id}/cost",
    description="Return a project's all-time Tracker run costs and model costs through the export watermark.",
    responses={
        409: {"model": CostError, "description": "Tracker serves another environment."},
        503: {"model": CostError, "description": "A spend source is unavailable."},
    },
)
def project_cost(
    org_id: UUID, project_id: UUID, environment: str, bound: Annotated[Engine, Depends(engine)]
) -> ProjectCost:
    with Session(bound) as session:
        created_at = session.scalar(
            select(Project.created_at).where(Project.id == project_id, Project.org_id == org_id, LIVE)
        )
        if created_at is None:
            raise HTTPException(status_code=404, detail="Project not found")
    try:
        return _read_project_cost(org_id, project_id, environment, created_at)
    except TrackerEnvironmentMismatch as error:
        raise HTTPException(status_code=409, detail="Tracker serves another environment") from error
    except (BotoCoreError, ClientError, httpx.HTTPError, httpx.InvalidURL, SpendUnavailable) as error:
        raise HTTPException(status_code=503, detail="A project spend source failed") from error


@router.get(
    "/orgs/{org_id}/projects/{project_id}/budget",
    description="Return a project's saved limit, Usage API spend total and the dollars remaining under the limit.",
    responses={
        404: {"model": CostError, "description": "The project is not in the org."},
        409: {"model": CostError, "description": "Tracker serves another environment."},
        503: {"model": CostError, "description": "A spend source is unavailable."},
    },
)
def project_budget(
    org_id: UUID, project_id: UUID, environment: str, bound: Annotated[Engine, Depends(engine)]
) -> ProjectBudget:
    if environment != os.environ.get("VALKYRIE_STAGE"):
        raise HTTPException(status_code=409, detail="Tracker serves another environment")
    with Session(bound) as session:
        row = session.execute(
            select(Project.created_at, Nullable(ProjectLimit.limit_dollars), ProjectLimit.gateway_started_at)
            .outerjoin(ProjectLimit, ProjectLimit.project_id == Project.id)
            .where(Project.id == project_id, Project.org_id == org_id, LIVE)
        ).one_or_none()
        if row is None:
            raise HTTPException(status_code=404, detail="Project not found")
        created_at, limit, gateway_started_at = row
    start = project_budget_start(created_at, gateway_started_at)
    try:
        spend = read_budget_total(LimitedProject(project_id, org_id, start, limit))
    except SPEND_ERRORS as error:
        raise HTTPException(status_code=503, detail="A project spend source failed") from error
    return ProjectBudget(
        limit_usd=limit,
        spend_usd=spend.total,
        remaining_usd=None if limit is None else max(Decimal(0), limit - spend.total),
        data_through=spend.data_through,
    )


@run_budget_router.get(
    "/budget",
    description="Return the budget of the project associated with the caller's Gateway run token.",
    responses={
        401: {"model": CostError, "description": "The run token is invalid."},
        404: {"model": CostError, "description": "The project is not in the org."},
        409: {"model": CostError, "description": "Tracker serves another environment."},
        503: {"model": CostError, "description": "Gateway verification or a spend source is unavailable."},
    },
)
def run_budget(
    bound: Annotated[Engine, Depends(engine)], authorization: Annotated[str, Header()] = ""
) -> ProjectBudget:
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token.startswith("mgwt_"):
        raise HTTPException(status_code=401, detail="Invalid run token")
    stage = os.environ.get("VALKYRIE_STAGE")
    if not stage or not all(os.environ.get(name) for name in ("MODEL_GATEWAY_URL", "MODEL_GATEWAY_PROJECT_AUTH_KEY")):
        raise HTTPException(status_code=503, detail="Gateway verification is not configured")
    try:
        project = registry_gateway().introspect_run_token(token)
    except (httpx.HTTPError, httpx.InvalidURL, ValidationError) as exc:
        raise HTTPException(status_code=503, detail="Gateway verification is unavailable") from exc
    if project is None:
        raise HTTPException(status_code=401, detail="Invalid run token")

    return project_budget(project.org_id, project.project_id, stage, bound)
