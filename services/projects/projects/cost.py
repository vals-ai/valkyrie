import os
from datetime import datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID

import httpx
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, ValidationError
from sqlalchemy import Engine, Nullable, select
from sqlalchemy.orm import Session

from projects.database import engine
from projects.gateway import registry_gateway
from projects.models import LIVE, Project, ProjectLimit
from projects.budget_sweep import SPEND_ERRORS
from projects.schemas import LimitedProject, project_budget_start
from projects.spend_upstreams import SpendUnavailable
from projects.usage_spend import AggregateRow, read_budget_total, usage_spend
from projects.usage_spend import SETTINGS as USAGE_SETTINGS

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
    if not all(os.environ.get(name) for name in USAGE_SETTINGS):
        raise HTTPException(status_code=503, detail="Project spend sources are not configured")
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
        remaining_usd=spend.remaining(limit),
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
