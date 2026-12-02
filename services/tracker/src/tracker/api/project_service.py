import hmac
from datetime import datetime
from decimal import Decimal
from itertools import groupby
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from pydantic import AwareDatetime, BaseModel, BeforeValidator, Field, PlainSerializer, TypeAdapter, ValidationError

import tracker.config as config
from tracker.repositories.cost import CostRepository, CostRepositoryDependency


def project_service_caller(authorization: Annotated[str, Header()] = "") -> None:
    token = config.PROJECT_SERVICE_TOKEN
    if not token or not hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode()):
        raise HTTPException(status_code=401, detail="Invalid project service token")


router = APIRouter(prefix="/project-service", include_in_schema=False, dependencies=[Depends(project_service_caller)])


def project_service_environment(environment: Annotated[str, Query()]) -> str:
    if environment != config.VALKYRIE_STAGE:
        raise HTTPException(status_code=409, detail=f"This Tracker serves {config.VALKYRIE_STAGE!r}")
    return environment


class ProjectRunCost(BaseModel):
    run_id: UUID
    cost_usd: float
    by_type: dict[str, float]


class ProjectRunCostsResponse(BaseModel):
    org_id: UUID
    project_id: UUID
    environment: str
    runs: list[ProjectRunCost]


@router.get(
    "/orgs/{org_id}/projects/{project_id}/run-costs",
    description="List the org's runs whose newest project link is this project, with each run's all-time counted dollars, in total and by cost type. "
    "Returns 409 when `environment` is not the one this Tracker serves.",
)
def project_run_costs(
    org_id: UUID,
    project_id: UUID,
    environment: Annotated[str, Depends(project_service_environment)],
    repository: CostRepositoryDependency,
) -> ProjectRunCostsResponse:
    return ProjectRunCostsResponse(
        org_id=org_id,
        project_id=project_id,
        environment=environment,
        runs=[
            ProjectRunCost(
                run_id=run_id,
                cost_usd=sum(row.cost_usd for row in rows),
                by_type={row.cost_type: row.cost_usd for row in rows if row.cost_type is not None},
            )
            for run_id, rows in groupby(repository.project_run_costs(org_id, project_id), key=lambda row: row.run_id)
            for rows in [list(rows)]
        ],
    )


_BUDGET_TRIPLES = TypeAdapter(
    list[tuple[UUID, UUID, Annotated[AwareDatetime, BeforeValidator(datetime.fromisoformat)]]]
)
BudgetSpendAmount = Annotated[Decimal, PlainSerializer(lambda amount: format(amount, "f"), return_type=str)]


def _budget_starts(
    project_entries: Annotated[list[str], Query(alias="p", max_length=100)] = [],
) -> dict[UUID, tuple[UUID, datetime]]:
    try:
        triples = _BUDGET_TRIPLES.validate_python([entry.split(",") for entry in project_entries])
    except ValidationError as error:
        raise HTTPException(
            status_code=422, detail="Each p must be a project ID, org ID and timezone-aware ISO date-time"
        ) from error
    starts = {project: (org, since) for project, org, since in triples}
    if len(starts) != len(triples):
        raise HTTPException(status_code=422, detail="Each project ID must appear only once")
    return starts


@router.get(
    "/budget-spend",
    dependencies=[Depends(project_service_environment)],
    description="Return sandbox and search spend as decimal strings for up to 100 projects. "
    "Each `p` is `<project_id>,<org_id>,<since>`. Return zero for any project with no matching spend in that org.",
)
def project_budget_spend(
    starts: Annotated[dict[UUID, tuple[UUID, datetime]], Depends(_budget_starts)],
    repository: CostRepositoryDependency,
) -> dict[UUID, BudgetSpendAmount]:
    return repository.project_budget_spend(starts)


class LinkedRunsRequest(BaseModel):
    run_ids: list[str] = Field(max_length=10000)


class LinkedRunsResponse(BaseModel):
    org_id: UUID
    run_ids: list[UUID]


@router.get(
    "/orgs/{org_id}/linked-runs",
    dependencies=[Depends(project_service_caller)],
    description="Return which of up to 128 run IDs belong to the org and are linked to a project.",
)
def linked_runs(
    org_id: UUID, run_ids: Annotated[list[str], Query(max_length=128)], repository: CostRepositoryDependency
) -> LinkedRunsResponse:
    return _linked_runs(org_id, run_ids, repository)


@router.post(
    "/orgs/{org_id}/linked-runs",
    description="Return which of the given run IDs belong to the org and are linked to any project. "
    "IDs that are not UUIDs are never linked.",
)
def legacy_linked_runs(
    org_id: UUID, body: LinkedRunsRequest, repository: CostRepositoryDependency
) -> LinkedRunsResponse:
    return _linked_runs(org_id, body.run_ids, repository)


def _linked_runs(org_id: UUID, run_ids: list[str], repository: CostRepository) -> LinkedRunsResponse:
    candidates: list[UUID] = []
    for run_id in run_ids:
        try:
            candidates.append(UUID(run_id))
        except ValueError:
            continue
    return LinkedRunsResponse(org_id=org_id, run_ids=repository.linked_run_ids(org_id, candidates))
