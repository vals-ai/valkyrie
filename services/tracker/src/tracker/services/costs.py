from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import Decimal
from typing import NamedTuple
from uuid import UUID

import httpx
from pydantic import BaseModel

from tracker.clients.model_gateway import machine
from tracker.database.session import database_call
from tracker.exceptions import GatewayUnavailableError
from tracker.logging import get_logger
from tracker.repositories.cost import CostRepository
from tracker.repositories.project import ProjectRepository
from tracker.types import ProjectBudget

logger = get_logger(__name__)
MODEL_COST_TYPE = "model"
ALL_TIME = (datetime(1970, 1, 1, tzinfo=UTC), datetime(9999, 1, 1, tzinfo=UTC))


class MonthModelCost(BaseModel):
    month: str
    amount_usd: float
    grading_usd: float | None = None


class ProjectModelCosts(BaseModel):
    start: datetime
    end: datetime
    months: list[MonthModelCost]
    unattributed_usd: float
    unattributed_grading_usd: float | None = None
    through: datetime


class RunResourceCost(BaseModel):
    cost_type: str
    provider: str
    resource: str | None
    unit: str | None
    quantity: float | None
    amount_usd: float


class RunCosts(BaseModel):
    run_id: UUID
    total_usd: float
    by_type_usd: dict[str, float]
    resources: list[RunResourceCost]
    model_spend_available: bool
    model_grading_usd: float | None = None
    model_through: datetime | None


class ModelSpend(NamedTuple):
    amount: float
    grading: float | None
    through: datetime


def _grading_sum(amounts: Iterable[Decimal | None]) -> Decimal | None:
    total = Decimal(0)
    for amount in amounts:
        if amount is None:
            return None
        total += amount
    return total


def _as_float(amount: Decimal | None) -> float | None:
    return None if amount is None else float(amount)


def as_utc(moment: datetime) -> datetime:
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)


async def project_model_spend(
    repository: CostRepository, org_id: UUID, project_id: UUID, start: datetime, end: datetime
) -> ProjectModelCosts:
    placed = await database_call(lambda: repository.project_runs(org_id, project_id, start, end))
    await database_call(repository.rollback)
    sums = await machine.run_sums(list(placed), project_id)
    amounts = {row.run_id: (row.amount_usd, row.grading_usd) for row in sums.runs}
    key_amounts: list[tuple[UUID | None, Decimal, Decimal | None]] = []
    for row in sums.project_key:
        try:
            run_id = UUID(row.run_id) if row.run_id is not None else None
        except ValueError:
            run_id = None
        key_amounts.append((run_id, row.amount_usd, row.grading_usd))
    asked = sorted({run_id for run_id, _, _ in key_amounts if run_id is not None} - placed.keys())
    linked = placed.keys() | await database_call(lambda: repository.linked_run_ids(org_id, asked))
    months: dict[str, list[tuple[Decimal, Decimal | None]]] = {}
    for run_id, placed_at in placed.items():
        months.setdefault(as_utc(placed_at).strftime("%Y-%m"), []).append(amounts.get(run_id, (Decimal(0), Decimal(0))))
    unattributed = [(amount, grading) for run_id, amount, grading in key_amounts if run_id not in linked]
    return ProjectModelCosts(
        start=start,
        end=end,
        months=[
            MonthModelCost(
                month=month,
                amount_usd=float(sum((amount for amount, _ in runs), Decimal(0))),
                grading_usd=_as_float(_grading_sum(grading for _, grading in runs)),
            )
            for month, runs in sorted(months.items())
        ],
        unattributed_usd=float(sum((amount for amount, _ in unattributed), Decimal(0))),
        unattributed_grading_usd=_as_float(_grading_sum(grading for _, grading in unattributed)),
        through=sums.through,
    )


class ProjectModelSpend(BaseModel):
    project_handle: str
    amount_usd: float
    grading_usd: float
    grading_known: bool


class ProjectsModelCosts(BaseModel):
    start: datetime
    end: datetime
    projects: list[ProjectModelSpend]
    through: datetime


async def projects_model_spend(
    repository: CostRepository, org_id: UUID, start: datetime, end: datetime
) -> ProjectsModelCosts:
    placed = await database_call(lambda: repository.projects_runs(org_id, start, end))
    await database_call(repository.rollback)
    sums = await machine.run_sums(list(placed), None)
    amounts = {row.run_id: (row.amount_usd, row.grading_usd) for row in sums.runs}
    by_project: dict[str, dict[str, list[tuple[Decimal, Decimal | None]]]] = {}
    for run_id, (handle, placed_at) in placed.items():
        by_project.setdefault(handle, {}).setdefault(as_utc(placed_at).strftime("%Y-%m"), []).append(
            amounts.get(run_id, (Decimal(0), Decimal(0)))
        )
    projects: list[ProjectModelSpend] = []
    for handle, months in sorted(by_project.items()):
        gradings = [_grading_sum(grading for _, grading in runs) for runs in months.values()]
        projects.append(
            ProjectModelSpend(
                project_handle=handle,
                amount_usd=float(sum((amount for runs in months.values() for amount, _ in runs), Decimal(0))),
                grading_usd=float(sum((grading for grading in gradings if grading is not None), Decimal(0))),
                grading_known=all(grading is not None for grading in gradings),
            )
        )
    return ProjectsModelCosts(
        start=start,
        end=end,
        projects=projects,
        through=sums.through,
    )


async def run_model_spend(run_id: UUID) -> ModelSpend | None:
    try:
        sums = await machine.run_sums([run_id], None)
    except GatewayUnavailableError as error:
        cause = error.__cause__
        logger.warning(
            "Model Gateway is unavailable for run %s: %s status=%s",
            run_id,
            type(cause).__name__,
            cause.response.status_code if isinstance(cause, httpx.HTTPStatusError) else None,
        )
        return None
    rows = [row for row in sums.runs if row.run_id == run_id]
    return ModelSpend(
        float(sum((row.amount_usd for row in rows), Decimal(0))),
        _as_float(_grading_sum(row.grading_usd for row in rows)),
        sums.through,
    )


async def model_spend_by_run(run_ids: list[UUID]) -> dict[UUID, float] | None:
    if not run_ids:
        return {}
    try:
        sums = await machine.run_sums(run_ids, None)
    except GatewayUnavailableError as error:
        logger.warning("Model Gateway is unavailable for %d runs: %s", len(run_ids), type(error.__cause__).__name__)
        return None
    spend: dict[UUID, float] = {}
    for row in sums.runs:
        spend[row.run_id] = spend.get(row.run_id, 0.0) + float(row.amount_usd)
    return spend


async def run_spend(costs: CostRepository, run_id: UUID) -> RunCosts:
    rows = await database_call(lambda: costs.run_resource_costs(run_id))
    await database_call(costs.rollback)
    model = await run_model_spend(run_id)
    by_type: dict[str, float] = {}
    for row in rows:
        by_type[row.cost_type] = by_type.get(row.cost_type, 0.0) + row.amount_usd
    if model is not None:
        by_type[MODEL_COST_TYPE] = by_type.get(MODEL_COST_TYPE, 0.0) + model.amount
    return RunCosts(
        run_id=run_id,
        total_usd=sum(by_type.values()),
        by_type_usd=by_type,
        resources=[RunResourceCost(**row._asdict()) for row in rows],
        model_spend_available=model is not None,
        model_grading_usd=model.grading if model else None,
        model_through=model.through if model else None,
    )


async def project_model_total(costs: CostRepository, org_id: UUID, project_id: UUID) -> ModelSpend | None:
    try:
        model = await project_model_spend(costs, org_id, project_id, *ALL_TIME)
    except GatewayUnavailableError as error:
        cause = error.__cause__
        logger.warning(
            "Model Gateway is unavailable for project %s: %s status=%s",
            project_id,
            type(cause).__name__,
            cause.response.status_code if isinstance(cause, httpx.HTTPStatusError) else None,
        )
        return None
    gradings = [month.grading_usd for month in model.months] + [model.unattributed_grading_usd]
    return ModelSpend(
        sum(month.amount_usd for month in model.months) + model.unattributed_usd,
        None if None in gradings else sum(grading for grading in gradings if grading is not None),
        model.through,
    )


async def project_budget(
    costs: CostRepository, projects: ProjectRepository, org_id: UUID, handle: str
) -> ProjectBudget:
    project = await database_call(lambda: projects.resolve(org_id, handle))
    limit = await database_call(lambda: projects.limit(project))
    rows = await database_call(lambda: costs.project_run_costs(org_id, project.id))
    model = await project_model_total(costs, org_id, project.id)
    by_type: dict[str, float] = {}
    for row in rows:
        if row.cost_type is not None:
            by_type[row.cost_type] = by_type.get(row.cost_type, 0.0) + row.cost_usd
    if model is not None:
        by_type[MODEL_COST_TYPE] = by_type.get(MODEL_COST_TYPE, 0.0) + model.amount
    return ProjectBudget(
        limit_dollars=limit["limit_dollars"],
        limit_reason=limit["reason"],
        limit_applied=limit["applied"],
        total_usd=sum(by_type.values()),
        by_type_usd=by_type,
        model_spend_available=model is not None,
        model_grading_usd=model.grading if model else None,
        model_through=model.through if model else None,
    )
