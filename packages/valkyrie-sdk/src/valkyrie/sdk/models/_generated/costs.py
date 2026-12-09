from __future__ import annotations
from valkyrie.sdk.models._base import ResponseModel, UTCDateTime
from uuid import UUID


class ProjectCostRow(ResponseModel):
    """Spend in one month for one cost type, vendor and project, with the number of runs that incurred it."""

    month: str
    cost_type: str | None = None
    vendor: str
    spend_type: str | None
    subcategory: str | None
    project_handle: str | None
    project_name: str | None
    customer: str | None
    amount_usd: float
    run_count: int


class ProjectRun(ResponseModel):
    """One run that incurred spend in the window, with the project it ran in."""

    project_handle: str | None
    run_id: UUID
    started_at: UTCDateTime


class CostsByProjectResponse(ResponseModel):
    """Spend grouped by month, cost type, vendor and project over a time window, with the runs behind it."""

    start: UTCDateTime
    end: UTCDateTime
    rows: list[ProjectCostRow]
    runs: list[ProjectRun]


class MonthModelCost(ResponseModel):
    """A project's model spend in one UTC month."""

    month: str
    amount_usd: float
    grading_usd: float | None = None


class ProjectModelCosts(ResponseModel):
    """A project's model spend per UTC month, with its key's spend on no project's run."""

    start: UTCDateTime
    end: UTCDateTime
    months: list[MonthModelCost]
    unattributed_usd: float
    unattributed_grading_usd: float | None = None
    through: UTCDateTime


class RunResourceCost(ResponseModel):
    """A run's spend of one cost type with one provider, resource and unit, with the summed quantity."""

    cost_type: str
    provider: str
    resource: str | None
    unit: str | None
    quantity: float | None
    amount_usd: float


class RunCosts(ResponseModel):
    """A run's spend in total, per cost type and per resource."""

    run_id: UUID
    total_usd: float
    by_type_usd: dict[str, float]
    resources: list[RunResourceCost]
    model_spend_available: bool
    model_grading_usd: float | None = None
    model_through: UTCDateTime | None
