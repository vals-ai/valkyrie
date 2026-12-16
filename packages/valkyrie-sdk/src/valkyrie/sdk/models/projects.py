"""Projects that runs are started in, and the spend fields every run in a project shares."""

from enum import Enum

from valkyrie.sdk.models._generated.projects import (
    GatewaySessionRequest,
    GatewaySessionResponse,
    NewProjectRequest,
    ProjectBudget,
    ProjectCreateRequest,
    ProjectResponse,
    ProjectsResponse,
)

__all__ = [
    "SPEND_SUBCATEGORIES",
    "GatewaySessionRequest",
    "GatewaySessionResponse",
    "NewProjectRequest",
    "ProjectBudget",
    "ProjectCreateRequest",
    "ProjectResponse",
    "ProjectsResponse",
    "SpendType",
]


class SpendType(str, Enum):
    """Why a run spends money."""

    DEVELOPMENT = "development"
    INTERNAL = "internal"
    CUSTOMER = "customer"


SPEND_SUBCATEGORIES: dict[SpendType, tuple[str, ...]] = {
    SpendType.DEVELOPMENT: (
        "new_benchmark_generation",
        "new_benchmark_launch_runs",
        "post_launch_benchmark_update",
    ),
    SpendType.CUSTOMER: ("report", "paid_run", "eval_server", "platform"),
    SpendType.INTERNAL: (
        "unpaid_leaderboard_run",
        "other_unpaid_run",
        "fellows_interns",
        "blog",
        "miscellaneous",
    ),
}
