import os
from collections.abc import Sequence
from decimal import Decimal
from functools import cache
from uuid import UUID

import httpx
from pydantic import BaseModel, RootModel

from projects.schemas import LimitedProject
from projects.spend_upstreams import read_response

TRACKER_SETTINGS = ("TRACKER_URL", "PROJECT_SERVICE_TOKEN")


class TrackerEnvironmentMismatch(Exception):
    pass


class TrackerRun(BaseModel):
    run_id: str
    cost_usd: Decimal
    by_type: dict[str, Decimal]


class TrackerRuns(BaseModel):
    runs: list[TrackerRun]


class LinkedRuns(BaseModel):
    run_ids: list[str]


class BudgetSpend(RootModel[dict[UUID, Decimal]]):
    pass


class TrackerCostClient:
    def __init__(self, url: str, token: str) -> None:
        self._client = httpx.Client(
            base_url=url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=httpx.Timeout(20, connect=2),
        )

    def run_costs(self, org_id: UUID, project_id: UUID, environment: str) -> list[TrackerRun]:
        response = self._client.get(
            f"/project-service/orgs/{org_id}/projects/{project_id}/run-costs",
            params={"environment": environment},
        )
        if response.status_code == 409:
            raise TrackerEnvironmentMismatch
        return read_response(response, TrackerRuns).runs

    def budget_spend(self, projects: Sequence[LimitedProject], environment: str) -> dict[UUID, Decimal]:
        response = self._client.get(
            "/project-service/budget-spend",
            params={
                "environment": environment,
                "p": [f"{project.id},{project.org_id},{project.since.isoformat()}" for project in projects],
            },
        )
        if response.status_code == 409:
            raise TrackerEnvironmentMismatch
        return read_response(response, BudgetSpend).root

    def linked_run_ids(self, org_id: UUID, run_ids: list[str]) -> set[str]:
        response = self._client.get(f"/project-service/orgs/{org_id}/linked-runs", params={"run_ids": run_ids})
        return {run.lower() for run in read_response(response, LinkedRuns).run_ids}


@cache
def tracker() -> TrackerCostClient:
    return TrackerCostClient(os.environ["TRACKER_URL"], os.environ["PROJECT_SERVICE_TOKEN"])
