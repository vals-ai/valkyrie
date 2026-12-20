import json
import logging
import os
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import cache
from itertools import batched
from typing import Any
from uuid import UUID

import boto3
import httpx
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, computed_field

from projects.schemas import LimitedProject
from projects.spend_upstreams import SpendUnavailable, read_response

logger = logging.getLogger(__name__)

READER_SETTINGS = ("USAGE_API_URL",)
SETTINGS = (*READER_SETTINGS, "GATEWAY_STAGE")
TIMEOUT_SECONDS = 15
BATCH_LIMIT = 20
_LAMBDA_URL_REGION = re.compile(r"\.lambda-url\.([a-z0-9-]+)\.on\.aws(?:/|$)")


class AggregateRow(BaseModel):
    project: str | None = None
    source: str | None = None
    attribution: str | None = None
    cost_category: str | None = Field(default=None, alias="costCategory")
    cost: Decimal | None = None


class AggregateResponse(BaseModel):
    rows: list[AggregateRow]
    as_of: AwareDatetime | None = Field(default=None, alias="asOf")
    truncated: bool = False


class BatchAggregateItem(BaseModel):
    status: int
    body: dict[str, Any]


class BatchAggregateResponse(BaseModel):
    results: list[BatchAggregateItem]


class BudgetSpendRow(BaseModel):
    model_config = ConfigDict(validate_by_name=True)

    bucket: datetime
    managed_key: str | None = Field(validation_alias="managedKey")
    member: str | None = None
    model: str | None = None
    benchmark: str | None = None
    cost: Decimal | None = None


class ProjectBudgetSpend(BaseModel):
    data_through: AwareDatetime
    rows: list[BudgetSpendRow]

    @computed_field
    @property
    def total(self) -> Decimal:
        return sum((row.cost for row in self.rows if row.cost is not None), Decimal(0))


@dataclass(frozen=True)
class BudgetTotal:
    total: Decimal
    data_through: datetime


def _as_utc(value: datetime) -> datetime:
    return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)


def _day_floor(value: datetime) -> datetime:
    return _as_utc(value).replace(hour=0, minute=0, second=0, microsecond=0)


def _usage_range(start: datetime, last_day: datetime) -> dict[str, str]:
    return {"start": start.isoformat(), "end": (last_day + timedelta(days=1)).isoformat()}


def _region(url: str) -> str:
    match = _LAMBDA_URL_REGION.search(url)
    if match is not None:
        return match.group(1)
    return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"


class UsageSpend:
    batch_limit = BATCH_LIMIT

    def __init__(
        self,
        url: str | None = None,
        stage: str | None = None,
        client: httpx.Client | None = None,
        session: boto3.Session | None = None,
    ) -> None:
        self.url = (url if url is not None else os.environ["USAGE_API_URL"]).rstrip("/")
        self.stage = stage if stage is not None else os.environ["GATEWAY_STAGE"]
        self.region = _region(self.url)
        self._session = session or boto3.Session()
        self._client = client or httpx.Client(timeout=httpx.Timeout(TIMEOUT_SECONDS, connect=2))

    def _sign(self, url: str, body: bytes) -> dict[str, str]:
        credentials = self._session.get_credentials()
        if credentials is None:
            raise SpendUnavailable("AWS credentials for Usage API are unavailable")
        request = AWSRequest(
            method="POST",
            url=url,
            data=body,
            headers={"Content-Type": "application/json", "Accept-Encoding": "gzip"},
        )
        SigV4Auth(credentials.get_frozen_credentials(), "lambda", self.region).add_auth(request)
        return dict(request.headers.items())

    def _post(self, path: str, payload: dict[str, object]) -> httpx.Response:
        body = json.dumps(payload).encode()
        url = f"{self.url}{path}"
        return self._client.post(url, content=body, headers=self._sign(url, body))

    def _batch(self, requests: Sequence[dict[str, object]]) -> Iterator[BatchAggregateItem]:
        for chunk in batched(requests, self.batch_limit):
            batch = read_response(self._post("/aggregate/batch", {"requests": list(chunk)}), BatchAggregateResponse)
            if len(batch.results) != len(chunk):
                raise SpendUnavailable("Usage API batch response count mismatch")
            yield from batch.results

    def project_cost(
        self, org_id: UUID, project_id: UUID, since: datetime, now: datetime | None = None
    ) -> tuple[datetime, list[AggregateRow]]:
        last_day = _day_floor(now or datetime.now(UTC))
        response = read_response(
            self._post(
                "/aggregate",
                {
                    "environment": self.stage,
                    "range": _usage_range(min(_day_floor(since), last_day), last_day),
                    "filters": {"org": str(org_id), "project": str(project_id)},
                    "groupBy": ["source", "attribution", "costCategory"],
                    "measures": ["cost"],
                },
            ),
            AggregateResponse,
        )
        if response.as_of is None:
            raise SpendUnavailable("Usage API export watermark is unavailable")
        if response.truncated:
            raise SpendUnavailable("Usage API response was truncated")
        return response.as_of, response.rows

    def iter_budget_totals(
        self, projects: Sequence[LimitedProject], key_starts: Mapping[UUID, datetime], now: datetime
    ) -> Iterator[BudgetTotal | None]:
        scopes = [
            ("project", project.id, project.since, {"org": str(project.org_id), "project": str(project.id)})
            for project in projects
        ] + [("key", key_id, start, {"managedKey": str(key_id)}) for key_id, start in key_starts.items()]
        last_day = _day_floor(now)
        results = self._batch(
            [
                {
                    "environment": self.stage,
                    "range": _usage_range(start, last_day),
                    "filters": filters,
                    "measures": ["cost"],
                }
                for _, _, start, filters in scopes
            ]
        )
        for (kind, target_id, _, _), item in zip(scopes, results, strict=True):
            if item.status != 200:
                logger.warning("Skipping Usage API spend response for %s %s: HTTP %s", kind, target_id, item.status)
                yield None
                continue
            if item.body.get("truncated") is not False:
                logger.warning("Skipping incomplete Usage API spend response for %s %s", kind, target_id)
                yield None
                continue
            try:
                response = AggregateResponse.model_validate(item.body)
            except ValidationError as exc:
                raise SpendUnavailable("Invalid Usage API budget total response") from exc
            if response.as_of is None:
                logger.warning(
                    "Skipping Usage API spend response without an export watermark for %s %s", kind, target_id
                )
                yield None
                continue
            total = sum((row.cost for row in response.rows if row.cost is not None), Decimal(0))
            yield BudgetTotal(total, response.as_of)

    def grouped_budget_spend(
        self, projects: Sequence[LimitedProject], now: datetime | None = None
    ) -> dict[UUID, ProjectBudgetSpend]:
        last_day = _day_floor(now or datetime.now(UTC))
        results = self._batch(
            [
                {
                    "environment": self.stage,
                    "range": _usage_range(project.since, last_day),
                    "filters": {"org": str(project.org_id), "project": str(project.id)},
                    "bucket": "day",
                    "groupBy": ["managedKey", "member", "model", "benchmark"],
                    "measures": ["cost"],
                }
                for project in projects
            ]
        )
        spend: dict[UUID, ProjectBudgetSpend] = {}
        for project, item in zip(projects, results, strict=True):
            if item.status != 200:
                raise SpendUnavailable(f"Usage API batch item returned HTTP {item.status}")
            if item.body.get("truncated") is not False:
                raise SpendUnavailable("Usage API response was truncated")
            try:
                spend[project.id] = ProjectBudgetSpend.model_validate(
                    {"data_through": item.body.get("asOf"), "rows": item.body.get("rows")}
                )
            except ValidationError as exc:
                raise SpendUnavailable("Invalid Usage API grouped budget response") from exc
        return spend


@cache
def usage_spend() -> UsageSpend:
    return UsageSpend()


def _configured_budget_reader() -> UsageSpend:
    if not all(os.environ.get(setting) for setting in SETTINGS):
        raise SpendUnavailable("Project budget spend is not configured")
    return usage_spend()


def read_budget_spend(scope: LimitedProject) -> ProjectBudgetSpend:
    return _configured_budget_reader().grouped_budget_spend([scope])[scope.id]


def read_budget_totals(projects: Sequence[LimitedProject]) -> dict[UUID, BudgetTotal]:
    results = _configured_budget_reader().iter_budget_totals(projects, {}, datetime.now(UTC))
    return {project.id: total for project, total in zip(projects, results, strict=True) if total is not None}


def read_budget_total(scope: LimitedProject) -> BudgetTotal:
    total = read_budget_totals([scope]).get(scope.id)
    if total is None:
        raise SpendUnavailable("Usage API budget total is unavailable")
    return total
