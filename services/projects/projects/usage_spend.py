import json
import os
import re
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import cache
from itertools import batched, groupby
from typing import Any
from uuid import UUID

import boto3
import httpx
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from pydantic import AwareDatetime, BaseModel, Field, ValidationError

from projects.schemas import LimitedProject
from projects.spend_upstreams import SpendUnavailable, read_response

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


def _as_utc(value: datetime) -> datetime:
    return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)


def _day_floor(value: datetime) -> datetime:
    return _as_utc(value).replace(hour=0, minute=0, second=0, microsecond=0)


def _day_range(since: datetime, now: datetime) -> dict[str, str]:
    end = _day_floor(now) + timedelta(days=1)
    start = _day_floor(since)
    if start >= end:
        start = end - timedelta(days=1)
    return {"start": start.isoformat(), "end": end.isoformat()}


def _region(url: str) -> str:
    match = _LAMBDA_URL_REGION.search(url)
    if match is not None:
        return match.group(1)
    return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"


class UsageSpend:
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

    def _batch(self, requests: Sequence[dict[str, object]]) -> list[AggregateResponse]:
        results: list[AggregateResponse] = []
        for chunk in batched(requests, BATCH_LIMIT):
            batch = read_response(self._post("/aggregate/batch", {"requests": list(chunk)}), BatchAggregateResponse)
            if len(batch.results) != len(chunk):
                raise SpendUnavailable("Usage API batch response count mismatch")
            for item in batch.results:
                if item.status != 200:
                    raise SpendUnavailable(f"Usage API batch item returned HTTP {item.status}")
                try:
                    results.append(AggregateResponse.model_validate(item.body))
                except ValidationError as exc:
                    raise SpendUnavailable("Invalid Usage API batch response body") from exc
        return results

    def project_cost(
        self, org_id: UUID, project_id: UUID, since: datetime, now: datetime | None = None
    ) -> tuple[datetime, list[AggregateRow]]:
        response = read_response(
            self._post(
                "/aggregate",
                {
                    "environment": self.stage,
                    "range": _day_range(since, now or datetime.now(UTC)),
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

    def budget_spend(
        self, projects: Sequence[LimitedProject], now: datetime | None = None
    ) -> tuple[datetime, dict[UUID, Decimal]]:
        current = now or datetime.now(UTC)
        earliest = min(project.since for project in projects)
        requested = {str(project.id): project.id for project in projects}
        response = read_response(
            self._post(
                "/aggregate",
                {
                    "environment": self.stage,
                    "range": _day_range(earliest, current),
                    "groupBy": ["project"],
                    "measures": ["cost"],
                },
            ),
            AggregateResponse,
        )
        if response.as_of is None:
            raise SpendUnavailable("Usage API export watermark is unavailable")
        if not response.truncated:
            totals = _project_totals(requested, [response])
            earliest_day = _day_floor(earliest)
            needs_exact = [p for p in projects if _day_floor(p.since) > earliest_day and totals[p.id] > 0]
            if not needs_exact:
                return response.as_of, totals
            refined_as_of, refined = self._budget_spend_by_project(needs_exact, current)
            totals.update(refined)
            return min(response.as_of, refined_as_of), totals
        return self._budget_spend_by_org(projects, requested, current)

    def _budget_spend_by_org(
        self, projects: Sequence[LimitedProject], requested: dict[str, UUID], now: datetime
    ) -> tuple[datetime, dict[UUID, Decimal]]:
        groups = [
            (org_id, list(rows))
            for org_id, rows in groupby(sorted(projects, key=lambda project: project.org_id), key=lambda p: p.org_id)
        ]
        results = self._batch(
            [
                {
                    "environment": self.stage,
                    "range": _day_range(min(project.since for project in group), now),
                    "filters": {"org": str(org_id)},
                    "groupBy": ["project"],
                    "measures": ["cost"],
                }
                for org_id, group in groups
            ]
        )
        watermarks: list[datetime] = []
        complete: list[AggregateResponse] = []
        needs_exact: list[LimitedProject] = []
        for (_, group), item in zip(groups, results, strict=True):
            if item.truncated:
                needs_exact.extend(group)
                continue
            if item.as_of is None:
                raise SpendUnavailable("Usage API export watermark is unavailable")
            watermarks.append(item.as_of)
            complete.append(item)
            org_earliest = _day_floor(min(project.since for project in group))
            org_totals = _project_totals({str(p.id): p.id for p in group}, [item])
            needs_exact.extend(p for p in group if _day_floor(p.since) > org_earliest and org_totals[p.id] > 0)
        totals = _project_totals(requested, complete)
        if needs_exact:
            refined_as_of, refined = self._budget_spend_by_project(needs_exact, now)
            watermarks.append(refined_as_of)
            totals.update(refined)
        return min(watermarks), totals

    def _budget_spend_by_project(
        self, projects: Sequence[LimitedProject], now: datetime
    ) -> tuple[datetime, dict[UUID, Decimal]]:
        results = self._batch(
            [
                {
                    "environment": self.stage,
                    "range": _day_range(project.since, now),
                    "filters": {"org": str(project.org_id), "project": str(project.id)},
                    "groupBy": [],
                    "measures": ["cost"],
                }
                for project in projects
            ]
        )
        watermarks: list[datetime] = []
        totals: dict[UUID, Decimal] = {}
        for project, item in zip(projects, results, strict=True):
            if item.as_of is None:
                raise SpendUnavailable("Usage API export watermark is unavailable")
            if item.truncated:
                raise SpendUnavailable("Usage API response was truncated")
            watermarks.append(item.as_of)
            totals[project.id] = sum((row.cost for row in item.rows if row.cost is not None), Decimal(0))
        return min(watermarks), totals


def _project_totals(requested: dict[str, UUID], responses: Sequence[AggregateResponse]) -> dict[UUID, Decimal]:
    totals = {project_id: Decimal(0) for project_id in requested.values()}
    for response in responses:
        for row in response.rows:
            if row.project is None or row.cost is None:
                continue
            project_id = requested.get(row.project.lower())
            if project_id is not None:
                totals[project_id] += row.cost
    return totals


@cache
def usage_spend() -> UsageSpend:
    return UsageSpend()
