import asyncio
import logging
import math
import os
import random
from datetime import UTC, datetime
from decimal import Decimal
from email.utils import parsedate_to_datetime
from enum import Enum
from itertools import batched
from uuid import UUID

import httpx
from pydantic import BaseModel

from tracker.clients.model_gateway import MODEL_GATEWAY_URL
from tracker.config import VALKYRIE_STAGE
from tracker.database.models import Project
from tracker.exceptions import GatewayUnavailableError


_GATEWAY_PATH = "admin/managed-auth/machine"
_KEY_PUBLICATION_TIMEOUT_SECONDS = 45
_KEY_PUBLICATION_POLL_SECONDS = 1
_RUN_SUMS_BATCH = 1000
_RUN_SUMS_TIMEOUT_SECONDS = 20
_RUN_SUMS_CONCURRENCY = 8
_RUN_SUMS_ATTEMPTS = 3
_RUN_SUMS_RETRY_BASE_SECONDS = 0.5
_RUN_SUMS_RETRY_BUDGET_SECONDS = 10.0
_RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})

logger = logging.getLogger(__name__)

SHARED_GATEWAY_PROJECT_ENVIRONMENTS = {"smith": "prod"}


class ProjectGatewayKeysMode(str, Enum):
    MANUAL = "manual"
    PROVISION = "provision"
    AUTOMATIC = "automatic"


def project_gateway_keys_mode() -> ProjectGatewayKeysMode:
    try:
        return ProjectGatewayKeysMode(os.environ.get("MODEL_GATEWAY_PROJECT_KEYS_MODE", "manual"))
    except ValueError:
        raise ValueError("Set MODEL_GATEWAY_PROJECT_KEYS_MODE to manual, provision, or automatic.") from None


def legacy_gateway_retired() -> bool:
    value = os.environ.get("MODEL_GATEWAY_LEGACY_RETIRED", "")
    if value not in ("", "false", "true"):
        raise ValueError("Set MODEL_GATEWAY_LEGACY_RETIRED to true or false.")
    return value == "true"


def project_gateway_configuration() -> tuple[str, str]:
    message = f"Set {MODEL_GATEWAY_URL} to the model Gateway's absolute HTTP or HTTPS URL."
    try:
        url = httpx.URL(os.environ.get(MODEL_GATEWAY_URL, "").strip())
    except httpx.InvalidURL:
        raise ValueError(message) from None
    if url.scheme not in {"http", "https"} or not url.host or (url.port is not None and not 0 < url.port <= 65535):
        raise ValueError(message)
    machine_api_key = os.environ.get("MODEL_GATEWAY_MACHINE_API_KEY", "").strip()
    if not machine_api_key:
        raise ValueError("Set MODEL_GATEWAY_MACHINE_API_KEY to the model Gateway's machine bearer token.")
    return str(url), machine_api_key


def validate_enabled_project_gateway() -> None:
    if project_gateway_keys_mode() is ProjectGatewayKeysMode.MANUAL and not any(
        os.environ.get(name, "").strip() for name in (MODEL_GATEWAY_URL, "MODEL_GATEWAY_MACHINE_API_KEY")
    ):
        return
    _ = project_gateway_configuration()
    if not VALKYRIE_STAGE.strip():
        raise ValueError("Set VALKYRIE_STAGE to the environment used for this deployment's model Gateway project keys.")


def gateway_project_environment() -> str:
    return SHARED_GATEWAY_PROJECT_ENVIRONMENTS.get(VALKYRIE_STAGE, VALKYRIE_STAGE)


def gateway_client() -> httpx.AsyncClient:
    url, machine_key = project_gateway_configuration()
    return httpx.AsyncClient(base_url=url, headers={"Authorization": f"Bearer {machine_key}"})


def initial_budget_reason(project: Project, reason: str | None) -> str:
    return reason or f"Project {project.handle} initial budget"


async def request_project_gateway_key(project: Project, budget: Decimal, budget_reason: str | None) -> UUID:
    async with gateway_client() as client:
        response = await client.post(
            f"{_GATEWAY_PATH}/requests",
            json={
                "project_id": str(project.id),
                "project_organization_id": str(project.org_id),
                "project_environment": gateway_project_environment(),
                "display_name": project.name,
                "description": f"Valkyrie project {project.handle}",
                "requested_budget": str(budget),
                "budget_reason": initial_budget_reason(project, budget_reason),
            },
        )
        response.raise_for_status()
        return UUID(response.json()["id"])


async def requested_key_id(project: Project) -> UUID | None:
    async with gateway_client() as gateway:
        response = await gateway.get(f"{_GATEWAY_PATH}/requests/{project.gateway_request_id}")
        response.raise_for_status()
        requested = response.json()
    return UUID(requested["key_id"]) if requested["status"] == "approved" and requested.get("key_id") else None


async def wait_for_gateway_to_accept(secret: str, project: Project) -> None:
    async with gateway_client() as client:
        try:
            async with asyncio.timeout(_KEY_PUBLICATION_TIMEOUT_SECONDS):
                while (await client.get("registry", headers={"Authorization": f"Bearer {secret}"})).status_code == 401:
                    await asyncio.sleep(_KEY_PUBLICATION_POLL_SECONDS)
        except TimeoutError:
            logger.warning("Gateway still rejects the new key for project %s; starting anyway", project.handle)
        except httpx.TransportError:
            logger.warning(
                "Could not reach the Gateway to check the new key for project %s; starting anyway", project.handle
            )


class _RunAmount(BaseModel):
    run_id: UUID
    amount_usd: Decimal
    grading_usd: Decimal | None = None


class _KeyAmount(BaseModel):
    run_id: str | None
    amount_usd: Decimal
    grading_usd: Decimal | None = None


class RunSums(BaseModel):
    runs: list[_RunAmount]
    project_key: list[_KeyAmount]
    through: datetime


def retry_after_seconds(
    response: httpx.Response, *, maximum: float | None = None, now: datetime | None = None
) -> float | None:
    raw = response.headers.get("Retry-After")
    if raw is None:
        return None
    value = raw.strip()
    try:
        seconds = float(value)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
        except (TypeError, ValueError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        seconds = max(0.0, (retry_at - (now or datetime.now(UTC))).total_seconds())
    if not math.isfinite(seconds) or seconds < 0:
        return None
    return min(seconds, maximum) if maximum is not None else seconds


def _retry_delay(attempt: int, response: httpx.Response | None = None) -> float:
    if response is not None and (header_delay := retry_after_seconds(response)) is not None:
        return header_delay
    return _RUN_SUMS_RETRY_BASE_SECONDS * (2**attempt) * random.uniform(0.5, 1.0)


async def run_sums(run_ids: list[UUID], project_id: UUID | None) -> RunSums:
    slots = asyncio.Semaphore(_RUN_SUMS_CONCURRENCY)

    async def fetch(client: httpx.AsyncClient, index: int, batch: tuple[UUID, ...]) -> RunSums:
        payload = {
            "run_ids": [str(run_id) for run_id in batch],
            "project_id": str(project_id) if index == 0 and project_id else None,
            "project_environment": gateway_project_environment(),
        }
        remaining_retry_budget = _RUN_SUMS_RETRY_BUDGET_SECONDS
        attempt = 0
        while True:
            is_last = attempt + 1 >= _RUN_SUMS_ATTEMPTS
            try:
                async with slots:
                    response = await client.post(
                        f"{_GATEWAY_PATH}/usage/run-sums",
                        json=payload,
                        timeout=_RUN_SUMS_TIMEOUT_SECONDS,
                    )
            except httpx.TransportError as error:
                if isinstance(error, httpx.TimeoutException) or is_last:
                    raise
                delay = _retry_delay(attempt)
                if delay > remaining_retry_budget:
                    raise
                remaining_retry_budget -= delay
                await asyncio.sleep(delay)
                attempt += 1
                continue
            if response.status_code in _RETRYABLE_STATUS_CODES and not is_last:
                delay = _retry_delay(attempt, response)
                if delay <= remaining_retry_budget:
                    remaining_retry_budget -= delay
                    await asyncio.sleep(delay)
                    attempt += 1
                    continue
            _ = response.raise_for_status()
            return RunSums.model_validate_json(response.content)

    try:
        async with gateway_client() as client:
            tasks = [
                asyncio.create_task(fetch(client, index, batch))
                for index, batch in enumerate(list(batched(run_ids, _RUN_SUMS_BATCH)) or [()])
            ]
            try:
                bodies = await asyncio.gather(*tasks)
            finally:
                for task in tasks:
                    _ = task.cancel()
                _ = await asyncio.gather(*tasks, return_exceptions=True)
    except (httpx.HTTPError, ValueError) as error:
        raise GatewayUnavailableError(str(error)) from error
    return RunSums(
        runs=[row for body in bodies for row in body.runs],
        project_key=[row for body in bodies for row in body.project_key],
        through=min(body.through for body in bodies),
    )
