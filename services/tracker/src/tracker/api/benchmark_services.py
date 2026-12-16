from __future__ import annotations

import asyncio
import logging
import time

from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request
import httpx

from tracker.auth.identity import get_current_org
from tracker.config import AUTH_REQUIRED, BENCHMARK_CATALOG_URL
from tracker.database.models import Org
from tracker.outbound_security import (
    DestinationNotAllowedError,
    DestinationResolutionError,
    create_public_http_transport,
    resolve_public_host_ips,
    should_restrict_custom_destination,
    validate_custom_service_destination,
)
from tracker.types import (
    BenchmarkServiceCatalogResponse,
    BenchmarkServiceHealth,
    BenchmarkServicesRequest,
    BenchmarkServicesResponse,
)

CATALOG_REQUEST_TIMEOUT_SECONDS = 10.0
HEALTH_CHECK_TIMEOUT_SECONDS = 1.0
MAX_BENCHMARK_SERVICES_HEALTH_CHECK = 50

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/benchmark-services")


async def _ping_service(client: httpx.AsyncClient, name: str, url: str) -> BenchmarkServiceHealth:
    health_url = f"{url}/health"
    start = time.monotonic()
    try:
        resp = await client.get(health_url)
        latency_ms = int((time.monotonic() - start) * 1000)
        return BenchmarkServiceHealth(
            name=name,
            url=url,
            healthy=resp.status_code == 200,
            latency_ms=latency_ms,
            error=None if resp.status_code == 200 else f"HTTP {resp.status_code}",
        )
    except (httpx.TimeoutException, httpx.RequestError, httpx.InvalidURL, UnicodeError) as exc:
        logger.warning("Benchmark service health check failed for %s: %s", name, exc)
        return BenchmarkServiceHealth(
            name=name,
            url=url,
            healthy=False,
            latency_ms=None,
            error="Benchmark service request failed",
        )


@router.get(
    "",
    response_model=BenchmarkServiceCatalogResponse,
    description="List the catalog benchmark services visible to the caller.",
)
async def catalog_benchmark_services(
    request: Request,
    _org: Org = Depends(get_current_org),
) -> BenchmarkServiceCatalogResponse:
    if not BENCHMARK_CATALOG_URL:
        return BenchmarkServiceCatalogResponse(services=[])

    headers: dict[str, str] = {}
    if api_key := request.headers.get("x-api-key"):
        headers["X-Api-Key"] = api_key

    try:
        async with httpx.AsyncClient(timeout=CATALOG_REQUEST_TIMEOUT_SECONDS) as client:
            response = await client.get(f"{BENCHMARK_CATALOG_URL}/benchmark-services", headers=headers)
    except httpx.HTTPError as exc:
        logger.warning("Benchmark catalog request failed: %s", exc)
        raise HTTPException(status_code=502, detail="Failed to list benchmark services") from exc

    if response.status_code != 200:
        logger.warning("Benchmark catalog returned HTTP %s", response.status_code)
        raise HTTPException(status_code=response.status_code, detail="Failed to list benchmark services")

    try:
        payload: object = response.json()
        if not isinstance(payload, dict):
            raise ValueError("Benchmark catalog response must be an object")
        if "services" not in payload:
            return BenchmarkServiceCatalogResponse(services=[])
        return BenchmarkServiceCatalogResponse.model_validate(payload)
    except ValueError as exc:
        logger.warning("Benchmark catalog returned an invalid response", exc_info=True)
        raise HTTPException(status_code=502, detail="Failed to list benchmark services") from exc


@router.post(
    "",
    response_model=BenchmarkServicesResponse,
    description="Health-check the caller-provided benchmark services with concurrent pings.",
)
async def list_benchmark_services(
    request: BenchmarkServicesRequest,
    org: Org = Depends(get_current_org),
) -> BenchmarkServicesResponse:
    if not request.services:
        return BenchmarkServicesResponse(services=[])
    if len(request.services) > MAX_BENCHMARK_SERVICES_HEALTH_CHECK:
        raise HTTPException(
            status_code=400,
            detail=f"At most {MAX_BENCHMARK_SERVICES_HEALTH_CHECK} benchmark services can be checked at once",
        )

    restricted = should_restrict_custom_destination(org.name, auth_required=AUTH_REQUIRED)
    if restricted:
        try:
            for service in request.services:
                validate_custom_service_destination(
                    service.url,
                    org_name=org.name,
                    auth_required=AUTH_REQUIRED,
                    restrict_vals_hosts=False,
                    resolve_dns=False,
                )
        except ValueError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc

        async def _check_dns(service_url: str) -> None:
            parsed = urlsplit(service_url)
            assert parsed.hostname is not None
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(
                        resolve_public_host_ips,
                        parsed.hostname,
                        parsed.port,
                        restrict_vals_hosts=False,
                    ),
                    timeout=HEALTH_CHECK_TIMEOUT_SECONDS,
                )
            except (DestinationResolutionError, TimeoutError):
                return

        try:
            await asyncio.gather(*[_check_dns(service.url) for service in request.services])
        except DestinationNotAllowedError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc

    client = (
        httpx.AsyncClient(
            timeout=HEALTH_CHECK_TIMEOUT_SECONDS,
            transport=create_public_http_transport(restrict_vals_hosts=False),
            trust_env=False,
        )
        if restricted
        else httpx.AsyncClient(timeout=HEALTH_CHECK_TIMEOUT_SECONDS)
    )
    async with client:
        health_entries = await asyncio.gather(
            *[_ping_service(client, service.name, service.url) for service in request.services]
        )
    return BenchmarkServicesResponse(services=health_entries)
