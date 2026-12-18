"""Benchmark-service discovery and task selection operations."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from itertools import batched
from typing import TYPE_CHECKING

from valkyrie.sdk.errors import ValkyrieInputError
from valkyrie.sdk.models import (
    BenchmarkServiceCatalogResponse,
    BenchmarkServiceEntry,
    BenchmarkServicesRequest,
    BenchmarkServicesResponse,
    FetchBenchmarkTasksRequest,
    TaskIDsResponse,
)

if TYPE_CHECKING:
    from valkyrie.sdk.client import ValkyrieClient


class BenchmarkServicesResource:
    """Async operations for hosted and custom benchmark services."""

    def __init__(self, client: ValkyrieClient) -> None:
        self._sdk = client

    async def catalog(self) -> BenchmarkServiceCatalogResponse:
        """List hosted benchmark services visible to the configured tenant."""
        return await self._sdk.request_model(
            "GET",
            "/benchmark-services",
            BenchmarkServiceCatalogResponse,
        )

    async def check(self, services: Sequence[BenchmarkServiceEntry]) -> BenchmarkServicesResponse:
        """Health-check services through Tracker, such as custom URLs alongside catalog entries."""
        batch_size = 50
        if len(services) <= batch_size:
            return await self._check_batch(services)

        results = BenchmarkServicesResponse(services=[])
        for batch in batched(services, batch_size):
            response = await self._check_batch(batch)
            results.services.extend(response.services)
        return results

    async def _check_batch(self, services: Sequence[BenchmarkServiceEntry]) -> BenchmarkServicesResponse:
        return await self._sdk.request_model(
            "POST",
            "/benchmark-services",
            BenchmarkServicesResponse,
            json=BenchmarkServicesRequest(services=list(services)).model_dump(mode="json"),
        )

    async def list(self) -> BenchmarkServicesResponse:
        """List hosted services and return their current health."""
        catalog = await self.catalog()
        if not catalog.services:
            return BenchmarkServicesResponse(services=[])
        return await self.check(catalog.services)

    async def task_ids(
        self,
        benchmark: str,
        *,
        dataset: str | None = None,
        service_headers: Mapping[str, str] | None = None,
        ignore_custom_services: bool = False,
    ) -> list[str]:
        """Fetch task IDs for a benchmark dataset."""
        if not benchmark.strip():
            raise ValkyrieInputError("benchmark must not be blank")

        payload = FetchBenchmarkTasksRequest(
            benchmark_name=benchmark,
            dataset=dataset,
            service_headers=dict(service_headers or {}),
            ignore_custom_services=ignore_custom_services,
        )
        response = await self._sdk.request_model(
            "POST",
            "/fetch-benchmark-tasks",
            TaskIDsResponse,
            json=payload.model_dump(mode="json", exclude_defaults=True),
        )
        return response.task_ids
