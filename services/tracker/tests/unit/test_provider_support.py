from unittest.mock import AsyncMock

import pytest
from benchmark_service.client import BenchmarkServiceError
from benchmark_service.schemas import VersionResponse

from tracker.clients.benchmark_service import require_provider_support
from tracker.exceptions import TrackerServiceError


@pytest.mark.description("A service whose framework predates `daytona_v2` is refused before any sandbox is created.")
@pytest.mark.parametrize(
    ("provider", "framework", "refused"),
    [("daytona_v2", "0.37.3", True), ("daytona_v2", "0.81.1", False), ("daytona", "0.37.3", False)],
)
async def test_require_provider_support(provider: str, framework: str, refused: bool) -> None:
    async def version(dataset: str | None = None) -> VersionResponse:
        if dataset != "validation":
            raise BenchmarkServiceError("Dataset not allowed", status_code=403)

        return VersionResponse(framework_version=framework)

    client = AsyncMock()
    client.version.side_effect = version

    if refused:
        with pytest.raises(TrackerServiceError, match="0.69.0 or newer"):
            await require_provider_support(client, provider, "validation")
    else:
        await require_provider_support(client, provider, "validation")


@pytest.mark.description("A service without version metadata is not refused, since its provider support is unknown.")
async def test_service_without_version_metadata_is_allowed() -> None:
    client = AsyncMock()
    client.version.side_effect = BenchmarkServiceError("Version check failed", status_code=404)
    await require_provider_support(client, "daytona_v2", None)
