"""Spend and cost rollups from the Usage API, read with short-lived Tracker usage tokens."""

from __future__ import annotations

import asyncio
import base64
import json
from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any
from uuid import UUID

from valkyrie.sdk.errors import ValkyrieConfigError
from valkyrie.sdk.models.usage import UsageTokenResponse, UsageView
from valkyrie.sdk.resources._path import encode_path_segment

if TYPE_CHECKING:
    from valkyrie.sdk.client import ValkyrieClient

TOKEN_REFRESH_MARGIN = timedelta(seconds=60)


def _tracker_stage(token: str) -> str:
    payload = token.split(".")[1]
    return str(json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))["env"])


class UsageResource:
    """Read your organization's spend from the Usage API.

    Paths start with the stage of the Tracker that issued the token (`bench`, `dev` or `prod`), and the Usage API
    reads that Tracker's data environment from the token. Pass `environment` only to override it.
    """

    def __init__(self, client: ValkyrieClient) -> None:
        self._sdk = client
        self._tokens: dict[tuple[str, ...] | None, UsageTokenResponse] = {}
        self._minting: defaultdict[tuple[str, ...] | None, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def token(self, project_ids: Sequence[UUID | str] | None = None) -> UsageTokenResponse:
        """Return a Tracker usage token for the current organization, reused until 60 seconds before it expires.

        `project_ids` limits the token to those projects of the organization.
        """
        scope = None if project_ids is None else tuple(sorted(str(project_id) for project_id in project_ids))
        async with self._minting[scope]:
            cached = self._tokens.get(scope)
            if cached is None or cached.expires_at - TOKEN_REFRESH_MARGIN <= datetime.now(timezone.utc):
                cached = await self._sdk.request_model(
                    "POST",
                    "/usage-tokens",
                    UsageTokenResponse,
                    json=None if scope is None else {"project_ids": list(scope)},
                )
                self._tokens[scope] = cached
        return cached

    async def view(
        self,
        name: str,
        *,
        start: datetime,
        end: datetime,
        tz: str = "UTC",
        filters: dict[str, Any] | None = None,
        environment: str | None = None,
    ) -> UsageView:
        """Return every tile of the Usage view `name` for the `[start, end)` window.

        `start` and `end` must carry a timezone, and days follow `tz`. `filters` takes the Usage API's
        camelCase keys, such as `{"project": "p1", "includeIgnored": True}`.
        """
        body = {
            **({"environment": environment} if environment else {}),
            "range": {"start": start.isoformat(), "end": end.isoformat()},
            "tz": tz,
            "filters": filters or {},
        }
        return UsageView.model_validate(await self._post(f"/views/{encode_path_segment(name, label='view')}", body))

    async def aggregate(self, request: dict[str, Any]) -> dict[str, Any]:
        """Return the Usage API's answer to one aggregate `request`, sent in its camelCase keys.

        Keys such as `groupBy` and `includeIgnored` keep the Usage API's spelling. Omit `environment` to use the
        Tracker's data environment.
        """
        return await self._post("/aggregate", request)

    async def catalog(self) -> dict[str, Any]:
        """List the metrics, dimensions and views that a usage token can read."""
        return await self._post("/catalog")

    async def _post(self, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        if not self._sdk.config.usage_url:
            raise ValkyrieConfigError("Set VALKYRIE_USAGE_URL or ValkyrieConfig.usage_url to call the Usage API")
        token = (await self.token()).token
        return await self._sdk.request_json(
            "POST",
            f"{self._sdk.config.usage_url}/{encode_path_segment(_tracker_stage(token), label='tracker')}{path}",
            json=body,
            headers={"Authorization": f"Bearer {token}"},
            credentials=False,
        )
