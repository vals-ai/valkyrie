"""Model Budget admission policies."""

from __future__ import annotations

from typing import TYPE_CHECKING

from pydantic import RootModel

from valkyrie.sdk.models import BudgetModelPolicy, BudgetModelPolicyDetail, BudgetPolicyUpdate
from valkyrie.sdk.resources._path import encode_path_segment as _segment

if TYPE_CHECKING:
    from valkyrie.sdk.client import ValkyrieClient


class BudgetResource:
    def __init__(self, client: ValkyrieClient) -> None:
        self._sdk = client

    async def list(self) -> list[BudgetModelPolicy]:
        """List models with their admission settings and quota usage."""
        return (await self._sdk.request_model("GET", "/budget/models", RootModel[list[BudgetModelPolicy]])).root

    async def show(self, key: str) -> BudgetModelPolicyDetail:
        """Show a model's effective policy and shared quota."""
        return await self._sdk.request_model("GET", f"/budget/models/{_segment(key)}", BudgetModelPolicyDetail)

    async def update(
        self, key: str, update: BudgetPolicyUpdate, expected_quota_key: str | None = None
    ) -> BudgetModelPolicyDetail:
        """Update explicitly supplied settings. Pass None for a setting to clear its override."""
        return await self._sdk.request_model(
            "PATCH",
            f"/budget/models/{_segment(key)}",
            BudgetModelPolicyDetail,
            params={"expected_quota_key": expected_quota_key} if expected_quota_key is not None else None,
            json=update.model_dump(mode="json", exclude_unset=True),
        )

    async def reset(self, key: str, expected_quota_key: str | None = None) -> BudgetModelPolicyDetail:
        """Remove all overrides for the model's shared quota.

        During a registry outage, disable admission for the last published quota owner and preserve other overrides.
        """
        return await self._sdk.request_model(
            "DELETE",
            f"/budget/models/{_segment(key)}",
            BudgetModelPolicyDetail,
            params={"expected_quota_key": expected_quota_key} if expected_quota_key is not None else None,
        )
