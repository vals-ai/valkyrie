"""Usage API tokens and answers."""

from typing import Any

from valkyrie.sdk.models._base import ResponseModel
from valkyrie.sdk.models._generated.usage import UsageTokenResponse


class UsageTile(ResponseModel):
    """One tile of a Usage view: the HTTP status of its aggregate and the aggregate's answer or error."""

    status: int
    body: Any


class UsageView(ResponseModel):
    """A Usage view's answer, with one tile per aggregate the view defines."""

    view: str
    tiles: dict[str, UsageTile]


__all__ = ["UsageTile", "UsageTokenResponse", "UsageView"]
