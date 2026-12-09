from __future__ import annotations
from typing import Annotated
from pydantic import Field
from valkyrie.sdk.models._base import ResponseModel, UTCDateTime


class UsageTokenResponse(ResponseModel):
    """A read token for the current organization's Usage API data, and when it expires."""

    token: Annotated[str, Field(repr=False)]
    expires_at: UTCDateTime
