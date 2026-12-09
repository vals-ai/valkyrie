from __future__ import annotations
from datetime import datetime
from valkyrie.sdk.models._base import ResponseModel


class SecretEntry(ResponseModel):
    """One stored secret: its short name, and the reference runs use to read it."""

    name: str
    reference: str
    created_at: datetime | None = None
    updated_at: datetime | None = None
    created_by: str | None = None


class SecretsResponse(ResponseModel):
    """Secrets stored for the configured tenant, without their values."""

    secrets: list[SecretEntry]
