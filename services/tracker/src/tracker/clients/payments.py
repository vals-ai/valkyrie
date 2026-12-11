from datetime import datetime
from decimal import Decimal
from uuid import UUID

import httpx

import tracker.config as config
from tracker.logging import get_logger

logger = get_logger(__name__)

PAYMENT_SERVICE_TIMEOUT = httpx.Timeout(5, connect=1)


def grant_signup_credit(
    org_id: UUID, name: str, email: str, billing_started_at: datetime, *, internal: bool = False
) -> Decimal | None:
    if not config.PAYMENT_SERVICE_URL or not config.USAGE_EXPORT_TOKEN:
        return None
    try:
        response = httpx.post(
            f"{config.PAYMENT_SERVICE_URL}/internal/signup-credits",
            headers={"Authorization": f"Bearer {config.USAGE_EXPORT_TOKEN}"},
            json={
                "org_id": str(org_id),
                "name": name,
                "email": email,
                "billing_started_at": billing_started_at.isoformat(),
                "internal": internal,
            },
            timeout=PAYMENT_SERVICE_TIMEOUT,
        )
        response.raise_for_status()
        body = response.json()
        if not body.get("granted"):
            return None
        amount = body.get("amount_usd")
        return Decimal(str(amount)) if amount is not None else Decimal(0)
    except Exception as error:
        logger.warning(
            "Instant signup credit grant failed; payments sweep will retry",
            extra={"org_id": str(org_id), "error": type(error).__name__},
        )
        return None
