from typing import Any

from fastapi import Depends

from tracker.logging import add_request_fields


def audited(action: str) -> Any:
    async def mark() -> None:
        add_request_fields(action=action)

    return Depends(mark)
