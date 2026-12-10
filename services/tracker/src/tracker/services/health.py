import asyncio
import logging
import threading
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel
from sqlalchemy.exc import SQLAlchemyError
from sqlmodel import Session

import tracker.database.session as database_session
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository

BACKGROUND_THREADS = frozenset(
    {
        "access-key-usage",
        "executor-dispatch-recovery",
        "executor-release-retirement",
        "phase-duration-refresh",
        "run-holds",
        "run-limits-refresh",
        "sandbox-cost",
    }
)
SCHEDULER_TASK = "shared-pool-scheduler"
DISPATCH_RECOVERY_GRACE = timedelta(minutes=5)
_logger = logging.getLogger(__name__)


class Readiness(BaseModel):
    status: Literal["ok", "degraded"]
    checks: dict[str, Literal["ok", "failing"]]


def background_jobs_running() -> bool:
    return BACKGROUND_THREADS <= {thread.name for thread in threading.enumerate() if thread.is_alive()}


def scheduler_running() -> bool:
    return any(task.get_name() == SCHEDULER_TASK and not task.done() for task in asyncio.all_tasks())


def dispatches_recovered() -> bool:
    try:
        with Session(database_session.engine) as session:
            repository = ExecutorDispatchRepository(session)
            return not repository.list_expired(repository.now() - DISPATCH_RECOVERY_GRACE)
    except SQLAlchemyError:
        _logger.warning("readiness_dispatch_check_failed", exc_info=True)
        return False


def readiness(checks: dict[str, bool]) -> Readiness:
    return Readiness(
        status="ok" if all(checks.values()) else "degraded",
        checks={name: "ok" if passed else "failing" for name, passed in checks.items()},
    )
