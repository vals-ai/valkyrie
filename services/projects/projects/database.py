import logging
import os
from functools import cache

from sqlalchemy import Connection, Engine, create_engine, select, text
from sqlalchemy.exc import SQLAlchemyError

from projects.models import LimitRequestStatus, ProjectKey, ProjectKeyRequest

logger = logging.getLogger(__name__)


@cache
def engine() -> Engine:
    return create_engine(os.environ["DATABASE_URL"], pool_pre_ping=True)


def check_key_requests(connection: Connection) -> None:
    conflict = (
        select(ProjectKey.id)
        .join(ProjectKeyRequest, ProjectKeyRequest.id == ProjectKey.id)
        .where(
            (ProjectKeyRequest.status != LimitRequestStatus.APPROVED)
            | (ProjectKeyRequest.project_id != ProjectKey.project_id)
        )
        .limit(1)
    )
    if (key_id := connection.scalar(conflict)) is not None:
        raise RuntimeError(f"Key {key_id} conflicts with an unapproved or foreign project key request")


def database_reachable(bound: Engine) -> bool:
    try:
        with bound.connect() as connection:
            _ = connection.execute(text("SELECT 1"))
        return True
    except SQLAlchemyError:
        logger.warning("Database health check failed", exc_info=True)
        return False
