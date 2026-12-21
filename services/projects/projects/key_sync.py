import logging
import os
from datetime import UTC, datetime
from time import time_ns
from uuid import UUID

import httpx
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from projects.gateway import (
    PROJECTS_GATEWAY_SERVICE_ID,
    gateway_project_environment,
    gateway_serves_project_environment,
    projects_own_keys,
    registry_gateway,
)
from projects.models import GatewayKeyOperation, ManagedKeyLimit, Project, ProjectKey, ProjectKeyKind

logger = logging.getLogger(__name__)


def queue_key_change(key: ProjectKey, operation: GatewayKeyOperation) -> None:
    key.gateway_changed_at_us = max(time_ns() // 1_000, (key.gateway_changed_at_us or 0) + 1)
    key.gateway_operation = operation
    key.gateway_sync_pending = True
    if operation == GatewayKeyOperation.REVOKE:
        key.gateway_previous_binding = None


def push_key_changes(bound: Engine, project_id: UUID | None = None, *, key_ids: set[UUID] | None = None) -> None:
    pending = ProjectKey.gateway_sync_pending.is_(True)
    if key_ids is not None:
        pending = pending & ProjectKey.id.in_(key_ids)
    query = select(ProjectKey.project_id).where(pending).distinct()
    if project_id is not None:
        query = query.where(ProjectKey.project_id == project_id)
    with Session(bound) as session:
        project_ids = session.scalars(query).all()
        session.commit()
        for owner_id in project_ids:
            project = session.scalar(select(Project).where(Project.id == owner_id).with_for_update(skip_locked=True))
            if project is not None:
                keys = session.scalars(
                    select(ProjectKey)
                    .where(ProjectKey.project_id == owner_id, pending)
                    .order_by(
                        ProjectKey.gateway_operation != GatewayKeyOperation.ACTIVATE, ProjectKey.gateway_changed_at_us
                    )
                    .with_for_update()
                )
                for key in keys:
                    _sync_locked_key(session, project, key)
            session.commit()


def _gateway_owner(key: ProjectKey, owner_mode: bool) -> dict[str, object] | None:
    if key.kind == ProjectKeyKind.PERSONAL:
        if key.owner_issuer and key.owner_subject:
            return {
                "kind": "personal",
                "identity": {"issuer": key.owner_issuer, "subject": key.owner_subject},
            }
        return None
    service = key.service_id if key.kind == ProjectKeyKind.SERVICE else key.root_service_id
    if service is None and key.kind == ProjectKeyKind.PROJECT and owner_mode:
        service = PROJECTS_GATEWAY_SERVICE_ID
    return {"kind": "service", "service_id": str(service)} if service else None


def _sync_locked_key(session: Session, project: Project, key: ProjectKey) -> None:
    operation, version = key.gateway_operation, key.gateway_changed_at_us
    if operation is None or version is None:
        raise ValueError("Pending Gateway key sync has no operation or version")
    client = registry_gateway()
    try:
        if operation == GatewayKeyOperation.ACTIVATE:
            previous = key.gateway_previous_binding
            owner_mode = projects_own_keys()
            if (key.issued_in_projects or previous is not None) and not owner_mode:
                return
            verifier_hash = key.verifier_hash
            if verifier_hash is None:
                raise ValueError("Pending Gateway key activation has no verifier")
            environment = gateway_project_environment()
            if owner_mode:
                cap = session.get(ManagedKeyLimit, key.id)
                if cap is not None and cap.limit_dollars == 0:
                    if not gateway_serves_project_environment(os.environ.get("GATEWAY_STAGE"), environment):
                        logger.warning("Cannot mark zero cap for key %s on a different Gateway stage", key.id)
                        return
                    client.put_limit_exceeded(key.id, datetime.now(UTC), key=True)
            client.activate_key(
                project,
                environment,
                key.id,
                verifier_hash,
                version,
                owner=_gateway_owner(key, owner_mode),
                previous=previous,
            )
        else:
            client.deactivate_key(
                project.id, key.id, version, "archive" if operation == GatewayKeyOperation.ARCHIVE else "revoke"
            )
    except httpx.HTTPError:
        logger.warning("Gateway key sync failed for key %s", key.id, exc_info=True)
    else:
        key.gateway_sync_pending = False
        if operation == GatewayKeyOperation.ACTIVATE:
            key.gateway_previous_binding = None
