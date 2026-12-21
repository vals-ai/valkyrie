import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import batched
from time import time_ns
from uuid import UUID

from sqlalchemy import Connection, Engine, inspect, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from projects.database import check_key_requests, engine
from projects.gateway import (
    KeyRequestStatus,
    gateway,
    gateway_project_environment,
    get_active_gateway_keys,
    registry_gateway,
)
from projects.migrate_gateway_services import import_services
from projects.models import (
    GatewayKeyOperation,
    Project,
    ProjectKey,
    ProjectKeyKind,
    ProjectKeyRequest,
    ProjectKeyStatus,
)
from projects.schemas import ActiveGatewayKey


@dataclass
class Counts:
    eligible: set[UUID] = field(default_factory=set)
    written: int = 0
    updated: int = 0
    timestamp_repairs: int = 0
    unchanged: int = 0
    stored_suspended: int = 0
    suspended_repairs: list[UUID] = field(default_factory=list)
    incoming_disabled: int = 0
    off: int = 0
    skipped: dict[str, int] = field(default_factory=lambda: {"personal": 0, "service": 0, "other_issuer": 0})


def main() -> None:
    environment = gateway_project_environment()
    if environment != os.environ["VALKYRIE_STAGE"]:
        raise SystemExit(
            f"Gateway environment {environment} is shared with another stage, so this import would copy its keys."
        )

    bound = engine()
    with bound.connect() as connection:
        inspector = inspect(connection)
        required = {"owner_subject", "suspended_at", "gateway_changed_at_us", "gateway_operation"}
        if not inspector.has_table("personal_key_owner_lock") or not required.issubset(
            column["name"] for column in inspector.get_columns("project_key")
        ):
            raise SystemExit(
                "Migration 0015 (personal_key_sweep) is not applied. Upgrade Projects before running the key import."
            )
        if not any(c["name"] == "owner_issuer" for c in inspector.get_columns("project_key")):
            raise SystemExit("Migration 0015a (owner_issuer) is required before importing keys.")
        if not inspector.has_table("service") or not {"service_id", "root_service_id"}.issubset(
            c["name"] for c in inspector.get_columns("project_key")
        ):
            raise SystemExit("Migration 0018 is required before importing service ownership.")
        if not any(column["name"] == "issued_in_projects" for column in inspector.get_columns("project_key")):
            raise SystemExit("Migration 0019 is required before importing keys.")
    keys = get_active_gateway_keys()
    revoked = registry_gateway().revoked_keys(environment)
    keys = [key for key in keys if revoked.get(key.id) != key.project_id]
    by_id = {key.id: key for key in keys}
    if len(by_id) != len(keys):
        raise SystemExit("Gateway returned duplicate key IDs")
    requested = _requested_keys(bound, by_id, revoked)
    issuer = _personal_key_issuer(keys)

    counts = Counts()
    services = registry_gateway().services()
    service_ids = {service.id for service in services}
    with bound.begin() as connection:
        inserted_services = import_services(connection, services)
        for project_ids in batched(sorted({key.project_id for key in keys}.union(revoked.values())), 1000):
            _ = connection.execute(
                select(Project.id).where(Project.id.in_(project_ids)).order_by(Project.id).with_for_update()
            ).all()
        imported_revocations = _store_revocations(connection, revoked)
        scope: set[UUID] = set()
        for listed_batch in batched(sorted(keys, key=lambda key: key.id), 1000):
            batch = _project_owned(connection, listed_batch, requested, counts, issuer, service_ids)
            if batch:
                scope.update(key.id for key in batch)
                _store(connection, batch, counts, requested)
        check_key_requests(connection)
        legacy_bindings = select(Project.gateway_key_id).where(
            Project.gateway_key_id.is_not(None),
            ~select(ProjectKeyRequest.id).where(ProjectKeyRequest.id == Project.gateway_key_id).exists(),
            Project.archived_at.is_(None),
            Project.deleted_at.is_(None),
        )
        scope.update(
            key_id for key_id in connection.scalars(legacy_bindings) if key_id is not None and key_id not in by_id
        )
        scope.update(
            connection.scalars(
                select(ProjectKey.id).where(
                    ProjectKey.kind.in_((ProjectKeyKind.PERSONAL, ProjectKeyKind.SERVICE)),
                    ProjectKey.status == ProjectKeyStatus.ACTIVE,
                    ProjectKey.issued_in_projects.is_not(True),
                )
            )
        )
        active: set[UUID] = set()
        for scoped_ids in batched(sorted(scope), 1000):
            active.update(
                connection.scalars(
                    select(ProjectKey.id)
                    .join(Project, Project.id == ProjectKey.project_id)
                    .where(
                        ProjectKey.id.in_(scoped_ids),
                        ProjectKey.status == ProjectKeyStatus.ACTIVE,
                        ProjectKey.suspended_at.is_(None),
                        Project.archived_at.is_(None),
                        Project.deleted_at.is_(None),
                    )
                )
            )
        if counts.eligible != active:
            raise SystemExit(
                f"Key ID mismatch. Missing in Projects: {', '.join(map(str, sorted(counts.eligible - active)))}. "
                f"Missing in Gateway: {', '.join(map(str, sorted(active - counts.eligible)))}."
            )

    print(f"Gateway services: {len(services)}")
    print(f"Services inserted: {inserted_services}")
    print(f"Services unchanged: {len(services) - inserted_services}")
    print(f"Gateway active keys: {len(keys)}")
    print(f"Skipped personal keys: {counts.skipped['personal']}")
    print(f"Skipped personal keys from a different issuer: {counts.skipped['other_issuer']}")
    print(f"Skipped service keys not owned by a project: {counts.skipped['service']}")
    print(f"On archived or deleted projects: {counts.off}")
    print(f"Projects active keys: {len(active)}")
    print(f"Keys inserted: {counts.written}")
    print(f"Existing keys updated: {counts.updated}")
    print(f"Legacy revocations imported: {imported_revocations}")
    print(f"Existing keys unchanged: {counts.unchanged}")
    print(f"Existing key timestamps repaired: {counts.timestamp_repairs}")
    print(f"Incoming personal keys with disabled owners: {counts.incoming_disabled}")
    print(f"Stored suspended keys: {counts.stored_suspended}")
    if counts.suspended_repairs:
        ids = ", ".join(str(key_id) for key_id in counts.suspended_repairs)
        raise SystemExit(
            f"Import committed; repaired issuers remain suspended: {ids}. Reconcile through Tracker before cutover."
        )


def _personal_key_issuer(keys: list[ActiveGatewayKey]) -> str | None:
    owned = [key for key in keys if key.owner_kind == "personal"]
    if not owned:
        return None
    if any(not key.owner_subject or not key.owner_issuer or key.owner_enabled is None for key in owned):
        raise SystemExit("Personal keys need owner_subject, owner_issuer and owner_enabled from the Gateway export")
    issuer = os.getenv("PROJECTS_PERSONAL_KEY_ISSUER", "")
    project = os.getenv("DESCOPE_PROJECT_ID")
    if not issuer or not project or issuer.rstrip("/").rsplit("/", 1)[-1] != project:
        raise SystemExit(
            "Set PROJECTS_PERSONAL_KEY_ISSUER and DESCOPE_PROJECT_ID to the personal key issuer and project"
        )
    return issuer


def _record_owner(bindings: dict[UUID, UUID], key_id: UUID, project_id: UUID) -> None:
    other = bindings.setdefault(key_id, project_id)
    if other != project_id:
        raise SystemExit(
            f"Key {key_id} has conflicting project bindings: {other} and {project_id}. Nothing was written."
        )


def _requested_keys(bound: Engine, active: dict[UUID, ActiveGatewayKey], revoked: dict[UUID, UUID]) -> dict[UUID, UUID]:
    with bound.connect() as connection:
        legacy = connection.execute(
            select(Project.id, Project.gateway_request_id, Project.archived_at, Project.deleted_at).where(
                Project.gateway_key_id.is_(None), Project.gateway_request_id.is_not(None)
            )
        ).all()
    requested: dict[UUID, UUID] = {}
    for project_id, request_id, archived_at, deleted_at in legacy:
        if request_id is None:
            continue
        status, key_id = gateway().request_status(request_id)
        if status == KeyRequestStatus.APPROVED and key_id is not None:
            runnable = archived_at is None and deleted_at is None
            if runnable and key_id not in active and revoked.get(key_id) != project_id:
                raise SystemExit(f"Prepare approved key {key_id} for project {project_id} before importing.")
            _record_owner(requested, key_id, project_id)
    return requested


def _project_owned(
    connection: Connection,
    listed: tuple[ActiveGatewayKey, ...],
    requested: dict[UUID, UUID],
    counts: Counts,
    issuer: str | None,
    service_ids: set[UUID],
) -> list[ActiveGatewayKey]:
    ids = [key.id for key in listed]
    known: dict[UUID, UUID] = {}
    named = select(Project.gateway_key_id, Project.id).where(Project.gateway_key_id.in_(ids))
    stored_owner = select(ProjectKey.id, ProjectKey.project_id).where(
        ProjectKey.id.in_(ids),
        (ProjectKey.kind == ProjectKeyKind.PROJECT)
        | ProjectKey.id.in_(key.id for key in listed if key.owner_kind == "personal"),
    )
    for query in (named, stored_owner):
        for key_id, owner in connection.execute(query):
            if key_id is not None:
                _record_owner(known, key_id, owner)
    owned: list[ActiveGatewayKey] = []
    personal_projects = set(
        connection.scalars(
            select(Project.id).where(Project.id.in_(key.project_id for key in listed if key.owner_kind == "personal"))
        )
    )
    for key in listed:
        if key.id in requested:
            _record_owner(known, key.id, requested[key.id])
        if key.owner_kind == "personal" and key.id in known:
            _record_owner(known, key.id, key.project_id)
            if key.owner_issuer != issuer:
                raise SystemExit(f"Key {key.id} is stored with another owner. Nothing was written.")
        if key.owner_kind == "service" and key.id in known and known[key.id] != key.project_id:
            raise SystemExit(f"Key {key.id} is named by another project. Nothing was written.")
        if key.owner_kind == "service" and key.id in known:
            owned.append(key)
        elif key.owner_kind == "service" and key.service_id is not None:
            if key.service_id not in service_ids:
                raise SystemExit(
                    f"Key {key.id} refers to an unregistered service {key.service_id}. Nothing was written."
                )
            owned.append(key)
        elif key.owner_kind == "personal" and key.project_id in personal_projects:
            if key.owner_issuer != issuer:
                if (key.owner_issuer or "").rstrip("/") == (issuer or "").rstrip("/"):
                    raise SystemExit(
                        f"Key {key.id}: owner issuer differs from Tracker by a trailing slash. Nothing was written."
                    )
                counts.skipped["other_issuer"] += 1
                continue
            if key.display_name is None or "description" not in key.model_fields_set:
                raise SystemExit("Personal keys need display_name and description from the Gateway export")
            owned.append(key)
        else:
            counts.skipped[key.owner_kind] += 1
    return owned


def _store_revocations(connection: Connection, revoked: dict[UUID, UUID]) -> int:
    version = time_ns() // 1_000
    imported = 0
    for batch in batched(sorted(revoked.items()), 1000):
        _ = connection.execute(
            update(Project).where(tuple_(Project.gateway_key_id, Project.id).in_(batch)).values(gateway_key_id=None)
        )
        result = connection.execute(
            update(ProjectKey)
            .where(
                tuple_(ProjectKey.id, ProjectKey.project_id).in_(batch),
                ProjectKey.issued_in_projects.is_not(True),
                ProjectKey.status != ProjectKeyStatus.REVOKED,
            )
            .values(
                status=ProjectKeyStatus.REVOKED,
                revision=ProjectKey.revision + 1,
                gateway_operation=GatewayKeyOperation.REVOKE,
                gateway_changed_at_us=version,
                gateway_sync_pending=True,
                gateway_previous_binding=None,
            )
            .returning(ProjectKey.id)
        )
        imported += len(result.all())
    return imported


def _store(
    connection: Connection,
    batch: list[ActiveGatewayKey],
    counts: Counts,
    requested: dict[UUID, UUID],
) -> None:
    owners = select(Project.id, Project.archived_at, Project.deleted_at).where(
        Project.id.in_({key.project_id for key in batch})
    )
    locked = connection.execute(owners.order_by(Project.id).with_for_update()).all()
    missing = {key.project_id for key in batch} - {row.id for row in locked}
    if missing:
        raise SystemExit(f"Missing Projects owners: {', '.join(map(str, sorted(missing)))}. Nothing was written.")
    deleted = {row.id for row in locked if row.deleted_at is not None}
    off_projects = deleted | {row.id for row in locked if row.archived_at is not None}
    now = datetime.now(UTC)
    version = time_ns() // 1_000
    counts.off += sum(key.project_id in off_projects for key in batch)
    counts.incoming_disabled += sum(key.owner_kind == "personal" and key.owner_enabled is False for key in batch)
    root_ids = set(
        connection.scalars(select(Project.gateway_key_id).where(Project.gateway_key_id.in_(key.id for key in batch)))
    )
    root_ids.update(
        connection.scalars(
            select(ProjectKey.id).where(
                ProjectKey.id.in_(key.id for key in batch), ProjectKey.kind == ProjectKeyKind.PROJECT
            )
        )
    )
    root_ids.update(key.id for key in batch if requested.get(key.id) == key.project_id)
    kinds = {
        key.id: ProjectKeyKind.PERSONAL
        if key.owner_kind == "personal"
        else ProjectKeyKind.PROJECT
        if key.id in root_ids
        else ProjectKeyKind.SERVICE
        for key in batch
    }
    insert = sqlite_insert if connection.dialect.name == "sqlite" else pg_insert
    rows = insert(ProjectKey).values(
        [
            key.model_dump(include={"id", "project_id", "verifier_hash", "created_at"})
            | {
                "status": ProjectKeyStatus.REVOKED if key.project_id in deleted else key.status,
                "gateway_sync_pending": True,
                "gateway_changed_at_us": version,
                "gateway_operation": (
                    GatewayKeyOperation.REVOKE
                    if key.project_id in deleted
                    else GatewayKeyOperation.ARCHIVE
                    if key.project_id in off_projects or key.owner_enabled is False
                    else GatewayKeyOperation.ACTIVATE
                ),
                "kind": kinds[key.id],
                "issued_in_projects": False,
                "service_id": key.service_id if kinds[key.id] == ProjectKeyKind.SERVICE else None,
                "root_service_id": key.service_id if kinds[key.id] == ProjectKeyKind.PROJECT else None,
                "owner_issuer": key.owner_issuer if key.owner_kind == "personal" else None,
                "owner_subject": key.owner_subject if key.owner_kind == "personal" else None,
                "suspended_at": now if key.owner_kind == "personal" and key.owner_enabled is False else None,
                "display_name": key.display_name,
                "description": key.description,
            }
            for key in batch
        ]
    )
    inserted = set(
        connection.scalars(rows.on_conflict_do_nothing(index_elements=[ProjectKey.id]).returning(ProjectKey.id))
    )
    counts.written += len(inserted)
    by_id = {key.id: key for key in batch}
    stored = connection.execute(
        select(
            ProjectKey.id,
            ProjectKey.project_id,
            ProjectKey.verifier_hash,
            ProjectKey.kind,
            ProjectKey.owner_issuer,
            ProjectKey.owner_subject,
            ProjectKey.suspended_at,
            ProjectKey.display_name,
            ProjectKey.description,
            ProjectKey.created_at,
            ProjectKey.status,
            ProjectKey.gateway_changed_at_us,
            ProjectKey.gateway_operation,
            ProjectKey.gateway_sync_pending,
            ProjectKey.revision,
            ProjectKey.service_id,
            ProjectKey.root_service_id,
        )
        .where(ProjectKey.id.in_(by_id.keys()))
        .order_by(ProjectKey.id)
        .with_for_update()
    )
    for row in stored:
        key = by_id[row.id]
        if (row.project_id, row.verifier_hash) != (key.project_id, key.verifier_hash):
            raise SystemExit(f"Key {row.id} is stored with another project or verifier. Nothing was written.")
        personal = key.owner_kind == "personal"
        expected = kinds[key.id]
        root_service = key.service_id if expected == ProjectKeyKind.PROJECT else None
        if row.service_id != (key.service_id if expected == ProjectKeyKind.SERVICE else None):
            raise SystemExit(f"Key {row.id} is stored with another service. Nothing was written.")
        if row.root_service_id not in (None, root_service):
            raise SystemExit(f"Key {row.id} is stored with another owner. Nothing was written.")
        if row.kind != expected or (
            personal and (row.owner_subject != key.owner_subject or row.owner_issuer not in (None, key.owner_issuer))
        ):
            raise SystemExit(f"Key {row.id} is stored with another owner. Nothing was written.")
        if (
            row.status == ProjectKeyStatus.REVOKED
            and row.gateway_operation == GatewayKeyOperation.REVOKE
            and not row.gateway_sync_pending
        ):
            continue
        suspended = row.suspended_at is not None
        if personal and key.owner_enabled and suspended and key.project_id not in off_projects:
            if row.owner_issuer is not None or row.status != ProjectKeyStatus.ACTIVE:
                raise SystemExit(
                    f"Key {row.id} is suspended in Projects but Gateway reports an enabled owner. "
                    "Reconcile through Tracker before retrying. Nothing was written."
                )
            counts.suspended_repairs.append(row.id)
        if row.id not in inserted:
            changes: dict[str, str | datetime | bool | int | UUID] = {}
            if row.root_service_id is None and root_service is not None:
                changes["root_service_id"] = root_service
            if personal and row.owner_issuer is None and key.owner_issuer is not None:
                changes["owner_issuer"] = key.owner_issuer
            for field in ("display_name", "description"):
                if getattr(row, field) is None and (label := getattr(key, field)) is not None:
                    changes[field] = label
            if row.status == ProjectKeyStatus.ACTIVE:
                created_at = row.created_at if row.created_at.tzinfo else row.created_at.replace(tzinfo=UTC)
                if personal and created_at != key.created_at:
                    changes["created_at"] = key.created_at
                    counts.timestamp_repairs += 1
                if personal and key.owner_enabled is False and not suspended:
                    changes.update(suspended_at=now, revision=row.revision + 1)
                    suspended = True
                if (personal and row.gateway_changed_at_us is None) or changes.keys() & {
                    "suspended_at",
                    "root_service_id",
                    "owner_issuer",
                }:
                    changes.update(
                        gateway_sync_pending=True,
                        gateway_changed_at_us=max(version, (row.gateway_changed_at_us or 0) + 1),
                        gateway_operation=(
                            GatewayKeyOperation.REVOKE
                            if key.project_id in deleted
                            else GatewayKeyOperation.ARCHIVE
                            if key.project_id in off_projects or suspended
                            else GatewayKeyOperation.ACTIVATE
                        ),
                    )
            if changes:
                _ = connection.execute(update(ProjectKey).where(ProjectKey.id == row.id).values(**changes))
                counts.updated += 1
            else:
                counts.unchanged += 1
        counts.stored_suspended += suspended
        if key.project_id not in off_projects and not suspended:
            counts.eligible.add(row.id)
        if (
            expected == ProjectKeyKind.PROJECT
            and row.status == ProjectKeyStatus.ACTIVE
            and key.project_id not in deleted
        ):
            _ = connection.execute(
                update(Project)
                .where(Project.id == key.project_id, Project.gateway_key_id.is_(None))
                .values(gateway_key_id=key.id)
            )


if __name__ == "__main__":
    main()
