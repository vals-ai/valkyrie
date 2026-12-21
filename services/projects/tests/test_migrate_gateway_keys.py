import json
from unittest.mock import Mock
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from uuid import UUID, uuid4

import httpx
from fastapi import BackgroundTasks, HTTPException
from httpx import Client as real_client
import pytest
from pydantic import ValidationError
from alembic import command
from alembic.config import Config
from projects import gateway as gateway_module
from projects import key_sync, main, migrate_gateway_keys
from projects.gateway import KeyRequestStatus
from projects.gateway import gateway as gateway_client
from projects.database import engine
from projects.schemas import (
    ActiveGatewayKey,
    KeyRevision,
    OwnerInOrg,
    OwnerRevision,
    PersonalKeyRequest,
    ServiceKeyRequest,
)
from projects.models import (
    GatewayKeyOperation,
    LimitRequestStatus,
    Project,
    ProjectKey,
    ProjectKeyRequest,
    ProjectKeyStatus,
    Service,
    SpendType,
)
from sqlalchemy import insert, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from fastapi.testclient import TestClient
from tests.conftest import TOKEN, postgres_url

KEY_ID = UUID(int=41)
SECOND_KEY_ID = UUID(int=42)
ARCHIVED_KEY_ID = UUID(int=43)
PROJECT_ID = UUID(int=53)
SECOND_PROJECT_ID = UUID(int=55)
PERSONAL_KEY_ID = UUID(int=44)
OTHER_SERVICE_KEY_ID = UUID(int=45)
ARCHIVED_PROJECT_ID = UUID(int=54)
PERSONAL_PROJECT_ID = UUID(int=56)
LEGACY_PROJECT_ID = UUID(int=57)
LEGACY_KEY_ID = UUID(int=46)
FIRST_HASH = sha256(b"first-fixture-key").hexdigest()
SECOND_HASH = sha256(b"second-fixture-key").hexdigest()
ARCHIVED_HASH = sha256(b"archived-fixture-key").hexdigest()
CREATED_AT = "2026-01-01T00:00:00Z"


def _record(
    key_id: UUID, verifier_hash: str, project_id: UUID = PROJECT_ID, owner_kind: str = "service"
) -> dict[str, str | bool | None]:
    return {
        "id": str(key_id),
        "project_id": str(project_id),
        "verifier_hash": verifier_hash,
        "status": "active",
        "created_at": CREATED_AT,
        "key_limit_period": None,
        "key_limit_usd": None,
        "owner_kind": owner_kind,
        "owner_subject": "person@vals.ai" if owner_kind == "personal" else None,
        "service_id": None,
    }


def _project(project_id: UUID, key_id: UUID | None, archived: bool = False) -> Project:
    now = datetime.now(UTC)
    return Project(
        id=project_id,
        org_id=project_id,
        handle=f"p-{project_id.int}",
        name=f"P {project_id.int}",
        spend_type=SpendType.INTERNAL,
        extra_tags={},
        gateway_key_id=key_id,
        created_at=now,
        archived_at=now if archived else None,
    )


@dataclass
class Gateway:
    records: list[dict[str, str | bool | None]] = field(default_factory=list[dict[str, str | bool | None]])
    status: int = 200
    reads: list[httpx.Request] = field(default_factory=list[httpx.Request])
    body: object = None
    requests: dict[str, dict[str, str]] = field(default_factory=dict[str, dict[str, str]])
    services: list[dict[str, str]] = field(default_factory=list[dict[str, str]])
    accept_activation: bool = False

    def respond(self, request: httpx.Request) -> httpx.Response:
        if self.accept_activation and request.method == "PUT":
            assert request.url.path.startswith("/admin/managed-auth/machine/projects/")
            assert request.headers["Authorization"] == "Bearer project-test-key"
            return httpx.Response(204)
        assert request.method == "GET"
        if request.url.path.startswith("/admin/managed-auth/machine/requests/"):
            assert request.headers["Authorization"] == "Bearer machine-test-key"
            return httpx.Response(200, json=self.requests[request.url.path.rsplit("/", 1)[-1]])
        if request.url.path == "/admin/managed-auth/machine/services":
            assert request.headers["Authorization"] == "Bearer project-test-key"
            return httpx.Response(200, json=self.services)
        if request.url.path == "/admin/managed-auth/machine/keys/revoked":
            return httpx.Response(200, json={})
        assert request.url.path == "/admin/managed-auth/machine/keys"
        assert request.url.params == httpx.QueryParams(project_environment="dev")
        assert request.headers["Authorization"] == "Bearer project-test-key"
        self.reads.append(request)
        if self.status != 200:
            return httpx.Response(self.status, json={"detail": "Not Found"})
        return httpx.Response(200, json=self.records if self.body is None else self.body)


@pytest.fixture
def gateway(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Gateway]:
    engine.cache_clear()
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path / 'projects.sqlite3'}")
    monkeypatch.setenv("VALKYRIE_STAGE", "dev")
    monkeypatch.setenv("MODEL_GATEWAY_URL", "http://gateway.test")
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "project-test-key")
    monkeypatch.setenv("PROJECTS_PERSONAL_KEY_ISSUER", "https://issuer.example/descope-test")
    monkeypatch.setenv("DESCOPE_PROJECT_ID", "descope-test")
    monkeypatch.delenv("MODEL_GATEWAY_MACHINE_API_KEY", raising=False)
    command.upgrade(Config(str(Path(__file__).parents[1] / "alembic.ini")), "head")
    with Session(engine()) as session, session.begin():
        session.add_all([_project(PROJECT_ID, KEY_ID), _project(SECOND_PROJECT_ID, SECOND_KEY_ID)])
    fake = Gateway([_record(KEY_ID, FIRST_HASH), _record(SECOND_KEY_ID, SECOND_HASH, SECOND_PROJECT_ID)])
    client = httpx.Client

    def fixture_client(*, base_url: str, headers: dict[str, str], timeout: httpx.Timeout) -> httpx.Client:
        return client(base_url=base_url, headers=headers, timeout=timeout, transport=httpx.MockTransport(fake.respond))

    gateway_module.registry_gateway.cache_clear()
    gateway_client.cache_clear()
    try:
        with monkeypatch.context() as patch:
            patch.setattr(httpx, "Client", fixture_client)
            yield fake
    finally:
        gateway_module.registry_gateway.cache_clear()
        gateway_client.cache_clear()
        engine().dispose()
        engine.cache_clear()


def _stored() -> list[tuple[UUID, str, str, UUID, datetime]]:
    with engine().connect() as connection:
        rows = connection.execute(
            select(
                ProjectKey.id, ProjectKey.verifier_hash, ProjectKey.status, ProjectKey.project_id, ProjectKey.created_at
            ).order_by(ProjectKey.id)
        ).all()
    return [(row.id, row.verifier_hash, row.status, row.project_id, row.created_at.replace(tzinfo=UTC)) for row in rows]


@pytest.mark.description("A stage that shares its Gateway environment with another stage refuses the import unread.")
def test_shared_gateway_environment_is_refused(gateway: Gateway, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VALKYRIE_STAGE", "smith")

    with pytest.raises(SystemExit, match="Gateway environment prod is shared with another stage"):
        migrate_gateway_keys.main()

    assert gateway.reads == []
    assert _stored() == []


@pytest.mark.description("The job refuses a Gateway list that repeats a key ID and writes nothing.")
def test_duplicate_key_ids_are_refused(gateway: Gateway) -> None:
    gateway.records.append(_record(KEY_ID, FIRST_HASH))

    with pytest.raises(SystemExit, match="Gateway returned duplicate key IDs"):
        migrate_gateway_keys.main()

    assert _stored() == []


@pytest.mark.description("A failed Gateway export stops the import without writing keys.")
def test_gateway_404_writes_nothing(gateway: Gateway) -> None:
    gateway.status = 404

    with pytest.raises(httpx.HTTPStatusError):
        migrate_gateway_keys.main()

    assert _stored() == []


@pytest.mark.description("A stored key of an archived project stays out of parity, whether exported or not.")
def test_archived_project_keys_do_not_break_the_count(gateway: Gateway) -> None:
    with Session(engine()) as session, session.begin():
        session.add(_project(ARCHIVED_PROJECT_ID, None, archived=True))
    _seed(ARCHIVED_KEY_ID, ARCHIVED_HASH, ProjectKeyStatus.ACTIVE, ARCHIVED_PROJECT_ID)
    gateway.records.append(_record(ARCHIVED_KEY_ID, ARCHIVED_HASH, ARCHIVED_PROJECT_ID))
    migrate_gateway_keys.main()

    before = _stored()
    assert [row[0] for row in before] == [KEY_ID, SECOND_KEY_ID, ARCHIVED_KEY_ID]
    gateway.records.pop()
    migrate_gateway_keys.main()
    assert _stored() == before


@pytest.mark.description("An imported issuer must match Tracker exactly, including a trailing slash.")
@pytest.mark.parametrize("configured, exported", [("", "/"), ("/", "/")])
def test_exact_imported_issuer(
    gateway: Gateway, monkeypatch: pytest.MonkeyPatch, configured: str, exported: str
) -> None:
    issuer = "https://issuer.example/descope-test"
    monkeypatch.setenv("PROJECTS_PERSONAL_KEY_ISSUER", issuer + configured)
    gateway.records.append(
        _record(PERSONAL_KEY_ID, sha256(b"personal").hexdigest(), owner_kind="personal")
        | {"owner_issuer": issuer + exported, "owner_enabled": True, "display_name": "owner", "description": None}
    )
    if configured != exported:
        with pytest.raises(SystemExit, match="issuer.*trailing slash"):
            migrate_gateway_keys.main()
        assert not _stored()
    else:
        migrate_gateway_keys.main()
        with Session(engine()) as session:
            assert session.get_one(ProjectKey, PERSONAL_KEY_ID).owner_issuer == issuer + exported


@pytest.mark.description("Reimport repairs personal issuer and mint time without overwriting Projects labels.")
def test_personal_key_reimport_repairs_metadata(gateway: Gateway, capsys: pytest.CaptureFixture[str]) -> None:
    issuer = "https://issuer.example/descope-test"
    with Session(engine()) as session, session.begin():
        session.add(_project(PERSONAL_PROJECT_ID, None))
    personal = _record(PERSONAL_KEY_ID, sha256(b"personal").hexdigest(), PERSONAL_PROJECT_ID, "personal") | {
        "owner_issuer": issuer,
        "owner_enabled": True,
        "display_name": "Gateway label",
        "description": "Gateway description",
    }
    gateway.records.append(personal)
    gateway.records.append(_record(OTHER_SERVICE_KEY_ID, sha256(b"other-service").hexdigest()))
    migrate_gateway_keys.main()
    assert "Skipped service keys not owned by a project: 1" in capsys.readouterr().out.splitlines()

    with Session(engine()) as session, session.begin():
        stored = session.get_one(ProjectKey, PERSONAL_KEY_ID)
        stored.created_at = datetime(2026, 2, 1, tzinfo=UTC)
        stored.owner_issuer = None
        stored.display_name = "Projects label"
        stored.gateway_sync_pending = False
    migrate_gateway_keys.main()
    assert "Existing key timestamps repaired: 1" in capsys.readouterr().out.splitlines()
    with Session(engine()) as session:
        stored = session.get_one(ProjectKey, PERSONAL_KEY_ID)
        assert stored.owner_issuer == issuer
        assert stored.display_name == "Projects label"
        assert stored.created_at.replace(tzinfo=UTC) == datetime.fromisoformat(CREATED_AT)
        assert stored.gateway_sync_pending and stored.gateway_operation == GatewayKeyOperation.ACTIVATE
        assert session.get(ProjectKey, OTHER_SERVICE_KEY_ID) is None
        assert session.get_one(Project, PERSONAL_PROJECT_ID).gateway_key_id is None

    personal["owner_issuer"] = "another-issuer"
    with pytest.raises(SystemExit, match="another owner"):
        migrate_gateway_keys.main()
    personal["owner_issuer"] = issuer
    with Session(engine()) as session, session.begin():
        session.get_one(ProjectKey, PERSONAL_KEY_ID).owner_issuer = "another-issuer"
    with pytest.raises(SystemExit, match="another owner"):
        migrate_gateway_keys.main()


def _seed(key_id: UUID, verifier_hash: str, status: ProjectKeyStatus, project_id: UUID = PROJECT_ID) -> None:
    with Session(engine()) as session, session.begin():
        session.add(
            ProjectKey(
                id=key_id,
                project_id=project_id,
                verifier_hash=verifier_hash,
                status=status,
                created_at=datetime.fromisoformat(CREATED_AT),
            )
        )


@pytest.mark.description("Import requires the personal key ownership columns.")
def test_import_requires_personal_key_metadata(gateway: Gateway) -> None:
    command.downgrade(Config(str(Path(__file__).parents[1] / "alembic.ini")), "0010")

    with pytest.raises(SystemExit, match="Migration 0015"):
        migrate_gateway_keys.main()

    assert gateway.reads == []


@pytest.mark.description("A stored key with a different verifier aborts the import without writing.")
def test_a_differing_stored_verifier_aborts_the_run(gateway: Gateway) -> None:
    _seed(KEY_ID, "f" * 64, ProjectKeyStatus.ACTIVE)
    before = _stored()

    with pytest.raises(SystemExit, match=f"Key {KEY_ID} is stored with another project or verifier"):
        migrate_gateway_keys.main()

    assert _stored() == before


@pytest.mark.description(
    "A key one project names but the Gateway lists under another project aborts the run, and nothing is written."
)
def test_a_key_named_by_another_project_aborts_the_run(gateway: Gateway) -> None:
    gateway.records[0] = _record(KEY_ID, FIRST_HASH, SECOND_PROJECT_ID)

    with pytest.raises(SystemExit, match=f"Key {KEY_ID} is named by another project"):
        migrate_gateway_keys.main()

    assert _stored() == []


@pytest.mark.description("A conflicting personal project binding aborts the import before issuer or project filtering.")
@pytest.mark.parametrize("binding", ["named", "requested", "stored"])
def test_conflicting_personal_project(gateway: Gateway, monkeypatch: pytest.MonkeyPatch, binding: str) -> None:
    record = _record(PERSONAL_KEY_ID, sha256(b"personal").hexdigest(), PROJECT_ID, "personal") | {
        "owner_issuer": "https://issuer.example/descope-test",
        "owner_enabled": True,
        "display_name": "person",
        "description": None,
    }
    gateway.records.append(record)
    if binding == "stored":
        migrate_gateway_keys.main()
        record["project_id"] = str(uuid4())
    else:
        with Session(engine()) as session, session.begin():
            if binding == "requested":
                monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
                project = _project(PERSONAL_PROJECT_ID, None)
                project.gateway_request_id = UUID(int=61)
                gateway.requests[str(project.gateway_request_id)] = {
                    "status": "approved",
                    "key_id": str(PERSONAL_KEY_ID),
                }
                session.add(project)
            else:
                session.add(_project(PERSONAL_PROJECT_ID, PERSONAL_KEY_ID))
                record["owner_issuer"] = "https://issuer.example/other"
    before = _stored()
    with pytest.raises(SystemExit, match=f"Key {PERSONAL_KEY_ID} has conflicting project bindings"):
        migrate_gateway_keys.main()
    assert _stored() == before


@pytest.mark.description(
    "Equal counts with different keys abort the run: nothing is inserted and a revoked key stays revoked."
)
def test_key_id_mismatch_rolls_back(gateway: Gateway) -> None:
    _seed(SECOND_KEY_ID, SECOND_HASH, ProjectKeyStatus.REVOKED, SECOND_PROJECT_ID)
    with Session(engine()) as session, session.begin():
        session.add(_project(LEGACY_PROJECT_ID, OTHER_SERVICE_KEY_ID))
    _seed(OTHER_SERVICE_KEY_ID, sha256(b"unlisted").hexdigest(), ProjectKeyStatus.ACTIVE, LEGACY_PROJECT_ID)

    with pytest.raises(
        SystemExit, match=f"Missing in Projects: {SECOND_KEY_ID}.*Missing in Gateway: {OTHER_SERVICE_KEY_ID}"
    ):
        migrate_gateway_keys.main()

    assert [(row[0], row[2]) for row in _stored()] == [(SECOND_KEY_ID, "revoked"), (OTHER_SERVICE_KEY_ID, "active")]


@pytest.mark.description("A Gateway reply that fails validation never prints a key secret.")
def test_a_bad_gateway_reply_hides_its_input(gateway: Gateway) -> None:
    gateway.body = {"secret": "mgwk_live_should_not_print"}

    with pytest.raises(ValidationError) as error:
        migrate_gateway_keys.main()

    assert "mgwk_" not in str(error.value)


@pytest.mark.description(
    "A key that only a project's approved Gateway request names is imported when it is listed for that project, "
    "and aborts the import when listed for another."
)
@pytest.mark.parametrize("same_project", [True, False])
def test_a_key_named_only_by_an_approved_request_is_imported(
    gateway: Gateway, monkeypatch: pytest.MonkeyPatch, same_project: bool
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", "machine-test-key")
    request_id = UUID(int=61)
    with Session(engine()) as session, session.begin():
        legacy = _project(LEGACY_PROJECT_ID, None)
        legacy.gateway_request_id = request_id
        session.add(legacy)
    gateway.requests[str(request_id)] = {"status": "approved", "key_id": str(LEGACY_KEY_ID)}
    listed_for = LEGACY_PROJECT_ID if same_project else SECOND_PROJECT_ID
    gateway.records.append(_record(LEGACY_KEY_ID, sha256(b"legacy").hexdigest(), listed_for))

    if not same_project:
        with pytest.raises(SystemExit, match="named by another project"):
            migrate_gateway_keys.main()
        assert _stored() == []
        return
    migrate_gateway_keys.main()
    assert LEGACY_KEY_ID in [row[0] for row in _stored()]


@pytest.mark.parametrize(
    ("status", "detail", "answer"),
    [
        (200, "", 200),
        (404, "Project policy not found", 200),
        (404, "Not Found", 503),
        (403, "Project belongs to another service", 503),
    ],
)
@pytest.mark.description("An imported key goes off, then resumes only if Gateway clears its archive mark.")
def test_unarchive_an_imported_key(
    gateway: Gateway, monkeypatch: pytest.MonkeyPatch, status: int, detail: str, answer: int
) -> None:
    with Session(engine()) as session, session.begin():
        session.add(_project(ARCHIVED_PROJECT_ID, ARCHIVED_KEY_ID, archived=True))
    gateway.records.append(_record(ARCHIVED_KEY_ID, ARCHIVED_HASH, ARCHIVED_PROJECT_ID))

    migrate_gateway_keys.main()

    with engine().connect() as connection:
        row = connection.execute(
            select(ProjectKey.status, ProjectKey.gateway_sync_pending).where(ProjectKey.id == ARCHIVED_KEY_ID)
        ).one()
    assert (row.status, row.gateway_sync_pending) == ("active", True)

    sent: list[str] = []

    def receive(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            sent.append(request.url.path.rsplit("/", 1)[-1])
            return httpx.Response(status, json={"detail": detail})
        sent.append(request.method)
        return httpx.Response(204)

    outbound = gateway_module.GatewayClient("http://gateway.test", "machine-test-key")
    monkeypatch.setattr(
        outbound, "_client", real_client(base_url="http://gateway.test", transport=httpx.MockTransport(receive))
    )
    monkeypatch.setattr(gateway_module, "gateway", lambda: outbound)
    monkeypatch.setattr(key_sync, "registry_gateway", lambda: outbound)
    key_sync.push_key_changes(engine(), ARCHIVED_PROJECT_ID)
    monkeypatch.setenv("PROJECT_SERVICE_TOKEN", "project-token")
    main.project_service_token.cache_clear()
    path = f"/orgs/{ARCHIVED_PROJECT_ID}/projects/{ARCHIVED_PROJECT_ID}/unarchive"

    unarchived = TestClient(main.app).post(path, headers=TOKEN)

    assert unarchived.status_code == answer
    assert sent == (["DELETE", "unarchive", "PUT"] if answer == 200 else ["DELETE", "unarchive"])

    with Session(engine()) as session:
        stored = session.get_one(Project, ARCHIVED_PROJECT_ID)
        assert (stored.archived_at is None) == (answer == 200)
        if answer == 503:
            assert session.get_one(ProjectKey, ARCHIVED_KEY_ID).gateway_operation == GatewayKeyOperation.ARCHIVE


@pytest.mark.description(
    "On PostgreSQL the import locks each owner project row, so a delete that is still open makes the import wait "
    "and the key is stored revoked once the delete commits."
)
def test_the_import_waits_for_an_open_delete_of_the_owner(gateway: Gateway, monkeypatch: pytest.MonkeyPatch) -> None:
    engine().dispose()
    engine.cache_clear()
    monkeypatch.setenv("DATABASE_URL", postgres_url())
    monkeypatch.setattr(migrate_gateway_keys, "gateway", lambda: Pending())
    project_id, key_id = uuid4(), uuid4()
    with engine().begin() as connection:
        assert connection.dialect.name == "postgresql"
    with Session(engine()) as session, session.begin():
        session.add(_project(project_id, key_id))
    gateway.records[:] = [_record(key_id, sha256(key_id.bytes).hexdigest(), project_id)]

    with engine().connect() as holder:
        _ = holder.execute(text("UPDATE project SET deleted_at = now() WHERE id = :id"), {"id": project_id})
        with ThreadPoolExecutor(max_workers=1) as workers:
            importing = workers.submit(migrate_gateway_keys.main)
            done_while_held = _settled(importing)
            holder.commit()
            importing.result(timeout=10)

    with engine().connect() as connection:
        row = connection.execute(
            select(ProjectKey.status, ProjectKey.gateway_sync_pending).where(ProjectKey.id == key_id)
        ).one()
    assert (done_while_held, row.status, row.gateway_sync_pending) == (False, "revoked", True)


class Pending:
    def request_status(self, request_id: UUID) -> tuple[KeyRequestStatus, None]:
        return KeyRequestStatus.PENDING, None


def _settled(future: "Future[None]") -> bool:
    try:
        future.result(timeout=1)
    except TimeoutError:
        return False
    return True


@pytest.mark.description(
    "A key the project service already stores keeps its own created_at: the import only inserts keys it adds, "
    "and a second run writes nothing."
)
def test_the_import_keeps_a_stored_keys_mint_time(gateway: Gateway, capsys: pytest.CaptureFixture[str]) -> None:
    minted = datetime(2026, 11, 1, 12, tzinfo=UTC)
    with Session(engine()) as session, session.begin():
        session.add(
            ProjectKey(
                id=KEY_ID,
                project_id=PROJECT_ID,
                verifier_hash=FIRST_HASH,
                status=ProjectKeyStatus.ACTIVE,
                created_at=minted,
            )
        )

    migrate_gateway_keys.main()
    migrate_gateway_keys.main()

    assert _stored() == [
        (KEY_ID, FIRST_HASH, "active", PROJECT_ID, minted),
        (SECOND_KEY_ID, SECOND_HASH, "active", SECOND_PROJECT_ID, datetime.fromisoformat(CREATED_AT)),
    ]
    inserts = [line for line in capsys.readouterr().out.splitlines() if line.startswith("Keys inserted:")]
    assert inserts == ["Keys inserted: 1", "Keys inserted: 0"]


@pytest.mark.description(
    "A listed key of a deleted project whose verifier is already stored under another key ID stops the import, "
    "and nothing is written."
)
def test_a_verifier_stored_under_another_key_id_stops_the_import(gateway: Gateway) -> None:
    other = uuid4()
    with Session(engine()) as session, session.begin():
        session.add(_project(ARCHIVED_PROJECT_ID, other))
        session.get_one(Project, ARCHIVED_PROJECT_ID).deleted_at = datetime.now(UTC)
    gateway.records.append(_record(other, FIRST_HASH, ARCHIVED_PROJECT_ID))

    with pytest.raises(IntegrityError):
        migrate_gateway_keys.main()

    assert _stored() == []


@pytest.mark.description("An import that would bind a key to an unapproved or foreign request rolls back.")
@pytest.mark.parametrize(
    ("status", "project_id"),
    [
        (LimitRequestStatus.PENDING, PROJECT_ID),
        (LimitRequestStatus.DENIED, PROJECT_ID),
        (LimitRequestStatus.APPROVED, SECOND_PROJECT_ID),
    ],
)
def test_import_refuses_a_conflicting_key_request(
    gateway: Gateway, status: LimitRequestStatus, project_id: UUID
) -> None:
    with Session(engine()) as session, session.begin():
        session.add(
            ProjectKeyRequest(
                id=KEY_ID,
                project_id=project_id,
                limit_dollars=10,
                reason="run",
                status=status,
                created_at=datetime.now(UTC),
            )
        )

    with pytest.raises(RuntimeError, match=str(KEY_ID)):
        migrate_gateway_keys.main()

    assert _stored() == []


@pytest.mark.description("A named binding that contradicts stored ownership aborts with the conflicting key ID.")
def test_independent_ownership_sources_cannot_hide_a_collision(gateway: Gateway) -> None:
    _seed(KEY_ID, FIRST_HASH, ProjectKeyStatus.ACTIVE, SECOND_PROJECT_ID)
    before = _stored()
    with pytest.raises(SystemExit, match=f"Key {KEY_ID} has conflicting project bindings"):
        migrate_gateway_keys.main()

    assert _stored() == before


@pytest.mark.description("A late export cannot rebind the revoked root of an archived project.")
def test_revoke_after_export_keeps_root_unbound(gateway: Gateway, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    migrate_gateway_keys.main()
    with Session(engine()) as session, session.begin():
        session.get_one(Project, PROJECT_ID).archived_at = datetime.now(UTC)
    listing = migrate_gateway_keys.get_active_gateway_keys

    def list_then_revoke() -> list[ActiveGatewayKey]:
        keys = listing()
        monkeypatch.setattr(gateway_module.GatewayClient, "deactivate_key", Mock(side_effect=httpx.ReadError("lost")))
        with pytest.raises(HTTPException) as pending:
            main.revoke_project_key(PROJECT_ID, PROJECT_ID, KEY_ID, engine())
        assert pending.value.status_code == 503
        return keys

    monkeypatch.setattr(migrate_gateway_keys, "get_active_gateway_keys", list_then_revoke)
    migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get_one(Project, PROJECT_ID).gateway_key_id is None
        key = session.get_one(ProjectKey, KEY_ID)
        assert key.gateway_sync_pending
        assert (key.status, key.gateway_operation) == (
            ProjectKeyStatus.REVOKED,
            GatewayKeyOperation.REVOKE,
        )


@pytest.mark.description("Reimport suspends a disabled owner until Projects confirms the owner has returned.")
@pytest.mark.parametrize("version", [None, 9_000_000_000_000_000])
def test_reimport_disabled_owner(gateway: Gateway, version: int | None) -> None:
    issuer = "https://issuer.example/descope-test"
    record = _record(PERSONAL_KEY_ID, sha256(b"person").hexdigest(), owner_kind="personal") | {
        "owner_issuer": issuer,
        "owner_enabled": True,
        "display_name": "person",
        "description": "original",
    }
    gateway.records.append(record)
    migrate_gateway_keys.main()
    with Session(engine()) as session, session.begin():
        key = session.get_one(ProjectKey, PERSONAL_KEY_ID)
        key.gateway_changed_at_us = version
        key.gateway_sync_pending = False
        revision = key.revision
    record["owner_enabled"] = False
    migrate_gateway_keys.main()
    record["owner_enabled"] = True
    gateway.records[0]["description"] = "changed"
    with pytest.raises(SystemExit, match=f"Key {PERSONAL_KEY_ID} is suspended"):
        migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get_one(ProjectKey, KEY_ID).description is None
        key = session.get_one(ProjectKey, PERSONAL_KEY_ID)
        assert key.suspended_at and key.revision == revision + 1
        assert key.gateway_sync_pending and key.gateway_operation == GatewayKeyOperation.ARCHIVE
        assert key.gateway_changed_at_us and key.gateway_changed_at_us > (version or 0)
    main.mark_personal_key_owner_verified(
        OwnerInOrg(
            owner_subject="person@vals.ai",
            owner_issuer=issuer,
            org_id=PROJECT_ID,
            observed_at=datetime.now(UTC),
        ),
        engine(),
        BackgroundTasks(),
    )
    with Session(engine()) as session:
        key = session.get_one(ProjectKey, PERSONAL_KEY_ID)
        assert key.suspended_at is None and key.gateway_operation == GatewayKeyOperation.ACTIVATE
        assert key.verifier_hash == record["verifier_hash"]
    migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get_one(ProjectKey, KEY_ID).description == "changed"


@pytest.mark.description("A missing active personal import aborts even when no personal records remain.")
@pytest.mark.parametrize("enabled", [True, False])
def test_missing_personal_import(gateway: Gateway, enabled: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    migrate_gateway_keys.main()
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    gateway.accept_activation = True
    main.push_key_changes(engine())
    owner = "local-owner"
    issuer = "https://issuer.example/descope-test"
    local = main.request_personal_key(
        PROJECT_ID,
        PROJECT_ID,
        PersonalKeyRequest(owner_issuer=issuer, owner_subject=owner, display_name="person", description="local"),
        engine(),
    )
    main.collect_personal_key(
        PROJECT_ID,
        PROJECT_ID,
        local.id,
        OwnerRevision(owner_issuer=issuer, owner_subject=owner, expected_revision=1),
        engine(),
        BackgroundTasks(),
    )
    gateway.records.append(
        _record(PERSONAL_KEY_ID, sha256(b"person").hexdigest(), owner_kind="personal")
        | {
            "owner_issuer": "https://issuer.example/descope-test",
            "owner_enabled": enabled,
            "display_name": "person",
            "description": None,
        }
    )
    migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get_one(ProjectKey, local.id).issued_in_projects is True
        assert session.get_one(ProjectKey, PERSONAL_KEY_ID).issued_in_projects is False
    with engine().connect() as connection:
        before = connection.execute(select(ProjectKey.__table__).order_by(ProjectKey.id)).all()
    gateway.records.pop()
    if enabled:
        with pytest.raises(SystemExit, match=f"Missing in Gateway: {PERSONAL_KEY_ID}"):
            migrate_gateway_keys.main()
    else:
        migrate_gateway_keys.main()
    with engine().connect() as connection:
        assert before == connection.execute(select(ProjectKey.__table__).order_by(ProjectKey.id)).all()


@pytest.mark.description(
    "An unlabeled personal key blocks import only when it belongs to this issuer and a known project."
)
@pytest.mark.parametrize("scope", ["other issuer", "unknown project", "eligible"])
def test_unlabeled_personal_key_scope(gateway: Gateway, scope: str) -> None:
    project = uuid4() if scope == "unknown project" else PROJECT_ID
    issuer = {
        "other issuer": "foreign",
        "unknown project": "https://issuer.example/descope-test/",
        "eligible": "https://issuer.example/descope-test",
    }[scope]
    gateway.records.append(
        _record(PERSONAL_KEY_ID, sha256(PERSONAL_KEY_ID.bytes).hexdigest(), project, "personal")
        | {"owner_issuer": issuer, "owner_enabled": True}
    )
    if scope == "eligible":
        with pytest.raises(SystemExit, match="display_name and description"):
            migrate_gateway_keys.main()
        assert not _stored()
    else:
        migrate_gateway_keys.main()
        with Session(engine()) as session:
            assert set(session.scalars(select(ProjectKey.id))) == {KEY_ID, SECOND_KEY_ID}


@pytest.mark.description("Service import requires the legacy key without requiring an independent collection.")
def test_registered_service_keys_keep_their_owner(gateway: Gateway, monkeypatch: pytest.MonkeyPatch) -> None:
    service_id = UUID(int=99)
    key_hash = sha256(b"legacy-service-secret").hexdigest()
    gateway.records.append(
        _record(OTHER_SERVICE_KEY_ID, key_hash)
        | {"service_id": str(service_id), "display_name": "runner", "description": "nightly"}
    )
    with Session(engine()) as session, session.begin():
        session.add(Service(id=service_id, name="runner", created_by_subject="import", created_at=datetime.now(UTC)))

    with pytest.raises(SystemExit, match="unregistered service"):
        migrate_gateway_keys.main()
    assert _stored() == []
    gateway.services.append({"id": str(service_id), "name": "runner"})
    migrate_gateway_keys.main()
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    gateway.accept_activation = True
    main.push_key_changes(engine())
    independent = main.request_service_key(
        PROJECT_ID,
        PROJECT_ID,
        ServiceKeyRequest(service_id=service_id, display_name="runner", description="nightly"),
        engine(),
    )
    main.collect_service_key(
        PROJECT_ID, PROJECT_ID, independent.id, KeyRevision(expected_revision=1), engine(), BackgroundTasks()
    )
    main.push_key_changes(engine(), PROJECT_ID)
    main.rotate_service_key(
        PROJECT_ID, PROJECT_ID, independent.id, KeyRevision(expected_revision=2), engine(), BackgroundTasks()
    )
    migrate_gateway_keys.main()

    gateway.records.pop()
    main.rotate_service_key(
        PROJECT_ID, PROJECT_ID, OTHER_SERVICE_KEY_ID, KeyRevision(expected_revision=1), engine(), BackgroundTasks()
    )
    main.push_key_changes(engine(), PROJECT_ID)
    with Session(engine()) as session:
        imported = session.get_one(ProjectKey, OTHER_SERVICE_KEY_ID)
        local = session.get_one(ProjectKey, independent.id)
        assert (imported.revision, local.revision) == (2, 3)
        assert imported.issued_in_projects is False and local.issued_in_projects is True
    with pytest.raises(SystemExit, match=f"Missing in Gateway: {OTHER_SERVICE_KEY_ID}"):
        migrate_gateway_keys.main()
    with Session(engine()) as session, session.begin():
        session.get_one(ProjectKey, OTHER_SERVICE_KEY_ID).status = ProjectKeyStatus.REVOKED
    migrate_gateway_keys.main()
    with pytest.raises(RuntimeError, match="erase key origins"):
        command.downgrade(Config(str(Path(__file__).parents[1] / "alembic.ini")), "0018")


@pytest.mark.description("An older service at revision 2 stays unknown even if present in one export.")
def test_unknown_service_origin(gateway: Gateway) -> None:
    config = Config(str(Path(__file__).parents[1] / "alembic.ini"))
    command.downgrade(config, "0018")
    service_id = uuid4()
    key_hash = sha256(b"legacy").hexdigest()
    with engine().begin() as connection:
        connection.execute(
            insert(Service).values(
                id=service_id, name="runner", created_by_subject="admin", created_at=datetime.now(UTC)
            )
        )
        connection.execute(
            insert(ProjectKey).values(
                id=OTHER_SERVICE_KEY_ID,
                project_id=PROJECT_ID,
                kind="service",
                service_id=service_id,
                revision=2,
                verifier_hash=key_hash,
                status="active",
                created_at=datetime.now(UTC),
            )
        )
    with pytest.raises(SystemExit, match="0019"):
        migrate_gateway_keys.main()
    command.upgrade(config, "head")
    gateway.services.append({"id": str(service_id), "name": "runner"})
    gateway.records.append(_record(OTHER_SERVICE_KEY_ID, key_hash) | {"service_id": str(service_id)})
    migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get_one(ProjectKey, OTHER_SERVICE_KEY_ID).issued_in_projects is None
    gateway.records.pop()
    with pytest.raises(SystemExit, match=f"Missing in Gateway: {OTHER_SERVICE_KEY_ID}"):
        migrate_gateway_keys.main()


@pytest.mark.description("Reimport restores the original root's service on a newer activation without registering it.")
def test_original_root_service(gateway: Gateway, monkeypatch: pytest.MonkeyPatch) -> None:
    migrate_gateway_keys.main()
    with Session(engine()) as session, session.begin():
        root = session.get_one(ProjectKey, KEY_ID)
        version = root.gateway_changed_at_us
        root.gateway_sync_pending = False
    service = str(uuid4())
    record = next(record for record in gateway.records if record["id"] == str(KEY_ID))
    record["service_id"] = service
    migrate_gateway_keys.main()
    sent: list[object] = []

    def receive(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.read())
        assert version is not None and body["changed_at_us"] > version
        sent.append(body.get("owner"))
        return httpx.Response(204)

    outbound = gateway_module.GatewayClient("http://gateway.test", "machine-test-key")
    monkeypatch.setattr(
        outbound, "_client", real_client(base_url="http://gateway.test", transport=httpx.MockTransport(receive))
    )
    monkeypatch.setattr(key_sync, "registry_gateway", lambda: outbound)
    key_sync.push_key_changes(engine(), key_ids={KEY_ID})
    assert sent == [{"kind": "service", "service_id": service}]
    record["service_id"] = str(uuid4())
    with pytest.raises(SystemExit, match="another owner"):
        migrate_gateway_keys.main()


@pytest.mark.description("Failed key parity rolls back the new service and credential together.")
def test_registry_and_keys_share_one_import(gateway: Gateway) -> None:
    migrate_gateway_keys.main()
    missing = gateway.records.pop()
    service_id = UUID(int=99)
    gateway.services.append({"id": str(service_id), "name": "runner"})
    gateway.records.append(
        _record(OTHER_SERVICE_KEY_ID, sha256(b"service").hexdigest()) | {"service_id": str(service_id)}
    )
    with pytest.raises(SystemExit, match=f"Missing in Gateway: {SECOND_KEY_ID}"):
        migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get(Service, service_id) is None
        assert session.get(ProjectKey, OTHER_SERVICE_KEY_ID) is None
    gateway.records.append(missing)
    migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get_one(Service, service_id).name == "runner"
        assert session.get_one(ProjectKey, OTHER_SERVICE_KEY_ID).service_id == service_id
    other = uuid4()
    gateway.services.append({"id": str(other), "name": "runner"})
    gateway.records[-2]["service_id"] = str(other)
    with pytest.raises(SystemExit, match="another service"):
        migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get(Service, other) is None
        assert session.get_one(ProjectKey, OTHER_SERVICE_KEY_ID).service_id == service_id


@pytest.mark.description("Mixed imports retain project keys, service owners, personal identities, labels and denials.")
def test_mixed_inventory(gateway: Gateway) -> None:
    service_id = UUID(int=99)
    gateway.services.append({"id": str(service_id), "name": "runner"})
    gateway.records[0] |= {
        "service_id": str(service_id),
        "owner_issuer": "https://issuer.example",
        "owner_enabled": True,
    }
    disabled_id = UUID(int=100)
    with Session(engine()) as session, session.begin():
        session.add(Service(id=service_id, name="runner", created_by_subject="import", created_at=datetime.now(UTC)))
    gateway.records.append(
        _record(OTHER_SERVICE_KEY_ID, sha256(b"service").hexdigest())
        | {"service_id": str(service_id), "display_name": "runner", "description": "batch"}
    )
    for key_id, enabled in ((PERSONAL_KEY_ID, True), (disabled_id, False)):
        gateway.records.append(
            _record(key_id, sha256(key_id.bytes).hexdigest(), owner_kind="personal")
            | {
                "owner_issuer": "https://issuer.example/descope-test",
                "owner_subject": str(key_id),
                "owner_enabled": enabled,
                "display_name": "user",
                "description": "interactive",
            }
        )

    migrate_gateway_keys.main()
    tables = (Service.__table__, ProjectKey.__table__, Project.__table__)
    with engine().connect() as connection:
        before = [connection.execute(select(table).order_by(*table.primary_key)).all() for table in tables]
    migrate_gateway_keys.main()
    with engine().connect() as connection:
        assert before == [connection.execute(select(table).order_by(*table.primary_key)).all() for table in tables]

    with Session(engine()) as session:
        assert session.get_one(Project, PROJECT_ID).gateway_key_id == KEY_ID
        for source in gateway.records:
            row = session.get_one(ProjectKey, UUID(str(source["id"])))
            assert str(row.project_id) == source["project_id"]
            assert row.verifier_hash == source["verifier_hash"]
            assert row.display_name == source.get("display_name")
            assert row.description == source.get("description")
            assert row.gateway_sync_pending and row.gateway_changed_at_us is not None
            assert (row.suspended_at is not None) == (row.id == disabled_id)
            expected = GatewayKeyOperation.ARCHIVE if row.id == disabled_id else GatewayKeyOperation.ACTIVATE
            assert row.gateway_operation == expected
            if row.id == KEY_ID:
                assert row.kind == "project" and row.root_service_id == service_id and row.service_id is None
            if row.id == OTHER_SERVICE_KEY_ID:
                assert row.kind == "service" and row.service_id == service_id
            if row.id in (PERSONAL_KEY_ID, disabled_id):
                assert row.kind == "personal" and row.owner_subject == source["owner_subject"]
                assert row.owner_issuer == source["owner_issuer"]


@pytest.mark.description("A suspended key can recover only its matching issuer, never access or cutover parity.")
@pytest.mark.parametrize("enabled", [True, False])
def test_suspended_key_missing_issuer(gateway: Gateway, enabled: bool) -> None:
    issuer = "https://issuer.example/descope-test"
    record = _record(PERSONAL_KEY_ID, sha256(b"person").hexdigest(), owner_kind="personal") | {
        "owner_issuer": issuer,
        "owner_enabled": False,
        "display_name": "person",
        "description": "original",
    }
    gateway.records.append(record)
    migrate_gateway_keys.main()
    with Session(engine()) as session, session.begin():
        key = session.get_one(ProjectKey, PERSONAL_KEY_ID)
        key.owner_issuer = None
        revision = key.revision
        suspended = key.suspended_at
    record["owner_enabled"] = enabled
    record["owner_subject"] = "other"
    with pytest.raises(SystemExit, match="another owner"):
        migrate_gateway_keys.main()
    with Session(engine()) as session:
        assert session.get_one(ProjectKey, PERSONAL_KEY_ID).owner_issuer is None
    record["owner_subject"] = "person@vals.ai"
    if enabled:
        with pytest.raises(SystemExit, match="Reconcile through Tracker"):
            migrate_gateway_keys.main()
    else:
        migrate_gateway_keys.main()
    with Session(engine()) as session:
        row = session.get_one(ProjectKey, PERSONAL_KEY_ID)
        assert row.owner_issuer == issuer and row.suspended_at == suspended and suspended is not None
        assert row.revision == revision and row.gateway_operation == GatewayKeyOperation.ARCHIVE
        assert row.gateway_sync_pending
    if enabled:
        with pytest.raises(SystemExit, match="is suspended"):
            migrate_gateway_keys.main()
