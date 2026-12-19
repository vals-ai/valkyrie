import datetime
import hashlib
from collections.abc import Iterator
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from projects import gateway as gateway_module
from projects import key_sync, main, models
from projects.models import Project
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from tests.conftest import ORG, ROUTER_BENCH, TOKEN
from tests.key_fakes import FakeGateway, FakeStore

ALEMBIC_INI = Path(__file__).parent.parent / "alembic.ini"
ADMIN = {"decided_by_email": "admin@vals.ai"}


@pytest.fixture
def wired(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[FakeGateway, FakeStore]]:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "project-auth-key")
    monkeypatch.setenv("VALKYRIE_STAGE", "dev")
    gateway, store = FakeGateway(), FakeStore()
    monkeypatch.setattr(gateway_module, "put_project_budget", gateway.put_project_budget)
    monkeypatch.setattr(key_sync, "registry_gateway", lambda: gateway)
    main.app.dependency_overrides[main.gateway] = lambda: gateway
    main.app.dependency_overrides[main.secret_store] = lambda: store
    yield gateway, store


def _project(client: TestClient, org: UUID = ORG, **changes: object) -> UUID:
    project_id = uuid4()
    row = (
        ROUTER_BENCH
        | {
            "id": str(project_id),
            "handle": f"p-{project_id.hex}",
            "name": f"P {project_id}",
            "gateway_request_id": None,
            "gateway_key_id": None,
        }
        | changes
    )
    response = client.post(f"/orgs/{org}/projects", json=row, headers=TOKEN)
    assert response.status_code == 201
    return project_id


def _file_request(client: TestClient, project_id: UUID, dollars: str = "600") -> dict[str, object]:
    response = client.post(
        f"/orgs/{ORG}/projects/{project_id}/key-requests",
        json={"limit_dollars": dollars, "reason": "initial key", "requested_by_email": "member@vals.ai"},
        headers=TOKEN,
    )
    assert response.status_code == 201, response.text
    return response.json()


@pytest.mark.description(
    "Revoking an imported key prevents legacy handover from rebinding it or blocking a replacement."
)
def test_retired_import_cannot_be_bound_again(
    client: TestClient, wired: tuple[FakeGateway, FakeStore], monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway, _ = wired
    key_id, request_id = uuid4(), uuid4()
    project_id = _project(client, gateway_key_id=str(key_id), gateway_request_id=str(request_id))
    path = f"/orgs/{ORG}/projects/{project_id}"
    binding = {"gateway_key_id": str(key_id)}
    secret = uuid4().hex
    with Session(main.app.dependency_overrides[main.engine]()) as session:
        session.add(
            models.ProjectKey(
                id=key_id,
                project_id=project_id,
                status=models.ProjectKeyStatus.ACTIVE,
                verifier_hash=gateway_module.verifier(secret),
                created_at=datetime.datetime.now(datetime.UTC),
            )
        )
        session.commit()

    def approved(_: UUID) -> tuple[str, UUID]:
        return "approved", key_id

    monkeypatch.setattr(gateway, "request_status", approved, raising=False)
    handover = binding | {"secret": secret}
    assert client.put(f"{path}/gateway-key/secret", json=handover, headers=TOKEN).status_code == 204
    with monkeypatch.context() as owner:
        owner.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
        assert client.post(f"{path}/keys/{key_id}/revoke", headers=TOKEN).status_code == 204
    assert client.post(f"{path}/gateway-key", headers=TOKEN).status_code == 409
    assert client.post(f"{path}/gateway-key-id", json=binding, headers=TOKEN).status_code == 409
    assert client.put(f"{path}/gateway-key/secret", json=handover, headers=TOKEN).status_code == 409
    retired = client.get(path, headers=TOKEN).json()
    assert retired["gateway_key_id"] is None and retired["gateway_request_id"] == str(request_id)
    replacement = _file_request(client, project_id, dollars="10")
    assert replacement["id"] != str(key_id)
    assert client.post(f"{path}/gateway-key", headers=TOKEN).json()["gateway_key_id"] == replacement["id"]


@pytest.mark.description("Another project cannot adopt a managed key at creation or by legacy handover.")
def test_foreign_key_cannot_be_copied_or_bound(client: TestClient, wired: tuple[FakeGateway, FakeStore]) -> None:
    owner = _project(client)
    binding = {"gateway_key_id": _file_request(client, owner, dollars="10")["id"]}
    projects = f"/orgs/{ORG}/projects"
    assert client.post(projects, json=ROUTER_BENCH | binding | {"id": str(uuid4())}, headers=TOKEN).status_code == 409
    path = f"{projects}/{_project(client)}"
    assert client.post(f"{path}/gateway-key-id", json=binding, headers=TOKEN).status_code == 409


@pytest.mark.parametrize("state", ["archived", "revoked", "foreign", "personal"])
@pytest.mark.description("A stale binding cannot mint a key or accept an unverified secret copy.")
def test_stale_managed_binding_refused(client: TestClient, wired: tuple[FakeGateway, FakeStore], state: str) -> None:
    project_id = _project(client)
    key_id = UUID(str(_file_request(client, project_id, dollars="10")["id"]))
    path = f"/orgs/{ORG}/projects/{project_id}"
    other = _project(client)
    with Session(main.app.dependency_overrides[main.engine]()) as session:
        if state == "archived":
            session.get_one(Project, project_id).archived_at = datetime.datetime.now(datetime.UTC)
        elif state == "foreign":
            session.get_one(models.ProjectKey, key_id).project_id = other
        elif state == "personal":
            session.get_one(models.ProjectKey, key_id).kind = models.ProjectKeyKind.PERSONAL
        else:
            session.get_one(models.ProjectKey, key_id).status = models.ProjectKeyStatus.REVOKED
        session.commit()
    assert client.post(f"{path}/gateway-key", headers=TOKEN).status_code == 409
    copy = {"gateway_key_id": str(key_id), "secret": uuid4().hex}
    assert client.put(f"{path}/gateway-key/secret", json=copy, headers=TOKEN).status_code == 409


@pytest.mark.description(
    "Approving a key request stores one secret copy, activates once with ID and hash, and saves an active `project_key` row."
)
def test_approving_key_request_saves_project_key_record(
    client: TestClient, wired: tuple[FakeGateway, FakeStore]
) -> None:
    gateway, store = wired
    project_id = _project(client)
    pending = _file_request(client, project_id, dollars="600")
    key_id = UUID(str(pending["id"]))

    approved = client.post(
        f"/orgs/{ORG}/projects/{project_id}/key-requests/{key_id}/approve",
        json=ADMIN,
        headers=TOKEN,
    )
    assert approved.status_code == 200

    expected_secret_name = f"valkyrie/tenants/{ORG}/projects/gateway-keys/{key_id}"
    assert list(store.secrets.keys()) == [expected_secret_name]
    assert store.orgs == {expected_secret_name: ORG}
    secret = store.secrets[expected_secret_name]
    expected_hash = hashlib.sha256(secret.encode()).hexdigest()
    assert secret.startswith("mgwk_")
    assert gateway.activations == [(project_id, key_id, expected_hash, ORG, "dev")]

    listed = client.get(f"/orgs/{ORG}/projects/{project_id}/keys", headers=TOKEN)
    assert listed.status_code == 200
    assert secret not in listed.text
    rows = listed.json()["keys"]
    assert len(rows) == 1
    assert rows[0]["id"] == str(key_id)
    assert rows[0]["project_id"] == str(project_id)
    assert "verifier_hash" not in rows[0]
    assert rows[0]["status"] == "active"

    fetched = client.get(f"/orgs/{ORG}/projects/{project_id}/keys/{key_id}", headers=TOKEN)
    assert fetched.status_code == 200
    list_only = {"owner_issuer", "service_name", "rotation_ready", "revoke_pending"}
    assert fetched.json() == {name: value for name, value in rows[0].items() if name not in list_only}


@pytest.mark.parametrize("legacy_request", [False, True])
@pytest.mark.description("Restoring a Projects-issued key checks the legacy policy only if a Gateway request remains.")
def test_archiving_project_with_new_key_notifies_gateway(
    client: TestClient, wired: tuple[FakeGateway, FakeStore], monkeypatch: pytest.MonkeyPatch, legacy_request: bool
) -> None:
    gateway, _ = wired
    archived_calls: list[tuple[UUID, bool]] = []

    def record_archive(project_id: UUID, archived: bool) -> None:
        archived_calls.append((project_id, archived))

    monkeypatch.setattr(main, "set_project_archived", record_archive)
    project_id = _project(client, gateway_request_id=str(uuid4()) if legacy_request else None)
    approved = _file_request(client, project_id, dollars="100")
    assert approved["status"] == "approved"

    archived = client.post(
        f"/orgs/{ORG}/projects/{project_id}/archive",
        json={"archived_at": "2026-11-30T00:00:00Z"},
        headers=TOKEN,
    )
    assert archived.status_code == 200
    assert archived.json()["gateway_key_id"] == approved["id"]
    assert not archived_calls
    assert isinstance(key_id := approved["id"], str)
    assert gateway.deactivations == [(project_id, UUID(key_id))]

    restored = client.post(f"/orgs/{ORG}/projects/{project_id}/unarchive", headers=TOKEN)

    assert restored.status_code == 200
    assert archived_calls == ([(project_id, False)] if legacy_request else [])
    assert [activation[1] for activation in gateway.activations] == [UUID(key_id), UUID(key_id)]


@pytest.mark.description("Project key read routes require bearer auth and enforce org and project scope.")
def test_key_routes_enforce_auth_and_project_scope(client: TestClient, wired: tuple[FakeGateway, FakeStore]) -> None:
    project_a = _project(client)
    project_b = _project(client)
    other_org = uuid4()
    key_b = _file_request(client, project_b, dollars="100")["id"]

    assert client.get(f"/orgs/{ORG}/projects/{project_a}/keys").status_code == 401
    assert client.get(f"/orgs/{ORG}/projects/{project_b}/keys/{key_b}").status_code == 401
    assert client.get(f"/orgs/{other_org}/projects/{project_b}/keys", headers=TOKEN).status_code == 404
    assert client.get(f"/orgs/{ORG}/projects/{project_a}/keys/{key_b}", headers=TOKEN).status_code == 404
    assert client.get(f"/orgs/{ORG}/projects/{project_a}/keys", headers=TOKEN).json()["keys"] == []


@pytest.mark.description(
    "The legacy `POST .../gateway-key` route recognizes a `ProjectKey` row the key import stored without a key "
    "request, once the stored secret's hash matches, without asking the Gateway for key state."
)
def test_mint_gateway_key_recognizes_project_key(client: TestClient, wired: tuple[FakeGateway, FakeStore]) -> None:
    _, store = wired
    key_id = uuid4()
    project_id = _project(client, gateway_key_id=str(key_id))
    secret = uuid4().hex
    bound = main.app.dependency_overrides[main.engine]()
    with Session(bound) as session:
        session.add(
            models.ProjectKey(
                id=key_id,
                project_id=project_id,
                verifier_hash=gateway_module.verifier(secret),
                status=models.ProjectKeyStatus.ACTIVE,
                created_at=datetime.datetime.now(datetime.UTC),
            )
        )
        session.commit()

    missing = client.post(f"/orgs/{ORG}/projects/{project_id}/gateway-key", headers=TOKEN)
    assert missing.status_code == 409

    _ = store.keep_first(gateway_module.secret_name(ORG, key_id), ORG, secret)
    response = client.post(f"/orgs/{ORG}/projects/{project_id}/gateway-key", headers=TOKEN)
    assert response.status_code == 200
    assert response.json() == {"gateway_key_id": str(key_id)}


@pytest.mark.description("The key migration enforces unique hashes and removes both key tables on downgrade.")
def test_project_key_migration_enforces_unique_hash_and_downgrades(tmp_path: Path) -> None:
    bound = create_engine(f"sqlite:///{tmp_path / 'keys.db'}")
    config = Config(ALEMBIC_INI)
    key_tables = {"project_key", "project_key_request"}
    with bound.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "0010")

    row = {
        "id": str(uuid4()),
        "project_id": uuid4().hex,
        "verifier_hash": "b" * 64,
        "status": "active",
        "created_at": "2026-11-29T12:00:00+00:00",
    }
    insert_sql = text(
        "INSERT INTO project_key (id, project_id, verifier_hash, status, created_at) "
        "VALUES (:id, :project_id, :verifier_hash, :status, :created_at)"
    )
    with bound.begin() as connection:
        _ = connection.execute(insert_sql, row)
        assert connection.scalar(text("SELECT gateway_sync_pending FROM project_key")) == 0
    with pytest.raises(IntegrityError), bound.begin() as connection:
        _ = connection.execute(insert_sql, row | {"id": str(uuid4())})

    with bound.begin() as connection:
        config.attributes["connection"] = connection
        command.downgrade(config, "0008")
        assert not key_tables & set(inspect(connection).get_table_names())


@pytest.mark.description("A deployment to a database with an unapproved key stops even if the schema is current.")
def test_deploy_refuses_retained_unapproved_keys(tmp_path: Path) -> None:
    bound = create_engine(f"sqlite:///{tmp_path / 'retained.db'}")
    config = Config(ALEMBIC_INI)
    key_id, project_id = uuid4(), uuid4()
    with bound.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
    now = datetime.datetime.now(datetime.UTC)
    with Session(bound) as session, session.begin():
        session.add(
            models.ProjectKey(id=key_id, project_id=project_id, verifier_hash="a" * 64, status="active", created_at=now)
        )
        session.add(
            models.ProjectKeyRequest(
                id=key_id, project_id=project_id, limit_dollars=10, reason="run", status="pending", created_at=now
            )
        )

    with bound.begin() as connection:
        config.attributes["connection"] = connection
        with pytest.raises(RuntimeError, match=str(key_id)):
            command.upgrade(config, "head")
