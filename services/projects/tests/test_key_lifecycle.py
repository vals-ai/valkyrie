import json
from datetime import UTC, datetime
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import insert, select
from sqlalchemy.orm import Session

from projects import key_sync
from projects.main import app
from projects.models import GatewayKeyOperation, ProjectKey, ProjectKeyKind, ProjectKeyStatus
from tests.conftest import ORG, ROUTER_BENCH, TOKEN, project_auth_gateway

PROJECT_ID = UUID(int=101)
FIRST_KEY = UUID(int=102)
SECOND_KEY = UUID(int=103)
REVOKED_KEY = UUID(int=104)
FIRST_HASH = "a" * 64
SECOND_HASH = "b" * 64
PROJECT_PATH = f"/orgs/{ORG}/projects/{PROJECT_ID}"
GATEWAY_PATH = f"/admin/managed-auth/machine/projects/{PROJECT_ID}/keys"
ARCHIVED_AT = "2026-11-02T18:00:00Z"
GatewayCalls = tuple[list[httpx.Request], list[int]]


@pytest.fixture(autouse=True)
def project_keys(client: TestClient) -> None:
    payload = ROUTER_BENCH | {"id": str(PROJECT_ID), "gateway_request_id": None, "gateway_key_id": None}
    assert client.post(f"/orgs/{ORG}/projects", json=payload, headers=TOKEN).status_code == 201
    common = {"project_id": PROJECT_ID, "created_at": datetime.fromisoformat(ARCHIVED_AT)}
    with Session(app.state.bound) as session, session.begin():
        _ = session.execute(
            insert(ProjectKey),
            [
                common | {"id": key_id, "verifier_hash": verifier_hash, "status": status}
                for key_id, verifier_hash, status in (
                    (FIRST_KEY, FIRST_HASH, ProjectKeyStatus.ACTIVE),
                    (SECOND_KEY, SECOND_HASH, ProjectKeyStatus.ACTIVE),
                    (REVOKED_KEY, "c" * 64, ProjectKeyStatus.REVOKED),
                )
            ],
        )


@pytest.fixture
def gateway_calls(monkeypatch: pytest.MonkeyPatch) -> GatewayCalls:
    calls: list[httpx.Request] = []
    statuses: list[int] = []
    monkeypatch.setenv("VALKYRIE_STAGE", "dev")

    def receive(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer local-project-auth"
        calls.append(request)
        return httpx.Response(statuses.pop(0) if statuses else 204)

    _ = project_auth_gateway(monkeypatch, receive)
    return calls, statuses


def _calls(calls: list[httpx.Request]) -> list[tuple[str, str, object]]:
    return [
        (
            r.method,
            r.url.path,
            {k: v for k, v in json.loads(r.content).items() if k != "changed_at_us"}
            if r.content
            else r.url.params["mode"],
        )
        for r in calls
    ]


def _delete(key_id: UUID, mode: str = "revoke") -> tuple[str, str, str]:
    return ("DELETE", f"{GATEWAY_PATH}/{key_id}", mode)


def _put(key_id: UUID, verifier_hash: str) -> tuple[str, str, dict[str, str]]:
    return (
        "PUT",
        f"{GATEWAY_PATH}/{key_id}",
        {"verifier_hash": verifier_hash, "project_organization_id": str(ORG), "project_environment": "dev"},
    )


@pytest.mark.description("Revoking one key turns off that key and saves its revoked status.")
def test_revoke_deletes_only_the_named_key(
    client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    calls, _ = gateway_calls
    assert client.post(f"{PROJECT_PATH}/keys/{FIRST_KEY}/revoke", headers=TOKEN).status_code == 204
    assert _calls(calls) == [_delete(FIRST_KEY)]
    with Session(app.state.bound) as session:
        assert {key_id: status for key_id, status in session.execute(select(ProjectKey.id, ProjectKey.status))} == {
            FIRST_KEY: "revoked",
            SECOND_KEY: "active",
            REVOKED_KEY: "revoked",
        }


@pytest.mark.description("Archive and unarchive toggle active keys, leaving revoked keys off.")
def test_archive_and_unarchive_toggle_active_keys(client: TestClient, gateway_calls: GatewayCalls) -> None:
    calls, statuses = gateway_calls
    statuses.append(503)
    assert client.post(f"{PROJECT_PATH}/archive", json={"archived_at": ARCHIVED_AT}, headers=TOKEN).status_code == 200
    assert sorted(_calls(calls)) == [_delete(FIRST_KEY, "archive"), _delete(SECOND_KEY, "archive")]
    key_sync.push_key_changes(app.state.bound)
    assert _calls(calls)[2:] == _calls(calls)[:1]
    assert calls[2].url == calls[0].url
    calls.clear()
    assert client.post(f"{PROJECT_PATH}/unarchive", headers=TOKEN).status_code == 200
    assert sorted(_calls(calls)) == [_put(FIRST_KEY, FIRST_HASH), _put(SECOND_KEY, SECOND_HASH)]


@pytest.mark.parametrize("action", ["archive", "delete"])
@pytest.mark.description("Archive or delete in another org's path neither sends nor queues a key change.")
def test_another_orgs_path_changes_no_keys(client: TestClient, gateway_calls: GatewayCalls, action: str) -> None:
    calls, _ = gateway_calls
    body = {"archived_at": ARCHIVED_AT} if action == "archive" else None

    response = client.post(f"/orgs/{uuid4()}/projects/{PROJECT_ID}/{action}", json=body, headers=TOKEN)
    key_sync.push_key_changes(app.state.bound)

    assert (response.status_code, calls) == (404, [])
    with Session(app.state.bound) as session:
        keys = session.execute(select(ProjectKey.id, ProjectKey.status, ProjectKey.gateway_sync_pending)).all()
    assert sorted((key_id, status, pending) for key_id, status, pending in keys) == [
        (FIRST_KEY, "active", False),
        (SECOND_KEY, "active", False),
        (REVOKED_KEY, "revoked", False),
    ]


@pytest.mark.description(
    "Deleting a project revokes each of its active keys at the Gateway and saves them as revoked, as revoke does."
)
def test_delete_revokes_active_keys(client: TestClient, gateway_calls: GatewayCalls) -> None:
    calls, _ = gateway_calls
    assert client.post(f"{PROJECT_PATH}/delete", headers=TOKEN).status_code == 204
    assert sorted(_calls(calls)) == [_delete(FIRST_KEY), _delete(SECOND_KEY)]
    with Session(app.state.bound) as session:
        assert set(session.scalars(select(ProjectKey.status))) == {ProjectKeyStatus.REVOKED}


@pytest.mark.description("A Gateway 404 leaves the same revoke pending until the outbox retries it successfully.")
def test_revoke_retries_once_and_stops(
    client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    calls, statuses = gateway_calls
    statuses.append(404)

    response = client.post(f"{PROJECT_PATH}/keys/{FIRST_KEY}/revoke", headers=TOKEN)
    assert response.status_code == 503 and "pending" in response.json()["detail"]
    assert _calls(calls) == [_delete(FIRST_KEY)]

    key_sync.push_key_changes(app.state.bound)
    key_sync.push_key_changes(app.state.bound)

    assert _calls(calls) == [_delete(FIRST_KEY), _delete(FIRST_KEY)]
    assert calls[0].url == calls[1].url


@pytest.mark.parametrize("mode", ["archive", "revoke"])
@pytest.mark.description("Archive and revoke send newer versions than the latest activation.")
def test_deactivation_supersedes_an_in_flight_activation(
    client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    calls, _ = gateway_calls
    assert client.post(f"{PROJECT_PATH}/archive", json={"archived_at": ARCHIVED_AT}, headers=TOKEN).status_code == 200
    assert client.post(f"{PROJECT_PATH}/unarchive", headers=TOKEN).status_code == 200
    activation = next(
        request for request in calls if request.url.path.endswith(str(FIRST_KEY)) and request.method == "PUT"
    )
    if mode == "revoke":
        monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
        assert client.post(f"{PROJECT_PATH}/keys/{FIRST_KEY}/revoke", headers=TOKEN).status_code == 204
    else:
        assert (
            client.post(f"{PROJECT_PATH}/archive", json={"archived_at": ARCHIVED_AT}, headers=TOKEN).status_code == 200
        )
    delete = next(request for request in reversed(calls) if request.url.path == activation.url.path)
    assert delete.url.params["mode"] == mode
    assert int(delete.url.params["changed_at_us"]) > json.loads(activation.content)["changed_at_us"]


@pytest.mark.description("Unarchive supersedes an archive whose serving write times out.")
def test_a_timed_out_delete_is_superseded_by_activation(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VALKYRIE_STAGE", "dev")
    sent: list[httpx.Request] = []

    def receive(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        if request.method == "DELETE":
            raise httpx.ReadTimeout("timed out", request=request)
        return httpx.Response(204)

    _ = project_auth_gateway(monkeypatch, receive)
    assert client.post(f"{PROJECT_PATH}/archive", json={"archived_at": ARCHIVED_AT}, headers=TOKEN).status_code == 200
    assert client.post(f"{PROJECT_PATH}/unarchive", headers=TOKEN).status_code == 200
    key_sync.push_key_changes(app.state.bound)

    assert [request.method for request in sent] == ["DELETE", "DELETE", "PUT", "PUT"]
    archived = {request.url.path: int(request.url.params["changed_at_us"]) for request in sent[:2]}
    assert all(json.loads(request.content)["changed_at_us"] > archived[request.url.path] for request in sent[2:])


@pytest.mark.description("Projects saves a revoke but only reports success after Gateway confirms the same change.")
@pytest.mark.parametrize(
    ("kind", "outcome"),
    [
        (ProjectKeyKind.PROJECT, "accepted"),
        (ProjectKeyKind.PERSONAL, "lost"),
        (ProjectKeyKind.PERSONAL, "never issued"),
        (ProjectKeyKind.SERVICE, "unavailable"),
    ],
)
def test_revoke_acknowledgment(
    pg_client: TestClient, monkeypatch: pytest.MonkeyPatch, kind: ProjectKeyKind, outcome: str
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    org, project, key = uuid4(), uuid4(), uuid4()
    projects = f"/orgs/{org}/projects"
    payload = ROUTER_BENCH | {"id": str(project), "gateway_key_id": None, "gateway_request_id": None}
    assert pg_client.post(projects, headers=TOKEN, json=payload).status_code == 201
    service_id = None
    if kind == ProjectKeyKind.SERVICE:
        service = pg_client.post("/services", headers=TOKEN, json={"name": key.hex, "created_by_subject": "admin"})
        service_id = UUID(service.json()["id"])
    issued = outcome != "never issued"
    with Session(app.state.bound) as session, session.begin():
        session.add(
            ProjectKey(
                id=key,
                project_id=project,
                kind=kind,
                created_at=datetime.now(UTC),
                owner_subject="alice" if kind == ProjectKeyKind.PERSONAL else None,
                owner_issuer="company-login" if kind == ProjectKeyKind.PERSONAL else None,
                service_id=service_id,
                status=ProjectKeyStatus.ACTIVE if issued else ProjectKeyStatus.PENDING_COLLECTION,
                verifier_hash=key.hex * 2 if issued else None,
            )
        )

    versions: list[int] = []

    def receive(request: httpx.Request) -> httpx.Response:
        assert request.method == "DELETE"
        assert request.url.path == f"/admin/managed-auth/machine/projects/{project}/keys/{key}"
        assert request.url.params["mode"] == "revoke"
        versions.append(int(request.url.params["changed_at_us"]))
        if len(versions) == 1:
            if outcome == "lost":
                raise httpx.ReadError("Lost acknowledgment", request=request)
            return httpx.Response(202 if outcome == "accepted" else 503)
        return httpx.Response(204)

    _ = project_auth_gateway(monkeypatch, receive)
    admin = f"{projects}/{project}/keys/{key}/revoke"
    monkeypatch.setenv("PROJECTS_PERSONAL_KEY_ISSUER", "company-login")
    personal = f"{projects}/{project}/personal-keys/{key}/revoke"
    if kind == ProjectKeyKind.PERSONAL:
        response = pg_client.post(
            personal,
            headers=TOKEN,
            json={"owner_issuer": "company-login", "owner_subject": "alice", "expected_revision": 1},
        )
    else:
        response = pg_client.post(admin, headers=TOKEN)

    assert response.status_code == (503 if issued else 200 if kind == ProjectKeyKind.PERSONAL else 204)
    with Session(app.state.bound) as session:
        row = session.get_one(ProjectKey, key)
        assert row.status == ProjectKeyStatus.REVOKED and row.revision == 2
        assert row.gateway_sync_pending == issued
        assert row.gateway_operation == (GatewayKeyOperation.REVOKE if issued else None)
        version = row.gateway_changed_at_us
    if issued and kind == ProjectKeyKind.PERSONAL:
        for subject, revision, status in [("alice", 1, 409), ("bob", 2, 403)]:
            rejected = pg_client.post(
                personal,
                headers=TOKEN,
                json={"owner_issuer": "company-login", "owner_subject": subject, "expected_revision": revision},
            )
            assert rejected.status_code == status
        assert versions == [version]
        retried = pg_client.post(
            personal,
            headers=TOKEN,
            json={"owner_issuer": "company-login", "owner_subject": "alice", "expected_revision": 2},
        )
        assert retried.status_code == 200 and retried.json()["revision"] == 2
    else:
        assert pg_client.post(admin, headers=TOKEN).status_code == 204
    assert versions == ([version, version] if issued else [])
    with Session(app.state.bound) as session:
        row = session.get_one(ProjectKey, key)
        assert not row.gateway_sync_pending and row.revision == 2
