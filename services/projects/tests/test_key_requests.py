import hashlib
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import httpx
import pytest
from httpx2 import Response
from fastapi.testclient import TestClient
from projects import gateway as gateway_module
from projects import key_sync, main
from projects.models import Project, ProjectKey, ProjectKeyRequest, ProjectKeyStatus, ProjectLimit
from sqlalchemy import event
from sqlalchemy.orm import Session
from tests.conftest import ORG, ROUTER_BENCH, TOKEN, project_auth_gateway
from tests.key_fakes import FakeGateway, FakeStore

ADMIN = {"decided_by_email": "admin@vals.ai"}
QUEUE = "/key-requests"


@pytest.fixture
def gateway(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeGateway]:
    monkeypatch.setenv("VALKYRIE_STAGE", "dev")
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_AUTH_KEY", "project-key")
    fake = FakeGateway()
    monkeypatch.setattr(gateway_module, "put_project_budget", fake.put_project_budget)
    monkeypatch.setattr(key_sync, "registry_gateway", lambda: fake)
    main.app.dependency_overrides[main.gateway] = lambda: fake
    yield fake


@pytest.fixture
def store(gateway: FakeGateway) -> FakeStore:
    fake = FakeStore()
    main.app.dependency_overrides[main.secret_store] = lambda: fake
    return fake


def _project(client: TestClient, org: UUID = ORG, **changes: object) -> str:
    project_id = uuid4()
    row = ROUTER_BENCH | {"id": str(project_id), "handle": f"p-{project_id.hex}", "name": f"P {project_id}"}
    keyless = {"gateway_request_id": None, "gateway_key_id": None}
    assert client.post(f"/orgs/{org}/projects", json=row | keyless | changes, headers=TOKEN).status_code == 201
    return str(project_id)


def _path(project_id: str, suffix: str = "", org: UUID = ORG) -> str:
    return f"/orgs/{org}/projects/{project_id}/key-requests{suffix}"


def _file(client: TestClient, project_id: str, dollars: str = "600") -> Response:
    body = {"limit_dollars": dollars, "reason": "first run", "requested_by_email": "member@vals.ai"}
    return client.post(_path(project_id), json=body, headers=TOKEN)


def _pending(client: TestClient, project_id: str) -> str:
    response = _file(client, project_id)
    assert response.status_code == 201, response.text
    assert response.json()["status"] == "pending"
    return response.json()["id"]


def _decide(client: TestClient, project_id: str, request_id: str, action: str) -> Response:
    return client.post(_path(project_id, f"/{request_id}/{action}"), json=ADMIN, headers=TOKEN)


def _saved(client: TestClient, project_id: str) -> tuple[UUID | None, Decimal | None]:
    with Session(main.app.state.bound) as session:
        limit = session.get(ProjectLimit, UUID(project_id))
        return session.get_one(Project, UUID(project_id)).gateway_key_id, limit and limit.limit_dollars


def _confirmed(project_id: str) -> Decimal | None:
    with Session(main.app.state.bound) as session:
        return session.get_one(ProjectLimit, UUID(project_id)).gateway_confirmed_limit


def _status(client: TestClient, request_id: str) -> str:
    return next(item["status"] for item in client.get(QUEUE, headers=TOKEN).json() if item["id"] == request_id)


@pytest.mark.description(
    "A key request at or under $500 is approved without a person and activates the key. One above waits."
)
@pytest.mark.parametrize(("dollars", "status"), [("500", "approved"), ("500.01", "pending")])
def test_a_request_is_approved_alone_only_up_to_the_threshold(
    client: TestClient, gateway: FakeGateway, store: FakeStore, dollars: str, status: str
) -> None:
    project_id = _project(client)

    response = _file(client, project_id, dollars)

    assert response.status_code == 201, response.text
    request = response.json()
    assert (request["status"], request["decided_by_email"]) == (status, None)
    if status == "pending":
        assert client.post(f"/orgs/{ORG}/projects/{project_id}/keys", headers=TOKEN).status_code == 405
        assert (gateway.activations, store.secrets, _saved(client, project_id)) == ([], {}, (None, None))
        return
    key_id = UUID(request["id"])
    assert [sent[1] for sent in gateway.activations] == [key_id]
    assert _saved(client, project_id) == (key_id, Decimal(dollars))


@pytest.mark.description(
    "A key request keeps a higher project limit and waits for approval if that limit exceeds $500."
)
@pytest.mark.parametrize(
    ("existing", "requested", "kept"), [("100", "500", "500"), ("500", "1", "500"), ("2000", "1", "2000")]
)
def test_an_approval_never_lowers_the_project_limit(
    client: TestClient, gateway: FakeGateway, store: FakeStore, existing: str, requested: str, kept: str
) -> None:
    project_id = _project(client)
    limit = {"limit_dollars": existing, "reason": "original budget"}
    assert client.put(f"/orgs/{ORG}/projects/{project_id}/limit", json=limit, headers=TOKEN).status_code == 200

    response = _file(client, project_id, requested)

    if existing == "2000":
        assert response.json()["status"] == "pending"
        assert (gateway.activations, store.secrets, _saved(client, project_id)) == ([], {}, (None, Decimal(existing)))
        response = _decide(client, project_id, response.json()["id"], "approve")
    assert response.json()["status"] == "approved", response.text
    assert _saved(client, project_id) == (UUID(response.json()["id"]), Decimal(kept))
    assert _confirmed(project_id) == (Decimal(kept) if Decimal(existing) == Decimal(kept) else None)


@pytest.mark.description("A key request records its decision once. Only approval activates a key.")
@pytest.mark.parametrize(("action", "status", "activations"), [("approve", "approved", 1), ("deny", "denied", 0)])
def test_a_key_request_is_decided_once(
    client: TestClient, gateway: FakeGateway, store: FakeStore, action: str, status: str, activations: int
) -> None:
    project_id = _project(client)
    request_id = _pending(client, project_id)

    response = _decide(client, project_id, request_id, action)

    assert response.status_code == 200, response.text
    decided = response.json()
    assert (decided["status"], decided["decided_by_email"]) == (status, ADMIN["decided_by_email"])
    assert decided["decided_at"] is not None
    if action == "approve":
        assert _decide(client, project_id, request_id, "deny").status_code == 409
        assert _saved(client, project_id) == (UUID(request_id), Decimal(600))
        assert _confirmed(project_id) is None
    else:
        assert _saved(client, project_id) == (None, None)
    assert _decide(client, project_id, request_id, "approve").status_code == 409
    assert _status(client, request_id) == status
    assert (gateway.pushes, len(gateway.activations), len(store.secrets)) == ([], activations, activations)


@pytest.mark.description(
    "After a failed activation, filing reuses the request and minting waits for the same PUT to succeed."
)
@pytest.mark.parametrize(("dollars", "failure"), [("100", "lost response"), ("600", "conflict")])
def test_a_failed_activation_is_retried_with_the_same_key(
    client: TestClient, store: FakeStore, monkeypatch: pytest.MonkeyPatch, dollars: str, failure: str
) -> None:
    sent: list[httpx.Request] = []

    def receive(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        if len(sent) == 1:
            if failure == "lost response":
                raise httpx.ReadTimeout("timed out", request=request)
            return httpx.Response(409)
        return httpx.Response(204)

    _ = project_auth_gateway(monkeypatch, receive)
    project_id = _project(client)
    filed = _file(client, project_id, dollars)
    assert filed.status_code == 201
    request_id = filed.json()["id"]
    if dollars == "600":
        assert _decide(client, project_id, request_id, "approve").status_code == 200
    replay = _file(client, project_id, dollars)
    assert (replay.status_code, replay.json()["id"], replay.json()["status"]) == (201, request_id, "approved")
    assert [item["id"] for item in client.get(QUEUE, headers=TOKEN).json()] == [request_id]

    mint = f"/orgs/{ORG}/projects/{project_id}/gateway-key"
    assert client.post(mint, headers=TOKEN).status_code == 503
    assert len(sent) == 1
    secret_name = f"valkyrie/tenants/{ORG}/projects/gateway-keys/{request_id}"
    secret = store.secrets[secret_name]

    key_sync.push_key_changes(main.app.state.bound)
    key_sync.push_key_changes(main.app.state.bound)

    assert client.post(mint, headers=TOKEN).json() == {"gateway_key_id": request_id}
    keys = client.get(f"/orgs/{ORG}/projects/{project_id}/keys", headers=TOKEN)
    assert [key["id"] for key in keys.json()["keys"]] == [request_id]
    assert store.secrets == {secret_name: secret}
    first, retry = sent
    assert first.method == retry.method == "PUT"
    assert first.url == retry.url
    assert first.url.path == f"/admin/managed-auth/machine/projects/{project_id}/keys/{request_id}"
    assert first.headers["authorization"] == "Bearer local-project-auth"
    assert first.content == retry.content
    payload = json.loads(first.content)
    assert 0 < payload.pop("changed_at_us") <= 2**53 - 1
    assert payload == {
        "verifier_hash": hashlib.sha256(secret.encode()).hexdigest(),
        "project_organization_id": str(ORG),
        "project_environment": "dev",
    }


@pytest.mark.description("A failed approval leaves only the pending request and a retry uses the original secret.")
def test_failed_approval_does_not_publish_a_partial_key(
    client: TestClient, gateway: FakeGateway, store: FakeStore
) -> None:
    project_id = _project(client)
    request_id = _pending(client, project_id)

    def fail(session: Session) -> None:
        session.flush()
        raise RuntimeError("commit failed")

    event.listen(Session, "before_commit", fail)
    try:
        with pytest.raises(RuntimeError, match="commit failed"):
            _decide(client, project_id, request_id, "approve")
    finally:
        event.remove(Session, "before_commit", fail)
    with Session(main.app.state.bound) as session:
        assert session.get(ProjectKey, UUID(request_id)) is None
    assert _status(client, request_id) == "pending"
    assert _saved(client, project_id) == (None, None)
    assert gateway.activations == []
    secret = store.secrets[gateway_module.secret_name(ORG, UUID(request_id))]
    assert _decide(client, project_id, request_id, "deny").status_code == 409
    assert _decide(client, project_id, request_id, "approve").status_code == 200
    with Session(main.app.state.bound) as session:
        assert session.get_one(ProjectKey, UUID(request_id)).verifier_hash == gateway_module.verifier(secret)


@pytest.mark.parametrize("owner", ["same", "other", "revoked"])
@pytest.mark.description("Approval rejects an existing key ID without changing either owner, verifier or request.")
def test_approval_refuses_an_existing_key(
    client: TestClient, gateway: FakeGateway, store: FakeStore, owner: str
) -> None:
    project_id = _project(client)
    request_id = _pending(client, project_id)
    key_id = UUID(request_id)
    key_owner = UUID(_project(client) if owner == "other" else project_id)
    status = ProjectKeyStatus.REVOKED if owner == "revoked" else ProjectKeyStatus.ACTIVE
    with Session(main.app.state.bound) as session, session.begin():
        session.add(
            ProjectKey(
                id=key_id,
                project_id=key_owner,
                verifier_hash="a" * 64,
                status=status,
                created_at=datetime.now(UTC),
            )
        )

    assert _decide(client, project_id, request_id, "approve").status_code == 409
    assert _status(client, request_id) == "pending"
    assert _saved(client, project_id) == (None, None)
    assert store.secrets == {}
    with Session(main.app.state.bound) as session:
        key = session.get_one(ProjectKey, key_id)
        assert (key.project_id, key.verifier_hash, key.status, key.gateway_sync_pending) == (
            key_owner,
            "a" * 64,
            status,
            False,
        )
    key_sync.push_key_changes(main.app.state.bound)
    assert (gateway.activations, gateway.deactivations) == ([], [])


@pytest.mark.description(
    "A project with a Gateway key cannot request another. One that gets a key while its request waits cannot be approved."
)
@pytest.mark.parametrize("keyed", ["before filing", "while pending"])
def test_a_project_with_a_key_gets_no_second_key(
    client: TestClient, gateway: FakeGateway, store: FakeStore, keyed: str
) -> None:
    held = str(uuid4())
    if keyed == "before filing":
        project_id = _project(client, gateway_key_id=held)
        refused = _file(client, project_id, "100")
    else:
        project_id = _project(client)
        request_id = _pending(client, project_id)
        bound = client.post(
            f"/orgs/{ORG}/projects/{project_id}/gateway-key-id", json={"gateway_key_id": held}, headers=TOKEN
        )
        assert bound.status_code == 200
        refused = _decide(client, project_id, request_id, "approve")

    assert refused.status_code == 409
    assert (gateway.activations, _saved(client, project_id)) == ([], (UUID(held), None))


@pytest.mark.description(
    "Every key request route refuses a caller without the service token and hides another org's project."
)
@pytest.mark.parametrize(
    ("method", "suffix"),
    [("POST", ""), ("POST", "/{request_id}/approve"), ("POST", "/{request_id}/deny"), ("GET", None)],
    ids=["file", "approve", "deny", "queue"],
)
def test_key_request_routes_need_the_service_token(
    client: TestClient, gateway: FakeGateway, store: FakeStore, method: str, suffix: str | None
) -> None:
    project_id = _project(client)
    request_id = _pending(client, project_id)
    body = {"limit_dollars": "100", "reason": "first run"} | ADMIN
    filled = None if suffix is None else suffix.format(request_id=request_id)

    url = QUEUE if filled is None else _path(project_id, filled)
    invalid = {"Authorization": "Bearer tracker-machine-key"}
    assert client.request(method, url, json=body, headers=invalid).status_code == 401
    if filled is not None:
        other = client.request(method, _path(project_id, filled, org=uuid4()), json=body, headers=TOKEN)
        assert other.status_code == 404
    assert (_status(client, request_id), gateway.activations) == ("pending", [])


@pytest.mark.description("The queue lists every org's key requests, newest first, and narrows to one status.")
def test_requests_list_by_status(client: TestClient, gateway: FakeGateway, store: FakeStore) -> None:
    other = uuid4()
    waiting = _pending(client, _project(client))
    denied_project = _project(client, org=other)
    denied = client.post(
        _path(denied_project, org=other), json={"limit_dollars": "900", "reason": "big run"}, headers=TOKEN
    ).json()["id"]
    assert (
        client.post(_path(denied_project, f"/{denied}/deny", org=other), json=ADMIN, headers=TOKEN).status_code == 200
    )

    queue = client.get(QUEUE, headers=TOKEN).json()
    pending = client.get(QUEUE, params={"status": "pending"}, headers=TOKEN).json()

    assert [(item["id"], item["org_id"]) for item in queue] == [(denied, str(other)), (waiting, str(ORG))]
    assert [item["id"] for item in pending] == [waiting]


@pytest.mark.description(
    "Without the shared project auth key an approval stops before it saves a limit or a secret. The request can still be denied."
)
def test_an_approval_without_the_project_auth_key_changes_nothing(
    client: TestClient, gateway: FakeGateway, store: FakeStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_id = _project(client)
    request_id = _pending(client, project_id)
    monkeypatch.delenv("MODEL_GATEWAY_PROJECT_AUTH_KEY")

    refused = _decide(client, project_id, request_id, "approve")

    assert refused.status_code == 503, refused.text
    assert (gateway.pushes, gateway.activations, store.secrets) == ([], [], {})
    assert (_status(client, request_id), _saved(client, project_id)) == ("pending", (None, None))
    assert _decide(client, project_id, request_id, "deny").status_code == 200


@pytest.mark.description(
    "Filing again returns the approved request while its key is live, and files a new one once that key is revoked."
)
def test_a_revoked_key_lets_the_project_file_again(
    client: TestClient, gateway: FakeGateway, store: FakeStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_id = _project(client)
    request_id = _pending(client, project_id)
    assert _decide(client, project_id, request_id, "approve").status_code == 200

    refiled = _file(client, project_id).json()
    assert (refiled["id"], refiled["status"]) == (request_id, "approved")
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    revoke = client.post(f"/orgs/{ORG}/projects/{project_id}/keys/{request_id}/revoke", headers=TOKEN)
    assert revoke.status_code == 204
    assert _saved(client, project_id)[0] is None

    automatic = client.post(
        _path(project_id) + "?initial_only=true",
        json={"limit_dollars": "25", "reason": "Organization wallet balance"},
        headers=TOKEN,
    )
    assert automatic.json()["id"] == request_id
    assert _saved(client, project_id)[0] is None

    again = _file(client, project_id)
    assert (again.status_code, again.json()["status"]) == (201, "pending")
    assert again.json()["id"] != request_id


@pytest.mark.description("Automatic approval respects a concurrent decision or key binding after filing.")
@pytest.mark.parametrize("action", ["deny", "refile", "bind"])
def test_a_committed_decision_wins_over_automatic_approval(
    client: TestClient, gateway: FakeGateway, store: FakeStore, action: str
) -> None:
    project_id = _project(client)
    held = uuid4()

    def intervene(item: ProjectKeyRequest, _context: object, _attrs: object) -> None:
        session = Session.object_session(item)
        assert session is not None and session.get_one(Project, item.project_id).gateway_key_id is None
        if action == "deny":
            assert _decide(client, project_id, str(item.id), "deny").status_code == 200
        elif action == "refile":
            assert _file(client, project_id, "1").status_code == 201
        else:
            path = f"/orgs/{ORG}/projects/{project_id}/gateway-key-id"
            assert client.post(path, json={"gateway_key_id": str(held)}, headers=TOKEN).status_code == 200

    event.listen(ProjectKeyRequest, "refresh", intervene, once=True)
    try:
        response = _file(client, project_id, "1")
    finally:
        event.remove(ProjectKeyRequest, "refresh", intervene)

    if action == "bind":
        assert response.status_code == 409
        assert _saved(client, project_id) == (held, None)
    else:
        assert response.status_code == 201
        record = response.json()
        assert record["status"] == _status(client, record["id"]) == ("denied" if action == "deny" else "approved")
        if action == "deny":
            assert record["decided_by_email"] == ADMIN["decided_by_email"]
            assert _saved(client, project_id) == (None, None)
    assert len(store.secrets) == len(gateway.activations) == int(action == "refile")


@pytest.mark.description(
    "A project whose key ID names another project's request neither files through that request nor mints from it."
)
def test_a_key_id_naming_another_projects_request_is_not_used(
    client: TestClient, gateway: FakeGateway, store: FakeStore
) -> None:
    other_request = _pending(client, _project(client))
    project_id = _project(client, gateway_key_id=other_request)

    filed = _file(client, project_id, "100")
    minted = client.post(f"/orgs/{ORG}/projects/{project_id}/gateway-key", headers=TOKEN)

    assert (filed.status_code, minted.status_code) == (409, 409)
    assert gateway.activations == []


@pytest.mark.description("A delayed legacy collection never replaces a new approval on the same project.")
def test_approval_during_legacy_collection_keeps_new_binding(
    client: TestClient, gateway: FakeGateway, store: FakeStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy_id = uuid4()
    project_id = _project(client, gateway_request_id=str(uuid4()))
    request_id = _pending(client, project_id)

    def approved(_: UUID) -> tuple[str, UUID]:
        return "approved", legacy_id

    def uncollected(_: UUID) -> tuple[str, int]:
        return "pending_collection", 1

    def collect(*_: object) -> str:
        assert _decide(client, project_id, request_id, "approve").status_code == 200
        return "set"

    monkeypatch.setattr(gateway, "request_status", approved, raising=False)
    monkeypatch.setattr(gateway, "key_state", uncollected, raising=False)
    monkeypatch.setattr(gateway, "set_verifier", collect, raising=False)
    path = f"/orgs/{ORG}/projects/{project_id}/gateway-key"
    response = client.post(path, headers=TOKEN)
    assert _saved(client, project_id)[0] == UUID(request_id)
    assert response.status_code == 503
    assert client.post(path, headers=TOKEN).json()["gateway_key_id"] == request_id


@pytest.mark.description("A funded wallet can raise its limit after initial approval without replacing the bound key.")
def test_wallet_funding_retains_one_approved_binding(
    client: TestClient, gateway: FakeGateway, store: FakeStore
) -> None:
    project_id = _project(client)
    path = _path(project_id) + "?initial_only=true"
    body = {"limit_dollars": "500", "reason": "Organization wallet balance"}
    approved = client.post(path, json=body, headers=TOKEN).json()
    assert approved["status"] == "approved"
    funded = client.put(f"/orgs/{ORG}/projects/{project_id}/limit", json=body | {"limit_dollars": "750"}, headers=TOKEN)
    assert funded.status_code == 200
    assert client.post(path, json=body, headers=TOKEN).json() == approved
    assert _saved(client, project_id) == (UUID(approved["id"]), Decimal(750))
    assert len(store.secrets) == len(gateway.activations) == 1
