import json
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from projects.gateway import verifier
from projects.main import KEY_LIMITS_NOT_ENFORCED, KEY_SWEEP_SETTINGS, app
from projects.models import ManagedKeyLimit, Project, ProjectKey, ProjectKeyKind
from sqlalchemy import select, update
from sqlalchemy.orm import Session
from tests.test_budget_sweep import NOW
from tests.test_key_lifecycle import GatewayCalls

from tests import test_key_lifecycle
from tests.conftest import ORG, ROUTER_BENCH, TOKEN, add_confirmed_root

gateway_calls = test_key_lifecycle.gateway_calls
GATEWAY_KEYS = "/admin/managed-auth/machine/projects/{}/keys/{}"
NAMES = {"display_name": "runner key", "description": "nightly runs"}


@pytest.fixture(autouse=True)
def sweep_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    for name in KEY_SWEEP_SETTINGS:
        monkeypatch.setenv(name, "dev" if name in ("GATEWAY_STAGE", "VALKYRIE_STAGE") else "configured")


def _project(client: TestClient, **changes: object) -> UUID:
    project_id = uuid4()
    row = (
        ROUTER_BENCH
        | {
            "id": str(project_id),
            "handle": f"p-{project_id.hex}",
            "name": f"P {project_id}",
            "gateway_key_id": str(uuid4()),
        }
        | changes
    )
    assert client.post(f"/orgs/{ORG}/projects", json=row, headers=TOKEN).status_code == 201
    if row["gateway_key_id"] is not None:
        with Session(app.state.bound) as session, session.begin():
            add_confirmed_root(session, project_id, UUID(str(row["gateway_key_id"])))
    return project_id


def _service(client: TestClient) -> str:
    response = client.post("/services", json={"name": "runner", "created_by_subject": "U-admin"}, headers=TOKEN)
    return response.json()["id"]


def _path(project_id: UUID, suffix: str = "", org: UUID = ORG) -> str:
    return f"/orgs/{org}/projects/{project_id}/service-keys{suffix}"


def _issue(client: TestClient, project_id: UUID, **extra: object) -> dict[str, object]:
    body = {"service_id": _service(client)} | NAMES | extra
    response = client.post(_path(project_id), json=body, headers=TOKEN)
    assert response.status_code == 201, response.text
    return response.json()


def _act(client: TestClient, project_id: UUID, key: dict[str, object], action: str):
    return client.post(
        _path(project_id, f"/{key['id']}/{action}"), json={"expected_revision": key["revision"]}, headers=TOKEN
    )


def _collected(client: TestClient, project_id: UUID, **extra: object) -> tuple[dict[str, object], str]:
    body = _act(client, project_id, _issue(client, project_id, **extra), "collect").json()
    return body["key"], body["secret"]


def _rows() -> list[ProjectKey]:
    with Session(app.state.bound) as session:
        return list(
            session.scalars(
                select(ProjectKey).where(ProjectKey.kind != ProjectKeyKind.PROJECT).order_by(ProjectKey.created_at)
            )
        )


def _caps() -> dict[str, tuple[Decimal | None, str]]:
    with Session(app.state.bound) as session:
        return {str(row.key_id): (row.limit_dollars, row.period) for row in session.scalars(select(ManagedKeyLimit))}


def _sent(calls: GatewayCalls) -> list[tuple[str, str]]:
    return [(request.method, request.url.path) for request in calls[0]]


@pytest.mark.description("An unconfirmed key or pre-handoff stage refuses rotation and preserves pending changes.")
@pytest.mark.parametrize(("kind", "pending"), [("personal", True), ("service", False)])
def test_unsupported_rotation(
    client: TestClient, gateway_calls: GatewayCalls, kind: str, pending: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    if kind == "personal":
        monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
        monkeypatch.setenv("PROJECTS_PERSONAL_KEY_ISSUER", "company-login")
    project_id = _project(client)
    owner = {"owner_issuer": "company-login", "owner_subject": "U-alice"} if kind == "personal" else {}
    path = f"/orgs/{ORG}/projects/{project_id}/{kind}-keys"
    identity = owner or {"service_id": _service(client)}
    issued = client.post(path, json=NAMES | identity, headers=TOKEN).json()
    path = f"{path}/{issued['id']}"
    if pending:
        gateway_calls[1].append(500)
    collected = client.post(f"{path}/collect", json=owner | {"expected_revision": issued["revision"]}, headers=TOKEN)
    before = _rows()[0]
    assert before.gateway_sync_pending == pending
    gateway_calls[0].clear()

    stale = client.post(f"{path}/rotate", json=owner | {"expected_revision": before.revision + 1}, headers=TOKEN)
    assert stale.status_code == 409 and stale.json()["detail"] == "Key state or revision changed"
    if not pending:
        monkeypatch.delenv("MODEL_GATEWAY_LEGACY_RETIRED")
    response = client.post(f"{path}/rotate", json=owner | {"expected_revision": before.revision}, headers=TOKEN)

    assert response.status_code == 409
    assert response.json() == {
        "detail": "Gateway has not confirmed the current key activation"
        if pending
        else "Gateway cannot verify newly issued key owners"
    }
    after = _rows()[0]
    assert (after.id, after.owner_subject, after.service_id) == (before.id, before.owner_subject, before.service_id)
    assert after.verifier_hash == before.verifier_hash == verifier(collected.json()["secret"])
    assert after.revision == before.revision and after.gateway_sync_pending == pending
    assert after.gateway_changed_at_us == before.gateway_changed_at_us and not _sent(gateway_calls)


class TestServiceKeyParity:
    @pytest.mark.description("A service keeps its registered identity, key ID, names and cap when its secret rotates.")
    def test_rotation_keeps_the_service_key_and_cap(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client)
        waiting = _issue(client, project_id, key_limit={"limit_dollars": "9", "period": "weekly"})

        assert (waiting["kind"], waiting["status"], waiting["owner_subject"]) == ("service", "pending_collection", None)
        assert waiting["service_id"] == client.get("/services", headers=TOKEN).json()[0]["id"]
        assert _caps() == {waiting["id"]: (Decimal(9), "weekly")}
        assert _sent(gateway_calls) == []

        collected = _act(client, project_id, waiting, "collect").json()
        activation = json.loads(gateway_calls[0][0].content)
        gateway_calls[0].clear()
        response = _act(client, project_id, collected["key"], "rotate")

        assert response.status_code == 200
        rotated = response.json()["key"]
        assert response.json()["secret"] != collected["secret"]
        assert rotated["revision"] == collected["key"]["revision"] + 1
        assert _act(client, project_id, collected["key"], "rotate").status_code == 409
        assert {field: rotated[field] for field in ("id", "service_id", "display_name", "description")} == {
            "id": waiting["id"],
            "service_id": waiting["service_id"],
            **NAMES,
        }
        assert _caps() == {waiting["id"]: (Decimal(9), "weekly")}
        assert _sent(gateway_calls) == [("PUT", GATEWAY_KEYS.format(project_id, rotated["id"]))]
        replacement = json.loads(gateway_calls[0][0].content)
        assert (replacement["replace_verifier"], replacement["previous"]) == (
            True,
            f"{verifier(collected['secret'])}/{activation['changed_at_us']:016d}",
        )
        assert replacement["owner"] == {"kind": "service", "service_id": waiting["service_id"]}
        assert {str(row.id): row.status for row in _rows()} == {rotated["id"]: "active"}

    @pytest.mark.description("A capped service key request gets 409 when Projects points at another stage’s Gateway.")
    def test_a_capped_service_key_request_needs_the_sweep(
        self, client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "prod")
        project_id = _project(client)
        body = {"service_id": _service(client), "key_limit": {"limit_dollars": "0", "period": "monthly"}} | NAMES

        response = client.post(_path(project_id), json=body, headers=TOKEN)

        assert (response.status_code, response.json()["detail"], _rows()) == (409, KEY_LIMITS_NOT_ENFORCED, [])
        assert _sent(gateway_calls) == []

    @pytest.mark.description("A service key is refused on a project that is not approved, or for an unknown service.")
    @pytest.mark.parametrize(
        ("approved", "known", "status", "detail"),
        [(False, True, 409, "Project is not approved"), (True, False, 404, "Service not found")],
    )
    def test_parity_request_refused(
        self, client: TestClient, approved: bool, known: bool, status: int, detail: str
    ) -> None:
        project_id = _project(client, **({} if approved else {"gateway_key_id": None, "gateway_request_id": None}))
        service_id = _service(client) if known else str(uuid4())

        response = client.post(_path(project_id), json={"service_id": service_id} | NAMES, headers=TOKEN)

        assert (response.status_code, response.json()["detail"]) == (status, detail)
        assert _rows() == []

    @pytest.mark.description("A pending project approval cannot rotate an existing service credential.")
    def test_pending_project_cannot_rotate(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client)
        key, secret = _collected(client, project_id)
        gateway_calls[0].clear()
        with Session(app.state.bound) as session, session.begin():
            root = session.get_one(Project, project_id).gateway_key_id
            session.get_one(ProjectKey, root).gateway_sync_pending = True
        assert _act(client, project_id, key, "rotate").status_code == 409
        assert not _sent(gateway_calls)
        with Session(app.state.bound) as session, session.begin():
            assert session.get_one(ProjectKey, UUID(str(key["id"]))).verifier_hash == verifier(secret)
            session.get_one(ProjectKey, root).gateway_sync_pending = False
        assert _act(client, project_id, key, "rotate").status_code == 200

    @pytest.mark.description("An archived project or a revoked project key blocks collection without issuing a secret.")
    @pytest.mark.parametrize(
        ("change", "detail"),
        [
            ({"archived_at": NOW}, "Project is archived"),
            ({"gateway_key_id": None, "gateway_request_id": None}, "Project is not approved"),
        ],
        ids=["archived", "project key revoked"],
    )
    def test_collect_refuses_a_project_that_lost_its_standing(
        self, client: TestClient, gateway_calls: GatewayCalls, change: dict[str, object], detail: str
    ) -> None:
        project_id = _project(client)
        key = _issue(client, project_id)
        with Session(app.state.bound) as session, session.begin():
            _ = session.execute(update(Project).where(Project.id == project_id).values(**change))

        response = _act(client, project_id, key, "collect")

        assert (response.status_code, response.json()) == (409, {"detail": detail})
        assert [(row.status, row.verifier_hash) for row in _rows()] == [("pending_collection", None)]
        assert _sent(gateway_calls) == []


class TestServiceKeyIsolation:
    @pytest.mark.description(
        "Every service key route answers 404 for a project of another org and 401 without the token. "
        "Nothing is written and nothing reaches the Gateway."
    )
    @pytest.mark.parametrize("action", ["", "collect", "rotate"])
    @pytest.mark.parametrize("caller", ["other org", "no token"])
    def test_service_key_routes_are_isolated(
        self, client: TestClient, gateway_calls: GatewayCalls, action: str, caller: str
    ) -> None:
        project_id = _project(client)
        key = _collected(client, project_id)[0] if action == "rotate" else _issue(client, project_id)
        before = [(row.id, row.status, row.revision) for row in _rows()]
        gateway_calls[0].clear()
        org, headers = (uuid4(), TOKEN) if caller == "other org" else (ORG, {})
        suffix = f"/{key['id']}/{action}" if action else ""
        body = {"expected_revision": key["revision"]} if action else {"service_id": key["service_id"]} | NAMES

        response = client.post(_path(project_id, suffix, org), json=body, headers=headers)

        assert response.status_code == (404 if caller == "other org" else 401)
        assert ([(row.id, row.status, row.revision) for row in _rows()], _sent(gateway_calls)) == (before, [])

    @pytest.mark.description("Service key routes refuse a personal key with 404 and leave it waiting.")
    @pytest.mark.parametrize("action", ["collect", "rotate"])
    def test_service_routes_refuse_a_personal_key(
        self, client: TestClient, gateway_calls: GatewayCalls, action: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        project_id = _project(client)
        monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
        monkeypatch.setenv("PROJECTS_PERSONAL_KEY_ISSUER", "company-login")
        body = {"owner_issuer": "company-login", "owner_subject": "U-alice"} | NAMES
        personal = client.post(f"/orgs/{ORG}/projects/{project_id}/personal-keys", json=body, headers=TOKEN).json()

        response = _act(client, project_id, personal, action)

        assert (response.status_code, response.json()) == (404, {"detail": f"Project key '{personal['id']}' not found"})
        assert (_rows()[0].status, _sent(gateway_calls)) == ("pending_collection", [])


@pytest.mark.description("Projects cannot issue or collect service keys before taking ownership.")
def test_service_key_requires_handoff(
    client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    project_id = _project(client)
    body = NAMES | {"service_id": _service(client)}
    waiting = client.post(_path(project_id), json=body, headers=TOKEN).json()
    monkeypatch.delenv("MODEL_GATEWAY_LEGACY_RETIRED")
    assert client.post(_path(project_id), json=body, headers=TOKEN).status_code == 409
    assert _act(client, project_id, waiting, "collect").status_code == 409
    (row,) = _rows()
    assert row.status == "pending_collection" and row.revision == waiting["revision"]
    assert row.verifier_hash is None and not row.gateway_sync_pending and not _sent(gateway_calls)
