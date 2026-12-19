import json
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from fastapi import BackgroundTasks, HTTPException
from fastapi.testclient import TestClient
from projects import main
from projects.database import engine
from projects.gateway import verifier
from projects.main import KEY_LIMITS_NOT_ENFORCED, KEY_SWEEP_SETTINGS, app
from projects.models import (
    Base,
    GatewayKeyOperation,
    ManagedKeyLimit,
    PersonalKeyOwnerLock,
    Project,
    ProjectKey,
    ProjectKeyKind,
)
from projects.schemas import (
    GatewayLimitPeriod,
    ManagedKeyCap,
    OwnerInOrg,
    OwnerRevision,
    OwnerSweep,
    PersonalKeyRequest,
)
from sqlalchemy import create_engine, delete, insert, select, update
from sqlalchemy.orm import Session
from tests.test_budget_sweep import KEY_ID, NOW, PID, Rig, sweep
from tests.test_key_lifecycle import GatewayCalls

from tests import test_budget_sweep, test_key_lifecycle
from tests.conftest import ORG, ROUTER_BENCH, TOKEN, add_confirmed_root, postgres_url

gateway_calls = test_key_lifecycle.gateway_calls
rig = test_budget_sweep.rig
ALICE = "U-alice"
ISSUER = "company-login"
BOB = "U-bob"
OTHER_ORG = UUID(int=7)
GATEWAY_KEYS = "/admin/managed-auth/machine/projects/{}/keys/{}"


@pytest.fixture(autouse=True)
def sweep_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
    monkeypatch.setenv("PROJECTS_PERSONAL_KEY_ISSUER", ISSUER)
    for name in KEY_SWEEP_SETTINGS:
        monkeypatch.setenv(name, "dev" if name in ("GATEWAY_STAGE", "VALKYRIE_STAGE") else "configured")


def _project(client: TestClient, org: UUID = ORG, **changes: object) -> UUID:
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
    assert client.post(f"/orgs/{org}/projects", json=row, headers=TOKEN).status_code == 201
    if row["gateway_key_id"] is not None:
        with Session(app.state.bound) as session, session.begin():
            add_confirmed_root(session, project_id, UUID(str(row["gateway_key_id"])))
    return project_id


def _path(project_id: UUID, suffix: str = "", org: UUID = ORG) -> str:
    return f"/orgs/{org}/projects/{project_id}/personal-keys{suffix}"


NAMES = {"owner_issuer": ISSUER, "display_name": "alice laptop", "description": "local evals"}


def _request(client: TestClient, project_id: UUID, owner: str = ALICE, org: UUID = ORG) -> dict[str, object]:
    response = client.post(_path(project_id, org=org), json={"owner_subject": owner} | NAMES, headers=TOKEN)
    assert response.status_code == 201, response.text
    return response.json()


def _act(
    client: TestClient, project_id: UUID, key: dict[str, object], action: str, owner: str = ALICE, org: UUID = ORG
):
    body = {"owner_issuer": ISSUER, "owner_subject": owner, "expected_revision": key["revision"]}
    return client.post(_path(project_id, f"/{key['id']}/{action}", org), json=body, headers=TOKEN)


def _collected(
    client: TestClient, project_id: UUID, owner: str = ALICE, org: UUID = ORG
) -> tuple[dict[str, object], str]:
    response = _act(client, project_id, _request(client, project_id, owner, org), "collect", owner, org)
    assert response.status_code == 200, response.text
    body = response.json()
    return body["key"], body["secret"]


def _rows() -> list[ProjectKey]:
    with Session(app.state.bound) as session:
        return list(
            session.scalars(
                select(ProjectKey).where(ProjectKey.kind == ProjectKeyKind.PERSONAL).order_by(ProjectKey.created_at)
            )
        )


def _sent(calls: GatewayCalls) -> list[tuple[str, str]]:
    return [(request.method, request.url.path) for request in calls[0]]


@pytest.mark.description("A configured issuer alone cannot issue, collect, or revoke credentials before handoff.")
def test_handoff_required(client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch) -> None:
    project_id = _project(client)
    key = _request(client, project_id)
    monkeypatch.delenv("MODEL_GATEWAY_LEGACY_RETIRED")

    assert client.post(_path(project_id), json={"owner_subject": ALICE} | NAMES, headers=TOKEN).status_code == 503
    assert _act(client, project_id, key, "collect").status_code == 503
    assert _act(client, project_id, key, "revoke").status_code == 503
    (row,) = _rows()
    assert row.status == "pending_collection" and row.revision == 1
    assert row.verifier_hash is None and not row.gateway_sync_pending and not _sent(gateway_calls)


@pytest.mark.description("A change of login issuer cannot collect a personal key for the same subject.")
@pytest.mark.parametrize("stored", [ISSUER, None])
def test_other_issuer_cannot_take_a_personal_key(
    client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch, stored: str | None
) -> None:
    project_id = _project(client)
    key = _request(client, project_id)
    with Session(app.state.bound) as session, session.begin():
        session.get_one(ProjectKey, UUID(str(key["id"]))).owner_issuer = stored
    monkeypatch.setenv("PROJECTS_PERSONAL_KEY_ISSUER", "new-login")

    refused = client.post(
        _path(project_id, f"/{key['id']}/collect"),
        json={"owner_subject": ALICE, "owner_issuer": "new-login", "expected_revision": key["revision"]},
        headers=TOKEN,
    )

    assert refused.status_code == 403
    assert "secret" not in refused.json()
    assert _rows()[0].revision == key["revision"]
    assert _sent(gateway_calls) == []


@pytest.mark.description("Projects cannot issue a personal key without an owner issuer configured.")
def test_unconfigured_issuer_refuses_issue(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    project_id = _project(client)
    monkeypatch.delenv("PROJECTS_PERSONAL_KEY_ISSUER", raising=False)

    refused = client.post(_path(project_id), json={"owner_subject": ALICE} | NAMES, headers=TOKEN)

    assert refused.status_code == 503
    assert _rows() == []


@pytest.mark.description("A caller from another issuer cannot request a personal key for this stage.")
def test_issue_requires_this_stages_issuer(client: TestClient) -> None:
    project_id = _project(client)

    refused = client.post(
        _path(project_id), json=NAMES | {"owner_subject": ALICE, "owner_issuer": "foreign"}, headers=TOKEN
    )

    assert refused.status_code == 403
    assert _rows() == []


class TestPersonalKeyParity:
    @pytest.mark.description("A project lists distinct personal keys with labels, including two for the same owner.")
    @pytest.mark.usefixtures("gateway_calls")
    def test_several_personal_keys_on_one_project(self, client: TestClient) -> None:
        project_id = _project(client)

        alice, _ = _collected(client, project_id, ALICE)
        bob, _ = _collected(client, project_id, BOB)
        second_alice = _request(client, project_id, ALICE)
        listed = [
            row
            for row in client.get(f"/orgs/{ORG}/projects/{project_id}/keys", headers=TOKEN).json()["keys"]
            if row["kind"] == ProjectKeyKind.PERSONAL
        ]

        assert {(row["id"], row["owner_subject"], row["kind"], row["status"]) for row in listed} == {
            (alice["id"], ALICE, "personal", "active"),
            (bob["id"], BOB, "personal", "active"),
            (second_alice["id"], ALICE, "personal", "pending_collection"),
        }
        assert all("verifier_hash" not in row for row in listed)

        fetched = client.get(f"/orgs/{ORG}/projects/{project_id}/keys/{alice['id']}", headers=TOKEN).json()
        for field in ("display_name", "description"):
            assert {row[field] for row in listed} == {fetched[field]} == {NAMES[field]}

    @pytest.mark.description("A legacy request cannot issue a personal key until its project binding is imported.")
    def test_personal_key_requires_a_reconciled_binding(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client, gateway_key_id=None, gateway_request_id=str(uuid4()))
        path = _path(project_id)
        body = {"owner_subject": ALICE} | NAMES

        before = client.post(path, json=body, headers=TOKEN)
        with Session(app.state.bound) as session, session.begin():
            root_id = uuid4()
            session.get_one(Project, project_id).gateway_key_id = root_id
            add_confirmed_root(session, project_id, root_id)
        after = client.post(path, json=body, headers=TOKEN)

        assert (before.status_code, after.status_code) == (409, 201)
        assert _sent(gateway_calls) == []

    @pytest.mark.description(
        "Collect after the project lost its own key answers 409 and returns no secret, so a key requested before "
        "the project key was revoked never turns on."
    )
    def test_collect_refuses_a_project_whose_key_was_revoked(
        self, client: TestClient, gateway_calls: GatewayCalls
    ) -> None:
        project_id = _project(client)
        key = _request(client, project_id)
        with Session(app.state.bound) as session, session.begin():
            _ = session.execute(
                update(Project).where(Project.id == project_id).values(gateway_key_id=None, gateway_request_id=None)
            )

        response = _act(client, project_id, key, "collect")

        assert (response.status_code, response.json()) == (409, {"detail": "Project is not approved"})
        assert [(row.status, row.verifier_hash) for row in _rows()] == [("pending_collection", None)]
        assert _sent(gateway_calls) == []

    @pytest.mark.description(
        "When two collects of one key race, exactly one returns a secret, and the saved hash is that secret's."
    )
    def test_racing_collects_have_one_winner(
        self, client: TestClient, gateway_calls: GatewayCalls, tmp_path: Path
    ) -> None:
        bound = create_engine(f"sqlite:///{tmp_path / 'race.db'}", connect_args={"check_same_thread": False})
        Base.metadata.create_all(bound)
        app.dependency_overrides[engine] = lambda: bound
        app.state.bound = bound
        project_id = _project(client)
        key = _request(client, project_id)
        both_ready = Barrier(2, timeout=5)

        def collect(_attempt: int):
            _ = both_ready.wait()
            return _act(client, project_id, key, "collect")

        with ThreadPoolExecutor(2) as pool:
            responses = list(pool.map(collect, range(2)))

        codes = sorted(response.status_code for response in responses)
        (winner,) = [response.json() for response in responses if response.status_code == 200]
        assert codes == [200, 409]
        assert _rows()[0].verifier_hash == verifier(winner["secret"])

    @pytest.mark.description(
        "Collect, rotate and revoke refuse a different owner without changing the key or calling the Gateway."
    )
    @pytest.mark.parametrize("action", ["collect", "rotate", "revoke"])
    def test_only_the_owner_manages_personal_keys(
        self, client: TestClient, gateway_calls: GatewayCalls, action: str
    ) -> None:
        project_id = _project(client)
        key = _request(client, project_id) if action == "collect" else _collected(client, project_id)[0]
        gateway_calls[0].clear()
        before = [(row.id, row.status, row.revision, row.verifier_hash) for row in _rows()]

        response = _act(client, project_id, key, action, BOB)

        assert (response.status_code, _sent(gateway_calls)) == (403, [])
        assert [(row.id, row.status, row.revision, row.verifier_hash) for row in _rows()] == before

    @pytest.mark.description("Rotation replaces only the secret and leaves a failed activation queued for retry.")
    def test_rotate_retries_replacing_the_same_key(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client)
        old, old_secret = _collected(client, project_id)
        activation = json.loads(gateway_calls[0][0].content)
        gateway_calls[0].clear()
        gateway_calls[1].append(500)

        response = _act(client, project_id, old, "rotate")
        assert response.status_code == 200
        new = response.json()["key"]
        assert (new["owner_subject"], new["status"]) == (ALICE, "active")
        assert response.json()["secret"] not in (old_secret, "")
        assert new["id"] == old["id"]
        assert new["revision"] - 1 == old["revision"]
        assert _sent(gateway_calls) == [("PUT", GATEWAY_KEYS.format(project_id, new["id"]))]
        assert {str(row.id): (row.status, row.gateway_sync_pending) for row in _rows()} == {new["id"]: ("active", True)}

        sent = gateway_calls[0][0].content
        assert (json.loads(sent)["replace_verifier"], json.loads(sent)["previous"]) == (
            True,
            f"{verifier(old_secret)}/{activation['changed_at_us']:016d}",
        )
        main.push_key_changes(app.state.bound)
        assert gateway_calls[0][-1].content == sent
        assert not _rows()[0].gateway_sync_pending
        revoked = _act(client, project_id, new, "revoke")
        assert revoked.status_code == 200
        assert _act(client, project_id, revoked.json(), "rotate").status_code == 409

    @pytest.mark.description(
        "Collect on an archived project checks ownership or a missing key before it checks the project."
    )
    @pytest.mark.parametrize(("caller", "missing", "status"), [(BOB, False, 403), (ALICE, True, 404)])
    def test_collect_checks_the_key_before_the_project(
        self,
        client: TestClient,
        gateway_calls: GatewayCalls,
        caller: str,
        missing: bool,
        status: int,
    ) -> None:
        project_id = _project(client)
        key = _request(client, project_id)
        with Session(app.state.bound) as session, session.begin():
            _ = session.execute(update(Project).where(Project.id == project_id).values(archived_at=NOW))
        target = key | {"id": str(uuid4())} if missing else key

        response = _act(client, project_id, target, "collect", caller)

        assert (response.status_code, _sent(gateway_calls)) == (status, [])
        assert [(row.status, row.verifier_hash) for row in _rows()] == [("pending_collection", None)]

    @pytest.mark.description("An admin revokes a personal key without a Gateway call if it was never collected.")
    @pytest.mark.parametrize("collected", [True, False])
    def test_parity_admin_revokes_any_key(
        self, client: TestClient, gateway_calls: GatewayCalls, collected: bool
    ) -> None:
        project_id = _project(client)
        key = _collected(client, project_id)[0] if collected else _request(client, project_id)
        gateway_calls[0].clear()

        response = client.post(f"/orgs/{ORG}/projects/{project_id}/keys/{key['id']}/revoke", headers=TOKEN)
        late_collect = _act(client, project_id, key, "collect")

        assert (response.status_code, late_collect.status_code) == (204, 409)
        assert [(row.status, row.gateway_sync_pending) for row in _rows()] == [("revoked", False)]
        assert _sent(gateway_calls) == ([("DELETE", GATEWAY_KEYS.format(project_id, key["id"]))] if collected else [])

    @pytest.mark.description(
        "Deleting a project revokes its waiting personal keys too, so none can be collected afterwards."
    )
    def test_project_delete_revokes_waiting_keys(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client)
        with Session(app.state.bound) as session:
            root_id = session.get_one(Project, project_id).gateway_key_id
        key = _request(client, project_id)

        deleted = client.post(f"/orgs/{ORG}/projects/{project_id}/delete", headers=TOKEN)
        late_collect = _act(client, project_id, key, "collect")

        assert deleted.status_code == 204
        assert [(row.status, row.revision, row.gateway_sync_pending) for row in _rows()] == [("revoked", 2, False)]
        assert late_collect.status_code == 404
        assert _sent(gateway_calls) == [("DELETE", GATEWAY_KEYS.format(project_id, root_id))]

    @pytest.mark.description(
        "Unarchiving a project leaves its waiting key waiting, with nothing sent to the Gateway for it. The project "
        "key is cleared so archive itself calls nothing."
    )
    def test_unarchive_leaves_a_waiting_key_waiting(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client)
        _ = _request(client, project_id)
        with Session(app.state.bound) as session, session.begin():
            project = session.get_one(Project, project_id)
            _ = session.execute(delete(ProjectKey).where(ProjectKey.id == project.gateway_key_id))
            project.gateway_key_id = None
        archive = {"archived_at": NOW.isoformat()}
        archived = client.post(f"/orgs/{ORG}/projects/{project_id}/archive", json=archive, headers=TOKEN)
        unarchived = client.post(f"/orgs/{ORG}/projects/{project_id}/unarchive", headers=TOKEN)

        assert (archived.status_code, unarchived.status_code) == (200, 200)
        assert [(row.status, row.gateway_sync_pending) for row in _rows()] == [("pending_collection", False)]
        assert _sent(gateway_calls) == []

    @pytest.mark.description("A personal request creates a waiting key with a zero-dollar cap before any Gateway call.")
    def test_request_persists_a_zero_cap(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client)
        body = {"owner_subject": ALICE, "key_limit": {"limit_dollars": "0", "period": "weekly"}} | NAMES

        key = client.post(_path(project_id), json=body, headers=TOKEN)

        assert key.status_code == 201
        issued = key.json()
        assert (issued["kind"], issued["owner_subject"], issued["status"], issued["revision"]) == (
            "personal",
            ALICE,
            "pending_collection",
            1,
        )
        assert "secret" not in issued and "verifier_hash" not in issued
        assert _sent(gateway_calls) == []
        limits = client.get(f"/orgs/{ORG}/projects/{project_id}/key-limits", headers=TOKEN).json()
        (cap,) = limits
        assert (cap["key_id"], Decimal(cap["limit_dollars"]), cap["period"]) == (issued["id"], Decimal(0), "weekly")

    @pytest.mark.description("A capped request gets 409 without a configured spend sweep.")
    def test_a_capped_request_needs_the_sweep(
        self, client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("VALKYRIE_STAGE")
        project_id = _project(client)
        body = {"owner_subject": ALICE, "key_limit": {"limit_dollars": "7", "period": "weekly"}} | NAMES

        response = client.post(_path(project_id), json=body, headers=TOKEN)

        assert (response.status_code, response.json()["detail"], _rows()) == (409, KEY_LIMITS_NOT_ENFORCED, [])
        assert _sent(gateway_calls) == []


class TestPersonalKeyOwners:
    @pytest.mark.description("The owner list names each person with a live personal key once per org and issuer.")
    def test_lists_owners_with_live_keys(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        first, second = _project(client), _project(client)
        _ = _collected(client, first, ALICE)
        _ = _request(client, second, ALICE)
        bob, _ = _collected(client, first, BOB)
        _ = _act(client, first, bob, "revoke", BOB)

        owners = client.get("/personal-key-owners", headers=TOKEN).json()

        assert [(row["org_id"], row["owner_subject"]) for row in owners] == [(str(ORG), ALICE)]
        assert "verified_at" not in owners[0]

    @pytest.mark.description(
        "Suspension turns off an owner's active keys and blocks issuance, collection and rotation without affecting others."
    )
    def test_suspend_owner_turns_off_their_keys(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        first, second = _project(client), _project(client)
        active, _ = _collected(client, first, ALICE)
        waiting = _request(client, second, ALICE)
        _ = _collected(client, first, BOB)
        gateway_calls[0].clear()
        body = {"owner_issuer": ISSUER, "owner_subject": ALICE}

        response = client.post(
            "/personal-key-owners/suspend", json=body | {"observed_at": datetime.now(UTC).isoformat()}, headers=TOKEN
        )

        assert response.status_code == 204
        assert _sent(gateway_calls) == [("DELETE", GATEWAY_KEYS.format(first, active["id"]))]
        suspended = {str(row.id) for row in _rows() if row.suspended_at is not None}
        assert suspended == {active["id"], waiting["id"]}
        listed = client.get(f"/orgs/{ORG}/projects/{first}/keys", headers=TOKEN).json()["keys"]
        assert {
            key["owner_subject"]: key["suspended_at"] is not None
            for key in listed
            if key["kind"] == ProjectKeyKind.PERSONAL
        } == {ALICE: True, BOB: False}
        revisions = {str(row.id): row.revision for row in _rows()}
        for project_id, key, action in [(first, active, "rotate"), (second, waiting, "collect")]:
            refused = _act(client, project_id, key | {"revision": revisions[str(key["id"])]}, action)
            assert (refused.status_code, refused.json()["detail"]) == (409, "Key owner is suspended")

        refused = client.post(_path(second), json=NAMES | body, headers=TOKEN)
        assert (refused.status_code, refused.json()) == (409, {"detail": "Key owner is suspended"})
        assert len(_rows()) == 3
        assert _request(client, second, BOB)["owner_subject"] == BOB

    @pytest.mark.description(
        "A suspended person who passes the check again gets their keys back with the same ID and secret, "
        "and can rotate again."
    )
    def test_a_returning_owner_gets_their_keys_back(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client)
        key, secret = _collected(client, project_id)
        _ = client.post(
            "/personal-key-owners/suspend",
            json={"owner_issuer": ISSUER, "owner_subject": ALICE, "observed_at": datetime.now(UTC).isoformat()},
            headers=TOKEN,
        )
        gateway_calls[0].clear()

        response = client.post(
            "/personal-key-owners/verified",
            json={
                "owner_issuer": ISSUER,
                "owner_subject": ALICE,
                "org_id": str(ORG),
                "observed_at": datetime.now(UTC).isoformat(),
            },
            headers=TOKEN,
        )

        assert response.status_code == 204
        assert _sent(gateway_calls) == [("PUT", GATEWAY_KEYS.format(project_id, key["id"]))]
        assert (_rows()[0].suspended_at, _rows()[0].verifier_hash) == (None, verifier(secret))
        assert _act(client, project_id, key | {"revision": _rows()[0].revision}, "rotate").status_code == 200

    @pytest.mark.description(
        "Suspend and verified act only in the org they name: a person suspended in org B stays off there after "
        "passing the check in org A, and their org A key stays on throughout."
    )
    def test_suspension_is_scoped_to_its_org(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        here, there = _project(client), _project(client, OTHER_ORG)
        kept, _ = _collected(client, here)
        off, _ = _collected(client, there, org=OTHER_ORG)
        gateway_calls[0].clear()

        _ = client.post(
            "/personal-key-owners/suspend",
            json={
                "owner_issuer": ISSUER,
                "owner_subject": ALICE,
                "org_id": str(OTHER_ORG),
                "observed_at": datetime.now(UTC).isoformat(),
            },
            headers=TOKEN,
        )
        _ = client.post(
            "/personal-key-owners/verified",
            json={
                "owner_issuer": ISSUER,
                "owner_subject": ALICE,
                "org_id": str(ORG),
                "observed_at": datetime.now(UTC).isoformat(),
            },
            headers=TOKEN,
        )

        assert _sent(gateway_calls) == [("DELETE", GATEWAY_KEYS.format(there, off["id"]))]
        assert {str(row.id): row.suspended_at is not None for row in _rows()} == {kept["id"]: False, off["id"]: True}

    @pytest.mark.description(
        "A lifecycle change supersedes the pending operation and sends the latest serving state on the next drain."
    )
    @pytest.mark.parametrize(
        ("path", "method"),
        [("collect", "PUT"), ("revoke", "DELETE"), ("admin-revoke", "DELETE")],
    )
    def test_a_lifecycle_change_supersedes_pending_sync(
        self, client: TestClient, gateway_calls: GatewayCalls, path: str, method: str
    ) -> None:
        project_id = _project(client)
        key = _request(client, project_id) if path == "collect" else _collected(client, project_id)[0]
        with Session(app.state.bound) as session, session.begin():
            stored = session.get_one(ProjectKey, UUID(str(key["id"])))
            main.queue_key_change(stored, GatewayKeyOperation.ARCHIVE)
        gateway_calls[0].clear()

        if path == "admin-revoke":
            _ = client.post(f"/orgs/{ORG}/projects/{project_id}/keys/{key['id']}/revoke", headers=TOKEN)
        else:
            _ = _act(client, project_id, key | {"revision": _rows()[0].revision}, path)

        assert _sent(gateway_calls) == [(method, GATEWAY_KEYS.format(project_id, key["id"]))]

    @pytest.mark.description(
        "Suspend and verified answer before the Gateway push, which runs as a background task, so a slow Gateway "
        "never turns a saved suspension into a failed check."
    )
    def test_owner_routes_push_after_the_reply(
        self, client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        own, _ = _collected(client, _project(client))
        other, _ = _collected(client, _project(client), BOB)
        with Session(app.state.bound) as session, session.begin():
            main.queue_key_change(session.get_one(ProjectKey, UUID(str(other["id"]))), GatewayKeyOperation.ACTIVATE)
        pushes = MagicMock()
        monkeypatch.setattr(main, "push_key_changes", pushes)
        bound = app.state.bound
        suspend, verify = BackgroundTasks(), BackgroundTasks()

        main.suspend_personal_key_owner(
            OwnerSweep(owner_issuer=ISSUER, owner_subject=ALICE, observed_at=datetime.now(UTC)), bound, suspend
        )
        main.mark_personal_key_owner_verified(
            OwnerInOrg(owner_issuer=ISSUER, owner_subject=ALICE, org_id=ORG, observed_at=datetime.now(UTC)),
            bound,
            verify,
        )

        assert pushes.call_count == 0
        assert [task.func for task in suspend.tasks + verify.tasks] == [pushes, pushes]
        assert [task.kwargs for task in suspend.tasks + verify.tasks] == [
            {"key_ids": {UUID(str(own["id"]))}},
            {"key_ids": {UUID(str(own["id"]))}},
        ]

    @pytest.mark.description(
        "Suspend and verified push to the Gateway only when they change a suspension, so the sweep's per-person "
        "calls do not drain the queue each time."
    )
    @pytest.mark.parametrize(("route", "owner"), [("suspend", BOB), ("verified", ALICE)])
    def test_owner_routes_push_only_on_a_change(
        self, client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch, route: str, owner: str
    ) -> None:
        _ = _collected(client, _project(client))
        pushes = MagicMock()
        monkeypatch.setattr(main, "push_key_changes", pushes)
        body = {
            "owner_issuer": ISSUER,
            "owner_subject": owner,
            "org_id": str(ORG),
            "observed_at": datetime.now(UTC).isoformat(),
        }

        response = client.post(f"/personal-key-owners/{route}", json=body, headers=TOKEN)

        assert (response.status_code, pushes.call_count) == (204, 0)

    @pytest.mark.description("A key its owner revoked stays revoked when a suspended person comes back.")
    def test_a_revoked_key_stays_revoked_after_return(self, client: TestClient, gateway_calls: GatewayCalls) -> None:
        project_id = _project(client)
        key, _ = _collected(client, project_id)
        _ = _act(client, project_id, key, "revoke")
        _ = client.post(
            "/personal-key-owners/suspend",
            json={"owner_issuer": ISSUER, "owner_subject": ALICE, "observed_at": datetime.now(UTC).isoformat()},
            headers=TOKEN,
        )
        gateway_calls[0].clear()

        _ = client.post(
            "/personal-key-owners/verified",
            json={
                "owner_issuer": ISSUER,
                "owner_subject": ALICE,
                "org_id": str(ORG),
                "observed_at": datetime.now(UTC).isoformat(),
            },
            headers=TOKEN,
        )

        assert (_rows()[0].status, _sent(gateway_calls)) == ("revoked", [])

    @pytest.mark.description("Owner routes need the project service token.")
    @pytest.mark.parametrize(
        ("method", "path"),
        [("GET", "/personal-key-owners"), ("POST", "/personal-key-owners/suspend")],
    )
    def test_owner_routes_need_the_token(self, client: TestClient, method: str, path: str) -> None:
        response = client.request(method, path, json={"owner_issuer": ISSUER, "owner_subject": ALICE})

        assert response.status_code == 401


@pytest.mark.description(
    "Upgrading to 0015 starts the sign-in check clock of every existing personal key at the upgrade, not at the "
    "key's creation, so a first failed lookup after deploy suspends no older key."
)
def test_upgrade_starts_existing_personal_keys_verified_now(tmp_path: Path) -> None:
    bound = create_engine(f"sqlite:///{tmp_path / 'projects.db'}")
    config = Config(Path(__file__).parent.parent / "alembic.ini")
    with bound.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "0013")
    key_id = uuid4()
    with bound.begin() as connection:
        _ = connection.execute(
            insert(ProjectKey).values(
                id=key_id,
                project_id=uuid4(),
                kind="personal",
                owner_subject=ALICE,
                status="active",
                verifier_hash=key_id.hex * 2,
                created_at=datetime.now(UTC) - timedelta(days=30),
                revision=1,
            )
        )
    upgraded_from = datetime.now(UTC) - timedelta(seconds=1)

    with bound.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "0015")

    with bound.connect() as connection:
        verified = connection.scalar(select(ProjectKey.owner_verified_at).where(ProjectKey.id == key_id))
    assert verified is not None and verified.replace(tzinfo=UTC) >= upgraded_from


@pytest.mark.description(
    "Downgrading below 0013 refuses while personal keys exist, below 0015 while an unrevoked one is suspended, and "
    "below 0017 while service keys exist. Each works once they go.\n\n"
    "A suspended key that was then revoked does not block it."
)
@pytest.mark.parametrize(
    ("target", "kind", "suspended", "status", "refusal"),
    [
        ("0010", "personal", False, "active", "1 personal keys exist"),
        ("0013", "personal", True, "active", "1 personal keys are suspended"),
        ("0013", "personal", True, "revoked", None),
        ("0016", "service", False, "active", "1 service keys exist"),
    ],
)
def test_downgrade_refuses_while_owned_keys_exist(
    tmp_path: Path, target: str, kind: str, suspended: bool, status: str, refusal: str | None
) -> None:
    bound = create_engine(f"sqlite:///{tmp_path / 'projects.db'}")
    config = Config(Path(__file__).parent.parent / "alembic.ini")
    with bound.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
    with Session(bound) as session, session.begin():
        session.add(
            ProjectKey(
                id=uuid4(),
                project_id=uuid4(),
                kind=kind,
                owner_subject=ALICE,
                status=status,
                verifier_hash="a" * 64,
                created_at=datetime.now(UTC),
                revision=1,
                suspended_at=datetime.now(UTC) if suspended else None,
            )
        )

    if refusal is not None:
        with bound.begin() as connection, pytest.raises(RuntimeError, match=refusal):
            config.attributes["connection"] = connection
            command.downgrade(config, target)
        with bound.begin() as connection:
            _ = connection.execute(delete(ProjectKey))
    with bound.begin() as connection:
        config.attributes["connection"] = connection
        command.downgrade(config, target)
    with bound.connect() as connection:
        assert MigrationContext.configure(connection).get_current_revision() == target


@pytest.mark.description(
    "Owner transitions serialize with rotation and change the replacement instead of the revoked key."
)
def test_owner_transitions_serialize_with_rotation(gateway_calls: GatewayCalls) -> None:
    bound = create_engine(postgres_url())
    owner = str(uuid4())
    project_id = uuid4()
    root_id = uuid4()
    with Session(bound) as session, session.begin():
        test_budget_sweep.add_project(session, project_id, ORG, None)
        session.flush()
        _ = session.execute(update(Project).where(Project.id == project_id).values(gateway_key_id=root_id))
        add_confirmed_root(session, project_id, root_id)
    try:
        body = PersonalKeyRequest.model_validate({"owner_subject": owner, **NAMES})
        key = main.request_personal_key(ORG, project_id, body, bound)
        turn = OwnerRevision(owner_issuer=ISSUER, owner_subject=owner, expected_revision=key.revision)
        active = main.collect_personal_key(ORG, project_id, key.id, turn, bound, BackgroundTasks()).key
        main.push_key_changes(bound, project_id)
        with Session(bound) as guard, ThreadPoolExecutor(1) as pool:
            _ = guard.get_one(PersonalKeyOwnerLock, owner, with_for_update=True)
            suspended = pool.submit(
                main.suspend_personal_key_owner,
                OwnerSweep(owner_issuer=ISSUER, owner_subject=owner, observed_at=datetime.now(UTC)),
                bound,
                BackgroundTasks(),
            )
            with pytest.raises(FutureTimeout):
                suspended.result(timeout=0.3)
            guard.rollback()
            suspended.result(timeout=5)
        with pytest.raises(HTTPException, match="Key owner is suspended"):
            _ = main.rotate_personal_key(
                ORG,
                project_id,
                active.id,
                OwnerRevision(owner_issuer=ISSUER, owner_subject=owner, expected_revision=active.revision),
                bound,
                BackgroundTasks(),
            )
        main.mark_personal_key_owner_verified(
            OwnerInOrg(owner_issuer=ISSUER, owner_subject=owner, org_id=ORG, observed_at=datetime.now(UTC)),
            bound,
            BackgroundTasks(),
        )
        main.push_key_changes(bound, project_id)
        with Session(bound) as session:
            revision = session.get_one(ProjectKey, active.id).revision
        new = main.rotate_personal_key(
            ORG,
            project_id,
            active.id,
            OwnerRevision(owner_issuer=ISSUER, owner_subject=owner, expected_revision=revision),
            bound,
            BackgroundTasks(),
        ).key
        main.suspend_personal_key_owner(
            OwnerSweep(owner_issuer=ISSUER, owner_subject=owner, observed_at=datetime.now(UTC)),
            bound,
            BackgroundTasks(),
        )
        main.push_key_changes(bound, project_id)
        main.mark_personal_key_owner_verified(
            OwnerInOrg(owner_issuer=ISSUER, owner_subject=owner, org_id=ORG, observed_at=datetime.now(UTC)),
            bound,
            BackgroundTasks(),
        )
        with Session(bound) as session:
            assert active.id == new.id
            replacement = session.get_one(ProjectKey, new.id)
            assert (replacement.suspended_at, replacement.gateway_operation) == (None, GatewayKeyOperation.ACTIVATE)
    finally:
        with Session(bound) as session, session.begin():
            _ = session.execute(delete(ProjectKey).where(ProjectKey.project_id == project_id))
            _ = session.execute(delete(Project).where(Project.id == project_id))
            _ = session.execute(delete(PersonalKeyOwnerLock).where(PersonalKeyOwnerLock.subject == owner))
        bound.dispose()


@pytest.mark.description("Repeated rotations keep the key ID and its cap for the same spend period.")
def test_rotations_keep_one_spend_window(
    rig: Rig, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(main, "uuid4", lambda: KEY_ID)
    bound, upstream, _ = rig
    root_id = uuid4()
    with Session(bound) as session, session.begin():
        _ = session.execute(update(Project).where(Project.id == PID).values(gateway_key_id=root_id))
        add_confirmed_root(session, PID, root_id)
    org = UUID(int=1)
    cap = ManagedKeyCap(limit_dollars=Decimal(1), period=GatewayLimitPeriod.MONTHLY)
    body = PersonalKeyRequest(owner_subject=ALICE, key_limit=cap, **NAMES)
    first = main.request_personal_key(org, PID, body, bound)
    key = main.collect_personal_key(
        org,
        PID,
        first.id,
        OwnerRevision(owner_issuer=ISSUER, owner_subject=ALICE, expected_revision=1),
        bound,
        BackgroundTasks(),
    ).key
    main.push_key_changes(bound, PID)
    upstream.spend[PID] = Decimal("0.9")
    _ = sweep(rig)
    assert not any(w.method == "PUT" and "/keys/" in w.url.path for w in upstream.writes)
    upstream.writes.clear()

    for _ in range(2):
        key = main.rotate_personal_key(
            org,
            PID,
            key.id,
            OwnerRevision(owner_issuer=ISSUER, owner_subject=ALICE, expected_revision=key.revision),
            bound,
            BackgroundTasks(),
        ).key
        main.push_key_changes(bound, PID)
    assert first.id == key.id
    upstream.spend[PID] += Decimal("0.2")

    _ = sweep(rig)

    path = f"/admin/managed-auth/machine/keys/{key.id}/limit-exceeded"
    assert [(w.method, w.url.path) for w in upstream.writes if "/keys/" in w.url.path] == [("PUT", path)]
    with Session(bound) as session:
        cap = session.scalars(select(ManagedKeyLimit)).one()
        assert (cap.key_id, cap.project_id, cap.limit_dollars, cap.period) == (key.id, PID, Decimal(1), "monthly")


@pytest.mark.description("Only the login issuer that owns a key can suspend or restore it.")
def test_owner_verdict_requires_matching_issuer(
    client: TestClient, gateway_calls: GatewayCalls, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PROJECTS_PERSONAL_KEY_ISSUER", "company-login")
    _ = _collected(client, _project(client))
    activation = json.loads(gateway_calls[0][0].content)
    assert activation["owner"] == {"kind": "personal", "identity": {"issuer": "company-login", "subject": ALICE}}
    assert client.get("/personal-key-owners", headers=TOKEN).json()[0]["owner_issuer"] == "company-login"
    for action, expected in (("suspend", [False, False, True]), ("verified", [True, True, False])):
        for issuer, suspended in zip((None, "different-login", "company-login"), expected, strict=True):
            body = {"owner_subject": ALICE, "org_id": str(ORG), "observed_at": datetime.now(UTC).isoformat()}
            if issuer:
                body["owner_issuer"] = issuer
            assert client.post(f"/personal-key-owners/{action}", json=body, headers=TOKEN).status_code == 204
            assert (_rows()[0].suspended_at is not None) is suspended


@pytest.mark.description("A locally approved root waiting for Gateway activation cannot issue a personal key.")
def test_pending_project_key_blocks_personal_issue(client: TestClient, gateway_calls: GatewayCalls) -> None:
    root = uuid4()
    project_id = _project(client, gateway_key_id=str(root))
    with Session(app.dependency_overrides[engine]()) as session, session.begin():
        session.get_one(ProjectKey, root).gateway_sync_pending = True
    response = client.post(_path(project_id), json={"owner_subject": ALICE} | NAMES, headers=TOKEN)
    assert response.status_code == 409


@pytest.mark.description("The secret is returned once, even when activation or revocation needs a Gateway retry.")
def test_personal_key_reports_pending_until_gateway_ack(client: TestClient, gateway_calls: GatewayCalls) -> None:
    project_id = _project(client)
    waiting = _request(client, project_id)
    stale = _act(client, project_id, waiting | {"revision": 2}, "collect")
    assert (stale.status_code, _sent(gateway_calls)) == (409, [])

    gateway_calls[1].append(500)
    response = _act(client, project_id, waiting, "collect")
    assert response.status_code == 200
    key = response.json()["key"]
    secret = response.json()["secret"]
    assert key["status"] == "active" and key["gateway_sync_pending"] is True
    assert _rows()[0].verifier_hash == verifier(secret)
    assert _act(client, project_id, key, "collect").status_code == 409
    url = f"/orgs/{ORG}/projects/{project_id}/keys/{key['id']}"
    for pending in (True, False):
        if not pending:
            main.push_key_changes(app.state.bound)
        stored = client.get(url, headers=TOKEN)
        assert stored.json()["gateway_sync_pending"] is pending
        assert "secret" not in stored.json() and "verifier_hash" not in stored.json()
        assert secret not in stored.text
    attempts = [request.content for request in gateway_calls[0]]
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert json.loads(attempts[0])["verifier_hash"] == verifier(secret)

    gateway_calls[1].append(503)
    assert _act(client, project_id, key, "revoke").status_code == 503
    revoked = client.get(url, headers=TOKEN).json()
    assert (revoked["status"], revoked["revision"]) == ("revoked", key["revision"] + 1)
    assert revoked["gateway_sync_pending"] is True
    assert _sent(gateway_calls)[-1] == ("DELETE", GATEWAY_KEYS.format(project_id, key["id"]))
    retry = _act(client, project_id, revoked, "revoke")
    assert retry.status_code == 200
    assert retry.json() == client.get(url, headers=TOKEN).json() == revoked | {"gateway_sync_pending": False}
