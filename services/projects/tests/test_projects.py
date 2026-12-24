from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
import httpx
from fastapi.testclient import TestClient
from sqlalchemy import select

from projects import main, usage_spend
from projects.main import app
from projects.models import Project, ProjectLimit
from sqlalchemy.orm import Session
from tests.conftest import ORG, ROUTER_BENCH, TOKEN


def _create(client: TestClient, row: dict[str, object], org: UUID = ORG) -> None:
    assert client.post(f"/orgs/{org}/projects", json=row, headers=TOKEN).status_code == 201


def _row(**changes: object) -> dict[str, object]:
    return {"id": str(uuid4())} | ROUTER_BENCH | changes


def _handles(client: TestClient) -> list[tuple[str, str]]:
    listed = client.get(f"/orgs/{ORG}/projects", params={"include_archived": True}, headers=TOKEN).json()
    return [(project["handle"], project["name"]) for project in listed["projects"]]


def _project(client: TestClient, project_id: object, org: UUID = ORG) -> dict[str, object] | None:
    response = client.get(f"/orgs/{org}/projects/{project_id}", headers=TOKEN)

    return None if response.status_code == 404 else response.json()


def _stored(row: dict[str, object], **changes: object) -> dict[str, object]:
    return row | {"created_at": "2026-11-01T12:00:00+00:00"} | changes


_CHANGES: dict[str, object] = {
    "name": "Router Q4",
    "spend_type": "internal",
    "subcategory": None,
    "customer": None,
    "extra_tags": {},
}


class TestListProjects:
    @pytest.mark.description("A created project lists in Tracker's `GET /projects` body and keeps both Gateway IDs.")
    def test_create_lists_as_tracker_body(self, client: TestClient) -> None:
        row = _row()

        _create(client, row)

        listed = client.get(f"/orgs/{ORG}/projects", headers=TOKEN).json()
        assert listed == {
            "projects": [
                {
                    "id": row["id"],
                    "handle": "router-bench",
                    "name": "Router Bench",
                    "spend_type": "customer",
                    "subcategory": "new_benchmark_generation",
                    "customer": "acme",
                    "extra_tags": {"engagement": "q4"},
                    "created_at": "2026-11-01T12:00:00+00:00",
                    "created_by_email": "owner@vals.ai",
                    "archived_at": None,
                }
            ]
        }
        with Session(app.state.bound) as session:
            saved = session.get_one(Project, UUID(str(row["id"])))
            gateway_ids = {
                "gateway_request_id": str(saved.gateway_request_id),
                "gateway_key_id": str(saved.gateway_key_id),
            }
        assert gateway_ids.items() <= ROUTER_BENCH.items()

    @pytest.mark.description("Archived projects are listed only when `include_archived` is true.")
    def test_lists_archived_only_on_request(self, client: TestClient) -> None:
        _create(client, _row(archived_at="2026-11-02T12:00:00Z"))

        hidden = client.get(f"/orgs/{ORG}/projects", headers=TOKEN).json()
        shown = client.get(f"/orgs/{ORG}/projects", params={"include_archived": True}, headers=TOKEN).json()

        assert hidden == {"projects": []}
        assert [project["archived_at"] for project in shown["projects"]] == ["2026-11-02T12:00:00+00:00"]

    @pytest.mark.description("The catalog lists all projects and only adds available budget spend on request.")
    def test_catalog_lists_every_project(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        other_org = UUID("00000000-0000-0000-0000-0000000000a0")
        live, archived, deleted = _row(), _row(handle="old", name="Old", archived_at="2026-11-02T12:00:00Z"), _row()
        _create(client, live)
        _create(client, archived, other_org)
        _create(client, deleted, other_org)
        uncapped = _row(handle="uncapped", name="Uncapped")
        _create(client, uncapped)
        imported = datetime(2026, 11, 2, 10, 30, tzinfo=UTC)
        with Session(app.state.bound) as session:
            for row in (live, archived, deleted):
                session.add(
                    ProjectLimit(
                        project_id=UUID(str(row["id"])),
                        limit_dollars=Decimal("25"),
                        gateway_started_at=imported if row is archived else None,
                        version=1,
                        updated_at=imported,
                    )
                )
            session.commit()
        assert client.post(f"/orgs/{other_org}/projects/{deleted['id']}/delete", headers=TOKEN).status_code == 204

        requests: list[dict[str, Any]] = []
        truncated = False

        def post(path: str, payload: dict[str, Any]) -> httpx.Response:
            assert path == "/aggregate/windows"
            requests.append(payload)
            live_org = payload["filters"]["org"] == str(ORG)
            return httpx.Response(
                200,
                request=httpx.Request("POST", f"http://usage.test{path}"),
                json={
                    "rows": [{"project": live["id"], "cost": "12.34"}] if live_org else [],
                    "asOf": "2026-12-21T23:55:00Z",
                    "truncated": live_org and truncated,
                },
            )

        monkeypatch.setenv("USAGE_API_URL", "http://usage.test")
        monkeypatch.setenv("GATEWAY_STAGE", "dev")
        reader = usage_spend.UsageSpend()
        monkeypatch.setattr(reader, "_post", post)
        monkeypatch.setattr(usage_spend, "usage_spend", lambda: reader)

        catalog = client.get("/projects", headers=TOKEN).json()["projects"]

        assert [(project["id"], project["org_id"]) for project in catalog] == [
            (archived["id"], str(other_org)),
            (deleted["id"], str(other_org)),
            (live["id"], str(ORG)),
            (uncapped["id"], str(ORG)),
        ]
        assert catalog[0] == {
            "id": archived["id"],
            "org_id": str(other_org),
            "handle": "old",
            "name": "Old",
            "spend_type": "customer",
            "created_at": "2026-11-01T12:00:00+00:00",
            "archived_at": "2026-11-02T12:00:00+00:00",
            "deleted_at": None,
            "limit_dollars": "25.0000000000",
            "budget_started_at": "2026-11-02T10:30:00Z",
        }
        assert catalog[1]["deleted_at"] is not None
        assert not requests
        assert all("spend_usd" not in project for project in catalog)

        response = client.get("/projects", params={"include_spend": True}, headers=TOKEN)

        assert response.status_code == 200, response.text
        assert response.json()["projects"] == [
            catalog[0] | {"spend_usd": "0"},
            catalog[1],
            catalog[2] | {"spend_usd": "12.34"},
            catalog[3],
        ]
        assert [(request["filters"], request["windows"]) for request in requests] == [
            ({"org": str(other_org)}, [{"value": archived["id"], "start": imported.isoformat()}]),
            ({"org": str(ORG)}, [{"value": live["id"], "start": "2026-11-01T00:00:00+00:00"}]),
        ]

        truncated = True
        partial = client.get("/projects", params={"include_spend": True}, headers=TOKEN)

        assert partial.status_code == 200, partial.text
        assert partial.json()["projects"] == [
            catalog[0] | {"spend_usd": "0"},
            catalog[1],
            catalog[2],
            catalog[3],
        ]

    @pytest.mark.description("Project routes return 401 without the project service token.")
    @pytest.mark.parametrize("path", [f"/orgs/{ORG}/projects", "/projects"])
    def test_rejects_missing_token(self, client: TestClient, path: str) -> None:
        response = client.get(path)

        assert response.status_code == 401


class TestProjectRoutes:
    @pytest.mark.description("A created project returns 201 with both Gateway IDs and shows in the org's list.")
    def test_create_returns_the_full_row(self, client: TestClient) -> None:
        row = _row()

        response = client.post(f"/orgs/{ORG}/projects", json=row, headers=TOKEN)

        assert response.status_code == 201
        assert response.json() == _stored(row)
        assert _handles(client) == [("router-bench", "Router Bench")]

    @pytest.mark.description(
        "A create gets 409 when its handle, trimmed lower-cased name or ID is taken, the ID in any org."
    )
    def test_create_refuses_taken_handle_name_or_id(self, client: TestClient) -> None:
        row = _row()
        assert client.post(f"/orgs/{ORG}/projects", json=row, headers=TOKEN).status_code == 201

        for taken in (_row(name="Other"), _row(handle="other", name=" router bench ")):
            assert client.post(f"/orgs/{ORG}/projects", json=taken, headers=TOKEN).status_code == 409
        assert client.post(f"/orgs/{uuid4()}/projects", json=row, headers=TOKEN).status_code == 409

    @pytest.mark.description(
        "A save stores the metadata Tracker's `PUT /projects/{handle}` changes and leaves every other field as it was."
    )
    def test_save_changes_only_tracker_metadata(self, client: TestClient) -> None:
        row = _row()
        _create(client, row)

        response = client.put(f"/orgs/{ORG}/projects/{row['id']}", json=_CHANGES, headers=TOKEN)

        assert response.status_code == 200
        assert _project(client, row["id"]) == _stored(row, **_CHANGES)

    @pytest.mark.description(
        "A refused save leaves the org's projects as they were.\n\n"
        "Test cases:\n"
        "- An unknown project ID gets 404.\n"
        "- A name another project has after trimming and lower-casing gets 409.\n"
        "- A body without a name gets 422."
    )
    def test_save_refusals(self, client: TestClient) -> None:
        one, two = _row(handle="one", name="One"), _row(handle="two", name="Two")
        _create(client, one)
        _create(client, two)

        assert client.put(f"/orgs/{ORG}/projects/{uuid4()}", json=_CHANGES, headers=TOKEN).status_code == 404
        taken = _CHANGES | {"name": " two "}
        assert client.put(f"/orgs/{ORG}/projects/{one['id']}", json=taken, headers=TOKEN).status_code == 409
        nameless = {"spend_type": "internal"}
        assert client.put(f"/orgs/{ORG}/projects/{one['id']}", json=nameless, headers=TOKEN).status_code == 422
        assert _handles(client) == [("one", "One"), ("two", "Two")]

    @pytest.mark.description(
        "Archiving keeps the first archive time, and unarchiving clears it.\n\n"
        "Test cases:\n"
        "- A second archive returns the first archive time.\n"
        "- An unarchive returns the project with no archive time.\n"
        "- An unknown project ID gets 404."
    )
    def test_archive_and_unarchive(self, client: TestClient) -> None:
        row = _row(gateway_key_id=None)
        _create(client, row)
        path = f"/orgs/{ORG}/projects/{row['id']}"

        for archived_at in ("2026-11-02T12:00:00Z", "2026-11-03T12:00:00Z"):
            response = client.post(f"{path}/archive", json={"archived_at": archived_at}, headers=TOKEN)
            assert response.json()["archived_at"] == "2026-11-02T12:00:00+00:00"

        assert client.post(f"{path}/unarchive", headers=TOKEN).json()["archived_at"] is None
        assert client.post(f"/orgs/{ORG}/projects/{uuid4()}/unarchive", headers=TOKEN).status_code == 404

    @pytest.mark.parametrize(
        ("method", "suffix", "body"),
        [
            ("GET", "", None),
            ("PUT", "", _CHANGES),
            ("POST", "/archive", {"archived_at": "2026-11-02T12:00:00Z"}),
            ("POST", "/unarchive", None),
            ("POST", "/gateway-key-id", {"gateway_key_id": "00000000-0000-0000-0000-0000000000c1"}),
            ("POST", "/gateway-request", {"gateway_request_id": "00000000-0000-0000-0000-0000000000c2"}),
            ("POST", "/delete", None),
        ],
    )
    @pytest.mark.description(
        "A per-project route called under another org's path gets 404 and leaves the project as it was."
    )
    def test_other_org_gets_404(
        self, client: TestClient, method: str, suffix: str, body: dict[str, object] | None
    ) -> None:
        row = _row(gateway_key_id=None)
        _create(client, row)

        response = client.request(method, f"/orgs/{uuid4()}/projects/{row['id']}{suffix}", json=body, headers=TOKEN)

        assert response.status_code == 404
        assert _project(client, row["id"]) == _stored(row)

    @pytest.mark.parametrize(
        ("method", "suffix"),
        [
            ("POST", ""),
            ("GET", "/{id}"),
            ("PUT", "/{id}"),
            ("POST", "/{id}/archive"),
            ("POST", "/{id}/unarchive"),
            ("POST", "/{id}/gateway-key-id"),
            ("POST", "/{id}/gateway-request"),
        ],
    )
    @pytest.mark.description("A per-project route returns 401 without the project service token.")
    def test_routes_reject_missing_token(self, client: TestClient, method: str, suffix: str) -> None:
        response = client.request(method, f"/orgs/{ORG}/projects" + suffix.format(id=uuid4()), json={})

        assert response.status_code == 401

    @pytest.mark.parametrize(
        ("suffix", "field"), [("gateway-key-id", "gateway_key_id"), ("gateway-request", "gateway_request_id")]
    )
    @pytest.mark.description(
        "The first Gateway key or request ID set on a project stays, and a later one gets the first back."
    )
    def test_first_gateway_id_wins(self, client: TestClient, suffix: str, field: str) -> None:
        row = _row(**{field: None})
        _create(client, row)
        first, second = str(uuid4()), str(uuid4())

        for value in (first, second):
            response = client.post(f"/orgs/{ORG}/projects/{row['id']}/{suffix}", json={field: value}, headers=TOKEN)
            assert response.status_code == 200
            assert response.json()[field] == first
        assert _project(client, row["id"]) == _stored(row, **{field: first})


def _record_archives(monkeypatch: pytest.MonkeyPatch) -> list[tuple[UUID, bool]]:
    sent: list[tuple[UUID, bool]] = []

    def record(project_id: UUID, archived: bool) -> None:
        sent.append((project_id, archived))

    monkeypatch.setattr(main, "set_project_archived", record)
    return sent


class TestArchiveGateway:
    @pytest.mark.description(
        "Archive and unarchive send the flag to the Gateway only for a project with a key.\n\n"
        "Test cases:\n"
        "- A project with a key sends archive, then unarchive.\n"
        "- A project with no key sends nothing."
    )
    def test_sends_flag_only_with_key(self, client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
        sent = _record_archives(monkeypatch)
        keyed, keyless = _row(), _row(handle="keyless", name="Keyless", gateway_key_id=None)
        for row in (keyed, keyless):
            _create(client, row)
            path = f"/orgs/{ORG}/projects/{row['id']}"
            archived = client.post(f"{path}/archive", json={"archived_at": "2026-11-02T12:00:00Z"}, headers=TOKEN)
            assert archived.status_code == 200
            assert client.post(f"{path}/unarchive", headers=TOKEN).status_code == 200

        assert sent == [(UUID(str(keyed["id"])), True), (UUID(str(keyed["id"])), False)]

    @pytest.mark.parametrize(
        ("suffix", "body", "archived_at"),
        [
            ("archive", {"archived_at": "2026-11-03T12:00:00Z"}, None),
            ("unarchive", None, "2026-11-02T12:00:00+00:00"),
        ],
    )
    @pytest.mark.description(
        "A Gateway failure on archive or unarchive returns 503 and leaves the archive time as it was."
    )
    def test_gateway_failure_returns_503(
        self,
        client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
        suffix: str,
        body: dict[str, str] | None,
        archived_at: str | None,
    ) -> None:
        def refuse(_project_id: UUID, _archived: bool) -> None:
            raise httpx.ConnectError("gateway down")

        monkeypatch.setattr(main, "set_project_archived", refuse)
        row = _row(archived_at=archived_at)
        _create(client, row)

        response = client.post(f"/orgs/{ORG}/projects/{row['id']}/{suffix}", json=body, headers=TOKEN)

        assert (response.status_code, response.json()["detail"]) == (503, "The Gateway failed")
        assert _project(client, row["id"]) == _stored(row)


class TestDeletedProjects:
    @pytest.mark.description(
        "A deleted project is hidden from every route, and its handle and name can be used again.\n\n"
        "Test cases:\n"
        "- A delete needs the token, returns 204, and a second delete gets 404.\n"
        "- Read, list, save, archive, unarchive and the key route no longer see it.\n"
        "- A list with `include_deleted` still returns it.\n"
        "- A new project with the same handle and name is created."
    )
    def test_delete_hides_the_project(self, client: TestClient) -> None:
        row = _row(gateway_key_id=None)
        path = f"/orgs/{ORG}/projects/{row['id']}"
        assert client.post(f"/orgs/{ORG}/projects", json=row, headers=TOKEN).status_code == 201

        assert client.post(f"{path}/delete").status_code == 401
        assert client.post(f"{path}/delete", headers=TOKEN).status_code == 204
        assert client.post(f"{path}/delete", headers=TOKEN).status_code == 404

        assert _project(client, row["id"]) is None
        assert _handles(client) == []

        everything = client.get(f"/orgs/{ORG}/projects?include_archived=true&include_deleted=true", headers=TOKEN)
        assert [project["id"] for project in everything.json()["projects"]] == [row["id"]]
        assert client.put(path, json=_CHANGES, headers=TOKEN).status_code == 404
        assert (
            client.post(f"{path}/archive", json={"archived_at": "2026-11-02T12:00:00Z"}, headers=TOKEN).status_code
            == 404
        )
        assert client.post(f"{path}/unarchive", headers=TOKEN).status_code == 404
        key = {"gateway_key_id": "00000000-0000-0000-0000-0000000000c1"}
        assert client.post(f"{path}/gateway-key-id", json=key, headers=TOKEN).status_code == 404

        request = {"gateway_request_id": "00000000-0000-0000-0000-0000000000c2"}
        assert client.post(f"{path}/gateway-request", json=request, headers=TOKEN).status_code == 404
        with Session(app.state.bound) as session:
            stored = select(Project.__table__.c["deleted_at"], Project.archived_at, Project.gateway_key_id)
            kept = session.execute(stored.where(Project.id == UUID(str(row["id"])))).one()
        assert kept[0] is not None
        assert kept[1:] == (None, None)
        assert client.post(f"/orgs/{ORG}/projects", json=_row(), headers=TOKEN).status_code == 201
        assert _handles(client) == [("router-bench", "Router Bench")]
