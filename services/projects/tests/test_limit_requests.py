from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, update
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from projects import gateway, main
from projects.database import engine
from projects.main import app
from projects.models import Base, Project, ProjectLimit, ProjectLimitRequest

ORG = UUID("00000000-0000-0000-0000-0000000000a1")
TOKEN = {"Authorization": "Bearer project-token"}
ROW = {"handle": "router-bench", "name": "Router Bench", "spend_type": "customer", "created_at": "2026-11-01T12:00:00Z"}
RAISE = {"limit_dollars": "120", "reason": "full rerun", "requested_by_email": "member@vals.ai"}
ADMIN = {"decided_by_email": "admin@vals.ai"}


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[Decimal]]:
    monkeypatch.setenv("PROJECT_SERVICE_TOKEN", "project-token")
    bound = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(bound)
    app.dependency_overrides[engine] = lambda: bound
    app.state.bound = bound
    pushed: list[Decimal] = []

    def record(_project: Project, limit: ProjectLimit) -> None:
        pushed.append(limit.limit_dollars)

    monkeypatch.setattr(gateway, "put_project_budget", record)
    yield pushed
    app.dependency_overrides.clear()


client = TestClient(app)


def _project(org: UUID = ORG) -> str:
    project_id = str(uuid4())
    assert client.post(f"/orgs/{org}/projects", json={"id": project_id} | ROW, headers=TOKEN).status_code == 201
    return project_id


def _file(project_id: str, org: UUID = ORG) -> dict[str, str]:
    response = client.post(f"/orgs/{org}/projects/{project_id}/limit-requests", json=RAISE, headers=TOKEN)
    assert response.status_code == 201, response.text
    return response.json()


def _decide(project_id: str, request_id: str, action: str, org: UUID = ORG) -> int:
    url = f"/orgs/{org}/projects/{project_id}/limit-requests/{request_id}/{action}"
    return client.post(url, json=ADMIN, headers=TOKEN).status_code


def _listed(project_id: str) -> list[dict[str, str]]:
    return client.get(f"/orgs/{ORG}/projects/{project_id}/limit-requests", headers=TOKEN).json()


def _limit(project_id: str) -> tuple[Decimal, str | None] | None:
    with Session(app.state.bound) as session:
        saved = session.get(ProjectLimit, UUID(project_id))
        return None if saved is None else (saved.limit_dollars, saved.reason)


class TestLimitRequests:
    @pytest.mark.description("A request for a project's first limit leaves the project uncapped and the Gateway alone.")
    def test_first_limit_request_stays_pending(self, sent: list[Decimal]) -> None:
        project_id = _project()

        filed = _file(project_id)

        assert (filed["status"], Decimal(filed["limit_dollars"])) == ("pending", Decimal(120))
        assert filed["requested_by_email"] == RAISE["requested_by_email"]
        assert (_limit(project_id), sent) == (None, [])

    @pytest.mark.description("Raising an existing limit to $500 takes effect immediately, but $500.01 needs review.")
    @pytest.mark.usefixtures("sent")
    def test_auto_approval_at_the_limit(self) -> None:
        project_id = _project()
        path = f"/orgs/{ORG}/projects/{project_id}"
        assert client.put(f"{path}/limit", json={"limit_dollars": "490"}, headers=TOKEN).status_code == 200

        response = client.post(f"{path}/limit-requests", json=RAISE | {"limit_dollars": "500"}, headers=TOKEN)

        assert response.status_code == 201, response.text

        approved: dict[str, str | None] = response.json()

        assert approved["status"] == "approved"
        assert approved["decided_at"] is not None
        assert approved["decided_by_email"] is None
        assert _limit(project_id) == (Decimal(500), RAISE["reason"])

        response = client.post(f"{path}/limit-requests", json=RAISE | {"limit_dollars": "500.01"}, headers=TOKEN)

        assert response.status_code == 201, response.text

        pending: dict[str, str | None] = response.json()

        assert pending["status"] == "pending"
        assert pending["decided_at"] is None
        assert pending["decided_by_email"] is None
        assert _limit(project_id) == (Decimal(500), RAISE["reason"])

        assert {item["id"]: item["status"] for item in _listed(project_id)} == {
            approved["id"]: "approved",
            pending["id"]: "pending",
        }

    @pytest.mark.description("A full organization queue blocks new requests across projects until a decision.")
    @pytest.mark.usefixtures("sent")
    def test_pending_limit_by_org(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("projects.main.MAX_LIMIT_REQUESTS_PER_ORG", 1)
        first = _project()
        filed = _file(first)
        second = str(uuid4())
        body = ROW | {"id": second, "handle": "other", "name": "Other"}
        assert client.post(f"/orgs/{ORG}/projects", json=body, headers=TOKEN).status_code == 201

        url = f"/orgs/{ORG}/projects/{second}/limit-requests"
        blocked = client.post(url, json=RAISE, headers=TOKEN)

        assert blocked.status_code == 409
        assert "Daily" in blocked.json()["detail"]
        with Session(app.state.bound) as session:
            _ = session.execute(update(ProjectLimitRequest).values(created_at=datetime.now(UTC) - timedelta(days=2)))
            session.commit()
        assert client.post(url, json=RAISE, headers=TOKEN).status_code == 409
        assert _listed(second) == []
        other = uuid4()
        assert _file(_project(other), other)["status"] == "pending"
        assert _decide(first, filed["id"], "deny") == 200
        assert _file(second)["status"] == "pending"

    @pytest.mark.description("Deleted projects count toward the daily limit but leave the pending queue.")
    @pytest.mark.usefixtures("sent")
    def test_deletion_does_not_reset_daily_limit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("projects.main.MAX_LIMIT_REQUESTS_PER_ORG", 1)
        first = _project()
        _ = _file(first)
        assert client.post(f"/orgs/{ORG}/projects/{first}/delete", headers=TOKEN).status_code == 204
        second = _project()
        url = f"/orgs/{ORG}/projects/{second}/limit-requests"
        assert client.post(url, json=RAISE, headers=TOKEN).status_code == 409
        with Session(app.state.bound) as session:
            _ = session.execute(update(ProjectLimitRequest).values(created_at=datetime.now(UTC) - timedelta(days=2)))
            session.commit()
        assert _file(second)["status"] == "pending"

    @pytest.mark.description("Approving a raise saves its limit and reason through the limit setter and pushes it.")
    def test_approval_sets_and_pushes_the_limit(self, sent: list[Decimal], monkeypatch: pytest.MonkeyPatch) -> None:
        project_id = _project()
        filed = _file(project_id)
        project_lookup = Mock(wraps=vars(main)["_project"])
        monkeypatch.setattr(main, "_project", project_lookup)

        assert _decide(project_id, filed["id"], "approve") == 200

        assert project_lookup.call_args.kwargs["lock"] is True
        assert _limit(project_id) == (Decimal(120), "full rerun")
        assert sent == [Decimal(120)]
        (listed,) = _listed(project_id)
        assert (listed["status"], listed["decided_by_email"]) == ("approved", ADMIN["decided_by_email"])

    @pytest.mark.parametrize("target", ["520", "600"])
    @pytest.mark.description(
        "A raise that no longer exceeds the limit answers 409 and stays pending without another push."
    )
    def test_approval_rejects_a_superseded_raise(self, sent: list[Decimal], target: str) -> None:
        project_id = _project()
        path = f"/orgs/{ORG}/projects/{project_id}"
        assert client.put(f"{path}/limit", json={"limit_dollars": "80"}, headers=TOKEN).status_code == 200
        requests = [
            client.post(f"{path}/limit-requests", json=RAISE | {"limit_dollars": amount}, headers=TOKEN)
            for amount in (target, "600")
        ]
        assert all(response.status_code == 201 for response in requests)
        lower, higher = [response.json()["id"] for response in requests]
        assert _decide(project_id, higher, "approve") == 200

        response = client.post(f"{path}/limit-requests/{lower}/approve", json=ADMIN, headers=TOKEN)

        assert response.status_code == 409, response.text
        assert response.json()["detail"] == "Requested limit must exceed the project's current limit"
        assert _limit(project_id) == (Decimal(600), "full rerun")
        assert sent == [Decimal(80), Decimal(600)]
        assert {item["id"]: item["status"] for item in _listed(project_id)} == {lower: "pending", higher: "approved"}
        with Session(app.state.bound) as session:
            saved = session.get(ProjectLimit, UUID(project_id))
            assert saved is not None
            assert saved.version == 2

    @pytest.mark.description("A denied raise leaves the limit alone and answers 409 to any second decision.")
    def test_a_denied_raise_cannot_be_decided_again(self, sent: list[Decimal]) -> None:
        project_id = _project()
        filed = _file(project_id)

        assert _decide(project_id, filed["id"], "deny") == 200

        assert _decide(project_id, filed["id"], "approve") == 409
        assert _decide(project_id, filed["id"], "deny") == 409
        assert (_limit(project_id), sent) == (None, [])

    @pytest.mark.description("Another org or an unknown raise answers 404, and no token answers 401.")
    def test_refuses_other_orgs_and_missing_tokens(self, sent: list[Decimal]) -> None:
        project_id = _project()
        filed = _file(project_id)

        assert _decide(project_id, filed["id"], "approve", org=uuid4()) == 404
        assert _decide(project_id, str(uuid4()), "approve") == 404
        assert client.post(f"/orgs/{ORG}/projects/{project_id}/limit-requests", json=RAISE).status_code == 401
        assert client.get(f"/orgs/{uuid4()}/projects/{project_id}/limit-requests", headers=TOKEN).status_code == 404
        assert (_limit(project_id), sent) == (None, [])

    @pytest.mark.description("A project's raises list newest first.")
    def test_lists_newest_first(self, sent: list[Decimal]) -> None:
        project_id = _project()
        first, second = _file(project_id), _file(project_id)

        assert [item["id"] for item in _listed(project_id)] == [second["id"], first["id"]]

    @pytest.mark.description("The queue lists every org's raises newest first with their org, and filters by status.")
    def test_the_queue_spans_orgs(self, sent: list[Decimal]) -> None:
        other = uuid4()
        mine, theirs = _project(), _project(other)
        first, second = _file(mine), _file(theirs, other)
        assert _decide(mine, first["id"], "deny") == 200

        queue = client.get("/limit-requests", headers=TOKEN).json()
        pending = client.get("/limit-requests", params={"status": "pending"}, headers=TOKEN).json()

        assert [(item["id"], item["org_id"]) for item in queue] == [(second["id"], str(other)), (first["id"], str(ORG))]
        assert [item["id"] for item in pending] == [second["id"]]
        assert client.get("/limit-requests").status_code == 401
