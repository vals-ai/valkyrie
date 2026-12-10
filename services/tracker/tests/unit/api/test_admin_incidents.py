import json
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi.testclient import TestClient

from main import app
from tracker import config
from tracker.api import admin
from tracker.auth.identity import LoginIdentity
from tracker.clients import status_page

_client = TestClient(app)

RESOURCES = [
    {"id": "11", "attributes": {"public_name": "Platform API", "resource_id": 5261663}},
    {"id": "12", "attributes": {"public_name": "Valkyrie Tracker", "resource_id": 5261665}},
]
MONITORS = [
    {
        "id": "5261665",
        "attributes": {"pronounceable_name": "Valkyrie Tracker", "url": "https://t.test/health", "status": "up"},
    },
    {
        "id": "5396466",
        "attributes": {
            "pronounceable_name": "Valkyrie Tracker (dev)",
            "url": "https://d.test/health",
            "status": "down",
        },
    },
    {"id": "5396467", "attributes": {"pronounceable_name": "Usage API", "status": "up", "paused": True}},
]


class FakeStatusPage:
    def __init__(self) -> None:
        self.reports: list[dict[str, Any]] = []
        self.updates: dict[str, list[dict[str, Any]]] = {}
        self.posts: list[tuple[str, dict[str, Any]]] = []
        self.break_reads_on_post = False
        self.reads_fail = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer status-token"
        if request.method == "GET" and self.reads_fail:
            return httpx.Response(502, json={"errors": "Bad gateway"})
        if request.method == "GET" and request.url.path == "/api/v2/monitors":
            page = int(request.url.params["page"])
            more = {"next": "https://uptime.betterstack.com/api/v2/monitors?page=2"} if page == 1 else {"next": None}
            return httpx.Response(200, json={"data": MONITORS[:2] if page == 1 else MONITORS[2:], "pagination": more})
        path = request.url.path.split("/status-pages/272329", 1)[1]
        if request.method == "GET" and path == "/resources":
            return httpx.Response(200, json={"data": RESOURCES})
        if request.method == "GET" and path == "/status-reports":
            return httpx.Response(200, json={"data": self.reports, "pagination": {"first": None, "last": None}})
        if request.method == "GET" and path.endswith("/status-updates"):
            return httpx.Response(200, json={"data": self.updates[path.split("/")[2]]})
        body = json.loads(request.content)
        self.posts.append((path, body))
        self.reads_fail = self.break_reads_on_post
        if path == "/status-reports":
            report_id = str(900 + len(self.reports))
            report = {
                "id": report_id,
                "attributes": {
                    "title": body["title"],
                    "starts_at": "2026-12-07T10:00:00Z",
                    "ends_at": None,
                    "aggregate_state": body["affected_resources"][0]["status"],
                    "affected_resources": body["affected_resources"],
                },
            }
            self.reports.append(report)
            self.updates[report_id] = [self._update(report_id, body, "2026-12-07T10:00:00Z")]
            return httpx.Response(201, json={"data": report})
        report_id = path.split("/")[2]
        report = next(item for item in self.reports if item["id"] == report_id)
        report["attributes"]["affected_resources"] = body["affected_resources"]
        if all(item["status"] == "resolved" for item in body["affected_resources"]):
            report["attributes"]["aggregate_state"] = "resolved"
            report["attributes"]["ends_at"] = "2026-12-07T11:00:00Z"
        update = self._update(report_id, body, "2026-12-07T11:00:00Z")
        self.updates[report_id].append(update)
        return httpx.Response(201, json={"data": update})

    def _update(self, report_id: str, body: dict[str, Any], published_at: str) -> dict[str, Any]:
        return {
            "id": f"{report_id}-{len(self.updates.get(report_id, []))}",
            "attributes": {
                "message": body["message"],
                "published_at": published_at,
                "affected_resources": body["affected_resources"],
            },
        }


@pytest.fixture
def fake_status_page(monkeypatch: pytest.MonkeyPatch) -> FakeStatusPage:
    fake = FakeStatusPage()
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    monkeypatch.setattr(config, "STATUS_PAGE_API_TOKEN", "status-token")
    monkeypatch.setattr(config, "STATUS_PAGE_ID", "272329")
    monkeypatch.setattr(status_page, "status_page_transport", lambda: httpx.MockTransport(fake.handle))
    login = LoginIdentity("U-staff", "google-staff", "ada@vals.ai", {}, None)
    monkeypatch.setattr(admin, "get_current_login", AsyncMock(return_value=login))
    return fake


class TestAdminIncidents:
    @pytest.mark.description(
        "Staff open, update and resolve an incident on status.vals.ai, and the list marks which monitors on every page the status page shows."
    )
    def test_incident_lifecycle(self, fake_status_page: FakeStatusPage) -> None:
        opened = _client.post(
            "/admin/incidents",
            json={
                "title": "Elevated Tracker errors",
                "message": "We are investigating.",
                "affected": [{"resource_id": "12", "status": "degraded"}],
                "notify": False,
            },
        )
        assert opened.status_code == 201, opened.text
        incident = opened.json()
        assert (incident["title"], incident["state"], incident["resolved"]) == (
            "Elevated Tracker errors",
            "degraded",
            False,
        )
        assert fake_status_page.posts[0] == (
            "/status-reports",
            {
                "title": "Elevated Tracker errors",
                "message": "We are investigating.",
                "report_type": "manual",
                "affected_resources": [{"status_page_resource_id": "12", "status": "degraded"}],
                "notify_subscribers": False,
            },
        )

        resolved = _client.post(
            f"/admin/incidents/{incident['id']}/updates",
            json={"message": "Fixed.", "affected": [{"resource_id": "12", "status": "resolved"}]},
        )
        assert resolved.status_code == 201, resolved.text
        body = resolved.json()
        assert body["resolved"] is True
        assert [update["message"] for update in body["updates"]] == ["Fixed.", "We are investigating."]
        assert fake_status_page.posts[1][1]["notify_subscribers"] is True

        listed = _client.get("/admin/incidents").json()
        assert listed["configured"] is True
        assert [resource["name"] for resource in listed["resources"]] == ["Platform API", "Valkyrie Tracker"]
        assert [item["id"] for item in listed["incidents"]] == [incident["id"]]
        assert [(item["name"], item["status"], item["public"]) for item in listed["monitors"]] == [
            ("Valkyrie Tracker", "up", True),
            ("Valkyrie Tracker (dev)", "down", False),
            ("Usage API", "paused", False),
        ]

    @pytest.mark.description(
        "A write that status.vals.ai accepted returns 201 even when the read after it fails, so staff never repost it."
    )
    def test_accepted_writes_survive_failed_reads(self, fake_status_page: FakeStatusPage) -> None:
        fake_status_page.break_reads_on_post = True

        opened = _client.post(
            "/admin/incidents",
            json={
                "title": "Slow runs",
                "message": "Looking.",
                "affected": [{"resource_id": "11", "status": "degraded"}],
            },
        )
        fake_status_page.reads_fail = False
        updated = _client.post(
            f"/admin/incidents/{opened.json()['id']}/updates",
            json={"message": "Still looking.", "affected": [{"resource_id": "11", "status": "downtime"}]},
        )

        assert (opened.status_code, updated.status_code) == (201, 201)
        assert [update["message"] for update in updated.json()["updates"]] == ["Still looking."]
        assert len(fake_status_page.posts) == 2

    @pytest.mark.description("Without a status page token the list reports unconfigured and posting returns 503.")
    def test_unconfigured_tracker(self, fake_status_page: FakeStatusPage, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(config, "STATUS_PAGE_API_TOKEN", None)

        listed = _client.get("/admin/incidents")
        posted = _client.post(
            "/admin/incidents",
            json={"title": "Down", "message": "Down.", "affected": [{"resource_id": "12", "status": "downtime"}]},
        )

        assert listed.json() == {"configured": False, "resources": [], "incidents": [], "monitors": []}
        assert posted.status_code == 503
        assert fake_status_page.posts == []

    @pytest.mark.description("An update to an incident that is not on the status page returns 404 and posts nothing.")
    def test_unknown_incident(self, fake_status_page: FakeStatusPage) -> None:
        response = _client.post(
            "/admin/incidents/123/updates",
            json={"message": "Fixed.", "affected": [{"resource_id": "12", "status": "resolved"}]},
        )

        assert response.status_code == 404
        assert fake_status_page.posts == []

    @pytest.mark.description("Logins without a verified `@vals.ai` email get a 404 from the incident routes.")
    def test_incidents_hidden_from_external_logins(
        self, fake_status_page: FakeStatusPage, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        login = LoginIdentity("U-ext", "google-ext", "eve@acme.com", {}, None)
        monkeypatch.setattr(admin, "get_current_login", AsyncMock(return_value=login))

        listed = _client.get("/admin/incidents")
        posted = _client.post(
            "/admin/incidents",
            json={"title": "Down", "message": "Down.", "affected": [{"resource_id": "12", "status": "downtime"}]},
        )

        assert (listed.status_code, posted.status_code) == (404, 404)
        assert fake_status_page.posts == []
