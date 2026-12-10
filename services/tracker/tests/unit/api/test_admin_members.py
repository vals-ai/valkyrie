from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from main import app
from tracker import config
from tracker.api import admin, admin_members
from tracker.auth.identity import LoginIdentity

_client = TestClient(app)
_NOW = datetime(2026, 12, 9, 18, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _staff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AUTH_REQUIRED", True)
    login = LoginIdentity("U-staff", "google-staff", "ada@vals.ai", {}, None)
    monkeypatch.setattr(admin, "get_current_login", AsyncMock(return_value=login))
    admin_members.members_cache.clear()


def _frozen_now(tz: object) -> datetime:
    return _NOW


def _user(email: str, joined: str, tenants: list[str], status: str = "enabled") -> dict[str, Any]:
    created = int(datetime.fromisoformat(joined).replace(tzinfo=UTC).timestamp())
    return {
        "email": email,
        "status": status,
        "createdTime": created,
        "userTenants": [{"tenantId": tenant} for tenant in tenants],
    }


@pytest.mark.description(
    "Members are enabled Descope users in at least one organization, counted once each and grouped by the week they joined."
)
def test_members_count_unique_users_and_weekly_growth(monkeypatch: pytest.MonkeyPatch) -> None:
    management = MagicMock()
    management.user.search_all.return_value = {
        "users": [
            _user("ada@vals.ai", "2026-11-20T12:00:00", ["vals"]),
            _user("bo@acme.com", "2026-12-01T12:00:00", ["acme", "beta"]),
            _user("cy@acme.com", "2026-12-08T12:00:00", ["acme"]),
            _user("dee@acme.com", "2026-12-08T12:00:00", ["acme"], status="disabled"),
            _user("eve@nowhere.com", "2026-12-08T12:00:00", []),
        ]
    }
    management.tenant.load_all.return_value = {
        "tenants": [{"id": "acme", "name": "Acme"}, {"id": "beta", "name": "Beta"}, {"id": "vals"}, {"id": "empty"}]
    }
    monkeypatch.setattr(admin_members, "descope_management", lambda: management)
    monkeypatch.setattr(admin_members, "datetime", MagicMock(now=_frozen_now, fromtimestamp=datetime.fromtimestamp))

    body = _client.get("/admin/members", params={"weeks": 3}).json()

    assert (body["total_members"], body["staff_members"]) == (3, 1)
    assert (body["organizations"], body["organizations_with_members"]) == (4, 3)
    assert [(week["week_start"], week["new_members"], week["total_members"]) for week in body["weeks"]] == [
        ("2026-11-23", 0, 1),
        ("2026-11-30", 1, 2),
        ("2026-12-07", 1, 3),
    ]
    assert [(org["name"], org["members"]) for org in body["top_organizations"]] == [
        ("Acme", 2),
        ("Beta", 1),
        ("vals", 1),
    ]


@pytest.mark.description("Without a Descope management key the members route returns a 503.")
def test_members_need_descope(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(admin_members, "descope_management", lambda: None)

    assert _client.get("/admin/members").status_code == 503
