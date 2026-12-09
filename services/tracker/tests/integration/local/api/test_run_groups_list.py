from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from tests.utils import TEST_ORG_ID
from tracker.database.models import RunGroup


@pytest.mark.description("Run groups list newest first by default, and `order_by=asc` lists them oldest first.")
def test_list_run_groups_orders_by_creation_time(client: TestClient, database_session: Session) -> None:
    base = datetime(2026, 1, 1, tzinfo=UTC)
    groups = [
        RunGroup(
            org_id=TEST_ORG_ID, project_id=uuid4(), name=f"group-{index}", created_at=base + timedelta(minutes=index)
        )
        for index in range(3)
    ]
    database_session.add_all(groups)
    database_session.commit()
    names = [group.name for group in groups]

    newest = client.get("/run-groups", headers={"X-Api-Key": "fake"})
    oldest = client.get("/run-groups", params={"order_by": "asc"}, headers={"X-Api-Key": "fake"})

    assert [group["name"] for group in newest.json()["groups"]] == names[::-1]
    assert [group["name"] for group in oldest.json()["groups"]] == names
