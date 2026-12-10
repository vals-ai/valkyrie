from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from tests.factories import make_benchmark
from tests.utils import TEST_ORG_ID
from tracker.database.models import RunGroup, RunVariant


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


@pytest.mark.description("A run group's detail names the user who started each run in a variant.")
def test_run_group_detail_shows_who_started_each_run(client: TestClient, database_session: Session) -> None:
    group = RunGroup(org_id=TEST_ORG_ID, project_id=uuid4(), name="sweep", created_by_email="ana@vals.ai")
    variant = RunVariant(group_id=group.id, identity="hello", benchmark_name="hello", agent_name="agent")
    base = datetime(2026, 1, 1, tzinfo=UTC)
    runs = [
        make_benchmark("hello", started_at=base + timedelta(minutes=index), started_by_email=email)
        for index, email in enumerate(["ana@vals.ai", "ben@vals.ai", None])
    ]
    for run in runs:
        run.group_id, run.variant_id = group.id, variant.id
    database_session.add_all([group, variant, *runs])
    database_session.commit()

    detail = client.get(f"/run-groups/{group.id}", headers={"X-Api-Key": "fake"})

    assert detail.status_code == 200, detail.text
    assert [(run["id"], run["started_by_email"]) for run in detail.json()["variants"][0]["runs"]] == [
        (str(runs[0].id), "ana@vals.ai"),
        (str(runs[1].id), "ben@vals.ai"),
        (str(runs[2].id), None),
    ]
