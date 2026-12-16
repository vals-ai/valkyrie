from concurrent.futures import Future, ThreadPoolExecutor
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from projects.main import app
from sqlalchemy import text

from tests.conftest import ORG, ROUTER_BENCH, TOKEN

OTHER_ORG = UUID("00000000-0000-0000-0000-0000000000a2")
KEY = {"provider": "openai", "account": "acct_1", "key_id": "key_1"}
LINKS = f"/orgs/{ORG}/raw-key-links"


def _project(client: TestClient, handle: str, org: UUID = ORG) -> str:
    row = ROUTER_BENCH | {"id": str(uuid4()), "handle": handle, "name": handle}
    assert client.post(f"/orgs/{org}/projects", json=row, headers=TOKEN).status_code == 201
    return str(row["id"])


def _link(client: TestClient, project_handle: str, org: UUID = ORG) -> int:
    body = KEY | {"project_handle": project_handle}
    return client.put(f"/orgs/{org}/raw-key-links", json=body, headers=TOKEN).status_code


def _links(client: TestClient, org: UUID = ORG) -> list[dict[str, str]]:
    return client.get(f"/orgs/{org}/raw-key-links", headers=TOKEN).json()


@pytest.mark.description("A linked raw key is listed with its project's ID and handle, for its own org only.")
def test_link_is_listed_with_its_project(client: TestClient) -> None:
    project_id = _project(client, "router")

    assert _link(client, "router") == 200
    assert _links(client) == [KEY | {"project_id": project_id, "handle": "router"}]
    assert _links(client, OTHER_ORG) == []


@pytest.mark.description("Linking a key again moves it to the new project, so a key has one link.")
def test_second_link_replaces_the_first(client: TestClient) -> None:
    _ = _project(client, "router")
    _ = _link(client, "router")
    second = _project(client, "infra")

    assert _link(client, "infra") == 200
    assert _links(client) == [KEY | {"project_id": second, "handle": "infra"}]


@pytest.mark.description(
    "A link to a project that is unknown, deleted or in another org is refused with 404 and stores nothing."
)
@pytest.mark.parametrize("project", ["unknown", "deleted", "other_org"])
def test_link_needs_a_live_project_in_the_org(client: TestClient, project: str) -> None:
    if project == "deleted":
        project_id = _project(client, "router")
        assert client.post(f"/orgs/{ORG}/projects/{project_id}/delete", headers=TOKEN).status_code == 204
    elif project == "other_org":
        _ = _project(client, "router", OTHER_ORG)

    assert _link(client, "router") == 404
    assert _links(client) == []


@pytest.mark.description("Deleting a project hides its key links from the list.")
def test_deleted_project_hides_its_links(client: TestClient) -> None:
    project_id = _project(client, "router")
    _ = _link(client, "router")

    assert client.post(f"/orgs/{ORG}/projects/{project_id}/delete", headers=TOKEN).status_code == 204
    assert _links(client) == []


@pytest.mark.description(
    "Removing a link returns 204 whether or not the key was linked, leaves the key unlinked, "
    "and preserves both a different key in this org and the same key in another org."
)
@pytest.mark.parametrize("linked", [True, False])
@pytest.mark.parametrize("field", ["provider", "account", "key_id"])
def test_remove_link(client: TestClient, linked: bool, field: str) -> None:
    other = _project(client, "router", OTHER_ORG)
    assert _link(client, "router", OTHER_ORG) == 200
    own = _project(client, "router")
    neighbor = KEY | {field: "other"}
    assert client.put(LINKS, json=neighbor | {"project_handle": "router"}, headers=TOKEN).status_code == 200
    if linked:
        assert _link(client, "router") == 200

    assert client.delete(LINKS, params=KEY, headers=TOKEN).status_code == 204
    assert _links(client) == [neighbor | {"project_id": own, "handle": "router"}]
    assert _links(client, OTHER_ORG) == [KEY | {"project_id": other, "handle": "router"}]


@pytest.mark.description("Every raw key link route refuses a caller without the project service token with 401.")
@pytest.mark.parametrize("method", ["GET", "PUT", "DELETE"])
def test_routes_need_the_service_token(client: TestClient, method: str) -> None:
    assert client.request(method, LINKS, headers={"Authorization": "Bearer wrong"}).status_code == 401


@pytest.mark.description(
    "Two concurrent first saves both succeed and leave one raw key link on PostgreSQL, "
    "since the upsert on the link's key turns the second insert into an update."
)
def test_concurrent_first_saves_leave_one_link(pg_client: TestClient) -> None:
    org = uuid4()
    project_id = _project(pg_client, "router", org)
    with ThreadPoolExecutor(max_workers=2) as workers:
        first = workers.submit(_link, pg_client, "router", org)
        second = workers.submit(_link, pg_client, "router", org)
        assert [first.result(), second.result()] == [200, 200]
    assert _links(pg_client, org) == [KEY | {"project_id": project_id, "handle": "router"}]


@pytest.mark.description(
    "On PostgreSQL a move onto a project that is being deleted waits for the delete, then gets 404, "
    "and the key keeps its old link."
)
def test_a_move_onto_a_project_deleted_mid_move_keeps_the_old_link(pg_client: TestClient) -> None:
    org = uuid4()
    old = _project(pg_client, "router", org)
    new = _project(pg_client, "infra", org)
    assert _link(pg_client, "router", org) == 200
    with app.state.bound.connect() as deleting:
        _ = deleting.execute(text("SELECT 1 FROM project WHERE id = :id FOR UPDATE"), {"id": new})
        _ = deleting.execute(text("UPDATE project SET deleted_at = now() WHERE id = :id"), {"id": new})
        with ThreadPoolExecutor(max_workers=1) as workers:
            moving = workers.submit(_link, pg_client, "infra", org)
            done_while_deleting = moving.done() or _settled(moving)
            deleting.commit()
            status = moving.result(timeout=10)
    assert (done_while_deleting, status) == (False, 404)
    assert _links(pg_client, org) == [KEY | {"project_id": old, "handle": "router"}]


def _settled(future: "Future[int]") -> bool:
    try:
        _ = future.result(timeout=1)
    except TimeoutError:
        return False
    return True


@pytest.mark.description(
    "When two orgs link the same raw key, each org's list returns only its own link, never the other org's."
)
def test_the_same_key_in_two_orgs_stays_two_labels(client: TestClient) -> None:
    own = _project(client, "router")
    other = _project(client, "infra", OTHER_ORG)
    assert (_link(client, "router"), _link(client, "infra", OTHER_ORG)) == (200, 200)

    assert _links(client) == [KEY | {"project_id": own, "handle": "router"}]
    assert _links(client, OTHER_ORG) == [KEY | {"project_id": other, "handle": "infra"}]
