import pytest

from fastapi.testclient import TestClient
from pytest import mark


@pytest.mark.description("Listing agents returns nothing when the org has no recorded agents.")
def test_agents_empty_when_none_recorded(client: TestClient) -> None:
    response = client.get(
        "/agents",
        headers={"X-Api-Key": "fake"},
    )

    assert response.status_code == 200
    assert response.json()["agents"] == []


@pytest.mark.description(
    (
        "The agents catalog must not be readable without authentication.\n"
        "\n"
        "Test cases:\n"
        "- A request without a bearer session receives 401."
    )
)
@mark.parametrize(("method", "path"), [("GET", "/agents"), ("PUT", "/agents/demo"), ("DELETE", "/agents/demo")])
def test_agents_unauth_401(client: TestClient, method: str, path: str) -> None:
    response = client.request(method, path)

    assert response.status_code == 401
