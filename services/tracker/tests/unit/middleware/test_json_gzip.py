import pytest
from fastapi import FastAPI, Response
from fastapi.testclient import TestClient

from tracker.middleware.json_gzip import JsonGZipMiddleware


@pytest.mark.description(
    "A large JSON response is gzipped for a client that accepts gzip, and an archive is sent as is."
)
def test_only_json_responses_are_gzipped() -> None:
    app = FastAPI()
    app.add_middleware(JsonGZipMiddleware, minimum_size=1000)
    app.add_api_route("/json", lambda: {"values": ["x" * 100] * 100})
    app.add_api_route("/tar", lambda: Response(b"x" * 10_000, media_type="application/x-tar"))

    with TestClient(app) as client:
        json_response = client.get("/json", headers={"Accept-Encoding": "gzip"})
        tar_response = client.get("/tar", headers={"Accept-Encoding": "gzip"})

    assert json_response.headers["content-encoding"] == "gzip"
    assert json_response.json() == {"values": ["x" * 100] * 100}
    assert "content-encoding" not in tar_response.headers
    assert tar_response.content == b"x" * 10_000
