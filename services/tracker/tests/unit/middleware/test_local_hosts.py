from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from tracker.local import config
from tracker.local.resources import LocalResources
from tracker.middleware.local_hosts import LocalTrustedHostMiddleware


@pytest.mark.description("A private Tracker listener accepts its configured hostname and IP-based ALB health checks.")
@pytest.mark.parametrize("private", [True, False])
def test_local_host_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, private: bool) -> None:
    monkeypatch.setattr(config, "resources", LocalResources(data_root=tmp_path))
    if private:
        monkeypatch.setenv("TRACKER_PRIVATE_HOSTNAME", "tracker.customer.example")
    else:
        monkeypatch.delenv("TRACKER_PRIVATE_HOSTNAME", raising=False)
    app = FastAPI()
    app.add_middleware(LocalTrustedHostMiddleware)

    def handler() -> dict[str, bool]:
        return {"ok": True}

    app.add_api_route("/health", handler)
    app.add_api_route("/test", handler)
    with TestClient(app) as client:
        assert client.get("/health", headers={"host": "127.0.0.1:8000"}).status_code == 200
        assert client.get("/health", headers={"host": "10.1.2.3:8000"}).status_code == (200 if private else 400)
        assert client.get("/test", headers={"host": "tracker.customer.example"}).status_code == (
            200 if private else 400
        )
        assert client.get("/test", headers={"host": "10.1.2.3:8000"}).status_code == 400
        assert client.get("/health", headers={"host": "unrelated.example"}).status_code == 400
