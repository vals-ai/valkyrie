import os
import socket
import subprocess
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from main import app
from tests.utils import TEST_ORG_ID
import tracker.repositories.project as project_repository
from tracker.auth.identity import LoginIdentity, get_current_login
from tracker.clients.projects import ProjectServiceClient
from tracker.database.models import DEFAULT_ORG_NAME


@pytest.mark.description(
    "Tracker keeps service registration disabled before the cutover. "
    "A simulated issuer allows registration and collection but does not confirm activation for rotation."
)
@pytest.mark.parametrize("simulated_issuer", [False, True])
def test_service_key_through_tracker_and_projects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, simulated_issuer: bool
) -> None:
    projects = Path(__file__).resolve().parents[5] / "projects"
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    service_token = uuid4().hex
    env = {name: os.environ[name] for name in ("PATH", "HOME") if name in os.environ} | {
        "DATABASE_URL": f"sqlite:///{tmp_path / 'projects.sqlite'}",
        "PROJECT_SERVICE_TOKEN": service_token,
        "MODEL_GATEWAY_URL": "http://127.0.0.1:1",
        "MODEL_GATEWAY_PROJECT_AUTH_KEY": "local-gateway-key",
        "VALKYRIE_STAGE": "development",
    }
    command = ["uv", "run", "--frozen", "python", "-m"]
    subprocess.run([*command, "alembic", "upgrade", "head"], cwd=projects, env=env, check=True, timeout=90)
    application = "projects.main:app"
    if simulated_issuer:
        (tmp_path / "issuer.py").write_text(
            "from projects.main import app, require_new_key_owner_support\n"
            "app.dependency_overrides[require_new_key_owner_support] = lambda: None\n"
        )
        application = "issuer:app"
    with (
        subprocess.Popen(
            [*command, "uvicorn", application, "--app-dir", str(tmp_path), "--host", "127.0.0.1", "--port", str(port)],
            cwd=projects,
            env=env,
        ) as server,
        httpx.Client(base_url=url, headers={"Authorization": f"Bearer {service_token}"}) as projects_client,
    ):
        try:
            deadline = monotonic() + 30
            while True:
                try:
                    projects_client.get("/health", timeout=1).raise_for_status()
                    break
                except httpx.HTTPError:
                    if server.poll() is not None or monotonic() >= deadline:
                        raise
                    sleep(0.1)
            project_id = str(uuid4())
            seeded = projects_client.post(
                f"/orgs/{TEST_ORG_ID}/projects",
                json={
                    "id": project_id,
                    "handle": "service-key-proof",
                    "name": "Service key proof",
                    "spend_type": "development",
                    "gateway_key_id": str(uuid4()),
                    "created_at": "2026-12-06T12:00:00Z",
                },
            )
            assert seeded.status_code == 201, seeded.text
            monkeypatch.setattr(project_repository, "project_service", lambda: ProjectServiceClient(projects_client))
            identity = LoginIdentity(
                "U-admin", "U-admin", "admin@example.com", {DEFAULT_ORG_NAME: ()}, DEFAULT_ORG_NAME, ("platform-admin",)
            )
            monkeypatch.setitem(app.dependency_overrides, get_current_login, lambda: identity)
            monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", str(simulated_issuer).lower())
            monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")
            tracker = TestClient(app, headers={"Authorization": "Bearer session"})
            try:
                service = tracker.post("/gateway-services", json={"name": "local-proof"})
                if not simulated_issuer:
                    assert service.status_code == 503
                    assert service.json() == {"detail": "Projects does not own Gateway keys"}
                    return
                assert service.status_code == 201, service.text
                registered = service.json()
                base = f"/projects/by-id/{project_id}"
                issued = tracker.post(
                    f"{base}/service-keys",
                    json={"service_id": registered["id"], "display_name": "Runner", "description": "Local proof"},
                )
                assert tracker.get("/gateway-services").json() == [registered]
                assert tracker.get(f"/gateway-services/{registered['id']}").json() == registered
                assert issued.status_code == 201, issued.text
                key_id = issued.json()["id"]
                collect = f"{base}/service-keys/{key_id}/collect"
                body = {"expected_revision": issued.json()["revision"]}
                collected = tracker.post(collect, json=body)
                assert collected.status_code == 200, collected.text
                assert collected.json()["secret"]
                stored = tracker.get(f"{base}/keys/{key_id}")
                assert stored.status_code == 200, stored.text
                assert stored.json() == collected.json()["key"]
                assert tracker.post(collect, json=body).status_code == 409
                rotated = tracker.post(
                    f"{base}/service-keys/{key_id}/rotate", json={"expected_revision": stored.json()["revision"]}
                )
                assert rotated.status_code == 409
                assert rotated.json() == {"detail": "Gateway has not confirmed the current key activation"}
                assert tracker.get(f"{base}/keys/{key_id}").json() == stored.json()
            finally:
                tracker.close()
        finally:
            server.terminate()
