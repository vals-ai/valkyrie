from __future__ import annotations

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from main import app
from tracker import config
from tracker.api import models as models_api
from tracker.auth.identity import get_current_org
from tracker.clients.projects import ProjectServiceUnavailableError
from tracker.database.models import Org


class _StubProjectService:
    def __init__(
        self,
        models: list[str] | None = None,
        labels: dict[str, str] | None = None,
        error: Exception | None = None,
    ) -> None:
        self._models = models or []
        self._labels = labels or {}
        self._error = error
        self.calls: list[bool] = []

    def models(self, *, include_internal: bool = False) -> tuple[list[str], dict[str, str]]:
        self.calls.append(include_internal)
        if self._error is not None:
            raise self._error
        return list(self._models), dict(self._labels)


def _org(name: str) -> Org:
    return Org(id=uuid4(), name=name)


@pytest.fixture
def models_client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    models_api.clear_model_catalog_cache()
    client = TestClient(app)
    yield client
    app.dependency_overrides.pop(get_current_org, None)
    models_api.clear_model_catalog_cache()


class TestModelsEndpoint:
    @pytest.mark.description("`GET /models` requests only public models in `prod` even for the `vals.ai` organization.")
    def test_prod_requests_public_models_only(
        self,
        models_client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        stub = _StubProjectService(
            ["provider/public-a", "provider/public-b"],
            {"provider/public-a": "Public A", "provider/public-b": "Public B"},
        )
        monkeypatch.setattr(config, "VALKYRIE_STAGE", "prod")
        monkeypatch.setattr(models_api, "project_service", lambda: stub)
        app.dependency_overrides[get_current_org] = lambda: _org("vals.ai")

        response = models_client.get("/models")

        assert response.status_code == 200
        assert response.json() == {
            "models": ["provider/public-a", "provider/public-b"],
            "labels": {"provider/public-a": "Public A", "provider/public-b": "Public B"},
        }
        assert stub.calls == [False]

    @pytest.mark.description(
        "`GET /models` requests internal models in `dev` for `vals.ai` and excludes them for external organizations."
    )
    def test_dev_gates_internal_models_by_org(
        self,
        models_client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        stub = _StubProjectService(["provider/public-a"])
        monkeypatch.setattr(config, "VALKYRIE_STAGE", "dev")
        monkeypatch.setattr(models_api, "project_service", lambda: stub)

        app.dependency_overrides[get_current_org] = lambda: _org("vals.ai")
        vals_response = models_client.get("/models")

        app.dependency_overrides[get_current_org] = lambda: _org("external-org")
        external_response = models_client.get("/models")

        assert vals_response.status_code == 200
        assert external_response.status_code == 200
        assert stub.calls == [True, False]

    @pytest.mark.description("`GET /models` caches catalog responses per visibility scope across requests.")
    def test_caches_models_per_scope(
        self,
        models_client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        stub = _StubProjectService(["provider/public-a"])
        monkeypatch.setattr(config, "VALKYRIE_STAGE", "prod")
        monkeypatch.setattr(models_api, "project_service", lambda: stub)
        app.dependency_overrides[get_current_org] = lambda: _org("external-org")

        assert models_client.get("/models").status_code == 200
        assert models_client.get("/models").status_code == 200
        assert stub.calls == [False]

    @pytest.mark.description("`GET /models` returns 503 when the project service is unavailable.")
    def test_returns_503_when_project_service_unavailable(
        self,
        models_client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        stub = _StubProjectService(error=ProjectServiceUnavailableError("down"))
        monkeypatch.setattr(config, "VALKYRIE_STAGE", "prod")
        monkeypatch.setattr(models_api, "project_service", lambda: stub)
        app.dependency_overrides[get_current_org] = lambda: _org("external-org")

        response = models_client.get("/models")

        assert response.status_code == 503
