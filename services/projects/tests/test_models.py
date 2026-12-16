import httpx
import pytest
from fastapi.testclient import TestClient

from projects import gateway as gateway_module
from projects import main
from projects.gateway import GatewayClient
from tests.conftest import TOKEN

REGISTRY_PAYLOAD: dict[str, object] = {
    "models": {
        "provider/public-b": {"label": "Public B", "metadata": {}},
        "provider/public-a": {"label": "Public A", "metadata": {}},
        "provider/internal-only": {"label": "Internal Only", "metadata": {"internal_only": True}},
        "provider/approved-only": {"metadata": {"approved_identities_only": True}},
        "provider/deprecated": {"metadata": {"deprecated": True}},
        "provider/realtime": {"metadata": {"realtime": True}},
        "provider/router": {"metadata": {"router": True}},
        "decision/example": {"provider_name": "decision"},
        "tinker_decision/example": {"provider_name": "tinker_decision"},
        "devin/adaptive": {"provider_name": "devin"},
        "factory/router": {"provider_name": "factory"},
        "cursor/example": {},
    }
}


def _mock_gateway(
    monkeypatch: pytest.MonkeyPatch,
    handler: httpx.MockTransport,
) -> None:
    main.clear_model_catalog_cache()
    real_client = httpx.Client

    def mock_client(
        *,
        base_url: str,
        headers: dict[str, str],
        timeout: httpx.Timeout,
    ) -> httpx.Client:
        return real_client(base_url=base_url, headers=headers, timeout=timeout, transport=handler)

    monkeypatch.setattr(gateway_module.httpx, "Client", mock_client)
    client = GatewayClient("https://gateway.test", "secret-key")
    monkeypatch.setattr(main, "registry_gateway", lambda: client)


class TestListModels:
    @pytest.mark.description(
        "`GET /models` returns sorted public models and excludes internal, approved-only, deprecated, realtime, router, decision, and CLI-only entries."
    )
    def test_public_catalog_excludes_non_public_models(
        self,
        client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "prod")
        _mock_gateway(
            monkeypatch,
            httpx.MockTransport(lambda _request: httpx.Response(200, json=REGISTRY_PAYLOAD)),
        )

        response = client.get("/models", headers=TOKEN)

        assert response.status_code == 200
        assert response.json() == {
            "models": ["provider/public-a", "provider/public-b"],
            "labels": {"provider/public-a": "Public A", "provider/public-b": "Public B"},
        }

    @pytest.mark.description(
        "`GET /models` ignores `include_internal=true` outside `dev` so production never exposes internal models."
    )
    def test_prod_ignores_include_internal(
        self,
        client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "prod")
        _mock_gateway(
            monkeypatch,
            httpx.MockTransport(lambda _request: httpx.Response(200, json=REGISTRY_PAYLOAD)),
        )

        response = client.get("/models", params={"include_internal": True}, headers=TOKEN)

        assert response.status_code == 200
        assert response.json() == {
            "models": ["provider/public-a", "provider/public-b"],
            "labels": {"provider/public-a": "Public A", "provider/public-b": "Public B"},
        }

    @pytest.mark.description(
        "`GET /models` includes internal and approved-identity models in `dev` when `include_internal=true`."
    )
    def test_dev_includes_internal_when_requested(
        self,
        client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "dev")
        _mock_gateway(
            monkeypatch,
            httpx.MockTransport(lambda _request: httpx.Response(200, json=REGISTRY_PAYLOAD)),
        )

        response = client.get("/models", params={"include_internal": True}, headers=TOKEN)

        assert response.status_code == 200
        assert response.json() == {
            "models": [
                "provider/approved-only",
                "provider/internal-only",
                "provider/public-a",
                "provider/public-b",
            ],
            "labels": {
                "provider/internal-only": "Internal Only",
                "provider/public-a": "Public A",
                "provider/public-b": "Public B",
            },
        }

    @pytest.mark.description("`GET /models` caches the gateway response across requests within the TTL window.")
    def test_caches_catalog_responses(
        self,
        client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "prod")
        calls = 0

        def respond(_request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            return httpx.Response(200, json=REGISTRY_PAYLOAD)

        _mock_gateway(monkeypatch, httpx.MockTransport(respond))

        first = client.get("/models", headers=TOKEN)
        second = client.get("/models", headers=TOKEN)

        assert first.status_code == 200
        assert second.status_code == 200
        assert calls == 1

    @pytest.mark.description("`GET /models` requests the Model Gateway registry with `include_alt_keys=false`.")
    def test_requests_registry_without_alt_keys(
        self,
        client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "prod")
        seen: list[str] = []

        def respond(request: httpx.Request) -> httpx.Response:
            seen.append(f"{request.url.path}?{request.url.query.decode()}")
            return httpx.Response(200, json=REGISTRY_PAYLOAD)

        _mock_gateway(monkeypatch, httpx.MockTransport(respond))

        response = client.get("/models", headers=TOKEN)

        assert response.status_code == 200
        assert seen == ["/registry?include_alt_keys=false"]

    @pytest.mark.description("`GET /models` returns 503 when the Model Gateway catalog payload is invalid.")
    def test_invalid_gateway_payload_returns_503(
        self,
        client: TestClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("VALKYRIE_STAGE", "prod")
        _mock_gateway(
            monkeypatch,
            httpx.MockTransport(lambda _request: httpx.Response(200, json={"unexpected": True})),
        )

        response = client.get("/models", headers=TOKEN)

        assert response.status_code == 503
