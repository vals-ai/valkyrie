import json
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest

from tracker.auth.oidc import load_install_oidc_auth, load_oidc_auth


@pytest.fixture
def oidc_settings(tmp_path: Path) -> dict[str, str]:
    principals = tmp_path / "principals.json"
    keys = tmp_path / "keys.json"
    principals.write_text(json.dumps({"organization": "customer", "principals": {}}))
    keys.write_text(json.dumps({"organization": "customer", "keys": []}))

    return {
        "issuer": "https://identity.customer.example/",
        "audience": "https://tracker.customer.example",
        "jwks_url": "https://identity.customer.example/.well-known/jwks.json",
        "principals_file": str(principals),
        "local_keys_file": str(keys),
    }


@pytest.mark.description("OIDC configuration remains opt-in and rejects incomplete or insecure trust settings.")
class TestOIDCSettings:
    @pytest.mark.description("No OIDC settings leave hosted and explicit local-key authentication unchanged.")
    def test_disabled(self) -> None:
        assert load_oidc_auth(issuer="", audience="", jwks_url="", principals_file="", local_keys_file="") is None

    @pytest.mark.parametrize("field", ["issuer", "audience", "jwks_url", "principals_file", "local_keys_file"])
    @pytest.mark.description("Partial OIDC configuration fails before the Tracker can serve requests.")
    def test_incomplete(self, oidc_settings: dict[str, str], field: str) -> None:
        oidc_settings[field] = ""

        with pytest.raises(ValueError, match="OIDC requires"):
            load_oidc_auth(**oidc_settings)

    @pytest.mark.parametrize("field", ["issuer", "jwks_url"])
    @pytest.mark.parametrize(
        "url",
        [
            "http://identity.customer.internal/",
            "https://user:password@identity.customer.example/",
            "https://identity.customer.example/?key=secret",
            "https://identity.customer.example/#fragment",
            "file:///etc/signing-keys.json",
        ],
    )
    @pytest.mark.description("Issuer and signing-key URLs require HTTPS and cannot include credentials or query data.")
    def test_insecure_url(self, oidc_settings: dict[str, str], field: str, url: str) -> None:
        oidc_settings[field] = url

        with pytest.raises(ValueError, match="OIDC URLs require HTTPS"):
            load_oidc_auth(**oidc_settings)

    @pytest.mark.description("The OIDC tenant cannot differ from the explicit customer access-key tenant.")
    def test_tenant_mismatch(self, oidc_settings: dict[str, str]) -> None:
        Path(oidc_settings["principals_file"]).write_text(json.dumps({"organization": "other", "principals": {}}))

        with pytest.raises(ValueError, match="same organization"):
            load_oidc_auth(**oidc_settings)

    @pytest.mark.description("A fully configured OIDC boundary preserves the exact issuer string.")
    def test_complete(self, oidc_settings: dict[str, str]) -> None:
        result = load_oidc_auth(**oidc_settings)

        assert result is not None
        assert result.issuer == oidc_settings["issuer"]


class TestInstallJWKSProxy:
    @pytest.fixture
    def install_settings(self, tmp_path: Path) -> tuple[str, str]:
        keys = tmp_path / "auth.json"
        keys.write_text(json.dumps({"organization": "customer", "keys": []}))

        return (
            json.dumps(
                {
                    "issuer": "https://identity.customer.example/",
                    "jwks_url": "https://identity.customer.example/jwks",
                    "token_url": "https://identity.customer.example/token",
                    "audience": "https://tracker.customer.example",
                    "client_id": "users",
                    "organization": "customer",
                    "tenant_claim": "tenant",
                    "member_group": "members",
                    "service_client_id": "valsmith",
                    "service_client_secret_arn": "service-secret",
                }
            ),
            str(keys),
        )

    @pytest.mark.description(
        "Installation signing keys use the explicit CONNECT proxy instead of the environment proxy."
    )
    def test_explicit_proxy(self, install_settings: tuple[str, str], monkeypatch: pytest.MonkeyPatch) -> None:
        jwks_url = "https://identity.customer.example/jwks"
        proxy_url = "http://proxy.customer.internal:3128"
        monkeypatch.setenv("HTTPS_PROXY", "http://wrong-proxy.customer.internal:3128")
        verifier = load_install_oidc_auth(
            *install_settings,
            jwks_proxy=proxy_url,
        )
        payload = {"keys": [{"kty": "oct", "kid": "fixture", "k": "dGVzdA"}]}

        with patch("tracker.auth.oidc.httpx.get", autospec=True) as get:
            get.return_value = httpx.Response(200, request=httpx.Request("GET", jwks_url), json=payload)
            key = verifier.jwks.get_signing_key("fixture")

        assert key.key == b"test"
        assert get.call_args.args == (jwks_url,)
        assert get.call_args.kwargs["proxy"] == proxy_url
        assert get.call_args.kwargs["trust_env"] is False

    @pytest.mark.parametrize("port", ["not-a-port", "65536", "0", ""])
    @pytest.mark.description("Installation OIDC rejects an invalid signing-key proxy port before serving requests.")
    def test_invalid_port_fails_at_startup(self, install_settings: tuple[str, str], port: str) -> None:
        proxy_url = f"http://proxy.customer.internal:{port}"

        with pytest.raises(ValueError, match="TRACKER_INSTALL_JWKS_PROXY requires a valid HTTP CONNECT proxy URL"):
            load_install_oidc_auth(*install_settings, jwks_proxy=proxy_url)
