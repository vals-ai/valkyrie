import json
from pathlib import Path

import pytest

from tracker.auth_oidc import load_oidc_auth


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
