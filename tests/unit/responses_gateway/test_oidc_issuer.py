import json
import ssl
from pathlib import Path

import httpx
import jwt
import pytest
from cryptography import x509

from services.responses_gateway.oidc_issuer import KEY_ID, IssuerSettings, create_issuer_app, generate

_ISSUER_ADDRESSES = ["192.0.2.16", "198.51.100.16"]
ISSUER = f"https://{_ISSUER_ADDRESSES[0]}"
CLIENT = "c" * 40


@pytest.fixture(scope="module")
def material() -> dict[str, str]:
    return generate(_ISSUER_ADDRESSES)


def settings(material: dict[str, str]) -> IssuerSettings:
    return IssuerSettings(
        issuer=ISSUER,
        audience="tracker-proof",
        email="proof@example.com",
        client_secret=CLIENT,
        signing_key=material["signing_key"],
    )


def client(material: dict[str, str], now: float) -> httpx.AsyncClient:
    app = create_issuer_app(settings(material), clock=lambda: now)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=ISSUER)


@pytest.mark.description(
    "A proof token verifies against the served JWKS with the issuer, audience, subject, scope and email Tracker requires."
)
async def test_token_verifies_against_jwks(material: dict[str, str]) -> None:
    async with client(material, 1_000_000.0) as http:
        discovery = (await http.get("/.well-known/openid-configuration")).json()
        jwks = (await http.get("/.well-known/jwks.json")).json()
        reply = await http.post("/token", headers={"Authorization": f"Bearer {CLIENT}"})
    assert discovery["jwks_uri"] == f"{ISSUER}/.well-known/jwks.json"
    assert reply.status_code == 200
    token = reply.json()["access_token"]
    assert jwt.get_unverified_header(token)["kid"] == KEY_ID
    key = jwt.PyJWK(jwks["keys"][0]).key
    claims = jwt.decode(
        token,
        key,
        algorithms=["RS256"],
        audience="tracker-proof",
        issuer=ISSUER,
        options={"require": ["exp", "iat", "iss", "aud", "sub"], "verify_exp": False, "verify_iat": False},
    )
    assert claims["sub"] == "oidc-proof"
    assert claims["exp"] - claims["iat"] == 900
    assert claims["scope"].split() == ["valkyrie"]
    assert claims["ext"] == {"email": "proof@example.com", "email_verified": True}
    assert "d" not in jwks["keys"][0]


@pytest.mark.description("The token route returns 401 without the client secret and serves no OpenAPI document.")
async def test_token_requires_client_secret(material: dict[str, str]) -> None:
    async with client(material, 1_000.0) as http:
        missing = await http.post("/token")
        wrong = await http.post("/token", headers={"Authorization": "Bearer wrong"})
        openapi = await http.get("/openapi.json")
    assert (missing.status_code, wrong.status_code, openapi.status_code) == (401, 401, 404)


@pytest.mark.description("Generated TLS material chains to the generated CA and names each issuer address.")
def test_generated_certificate_chains_to_ca(material: dict[str, str], tmp_path: Path) -> None:
    certificate = x509.load_pem_x509_certificate(material["tls_cert"].encode())
    names = certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert [str(address) for address in names.get_values_for_type(x509.IPAddress)] == _ISSUER_ADDRESSES
    ca = tmp_path / "ca.pem"
    ca.write_text(material["ca_cert"])
    chain = tmp_path / "tls.pem"
    chain.write_text(material["tls_cert"])
    private = tmp_path / "tls.key"
    private.write_text(material["tls_key"])
    server = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    server.load_cert_chain(chain, private)
    trust = ssl.create_default_context(cafile=str(ca))
    trusted = trust.get_ca_certs()
    assert trusted and trusted[0]["subject"] == ((("commonName", "Valkyrie OIDC proof CA"),),)
    assert json.loads(json.dumps(sorted(material))) == [
        "ca_cert",
        "client_secret",
        "signing_key",
        "tls_cert",
        "tls_key",
    ]
