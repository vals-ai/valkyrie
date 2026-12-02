from collections.abc import Generator
from datetime import UTC, datetime
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from threading import Thread
from typing import Any, cast
from unittest.mock import Mock

from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
import httpx
import jwt
from jwt.algorithms import RSAAlgorithm
import pytest
from sqlmodel import Session

from tracker import auth
from tracker.api.login import router
from tracker.auth import RequestIdentity, get_current_runner
from tracker.auth_oidc import load_oidc_auth
from tracker.database.models import DEFAULT_ORG_NAME
from tracker.database.session import get_session

NOW = 2_000_000_000
ISSUER = "https://identity.customer.example/"
AUDIENCE = "https://tracker.customer.example"
EMAIL = "engineer@customer.example"
LOCAL_KEY = "local-proof-access-key-at-least-32-characters"


class FixedDatetime(datetime):
    @classmethod
    def now(cls, tz: object = None) -> datetime:
        return datetime.fromtimestamp(NOW, UTC)


@pytest.fixture
def signing_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture
def jwks_url(signing_key: rsa.RSAPrivateKey) -> Generator[str, None, None]:
    public = json.loads(RSAAlgorithm.to_jwk(signing_key.public_key()))
    body = json.dumps({"keys": [{**public, "kid": "proof", "use": "sig", "alg": "RS256"}]}).encode()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/.well-known/jwks.json"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.fixture
def principals_file(tmp_path: Path) -> Path:
    path = tmp_path / "principals.json"
    path.write_text(
        json.dumps(
            {
                "organization": DEFAULT_ORG_NAME,
                "principals": {"stable-subject": {"email": EMAIL, "role": "runner"}},
            }
        )
    )

    return path


@pytest.fixture
def client(
    database_session: Session,
    principals_file: Path,
    jwks_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Generator[httpx.Client, None, None]:
    local = tmp_path / "keys.json"
    local.write_text(
        json.dumps(
            {
                "organization": DEFAULT_ORG_NAME,
                "keys": [{"id": "requester", "email": EMAIL, "sha256": hashlib.sha256(LOCAL_KEY.encode()).hexdigest()}],
            }
        )
    )
    monkeypatch.setattr(auth, "AUTH_REQUIRED", True)
    monkeypatch.setattr(auth.config, "SELF_HOSTED_AUTH_FILE", str(local))
    monkeypatch.setattr(
        auth.config,
        "OIDC_AUTH",
        load_oidc_auth(
            issuer=ISSUER,
            audience=AUDIENCE,
            jwks_url=jwks_url,
            principals_file=str(principals_file),
            local_keys_file=str(local),
        ),
    )
    monkeypatch.setattr(jwt.api_jwt, "datetime", FixedDatetime)
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_session] = lambda: database_session

    def start(identity: RequestIdentity = Depends(get_current_runner)) -> dict[str, str | None]:
        return {"email": identity.email, "user_id": identity.user_id}

    app.add_api_route("/proof/start", start, methods=["POST"])
    with TestClient(app) as result:
        yield cast(httpx.Client, result)


@pytest.fixture
def claims() -> dict[str, Any]:
    return {
        "iss": ISSUER,
        "aud": [AUDIENCE],
        "sub": "stable-subject",
        "iat": NOW - 1,
        "exp": NOW + 300,
        "scope": "openid email valkyrie",
        "ext": {"email": EMAIL, "email_verified": True},
    }


def headers(claims: dict[str, Any], signing_key: rsa.RSAPrivateKey) -> dict[str, str]:
    token = jwt.encode(claims, signing_key, algorithm="RS256", headers={"kid": "proof"})

    return {"Authorization": f"Bearer {token}"}


@pytest.mark.description("OIDC authentication uses signed tokens and operator-owned tenant and role bindings.")
class TestOIDCAuthentication:
    @pytest.mark.description("A signed bearer token resolves its verified owner through HTTP JWKS and can start runs.")
    def test_identity_and_runner(
        self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey
    ) -> None:
        bearer = headers(claims, signing_key)

        response = client.get("/auth/me", headers=bearer)
        started = client.post("/proof/start", headers=bearer)

        assert response.status_code == 200
        assert response.json()["credential"] == "login"
        assert response.json()["organization"] == DEFAULT_ORG_NAME
        assert response.json()["email"] == EMAIL
        assert started.status_code == 200
        assert started.json()["user_id"].startswith("oidc:")
        assert started.json()["email"] == EMAIL

    @pytest.mark.parametrize(
        ("claim", "value", "status"),
        [
            ("iss", "https://attacker.example/", 401),
            ("aud", "another-api", 401),
            ("exp", NOW - 1, 401),
            ("iat", NOW + 60, 401),
            ("nbf", NOW + 60, 401),
            ("sub", 42, 401),
            ("sub", "unregistered-subject", 403),
            ("scope", "openid email", 403),
            ("scope", ["valkyrie"], 403),
            ("ext", {"email": EMAIL, "email_verified": False}, 401),
            ("ext", {"email": EMAIL, "email_verified": "true"}, 401),
            ("ext", {"email": "impostor@customer.example", "email_verified": True}, 403),
            ("ext", None, 401),
        ],
    )
    @pytest.mark.description("Wrong issuer, audience, time, subject, scope and email proofs deny access.")
    def test_invalid_claims(
        self,
        client: httpx.Client,
        claims: dict[str, Any],
        signing_key: rsa.RSAPrivateKey,
        claim: str,
        value: object,
        status: int,
    ) -> None:
        claims[claim] = value

        response = client.get("/auth/me", headers=headers(claims, signing_key))

        assert response.status_code == status

    @pytest.mark.parametrize("claim", ["iss", "aud", "exp", "iat", "sub"])
    @pytest.mark.description("Every required standard token claim must be present.")
    def test_missing_claim(
        self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey, claim: str
    ) -> None:
        del claims[claim]

        response = client.get("/auth/me", headers=headers(claims, signing_key))

        assert response.status_code == 401

    @pytest.mark.description("A cross-tenant header is denied even when a signed token claims the requested tenant.")
    def test_cross_tenant(self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey) -> None:
        claims["tenants"] = {"another-tenant": {"roles": ["admin"]}}
        bearer = {**headers(claims, signing_key), "x-valkyrie-tenant": "another-tenant"}

        response = client.get("/auth/me", headers=bearer)

        assert response.status_code == 403

    @pytest.mark.description("Reader bindings ignore signed role escalation claims and cannot start runs.")
    def test_reader(
        self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey, principals_file: Path
    ) -> None:
        principals_file.write_text(
            json.dumps(
                {"organization": DEFAULT_ORG_NAME, "principals": {"stable-subject": {"email": EMAIL, "role": "reader"}}}
            )
        )
        claims["roles"] = ["admin", "runner"]
        bearer = headers(claims, signing_key)

        assert client.get("/auth/me", headers=bearer).status_code == 200
        assert client.post("/proof/start", headers=bearer).status_code == 403

    @pytest.mark.description("Removing a subject binding revokes the bearer token on the next request.")
    def test_subject_revocation(
        self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey, principals_file: Path
    ) -> None:
        bearer = headers(claims, signing_key)
        assert client.get("/auth/me", headers=bearer).status_code == 200
        principals_file.write_text(json.dumps({"organization": DEFAULT_ORG_NAME, "principals": {}}))

        assert client.get("/auth/me", headers=bearer).status_code == 403

    @pytest.mark.description("A signature from another RSA key is refused.")
    def test_invalid_signature(self, client: httpx.Client, claims: dict[str, Any]) -> None:
        attacker_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

        assert client.get("/auth/me", headers=headers(claims, attacker_key)).status_code == 401

    @pytest.mark.parametrize("algorithm", ["HS256", "none"])
    @pytest.mark.description("Unsigned and symmetric tokens cannot replace RSA-signed access tokens.")
    def test_invalid_algorithm(self, client: httpx.Client, claims: dict[str, Any], algorithm: str) -> None:
        token = jwt.encode(
            claims,
            "not-a-signing-key-at-least-32-bytes" if algorithm == "HS256" else "",
            algorithm=algorithm,
            headers={"kid": "proof"},
        )

        assert client.get("/auth/me", headers={"Authorization": f"Bearer {token}"}).status_code == 401

    @pytest.mark.description("The explicit local access-key route remains separate and reports access-key identity.")
    def test_local_key(self, client: httpx.Client) -> None:
        response = client.get("/auth/me", headers={"x-api-key": LOCAL_KEY})

        assert response.status_code == 200
        assert response.json()["credential"] == "access_key"
        assert response.json()["email"] == EMAIL
        assert client.post("/proof/start", headers={"x-api-key": LOCAL_KEY}).status_code == 200

    @pytest.mark.description("A rejected OIDC token never falls back to a local key or hosted auth.")
    def test_no_fallback(self, client: httpx.Client, monkeypatch: pytest.MonkeyPatch) -> None:
        assert auth.config.OIDC_AUTH is not None
        verifier = Mock(wraps=auth.config.OIDC_AUTH.authenticate)
        fallback = Mock(side_effect=AssertionError("Rejected OIDC tokens cannot try another auth route"))
        monkeypatch.setattr(type(auth.config.OIDC_AUTH), "authenticate", verifier)
        monkeypatch.setattr(auth, "load_self_hosted_keys", fallback)
        monkeypatch.setattr(auth, "_descope_call", fallback)

        assert client.get("/auth/me", headers={"Authorization": f"Bearer {LOCAL_KEY}"}).status_code == 401
        verifier.assert_called_once_with(LOCAL_KEY, None)
        assert (
            client.get("/auth/me", headers={"Authorization": "Bearer invalid", "x-api-key": LOCAL_KEY}).status_code
            == 401
        )
        assert client.get("/auth/me").status_code == 401
        assert client.get("/auth/cli").status_code == 404
        fallback.assert_not_called()
