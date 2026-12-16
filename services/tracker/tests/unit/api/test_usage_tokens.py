from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import jwt
import pytest
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa, utils
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from fastapi.testclient import TestClient

from main import app
from tests.project_service import MockProjectRoutes
from tests.utils import TEST_ORG_ID
from tracker.api.usage_tokens import usage_token_issuer
from tracker.auth.identity import RequestIdentity, get_current_identity
from tracker.clients.kms_signing_key import KmsSigningKey
from tracker.database.models import Org, Project, SpendType
from tracker.services.usage_tokens import UsageTokenIssuer

ISSUER = "https://benchmark-tracker-dev.vals.ai"
client = TestClient(app)


class LocalSigningKey:
    def __init__(self) -> None:
        self._private = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    def public_key(self) -> RSAPublicKey:
        return self._private.public_key()

    def sign(self, message: bytes) -> bytes:
        return self._private.sign(message, padding.PKCS1v15(), hashes.SHA256())


@pytest.fixture(scope="module")
def issuer() -> UsageTokenIssuer:
    return UsageTokenIssuer(url=ISSUER, env="dev", key=LocalSigningKey())


@pytest.fixture(autouse=True)
def caller(monkeypatch: pytest.MonkeyPatch, issuer: UsageTokenIssuer) -> None:
    identity = RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"), user_id="U123")
    monkeypatch.setitem(app.dependency_overrides, usage_token_issuer, lambda: issuer)
    monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: identity)


def _project(org_id: UUID = TEST_ORG_ID) -> Project:
    return Project(org_id=org_id, handle=f"p-{uuid4().hex[:8]}", name=uuid4().hex, spend_type=SpendType.INTERNAL)


def _verify(token: str) -> dict[str, Any]:
    discovery = client.get("/.well-known/openid-configuration").json()
    keys = jwt.PyJWKSet.from_dict(client.get(discovery["jwks_uri"].removeprefix(ISSUER)).json())
    key = next(key for key in keys.keys if key.key_id == jwt.get_unverified_header(token)["kid"])
    return jwt.decode(token, key.key, algorithms=["RS256"], audience="usage", issuer=discovery["issuer"])


@pytest.mark.description("A usage token verifies against the served JWKS and carries the caller, org and stage claims.")
def test_usage_token_verifies_against_jwks() -> None:
    response = client.post("/usage-tokens")

    assert response.status_code == 200
    claims = _verify(response.json()["token"])
    assert set(claims) == {"iss", "aud", "sub", "org_id", "env", "scope", "iat", "exp", "jti"}
    assert (claims["sub"], claims["org_id"], claims["env"], claims["scope"]) == (
        "U123",
        str(TEST_ORG_ID),
        "dev",
        "usage:read",
    )
    assert claims["exp"] == claims["iat"] + 900
    assert datetime.fromisoformat(response.json()["expires_at"]).timestamp() == claims["exp"]


@pytest.mark.description("A usage token is rejected once its 15 minutes have passed.")
def test_usage_token_expires(issuer: UsageTokenIssuer) -> None:
    token = issuer.issue(
        subject="U123", org_id=TEST_ORG_ID, project_ids=None, now=datetime.now(UTC) - timedelta(minutes=16)
    )

    with pytest.raises(jwt.ExpiredSignatureError):
        _verify(token.token)


@pytest.mark.description("`project_ids` narrows a token to projects of the caller's org and rejects any other project.")
def test_usage_token_project_scope(project_service: MockProjectRoutes) -> None:
    own, foreign = _project(), _project(uuid4())
    project_service.seed(own, foreign)

    narrowed = client.post("/usage-tokens", json={"project_ids": [str(own.id)]})
    rejected = client.post("/usage-tokens", json={"project_ids": [str(own.id), str(foreign.id)]})

    assert _verify(narrowed.json()["token"])["project_ids"] == [str(own.id)]
    assert rejected.status_code == 404
    assert str(foreign.id) in rejected.json()["detail"]


@pytest.mark.description("A request without a login or access key gets no usage token.")
def test_usage_token_requires_caller(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        app.dependency_overrides, get_current_identity, lambda: RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"))
    )

    assert client.post("/usage-tokens").status_code == 403


@pytest.mark.description(
    "The JWKS also publishes the previous key under its own `kid`, so tokens it signed still verify."
)
def test_jwks_keeps_the_previous_key(monkeypatch: pytest.MonkeyPatch, issuer: UsageTokenIssuer) -> None:
    rotated = UsageTokenIssuer(url=ISSUER, env="dev", key=LocalSigningKey(), previous_key=issuer.key)
    monkeypatch.setitem(app.dependency_overrides, usage_token_issuer, lambda: rotated)
    old = issuer.issue(subject="U123", org_id=TEST_ORG_ID, project_ids=None, now=datetime.now(UTC)).token
    new = client.post("/usage-tokens").json()["token"]

    assert jwt.get_unverified_header(old)["kid"] != jwt.get_unverified_header(new)["kid"]
    assert _verify(old)["sub"] == _verify(new)["sub"] == "U123"


@pytest.mark.description("Discovery routes answer without auth and are cacheable.")
def test_discovery_is_cacheable() -> None:
    discovery = client.get("/.well-known/openid-configuration")

    assert discovery.json() == {"issuer": ISSUER, "jwks_uri": f"{ISSUER}/.well-known/jwks.json"}
    assert (
        discovery.headers["cache-control"]
        == client.get("/.well-known/jwks.json").headers["cache-control"]
        == "public, max-age=3600"
    )


class DigestOnlyKms:
    def __init__(self, private: rsa.RSAPrivateKey) -> None:
        self._private = private

    def sign(self, *, Message: bytes, MessageType: str, **_: Any) -> dict[str, bytes]:
        assert MessageType == "DIGEST"
        assert len(Message) == 32
        return {"Signature": self._private.sign(Message, padding.PKCS1v15(), utils.Prehashed(hashes.SHA256()))}


@pytest.mark.description("KMS signs a SHA-256 digest, so a token scoped to many projects still verifies.")
def test_kms_signs_digest_for_large_tokens(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    kms = KmsSigningKey("alias/usage-token")
    monkeypatch.setattr(kms, "_kms", DigestOnlyKms(private))
    monkeypatch.setattr(kms, "public_key", private.public_key)
    project_ids = [uuid4() for _ in range(200)]

    token = (
        UsageTokenIssuer(url=ISSUER, env="dev", key=kms)
        .issue(subject="U123", org_id=TEST_ORG_ID, project_ids=project_ids, now=datetime.now(UTC))
        .token
    )

    assert len(token) > 4096
    claims = jwt.decode(token, private.public_key(), algorithms=["RS256"], audience="usage", issuer=ISSUER)
    assert claims["project_ids"] == [str(project_id) for project_id in project_ids]


@pytest.mark.description(
    "Issuing a usage token logs the caller's ID next to their email, and the token omits the email."
)
def test_usage_token_logs_the_caller_email(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    identity = RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"), user_id="U123", email="ada@vals.ai")
    monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: identity)
    monkeypatch.setattr("tracker.api.usage_tokens.logger.handlers", [caplog.handler])

    response = client.post("/usage-tokens")

    [line] = [r for r in caplog.records if getattr(r, "event", None) == "usage.token"]
    assert (line.actor, line.actor_email) == ("U123", "ada@vals.ai")
    assert line.getMessage() == "Issued usage token for U123 <ada@vals.ai>"
    assert "ada@vals.ai" not in str(_verify(response.json()["token"]))


@pytest.mark.parametrize(
    ("is_admin", "console_open", "scoped_to_project", "read_only", "expected_scope"),
    [
        (True, True, False, False, "usage:read usage:admin"),
        (True, True, False, True, "usage:read"),
        (False, True, False, False, "usage:read"),
        (True, False, False, False, "usage:read"),
        (True, True, True, False, "usage:read"),
    ],
)
@pytest.mark.description("Only writable admin credentials can obtain an org-wide admin token for an open console.")
def test_usage_token_admin_scope(
    monkeypatch: pytest.MonkeyPatch,
    project_service: MockProjectRoutes,
    is_admin: bool,
    console_open: bool,
    scoped_to_project: bool,
    read_only: bool,
    expected_scope: str,
) -> None:
    identity = RequestIdentity(org=Org(id=TEST_ORG_ID, name="default"), user_id="U123", read_only=read_only)
    monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: identity)

    async def _admin(_: RequestIdentity) -> bool:
        return is_admin

    async def _console_open(_: RequestIdentity) -> bool:
        return console_open

    monkeypatch.setattr("tracker.api.usage_tokens.is_billing_admin", _admin)
    monkeypatch.setattr("tracker.api.usage_tokens.org_console_open", _console_open)
    body: dict[str, Any] = {}
    if scoped_to_project:
        own = _project()
        project_service.seed(own)
        body = {"project_ids": [str(own.id)]}

    response = client.post("/usage-tokens", json=body)

    assert response.status_code == 200
    assert _verify(response.json()["token"])["scope"] == expected_scope
