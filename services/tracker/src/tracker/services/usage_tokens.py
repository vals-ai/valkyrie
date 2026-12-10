import base64
import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import cached_property
from typing import Any, Protocol
from uuid import UUID, uuid4

from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from jwt.algorithms import RSAAlgorithm

USAGE_AUDIENCE = "usage"
USAGE_READ_SCOPE = "usage:read"
USAGE_ADMIN_SCOPE = "usage:admin"
USAGE_TOKEN_LIFETIME = timedelta(minutes=15)
JWKS_PATH = "/.well-known/jwks.json"


class PublicKeySource(Protocol):
    def public_key(self) -> RSAPublicKey: ...


class SigningKey(PublicKeySource, Protocol):
    def sign(self, message: bytes) -> bytes: ...


@dataclass(frozen=True)
class UsageToken:
    token: str
    expires_at: datetime


def _base64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _compact_json(value: object) -> bytes:
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


def _jwk(key: PublicKeySource) -> dict[str, str]:
    public: dict[str, Any] = RSAAlgorithm.to_jwk(key.public_key(), as_dict=True)
    thumbprint = hashlib.sha256(_compact_json({name: public[name] for name in ("e", "kty", "n")})).digest()
    return {
        "kty": "RSA",
        "n": public["n"],
        "e": public["e"],
        "kid": _base64url(thumbprint),
        "use": "sig",
        "alg": "RS256",
    }


@dataclass(frozen=True)
class UsageTokenIssuer:
    url: str
    env: str
    key: SigningKey
    previous_key: PublicKeySource | None = None

    @cached_property
    def jwk(self) -> dict[str, str]:
        return _jwk(self.key)

    @cached_property
    def jwks(self) -> list[dict[str, str]]:
        return [self.jwk, *([_jwk(self.previous_key)] if self.previous_key else [])]

    def issue(
        self, *, subject: str, org_id: UUID, project_ids: Sequence[UUID] | None, now: datetime, admin: bool = False
    ) -> UsageToken:
        issued_at = int(now.timestamp())
        expires_at = issued_at + int(USAGE_TOKEN_LIFETIME.total_seconds())
        claims: dict[str, Any] = {
            "iss": self.url,
            "aud": USAGE_AUDIENCE,
            "sub": subject,
            "org_id": str(org_id),
            "env": self.env,
            "scope": f"{USAGE_READ_SCOPE} {USAGE_ADMIN_SCOPE}" if admin and project_ids is None else USAGE_READ_SCOPE,
            "iat": issued_at,
            "exp": expires_at,
            "jti": str(uuid4()),
        }
        if project_ids is not None:
            claims["project_ids"] = [str(project_id) for project_id in project_ids]
        header = {"alg": "RS256", "typ": "JWT", "kid": self.jwk["kid"]}
        signing_input = f"{_base64url(_compact_json(header))}.{_base64url(_compact_json(claims))}"
        signature = _base64url(self.key.sign(signing_input.encode()))
        return UsageToken(f"{signing_input}.{signature}", datetime.fromtimestamp(expires_at, now.tzinfo))
