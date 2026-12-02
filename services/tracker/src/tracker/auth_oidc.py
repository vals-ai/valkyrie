from dataclasses import dataclass
import hashlib
from pathlib import Path
from typing import Literal, Mapping, cast
from urllib.parse import urlsplit

from fastapi import HTTPException
import jwt
from jwt import PyJWKClient, PyJWKClientConnectionError, PyJWTError
from pydantic import BaseModel, ConfigDict, Field

from tracker.auth_keys import load_self_hosted_keys


class OIDCPrincipal(BaseModel):
    model_config = ConfigDict(extra="forbid")

    email: str = Field(min_length=3)
    role: Literal["reader", "runner"]


class OIDCPrincipals(BaseModel):
    model_config = ConfigDict(extra="forbid")

    organization: str = Field(min_length=1)
    principals: dict[str, OIDCPrincipal]


@dataclass(frozen=True)
class OIDCIdentity:
    organization: str
    user_id: str
    email: str
    role: Literal["reader", "runner"]


@dataclass(frozen=True)
class OIDCAuth:
    issuer: str
    audience: str
    principals_file: str
    organization: str
    jwks: PyJWKClient

    def authenticate(self, token: str, requested_tenant: str | None) -> OIDCIdentity:
        try:
            key = self.jwks.get_signing_key_from_jwt(token)
            claims = jwt.decode(
                token,
                key.key,
                algorithms=["RS256"],
                audience=self.audience,
                issuer=self.issuer,
                options={"require": ["exp", "iat", "iss", "aud", "sub"]},
            )
        except PyJWKClientConnectionError as error:
            raise HTTPException(status_code=503, detail="OIDC signing keys unavailable") from error
        except PyJWTError as error:
            raise HTTPException(status_code=401, detail="Invalid OIDC access token") from error

        identity_claims = claims.get("ext")
        scope = claims.get("scope")
        if not isinstance(scope, str) or "valkyrie" not in scope.split():
            raise HTTPException(status_code=403, detail="OIDC token requires the valkyrie scope")
        if not isinstance(identity_claims, Mapping):
            raise HTTPException(status_code=401, detail="OIDC token requires verified email")
        identity_claims = cast(Mapping[str, object], identity_claims)
        email = identity_claims.get("email")
        if identity_claims.get("email_verified") is not True or not isinstance(email, str):
            raise HTTPException(status_code=401, detail="OIDC token requires verified email")

        principals = OIDCPrincipals.model_validate_json(Path(self.principals_file).read_bytes())
        if principals.organization != self.organization:
            raise HTTPException(status_code=503, detail="OIDC organization configuration changed")
        principal = principals.principals.get(claims["sub"])
        if principal is None or principal.email.lower() != email.lower():
            raise HTTPException(status_code=403, detail="OIDC subject is not authorized")
        if requested_tenant is not None and requested_tenant != self.organization:
            raise HTTPException(status_code=403, detail="This login cannot access the requested organization")
        user_id = "oidc:" + hashlib.sha256(f"{self.issuer}\0{claims['sub']}".encode()).hexdigest()

        return OIDCIdentity(self.organization, user_id, email.lower(), principal.role)


def load_oidc_auth(
    *, issuer: str, audience: str, jwks_url: str, principals_file: str, local_keys_file: str
) -> OIDCAuth | None:
    values = (issuer, audience, jwks_url, principals_file)
    if not any(values):
        return None
    if not all(values) or not local_keys_file:
        raise ValueError("OIDC requires issuer, audience, JWKS URL, principals file and SELF_HOSTED_AUTH_FILE")
    for url in (issuer, jwks_url):
        parsed = urlsplit(url)
        loopback = parsed.hostname in {"localhost", "127.0.0.1", "::1"}
        if (
            not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.fragment
            or parsed.query
            or (parsed.scheme != "https" and not (parsed.scheme == "http" and loopback))
        ):
            raise ValueError("OIDC URLs require HTTPS without credentials, query or fragment, except on loopback")
    principals = OIDCPrincipals.model_validate_json(Path(principals_file).read_bytes())
    if principals.organization != load_self_hosted_keys(local_keys_file).organization:
        raise ValueError("OIDC and local access keys must use the same organization")

    return OIDCAuth(
        issuer=issuer,
        audience=audience,
        principals_file=principals_file,
        organization=principals.organization,
        jwks=PyJWKClient(jwks_url, timeout=5, lifespan=60),
    )
