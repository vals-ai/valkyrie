from dataclasses import dataclass
import hashlib
from pathlib import Path
import re
from ssl import create_default_context
from typing import Literal, Mapping, cast
from urllib.parse import urlsplit
from uuid import UUID

from fastapi import HTTPException
import httpx
import jwt
from jwt import PyJWKClient, PyJWKClientConnectionError, PyJWTError
from pydantic import BaseModel, ConfigDict, Field

from tracker.auth.self_hosted import load_self_hosted_keys

INSTALL_ORG_SLUG = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"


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
    role: Literal["reader", "runner", "install_acceptance"]
    acceptance_dataset_id: UUID | None = None


class InstallIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    issuer: str = Field(min_length=1)
    jwks_url: str = Field(min_length=1)
    token_url: str = Field(min_length=1)
    audience: str = Field(min_length=1)
    access_scope: str | None = Field(default=None, pattern=r"^[\x21\x23-\x5b\x5d-\x7e]{1,512}$")
    client_id: str = Field(min_length=1)
    organization: str = Field(min_length=1)
    saas_multi_org: bool = False
    tenant_claim: str = Field(min_length=1)
    member_group: str = Field(min_length=1)
    admin_group: str | None = None
    service_client_id: str = Field(min_length=1)
    service_client_secret_arn: str = Field(min_length=1)
    service_client_secret_kms_key_arn: str | None = None
    acceptance_client_id: str | None = Field(default=None, min_length=1)
    acceptance_client_secret_arn: str | None = Field(default=None, min_length=1)
    acceptance_client_secret_kms_key_arn: str | None = Field(default=None, min_length=1)
    acceptance_repository: str | None = Field(default=None, pattern=r"^[A-Za-z0-9-]{1,100}/[A-Za-z0-9_.-]{1,100}$")
    acceptance_dataset_id: UUID | None = None


@dataclass(frozen=True)
class InstallOIDCAuth:
    identity: InstallIdentity
    jwks: PyJWKClient

    def _claims(self, token: str) -> Mapping[str, object]:
        identity = self.identity
        try:
            header = jwt.get_unverified_header(token)
            if header.get("typ") not in (None, "JWT", "at+jwt", "application/at+jwt") or header.get("alg") != "RS256":
                raise jwt.InvalidTokenError("Expected an RS256 JWT access token")
            claims = jwt.decode(
                token,
                self.jwks.get_signing_key_from_jwt(token).key,
                algorithms=["RS256"],
                issuer=identity.issuer,
                options={"require": ["exp", "iat", "iss", "sub", "client_id"], "verify_aud": False},
            )
            if claims.get("token_use", "access") != "access":
                raise jwt.InvalidTokenError("Expected an access token")
            scope = claims.get("scope")
            if "aud" not in claims and (
                not identity.access_scope or not isinstance(scope, str) or identity.access_scope not in scope.split()
            ):
                raise jwt.InvalidTokenError("Unexpected access token scope")
            audiences = claims.get("aud")
            if "aud" in claims and not (
                audiences == identity.audience
                or (
                    isinstance(audiences, list)
                    and all(isinstance(item, str) for item in audiences)
                    and identity.audience in audiences
                )
            ):
                raise jwt.InvalidTokenError("Unexpected access token audience")
        except PyJWKClientConnectionError as error:
            raise HTTPException(status_code=503, detail="OIDC signing keys unavailable") from error
        except PyJWTError as error:
            raise HTTPException(status_code=401, detail="Invalid OIDC access token") from error

        return claims

    def require_provisioning_client(self, token: str) -> None:
        try:
            claims = self._claims(token)
        except HTTPException as error:
            if error.status_code != 401:
                raise
            raise HTTPException(status_code=403, detail="Install service client required") from None
        service = self.identity.service_client_id
        if not self.identity.saas_multi_org or claims["sub"] != service or claims["client_id"] != service:
            raise HTTPException(status_code=403, detail="Install service client required")

    def authenticate(self, token: str, requested_tenant: str | None) -> OIDCIdentity:
        identity = self.identity
        claims = self._claims(token)
        tenant = claims.get(identity.tenant_claim)
        acceptance = identity.acceptance_client_id is not None and claims["client_id"] == identity.acceptance_client_id
        organization = identity.organization
        if identity.saas_multi_org and not acceptance:
            match = re.fullmatch(rf"org:({INSTALL_ORG_SLUG})", tenant) if isinstance(tenant, str) else None
            if match is None:
                raise HTTPException(status_code=403, detail="This login cannot access the requested organization")
            organization = match[1]
        elif tenant != organization:
            raise HTTPException(status_code=403, detail="This login cannot access the requested organization")
        if requested_tenant not in (None, organization):
            raise HTTPException(status_code=403, detail="This login cannot access the requested organization")
        subject = claims["sub"]
        assert isinstance(subject, str)
        if acceptance:
            if subject != identity.acceptance_client_id or identity.acceptance_dataset_id is None:
                raise HTTPException(status_code=403, detail="The acceptance client is not authorized")
            return OIDCIdentity(
                organization,
                "oidc-acceptance:" + hashlib.sha256(f"{identity.issuer}\0{subject}".encode()).hexdigest(),
                "acceptance@service.invalid",
                "install_acceptance",
                identity.acceptance_dataset_id,
            )
        if claims["client_id"] == identity.service_client_id and subject == identity.service_client_id:
            return OIDCIdentity(organization, f"oidc-service:{subject}", "valsmith@service.invalid", "runner")
        groups = claims.get("groups")
        if (
            claims["client_id"] != identity.client_id
            or not isinstance(groups, list)
            or identity.member_group not in groups
        ):
            raise HTTPException(status_code=403, detail="OIDC subject is not authorized")
        email = claims.get("email")
        if not isinstance(email, str) or claims.get("email_verified") is not True:
            raise HTTPException(status_code=401, detail="OIDC token requires verified email")
        user_id = "oidc:" + hashlib.sha256(f"{identity.issuer}\0{subject}".encode()).hexdigest()
        return OIDCIdentity(organization, user_id, email.lower(), "runner")


class ProxiedJWKSClient(PyJWKClient):
    def __init__(self, jwks_url: str, proxy_url: str) -> None:
        super().__init__(jwks_url, timeout=5, lifespan=60)
        self.proxy_url = proxy_url
        self.verify = create_default_context()

    def fetch_data(self) -> object:
        try:
            response = httpx.get(
                self.uri, proxy=self.proxy_url, trust_env=False, verify=self.verify, timeout=self.timeout
            )
            response.raise_for_status()
        except httpx.HTTPError as error:
            raise PyJWKClientConnectionError("Cannot retrieve JWKS through the configured proxy") from error
        try:
            return cast(object, response.json())
        except ValueError as error:
            raise PyJWTError("The JWKS endpoint did not return valid JSON") from error


def load_install_oidc_auth(document: str, local_keys_file: str, *, jwks_proxy: str = "") -> InstallOIDCAuth:
    identity = InstallIdentity.model_validate_json(document)
    if not local_keys_file or identity.organization != load_self_hosted_keys(local_keys_file).organization:
        raise ValueError("Install OIDC and local access keys must use the same organization")
    if len({identity.audience, identity.client_id, identity.service_client_id}) != 3:
        raise ValueError("Install OIDC requires a distinct audience and client IDs")
    if identity.acceptance_client_id in {identity.audience, identity.client_id, identity.service_client_id}:
        raise ValueError("Install OIDC requires a separate acceptance client")
    configured = (identity.acceptance_client_id, identity.acceptance_client_secret_arn, identity.acceptance_repository)
    if (any(configured) and not all(configured)) or (
        (identity.acceptance_dataset_id is not None or identity.acceptance_client_secret_kms_key_arn is not None)
        and not all(configured)
    ):
        raise ValueError("Install OIDC requires the acceptance client, secret and repository together")
    if identity.acceptance_client_secret_arn == identity.service_client_secret_arn:
        raise ValueError("Install OIDC requires a separate acceptance secret")
    if identity.acceptance_repository is not None and identity.acceptance_repository.rsplit("/", 1)[-1] in {".", ".."}:
        raise ValueError("Install OIDC requires a repository name")
    if identity.tenant_claim in {"iss", "aud", "iat", "exp", "sub", "client_id", "groups", "email"}:
        raise ValueError("Install OIDC requires a dedicated tenant claim")
    for value in (identity.issuer, identity.jwks_url, identity.token_url):
        try:
            parsed = urlsplit(value)
            port = parsed.port
        except ValueError as error:
            raise ValueError("Install OIDC requires customer HTTPS URLs") from error
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or port == 0
            or parsed.netloc.endswith(":")
            or parsed.hostname.rstrip(".") == "vals.ai"
            or parsed.hostname.rstrip(".").endswith(".vals.ai")
            or parsed.username is not None
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Install OIDC requires customer HTTPS URLs")
    if jwks_proxy:
        error_message = "TRACKER_INSTALL_JWKS_PROXY requires a valid HTTP CONNECT proxy URL without credentials"
        try:
            proxy = urlsplit(jwks_proxy)
            port = proxy.port
            httpx.URL(jwks_proxy)
        except (ValueError, httpx.InvalidURL) as error:
            raise ValueError(error_message) from error
        if (
            proxy.scheme != "http"
            or not proxy.hostname
            or port == 0
            or proxy.netloc.endswith(":")
            or any(character.isspace() for character in jwks_proxy)
            or proxy.username is not None
            or proxy.path not in ("", "/")
            or proxy.query
            or proxy.fragment
        ):
            raise ValueError(error_message)
        return InstallOIDCAuth(identity, ProxiedJWKSClient(identity.jwks_url, jwks_proxy))
    return InstallOIDCAuth(identity, PyJWKClient(identity.jwks_url, timeout=5, lifespan=60))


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
