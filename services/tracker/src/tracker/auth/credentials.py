from enum import StrEnum

from fastapi import HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from tracker import config

READ_METHODS = frozenset({"GET", "HEAD"})
TENANT_HEADER = "x-valkyrie-tenant"
TENANT_QUERY = "tenant"
LEGACY_SESSION_COOKIE = "DS"


class CredentialKind(StrEnum):
    SESSION = "session"
    API_KEY = "api_key"


class Transport(StrEnum):
    HEADER = "header"
    COOKIE = "cookie"


class Credential(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: CredentialKind
    transport: Transport
    token: SecretStr = Field(min_length=1)
    tenant: str | None = Field(default=None, min_length=1)

    @property
    def is_session(self) -> bool:
        return self.kind is CredentialKind.SESSION


def read_credential(request: Request) -> Credential:
    scheme, _, bearer = request.headers.get("authorization", "").partition(" ")
    bearer = bearer if scheme.lower() == "bearer" else ""
    api_key = request.headers.get("x-api-key", "")
    tenant = request.headers.get(TENANT_HEADER) or None
    if bearer and api_key:
        raise HTTPException(status_code=401, detail="Send Authorization OR x-api-key, not both")
    if bearer:
        return Credential(
            kind=CredentialKind.SESSION, transport=Transport.HEADER, token=SecretStr(bearer), tenant=tenant
        )
    if api_key:
        return Credential(
            kind=CredentialKind.API_KEY, transport=Transport.HEADER, token=SecretStr(api_key), tenant=tenant
        )
    if not (cookie := request.cookies.get(config.SESSION_COOKIE) or request.cookies.get(LEGACY_SESSION_COOKIE)):
        raise HTTPException(status_code=401, detail="Missing Authorization or x-api-key header")
    if request.method not in READ_METHODS and not _trusted_origin(request):
        raise HTTPException(status_code=403, detail="Request origin is not allowed")
    return Credential(
        kind=CredentialKind.SESSION,
        transport=Transport.COOKIE,
        token=SecretStr(cookie),
        tenant=_cookie_tenant(request, tenant),
    )


def _trusted_origin(request: Request) -> bool:
    return (
        request.headers.get("sec-fetch-site") == "same-origin"
        or request.headers.get("origin") in config.PLATFORM_ORIGINS
    )


def _cookie_tenant(request: Request, header: str | None) -> str | None:
    query = request.query_params.get(TENANT_QUERY) or None if request.method in READ_METHODS else None
    if header and query and header != query:
        raise HTTPException(status_code=400, detail="Conflicting organization selections")
    return header or query
