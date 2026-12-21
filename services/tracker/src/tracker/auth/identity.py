from __future__ import annotations

import asyncio
import os
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, replace
from typing import Any, TypeVar, cast
from uuid import UUID

from descope.exceptions import AuthException
from descope.mgmt import MGMT
from fastapi import Depends, HTTPException, Request
from jwt import PyJWTError, decode
from pydantic import SecretStr
from sqlmodel import Session

from tracker import config
from tracker.auth import descope
from tracker.auth.credentials import TENANT_HEADER, Credential, Transport, read_credential
from tracker.auth.keys import exchange_and_normalize_access_key, require_read_method
from tracker.auth.oidc import InstallOIDCAuth, OIDCIdentity
from tracker.auth.self_hosted import load_self_hosted_keys
from tracker.config import AUTH_REQUIRED, PASSKEY_ORGS
from tracker.aws.tenant_storage import TenantBucketError, ensure_managed_org_bucket
from tracker.database.models import DEFAULT_ORG_NAME, Org
from tracker.repositories.access_key_revocation import AccessKeyRevocationRepository
from tracker.repositories.organization import OrganizationRepository
from tracker.services.access_keys import access_key_usage
from tracker.database.session import database_call, get_session
from tracker.logging import add_request_fields, get_logger
from tracker.observability.sentry import set_user_context

logger = get_logger(__name__)


NOT_A_MEMBER = "This login is not a member of the requested organization"
SEVERAL_ORGANIZATIONS = "This login belongs to several organizations. Choose one with `valkyrie org use NAME`."
NO_ORGANIZATION = (
    "This login is not in an organization yet. Ask an organization admin to run `valkyrie org invite EMAIL`."
)
LOGIN_REQUIRED = "This needs a `valkyrie login` session; unset VALKYRIE_API_KEY if it is set."


@dataclass(frozen=True)
class RequestIdentity:
    org: Org
    access_key_id: str | None = None
    email: str | None = None
    name: str | None = None
    user_id: str | None = None
    passkey: bool = False
    self_hosted: bool = False
    read_only: bool = False
    acceptance_dataset_id: UUID | None = None
    descope_session_subject: str | None = None

    @property
    def tenant_name(self) -> str:
        return self.org.name


@dataclass(frozen=True)
class _Credentials:
    tenant_name: str
    access_key_id: str | None = None
    record_key_usage: bool = False
    email: str | None = None
    name: str | None = None
    user_id: str | None = None
    passkey: bool = False
    self_hosted: bool = False
    read_only: bool = False
    oidc_role: str | None = None
    acceptance_dataset_id: UUID | None = None
    existing_org_only: bool = False
    descope_session_subject: str | None = None


_Identity = TypeVar("_Identity", RequestIdentity, _Credentials)


@dataclass(frozen=True)
class LoginIdentity:
    user_id: str
    login_id: str
    email: str | None
    organizations: dict[str, tuple[str, ...]]
    organization: str | None
    permissions: tuple[str, ...] = ()
    personal_key_issuer: str | None = None

    @property
    def current_organization(self) -> str:
        return require_organization(self.organizations, self.organization)


@dataclass(frozen=True)
class PersonalKeyLogin:
    issuer: str
    subject: str
    organizations: frozenset[str]


def get_default_org(session: Session) -> Org:
    org = OrganizationRepository(session).get_by_name(DEFAULT_ORG_NAME)
    if not org:
        raise RuntimeError("Default org not found — run the migration")
    return org


def _create_org(tenant_name: str, session: Session) -> Org:
    repository = OrganizationRepository(session)
    repository.create(tenant_name)
    org = repository.get_by_name(tenant_name)
    if org is None:
        raise HTTPException(status_code=500, detail="Internal error during org creation")
    return org


def get_or_create_org(tenant_name: str, session: Session) -> Org:
    return OrganizationRepository(session).get_by_name(tenant_name) or _create_org(tenant_name, session)


def _require_org(credentials: _Credentials, session: Session) -> Org:
    if (
        not credentials.self_hosted
        and credentials.access_key_id
        and AccessKeyRevocationRepository(session).is_revoked(credentials.access_key_id)
    ):
        raise HTTPException(status_code=401, detail="Invalid API key")
    org = get_or_create_org(credentials.tenant_name, session)
    prepare_org_storage(session, org)
    return org


def prepare_org_storage(session: Session, org: Org) -> None:
    try:
        ensure_managed_org_bucket(session, org)
    except TenantBucketError as exc:
        logger.exception("Failed to prepare organization storage", extra={"org_id": str(org.id)})
        raise HTTPException(
            status_code=503, detail="Organization storage is not ready. Try again later or contact Vals support."
        ) from exc


def _chosen_organization(organizations: list[str], requested: str | None, claims: Mapping[str, Any]) -> str | None:
    if requested:
        return requested
    if (current := descope.string_claim(claims, "dct")) in organizations:
        return current
    return organizations[0] if len(organizations) == 1 else None


def require_organization(organizations: Collection[str], chosen: str | None) -> str:
    if chosen is None:
        if organizations:
            detail = SEVERAL_ORGANIZATIONS
        elif config.SELF_SERVE_ORGS_ENABLED:
            detail = (
                "This login is not in an organization yet. Run `valkyrie org create ORGANIZATION` to create one, "
                "or ask an organization admin to run `valkyrie org invite EMAIL`."
            )
        else:
            detail = NO_ORGANIZATION
        raise HTTPException(status_code=400, detail=detail)
    if chosen not in organizations:
        raise HTTPException(status_code=403, detail=NOT_A_MEMBER)
    return chosen


_ACCEPTANCE_ROUTES = frozenset(
    {
        ("POST", "/start-benchmark"),
        ("GET", "/fetch-benchmark"),
        ("GET", "/benchmarks/{benchmark_id}"),
        ("GET", "/benchmarks/{benchmark_id}/artifacts"),
        ("GET", "/benchmarks/{benchmark_id}/artifacts/download-url"),
        ("GET", "/v1/benchmarks/{benchmark}/datasets/{name}"),
        ("PATCH", "/v1/benchmarks/{benchmark}/datasets/{name}"),
        ("POST", "/v1/benchmarks/{benchmark}/datasets/{name}/blobs/missing"),
        ("PUT", "/v1/benchmarks/{benchmark}/datasets/{name}/blobs/{digest}"),
        ("GET", "/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}"),
        ("POST", "/v1/benchmarks/{benchmark}/datasets/{name}/versions"),
    }
)


async def restrict_acceptance_routes(request: Request) -> None:
    install = config.OIDC_AUTH
    if not isinstance(install, InstallOIDCAuth) or (client_id := install.identity.acceptance_client_id) is None:
        return
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        return
    try:
        claimed_client = decode(token, options={"verify_signature": False}).get("client_id")
    except PyJWTError:
        return
    route = request.scope.get("route")
    if claimed_client == client_id:
        oidc = await asyncio.to_thread(install.authenticate, token, request.headers.get(TENANT_HEADER))
        if (request.method, getattr(route, "path", None)) not in _ACCEPTANCE_ROUTES:
            raise HTTPException(status_code=403, detail="The acceptance client cannot access this route")
        request.state.install_acceptance = oidc


def require_install_provisioning_client(request: Request) -> None:
    install = config.OIDC_AUTH
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if (
        not isinstance(install, InstallOIDCAuth)
        or not install.identity.saas_multi_org
        or scheme.lower() != "bearer"
        or not token
        or request.headers.get("x-api-key")
    ):
        raise HTTPException(status_code=403, detail="Install service client required")
    install.require_provisioning_client(token)


async def _get_credentials(request: Request) -> _Credentials | None:
    if not AUTH_REQUIRED and not isinstance(getattr(request.state, "install_acceptance", None), OIDCIdentity):
        return None
    credentials = await _authenticate(request, read_credential(request))
    require_read_method(request, credentials.read_only)
    return credentials


def _bearer_subject(claims: Mapping[str, Any]) -> tuple[str | None, str | None]:
    subject = descope.string_claim(claims, "sub")
    canonical = descope.string_claim(claims, "dsub") or subject
    key_id = descope.string_claim(claims, "keyId")
    owner = descope.string_claim(claims, "user_id")
    custom = claims.get("customClaims")
    nested: Mapping[str, object] = cast(Mapping[str, object], custom) if isinstance(custom, Mapping) else {}
    nested_owner = descope.string_claim(nested, "user_id")
    key_subject = canonical and canonical.startswith("K")
    if not (key_id or owner or nested_owner or key_subject or descope.has_claim(claims, descope.KeyClaim.USER)):
        return None, subject
    if not (key_id or canonical):
        raise HTTPException(status_code=401, detail="Invalid session")
    if owner is None and nested.get(descope.KeyClaim.USER) is True:
        owner = nested_owner
    return key_id or canonical, owner


async def _authenticate(request: Request, credential: Credential) -> _Credentials:
    token, is_session = credential.token.get_secret_value(), credential.is_session
    if credential.transport is Transport.COOKIE and (config.OIDC_AUTH is not None or config.SELF_HOSTED_AUTH_FILE):
        raise HTTPException(status_code=401, detail="This Tracker does not support Descope session cookies")
    verifier = config.OIDC_AUTH
    if verifier is not None and is_session:
        acceptance = getattr(request.state, "install_acceptance", None)
        oidc = (
            acceptance
            if isinstance(acceptance, OIDCIdentity)
            else await asyncio.to_thread(verifier.authenticate, token, credential.tenant)
        )
        return _Credentials(
            read_only=oidc.role == "reader",
            tenant_name=oidc.organization,
            email=oidc.email,
            user_id=oidc.user_id,
            self_hosted=True,
            oidc_role=oidc.role,
            acceptance_dataset_id=oidc.acceptance_dataset_id,
            existing_org_only=isinstance(verifier, InstallOIDCAuth) and verifier.identity.saas_multi_org,
        )
    if config.SELF_HOSTED_AUTH_FILE:
        if is_session:
            raise HTTPException(status_code=401, detail="This Tracker requires an x-api-key access key")
        keys = await asyncio.to_thread(load_self_hosted_keys, config.SELF_HOSTED_AUTH_FILE)
        key = keys.authenticate(token, credential.tenant)
        return _Credentials(
            read_only=key.read_only,
            tenant_name=keys.organization,
            access_key_id=key.id,
            email=key.email.lower(),
            user_id=key.id,
            self_hosted=True,
        )
    if is_session:
        claims = await descope.run_in_executor(descope.validate_bearer, token, executor=descope.credential_executor)
        tenants_claim = claims.get("tenants")
        tenants = (
            [str(name) for name in cast(Mapping[object, object], tenants_claim)]
            if isinstance(tenants_claim, Mapping)
            else []
        )
        key_id, user_id = _bearer_subject(claims)
        if key_id:
            descope.require_single_key_tenant(tenants)
        tenant = require_organization(tenants, _chosen_organization(tenants, credential.tenant, claims))
        user_key = descope.has_claim(claims, descope.KeyClaim.USER)
        requires_membership = user_key or (key_id is None and user_id is not None)
        if requires_membership and not await descope.is_member(user_id, tenant):
            raise HTTPException(status_code=401, detail="Invalid session")

        return _Credentials(
            read_only=descope.has_claim(claims, descope.KeyClaim.READ_ONLY),
            tenant_name=tenant,
            access_key_id=key_id,
            descope_session_subject=descope.string_claim(claims, "sub"),
            record_key_usage=user_key,
            email=descope.string_claim(claims, "email", lowercase=True),
            name=descope.string_claim(claims, "name"),
            user_id=user_id,
            passkey=key_id is None and "webauthn" in (claims.get("amr") or ()),
        )

    key = await descope.run_in_executor(exchange_and_normalize_access_key, token, executor=descope.credential_executor)
    if key.requires_membership and not await descope.is_member(key.user_id, key.tenant_name):
        raise HTTPException(status_code=401, detail="Invalid API key")
    return _Credentials(
        tenant_name=key.tenant_name,
        read_only=key.read_only,
        access_key_id=key.access_key_id,
        record_key_usage=key.requires_membership,
        email=key.email,
        name=key.name,
        user_id=key.user_id,
    )


def _auth_method(credentials: _Credentials) -> str:
    if credentials.oidc_role is not None:
        return "oidc"
    if credentials.self_hosted:
        return "self_hosted_key"
    return "access_key" if credentials.access_key_id else "session"


async def _identity_from_credentials(credentials: _Credentials | None, session: Session) -> RequestIdentity:
    if credentials is None:
        org = await database_call(lambda: get_default_org(session))
        add_request_fields(auth_method="none", org=org.name)
        set_user_context(org_id=org.id)
        return RequestIdentity(org=org)
    if credentials.existing_org_only:
        org = await database_call(lambda: OrganizationRepository(session).get_by_name(credentials.tenant_name))
        if org is None:
            raise HTTPException(status_code=403, detail="This login cannot access the requested organization")
    else:
        org = await database_call(lambda: _require_org(credentials, session))
    add_request_fields(
        auth_method=_auth_method(credentials),
        actor=credentials.user_id or credentials.access_key_id or credentials.oidc_role,
        org=org.name,
    )
    set_user_context(
        org_id=org.id,
        user_id=credentials.user_id or credentials.access_key_id or credentials.oidc_role,
        email=credentials.email,
    )
    if credentials.access_key_id and credentials.record_key_usage:
        access_key_usage.record(org.name, credentials.access_key_id)
    return RequestIdentity(
        org=org,
        access_key_id=credentials.access_key_id,
        descope_session_subject=credentials.descope_session_subject,
        email=credentials.email,
        name=credentials.name,
        user_id=credentials.user_id,
        passkey=credentials.passkey,
        self_hosted=credentials.self_hosted,
        read_only=credentials.read_only,
        acceptance_dataset_id=credentials.acceptance_dataset_id,
    )


async def get_current_identity(
    credentials: _Credentials | None = Depends(_get_credentials), session: Session = Depends(get_session)
) -> RequestIdentity:
    return await _identity_from_credentials(credentials, session)


def get_current_org(identity: RequestIdentity = Depends(get_current_identity)) -> Org:
    return identity.org


async def resolve_request_identity(request: Request, session: Session) -> RequestIdentity:
    return await get_current_identity(await _get_credentials(request), session)


async def platform_permissions(management: MGMT, user: Mapping[str, Any]) -> set[str]:
    if not (role_names := user.get("roleNames")):
        return set()
    with descope.descope_call("load project roles"):
        response = await descope.run_in_executor(descope.load_project_roles, management)
    return {
        permission
        for role in response["roles"]
        if not role.get("tenantId") and role["name"] in role_names
        for permission in role.get("permissionNames") or ()
    }


async def get_current_login(request: Request) -> LoginIdentity:
    management = descope.descope_management()
    if management is None:
        raise HTTPException(status_code=404, detail="This Tracker cannot look up logins")
    credential = read_credential(request)
    claims = (
        await descope.run_in_executor(
            descope.validate_bearer, credential.token.get_secret_value(), executor=descope.credential_executor
        )
        if credential.is_session
        else {}
    )
    key_id, user_id = _bearer_subject(claims)
    if key_id is not None or user_id is None:
        raise HTTPException(status_code=403, detail=LOGIN_REQUIRED)
    user = await descope.live_user(user_id)
    if user is None or ("status" in user and user["status"] != "enabled"):
        raise HTTPException(status_code=403, detail=LOGIN_REQUIRED)
    organizations = descope.user_tenant_roles(user)
    permissions = await platform_permissions(management, user)
    organization = _chosen_organization(list(organizations), credential.tenant, claims)
    email = descope.string_claim(user, "email", lowercase=True) if user.get("verifiedEmail") is True else None
    add_request_fields(
        auth_method="session", actor=user_id, org=organization if organization in organizations else None
    )
    set_user_context(user_id=user_id, email=email)
    return LoginIdentity(
        personal_key_issuer=claims.get("iss")
        if user.get("status") == "enabled" and user.get("userId") == user_id
        else None,
        user_id=user_id,
        login_id=descope.primary_login_id(user) or user_id,
        email=email,
        organizations=organizations,
        organization=organization,
        permissions=tuple(sorted(permissions)),
    )


async def resolve_personal_key_owner(
    request: Request, login: LoginIdentity = Depends(get_current_login)
) -> PersonalKeyLogin:
    issuer = os.environ.get("DESCOPE_EXPECTED_ISSUER")
    if not issuer or not issuer.strip():
        raise HTTPException(status_code=503, detail="Personal key issuer is not configured")
    failure = HTTPException(status_code=403, detail="An enabled login from the personal key issuer is required")
    staff_client = descope.personal_key_user_client()
    if staff_client is None:
        if login.personal_key_issuer != issuer:
            raise failure
        return PersonalKeyLogin(issuer, login.user_id, frozenset(login.organizations))

    credential = SecretStr(request.cookies.get("valkyrie_personal_owner", ""))
    if not credential:
        raise failure
    with descope.descope_call("verify the personal key owner"):
        try:
            claims = cast(
                dict[str, Any],
                await descope.run_in_executor(
                    staff_client.validate_session, credential.get_secret_value(), executor=descope.credential_executor
                ),
            )
        except (AuthException, PyJWTError):
            raise failure from None
    key_id, subject = _bearer_subject(claims)
    if (
        claims.get("iss") != issuer
        or key_id is not None
        or subject is None
        or claims.get("sub") != subject
        or descope.has_claim(claims, descope.KeyClaim.RUN)
    ):
        raise failure
    user = await descope.live_personal_key_owner(subject)
    if user is None or user.get("userId") != subject or user.get("status") != "enabled":
        raise failure
    return PersonalKeyLogin(issuer, subject, frozenset(descope.user_tenant_roles(user)))


def get_current_starter(identity: RequestIdentity = Depends(get_current_identity)) -> RequestIdentity:
    if identity.email is None and identity.user_id is not None:
        profile = descope.load_user_profile(identity.user_id)
        identity = replace(identity, email=profile.email, name=identity.name or profile.name)
        set_user_context(org_id=identity.org.id, user_id=identity.user_id, email=profile.email)
    return identity


async def _resolve_run_owner(
    management: MGMT, identity: _Identity, subject_id: str
) -> tuple[_Identity, dict[str, Any] | None]:
    if identity.user_id is not None:
        user = await descope.cached_run_owner_user(identity.user_id)
        if user is not None:
            return identity, user
        if identity.access_key_id is not None:
            raise HTTPException(status_code=403, detail="This user cannot start or retry benchmarks")

    with descope.descope_call("load the access key"):
        try:
            response = await descope.run_in_executor(
                cast(Callable[[str], dict[str, Any]], management.access_key.load),
                subject_id,
                executor=descope.credential_executor,
            )
            key = response["key"]
        except AuthException as exc:
            if exc.status_code in (400, 404):
                raise HTTPException(status_code=403, detail="This user cannot start or retry benchmarks") from exc
            raise
    bound_user_id = descope.string_claim(key, "boundUserId")
    identity = replace(identity, access_key_id=subject_id, user_id=bound_user_id)
    if bound_user_id is None:
        return identity, None
    user = await descope.cached_run_owner_user(bound_user_id)
    if user is None:
        raise HTTPException(status_code=403, detail="This user cannot start or retry benchmarks")
    return identity, user


async def _authorize_runner(identity: _Identity) -> _Identity:
    if isinstance(identity, _Credentials) and identity.self_hosted:
        if identity.oidc_role == "reader":
            raise HTTPException(status_code=403, detail="This login cannot start or retry runs")
        return identity
    if identity.tenant_name in PASSKEY_ORGS and not identity.passkey:
        raise HTTPException(status_code=403, detail=f"Runs in {identity.tenant_name} need a passkey `valkyrie login`")
    subject_id = identity.user_id or identity.access_key_id
    if subject_id is None:
        return identity
    management = descope.descope_management()
    if management is None:
        raise HTTPException(status_code=503, detail="Auth service unavailable")
    identity, user = await _resolve_run_owner(management, identity, subject_id)
    if user is None:
        return identity
    if "valkyrie-no-start" in (user.get("roleNames") or ()) or "valkyrie-no-start" in descope.user_tenant_roles(
        user
    ).get(identity.tenant_name, ()):
        raise HTTPException(status_code=403, detail="This user cannot start or retry benchmarks")
    if identity.email is None:
        identity = replace(
            identity,
            email=descope.string_claim(user, "email", lowercase=True),
            name=identity.name or descope.clean_string(user.get("name") or user.get("displayName")),
        )
    return identity


async def get_current_runner(
    credentials: _Credentials | None = Depends(_get_credentials), session: Session = Depends(get_session)
) -> RequestIdentity:
    if credentials is None:
        return await _authorize_runner(await _identity_from_credentials(None, session))
    credentials = await _authorize_runner(credentials)
    return await _identity_from_credentials(credentials, session)
