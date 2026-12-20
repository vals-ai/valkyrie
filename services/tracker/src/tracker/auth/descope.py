from __future__ import annotations

import asyncio
from collections.abc import Callable, Collection, Generator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import copy_context
from dataclasses import dataclass
from enum import StrEnum
from functools import cache
import json
import math
import os
import random
from threading import Condition
import time
from typing import Any, TypeVar, cast
from weakref import WeakKeyDictionary, ref, ReferenceType

from cachetools import TLRUCache, cached
from descope import DescopeClient
from descope.exceptions import AuthException, RateLimitException
from descope.management.access_key import AccessKey
from descope.mgmt import MGMT
from fastapi import HTTPException
from jwt import PyJWTError

from tracker.config import (
    AUTH_REQUIRED,
    DESCOPE_CLI_CLIENT_ID,
    DESCOPE_MANAGEMENT_KEY,
    DESCOPE_ORG_ADMIN_ROLE,
    DESCOPE_PROJECT_ID,
    VALKYRIE_STAGE,
)
from tracker.database.session import server_engine
from tracker.exceptions import MembershipUnavailableError
from tracker.services.memberships import MembershipCache
from tracker.logging import get_logger

logger = get_logger(__name__)


_DESCOPE_CONCURRENCY = 8
_descope_executor = ThreadPoolExecutor(max_workers=_DESCOPE_CONCURRENCY, thread_name_prefix="tracker-auth-user")
credential_executor = ThreadPoolExecutor(max_workers=_DESCOPE_CONCURRENCY, thread_name_prefix="tracker-auth-key")
_descope_slots: WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[ThreadPoolExecutor, ReferenceType[asyncio.Semaphore]]
] = WeakKeyDictionary()
_SDKResult = TypeVar("_SDKResult")


@dataclass(frozen=True)
class DescopeUserProfile:
    email: str | None
    name: str | None


client: DescopeClient | None = (
    DescopeClient(
        project_id=DESCOPE_PROJECT_ID,
        management_key=DESCOPE_MANAGEMENT_KEY or None,
    )
    if AUTH_REQUIRED and DESCOPE_PROJECT_ID
    else None
)
_USER_LOOKUP_TIMEOUT_SECONDS = 2.0
user_client: DescopeClient | None = (
    DescopeClient(
        project_id=DESCOPE_PROJECT_ID,
        management_key=DESCOPE_MANAGEMENT_KEY or None,
        timeout_seconds=_USER_LOOKUP_TIMEOUT_SECONDS,
    )
    if AUTH_REQUIRED and DESCOPE_PROJECT_ID
    else None
)
_live_user_cache_condition = Condition()
_USER_LOOKUP_CACHE_TTL_SECONDS = 5.0
_USER_LOOKUP_CACHE_MAX_SIZE = 1024
_live_user_cache: TLRUCache[tuple[str, DescopeClient | None, str], dict[str, Any] | None, float] = TLRUCache(
    maxsize=_USER_LOOKUP_CACHE_MAX_SIZE,
    ttu=lambda _key, user, now: now + _USER_LOOKUP_CACHE_TTL_SECONDS if user is not None else now,
    timer=lambda: time.monotonic(),
)
_project_roles_cache: TLRUCache[tuple[str, MGMT], dict[str, Any], float] = TLRUCache(
    maxsize=_USER_LOOKUP_CACHE_MAX_SIZE,
    ttu=lambda _key, _roles, now: now + _USER_LOOKUP_CACHE_TTL_SECONDS,
    timer=lambda: time.monotonic(),
)
_live_user_pending: dict[
    tuple[asyncio.AbstractEventLoop, str, DescopeClient | None, str], asyncio.Task[dict[str, Any] | None]
] = {}
_live_user_tasks: set[asyncio.Task[dict[str, Any] | None]] = set()


async def run_in_executor(
    work: Callable[..., _SDKResult], *args: Any, executor: ThreadPoolExecutor = _descope_executor
) -> _SDKResult:
    loop = asyncio.get_running_loop()
    with _live_user_cache_condition:
        references = _descope_slots.setdefault(loop, {})
        reference = references.get(executor)
        slots = reference() if reference is not None else None
        if slots is None:
            slots = asyncio.Semaphore(_DESCOPE_CONCURRENCY)
            references[executor] = ref(slots)
    await slots.acquire()
    try:
        context = copy_context()
        future = loop.run_in_executor(executor, lambda: context.run(work, *args))
    except BaseException:
        slots.release()
        raise

    def finished(completed: asyncio.Future[_SDKResult]) -> None:
        slots.release()
        if not completed.cancelled():
            completed.exception()

    future.add_done_callback(finished)
    return await asyncio.shield(future)


def clean_string(value: object, *, lowercase: bool = False) -> str | None:
    if not isinstance(value, str) or not (value := value.strip()):
        return None
    return value.lower() if lowercase else value


def string_claim(claims: Mapping[str, object], name: str, *, lowercase: bool = False) -> str | None:
    return clean_string(claims.get(name), lowercase=lowercase)


def load_user_profile(user_id: str) -> DescopeUserProfile:
    if not client:
        return DescopeUserProfile(email=None, name=None)

    try:
        user_response = client.mgmt.user.load_by_user_id(user_id)
    except Exception:
        logger.warning("Failed to load Descope user profile", exc_info=True)
        return DescopeUserProfile(email=None, name=None)

    user = user_response.get("user")
    if not isinstance(user, Mapping):
        logger.warning("Descope user profile response did not include a user object")
        return DescopeUserProfile(email=None, name=None)

    return DescopeUserProfile(
        email=string_claim(user, "email", lowercase=True),
        name=clean_string(user.get("name") or user.get("displayName")),
    )


def _session_failure_reason(exc: AuthException | PyJWTError) -> str:
    if isinstance(exc, AuthException):
        reason = exc.error_message or exc.error_type or type(exc).__name__
    else:
        reason = type(exc).__name__
    return reason[:200]


class KeyClaim(StrEnum):
    RUN = "valkyrie_run_key"
    USER = "valkyrie_user_key"
    READ_ONLY = "valkyrie_read_only"


def has_claim(claims: Mapping[str, Any], name: str) -> bool:
    return any(
        isinstance(nested, Mapping) and cast(Mapping[str, object], nested).get(name)
        for nested in (claims, claims.get("customClaims"), claims.get("nsec"))
    )


def require_single_key_tenant(tenants: Collection[object]) -> None:
    if len(tenants) != 1:
        raise HTTPException(
            status_code=400, detail=f"Access key must be scoped to exactly one tenant, got {len(tenants)}"
        )


def validate_bearer(jwt: str) -> dict[str, Any]:
    if not client:
        raise RuntimeError("Descope client not initialized — check DESCOPE_PROJECT_ID and AUTH_REQUIRED")

    failure_reasons: list[str] = []
    for audience in (None, DESCOPE_CLI_CLIENT_ID) if DESCOPE_CLI_CLIENT_ID else (None,):
        try:
            claims = cast(dict[str, Any], client.validate_session(jwt, audience=audience))
        except (AuthException, PyJWTError) as exc:
            failure_reasons.append(_session_failure_reason(exc))
            continue
        if has_claim(claims, KeyClaim.RUN):
            raise HTTPException(status_code=401, detail="Invalid session")
        return claims
    logger.warning("Descope session validation failed: %s", ", ".join(dict.fromkeys(failure_reasons)))
    raise HTTPException(status_code=401, detail="Invalid session")


def descope_management() -> MGMT | None:
    return client.mgmt if client is not None and DESCOPE_MANAGEMENT_KEY else None


def descope_access_keys() -> AccessKey | None:
    return management.access_key if (management := descope_management()) else None


@cache
def personal_key_user_client() -> DescopeClient | None:
    issuer = os.environ.get("DESCOPE_EXPECTED_ISSUER")
    if VALKYRIE_STAGE != "prod" or not issuer or issuer == DESCOPE_PROJECT_ID:
        return None
    management_key = os.environ.get("PERSONAL_KEY_MANAGEMENT_KEY")
    if not management_key:
        raise ValueError("Set PERSONAL_KEY_MANAGEMENT_KEY for the separate Prod personal key owner directory")
    return DescopeClient(
        project_id=issuer,
        management_key=management_key,
        timeout_seconds=_USER_LOOKUP_TIMEOUT_SECONDS,
    )


def personal_key_owner_lookup_configured() -> bool:
    return personal_key_user_client() is not None or descope_management() is not None


def _user_lookup_retry_after(exc: Exception) -> float:
    parameters = getattr(exc, "rate_limit_parameters", None)
    if not isinstance(parameters, Mapping):
        return 0.0
    value = cast(Mapping[str, object], parameters).get("Retry-After")
    if not isinstance(value, (str, int, float)):
        return 0.0
    try:
        delay = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    return delay if math.isfinite(delay) and delay > 0 else 0.0


def invalidate_user_cache(user_id: str) -> None:
    try:
        _membership_cache.invalidate(DESCOPE_PROJECT_ID, user_id)
    finally:
        with _live_user_cache_condition:
            _project_roles_cache.clear()
            for key in list(_live_user_cache):
                if key[2] == user_id:
                    _live_user_cache.pop(key, None)
            for key in list(_live_user_pending):
                if key[-1] == user_id:
                    _live_user_pending.pop(key, None)


def _user_lookup_finished(task: asyncio.Task[dict[str, Any] | None]) -> None:
    _live_user_tasks.discard(task)
    if not task.cancelled():
        task.exception()


async def cached_run_owner_user(user_id: str) -> dict[str, Any] | None:
    key = (DESCOPE_PROJECT_ID, user_client, user_id)
    pending_key = (asyncio.get_running_loop(), *key)
    with _live_user_cache_condition:
        try:
            return _live_user_cache[key]
        except KeyError:
            pass
        task = _live_user_pending.get(pending_key)
        if task is None:
            task = asyncio.create_task(_refresh_run_owner_user(pending_key))
            _live_user_pending[pending_key] = task
            _live_user_tasks.add(task)
            task.add_done_callback(_user_lookup_finished)
    return await asyncio.shield(task)


async def _refresh_run_owner_user(
    pending_key: tuple[asyncio.AbstractEventLoop, str, DescopeClient | None, str],
) -> dict[str, Any] | None:
    key = pending_key[1:]
    task = asyncio.current_task()
    try:
        user = await live_user(key[2])
        with _live_user_cache_condition:
            if user is not None and _live_user_pending.get(pending_key) is task:
                _live_user_cache[key] = user
        return user
    finally:
        with _live_user_cache_condition:
            if _live_user_pending.get(pending_key) is task:
                del _live_user_pending[pending_key]


_USER_LOOKUP_RETRY_BUDGET_SECONDS = 15.0
_USER_LOOKUP_ATTEMPTS = 5


async def live_user(user_id: str, *, require_404: bool = False) -> dict[str, Any] | None:
    return await _live_user(user_client, user_id, require_404=require_404)


async def live_personal_key_owner(user_id: str) -> dict[str, Any] | None:
    if (staff_client := personal_key_user_client()) is not None:
        return await _live_user(staff_client, user_id, require_404=True)
    return await live_user(user_id, require_404=True)


async def _live_user(lookup_client: DescopeClient | None, user_id: str, *, require_404: bool) -> dict[str, Any] | None:
    deadline = time.monotonic() + _USER_LOOKUP_RETRY_BUDGET_SECONDS
    attempt = 0
    while True:
        attempt += 1
        try:
            if lookup_client is None:
                raise RuntimeError("Descope client not initialized")
            async with asyncio.timeout(max(0.0, deadline - time.monotonic())):
                response = await run_in_executor(
                    cast(Callable[[str], dict[str, Any]], lookup_client.mgmt.user.load_by_user_id), user_id
                )
            if require_404 and response["user"] is None:
                raise ValueError("Missing Descope user")
            return cast(dict[str, Any], response["user"])
        except Exception as exc:
            if isinstance(exc, AuthException) and (
                exc.status_code == 404 or (not require_404 and exc.status_code == 400)
            ):
                return None
            rate_limited = isinstance(exc, RateLimitException) or (
                isinstance(exc, AuthException) and str(exc.status_code) in ("429", "E130429")
            )
            if rate_limited and attempt < _USER_LOOKUP_ATTEMPTS:
                delay = max(_user_lookup_retry_after(exc), random.uniform(0, min(4.0, 0.5 * 2 ** (attempt - 1))))
                if time.monotonic() + delay + 2 * _USER_LOOKUP_TIMEOUT_SECONDS < deadline:
                    await asyncio.sleep(delay)
                    if time.monotonic() + 2 * _USER_LOOKUP_TIMEOUT_SECONDS < deadline:
                        continue
            logger.warning("Descope user lookup failed: %s", type(exc).__name__, exc_info=True)
            raise HTTPException(status_code=503, detail="Auth service unavailable") from exc


def _descope_failure(exc: Exception) -> str:
    parts = [type(exc).__name__, str(getattr(exc, "status_code", "") or "")]
    if isinstance(exc, AuthException):
        try:
            details: object = json.loads(exc.error_message or "{}")
        except (TypeError, ValueError):
            details = None
        if isinstance(details, dict):
            fields = cast(dict[str, object], details)
            parts.extend(str(fields[key]) for key in ("errorCode", "errorDescription") if fields.get(key))
    return " ".join(part for part in parts if part)


@contextmanager
def descope_call(action: str) -> Generator[None]:
    try:
        yield
    except HTTPException:
        raise
    except Exception as exc:
        logger.warning("Descope failed to %s: %s", action, _descope_failure(exc), exc_info=True)
        raise HTTPException(status_code=503, detail=f"Could not {action}; try again") from exc


def user_tenant_roles(user: Mapping[str, Any]) -> dict[str, tuple[str, ...]]:
    return {t["tenantId"]: tuple(t.get("roleNames") or ()) for t in user.get("userTenants") or ()}


async def _load_membership_roles(user_id: str) -> dict[str, tuple[str, ...]]:
    if user_client is None:
        raise RuntimeError("Descope client not initialized")
    try:
        response = await run_in_executor(
            cast(Callable[[str], dict[str, Any]], user_client.mgmt.user.load_by_user_id), user_id
        )
    except AuthException as error:
        if error.status_code in (400, 404):
            return {}
        raise
    user = response.get("user")
    return user_tenant_roles(user) if isinstance(user, dict) else {}


_membership_cache = MembershipCache(server_engine, _load_membership_roles)


async def _cached_membership_roles(user_id: str) -> dict[str, tuple[str, ...]]:
    return await _membership_cache.get(DESCOPE_PROJECT_ID, user_id)


async def _membership_roles(user_id: str | None) -> dict[str, tuple[str, ...]]:
    management = descope_management()
    if management is None or user_id is None:
        return {}
    try:
        return await _cached_membership_roles(user_id)
    except MembershipUnavailableError as error:
        raise HTTPException(status_code=503, detail="Auth service unavailable") from error


async def is_member(user_id: str | None, tenant: str) -> bool:
    return tenant in await _membership_roles(user_id)


async def has_tenant_role(user_id: str | None, tenant: str, role: str) -> bool:
    return role in (await _membership_roles(user_id)).get(tenant, ())


def _check_platform_org_admin(management: MGMT, user_id: str, org_name: str) -> bool:
    relation = {
        "resource": org_name,
        "resourceType": "Organization",
        "relation": "can_manage_users",
        "target": user_id,
        "targetType": "User",
    }
    results = cast(list[dict[str, Any]], management.fga.check([relation]))
    return bool(results and results[0].get("allowed"))


async def is_platform_org_admin(user_id: str | None, org_name: str) -> bool:
    management = descope_management()
    if management is None or user_id is None:
        return False
    with descope_call("check platform organization permissions"):
        return await run_in_executor(_check_platform_org_admin, management, user_id, org_name)


async def is_org_admin(user_id: str | None, org_name: str) -> bool:
    return await has_tenant_role(user_id, org_name, DESCOPE_ORG_ADMIN_ROLE) or await is_platform_org_admin(
        user_id, org_name
    )


def primary_login_id(user: Mapping[str, Any]) -> str | None:
    return next(iter(user.get("loginIds") or []), None)


@cached(
    cache=_project_roles_cache,
    key=lambda management: (DESCOPE_PROJECT_ID, management),
    condition=_live_user_cache_condition,
)
def load_project_roles(management: MGMT) -> dict[str, Any]:
    return cast(dict[str, Any], management.role.load_all())
