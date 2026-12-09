from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
import hmac
import math
import secrets
from threading import Condition
import time
from typing import Any, cast

from cachetools import TLRUCache, cached
from descope import DescopeClient
from descope.exceptions import AuthException
from fastapi import HTTPException, Request
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import ReadTimeout
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from tracker.auth import descope
from tracker.auth.credentials import READ_METHODS
from tracker.config import BenchmarkServiceDestination
from tracker.logging import get_logger
from tracker.outbound_security import validate_service_headers

logger = get_logger(__name__)


BENCHMARK_SERVICE_API_KEY_HEADER = "X-Descope-Api-Key"


@dataclass(frozen=True)
class CachedAccessKeyClaims:
    tenant_name: str
    access_key_id: str
    email: str | None
    name: str | None
    user_id: str | None
    read_only: bool
    cache_deadline_monotonic: float
    requires_membership: bool = False


_access_key_digest_secret = secrets.token_bytes(32)
_access_key_cache_condition = Condition()
_ACCESS_KEY_CACHE_MAX_SIZE = 1024
_access_key_cache: TLRUCache[bytes, CachedAccessKeyClaims, float] = TLRUCache(
    maxsize=_ACCESS_KEY_CACHE_MAX_SIZE,
    ttu=lambda _key, claims, _now: claims.cache_deadline_monotonic,
    timer=time.monotonic,
)


@retry(
    retry=retry_if_exception_type((ReadTimeout, RequestsConnectionError)),
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=0.5, min=0.5, max=2),
    reraise=True,
)
def _exchange_access_key(api_key: str, descope_client: DescopeClient) -> dict[str, Any]:
    return cast(dict[str, Any], descope_client.exchange_access_key(api_key))


def _access_key_digest(api_key: str) -> bytes:
    return hmac.digest(_access_key_digest_secret, api_key.encode(), hashlib.sha256)


_ACCESS_KEY_CACHE_TTL_SECONDS = 60.0
_ACCESS_KEY_EXPIRY_SKEW_SECONDS = 1.0


def _cache_deadline(jwt_expires_at: float, *, wall_now: float, monotonic_now: float) -> float:
    remaining = jwt_expires_at - wall_now - _ACCESS_KEY_EXPIRY_SKEW_SECONDS
    cache_seconds = min(_ACCESS_KEY_CACHE_TTL_SECONDS, max(0.0, remaining))
    return monotonic_now + cache_seconds


def _normalize_access_key_claims(jwt_response: Mapping[str, object]) -> CachedAccessKeyClaims:
    session_token = jwt_response.get("sessionToken")
    claims_from_token: Mapping[str, object] = (
        cast(Mapping[str, object], session_token) if isinstance(session_token, Mapping) else {}
    )
    claims: dict[str, object] = {**jwt_response, **claims_from_token}

    tenants = jwt_response.get("tenants")
    tenant_names: list[object] = list(cast(Mapping[object, object], tenants)) if isinstance(tenants, Mapping) else []
    if len(tenant_names) != 1:
        raise HTTPException(
            status_code=400,
            detail=f"Access key must be scoped to exactly one tenant, got {len(tenant_names)}",
        )

    access_key_id = descope.string_claim(claims, "keyId") or descope.string_claim(claims, "sub")
    if not access_key_id:
        raise HTTPException(status_code=400, detail="Descope JWT missing access key id")

    if descope.has_claim(claims, descope.KeyClaim.RUN):
        raise HTTPException(status_code=401, detail="Invalid API key")
    custom = claims.get("customClaims")
    user_id = descope.string_claim(claims, "user_id") or (
        descope.string_claim(cast(Mapping[str, object], custom), "user_id") if isinstance(custom, Mapping) else None
    )
    expires_at = claims.get("exp")
    try:
        jwt_expires_at = float(expires_at) if isinstance(expires_at, (int, float)) else 0.0
    except OverflowError:
        jwt_expires_at = 0.0
    return CachedAccessKeyClaims(
        tenant_name=str(tenant_names[0]),
        access_key_id=access_key_id,
        email=descope.string_claim(claims, "email", lowercase=True),
        name=descope.string_claim(claims, "name"),
        user_id=user_id,
        read_only=descope.has_claim(jwt_response, descope.KeyClaim.READ_ONLY)
        or descope.has_claim(claims_from_token, descope.KeyClaim.READ_ONLY),
        requires_membership=descope.has_claim(claims, descope.KeyClaim.USER),
        cache_deadline_monotonic=_cache_deadline(
            jwt_expires_at if math.isfinite(jwt_expires_at) else 0.0,
            wall_now=time.time(),
            monotonic_now=time.monotonic(),
        ),
    )


@cached(cache=_access_key_cache, key=_access_key_digest, condition=_access_key_cache_condition)
def exchange_and_normalize_access_key(api_key: str) -> CachedAccessKeyClaims:
    if not descope.client:
        raise RuntimeError("Descope client not initialized — check DESCOPE_PROJECT_ID and AUTH_REQUIRED")

    try:
        jwt_response = _exchange_access_key(api_key, descope.client)
    except AuthException as exc:
        logger.warning("Descope API key validation failed")
        raise HTTPException(status_code=401, detail="Invalid API key") from exc
    except Exception as exc:
        logger.warning("Descope API key validation failed because the provider is unavailable", exc_info=True)
        raise HTTPException(status_code=503, detail="Auth service unavailable") from exc

    return _normalize_access_key_claims(jwt_response)


def forward_tracker_api_key(
    service_headers: Mapping[str, str] | None,
    tracker_api_key: str | None,
    *,
    destination: BenchmarkServiceDestination,
) -> dict[str, str]:
    forwarded_headers = dict(service_headers or {})
    try:
        validate_service_headers(forwarded_headers)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Unsupported benchmark service header") from exc
    if not tracker_api_key or destination is not BenchmarkServiceDestination.HOSTED:
        return forwarded_headers

    if BENCHMARK_SERVICE_API_KEY_HEADER.lower() not in (key.lower() for key in forwarded_headers):
        forwarded_headers[BENCHMARK_SERVICE_API_KEY_HEADER] = tracker_api_key

    return forwarded_headers


READ_ONLY_POSTS = frozenset({"/usage-tokens"})


def require_read_method(request: Request, read_only: bool) -> None:
    if (
        read_only
        and request.method not in READ_METHODS
        and not (request.method == "POST" and request.url.path in READ_ONLY_POSTS)
    ):
        raise HTTPException(status_code=403, detail="This access key is read-only")
