from collections import OrderedDict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from threading import Event, Lock, Thread
from typing import Any, cast

from sqlalchemy.engine import Engine
from sqlmodel import Session

from tracker.auth.descope import KeyClaim, descope_access_keys
from tracker.database.models import AccessKeyListing
from tracker.database.session import engine
from tracker.logging import get_logger
from tracker.repositories.access_key_listing import AccessKeyListingRepository
from tracker.repositories.access_key_usage import AccessKeyUsageRepository

logger = get_logger(__name__)


def _save_usage(entries: Mapping[tuple[str, str], datetime]) -> None:
    with Session(engine) as session:
        AccessKeyUsageRepository(session).record_batch(entries)


class AccessKeyUsageRecorder:
    def __init__(
        self,
        save: Callable[[Mapping[tuple[str, str], datetime]], None] = _save_usage,
        *,
        capacity: int = 10_000,
        interval: float = 60,
    ) -> None:
        self._save = save
        self._capacity = capacity
        self._interval = interval
        self._pending: OrderedDict[tuple[str, str], datetime] = OrderedDict()
        self._lock = Lock()
        self._stop = Event()
        self._thread: Thread | None = None

    def record(self, organization: str, key_id: str) -> None:
        now = datetime.now(UTC)
        key = (organization, key_id)
        with self._lock:
            self._pending[key] = now
            self._pending.move_to_end(key)
            if len(self._pending) > self._capacity:
                self._pending.popitem(last=False)

    def flush(self) -> None:
        with self._lock:
            batch, self._pending = self._pending, OrderedDict()
        if not batch:
            return
        try:
            self._save(batch)
        except Exception:
            logger.exception("Failed to record access key usage")
            with self._lock:
                for key, timestamp in reversed(batch.items()):
                    if len(self._pending) >= self._capacity:
                        break
                    if key not in self._pending:
                        self._pending[key] = timestamp
                        self._pending.move_to_end(key, last=False)

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            self.flush()
        self.flush()

    def start(self) -> None:
        self._stop.clear()
        self._thread = Thread(target=self._run, name="access-key-usage", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(5)
            if self._thread.is_alive():
                logger.error("Access key usage thread did not stop before shutdown")


access_key_usage = AccessKeyUsageRecorder()


LISTING_REFRESH_AFTER = timedelta(seconds=30)
_refreshing: set[str] = set()
_refreshing_lock = Lock()


def search_user_access_keys(organization: str) -> list[dict[str, Any]]:
    access_keys: Any = descope_access_keys()
    response = cast(dict[str, Any], access_keys.search_all_access_keys(tenant_ids=[organization]))
    keys: list[dict[str, Any]] = []
    for key in cast(list[dict[str, Any]], response.get("keys") or []):
        claims = cast(dict[str, Any], key.get("customClaims") or {})
        tenants = {tenant.get("tenantId") for tenant in cast(list[dict[str, Any]], key.get("keyTenants") or [])}
        if claims.get(KeyClaim.USER) is True and isinstance(claims.get("user_id"), str) and tenants == {organization}:
            keys.append(
                {
                    "id": key["id"],
                    "name": key["name"],
                    "user_id": claims["user_id"],
                    "created_by": claims.get("email") or claims["user_id"],
                    "created_time": key.get("createdTime"),
                    "expire_time": key.get("expireTime"),
                    "read_only": claims.get(KeyClaim.READ_ONLY) is True,
                }
            )
    return keys


def listing_is_stale(listing: AccessKeyListing, now: datetime) -> bool:
    refreshed_at = listing.refreshed_at
    return refreshed_at is None or now - refreshed_at.replace(tzinfo=refreshed_at.tzinfo or UTC) > LISTING_REFRESH_AFTER


def invalidate_access_key_listing(listings: AccessKeyListingRepository, organization: str) -> None:
    try:
        listings.invalidate(organization)
    except Exception:
        logger.warning("Failed to invalidate the access key listing for %s", organization, exc_info=True)


def refresh_access_key_listing(bind: Engine, organization: str, generation: int) -> None:
    with _refreshing_lock:
        if organization in _refreshing:
            return
        _refreshing.add(organization)
    try:
        keys = search_user_access_keys(organization)
        with Session(bind) as session:
            AccessKeyListingRepository(session).save(organization, generation, keys, datetime.now(UTC))
    except Exception:
        logger.warning("Failed to refresh the access key listing for %s", organization, exc_info=True)
    finally:
        with _refreshing_lock:
            _refreshing.discard(organization)
