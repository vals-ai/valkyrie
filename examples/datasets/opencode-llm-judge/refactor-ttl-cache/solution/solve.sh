#!/bin/bash
set -euo pipefail

cat > /app/cache.py << 'EOF'
from collections import OrderedDict
import threading
import time


class TTLCache:
    def __init__(self, ttl_seconds: float = 60.0, maxsize: int = 128) -> None:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        if maxsize <= 0:
            raise ValueError("maxsize must be positive")
        self.ttl_seconds = ttl_seconds
        self.maxsize = maxsize
        self._lock = threading.Lock()
        self._store: OrderedDict[str, tuple[object, float]] = OrderedDict()

    def _purge_expired(self, now: float) -> None:
        expired = [key for key, (_, expires_at) in self._store.items() if now >= expires_at]
        for key in expired:
            del self._store[key]

    def set(self, key: str, value: object) -> None:
        now = time.monotonic()
        with self._lock:
            self._purge_expired(now)
            if key in self._store:
                self._store.move_to_end(key)
            elif len(self._store) >= self.maxsize:
                self._store.popitem(last=False)
            self._store[key] = (value, now + self.ttl_seconds)

    def get(self, key: str, default: object = None) -> object:
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return default
            value, expires_at = entry
            if now >= expires_at:
                del self._store[key]
                return default
            return value

    def delete(self, key: str) -> None:
        with self._lock:
            self._store.pop(key, None)

    def __len__(self) -> int:
        now = time.monotonic()
        with self._lock:
            self._purge_expired(now)
            return len(self._store)
EOF

cat > /app/test_cache.py << 'EOF'
import threading
import time
import unittest

from cache import TTLCache


class TestTTLCache(unittest.TestCase):
    def test_expiry(self) -> None:
        cache = TTLCache(ttl_seconds=0.05)
        cache.set("k", "v")
        self.assertEqual(cache.get("k"), "v")
        time.sleep(0.08)
        self.assertIsNone(cache.get("k"))
        self.assertEqual(len(cache), 0)

    def test_eviction(self) -> None:
        cache = TTLCache(ttl_seconds=10.0, maxsize=2)
        cache.set("a", 1)
        cache.set("b", 2)
        cache.set("c", 3)
        self.assertIsNone(cache.get("a"))
        self.assertEqual(cache.get("b"), 2)
        self.assertEqual(cache.get("c"), 3)

    def test_concurrent_access(self) -> None:
        cache = TTLCache(ttl_seconds=5.0, maxsize=64)

        def worker(offset: int) -> None:
            for index in range(50):
                key = f"k-{offset}-{index}"
                cache.set(key, index)
                cache.get(key)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertLessEqual(len(cache), 64)


if __name__ == "__main__":
    unittest.main()
EOF

cat > /app/NOTES.md << 'EOF'
# TTL Cache Design Notes

- **Locking:** A single `threading.Lock` serializes `get`, `set`, `delete`, and `__len__` so expiry checks and dictionary updates remain atomic across threads.
- **Eviction:** `OrderedDict` tracks insertion order; `set` purges expired entries with `time.monotonic()` first and only evicts the oldest live key when `len(self._store) >= self.maxsize`.
EOF
