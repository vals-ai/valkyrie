# Refactor the TTL cache

`/app/cache.py` implements a small in-memory TTL cache with several production bugs.

## Requirements

1. Replace wall-clock `time.time()` with `time.monotonic()` so clock adjustments do not break expiry.
2. Make `get`, `set`, `delete`, and `__len__` thread-safe using `threading.Lock`.
3. Add a `maxsize` parameter (default `128`) that evicts the oldest entry when full, after purging expired entries.
4. Write unit tests in `/app/test_cache.py` covering expiry, eviction, and concurrent access, and verify they pass with `python3 -m unittest /app/test_cache.py`.
5. Write a concise design note in `/app/NOTES.md` explaining your locking and eviction choices.
