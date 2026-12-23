import time


class TTLCache:
    def __init__(self, ttl_seconds: float = 60.0) -> None:
        self.ttl_seconds = ttl_seconds
        self._store: dict[str, tuple[object, float]] = {}

    def set(self, key: str, value: object) -> None:
        self._store[key] = (value, time.time() + self.ttl_seconds)

    def get(self, key: str, default: object = None) -> object:
        entry = self._store.get(key)
        if entry is None:
            return default
        value, expires_at = entry
        if time.time() > expires_at:
            del self._store[key]
            return default
        return value

    def delete(self, key: str) -> None:
        if key in self._store:
            del self._store[key]

    def __len__(self) -> int:
        return len(self._store)
