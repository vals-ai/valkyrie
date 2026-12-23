from collections.abc import Callable


class TokenBucket:
    def __init__(self, capacity: float, rate: float, clock: Callable[[], float]) -> None:
        self.capacity = capacity
        self.rate = rate
        self._clock = clock
        self._tokens = capacity
        self._last_refill = clock()

    def allow(self, cost: float = 1.0) -> bool:
        now = self._clock()
        self._tokens += (now - self._last_refill) * self.rate
        self._last_refill = now
        if self._tokens >= cost:
            self._tokens -= cost
            return True
        self._tokens -= cost
        return False
