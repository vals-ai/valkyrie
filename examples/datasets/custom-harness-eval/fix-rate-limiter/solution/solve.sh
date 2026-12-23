#!/bin/bash
set -euo pipefail

cat > /app/limiter.py << 'EOF'
from collections.abc import Callable


class TokenBucket:
    def __init__(self, capacity: float, rate: float, clock: Callable[[], float]) -> None:
        self.capacity = capacity
        self.rate = rate
        self._clock = clock
        self._tokens = capacity
        self._last_refill = clock()

    def allow(self, cost: float = 1.0) -> bool:
        if cost < 0:
            raise ValueError("cost must be non-negative")
        now = self._clock()
        elapsed = max(0.0, now - self._last_refill)
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
        self._last_refill = now
        if self._tokens >= cost:
            self._tokens -= cost
            return True
        return False
EOF
