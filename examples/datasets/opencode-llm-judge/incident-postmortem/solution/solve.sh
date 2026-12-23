#!/bin/bash
set -euo pipefail

cat > /app/src/retry.py << 'EOF'
import random
import time
from collections.abc import Callable

RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})


def call_with_retry(
    func: Callable[[], int],
    max_attempts: int = 8,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
) -> int:
    status = 503
    for attempt in range(max_attempts):
        status = func()
        if status not in RETRYABLE_STATUSES:
            return status
        if attempt < max_attempts - 1:
            capped = min(max_delay, base_delay * (2**attempt))
            time.sleep(random.uniform(0.0, capped))
    return status
EOF

cat > /app/postmortem.md << 'EOF'
# Billing Gateway Retry Storm Postmortem

## Timeline

- `14:00:00Z`: Normal traffic (`status=200`, `42ms` latency).
- `14:01:00Z`: Upstream billing returned `503`; requests `r1` and `r2` slept in lockstep for `1.0s`, then `2.0s` at `14:01:01Z`.
- `14:01:03Z`: Client error `400` on `r3` was retried unnecessarily at `14:01:03Z` and `14:01:04Z`.
- `14:01:06Z`: `r1` reached attempt 8 with an uncapped `128.0s` backoff sleep.
- `14:02:10Z`: Upstream billing recovered (`status=200`).

## Root Cause

`src/retry.py` retried every non-200 status (including `400`), had no jitter (causing synchronized retry waves), and did not cap exponential backoff.

## Fix

Updated `call_with_retry` to retry only `{429, 500, 502, 503, 504}`, cap delay at `max_delay=30.0`, and apply full jitter via `random.uniform(0.0, capped)`.

## Action Items

1. Add unit tests covering non-retryable `4xx` responses, `max_delay` capping, and jitter bounds.
2. Add an alert on retry-to-request ratio exceeding 2x over a 1-minute window.
EOF
