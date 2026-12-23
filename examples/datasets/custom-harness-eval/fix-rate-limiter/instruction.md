# Fix the token-bucket rate limiter

`/app/limiter.py` implements `TokenBucket`, but its refill and clamping logic has bugs.

## Requirements

1. Refill tokens proportionally to elapsed time (`(now - last_refill) * rate`) using the injected clock.
2. Clamp tokens to `capacity` so idle periods never accumulate more than `capacity`.
3. Reject negative `cost` with `ValueError` and leave the token balance unchanged when a request is denied.
4. Ensure `python3 -m unittest /app/test_basic.py` passes.
