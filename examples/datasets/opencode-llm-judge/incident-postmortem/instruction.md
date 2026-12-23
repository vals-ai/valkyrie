# Diagnose the retry storm and write a postmortem

Inspect `/app/data/gateway.log` and `/app/src/retry.py` to find why upstream requests spiked during a brief 503 window.

## Requirements

1. Fix `/app/src/retry.py` so it only retries retryable statuses (`429`, `500`, `502`, `503`, `504`), caps exponential backoff at `max_delay` (default `30.0` seconds), and adds bounded jitter.
2. Write a concise postmortem in `/app/postmortem.md` covering the timeline from `/app/data/gateway.log`, the root cause in `retry.py`, the code fix, and two concrete follow-up actions.
