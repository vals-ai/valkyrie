# Summarize error logs by service

Read `/workspace/data/events.jsonl` and write `/workspace/summary.json` containing error counts and average error latency per service.

## Output format

Write a JSON object mapping each service with at least one `ERROR` event to `{"errors": <int>, "avg_latency_ms": <float>}`, rounded to 1 decimal place.
