# Filter valid evaluation records

Read `/workspace/input/records.json` and write `/workspace/valid_ids.json` containing a sorted JSON array of IDs for every valid record.

## Validity rules

- `id` is a non-empty string.
- `score` is a number (`int` or `float`, not `bool`) between `0.0` and `1.0` inclusive.
- `passed` is a JSON boolean (`true` or `false`).
