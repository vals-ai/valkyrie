# Fix the CSV revenue aggregator

`/app/aggregator.py` reads a CSV of sales rows and sums revenue per region, but it drops rows and mishandles missing values.

## Requirements

1. Read `region` and `amount` columns from the CSV file path passed to `aggregate_revenue(path)`.
2. Strip surrounding whitespace from `region` and `amount`, skip rows with empty or non-numeric `amount`, and skip rows with empty `region`.
3. Return a `dict[str, float]` with regions sorted alphabetically and totals rounded to 2 decimal places.
4. Verify with `python3 -m unittest /app/test_basic.py`.
