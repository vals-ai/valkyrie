# Custom harness example dataset

Two multi-step debugging tasks built to exercise a custom agentic rollout loop (`read_file`, `write_file`, `run_shell`, and `finish`).

## Push and run

```bash
valk dataset push examples/custom-harness-eval ./examples/datasets/custom-harness-eval --tag v1

valk run start --agent custom-harness --dataset examples/custom-harness-eval@v1 \
  --model openai/gpt-4o -k max_turns 15 --follow
```

## Tasks

- `fix-rate-limiter`: fix token-bucket refill math and capacity clamping in `/app/limiter.py`.
- `fix-csv-aggregator`: fix CSV numeric parsing, missing-value handling, and grouping order in `/app/aggregator.py`.
