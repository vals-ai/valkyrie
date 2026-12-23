# Custom harness rollout loop example

Reference Valkyrie agent implementing a minimal, stdlib-only multi-turn tool-use rollout loop.

## Push and run

```bash
valk agent push ./examples/agents/custom-harness

valk run start --agent custom-harness --dataset ./examples/datasets/custom-harness-eval \
  --model openai/gpt-4o -k max_turns 15 -k temperature 0.0 --follow
```

## Custom model endpoints

- Pass `-k base_url https://your-endpoint.example.com/v1` and `-s CUSTOM_API_KEY YOUR_SECRET` to evaluate any OpenAI-compatible server.
- Without `base_url`, the harness uses `MODEL_GATEWAY_URL` and `MODEL_GATEWAY_API_KEY` when present, or falls back to `OPENAI_API_KEY`.
- Each task saves `/logs/custom-harness/trajectory.json` and `/logs/custom-harness/summary.json` as run artifacts.
