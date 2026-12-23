# OpenCode + LLM judge example dataset

Two agentic engineering tasks graded by an LLM-as-judge verifier against structured rubrics.

## Push and run

```bash
valk dataset push examples/opencode-llm-judge ./examples/datasets/opencode-llm-judge --tag v1

valk run start --agent opencode --dataset examples/opencode-llm-judge@v1 \
  --model anthropic/claude-sonnet-4-6 --follow
```

## How grading works

- Each task declares `[verifier] models = ["openai/gpt-4o-mini"]` and `passthrough = true` in `task.toml` so Valkyrie mints a scoped passthrough grading token when the project uses the Model Gateway.
- `tests/judge.py` reads the files produced by the agent in `/app`, evaluates every criterion in `tests/rubric.json`, and writes `/logs/verifier/reward.txt`, `/logs/verifier/reward.json`, and `/logs/verifier/judge_details.json`.
- For local Docker runs without a Model Gateway token, set `OPENAI_API_KEY` in the verifier environment.
