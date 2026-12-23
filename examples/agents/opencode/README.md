# OpenCode agent example

Reference Valkyrie agent contract that runs [OpenCode](https://github.com/anomalyco/opencode) inside a task sandbox.

## Push and run

```bash
valk agent push ./examples/agents/opencode

valk run start --agent opencode --dataset ./examples/datasets/opencode-llm-judge \
  --model anthropic/claude-sonnet-4-6 -s ANTHROPIC_API_KEY ANTHROPIC_API_KEY --follow
```

## Configuration

- Pass `--model` as `provider/model`, such as `anthropic/claude-sonnet-4-6` or `openai/gpt-4o`.
- Pass `-k variant high` to set reasoning effort when supported by the provider.
- When `MODEL_GATEWAY_URL` and `MODEL_GATEWAY_API_KEY` are set, requests route through the Valkyrie Model Gateway automatically.
- Otherwise, pass your provider key with `-s`, such as `-s ANTHROPIC_API_KEY ANTHROPIC_API_KEY`.
