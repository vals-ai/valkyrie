# Valkyrie examples

Self-contained reference agents and datasets showing the main patterns for building and running evaluations on Valkyrie.

## Reference agents

| Path | Pattern | What it shows |
| --- | --- | --- |
| `agents/opencode/` | OpenCode CLI agent | Packaging OpenCode with Gateway routing, BYOK fallback, and session artifact export |
| `agents/custom-harness/` | Custom rollout loop | Minimal stdlib multi-turn tool-use loop with trajectory logging and custom OpenAI-compatible `--base-url` support |

## Reference datasets

| Path | Pattern | What it shows |
| --- | --- | --- |
| `hello/` | Minimal task | Single hello-world task for local Docker smoke tests |
| `datasets/opencode-llm-judge/` | Agentic eval + LLM judge | Two coding and ops tasks graded against structured JSON rubrics using `[verifier] models` |
| `datasets/custom-harness-eval/` | Custom harness eval | Two multi-step debugging tasks designed to exercise a custom tool-use rollout loop |
| `datasets/harbor-project/` | Harbor project | Full Harbor-format project (`harbor.yaml`, `metric.py`, `score_types.json`, Dockerfiles) runnable in Harbor and Valkyrie |

## Quickstart

```bash
valk agent push ./examples/agents/opencode
valk agent push ./examples/agents/custom-harness

valk dataset push examples/opencode-llm-judge ./examples/datasets/opencode-llm-judge --tag v1
valk dataset push examples/custom-harness-eval ./examples/datasets/custom-harness-eval --tag v1
valk dataset push examples/harbor-project ./examples/datasets/harbor-project --tag v1
```
