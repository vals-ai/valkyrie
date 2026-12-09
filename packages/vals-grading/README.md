# vals-grading

vals-grading grades saved benchmark responses with judge-model checks, using your own prompts and the Model Gateway. It returns per-check results and a weighted score without contacting the Vals platform, and doesn't depend on [create-benchmark-service](../create-benchmark-service/README.md).

```mermaid
flowchart LR
    Inputs[Saved grading inputs] --> Grader[vals-grading]
    Service[Benchmark service] --> Grader
    Grader --> Client[model-library]
    Client --> Gateway[Model Gateway]
    Grader --> Scores[Local scores]

    classDef input fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef pkg fill:#f3e8ff,stroke:#9333ea,color:#581c87
    classDef remote fill:#fef3c7,stroke:#d97706,color:#78350f
    class Inputs,Service input
    class Grader,Scores pkg
    class Client,Gateway remote
```

## Install

From the repository root, enter the grading package and install the Gateway integration:

```bash
cd packages/vals-grading
uv sync --extra gateway
```

Set `MODEL_GATEWAY_URL`, `MODEL_GATEWAY_API_KEY`, and `IDENTITY` before starting Python:

- `IDENTITY` is a JSON object that names the service in Gateway usage records, such as `{"service":"my-benchmark"}`.
- The judge sends it with `agent_name` set to `"grader"`, so usage records keep judge spend apart from the agent's.
- The run, task, and attempt come from the grading token the host binds ([create-benchmark-service binds one per evaluation](../create-benchmark-service/docs/GRADING.md#grading-credentials)). Outside one, usage is attributed to no run.

Then run the example against the Gateway:

```bash
uv run --extra gateway python examples/grade_saved_response.py
```

- This sends a real model request, so it costs provider money.
- The example reads a synthetic grading case and a saved response from local JSON files. Swap those for your benchmark's inputs.
- Keep judge prompts and reference context in service-private storage.

## Use it in a service

```python
from pathlib import Path

from vals_grading import CheckJudge, GradingCase
from vals_grading.gateway import GatewayJudgeModel

case = GradingCase.model_validate_json(Path("case.json").read_text())
judge = CheckJudge(GatewayJudgeModel("anthropic/claude-opus-4-7"))
result = await judge.grade_test(case, "candidate response", {})
score = result.pass_percentage_with_weight
```

- A grading case holds a test ID, input text, JSON context, and checks. Each check has an operator name, prompt, criterion, and severity weight.
- Every field except a check's optional `labels` is required, and unknown fields fail validation. `examples/case.json` shows the full format.
- Pin the package version together with your grading inputs and model choice.

### Average several judges

`PanelJudge` is opt-in, and `CheckJudge` is unchanged. It grades each test with every judge independently and averages their percentages.

```python
from vals_grading import PanelJudge

panel = PanelJudge(
    {
        "claude": GatewayJudgeModel("anthropic/claude-opus-4-7"),
        "gpt": GatewayJudgeModel("openai/gpt-5.5"),
    }
)
result = await panel.grade_test(case, "candidate response", {})
score = result.pass_percentage_with_weight
```

- Each percentage is the mean of the judges' percentages. A check the judges score differently counts as partial credit, not a dropped check.
- `result.judges` holds every judge's full result by name. `result.disagreements` counts the checks whose scores differ across judges.
- `result.complete` is false when any judge's check failed with `eval_error=true`. Such a check scores `0` for that judge and still counts in the mean.
- Every judge checks the input before any grading request. An input that any judge can't grade raises before the panel spends anything.
- [Checks with labels](#checks-with-labels) raise `UnsupportedCheckError` before any request. How to combine one judge's `NOT_APPLICABLE` with another's verdict isn't defined yet.
- Cancellation stops every judge and reaches the caller, as with one judge.
- Each judge sends up to ten checks at once, so a panel of three can send thirty. Judges on the same model share its Gateway rate limit.
- Judges from different providers reduce a judge's bias toward its own provider's models.

### Checks with labels

A check with no `labels` is binary, as on the platform. Give it `labels` when the judge must be able to say a criterion doesn't apply.

```python
Check(operator="must_ask", prompt=prompt, criteria=criterion, severity=1, labels=("PASS", "FAIL", "NOT_APPLICABLE"))
```

- The judge replies with JSON holding an `explanation` and one `label`. Its result carries that `label`, and `auto_eval` is `1` only for `PASS`.
- `PASS` and `FAIL` count toward the percentages. Any other label leaves the check out of them, numerator and weight alike.
- When every check is left out, the percentages follow the rule for an empty check list.
- An unreadable reply gets the same two fallback requests as a binary check, asking for a bare label. A judge that still names no single label fails the check with `eval_error=true`.
- Labels are uppercase words joined by underscores, and must include `PASS` and `FAIL`. A judge may write one in any case, with spaces or hyphens, such as "Not applicable".
- Saved JSON leaves out empty `labels` and a missing `label`, so cases and results without labels load in earlier versions too.
- SDK results have no labels, so `to_test_result` refuses a result with labelled checks.
- `PanelJudge` doesn't grade checks with labels yet, so grade them with one `CheckJudge`.

### Install from Git

Pin the package subdirectory at a commit you've reviewed:

```bash
uv add "vals-grading[gateway] @ git+https://github.com/vals-ai/Valkyrie.git@<commit>#subdirectory=packages/vals-grading"
```

- Replace `<commit>` with the full commit SHA. This installs only the grading distribution and the dependencies you selected.
- The version comes from this directory's `pyproject.toml` (starting at `0.1.0`), independent of CBS tags. The public sync tags each released version as `vals-grading-v<version>`.

### Dependencies

- The core package depends only on Pydantic. The `gateway` extra adds the public `model-library`.
- `vals_grading.protocols.JudgeModel` defines the two methods another model implementation needs. `GatewayJudgeModel` is the reference implementation, and needs the Gateway configuration.

## Convert existing Vals suites

Install the `vals` extra to convert an already loaded SDK suite:

```python
from vals_grading.adapters.vals import export_suite, to_test_result

cases = export_suite(suite, operators)
result = await judge.grade_test(cases[test.id], transcript, output_context)
sdk_result = to_test_result(result, test, transcript, output_context, metadata)
```

- `operators` maps operator names to exported `CustomOperatorPrompt` values.
- Export cases while preparing the dataset, and save each with `model_dump_json()`. Loading those saved cases in the service keeps platform access out of grading startup.
- The adapter makes no network calls. Loading suites from the platform and uploading results stay with the caller.
- For building and connecting the service itself, see Valkyrie's [benchmark guides](https://docs.valkyrie.vals.ai/benchmarks/convert-a-benchmark).

## Grading behavior

This implements the platform's binary custom checks, ported from platform revision `d63fdbd` and create-benchmark-service commit `27ffd6e6`. Where it differs, it's stricter, and [checks with labels](#checks-with-labels) are an addition the platform doesn't have.

### What matches the platform

- Prompt replacement order, two fallback requests, per-test concurrency of ten, and severity-weighted scoring.
- Nested context substitutions keep the platform's outer braces.
- Negative severity weights penalize failing checks.
- An empty rubric list is a binary check, as on the platform.

### Where it's stricter

- It rejects nonbinary JSON scores, and limits final requery scores to zero or one.
- Results carry their saved grading case, and SDK conversion rejects changes to the test inputs, context, checks, or weights.
- The adapter rejects built-in operators, global checks, golden outputs, rubrics, conditional checks, extractors, and examples.
- The engine rejects file placeholders, and full input contexts over 50,000 tokens, before grading.
- It strips `trajectory_atif` from the output context before rendering prompts.
- Call `require_gradeable(case)` at startup to catch unsupported prompts early. `grade_test` repeats that validation on its own copy of the input.

### Failures and confidence

- A model exception becomes a failed check with `eval_error=true`.
- A judge that gives no 0 or 1 even after both fallback requests, including an empty reply, also fails the check with `eval_error=true`. The platform scored that 0 without the flag.
- That check's feedback keeps the judge's first reply.
- `GradingResult.complete` is `False` when any check has `eval_error=true`, and `True` for a test with no checks. A service that must not score grading errors leaves an incomplete test ungraded instead of reporting its percentages.
- Cancellation propagates to the caller instead of producing a score.
- Confidence evaluation is off. Successful checks get confidence `0.5`, and errored checks `0`.
- So the low-confidence percentage is `1` when any check errored and `0` otherwise. It isn't the fraction of checks that failed.

## Development

Run these from `packages/vals-grading`:

```bash
make install
make test
make lint
make typecheck
make build
```

- The package has its own lockfile and CI workflow (`vals-grading.yaml`). Publishing it to PyPI needs separate release setup and approval.
