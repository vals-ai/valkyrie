import io
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any
from unittest import mock
from uuid import UUID

import metric_process
import pytest
from botocore.exceptions import ClientError

from tracker.clients import metric_runner
from tracker.services.datasets import scoring
from tracker.services.datasets.ref import LocalDataset
from tracker.services.datasets.rewards import RewardMap
from tracker.clients.metric_runner import LambdaMetricInvoker, LocalMetricInvoker, MetricResult, MetricRunnerError
from tracker.services.datasets.scoring import MeanScorer, Score, ScriptScorer

ORG = UUID("00000000-0000-0000-0000-000000000001")
RESULTS = {
    "a": {"rewards": {"reward": 1.0}},
    "b": {"rewards": {"reward": 0.0}},
    "c": None,
}


class FakeInvoker:
    def __init__(self, metrics: dict[str, float] | None = None, error: str | None = None) -> None:
        self.metrics = {"reward": 0.25} if metrics is None else metrics
        self.error = error
        self.calls: list[tuple[str, str, list[RewardMap | None]]] = []

    async def invoke(
        self,
        tenant_id: str,
        script: str,
        rewards: Sequence[RewardMap | None],
        *,
        task_results: Mapping[str, object] | None = None,
    ) -> MetricResult:
        self.calls.append((tenant_id, script, list(rewards)))
        if self.error is not None:
            raise MetricRunnerError(self.error)
        return MetricResult(metrics=dict(self.metrics), duration=0.5)


def script_loader(script: str = "print('metric')") -> Callable[[], Awaitable[str]]:
    async def load() -> str:
        return script

    return load


def scorer(invoker: FakeInvoker | None, org: UUID = ORG) -> ScriptScorer:
    return ScriptScorer(script_loader(), "sha256:script", org, invoker)


@pytest.mark.description("What a run's score is when the dataset has a metric script.")
class TestScriptScorer:
    @pytest.mark.description("The scripts reward metric times one hundred is the score and every metric is kept.")
    async def test_the_scripts_reward_metric_times_one_hundred_is_the_score_and_every_metric_is_kept(self) -> None:
        invoker = FakeInvoker({"reward": 0.25, "accuracy": 0.5})

        score = await scorer(invoker).score(RESULTS)

        assert score.final_score == 25.0
        assert score.properties["metrics"] == [{"reward": 0.25, "accuracy": 0.5}]
        assert score.properties["score_key"] == "reward" and score.properties["mean_reward"] == 0.25
        assert (score.properties["total"], score.properties["n_trials"], score.properties["n_errors"]) == (3, 2, 1)
        assert score.properties["scorer"] == {"digest": "sha256:script", "duration": 0.5}

    @pytest.mark.description(
        "The script gets the rewards in task order with none for a missing one and the org as tenant."
    )
    async def test_the_script_gets_the_rewards_in_task_order_with_none_for_a_missing_one_and_the_org_as_tenant(
        self,
    ) -> None:
        invoker = FakeInvoker()

        await scorer(invoker).score({"b": RESULTS["b"], "c": None, "a": RESULTS["a"]})

        assert invoker.calls == [(str(ORG), "print('metric')", [{"reward": 1.0}, {"reward": 0.0}, None])]

    @pytest.mark.description("Metrics with no single headline finish with every metric and no score.")
    async def test_metrics_with_no_single_headline_finish_with_every_metric_and_no_score(self) -> None:
        score = await scorer(FakeInvoker({"precision": 0.5, "recall": 0.75})).score(RESULTS)

        assert score.final_score is None
        assert score.properties["metrics"] == [{"precision": 0.5, "recall": 0.75}]
        assert score.properties["score_key"] is None

    @pytest.mark.description("A failing script leaves no score and never falls back to the mean.")
    async def test_a_failing_script_leaves_no_score_and_never_falls_back_to_the_mean(self) -> None:
        score = await scorer(FakeInvoker(error="The script exited with status 1: boom")).score(RESULTS)
        mean = await MeanScorer().score(RESULTS)

        assert score.final_score is None and mean.final_score is not None
        assert score.properties["scorer"] == {
            "digest": "sha256:script",
            "error": "The script exited with status 1: boom",
        }
        assert score.properties["metrics"] == []
        assert score.properties["reward_stats"] == {"reward": {1.0: ["a"], 0.0: ["b"]}}

    @pytest.mark.description("A tracker with no metric runner reports it instead of scoring by the mean.")
    async def test_a_tracker_with_no_metric_runner_reports_it_instead_of_scoring_by_the_mean(self) -> None:
        score = await scorer(None).score(RESULTS)

        assert score.final_score is None
        assert "No metric runner" in score.properties["scorer"]["error"]

    @pytest.mark.description("A script that cannot be read from storage leaves no score instead of failing the run.")
    async def test_a_script_that_cannot_be_read_from_storage_leaves_no_score_instead_of_failing_the_run(self) -> None:
        async def unreadable() -> str:
            raise MetricRunnerError("The metric script could not be read: gone")

        score = await ScriptScorer(unreadable, "sha256:script", ORG, FakeInvoker()).score(RESULTS)

        assert score.final_score is None
        assert score.properties["scorer"]["error"] == "The metric script could not be read: gone"

    @pytest.mark.description("A runner reply with no finite metrics is an error.")
    async def test_a_runner_reply_with_no_finite_metrics_is_an_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        client = mock.Mock()
        client.invoke.return_value = {"Payload": io.BytesIO(b'{"metrics": {"reward": NaN}, "duration": 1}')}
        monkeypatch.setattr(metric_runner.boto3, "client", mock.Mock(return_value=client))

        score = await ScriptScorer(script_loader(), "sha256:script", ORG, LambdaMetricInvoker("metric")).score(RESULTS)

        assert score.final_score is None
        assert "no finite metrics" in score.properties["scorer"]["error"]


@pytest.mark.description("The request sent to the runner and the replies read from it.")
class TestLambdaMetricInvoker:
    def invoker(self, response: dict[str, Any]) -> tuple[LambdaMetricInvoker, mock.Mock]:
        client = mock.Mock()
        client.invoke.return_value = response
        with mock.patch.object(metric_runner.boto3, "client", return_value=client):
            return LambdaMetricInvoker("valkyrie-metric-runner-dev"), client

    @staticmethod
    def reply(body: dict[str, Any], **extra: Any) -> dict[str, Any]:
        return {"Payload": io.BytesIO(json.dumps(body).encode()), **extra}

    @pytest.mark.description("It invokes the function with the org as tenant and reads the metrics.")
    async def test_it_invokes_the_function_with_the_org_as_tenant_and_reads_the_metrics(self) -> None:
        invoker, client = self.invoker(self.reply({"metrics": {"reward": 0.5}, "duration": 1.5}))

        result = await invoker.invoke("org-1", "x = 1", [{"reward": 1.0}, None])

        assert result == MetricResult(metrics={"reward": 0.5}, duration=1.5)
        call = client.invoke.call_args.kwargs
        assert (call["FunctionName"], call["TenantId"]) == ("valkyrie-metric-runner-dev", "org-1")
        assert json.loads(call["Payload"]) == {"contract": 1, "script": "x = 1", "rewards": [{"reward": 1.0}, None]}

    @pytest.mark.description("Throttled invokes are retried before succeeding, and persistent throttling fails.")
    async def test_a_failed_invoke_is_a_runner_error_and_not_a_crash(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(metric_runner, "THROTTLE_BASE_DELAY_SECONDS", 0.0)
        throttle = ClientError({"Error": {"Code": "TooManyRequestsException", "Message": "Rate exceeded"}}, "Invoke")
        invoker, client = self.invoker({})
        client.invoke.side_effect = [throttle, self.reply({"metrics": {"reward": 0.5}, "duration": 1.0})]

        result = await invoker.invoke("org-1", "x = 1", [])
        assert result == MetricResult(metrics={"reward": 0.5}, duration=1.0)
        assert client.invoke.call_count == 2

        client.invoke.reset_mock()
        client.invoke.side_effect = throttle
        with pytest.raises(MetricRunnerError, match="could not be invoked.*Rate exceeded"):
            await invoker.invoke("org-1", "x = 1", [])
        assert client.invoke.call_count == metric_runner.THROTTLE_MAX_ATTEMPTS

    @pytest.mark.description("A reply that is not json is a runner error.")
    async def test_a_reply_that_is_not_json_is_a_runner_error(self) -> None:
        invoker, _client = self.invoker({"Payload": io.BytesIO(b"<html>")})

        with pytest.raises(MetricRunnerError, match="could not be invoked"):
            await invoker.invoke("org-1", "x = 1", [])

    @pytest.mark.description("An error from the handler or from lambda is a runner error.")
    @pytest.mark.parametrize(
        ("response", "message"),
        [
            pytest.param({"error": "The script ran longer than 300 seconds"}, "longer than 300", id="handler-error"),
            pytest.param({"errorMessage": "Task timed out after 900.00 seconds"}, "timed out", id="function-error"),
        ],
    )
    async def test_an_error_from_the_handler_or_from_lambda_is_a_runner_error(
        self, response: dict[str, Any], message: str
    ) -> None:
        invoker, _client = self.invoker(self.reply(response, FunctionError="Unhandled"))

        with pytest.raises(MetricRunnerError, match=message):
            await invoker.invoke("org-1", "x = 1", [])


HALVING_SCRIPT = (
    "import argparse, json\n"
    "parser = argparse.ArgumentParser()\n"
    "parser.add_argument('-i')\n"
    "parser.add_argument('-o')\n"
    "args = parser.parse_args()\n"
    "rewards = [row['reward'] for row in map(json.loads, open(args.i)) if row]\n"
    "json.dump({'reward': sum(rewards) / len(rewards) / 2, 'count': len(rewards)}, open(args.o, 'w'))\n"
)


@pytest.mark.description("A script run with uv on this machine.")
class TestLocalMetricInvoker:
    @pytest.mark.description("It runs the script on the rewards and reads its metrics.")
    async def test_it_runs_the_script_on_the_rewards_and_reads_its_metrics(self) -> None:
        result = await LocalMetricInvoker().invoke("org-1", HALVING_SCRIPT, [{"reward": 1.0}, {"reward": 0.5}, None])

        assert result.metrics == {"reward": 0.375, "count": 2.0}
        assert result.duration > 0

    @pytest.mark.description("A script that fails or writes bad output is a runner error.")
    @pytest.mark.parametrize(
        ("script", "message"),
        [
            pytest.param("import sys\nsys.exit('boom')\n", "exited with status 1: boom", id="exit-status"),
            pytest.param("x = 1\n", "wrote no output file", id="no-output"),
            pytest.param(
                "import json\njson.dump([1], open('output.json', 'w'))\n", "non-empty JSON object", id="not-an-object"
            ),
            pytest.param(
                "import json\njson.dump({'reward': 'high'}, open('output.json', 'w'))\n",
                "not a finite number",
                id="not-a-number",
            ),
        ],
    )
    async def test_a_script_that_fails_or_writes_bad_output_is_a_runner_error(self, script: str, message: str) -> None:
        with pytest.raises(MetricRunnerError, match=message):
            await LocalMetricInvoker().invoke("org-1", script, [{"reward": 1.0}])

    @pytest.mark.description("A script that runs too long is stopped.")
    async def test_a_script_that_runs_too_long_is_stopped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(metric_process, "SCRIPT_TIMEOUT_SECONDS", 1)

        with pytest.raises(MetricRunnerError, match="longer than 1 seconds"):
            await LocalMetricInvoker().invoke("org-1", "import time\ntime.sleep(60)\n", [])

    @pytest.mark.description("A missing uv is a runner error.")
    async def test_a_missing_uv_is_a_runner_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("PATH", "")

        with pytest.raises(MetricRunnerError, match="uv could not be started"):
            await LocalMetricInvoker().invoke("org-1", HALVING_SCRIPT, [])


async def score_folder(folder: Path, results: Mapping[str, object]) -> Score:
    return await (await scoring.scorer_for(LocalDataset(path=str(folder)), ORG, None, mock.Mock())).score(results)


@pytest.mark.description("The scorer for a run on a dataset folder.")
class TestFolderScorer:
    @pytest.mark.description("A folder without a script is scored by the mean.")
    async def test_a_folder_without_a_script_is_scored_by_the_mean(self, tmp_path: Path) -> None:
        folder_scorer = await scoring.scorer_for(LocalDataset(path=str(tmp_path)), ORG, None, mock.Mock())

        assert isinstance(folder_scorer, MeanScorer)

    @pytest.mark.description("A folder with a script is scored by it and a changed script is a new digest.")
    async def test_a_folder_with_a_script_is_scored_by_it_and_a_changed_script_is_a_new_digest(
        self, tmp_path: Path
    ) -> None:
        (tmp_path / "metric.py").write_text(HALVING_SCRIPT)
        results = {"a": {"rewards": {"reward": 1.0}}, "b": {"rewards": {"reward": 0.0}}}

        first = await score_folder(tmp_path, results)
        (tmp_path / "metric.py").write_text(HALVING_SCRIPT.replace("/ 2", "/ 4"))
        changed = await score_folder(tmp_path, results)

        assert first.final_score == 25.0
        assert changed.final_score == 12.5
        assert changed.properties["scorer"]["digest"] != first.properties["scorer"]["digest"]

    @pytest.mark.description("An unreadable script leaves no score instead of the mean.")
    async def test_an_unreadable_script_leaves_no_score_instead_of_the_mean(self, tmp_path: Path) -> None:
        (tmp_path / "metric.py").write_bytes(b"\xff\xfe")

        score = await score_folder(tmp_path, {"a": {"rewards": {"reward": 1.0}}})

        assert score.final_score is None
        assert "could not be read" in score.properties["scorer"]["error"]


_TASK_INPUT_HEADER = '# /// script\n# [tool.valkyrie]\n# metric-input = "task-results-v1"\n# ///\n'
_TASK_INPUT_SCRIPT = _TASK_INPUT_HEADER + (
    "import argparse, json\n"
    "parser = argparse.ArgumentParser()\n"
    "parser.add_argument('-i')\n"
    "parser.add_argument('-o')\n"
    "args = parser.parse_args()\n"
    "rows = [json.loads(line) for line in open(args.i)]\n"
    "categories = {'a': 'first', 'b': 'first', 'c': 'second', 'd': 'second'}\n"
    "groups = {}\n"
    "for row in rows:\n"
    "    reward = (row['result'] or {}).get('rewards', {}).get('reward', 0)\n"
    "    groups.setdefault(categories[row['task_id']], []).append(reward)\n"
    "score = sum(sum(values) / len(values) for values in groups.values()) / len(groups)\n"
    "probabilities = [item['probability'] for row in rows for item in (row['result'] or {}).get('items', [])]\n"
    "json.dump({'reward': score, 'probabilities': sum(probabilities), "
    "'missing': sum(row['result'] is None for row in rows)}, open(args.o, 'w'))\n"
)


@pytest.mark.description("Task IDs select the correct category score while nested results and missing tasks survive.")
@pytest.mark.parametrize(("task_ids", "expected_score"), [(("a", "b", "c"), 25.0), (("a", "c", "d"), 50.0)])
async def test_task_result_metric(tmp_path: Path, task_ids: tuple[str, str, str], expected_score: float) -> None:
    (tmp_path / "metric.py").write_text(_TASK_INPUT_SCRIPT)
    first, second, third = task_ids
    results = {
        third: None,
        second: {"rewards": {"reward": 0.0}},
        first: {"rewards": {"reward": 1.0}, "items": [{"probability": 0.8}]},
    }

    score = await score_folder(tmp_path, results)

    assert score.final_score == expected_score
    assert score.properties["metrics"] == [{"reward": expected_score / 100, "probabilities": 0.8, "missing": 1.0}]
    assert score.properties["n_errors"] == 1


@pytest.mark.description("Invalid task input fails before invoking Lambda and leaves the run without a score.")
@pytest.mark.parametrize(
    "result",
    [
        {"items": [{"probability": float("nan")}]},
        {"items": "x" * metric_process.MAX_TASK_RESULT_BYTES},
        [],
    ],
)
async def test_invalid_task_result(result: object, monkeypatch: pytest.MonkeyPatch) -> None:
    client = mock.Mock()
    monkeypatch.setattr(metric_runner.boto3, "client", mock.Mock(return_value=client))
    invoker = LambdaMetricInvoker("metric-runner")

    score = await ScriptScorer(script_loader(_TASK_INPUT_SCRIPT), "sha256:script", ORG, invoker).score({"a": result})

    assert score.final_score is None
    assert score.properties["scorer"]["error"]
    client.invoke.assert_not_called()


@pytest.mark.description(
    "Lambda receives the declared task contract with task identity and the saved structured result."
)
async def test_task_result_lambda_request(monkeypatch: pytest.MonkeyPatch) -> None:
    client = mock.Mock()
    client.invoke.return_value = {"Payload": io.BytesIO(b'{"metrics": {"reward": 0.5}, "duration": 1.0}')}
    monkeypatch.setattr(metric_runner.boto3, "client", mock.Mock(return_value=client))
    invoker = LambdaMetricInvoker("metric-runner")
    results = {"b": None, "a": {"rewards": {"reward": 1.0}, "items": [{"probability": 0.8}]}}

    result = await invoker.invoke("org-1", _TASK_INPUT_SCRIPT, [{"reward": 1.0}, None], task_results=results)

    assert result.metrics == {"reward": 0.5}

    event = json.loads(client.invoke.call_args.kwargs["Payload"])
    _, lines = metric_process.input_lines(event)
    assert event["contract"] == 2
    assert [json.loads(line) for line in lines.splitlines()] == [
        {"task_id": "a", "result": results["a"]},
        {"task_id": "b", "result": None},
    ]


@pytest.mark.description(
    "The metric runner rejects duplicate tasks, excessive task counts, and mismatched input contracts."
)
def test_task_result_contract_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    row = {"task_id": "a", "result": None}
    event = {"script": _TASK_INPUT_SCRIPT, "contract": 2, "tasks": [row, row]}
    with pytest.raises(metric_process.MetricError, match="Duplicate task ID"):
        metric_process.input_lines(event)

    monkeypatch.setattr(metric_process, "MAX_TASK_RESULTS", 1)
    with pytest.raises(metric_process.MetricError, match="more than 1 task results"):
        metric_process.input_lines(event)

    with pytest.raises(metric_process.MetricError, match="does not match"):
        metric_process.input_lines({"script": _TASK_INPUT_SCRIPT, "contract": 1, "rewards": []})

    with pytest.raises(metric_process.MetricError, match="does not match"):
        metric_process.input_lines({"script": HALVING_SCRIPT, "contract": 2, "tasks": []})


@pytest.mark.description("Task input and invocation size limits fail before the metric process starts.")
async def test_task_input_byte_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metric_process, "MAX_REWARDS_BYTES", 100)
    event = {
        "script": _TASK_INPUT_SCRIPT,
        "contract": 2,
        "tasks": [{"task_id": "a", "result": {"items": "x" * 100}}],
    }
    with pytest.raises(metric_process.MetricError, match="metric input is larger"):
        metric_process.input_lines(event)

    with pytest.raises(MetricRunnerError, match="metric request is larger"):
        await LocalMetricInvoker().invoke("org-1", _TASK_INPUT_SCRIPT, [], task_results={})


_FINAL_SCORE_HEADER = '# /// script\n# [tool.valkyrie]\n# metric-output = "final-score-v1"\n# ///\n'


class TestFinalScoreOutput:
    @pytest.mark.description("A declared final score retains its units and nested export metadata through Lambda.")
    @pytest.mark.parametrize("headline", [82.5, -2.5, None])
    async def test_lambda_preserves_score(self, headline: float | None, monkeypatch: pytest.MonkeyPatch) -> None:
        metadata = {"tasks": [{"id": "claim-a", "value": None}], "metrics": {"cost": None}, "scorer": "benchmark"}
        body = {"final_score": {"score": headline, "metadata": metadata}, "duration": 1.5}
        client = mock.Mock()
        client.invoke.return_value = {"Payload": io.BytesIO(json.dumps(body).encode())}
        monkeypatch.setattr(metric_runner.boto3, "client", mock.Mock(return_value=client))
        invoker = LambdaMetricInvoker("metric-runner")

        result = await ScriptScorer(script_loader(_FINAL_SCORE_HEADER), "sha256:script", ORG, invoker).score(RESULTS)

        assert result.final_score == headline
        assert result.properties == metadata

        event = json.loads(client.invoke.call_args.kwargs["Payload"])
        assert event["contract"] == 3
        _, lines = metric_process.input_lines(event)
        assert [json.loads(line) for line in lines.splitlines()] == [{"reward": 1.0}, {"reward": 0.0}, None]

    @pytest.mark.description("A legacy runner response cannot silently replace a declared final score.")
    async def test_rejects_legacy_reply(self, monkeypatch: pytest.MonkeyPatch) -> None:
        client = mock.Mock()
        client.invoke.return_value = {"Payload": io.BytesIO(b'{"metrics": {"reward": 1}, "duration": 1}')}
        monkeypatch.setattr(metric_runner.boto3, "client", mock.Mock(return_value=client))
        invoker = LambdaMetricInvoker("metric-runner")

        result = await ScriptScorer(script_loader(_FINAL_SCORE_HEADER), "sha256:script", ORG, invoker).score(RESULTS)

        assert result.final_score is None
        assert "declared final score format" in result.properties["scorer"]["error"]

    @pytest.mark.description("Malformed, ambiguous, nonfinite, and deeply nested final scores fail before storage.")
    @pytest.mark.parametrize(
        ("content", "message"),
        [
            (b'{"score":true,"metadata":{}}', "finite number or null"),
            (b'{"score":NaN,"metadata":{}}', "finite number or null"),
            (b'{"score":' + b"9" * 400 + b',"metadata":{}}', "finite number or null"),
            (b'{"score":1,"metadata":{"value":Infinity}}', "finite JSON"),
            (b'{"score":1,"metadata":[]}', "metadata must be an object"),
            (b'{"score":1,"metadata":{},"extra":1}', "exactly"),
            (b'{"score":1,"metadata":{"value":1,"value":2}}', "Duplicate"),
            (b'{"score":1,"metadata":{"value":"\xff"}}', "UTF-8 JSON"),
            (b'{"score":1,"metadata":{"value":"\\ud800"}}', "valid Unicode"),
            (b'{"score":1,"metadata":{"\\ud800":1}}', "valid Unicode"),
            (b'{"score":1,"metadata":{"value":' + b"[" * 40 + b"0" + b"]" * 40 + b"}}", "depth"),
        ],
    )
    def test_rejects_invalid_output(self, tmp_path: Path, content: bytes, message: str) -> None:
        path = tmp_path / "output.json"
        path.write_bytes(content)

        with pytest.raises(metric_process.MetricError, match=message):
            metric_process.read_final_score(path)

    @pytest.mark.description("Final scores respect both file size and the larger escaped Lambda response size.")
    @pytest.mark.parametrize("value", ["x" * 200, "é" * 35])
    def test_size_limits(self, value: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(metric_process, "MAX_FINAL_SCORE_BYTES", 150)
        path = tmp_path / "output.json"
        path.write_text(json.dumps({"score": 1, "metadata": {"value": value}}, ensure_ascii=False))

        with pytest.raises(metric_process.MetricError, match="larger than 150 bytes"):
            metric_process.read_final_score(path)

    @pytest.mark.description("The runner rejects final score declarations sent under an older contract.")
    @pytest.mark.parametrize("contract", [1, 2])
    def test_rejects_older_contract(self, contract: int) -> None:
        with pytest.raises(metric_process.MetricError, match="output format"):
            metric_process.input_lines({"contract": contract, "script": _FINAL_SCORE_HEADER, "rewards": []})


@pytest.mark.description(
    "Compact metric inputs preserve task identity and costs without changing stored verifier evidence."
)
async def test_compact_result_subprocess(tmp_path: Path) -> None:
    script = """# /// script
# [tool.valkyrie]
# metric-input = "task-results-v1"
# metric-output = "final-score-v1"
# ///
import argparse, json
from pathlib import Path
p = argparse.ArgumentParser()
p.add_argument("-i")
p.add_argument("-o")
a = p.parse_args()
rows = [json.loads(line) for line in Path(a.i).read_text().splitlines()]
Path(a.o).write_text(json.dumps({"score": 50.0, "metadata": {"tasks": rows}}))
"""
    context = {"usage_components": {"judge": {"cost": 0.7}, "helper": {"cost": 0.2}}}
    details = {"evidence": "x" * 300_000, "metric_context": context}
    results: dict[str, object] = {
        "missing": None,
        "graded": {"rewards": {"reward": 1.0}, "verifier_result": {"rewards": {"reward": 1.0}, "details": details}},
        "failed": {"error": "grader failed"},
    }
    (tmp_path / "metric.py").write_text(script)

    score = await score_folder(tmp_path, results)

    assert score.final_score == 50.0
    assert score.properties["tasks"] == [
        {"task_id": "failed", "result": {"error": "grader failed"}},
        {
            "task_id": "graded",
            "result": {"rewards": {"reward": 1.0}, "verifier_result": {"rewards": {"reward": 1.0}, "details": context}},
        },
        {"task_id": "missing", "result": None},
    ]
    assert details["evidence"] == "x" * 300_000
    assert details["metric_context"] == context


_STRUCTURED_SCRIPT = """# /// script
# [tool.valkyrie]
# metric-input = "task-results-v1"
# metric-output = "final-score-v1"
# ///
import argparse, json
p = argparse.ArgumentParser()
p.add_argument("-i")
p.add_argument("-o")
a = p.parse_args()
rows = [json.loads(line) for line in open(a.i)]
json.dump({"score": 75.0, "metadata": {"rows": len(rows)}}, open(a.o, "w"))
"""


@pytest.mark.description(
    "A local structured score parses the header once, validates the output once, and builds no reward statistics."
)
async def test_structured_score_work(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    parsed: list[str] = []
    validated: list[object] = []
    stats: list[object] = []
    loads, validate, reward_stats = (
        metric_process.tomllib.loads,
        metric_process.validate_final_score,
        scoring.reward_stats,
    )

    def count_loads(text: str) -> dict[str, Any]:
        parsed.append(text)
        return loads(text)

    def count_validate(value: object) -> metric_process.FinalScore:
        validated.append(value)
        return validate(value)

    def count_stats(rewards: Any) -> Any:
        stats.append(rewards)
        return reward_stats(rewards)

    monkeypatch.setattr(metric_process, "tomllib", mock.Mock(loads=count_loads, TOMLDecodeError=ValueError))
    monkeypatch.setattr(metric_process, "validate_final_score", count_validate)
    monkeypatch.setattr(scoring, "reward_stats", count_stats)
    (tmp_path / "metric.py").write_text(_STRUCTURED_SCRIPT + f"# {tmp_path}\n")

    score = await score_folder(tmp_path, RESULTS)

    assert score == Score(75.0, {"rows": 3})
    assert (len(parsed), len(validated), stats) == (1, 1, [])

    (tmp_path / "metric.py").write_text(HALVING_SCRIPT)
    legacy = await score_folder(tmp_path, RESULTS)

    assert legacy.final_score == 25.0 and len(stats) == 1


def _step_result(details: dict[str, object] | None) -> dict[str, object]:
    step: dict[str, object] = {"name": "one", "rewards": {"reward": 1.0}, "stopped": None, "problem": None}
    if details is not None:
        step["details"] = details
    return {
        "task_id": "multi",
        "rewards": {"reward": 1.0},
        "verifier_result": {"rewards": {"reward": 1.0}},
        "metadata": {"multi_step_reward_strategy": "mean", "steps": [step, {**step, "name": "two"}]},
    }


@pytest.mark.description(
    "Multi-step task input sends each step's metric context in place of its full record, like single-step input."
)
async def test_step_metric_context(monkeypatch: pytest.MonkeyPatch) -> None:
    client = mock.Mock()
    client.invoke.return_value = {"Payload": io.BytesIO(b'{"metrics": {"reward": 0.5}, "duration": 1.0}')}
    monkeypatch.setattr(metric_runner.boto3, "client", mock.Mock(return_value=client))
    context = {"usage_components": {"judge": {"cost": 0.7}}}
    details = {"evidence": "x" * 300_000, "metric_context": context}
    stored = _step_result(details)

    await LambdaMetricInvoker("metric").invoke("org-1", _TASK_INPUT_SCRIPT, [None], task_results={"multi": stored})

    event = json.loads(client.invoke.call_args.kwargs["Payload"])
    (row,) = event["tasks"]
    assert [step["details"] for step in row["result"]["metadata"]["steps"]] == [context, context]
    assert stored["metadata"]["steps"][0]["details"] is details  # type: ignore[index]
    assert details["evidence"] == "x" * 300_000


@pytest.mark.description("An oversized task row fails with an error naming the task.")
async def test_oversized_step_row() -> None:
    stored = _step_result({"status": "success", "metric_context": {"evidence": "x" * 300_000}})

    with pytest.raises(MetricRunnerError, match="The result of task 'multi' is larger than 262144 bytes"):
        await LocalMetricInvoker().invoke("org-1", _TASK_INPUT_SCRIPT, [None], task_results={"multi": stored})


def _graded(evidence_bytes: int) -> dict[str, object]:
    details = {
        "status": "success",
        "scores": {"accuracy": {"value": 1.0}},
        "metadata": {"evidence": "x" * evidence_bytes},
    }
    return {"rewards": {"reward": 1.0}, "verifier_result": {"rewards": {"reward": 1.0}, "details": details}}


@pytest.mark.description("Full Tax and FAB sized runs fit the metric input once details are trimmed.")
@pytest.mark.parametrize(("tasks", "evidence_bytes"), [(193, 79_000), (448, 21_000)])
async def test_full_run_input_fits(tmp_path: Path, tasks: int, evidence_bytes: int) -> None:
    results = {f"task-{index:03d}": _graded(evidence_bytes) for index in range(tasks)}
    full = sum(len(json.dumps(result)) for result in results.values())
    assert full > metric_process.MAX_REWARDS_BYTES
    (tmp_path / "metric.py").write_text(_STRUCTURED_SCRIPT)

    score = await score_folder(tmp_path, results)

    assert score == Score(75.0, {"rows": tasks})
    assert all(
        len(result["verifier_result"]["details"]["metadata"]["evidence"]) == evidence_bytes  # type: ignore[index]
        for result in results.values()
    )


@pytest.mark.description(
    "Metric input carries only status and scores from details, or the metric context when present, for every step."
)
async def test_details_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    client = mock.Mock()
    client.invoke.return_value = {"Payload": io.BytesIO(b'{"metrics": {"reward": 0.5}, "duration": 1.0}')}
    monkeypatch.setattr(metric_runner.boto3, "client", mock.Mock(return_value=client))
    graded = _graded(1_000)
    partial: dict[str, object] = {
        "rewards": {"reward": 0.0},
        "verifier_result": {"rewards": {"reward": 0.0}, "details": {"status": "error", "metadata": {"why": "x"}}},
    }
    context = {"usage": 0.7}
    with_context: dict[str, object] = {
        "rewards": {"reward": 1.0},
        "verifier_result": {"rewards": {"reward": 1.0}, "details": {"status": "success", "metric_context": context}},
    }
    steps = _step_result({"status": "success", "scores": {"accuracy": {"value": 0.5}}, "metadata": {"e": "x"}})
    steps["metadata"]["steps"][1]["details"] = {"scores": {}, "metric_context": context}  # type: ignore[index]
    stored = {"graded": graded, "partial": partial, "context": with_context, "steps": steps}
    before = json.loads(json.dumps(stored))

    await LambdaMetricInvoker("metric").invoke("org-1", _TASK_INPUT_SCRIPT, [None], task_results=stored)

    rows = {row["task_id"]: row["result"] for row in json.loads(client.invoke.call_args.kwargs["Payload"])["tasks"]}
    assert rows["graded"] == {
        "rewards": {"reward": 1.0},
        "verifier_result": {
            "rewards": {"reward": 1.0},
            "details": {"status": "success", "scores": {"accuracy": {"value": 1.0}}},
        },
    }
    assert rows["partial"]["verifier_result"]["details"] == {"status": "error"}
    assert rows["context"]["verifier_result"]["details"] == context
    assert [step["details"] for step in rows["steps"]["metadata"]["steps"]] == [
        {"status": "success", "scores": {"accuracy": {"value": 0.5}}},
        context,
    ]
    assert {key: value for key, value in rows["steps"]["metadata"].items() if key != "steps"} == {
        "multi_step_reward_strategy": "mean"
    }
    assert stored == before
