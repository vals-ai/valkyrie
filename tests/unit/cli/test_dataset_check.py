from pathlib import Path

import json

import pytest
from click.testing import CliRunner

from valkyrie.cli.main import cli
from valkyrie.sdk.harbor_dataset import ScoreType, write_dataset

from tests.support.harbor_dataset import (
    NULL_CRASH_METRIC,
    REWARD_ONLY_METRIC,
    make_task,
    needs_uv,
    save_sample,
    save_sample_rewards,
)


def write(root: Path, metric: str, *, sample: bool = True) -> Path:
    score_types = {"accuracy": ScoreType(unit="percent")}
    write_dataset(root, [make_task()], metric=metric, score_types=score_types)
    if sample:
        save_sample(root, score_types)
        save_sample_rewards(root, score_types)
    return root


@pytest.mark.description(
    "`valkyrie dataset check` warns without a sample result file and fails on an invalid one, in text and JSON."
)
def test_check_warns_without_a_sample_and_fails_on_an_invalid_one(tmp_path: Path) -> None:
    root = write(tmp_path / "a2j", "print(1)\n", sample=False)
    invalid = tmp_path / "invalid.json"
    invalid.write_text('{"status": "done"}')

    missing = CliRunner().invoke(cli, ["dataset", "check", str(root), "--no-run-metric"])
    missing_json = CliRunner().invoke(cli, ["dataset", "check", str(root), "--no-run-metric", "--json"])
    passed = CliRunner().invoke(
        cli, ["dataset", "check", str(root), "--no-run-metric", "--details", str(save_sample(tmp_path / "elsewhere"))]
    )
    failed = CliRunner().invoke(cli, ["dataset", "check", str(root), "--no-run-metric", "--details", str(invalid)])

    assert missing.exit_code == 0, missing.output
    assert "No sample details.json was checked" in missing.output
    assert missing_json.exit_code == 0
    assert any("No sample details.json" in w for w in json.loads(missing_json.stdout)["warnings"])
    assert passed.exit_code == 0, passed.output
    assert "No sample details.json" not in passed.output
    assert failed.exit_code == 1
    assert "not a TaskEvaluation" in failed.output


@pytest.mark.description(
    "`valkyrie dataset check` passes a standard dataset and fails with each problem otherwise, in text and JSON."
)
def test_check_passes_a_standard_dataset_and_fails_with_each_problem(tmp_path: Path) -> None:
    root = write(tmp_path / "a2j", "print(1)\n")

    passed = CliRunner().invoke(cli, ["dataset", "check", str(root), "--no-run-metric"])
    (root / "metric.py").unlink()
    failed = CliRunner().invoke(cli, ["dataset", "check", str(root), "--no-run-metric"])
    failed_json = CliRunner().invoke(cli, ["dataset", "check", str(root), "--no-run-metric", "--json"])

    assert passed.exit_code == 0, passed.output
    assert failed.exit_code == 1
    assert "metric.py" in failed.output
    assert failed_json.exit_code == 1
    assert any("metric.py" in problem for problem in json.loads(failed_json.stdout)["problems"])


@needs_uv
@pytest.mark.description(
    "`valkyrie dataset check` runs `metric.py` like Harbor and only warns when it fails on a `null` line."
)
def test_check_runs_the_metric_the_way_harbor_does(tmp_path: Path) -> None:
    scored = write(tmp_path / "scored", REWARD_ONLY_METRIC)
    silent = write(tmp_path / "silent", "print(1)\n")
    no_null = write(tmp_path / "no-null", NULL_CRASH_METRIC)

    passed = CliRunner().invoke(cli, ["dataset", "check", str(scored), "--json"])
    failed = CliRunner().invoke(cli, ["dataset", "check", str(silent), "--json"])
    warned = CliRunner().invoke(cli, ["dataset", "check", str(no_null)])

    assert passed.exit_code == 0, passed.output
    assert json.loads(passed.stdout)["ran_metric"] is True
    assert json.loads(passed.stdout)["warnings"] == []
    assert warned.exit_code == 0, warned.output
    assert "a null line exited with status 1" in warned.output
    assert failed.exit_code == 1
    assert "uv run metric.py" in json.loads(failed.stdout)["problems"][0]


@needs_uv
@pytest.mark.description("`ran_metric` in the JSON output is false when the check never reached the scoring run.")
def test_check_reports_a_skipped_scoring_run_in_json(tmp_path: Path) -> None:
    root = write(tmp_path / "a2j", REWARD_ONLY_METRIC)
    (root / "metric.py").unlink()

    result = CliRunner().invoke(cli, ["dataset", "check", str(root), "--json"])

    assert result.exit_code == 1
    assert json.loads(result.stdout)["ran_metric"] is False
    assert json.loads(result.stdout)["metric_skipped"] == "metric.py is missing or invalid"


@needs_uv
@pytest.mark.description(
    "`valkyrie dataset check` runs the metric on `--rewards`, and says when it checked only synthetic rewards."
)
def test_check_runs_the_metric_on_sample_rewards(tmp_path: Path) -> None:
    root = write(tmp_path / "a2j", REWARD_ONLY_METRIC)
    rewards = (root / "samples/reward.json").rename(tmp_path / "reward.json")

    synthetic = CliRunner().invoke(cli, ["dataset", "check", str(root)])
    synthetic_json = CliRunner().invoke(cli, ["dataset", "check", str(root), "--json"])
    passed = CliRunner().invoke(cli, ["dataset", "check", str(root), "--rewards", str(rewards), "--json"])

    assert synthetic.exit_code == 0, synthetic.output
    assert "Only synthetic rewards were checked" in synthetic.output
    assert any("Only synthetic rewards" in w for w in json.loads(synthetic_json.stdout)["warnings"])
    assert passed.exit_code == 0, passed.output
    assert json.loads(passed.stdout)["warnings"] == []


@pytest.mark.description("Without `uv` on PATH the check skips the scoring run with a warning and still passes.")
def test_check_skips_the_scoring_run_without_uv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = write(tmp_path / "a2j", "print(1)\n")
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))

    result = CliRunner().invoke(cli, ["dataset", "check", str(root)])
    result_json = CliRunner().invoke(cli, ["dataset", "check", str(root), "--json"])

    assert result.exit_code == 0, result.output
    assert "Skipped the Harbor scoring run" in result.output
    assert json.loads(result_json.stdout)["metric_skipped"] == "`uv` is not on PATH"
    assert any("Skipped the Harbor scoring run" in w for w in json.loads(result_json.stdout)["warnings"])
