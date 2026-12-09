import json
import os
import signal
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
from pydantic import ValidationError

from valkyrie.sdk.harbor_dataset import (
    MCPServer,
    Score,
    ScoreType,
    TaskEvaluation,
    Verifier,
    check_harbor_dataset,
    dataset_problems,
    write_grader_output,
)
from valkyrie.sdk.harbor_metric import HARBOR_VERSION, uv_script_command, write_rewards_file
from valkyrie.sdk.grader_output import MAX_RESULT_BYTES, MAX_RESULT_DEPTH, result_problems, reward_problems

from tests.support.harbor_dataset import (
    GRADER,
    METRICS,
    NOISY_METRIC,
    NULL_CRASH_METRIC,
    NULL_METRIC,
    RELATIVE_FILE_METRIC,
    REWARD_ONLY_METRIC,
    SLOW_METRIC,
    TASK_ID_METRIC,
    make_task,
    needs_uv,
    save_sample,
    write,
    write_with_metric,
)

SEARCH = MCPServer(name="search", transport="streamable-http", url="http://search:8000/mcp")
TASK_TOML = """schema_version = "1.3"

[task]
name = "vals/a2j-both-case-001"

[metadata]
benchmark = "a2j"
category = "housing"
tags = ["eviction"]

[metadata.valkyrie]
verifier_result_file = "details.json"

[agent]
timeout_sec = 10800.0
network_mode = "no-network"

[verifier]
environment_mode = "separate"
timeout_sec = 1800.0

[verifier.environment]
cpus = 1.0
memory_mb = 1024
storage_mb = 1024

[verifier.env]
MODEL_GATEWAY_URL = "${MODEL_GATEWAY_URL:-}"
"""


@pytest.mark.description("Writing a Harbor dataset.")
class TestWriteDataset:
    @pytest.mark.description("A written dataset has the Harbor layout and passes its own check.")
    def test_a_written_dataset_has_the_harbor_layout_and_passes_its_own_check(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j")
        task_dir = root / "both__case-001"

        assert sorted(str(p.relative_to(task_dir)) for p in task_dir.rglob("*") if p.is_file()) == [
            "environment/Dockerfile",
            "environment/conductor/conductor.json",
            "instruction.md",
            "task.toml",
            "tests/Dockerfile",
            "tests/rubric.json",
            "tests/test.sh",
        ]
        assert os.access(task_dir / "tests/test.sh", os.X_OK)
        assert json.loads((root / "score_types.json").read_text()) == {"accuracy": {"unit": "percent"}}
        config = tomllib.loads((task_dir / "task.toml").read_text())
        assert config["task"] == {"name": "vals/a2j-both-case-001"}
        assert config["metadata"] == {
            "benchmark": "a2j",
            "category": "housing",
            "tags": ["eviction"],
            "valkyrie": {"verifier_result_file": "details.json"},
        }
        assert config["verifier"]["environment_mode"] == "separate"
        assert dataset_problems(root) == []

    @pytest.mark.description("A task without MCP servers or a skills folder writes the same `task.toml` as before.")
    def test_a_task_without_agent_inputs_writes_the_same_task_toml(self) -> None:
        assert make_task().task_toml() == TASK_TOML

    @pytest.mark.description("MCP servers and a skills folder are written where Harbor and the Tracker read them.")
    def test_mcp_servers_and_skills_are_written_where_harbor_and_the_tracker_read_them(self, tmp_path: Path) -> None:
        task = make_task(
            environment_dockerfile="FROM python:3.12-slim\nWORKDIR /skills\nCOPY skills/cite/SKILL.md cite/SKILL.md\n",
            environment_files={"skills/cite/SKILL.md": "# Cite\n"},
            mcp_servers=[
                SEARCH.model_copy(update={"headers": {"Authorization": "Bearer ${SEARCH_TOKEN}"}}),
                MCPServer(name="calc", transport="stdio", command="calc-mcp", args=["--exact"]),
            ],
            skills_dir="/skills",
        )
        root = write(tmp_path / "a2j", task)

        config = tomllib.loads((root / "both__case-001/task.toml").read_text())
        assert config["environment"] == {
            "skills_dir": "/skills",
            "mcp_servers": [
                {
                    "name": "search",
                    "transport": "streamable-http",
                    "url": "http://search:8000/mcp",
                    "headers": {"Authorization": "Bearer ${SEARCH_TOKEN}"},
                },
                {"name": "calc", "transport": "stdio", "command": "calc-mcp", "args": ["--exact"]},
            ],
        }
        assert dataset_problems(root) == []

    @pytest.mark.description("A task that Harbor or the Tracker would refuse is refused when it is built.")
    @pytest.mark.parametrize(
        ("overrides", "message"),
        [
            ({"name": "A2J/Case 1"}, "lowercase <org>/<task>"),
            ({"name": "vals/case..001"}, "lowercase <org>/<task>"),
            ({"task_id": "../escape"}, "Not a valid task ID"),
            ({"task_id": "metric.py"}, "reserved for a dataset file"),
            ({"instruction": " \n"}, "must not be empty"),
            ({"environment_image": GRADER}, "exactly one of"),
            ({"environment_dockerfile": None, "environment_image": "python:3.12"}, "Pin the image"),
            ({"files": {"tests/answer.json": "{}"}}, "verifier.files"),
            ({"metadata": {"category": "x"}}, "written by HarborTask"),
            ({"metadata": {"score": float("nan")}}, "round-trip"),
            ({"skills_dir": "skills"}, "absolute path"),
            ({"agent_allowed_hosts": ["example.com"]}, "agent_network_mode='allowlist'"),
            ({"agent_network_mode": "allowlist", "agent_allowed_hosts": ["https://example.com"]}, "not URLs"),
            ({"mcp_servers": [SEARCH, SEARCH]}, "Duplicate MCP server names"),
            ({"mcp_servers": [{"name": "calc", "transport": "stdio"}]}, "needs a command"),
            ({"mcp_servers": [{"name": "search", "transport": "sse", "command": "search-mcp"}]}, "needs a url"),
            ({"mcp_servers": [SEARCH.model_dump() | {"headers": {"Authorization": "Bearer sk-1"}}]}, "credential"),
        ],
    )
    def test_a_task_that_harbor_or_the_tracker_would_refuse_is_refused_when_built(
        self, overrides: dict[str, object], message: str
    ) -> None:
        with pytest.raises(ValidationError, match=message):
            make_task(**overrides)

    @pytest.mark.description(
        "Verifier models go to `[verifier].models`, and `harbor.yaml` passes the Gateway names to plain Harbor."
    )
    def test_verifier_models_are_written_for_valkyrie_and_plain_harbor(self, tmp_path: Path) -> None:
        graded = make_task(verifier=Verifier(image=GRADER, command="a2j-grade", models=["judges/rubric-judge"]))
        root = write(tmp_path / "models", graded)

        config = tomllib.loads((root / "both__case-001/task.toml").read_text())
        assert config["verifier"]["models"] == ["judges/rubric-judge"]
        assert "env" not in config["verifier"]
        assert (
            (root / "harbor.yaml")
            .read_text()
            .endswith(
                'verifier:\n  env:\n    MODEL_GATEWAY_URL: "${MODEL_GATEWAY_URL}"\n'
                '    MODEL_GATEWAY_API_KEY: "${MODEL_GATEWAY_API_KEY}"\n'
            )
        )
        assert dataset_problems(root) == []
        assert "verifier:" not in (write(tmp_path / "plain") / "harbor.yaml").read_text()
        with pytest.raises(ValueError, match="instead of Gateway env"):
            write(tmp_path / "mixed", graded, make_task(task_id="both__case-002", name="vals/a2j-both-case-002"))

    @pytest.mark.description("Verifier models that the Tracker would refuse are refused when the verifier is built.")
    @pytest.mark.parametrize(
        ("fields", "message"),
        [
            ({"models": ["judges/a"], "env": {"MODEL_GATEWAY_API_KEY": "${MODEL_GATEWAY_API_KEY:-}"}}, "must not set"),
            ({"models": ["judges/a", "judges/a"]}, "Duplicate verifier models"),
            ({"models": [" judges/a"]}, "surrounding spaces"),
        ],
    )
    def test_verifier_models_the_tracker_would_refuse_are_refused(
        self, fields: dict[str, object], message: str
    ) -> None:
        with pytest.raises(ValidationError, match=message):
            Verifier.model_validate({"image": GRADER, "command": "a2j-grade"} | fields)

    @pytest.mark.description("A grader image without a digest is refused.")
    def test_a_grader_image_without_a_digest_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="Pin the image"):
            Verifier(image="ghcr.io/vals-ai/a2j-grader:latest", command="a2j-grade")

    @pytest.mark.description(
        "Task IDs that differ only in case and repeated names are refused before anything is written."
    )
    def test_duplicate_ids_and_names_are_refused_before_anything_is_written(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="Duplicate task IDs"):
            write(tmp_path / "ids", make_task(), make_task(task_id="BOTH__case-001", name="vals/other"))
        with pytest.raises(ValueError, match="Duplicate task names"):
            write(tmp_path / "names", make_task(), make_task(task_id="both__case-002"))

        assert not (tmp_path / "ids").exists()
        assert not (tmp_path / "names").exists()


@pytest.mark.description("Checking a Harbor dataset.")
class TestDatasetProblems:
    @pytest.mark.description("Each departure from the layout is reported.")
    def test_each_departure_from_the_layout_is_reported(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j")
        task_dir = root / "both__case-001"
        (task_dir / "tests/Dockerfile").write_text("FROM ghcr.io/vals-ai/a2j-grader:latest\n")
        (task_dir / "tests/test.sh").chmod(0o644)
        toml = (task_dir / "task.toml").read_text()
        (task_dir / "task.toml").write_text(
            toml.replace('environment_mode = "separate"', 'environment_mode = "shared"').replace(
                "[verifier.environment]\n",
                '[verifier.environment]\ndocker_image = "ghcr.io/vals-ai/a2j-grader:latest"\n',
            )
        )
        (root / "metric.py").unlink()

        problems = dataset_problems(root)

        assert len(problems) == 5
        assert any("[verifier.environment].docker_image" in p for p in problems)
        assert any("metric.py" in p for p in problems)
        assert any("environment_mode" in p for p in problems)
        assert any("test.sh" in p for p in problems)
        assert any("tests/Dockerfile" in p for p in problems)

    @pytest.mark.description(
        "MCP servers and skills folders that the Tracker would refuse or ignore are reported."
        " An empty verifier list is not, because the Tracker treats it as unset."
    )
    def test_mcp_servers_and_skills_the_tracker_would_refuse_or_ignore_are_reported(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j", make_task(mcp_servers=[SEARCH], skills_dir="/skills"))
        toml_path = root / "both__case-001/task.toml"
        toml_path.write_text(
            toml_path.read_text().replace(
                "[verifier.environment]\n", '[verifier.environment]\nskills_dir = "/skills"\nmcp_servers = []\n'
            )
            + '\n[[environment.mcp_servers]]\nname = "calc"\ntransport = "stdio"\n'
            + '\n[[environment.mcp_servers]]\nname = "search"\nurl = "http://search:8000/mcp"\n'
        )

        problems = dataset_problems(root)

        assert len(problems) == 3
        assert any("[verifier.environment].skills_dir is ignored" in p for p in problems)
        assert any("mcp_servers[1]" in p and "needs a command" in p for p in problems)
        assert any("declares 'search' more than once" in p for p in problems)

    @pytest.mark.description("An MCP server entry that the readers refuse is reported with the field at fault.")
    @pytest.mark.parametrize(
        ("entry", "message"),
        [
            ('[environment.mcp_servers]\nname = "s"\nurl = "http://s/mcp"\n', "must be an array of tables"),
            (
                '[[environment.mcp_servers]]\nname = "s"\nurl = "http://s/mcp"\nenv = "x"\n',
                "mcp_servers[0]: env: Extra",
            ),
            ('[[environment.mcp_servers]]\nurl = "http://s/mcp"\n', "mcp_servers[0]: name: Field required"),
            ('[[environment.mcp_servers]]\nname = "s"\ntransport = "ws"\nurl = "http://s/mcp"\n', "transport: Input"),
        ],
    )
    def test_an_mcp_server_entry_the_readers_refuse_is_reported_with_its_field(
        self, tmp_path: Path, entry: str, message: str
    ) -> None:
        root = write(tmp_path / "a2j")
        toml_path = root / "both__case-001/task.toml"
        toml_path.write_text(toml_path.read_text() + "\n" + entry)

        problems = dataset_problems(root)

        assert len(problems) == 1
        assert message in problems[0]

    @pytest.mark.description(
        "Network policies that leave the agent open by default or that the Tracker refuses are reported."
    )
    def test_network_policies_left_open_or_refused_by_the_tracker_are_reported(self, tmp_path: Path) -> None:
        open_root = write(tmp_path / "open", make_task(agent_network_mode=None))
        assert dataset_problems(open_root) == [
            "both__case-001: set [agent].network_mode or [environment].network_mode, or the agent gets the open internet"
        ]

        inherited = write(tmp_path / "inherited", make_task(agent_network_mode=None))
        task_toml = inherited / "both__case-001/task.toml"
        task_toml.write_text(
            task_toml.read_text().replace("[agent]\n", '[environment]\nnetwork_mode = "no-network"\n\n[agent]\n')
        )
        assert dataset_problems(inherited) == []

        refused = write(tmp_path / "refused")
        task_toml = refused / "both__case-001/task.toml"
        task_toml.write_text(
            task_toml.read_text().replace(
                'network_mode = "no-network"\n',
                'network_mode = "no_network"\nallowed_hosts = ["https://example.com"]\n',
            )
        )
        assert dataset_problems(refused) == [
            "both__case-001: [agent].network_mode must be one of no-network, allowlist, public, got 'no_network'",
            "both__case-001: [agent].allowed_hosts needs network_mode = 'allowlist'",
            "both__case-001: [agent].allowed_hosts must be hostnames, not URLs",
        ]

    @pytest.mark.description("Gateway names in `[verifier].env` next to `[verifier].models` are reported.")
    def test_gateway_env_next_to_verifier_models_is_reported(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j")
        task_toml = root / "both__case-001/task.toml"
        task_toml.write_text(
            task_toml.read_text().replace("timeout_sec = 1800.0\n", 'timeout_sec = 1800.0\nmodels = ["judges/a"]\n')
        )

        assert dataset_problems(root) == [
            "both__case-001: [verifier].env can't set MODEL_GATEWAY_URL, which Valkyrie sets for [verifier].models"
        ]

    @pytest.mark.parametrize(
        ("models", "problem"),
        [
            ('[" judges/a"]', "must be a list of model names with no surrounding spaces"),
            ('[""]', "must be a list of model names with no surrounding spaces"),
            ('["judges/a", "judges/a"]', "lists a model more than once"),
        ],
    )
    @pytest.mark.description("The check rejects the same malformed `[verifier].models` lists that `Verifier` rejects.")
    def test_malformed_verifier_models_are_reported(self, tmp_path: Path, models: str, problem: str) -> None:
        root = write(tmp_path / "a2j")
        task_toml = root / "both__case-001/task.toml"
        task_toml.write_text(
            task_toml.read_text().replace("timeout_sec = 1800.0\n", f"timeout_sec = 1800.0\nmodels = {models}\n")
        )

        assert dataset_problems(root) == [f"both__case-001: [verifier].models {problem}"]

    @pytest.mark.description("Malformed task files are reported without stopping the check.")
    def test_malformed_task_files_are_reported_without_stopping_the_check(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j")
        task_dir = root / "both__case-001"
        (task_dir / "tests/Dockerfile").write_text("")
        (task_dir / "instruction.md").write_bytes(b"\xff\xfe")
        toml = (task_dir / "task.toml").read_text()
        (task_dir / "task.toml").write_text('task = "x"\n' + toml.split("\n", 1)[1].replace("[task]\n", "[old_task]\n"))

        problems = dataset_problems(root)

        assert any("instruction.md" in p for p in problems)
        assert any("[task].name" in p for p in problems)
        assert any("tests/Dockerfile" in p for p in problems)

    @pytest.mark.description("Grader details must be a `TaskEvaluation` that uses only declared score types.")
    @pytest.mark.parametrize(
        ("details", "message"),
        [
            ({"status": "success", "scores": {"accuracy": {"value": 1.0}}, "metadata": {"judge": "pass"}}, None),
            ({"status": "success", "scores": {"recall": {"value": 1.0}}}, "not declared"),
            ({"status": "done", "scores": {}}, "not a TaskEvaluation"),
            ({"status": "success", "score": 1.0}, "not a TaskEvaluation"),
            ({"status": "success", "metric_context": {"verdicts": ["pass"]}}, None),
            ({"status": "success", "metric_context": "pass"}, "not a TaskEvaluation"),
            ({"status": "success", "metric_context": ["pass"]}, "not a TaskEvaluation"),
        ],
        ids=["valid", "undeclared", "bad-status", "unknown-field", "context", "context-string", "context-list"],
    )
    def test_grader_details_must_be_a_task_evaluation_with_declared_scores(
        self, tmp_path: Path, details: dict[str, object], message: str | None
    ) -> None:
        root = write(tmp_path / "a2j")
        path = tmp_path / "details.json"
        path.write_text(json.dumps(details))

        problems = dataset_problems(root, [path])

        assert (problems == []) if message is None else (len(problems) == 1 and message in problems[0])


@pytest.mark.description("Checking that a Harbor dataset also runs and scores in plain Harbor.")
class TestHarborPortability:
    @pytest.mark.description(
        "A `[verifier] result_file` in a task or step is reported with the `metadata.valkyrie` key to use instead."
    )
    def test_a_verifier_result_file_is_reported_with_the_metadata_key_to_use(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j")
        toml_path = root / "both__case-001/task.toml"
        toml_path.write_text(
            toml_path.read_text().replace("[verifier]\n", '[verifier]\nresult_file = "details.json"\n')
            + '\n[[steps]]\nname = "draft"\n\n[steps.verifier]\nresult_file = "details.json"\n'
        )
        (root / "both__case-001/steps/draft").mkdir(parents=True)
        (root / "both__case-001/steps/draft/instruction.md").write_text("Draft the letter.\n")

        problems = dataset_problems(root)

        assert len(problems) == 2
        assert all("verifier_result_file" in p and "harbor lint" in p for p in problems)
        assert any(p.startswith("both__case-001: [verifier].result_file") for p in problems)
        assert any("steps[0].verifier.result_file" in p for p in problems)

    @needs_uv
    @pytest.mark.description(
        "A metric that scores Harbor reward maps passes the scoring run, with and without a task that has no reward."
    )
    @pytest.mark.parametrize("fixture", ["dual_mode_metric.py.txt", None], ids=["dual-mode", "reward-only"])
    def test_a_metric_that_scores_harbor_reward_maps_passes(self, tmp_path: Path, fixture: str | None) -> None:
        metric = (METRICS / fixture).read_text() if fixture else REWARD_ONLY_METRIC
        root = write_with_metric(tmp_path / "port", metric, {"score": ScoreType(unit="percent")})

        result = check_harbor_dataset(root, run_metric=True)

        assert (result.problems, result.warnings) == ([], [])

    @needs_uv
    @pytest.mark.description(
        "A metric that refuses Harbor input, writes a non-number, or runs too long fails the scoring run."
    )
    @pytest.mark.parametrize(
        ("metric", "message"),
        [
            (TASK_ID_METRIC, "each input line must be a task result object"),
            (NULL_METRIC, "on 3 reward maps wrote values that are not finite numbers: ['score']"),
            (SLOW_METRIC, "did not finish within 2 seconds"),
        ],
        ids=["task-results-only", "null-value", "timeout"],
    )
    def test_a_metric_that_harbor_cannot_use_fails_the_scoring_run(
        self, tmp_path: Path, metric: str, message: str
    ) -> None:
        root = write_with_metric(tmp_path / "port", metric)

        problems = dataset_problems(root, run_metric=True, metric_timeout_sec=2)

        assert len(problems) == 1
        assert problems[0].startswith("metric.py: Harbor's `uv run metric.py`")
        assert message in problems[0]

    @needs_uv
    @pytest.mark.description("A metric that fails only on a `null` line passes the check with a warning.")
    def test_a_metric_that_fails_only_on_a_null_line_passes_with_a_warning(self, tmp_path: Path) -> None:
        root = write_with_metric(tmp_path / "port", NULL_CRASH_METRIC)

        result = check_harbor_dataset(root, run_metric=True)

        assert result.problems == []
        assert len(result.warnings) == 1
        assert "on 3 reward maps and a null line exited with status 1" in result.warnings[0]

    @needs_uv
    @pytest.mark.description(
        "The scoring run starts in the dataset folder, as `harbor run` does, so a metric can open dataset files."
    )
    def test_the_scoring_run_starts_in_the_dataset_folder(self, tmp_path: Path) -> None:
        root = write_with_metric(tmp_path / "port", RELATIVE_FILE_METRIC)

        result = check_harbor_dataset(root, run_metric=True)

        assert (result.problems, result.warnings, result.ran_metric) == ([], [], True)

    @needs_uv
    @pytest.mark.description("A failing metric's stderr is reported by its last characters only.")
    def test_a_failing_metric_reports_the_end_of_its_stderr(self, tmp_path: Path) -> None:
        root = write_with_metric(tmp_path / "port", NOISY_METRIC)

        problems = dataset_problems(root, run_metric=True)

        assert len(problems) == 1
        assert problems[0].endswith("x last words")
        assert len(problems[0]) < 1000

    @needs_uv
    @pytest.mark.skipif(sys.platform == "win32", reason="checks the POSIX process group")
    @pytest.mark.description("Interrupting the scoring run stops the metric's process group before re-raising.")
    def test_interrupting_the_scoring_run_stops_the_metric(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        root = write_with_metric(tmp_path / "port", SLOW_METRIC)
        started: list[subprocess.Popen[str]] = []

        class InterruptedPopen(subprocess.Popen[str]):
            def __init__(self, *args: object, **kwargs: object) -> None:
                super().__init__(*args, **kwargs)  # type: ignore[call-overload]
                started.append(self)

            def wait(self, timeout: float | None = None) -> int:
                if timeout is not None:
                    raise KeyboardInterrupt
                return super().wait()

        monkeypatch.setattr(subprocess, "Popen", InterruptedPopen)

        with pytest.raises(KeyboardInterrupt):
            check_harbor_dataset(root, run_metric=True)

        assert len(started) == 1
        assert started[0].returncode == -signal.SIGKILL

    @pytest.mark.description("A check that does not reach the scoring run reports that the metric did not run.")
    def test_a_check_without_a_metric_reports_that_it_did_not_run(self, tmp_path: Path) -> None:
        root = write_with_metric(tmp_path / "port", REWARD_ONLY_METRIC)
        (root / "metric.py").unlink()

        assert check_harbor_dataset(root, run_metric=True).ran_metric is False

    @pytest.mark.description("The check reports why the scoring run was skipped, and only a missing `uv` warns.")
    @pytest.mark.parametrize(
        ("setup", "run_metric", "reason", "warns"),
        [
            ("no-uv", True, "`uv` is not on PATH", True),
            ("none", False, "run_metric is off", False),
            ("no-metric", True, "metric.py is missing or invalid", False),
        ],
        ids=["no-uv", "not-requested", "no-metric"],
    )
    def test_the_check_reports_why_the_scoring_run_was_skipped(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, setup: str, run_metric: bool, reason: str, warns: bool
    ) -> None:
        root = write_with_metric(tmp_path / "port", REWARD_ONLY_METRIC)
        if setup == "no-uv":
            monkeypatch.setenv("PATH", str(tmp_path / "empty"))
        if setup == "no-metric":
            (root / "metric.py").unlink()

        result = check_harbor_dataset(root, run_metric=run_metric)

        assert (result.ran_metric, result.metric_skipped) == (False, reason)
        assert result.warnings == (
            ["Skipped the Harbor scoring run of metric.py because `uv` is not on PATH."] if warns else []
        )

    @needs_uv
    @pytest.mark.description("A metric that scores synthetic rewards but fails on the grader's sample rewards fails.")
    @pytest.mark.parametrize("source", ["saved", "passed"])
    def test_a_metric_that_fails_on_the_sample_rewards_fails(self, tmp_path: Path, source: str) -> None:
        metric = REWARD_ONLY_METRIC.replace(
            '(reward or {}).get("reward", 0.0)', '(reward or {"accuracy": 0})["accuracy"]'
        )
        root = write_with_metric(tmp_path / "port", metric)
        rewards = root / "samples/reward.json"
        rewards.write_text('{"reward": 1.0}')
        if source == "passed":
            rewards = rewards.rename(tmp_path / "reward.json")

        result = check_harbor_dataset(root, rewards=[rewards] if source == "passed" else (), run_metric=True)

        assert len(result.problems) == 1
        assert "on the sample rewards exited with status 1" in result.problems[0]
        assert "KeyError" in result.problems[0]

    @needs_uv
    @pytest.mark.description("Without sample rewards, the check says it scored only synthetic rewards.")
    def test_without_sample_rewards_the_check_says_it_scored_only_synthetic_rewards(self, tmp_path: Path) -> None:
        root = write_with_metric(tmp_path / "port", REWARD_ONLY_METRIC)
        (root / "samples/reward.json").unlink()

        result = check_harbor_dataset(root, run_metric=True)

        assert result.problems == []
        assert result.warnings == [
            "Only synthetic rewards were checked. "
            "Pass `--rewards` (or save samples/reward.json) to run metric.py on a grader's real reward.json."
        ]

    @pytest.mark.description("A sample `reward.json` must be a non-empty JSON object of finite numbers.")
    @pytest.mark.parametrize("content", ['{"reward": "high"}', "{}", "[1.0]", '{"reward": NaN}'])
    def test_a_sample_reward_file_must_hold_finite_numbers(self, tmp_path: Path, content: str) -> None:
        root = write_with_metric(tmp_path / "port", REWARD_ONLY_METRIC)
        (root / "samples/reward.json").write_text(content)

        problems = dataset_problems(root)

        assert len(problems) == 1
        assert problems[0].startswith(f"{root / 'samples/reward.json'}: ")


EVALUATION = TaskEvaluation(status="success", scores={"accuracy": Score(value=0.5)}, metadata={"judge": "partial"})


@pytest.mark.description("Checking a sample of the grader's result file.")
class TestGraderSample:
    @pytest.mark.description("A dataset whose tasks declare a result file passes without a sample, with a warning.")
    def test_a_declared_result_file_without_a_sample_passes_with_a_warning(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j", sample=False)

        result = check_harbor_dataset(root)

        assert result.problems == []
        assert result.warnings == [
            "No sample details.json was checked. "
            "Pass `--details` (or save samples/details.json) to validate the grader's output."
        ]

    @pytest.mark.description("A sample passed as `details` or saved at `samples/details.json` satisfies the check.")
    def test_a_passed_or_saved_sample_satisfies_the_check(self, tmp_path: Path) -> None:
        passed = write(tmp_path / "passed", sample=False)
        saved = write(tmp_path / "saved")

        with_details = check_harbor_dataset(passed, [save_sample(tmp_path / "elsewhere")])
        with_saved = check_harbor_dataset(saved)

        assert (with_details.problems, with_details.warnings) == ([], [])
        assert (with_saved.problems, with_saved.warnings) == ([], [])

    @pytest.mark.description("A saved sample is validated like `details`.")
    def test_a_saved_sample_is_validated_like_details(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j", sample=False)
        save_sample(root, {"recall": ScoreType(unit="percent")})

        problems = dataset_problems(root)

        assert len(problems) == 1
        assert "samples/details.json: scores ['recall'] are not declared" in problems[0]

    @pytest.mark.description("A dataset whose tasks declare no result file needs no sample.")
    def test_a_dataset_without_a_result_file_needs_no_sample(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j", sample=False)
        toml_path = root / "both__case-001/task.toml"
        toml_path.write_text(
            toml_path.read_text().replace('[metadata.valkyrie]\nverifier_result_file = "details.json"\n', "")
        )

        result = check_harbor_dataset(root)

        assert result.problems == ["both__case-001: metadata.valkyrie.verifier_result_file must be 'details.json'"]
        assert result.warnings == []


@pytest.mark.description("Writing a grader's output for Harbor and Valkyrie.")
class TestWriteGraderOutput:
    @pytest.mark.description("The helper writes both files readable by any user, and the check accepts the evaluation.")
    def test_the_helper_writes_both_files_and_the_check_accepts_them(self, tmp_path: Path) -> None:
        out = tmp_path / "verifier"

        write_grader_output(EVALUATION, {"reward": 0.5, "accuracy": 0.5}, out)

        assert sorted(path.name for path in out.iterdir()) == ["details.json", "reward.json"]
        assert {(path.stat().st_mode & 0o777) for path in out.iterdir()} == {0o644}
        assert TaskEvaluation.model_validate_json((out / "details.json").read_text()) == EVALUATION
        assert json.loads((out / "reward.json").read_text()) == {"reward": 0.5, "accuracy": 0.5}
        assert dataset_problems(write(tmp_path / "a2j", sample=False), [out / "details.json"]) == []

    @pytest.mark.description("Without `metric_context`, `details.json` holds only status, scores, and metadata.")
    def test_details_without_metric_context_leave_it_out(self, tmp_path: Path) -> None:
        write_grader_output(EVALUATION, {"reward": 0.5}, tmp_path)

        assert (tmp_path / "details.json").read_text() == (
            '{"status": "success", "scores": {"accuracy": {"value": 0.5, "stderr": null}}, '
            '"metadata": {"judge": "partial"}}\n'
        )
        assert "metric_context" not in EVALUATION.model_dump_json()

    @pytest.mark.description(
        "`metric_context` is written at the top level of `details.json`, and the check accepts it."
    )
    def test_metric_context_is_written_at_the_top_level(self, tmp_path: Path) -> None:
        evaluation = EVALUATION.model_copy(update={"metric_context": {"verdicts": ["pass", "fail"]}})
        out = tmp_path / "verifier"

        write_grader_output(evaluation, {"reward": 0.5}, out)

        written = json.loads((out / "details.json").read_text())
        assert written["metric_context"] == {"verdicts": ["pass", "fail"]}
        assert TaskEvaluation.model_validate(written) == evaluation
        assert dataset_problems(write(tmp_path / "a2j", sample=False), [out / "details.json"]) == []

    @pytest.mark.description(
        "Bad rewards, a non-finite score, or details over the Tracker's limits raise and write nothing."
    )
    @pytest.mark.parametrize(
        ("evaluation", "rewards", "message"),
        [
            (EVALUATION, {}, "at least one reward"),
            (EVALUATION, {"reward": float("nan")}, "finite number"),
            (EVALUATION, {"reward": float("inf")}, "finite number"),
            (EVALUATION, {"reward": True}, "finite number"),
            (
                TaskEvaluation(status="success", scores={"accuracy": Score(value=float("nan"))}),
                {"reward": 1.0},
                "finite",
            ),
            (
                TaskEvaluation(status="success", metadata={"log": "x" * MAX_RESULT_BYTES}),
                {"reward": 1.0},
                "larger than",
            ),
        ],
        ids=["empty", "nan", "inf", "bool", "nan-score", "too-large"],
    )
    def test_bad_output_raises_and_writes_nothing(
        self, tmp_path: Path, evaluation: TaskEvaluation, rewards: dict[str, float], message: str
    ) -> None:
        out = tmp_path / "verifier"

        with pytest.raises(ValueError, match=message):
            write_grader_output(evaluation, rewards, out)

        assert not out.exists() or list(out.iterdir()) == []


@pytest.mark.description("The portable rules for a grader's output files.")
class TestGraderOutputRules:
    @pytest.mark.description("A details file must be a UTF-8 JSON object within the Tracker's size and nesting limits.")
    @pytest.mark.parametrize(
        ("content", "message"),
        [
            (b'{"status": "success"}', None),
            (b"[1]", "must be a JSON object"),
            (b'{"a": 1, "a": 2}', "duplicate field name"),
            (b'{"a": NaN}', "nonfinite number"),
            (b'{"a": "\\ud800"}', "invalid Unicode"),
            (b"\xff", "valid UTF-8 JSON"),
            (json.dumps({"a": "x" * MAX_RESULT_BYTES}).encode(), "larger than"),
            (('{"a": ' * (MAX_RESULT_DEPTH + 1) + "1" + "}" * (MAX_RESULT_DEPTH + 1)).encode(), "nesting limit"),
            (json.dumps({"a": list(range(10_001))}).encode(), "value-count"),
        ],
        ids=["valid", "array", "duplicate", "nan", "surrogate", "not-utf8", "too-large", "too-deep", "too-many"],
    )
    def test_a_details_file_follows_the_portable_rules(self, content: bytes, message: str | None) -> None:
        problems = result_problems(content)

        assert (problems == []) if message is None else (len(problems) == 1 and message in problems[0])

    @pytest.mark.description("A reward map must be a non-empty JSON object of finite numbers.")
    def test_a_reward_map_holds_finite_numbers(self) -> None:
        assert reward_problems({"reward": 1, "accuracy": 0.5}) == []
        assert reward_problems({}) == ["must hold at least one reward"]
        assert reward_problems({"reward": True, "x": float("inf")}) == [
            "rewards ['reward', 'x'] are not a finite number"
        ]
        assert reward_problems([1.0]) == ["must be a JSON object of rewards"]

    @pytest.mark.description("A details file over the Tracker's size limit fails the sample check.")
    def test_an_oversized_sample_fails_the_check(self, tmp_path: Path) -> None:
        root = write(tmp_path / "a2j", sample=False)
        sample = tmp_path / "details.json"
        sample.write_text(json.dumps({"status": "success", "metadata": {"log": "x" * MAX_RESULT_BYTES}}))

        problems = dataset_problems(root, [sample])

        assert problems == [f"{sample}: larger than {MAX_RESULT_BYTES} bytes, the Tracker's limit"]


@pytest.mark.description("Running a metric the way Harbor's `UvScript` does.")
class TestHarborMetricAdapter:
    @pytest.mark.description("The command and input file match Harbor 0.27.0's `UvScript.compute`.")
    def test_the_call_matches_harbor_uv_script(self, tmp_path: Path) -> None:
        script, rewards, metric = tmp_path / "metric.py", tmp_path / "rewards.jsonl", tmp_path / "metric.json"

        write_rewards_file(rewards, [{"reward": 1.0, "accuracy": 0.5}, None])

        assert HARBOR_VERSION == "0.27.0"
        assert uv_script_command(script, rewards, metric) == [
            "uv",
            "run",
            str(script),
            "-i",
            str(rewards),
            "-o",
            str(metric),
        ]
        assert rewards.read_text() == '{"reward": 1.0, "accuracy": 0.5}\nnull\n'
