from pathlib import Path
from shlex import split

import pytest
from tracker.agent.contract import get_contract
from tracker.agent.schemas import AgentConfig
from tracker.sandbox import render_run_cmd

_FIXTURE_CONTRACT = Path(__file__).parents[5] / "tests" / "fixtures" / "launcher_contract" / "contract.yaml"


@pytest.mark.description("The launcher run command passes the evaluated model as its first argument.")
def test_probe_run_cmd_binds_model() -> None:
    contract = get_contract(_FIXTURE_CONTRACT, AgentConfig(model="fixture-id"))
    bindings = {**contract.kwargs, "task_id": "task", "problem_statement_path": "/task/problem.md"}
    argv = split(render_run_cmd(contract.run_cmd, bindings))
    assert argv[2:] == ["fixture-id", "/task/problem.md"]
