from pathlib import Path
from shlex import split

import pytest
from tracker.agent.contract import get_contract
from tracker.agent.schemas import AgentConfig
from tracker.sandbox import render_run_cmd

_PROBE_CONTRACT = Path(__file__).parents[5] / "internal" / "customer-vpc-responses-probe" / "contract.yaml"


@pytest.mark.description("The Responses probe run command passes the evaluated model as its first argument.")
def test_probe_run_cmd_binds_model() -> None:
    contract = get_contract(_PROBE_CONTRACT, AgentConfig(model="openai/approved-model"))
    bindings = {**contract.kwargs, "task_id": "task", "problem_statement_path": "/task/problem.md"}
    argv = split(render_run_cmd(contract.run_cmd, bindings))
    assert argv[2:] == ["openai/approved-model", "/task/problem.md"]
