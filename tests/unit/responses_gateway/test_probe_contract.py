from pathlib import Path

import pytest

from valkyrie.sdk.models.agents import AgentContract

_FIXTURE = Path(__file__).parents[2] / "fixtures" / "launcher_contract"


@pytest.mark.description("A launcher agent contract loads with the problem statement in its run command.")
def test_probe_contract_is_valid() -> None:
    contract = AgentContract.from_directory(_FIXTURE)
    assert contract.name == "launcher_fixture"
    assert contract.run_cmd == "python3 /bundle/fixture/check.py {model} {problem_statement_path}"
