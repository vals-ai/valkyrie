from pathlib import Path

import pytest

from valkyrie.sdk.models.agents import AgentContract

_PROBE = Path(__file__).parents[3] / "internal" / "customer-vpc-responses-probe"


@pytest.mark.description(
    "The Responses probe contract loads as a valid agent contract that receives the problem statement."
)
def test_probe_contract_is_valid() -> None:
    contract = AgentContract.from_directory(_PROBE)
    assert contract.name == "responses_probe"
    assert contract.run_cmd == "python3 /bundle/responses_probe/probe.py {model} {problem_statement_path}"
