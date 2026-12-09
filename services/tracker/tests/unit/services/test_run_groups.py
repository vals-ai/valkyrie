from uuid import uuid4

import pytest

from tracker.types import RunGroupLaunchRequest


@pytest.mark.description(
    "A launch leaves fields the caller didn't set unset on each run, and its digest ignores key order."
)
def test_launch_keeps_unset_fields_and_digest_ignores_key_order() -> None:
    contract = {"name": "agent", "install_cmd": "true", "run_cmd": "true", "kwargs": {"a": "1", "b": "2"}}
    launch_id = str(uuid4())
    request = RunGroupLaunchRequest.model_validate(
        {"launch_id": launch_id, "run": {"benchmark_name": "hello", "contract": contract}, "models": ["model-a"]}
    )
    reordered = RunGroupLaunchRequest.model_validate(
        {
            "launch_id": launch_id,
            "run": {"benchmark_name": "hello", "contract": {**contract, "kwargs": {"b": "2", "a": "1"}}},
            "models": ["model-a"],
        }
    )

    [cell] = request.cells(None)

    assert "sandbox_provider" not in cell.request.model_fields_set
    assert cell.request.project is None
    assert cell.request.contract.model == "model-a"
    assert request.digest == reordered.digest
