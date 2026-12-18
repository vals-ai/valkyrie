import json
from hashlib import sha256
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


@pytest.mark.description("Legacy launch digests replay with their original cap, even when the SDK default is omitted.")
@pytest.mark.parametrize(("concurrency", "stored_cap"), [(None, 5), (5, 5), (6, 6)])
def test_legacy_launch_digest_replays_with_original_concurrency(concurrency: int | None, stored_cap: int) -> None:
    request = RunGroupLaunchRequest.model_validate(
        {
            "launch_id": uuid4(),
            "run": {
                "benchmark_name": "hello",
                "contract": {"name": "agent", "install_cmd": "true", "run_cmd": "true"},
                **({"concurrency": concurrency} if concurrency is not None else {}),
            },
        }
    )
    stored = request.model_dump(mode="json")
    stored["run"]["concurrency"] = stored_cap
    legacy_digest = sha256(json.dumps(stored, sort_keys=True).encode()).hexdigest()

    replay = request.replay(legacy_digest)
    assert replay is not None
    assert replay.run.concurrency == stored_cap
    assert not replay.run.concurrency_was_omitted
