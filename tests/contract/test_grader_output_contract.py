import json
from pathlib import Path

import pytest

from tracker.clients.metric_runner import _context
from tracker.services.datasets import results
from valkyrie.sdk import grader_output
from valkyrie.sdk.harbor_dataset import Score, TaskEvaluation, write_grader_output


@pytest.mark.description("The SDK's grader output limits match the limits the Tracker reads details files with.")
def test_the_sdk_and_tracker_share_the_details_limits() -> None:
    assert grader_output.MAX_RESULT_BYTES == results.MAX_RESULT_BYTES
    assert grader_output.MAX_RESULT_VALUES == results.MAX_RESULT_VALUES
    assert grader_output.MAX_RESULT_DEPTH == results.MAX_RESULT_DEPTH


@pytest.mark.description(
    "A details file the SDK writes is read by the Tracker, and its `metric_context` becomes the metric's input."
)
def test_sdk_details_are_read_by_the_tracker_and_reach_the_metric(tmp_path: Path) -> None:
    evaluation = TaskEvaluation(
        status="success",
        scores={"accuracy": Score(value=0.5)},
        metadata={"judge": "partial"},
        metric_context={"verdicts": ["pass", "fail"]},
    )
    write_grader_output(evaluation, {"reward": 0.5}, tmp_path)

    details = results.parse_result((tmp_path / "details.json").read_bytes(), lambda text: text)

    assert details == json.loads((tmp_path / "details.json").read_text())
    assert _context({"task_id": "t-1", "details": details}) == {
        "task_id": "t-1",
        "details": {"verdicts": ["pass", "fail"]},
    }
    assert _context({"task_id": "t-1", "details": {**details, "metric_context": None}})["details"] == {
        "status": "success",
        "scores": {"accuracy": {"value": 0.5, "stderr": None}},
    }


@pytest.mark.description("A details file the SDK accepts is also accepted by the Tracker, and one it rejects is too.")
@pytest.mark.parametrize(
    "content",
    [
        b'{"status": "success"}',
        b"[1]",
        b'{"a": 1, "a": 2}',
        b'{"a": NaN}',
        json.dumps({"a": "x" * grader_output.MAX_RESULT_BYTES}).encode(),
        json.dumps({"a": list(range(grader_output.MAX_RESULT_VALUES + 1))}).encode(),
    ],
    ids=["valid", "array", "duplicate", "nan", "too-large", "too-many"],
)
def test_the_sdk_and_tracker_agree_on_a_details_file(content: bytes) -> None:
    try:
        results.parse_result(content, lambda text: text)
        tracker_accepts = True
    except results.ResultFileError:
        tracker_accepts = False

    assert (grader_output.result_problems(content) == []) == tracker_accepts
