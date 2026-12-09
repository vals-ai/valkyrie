from collections.abc import Mapping
from datetime import datetime
from unittest.mock import Mock

import pytest
from tracker.services.access_keys import AccessKeyUsageRecorder


@pytest.mark.description("Key activity stays off the request path and coalesces repeated observations into one batch.")
def test_activity_records_without_per_request_io() -> None:
    save = Mock()
    recorder = AccessKeyUsageRecorder(save)
    for _ in range(1000):
        recorder.record("acme", "K1")
    recorder.record("other", "K1")
    save.assert_not_called()

    recorder.flush()

    save.assert_called_once()
    assert set(save.call_args.args[0]) == {("acme", "K1"), ("other", "K1")}
    recorder.flush()
    save.assert_called_once()


@pytest.mark.description(
    "Failed usage persistence retries without losing a newer observation received during the write."
)
def test_failed_flush_keeps_new_activity() -> None:
    batches: list[Mapping[tuple[str, str], datetime]] = []

    def save(entries: Mapping[tuple[str, str], datetime]) -> None:
        batches.append(entries)
        if len(batches) == 1:
            recorder.record("acme", "K1")
            recorder.record("acme", "K2")
            raise RuntimeError("database unavailable")

    recorder = AccessKeyUsageRecorder(save)
    recorder.record("acme", "K1")
    recorder.flush()
    recorder.flush()

    assert len(batches) == 2
    assert set(batches[1]) == {("acme", "K1"), ("acme", "K2")}
    assert batches[1]["acme", "K1"] >= batches[0]["acme", "K1"]


@pytest.mark.description("The activity buffer stays bounded and flushes only its most recently observed keys.")
def test_activity_buffer_is_bounded() -> None:
    save = Mock()
    recorder = AccessKeyUsageRecorder(save, capacity=2)
    recorder.record("acme", "old")
    recorder.record("acme", "recent")
    recorder.record("acme", "old")
    recorder.record("acme", "new")
    recorder.flush()
    assert set(save.call_args.args[0]) == {("acme", "old"), ("acme", "new")}


@pytest.mark.description("A retry keeps recent observations ahead of older failed activity when the buffer fills.")
def test_failed_flush_preserves_recency() -> None:
    batches: list[Mapping[tuple[str, str], datetime]] = []

    def save(entries: Mapping[tuple[str, str], datetime]) -> None:
        batches.append(entries)
        if len(batches) == 1:
            recorder.record("acme", "recent")
            raise RuntimeError("database unavailable")

    recorder = AccessKeyUsageRecorder(save, capacity=2)
    recorder.record("acme", "oldest")
    recorder.record("acme", "older")
    recorder.flush()
    recorder.record("acme", "newest")
    recorder.flush()

    assert set(batches[1]) == {("acme", "recent"), ("acme", "newest")}
