import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from tracker.exceptions import LambdaError
from tracker.runtime.artifacts import benchmark_prefix
from tracker.runtime.storage import StoredObject
from tracker.services.runs import export
from tracker.services.runs.export import publish_completion

VALS_FORMAT_LAMBDA = "vals-format-lambda"


def _final_view(lambda_function: str | None) -> Mock:
    return Mock(benchmark_id=uuid4(), benchmark_arguments=Mock(lambda_function=lambda_function))


FIRST_WRITE = datetime(2026, 11, 30, 12, tzinfo=UTC)


class _Objects:
    def __init__(self, written_at: datetime | None, callback_writes: list[bool]) -> None:
        self.written_at = written_at
        self.callback_writes = callback_writes
        self.keys: list[str] = []

    async def exists(self, key: str) -> bool:
        self.keys.append(key)
        return self.written_at is not None

    async def stat(self, key: str) -> StoredObject:
        return StoredObject(key, self.written_at, size=1)

    def write(self) -> None:
        if self.callback_writes and self.callback_writes.pop(0):
            self.written_at = (self.written_at or FIRST_WRITE) + timedelta(minutes=1)


def _runtime(callback_writes: list[bool], written_at: datetime | None = None) -> Mock:
    objects = _Objects(written_at, callback_writes)
    return Mock(run_completion_callback=AsyncMock(side_effect=lambda _view: objects.write()), objects=objects)


@pytest.mark.description(
    "A finished run whose saved export Lambda left no artifact reruns only that Lambda once, and the artifact lands."
)
async def test_missing_export_artifact_reruns_the_saved_lambda_once() -> None:
    final_view = _final_view(VALS_FORMAT_LAMBDA)
    runtime = _runtime([False, True])

    await publish_completion(final_view, runtime)

    assert runtime.run_completion_callback.await_count == 2
    expected_key = f"{benchmark_prefix(str(final_view.benchmark_id))}vals_format/vals_format.json"
    assert set(runtime.objects.keys) == {expected_key}


@pytest.mark.description("An export artifact written by the first callback needs no rerun.")
async def test_present_export_artifact_is_not_rerun() -> None:
    runtime = _runtime([True])

    await publish_completion(_final_view(VALS_FORMAT_LAMBDA), runtime)

    runtime.run_completion_callback.assert_awaited_once()


@pytest.mark.description("A run with no saved export Lambda is left to the launch check and is never guessed.")
async def test_run_without_a_saved_lambda_is_not_recovered() -> None:
    runtime = _runtime([])

    await publish_completion(_final_view(None), runtime)

    runtime.run_completion_callback.assert_awaited_once()
    assert runtime.objects.keys == []


@pytest.mark.description("An artifact still missing after one rerun is reported once and not retried again.")
async def test_export_still_missing_after_one_rerun_stops(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(logging.getLogger(export.__name__), "handlers", [caplog.handler])
    runtime = _runtime([False, False])

    await publish_completion(_final_view(VALS_FORMAT_LAMBDA), runtime)

    assert runtime.run_completion_callback.await_count == 2
    assert "export artifact not written after one rerun" in caplog.text


@pytest.mark.description(
    "An export Lambda that errors before writing its artifact is rerun once, and the artifact lands."
)
async def test_export_lambda_error_reruns_once() -> None:
    final_view = _final_view(VALS_FORMAT_LAMBDA)
    runtime = _runtime([True])
    errors = [LambdaError("vals-format-lambda returned 503")]

    def callback(_view: object) -> None:
        if errors:
            raise errors.pop()
        runtime.objects.write()

    runtime.run_completion_callback.side_effect = callback

    await publish_completion(final_view, runtime)

    assert runtime.run_completion_callback.await_count == 2
    assert runtime.objects.written_at is not None


@pytest.mark.description(
    "After a rerun, an export left from the earlier publication does not count, so the callback is rerun once."
)
async def test_stale_export_from_an_earlier_publication_is_rerun() -> None:
    runtime = _runtime([False, True], written_at=FIRST_WRITE)

    await publish_completion(_final_view(VALS_FORMAT_LAMBDA), runtime)

    assert runtime.run_completion_callback.await_count == 2
    assert runtime.objects.written_at == FIRST_WRITE + timedelta(minutes=1)


@pytest.mark.description("An export whose earlier artifact can't be read is still published, then checked as before.")
async def test_unreadable_earlier_export_still_publishes() -> None:
    runtime = _runtime([True])
    reads = [RuntimeError("HeadObject 403")]
    exists = runtime.objects.exists

    async def flaky_exists(key: str) -> bool:
        if reads:
            raise reads.pop()
        return await exists(key)

    runtime.objects.exists = flaky_exists

    await publish_completion(_final_view(VALS_FORMAT_LAMBDA), runtime)

    runtime.run_completion_callback.assert_awaited_once()
