from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest
from pydantic import BaseModel

from tracker.executor import control_client
from tracker.executor.control_client import ControlClient
from tracker.executor.control_protocol import AttemptRef, DispatchRef, PhaseRef
from tracker.executor.control_tasks import (
    RemoteGraderGrantResponse,
    TaskAccountingRequest,
    TaskControl,
    TaskResumeRequest,
    TaskSearchCostsRequest,
)


class _Body(BaseModel):
    ok: bool


@pytest.mark.description(
    "Remote grading grant issuance replays after a dropped response and a temporary gateway error."
)
async def test_remote_grader_grant_retries_lost_response(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(control_client.random, "uniform", lambda _low, _high: 0)
    attempts: list[str] = []
    client = _client(
        [
            httpx.ReadTimeout("response lost after issuance"),
            httpx.Response(503),
            httpx.Response(200, json={"grant_token": "same-attempt-grant"}),
        ],
        attempts,
    )

    response = await client.call("issue_remote_grader_grant", _Body(ok=True), RemoteGraderGrantResponse)

    assert response.grant_token == "same-attempt-grant"
    assert attempts == ["/executor-control/v1/issue_remote_grader_grant"] * 3


def _client(responses: list[Exception | httpx.Response], attempts: list[str]) -> ControlClient:
    def handle(request: httpx.Request) -> httpx.Response:
        attempts.append(request.url.path)
        outcome = responses.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    return ControlClient(
        http=httpx.AsyncClient(base_url="http://control", transport=httpx.MockTransport(handle)),
        dispatch_id=uuid4(),
        invocation_key="key",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("operation, status", [("read_run_state", 503), ("queue-states", 503), ("monitor_tasks", 500)])
@pytest.mark.description("A retry-safe operation survives read timeouts and temporary errors within its retry budget.")
async def test_retry_safe_operation_survives_transient_control_failures(
    monkeypatch: pytest.MonkeyPatch, operation: str, status: int
) -> None:
    monkeypatch.setattr(control_client.random, "uniform", lambda _low, _high: 0)
    attempts: list[str] = []
    client = _client(
        [httpx.ReadTimeout("stalled"), httpx.Response(status), httpx.Response(200, json={"ok": True})], attempts
    )

    result = await client.call(operation, _Body(ok=True), _Body)

    assert result.ok
    assert attempts == [f"/executor-control/v1/{operation}"] * 3


@pytest.mark.asyncio
@pytest.mark.description("A compare-and-set operation is not replayed after a read timeout.")
async def test_compare_and_set_operation_raises_on_first_read_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(control_client.random, "uniform", lambda _low, _high: 0)
    attempts: list[str] = []
    client = _client([httpx.ReadTimeout("stalled"), httpx.Response(200, json={"ok": True})], attempts)

    with pytest.raises(httpx.ReadTimeout):
        await client.call("transition_task", _Body(ok=True), _Body)

    assert len(attempts) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [httpx.ConnectTimeout("timed out"), httpx.ConnectError("refused")])
@pytest.mark.description("A request that never connected is sent again, even for a compare-and-set operation.")
async def test_compare_and_set_operation_retries_a_failed_connection(
    monkeypatch: pytest.MonkeyPatch, error: httpx.TransportError
) -> None:
    monkeypatch.setattr(control_client.random, "uniform", lambda _low, _high: 0)
    attempts: list[str] = []
    client = _client([error, httpx.Response(200, json={"ok": True})], attempts)

    result = await client.call("fail_task", _Body(ok=True), _Body)

    assert result.ok
    assert attempts == ["/executor-control/v1/fail_task"] * 2


@pytest.mark.asyncio
@pytest.mark.description(
    "A compare-and-set operation called as replayable survives a lost response and a gateway error."
)
async def test_replayable_call_survives_transient_control_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(control_client.random, "uniform", lambda _low, _high: 0)
    attempts: list[str] = []
    client = _client(
        [httpx.ReadTimeout("stalled"), httpx.Response(503), httpx.Response(200, json={"ok": True})], attempts
    )

    result = await client.call("fail_task", _Body(ok=True), _Body, replayable=True)

    assert result.ok
    assert attempts == ["/executor-control/v1/fail_task"] * 3


@pytest.mark.asyncio
@pytest.mark.parametrize("write", ["accounting", "checkpoint", "search_costs"])
@pytest.mark.description("A task's accounting, checkpoint and search cost writes survive a failed connection.")
async def test_task_writes_survive_a_failed_connection(monkeypatch: pytest.MonkeyPatch, write: str) -> None:
    monkeypatch.setattr(control_client.random, "uniform", lambda _low, _high: 0)
    attempts: list[str] = []
    client = _client([httpx.ConnectError("refused"), httpx.Response(200, json={"accepted": True})], attempts)
    ref = DispatchRef(benchmark_id=uuid4(), dispatch_id=client.dispatch_id)
    attempt = AttemptRef(org_id=uuid4(), task_row_id=uuid4(), task_id="task", started_at=datetime.now(UTC))
    requests = {
        "accounting": TaskAccountingRequest(ref=ref, attempt=attempt, summary={}),
        "checkpoint": TaskResumeRequest(ref=ref, attempt=attempt, phase=PhaseRef(token=uuid4()), state={}),
        "search_costs": TaskSearchCostsRequest(ref=ref, attempt=attempt, charges=[]),
    }

    await getattr(TaskControl(client, ref), write)(requests[write])

    assert len(attempts) == 2


@pytest.mark.asyncio
@pytest.mark.description("A retry-safe operation stops retrying once the retry budget is spent.")
async def test_retry_safe_operation_raises_after_retry_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(control_client.random, "uniform", lambda _low, _high: 0)
    monkeypatch.setattr(control_client, "RETRY_BUDGET_SECONDS", 0)
    attempts: list[str] = []
    client = _client([httpx.ReadTimeout("stalled"), httpx.Response(200, json={"ok": True})], attempts)

    with pytest.raises(httpx.ReadTimeout):
        await client.call("monitor_tasks", _Body(ok=True), _Body)

    assert len(attempts) == 1
