import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest

from tracker.clients.model_gateway import machine

RUN = UUID("66666666-7777-8888-9999-000000000000")
PROJECT = UUID("11111111-2222-3333-4444-555555555555")


class TestRunSums:
    @pytest.mark.description("Run sums without a project send no project ID, and each run carries its grading spend.")
    async def test_reads_grading_without_project(self, monkeypatch: pytest.MonkeyPatch) -> None:
        bodies: list[dict[str, Any]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            bodies.append(json.loads(request.content))
            runs = [{"run_id": run_id, "amount_usd": "3.5", "grading_usd": "0.5"} for run_id in bodies[-1]["run_ids"]]
            return httpx.Response(200, json={"runs": runs, "project_key": [], "through": "2026-11-19T17:45:00+00:00"})

        monkeypatch.setattr(
            machine,
            "gateway_client",
            lambda: httpx.AsyncClient(base_url="https://gateway.test", transport=httpx.MockTransport(handler)),
        )

        sums = await machine.run_sums([RUN], None)

        assert bodies[0]["project_id"] is None
        assert (sums.runs[0].amount_usd, sums.runs[0].grading_usd) == (Decimal("3.5"), Decimal("0.5"))
        assert sums.through == datetime(2026, 11, 19, 17, 45, tzinfo=UTC)

    @pytest.mark.description(
        "Run sums send at most eight 1,000-run batches at once and keep run order when batches finish out of order."
    )
    async def test_sends_batches_concurrently(self, monkeypatch: pytest.MonkeyPatch) -> None:
        run_ids = [uuid4() for _ in range(19500)]
        in_flight = 0
        peak = 0
        bodies: list[dict[str, Any]] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            nonlocal in_flight, peak
            body = json.loads(request.content)
            bodies.append(body)
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.02 / len(bodies))
            in_flight -= 1
            runs = [{"run_id": run_id, "amount_usd": "1"} for run_id in body["run_ids"]]
            return httpx.Response(200, json={"runs": runs, "project_key": [], "through": "2026-11-19T17:45:00+00:00"})

        monkeypatch.setattr(
            machine,
            "gateway_client",
            lambda: httpx.AsyncClient(base_url="https://gateway.test", transport=httpx.MockTransport(handler)),
        )

        sums = await machine.run_sums(run_ids, PROJECT)

        assert peak == 8
        assert sorted(len(body["run_ids"]) for body in bodies) == [500] + [1000] * 19
        assert [body["project_id"] for body in bodies if body["project_id"]] == [str(PROJECT)]
        assert [row.run_id for row in sums.runs] == run_ids

    @pytest.mark.description(
        "A failed run-sums batch stops the batches still waiting before the Gateway client closes."
    )
    async def test_failed_batch_cancels_the_rest(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sent = 0
        cancelled = 0

        async def handler(request: httpx.Request) -> httpx.Response:
            nonlocal sent, cancelled
            sent += 1
            if json.loads(request.content)["project_id"]:
                await asyncio.sleep(0.01)
                return httpx.Response(503)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled += 1
                raise
            return httpx.Response(200)

        monkeypatch.setattr(machine, "_RUN_SUMS_ATTEMPTS", 1)
        monkeypatch.setattr(
            machine,
            "gateway_client",
            lambda: httpx.AsyncClient(base_url="https://gateway.test", transport=httpx.MockTransport(handler)),
        )

        with pytest.raises(machine.GatewayUnavailableError):
            await machine.run_sums([uuid4() for _ in range(12000)], PROJECT)

        assert (cancelled, sent < 12) == (sent - 1, True)

    @pytest.mark.description("Transient 503 responses from run-sums are retried before failing.")
    async def test_retries_transient_503(self, monkeypatch: pytest.MonkeyPatch) -> None:
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                return httpx.Response(503)
            return httpx.Response(
                200,
                json={
                    "runs": [{"run_id": str(RUN), "amount_usd": "2.0"}],
                    "project_key": [],
                    "through": "2026-11-19T17:45:00+00:00",
                },
            )

        monkeypatch.setattr(machine, "_RUN_SUMS_RETRY_BASE_SECONDS", 0)
        monkeypatch.setattr(
            machine,
            "gateway_client",
            lambda: httpx.AsyncClient(base_url="https://gateway.test", transport=httpx.MockTransport(handler)),
        )

        sums = await machine.run_sums([RUN], None)

        assert attempts == 3
        assert sums.runs[0].amount_usd == Decimal("2.0")

    @pytest.mark.description("Read timeouts from run-sums are not retried past the caller deadline.")
    async def test_read_timeout_is_not_retried(self, monkeypatch: pytest.MonkeyPatch) -> None:
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            raise httpx.ReadTimeout("timed out")

        monkeypatch.setattr(machine, "_RUN_SUMS_RETRY_BASE_SECONDS", 0)
        monkeypatch.setattr(
            machine,
            "gateway_client",
            lambda: httpx.AsyncClient(base_url="https://gateway.test", transport=httpx.MockTransport(handler)),
        )

        with pytest.raises(machine.GatewayUnavailableError):
            await machine.run_sums([RUN], None)

        assert attempts == 1
