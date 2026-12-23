import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any, cast

import pytest
from benchmark_service import ImageSource, SandboxProvider, SandboxSource
from benchmark_service.sandbox import (
    Checkpoint,
    CheckpointKind,
    Sandbox,
    SandboxCapabilities,
    SandboxError,
    SandboxRejectedError,
)

from tracker.services.checkpoints.capture import (
    CheckpointPolicy,
    KeptCheckpoint,
    RecordCheckpoint,
    capture_delay,
    checkpoint_name,
    checkpoint_triggers,
    keep_checkpoints,
)
from tracker.services.checkpoints.triggers import CheckpointTrigger, TimerTrigger, merged_signals

POLICY = CheckpointPolicy(interval_seconds=0.01, retain=2, cooldown_seconds=0)


@dataclass
class FakeSandbox:
    id: str = "sbx-1"
    failures: list[BaseException] = field(default_factory=list)
    names: list[str] = field(default_factory=list)

    async def checkpoint(self, kind: CheckpointKind, name: str) -> Checkpoint:
        if self.failures:
            raise self.failures.pop(0)
        self.names.append(name)
        return Checkpoint(provider="daytona_v2", kind=kind, ref=f"snap-{len(self.names)}")


@dataclass
class FakeProvider:
    kinds: frozenset[CheckpointKind] = frozenset(CheckpointKind)

    @property
    def capabilities(self) -> SandboxCapabilities:
        return SandboxCapabilities(checkpoints=self.kinds)


@dataclass
class Signals:
    reasons: list[str]

    async def signals(self) -> AsyncGenerator[str]:
        for reason in self.reasons:
            yield reason
        await asyncio.Event().wait()


@dataclass
class Records:
    refs: list[str] = field(default_factory=list)

    async def __call__(self, kept: KeptCheckpoint) -> None:
        self.refs.append(kept.checkpoint.ref)


async def run_keeper(
    sandbox: FakeSandbox, reasons: list[str], record: RecordCheckpoint, policy: CheckpointPolicy = POLICY
) -> None:
    async with keep_checkpoints(
        cast(Sandbox, cast(Any, sandbox)),
        attempt_id="attempt/1",
        policy=policy,
        triggers=[Signals(reasons)],
        record=record,
    ):
        await asyncio.sleep(0.05)


class TestKeepCheckpoints:
    @pytest.mark.description("Each signal records one checkpoint, and separate agent stages never reuse a name.")
    async def test_records_each_checkpoint_under_a_unique_name(self) -> None:
        sandbox, records = FakeSandbox(), Records()

        await run_keeper(sandbox, ["timer", "timer"], records)
        await run_keeper(sandbox, ["timer"], records)

        assert records.refs == ["snap-1", "snap-2", "snap-3"]
        assert len(set(sandbox.names)) == 3

    @pytest.mark.description("A provider refusal stops further checkpoints for the attempt without failing the agent.")
    async def test_refusal_stops_capturing(self) -> None:
        sandbox, records = FakeSandbox(failures=[SandboxRejectedError("cold-booted image")]), Records()

        await run_keeper(sandbox, ["timer", "timer"], records)

        assert records.refs == []

    @pytest.mark.description("Checkpoints resume after a run of transient failures, however long.")
    async def test_capturing_resumes_after_repeated_failures(self) -> None:
        sandbox, records = FakeSandbox(failures=[SandboxError("busy")] * 5), Records()

        await run_keeper(sandbox, ["timer"] * 6, records)

        assert records.refs == ["snap-1"]

    @pytest.mark.description("Each failure doubles the wait before the next capture, up to 15 minutes.")
    def test_failures_back_off(self) -> None:
        assert [capture_delay(60, failures) for failures in (0, 1, 2, 5, 5000)] == [60, 120, 240, 900, 900]
        assert capture_delay(1800, 3) == 1800

    @pytest.mark.description("Signals that arrive within the cooldown of the last checkpoint are ignored.")
    async def test_cooldown_skips_close_signals(self) -> None:
        sandbox, records = FakeSandbox(), Records()

        await run_keeper(
            sandbox,
            ["timer", "event"],
            records,
            CheckpointPolicy(interval_seconds=1, retain=2, cooldown_seconds=60),
        )

        assert records.refs == ["snap-1"]

    @pytest.mark.description("A failed checkpoint record is contained, and the next signal still takes a checkpoint.")
    async def test_record_failure_is_contained(self) -> None:
        sandbox, attempted = FakeSandbox(), list[str]()

        async def failing(kept: KeptCheckpoint) -> None:
            attempted.append(kept.checkpoint.ref)
            raise RuntimeError("control unavailable")

        await run_keeper(sandbox, ["timer", "timer"], failing)

        assert attempted == ["snap-1", "snap-2"]


class TestCheckpointTriggers:
    @pytest.mark.description(
        "The timer runs only when enabled, on a Vals account, for a sandbox that can take memory checkpoints."
    )
    def test_eligibility(self) -> None:
        image = ImageSource(image="python:3.12-slim")
        files = Checkpoint(provider="daytona_v2", kind=CheckpointKind.FILES, ref="img-1")
        provider = cast(SandboxProvider, cast(Any, FakeProvider()))
        files_only = cast(SandboxProvider, cast(Any, FakeProvider(kinds=frozenset({CheckpointKind.FILES}))))

        def triggers(
            policy: CheckpointPolicy = POLICY,
            candidate: SandboxProvider | None = provider,
            source: SandboxSource = image,
            customer_account: bool = False,
        ) -> list[CheckpointTrigger]:
            return checkpoint_triggers(policy, candidate, source, customer_account=customer_account)

        assert triggers() == [TimerTrigger(0.01)]
        assert triggers(policy=CheckpointPolicy(0, 2, 0)) == []
        assert triggers(candidate=None) == []
        assert triggers(candidate=files_only) == []
        assert triggers(source=files) == []
        assert triggers(customer_account=True) == []

    @pytest.mark.description("Checkpoint names keep only characters Daytona accepts and stay within 128 characters.")
    def test_checkpoint_name_is_provider_safe(self) -> None:
        assert checkpoint_name("ab/cd:ef", 3) == "valkyrie-ab-cd-ef-3"
        assert len(checkpoint_name("x" * 300, 1)) == 128


class TestMergedSignals:
    @pytest.mark.description("Signals from several triggers arrive on one stream in the order they fire.")
    async def test_merges_sources(self) -> None:
        stream = merged_signals([Signals(["timer"]), Signals(["tool_result"])])

        received = {await anext(stream), await anext(stream)}
        await stream.aclose()

        assert received == {"timer", "tool_result"}
