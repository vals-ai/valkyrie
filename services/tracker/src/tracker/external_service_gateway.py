from collections.abc import Iterable, Sequence
from dataclasses import dataclass
import time

import httpx
from pydantic import BaseModel


class AccountingSnapshot(BaseModel):
    accounting_id: str
    cumulative_neutral_overhead_ms: int
    revision: int


class ScopedAccountingSnapshot(AccountingSnapshot):
    task_snapshot: AccountingSnapshot

    @property
    def step(self) -> str:
        return self.accounting_id.rpartition(".")[2]


class ExternalServiceGatewayClient:
    def __init__(
        self,
        base_url: str,
        control_token: str,
        timeout_seconds: float = 5.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        if not control_token:
            raise ValueError("Gateway control token is required")
        self.control_token = control_token
        self.timeout_seconds = timeout_seconds
        self._client = client

    async def read_counter(self, accounting_id: str) -> AccountingSnapshot:
        url = f"{self.base_url}/counters/{accounting_id}"
        headers = {"X-SSP-Control-Token": self.control_token}
        if self._client is not None:
            response = await self._client.get(url, headers=headers)
        else:
            async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
                response = await client.get(url, headers=headers)
        response.raise_for_status()
        return (ScopedAccountingSnapshot if "." in accounting_id else AccountingSnapshot).model_validate(
            response.json()
        )


@dataclass(frozen=True)
class GenerationAccountingSummary:
    accounting_id: str | None
    base_generation_allowance_seconds: float | None
    cumulative_time_credit_cap_seconds: float | None
    external_service_overhead_seconds: float | None
    external_service_credit_applied_seconds: float | None
    external_service_credit_revision: int | None
    generation_elapsed_seconds: float


@dataclass
class ExternalServiceDeadlineController:
    base_allowance_seconds: float | None
    credit_cap_seconds: float = 0.0
    client: ExternalServiceGatewayClient | None = None
    snapshot: AccountingSnapshot | None = None
    active_elapsed_seconds: float = 0.0
    active_since: float | None = None
    credit_frozen: bool = False
    baseline_overhead_ms: int = 0

    @property
    def accounting_id(self) -> str:
        if self.snapshot is None:
            raise ValueError("No gateway accounting counter is configured")
        return self.snapshot.accounting_id

    def overhead_seconds(self) -> float:
        if self.snapshot is None:
            return 0.0
        return max(self.snapshot.cumulative_neutral_overhead_ms - self.baseline_overhead_ms, 0) / 1000

    def applied_credit_seconds(self) -> float:
        return min(self.overhead_seconds(), self.credit_cap_seconds)

    def freeze_credit(self) -> None:
        self.credit_frozen = True

    def effective_allowance_seconds(self) -> float | None:
        if self.base_allowance_seconds is None:
            return None
        return self.base_allowance_seconds + self.applied_credit_seconds()

    def elapsed_seconds(self, now: float) -> float:
        return self.active_elapsed_seconds + (now - self.active_since if self.active_since is not None else 0.0)

    def deadline(self, now: float) -> float | None:
        allowance = self.effective_allowance_seconds()
        if allowance is None:
            return None
        start = now if self.active_since is None else self.active_since
        return start + allowance - self.active_elapsed_seconds

    def begin_generation(self, now: float | None = None) -> None:
        if self.active_since is not None:
            raise ValueError("Generation interval already active")
        self.active_since = time.monotonic() if now is None else now

    def end_generation(self, now: float) -> None:
        if self.active_since is None:
            raise ValueError("No generation interval is active")
        self.active_elapsed_seconds += now - self.active_since
        self.active_since = None

    def _accept(self, snapshot: AccountingSnapshot) -> AccountingSnapshot:
        if snapshot.accounting_id != self.accounting_id:
            raise ValueError("Gateway returned a counter for a different accounting ID")
        self.snapshot = snapshot
        return snapshot

    async def refresh(self) -> AccountingSnapshot:
        if self.credit_frozen:
            raise ValueError("Generation credit snapshot is frozen")
        if self.client is None:
            raise ValueError("No gateway accounting counter is configured")
        return self._accept(await self.client.read_counter(self.accounting_id))

    async def finalize_after_confirmed_stop(self, absence_confirmed_at: float) -> None:
        if self.active_since is not None:
            self.end_generation(absence_confirmed_at)
        if self.client is not None and not self.credit_frozen:
            await self.refresh()
            self.freeze_credit()

    def summary(self) -> GenerationAccountingSummary:
        observed = self.snapshot
        applied = self.applied_credit_seconds()
        return GenerationAccountingSummary(
            accounting_id=observed.accounting_id if observed is not None else None,
            base_generation_allowance_seconds=self.base_allowance_seconds,
            cumulative_time_credit_cap_seconds=self.credit_cap_seconds if observed is not None else None,
            external_service_overhead_seconds=self.overhead_seconds() if observed is not None else None,
            external_service_credit_applied_seconds=applied if observed is not None else None,
            external_service_credit_revision=observed.revision if observed is not None else None,
            generation_elapsed_seconds=self.active_elapsed_seconds,
        )


def _total(values: Iterable[float | None]) -> float | None:
    present = [value for value in values if value is not None]
    return sum(present) if present else None


def combine_accounting(
    summaries: Sequence[GenerationAccountingSummary],
    *,
    task_credit_cap_seconds: float | None,
    task_snapshot: AccountingSnapshot | None,
) -> GenerationAccountingSummary:
    revisions = [summary.external_service_credit_revision for summary in summaries]
    return GenerationAccountingSummary(
        accounting_id=(
            task_snapshot.accounting_id
            if task_snapshot is not None
            else next((summary.accounting_id for summary in reversed(summaries) if summary.accounting_id), None)
        ),
        base_generation_allowance_seconds=(
            None
            if any(summary.base_generation_allowance_seconds is None for summary in summaries)
            else _total(summary.base_generation_allowance_seconds for summary in summaries)
        ),
        cumulative_time_credit_cap_seconds=task_credit_cap_seconds,
        external_service_overhead_seconds=(
            task_snapshot.cumulative_neutral_overhead_ms / 1000
            if task_snapshot is not None
            else _total(summary.external_service_overhead_seconds for summary in summaries)
        ),
        external_service_credit_applied_seconds=_total(
            summary.external_service_credit_applied_seconds for summary in summaries
        ),
        external_service_credit_revision=(
            task_snapshot.revision
            if task_snapshot is not None
            else max((revision for revision in revisions if revision is not None), default=None)
        ),
        generation_elapsed_seconds=sum(summary.generation_elapsed_seconds for summary in summaries),
    )
