import json
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from functools import cache
from typing import Any, NamedTuple, cast
from uuid import UUID

from tracker import config
from tracker.database.models import Org, RunCost
from tracker.repositories.cost import SANDBOX_COST_TYPE, SEARCH_COST_TYPE, FinishedRun, InfrastructureFailure
from tracker.secret_access import resolve_secret_name, tenant_secret_prefix
from tracker.services.costs import as_utc

GATEWAY_SECRETS = ("MODEL_GATEWAY_URL", "MODEL_GATEWAY_API_KEY")
_NAME_LIMIT = 120
_ZERO = Decimal(0)


class Part(StrEnum):
    SANDBOXES = "sandboxes"
    SEARCH = "search"
    SERVICE = "service"
    MODEL_CALLS = "model_calls"
    GRADING = "grading"


PART_LABELS = {
    Part.SANDBOXES: "sandboxes",
    Part.SEARCH: "search",
    Part.SERVICE: "benchmark service",
    Part.MODEL_CALLS: "model calls",
    Part.GRADING: "grading",
}
RESOURCE_LABELS = {"cpu": "CPU", "gpu": "GPU"}


class ModelCalls(StrEnum):
    TRACKED = "tracked"
    NOT_TRACKED = "not_tracked"
    NOT_SPLIT_BY_ATTEMPT = "not_split_by_attempt"
    UNAVAILABLE = "unavailable"


@cache
def markup() -> dict[Part, Decimal]:
    try:
        percents = json.loads(config.BILLING_MARKUP_PERCENT)
        rates = {Part(part): Decimal(str(percent)) / 100 for part, percent in percents.items()}
    except (ValueError, AttributeError, TypeError, InvalidOperation) as error:
        raise ValueError(
            f"BILLING_MARKUP_PERCENT must be a JSON object of {[part.value for part in Part]} to percents"
        ) from error
    if not all(rate.is_finite() for rate in rates.values()):
        raise ValueError("BILLING_MARKUP_PERCENT values must be finite numbers")
    return rates


class Charge(NamedTuple):
    part: Part
    resource: str | None = None

    @classmethod
    def from_key(cls, key: str) -> "Charge":
        part, _, resource = key.partition(":")
        return cls(Part(part), resource or None)

    @property
    def key(self) -> str:
        return self.part.value if self.resource is None else f"{self.part.value}:{self.resource}"

    @property
    def label(self) -> str:
        if self.resource is None:
            return PART_LABELS[self.part]
        return f"sandbox {RESOURCE_LABELS.get(self.resource, self.resource)}"

    @property
    def order(self) -> tuple[int, str]:
        return list(Part).index(self.part), self.resource or ""


def charge(part: Part, cost_usd: Decimal) -> Decimal:
    return cost_usd * (1 + markup().get(part, _ZERO))


@dataclass(frozen=True)
class RunModelSpend:
    total_usd: Decimal
    grading_usd: Decimal

    @property
    def agent_usd(self) -> Decimal:
        return self.total_usd - self.grading_usd


@dataclass(frozen=True)
class PartCost:
    cost_usd: Decimal = _ZERO
    customer_account_usd: Decimal = _ZERO
    vals_usd: Decimal = _ZERO

    @property
    def owed_usd(self) -> Decimal:
        return self.cost_usd - self.customer_account_usd - self.vals_usd

    def billed_usd(self, part: Part) -> Decimal:
        return charge(part, self.owed_usd)

    def __add__(self, other: "PartCost") -> "PartCost":
        return PartCost(
            self.cost_usd + other.cost_usd,
            self.customer_account_usd + other.customer_account_usd,
            self.vals_usd + other.vals_usd,
        )


def _contract(arguments: Mapping[str, Any]) -> Mapping[str, Any]:
    contract = arguments.get("contract")
    return cast(Mapping[str, Any], contract) if isinstance(contract, Mapping) else {}


def agent_model(run: FinishedRun) -> str | None:
    model = _contract(run.arguments).get("model")
    return model if isinstance(model, str) else None


def uses_gateway(arguments: Mapping[str, Any]) -> bool:
    secrets = _contract(arguments).get("secrets")
    return isinstance(secrets, Mapping) and all(name in secrets for name in GATEWAY_SECRETS)


def runs_on_own_sandbox_account(arguments: Mapping[str, Any], org: Org) -> bool:
    if arguments.get("uses_default_sandbox_provider") is True:
        return False
    secret_name = arguments.get("sandbox_provider_secret_name")
    if not isinstance(secret_name, str) or config.is_default_sandbox_provider_secret(secret_name):
        return False
    resolved = resolve_secret_name(secret_name, org_id=org.id, org_name=org.name, auth_required=config.AUTH_REQUIRED)
    return resolved.startswith(tenant_secret_prefix(org.id))


def runs_on_own_keys(arguments: Mapping[str, Any], org: Org) -> bool:
    return not uses_gateway(arguments) and runs_on_own_sandbox_account(arguments, org)


@dataclass(frozen=True)
class RunBill:
    run: FinishedRun
    charges: Mapping[Charge, PartCost]
    model_calls: ModelCalls

    @property
    def parts(self) -> dict[Part, PartCost]:
        parts: defaultdict[Part, PartCost] = defaultdict(PartCost)
        for line, cost in self.charges.items():
            parts[line.part] += cost
        return {part: parts[part] for part in Part if part in parts}

    @property
    def finished_at(self) -> datetime | None:
        return None if self.run.finished_at is None else as_utc(self.run.finished_at)

    @property
    def billed_by_part(self) -> dict[Part, Decimal]:
        billed: defaultdict[Part, Decimal] = defaultdict(Decimal)
        for line, cost in self.charges.items():
            billed[line.part] += cost.billed_usd(line.part)
        return dict(billed)

    @property
    def billed_usd(self) -> Decimal:
        return sum(self.billed_by_part.values(), _ZERO)

    def title(self) -> str:
        model = agent_model(self.run)
        return (self.run.name + (f", {model.rpartition('/')[2]}" if model else ""))[:_NAME_LIMIT]


@dataclass(frozen=True)
class RunInputs:
    finished: FinishedRun
    cost_rows: Sequence[RunCost]
    waived_attempts: frozenset[str]
    own_sandbox_account: bool
    model_spend: RunModelSpend | None
    model_calls: ModelCalls


def part_of(cost_type: str) -> Part:
    if cost_type == SEARCH_COST_TYPE:
        return Part.SEARCH
    if cost_type == SANDBOX_COST_TYPE:
        return Part.SANDBOXES
    return Part.SERVICE


def _latest_attempt_before(failure: InfrastructureFailure, attempts: set[str]) -> str | None:
    prefix = f"{failure.task_row_id.hex}-"
    failed_micros = int(as_utc(failure.failed_at).timestamp() * 1_000_000)
    latest: tuple[int, str | None] = (-1, None)
    for attempt_id in attempts:
        if not attempt_id.startswith(prefix):
            continue
        suffix = attempt_id[len(prefix) :]
        if not re.fullmatch("[0-9a-f]{1,15}", suffix):
            continue
        micros = int(suffix, 16)
        if latest[0] < micros <= failed_micros:
            latest = micros, attempt_id
    return latest[1]


def waived_attempts(failures: Iterable[InfrastructureFailure], attempt_ids: Iterable[str]) -> frozenset[str]:
    attempts = set(attempt_ids)
    waived = {failure.attempt_id or _latest_attempt_before(failure, attempts) for failure in failures}
    return frozenset(attempt_id for attempt_id in waived if attempt_id is not None)


def _charge_of(row: RunCost) -> Charge:
    part = part_of(row.cost_type)
    return Charge(part, row.resource if part is Part.SANDBOXES else None)


def _row_cost(row: RunCost, part: Part, inputs: RunInputs) -> PartCost:
    amount = Decimal(str(row.amount_usd))
    if not amount.is_finite():
        raise ValueError(f"Run cost {row.id} has amount {row.amount_usd}")
    if row.attempt_id in inputs.waived_attempts:
        return PartCost(cost_usd=amount, vals_usd=amount)
    if inputs.own_sandbox_account and part is Part.SANDBOXES:
        return PartCost(cost_usd=amount, customer_account_usd=amount)
    return PartCost(cost_usd=amount)


def billed_by_row(inputs: RunInputs) -> dict[UUID, Decimal]:
    return {
        row.id: _row_cost(row, part, inputs).billed_usd(part)
        for row in inputs.cost_rows
        for part in [part_of(row.cost_type)]
    }


def price_run(inputs: RunInputs) -> RunBill:
    charges: defaultdict[Charge, PartCost] = defaultdict(PartCost)
    for row in inputs.cost_rows:
        line = _charge_of(row)
        charges[line] += _row_cost(row, line.part, inputs)
    if inputs.model_spend is not None:
        charges[Charge(Part.MODEL_CALLS)] += PartCost(cost_usd=inputs.model_spend.agent_usd)
        charges[Charge(Part.GRADING)] += PartCost(cost_usd=inputs.model_spend.grading_usd)
    return RunBill(
        run=inputs.finished,
        charges={line: charges[line] for line in sorted(charges, key=lambda line: line.order)},
        model_calls=inputs.model_calls,
    )
