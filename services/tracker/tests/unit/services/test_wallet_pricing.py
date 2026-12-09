from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest

import tracker.config as config_module
from tracker.database.models import RunCost
from tracker.repositories.cost import FinishedRun, InfrastructureFailure
from tracker.services.wallet import price
from tracker.services.wallet.price import (
    ModelCalls,
    Part,
    RunBill,
    RunInputs,
    RunModelSpend,
    billed_by_row,
    price_run,
    waived_attempts,
)

FINISHED = datetime(2026, 11, 2, 12, tzinfo=UTC)
TASK = UUID("0123456789abcdef0123456789abcdef")


@pytest.fixture
def markup(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(config_module, "BILLING_MARKUP_PERCENT", '{"sandboxes": 20, "model_calls": 20, "grading": 20}')
    price.markup.cache_clear()
    yield
    price.markup.cache_clear()


def _run(arguments: dict[str, Any] | None = None, finished_at: datetime = FINISHED) -> FinishedRun:
    contract = {"model": "claude-opus", "secrets": {}}
    return FinishedRun(
        uuid4(), "terminal-bench", finished_at - timedelta(hours=1), finished_at, arguments or {"contract": contract}
    )


def _attempt(task_row_id: UUID, started_at: datetime) -> str:
    return f"{task_row_id.hex}-{int(started_at.timestamp() * 1_000_000):x}"


def _row(cost_type: str, amount_usd: float, attempt_id: str | None = None, resource: str | None = None) -> RunCost:
    return RunCost(
        benchmark_id=uuid4(),
        cost_type=cost_type,
        provider="modal",
        amount_usd=amount_usd,
        attempt_id=attempt_id,
        resource=resource,
    )


def _inputs(
    rows: list[RunCost],
    *,
    waived: frozenset[str] = frozenset(),
    own_sandbox_account: bool = False,
    model_spend: RunModelSpend | None = None,
    model_calls: ModelCalls = ModelCalls.NOT_TRACKED,
) -> RunInputs:
    return RunInputs(
        finished=_run(),
        cost_rows=rows,
        waived_attempts=waived,
        own_sandbox_account=own_sandbox_account,
        model_spend=model_spend,
        model_calls=model_calls,
    )


@pytest.mark.usefixtures("markup")
class TestPriceRun:
    @pytest.mark.description(
        "A run's bill waives attempts lost to Vals' infrastructure and marks up what is left, per part.\n"
        "\n"
        "Test cases:\n"
        "- Sandboxes cost $14.00, of which a $3.00 waived attempt is Vals', so $11.00 is billed at $13.20.\n"
        "- Agent model calls of $25.00 bill at $30.00 and grading of $2.00 bills at $2.40."
    )
    def test_waives_infrastructure_attempts_and_adds_markup(self) -> None:
        lost = _attempt(TASK, FINISHED - timedelta(hours=2))
        rows = [_row("sandbox", 9.0), _row("sandbox", 2.0), _row("sandbox", 3.0, lost)]
        spend = RunModelSpend(total_usd=Decimal("27"), grading_usd=Decimal("2"))

        bill = price_run(_inputs(rows, waived=frozenset({lost}), model_spend=spend, model_calls=ModelCalls.TRACKED))

        assert {part: cost.billed_usd(part) for part, cost in bill.parts.items()} == {
            Part.SANDBOXES: Decimal("13.20"),
            Part.MODEL_CALLS: Decimal("30.00"),
            Part.GRADING: Decimal("2.40"),
        }
        assert bill.billed_usd == Decimal("45.60")

    @pytest.mark.description(
        "Parts that each cost less than half a cent keep their exact amount instead of rounding to $0."
    )
    def test_sub_cent_parts_are_not_rounded_away(self) -> None:
        rows = [
            _row("sandbox", 0.004, resource="cpu"),
            _row("sandbox", 0.004, resource="memory"),
            _row("search", 0.004),
        ]

        bill = price_run(_inputs(rows))

        assert bill.billed_by_part == {Part.SANDBOXES: Decimal("0.0096"), Part.SEARCH: Decimal("0.004")}
        assert bill.billed_usd == Decimal("0.0136")

    @pytest.mark.description("Sandboxes on the customer's own provider account count as paid by the customer.")
    def test_own_sandbox_account_is_not_billed(self) -> None:
        bill = price_run(_inputs([_row("sandbox", 5.0), _row("search", 1.5)], own_sandbox_account=True))

        assert bill.parts[Part.SANDBOXES].customer_account_usd == Decimal("5")
        assert bill.billed_usd == Decimal("1.50")

    @pytest.mark.description(
        "Each cost row bills its own share of the run's charge.\n"
        "\n"
        "Test cases:\n"
        "- A $9.00 sandbox row bills at $10.80 and a $1.50 search row bills at cost.\n"
        "- A row from a waived attempt bills $0.\n"
        "- A sandbox row on the customer's own provider account bills $0."
    )
    def test_billed_by_row(self) -> None:
        lost = _attempt(TASK, FINISHED - timedelta(hours=2))
        sandbox, search, waived = _row("sandbox", 9.0), _row("search", 1.5), _row("sandbox", 3.0, lost)
        own = _row("sandbox", 5.0)

        billed = billed_by_row(_inputs([sandbox, search, waived], waived=frozenset({lost})))

        assert billed == {sandbox.id: Decimal("10.80"), search.id: Decimal("1.50"), waived.id: Decimal(0)}
        assert billed_by_row(_inputs([own], own_sandbox_account=True)) == {own.id: Decimal(0)}

    @pytest.mark.description("A cost a benchmark service reported bills as its own part, and a NaN cost fails the run.")
    def test_reported_cost_and_nan(self) -> None:
        bill = price_run(_inputs([_row("gpu_hours", 1.0), _row("sandbox", 2.0)]))

        assert bill.parts[Part.SERVICE].cost_usd == Decimal(1)
        assert bill.billed_usd == Decimal("3.40")
        with pytest.raises(ValueError, match="nan"):
            price_run(_inputs([_row("sandbox", float("nan"))]))


@pytest.mark.description(
    "Billing reads only the contract fields it needs, so stored arguments of any shape still price."
)
def test_legacy_arguments_still_price() -> None:
    run = _run({"contract": "not a mapping", "removed_field": 1})

    bill = RunBill(run=run, charges={}, model_calls=ModelCalls.NOT_TRACKED)

    assert bill.title() == "terminal-bench"
    assert not price.uses_gateway(run.arguments)


@pytest.mark.description("A markup setting that isn't a JSON map of part names to finite numbers raises a clear error.")
@pytest.mark.parametrize("setting", ["{bad", "5", '{"model calls": 10}', '{"search": "abc"}', '{"search": "NaN"}'])
def test_bad_markup_raises_on_use(monkeypatch: pytest.MonkeyPatch, setting: str) -> None:
    monkeypatch.setattr(config_module, "BILLING_MARKUP_PERCENT", setting)
    price.markup.cache_clear()

    with pytest.raises(ValueError, match="BILLING_MARKUP_PERCENT"):
        price.markup()

    price.markup.cache_clear()


@pytest.mark.description(
    "An infrastructure failure waives the attempt it recorded, or for older rows the latest priced attempt before it."
)
def test_waived_attempts() -> None:
    failed_at = FINISHED - timedelta(hours=1)
    first, second = _attempt(TASK, failed_at - timedelta(hours=2)), _attempt(TASK, failed_at - timedelta(minutes=5))
    unpriced = _attempt(TASK, failed_at - timedelta(minutes=1))
    recorded_failure = InfrastructureFailure(run_id=uuid4(), task_row_id=TASK, failed_at=failed_at, attempt_id=unpriced)
    older_failure = InfrastructureFailure(run_id=uuid4(), task_row_id=TASK, failed_at=failed_at, attempt_id=None)

    recorded = waived_attempts([recorded_failure], [first, second])
    inferred = waived_attempts([older_failure], [first, second])

    assert (recorded, inferred) == (frozenset({unpriced}), frozenset({second}))
