from decimal import Decimal

import pytest

from tracker.search_cost import SearchCharge, attempt_totals, parse_search_costs


@pytest.mark.description("Each valid report line becomes a charge, and each invalid line is counted instead of priced.")
def test_parse_keeps_valid_lines_and_counts_invalid_ones() -> None:
    content = "\n".join(
        [
            '{"provider": "tavily", "amount_usd": "0.016", "source_id": "req-1"}',
            '{"provider": "exa", "amount_usd": 0.007}',
            "",
            '{"provider": "exa", "amount_usd": "-1"}',
            '{"provider": "exa", "amount_usd": "NaN"}',
            '{"provider": "exa", "amount_usd": "1e400"}',
            '{"provider": "exa", "amount_usd": "100.01"}',
            '{"provider": "exa"}',
            '{"provider": "Tavily", "amount_usd": "1"}',
            '{"provider": "exa", "amount_usd": "1", "model": "x"}',
            "not json",
            "[" * 100_000 + "]" * 100_000,
        ]
    )

    charges, invalid = parse_search_costs(content)

    assert charges == [
        SearchCharge("tavily", Decimal("0.016"), "req-1"),
        SearchCharge("exa", Decimal("0.007")),
    ]
    assert invalid == 9


@pytest.mark.description(
    "Charges without a request id are summed per provider under the attempt id, and a repeated id counts once."
)
def test_attempt_totals_groups_unidentified_charges_by_attempt() -> None:
    charges = [
        SearchCharge("exa", Decimal("0.007")),
        SearchCharge("tavily", Decimal("0.016"), "req-1"),
        SearchCharge("exa", Decimal("0.005")),
        SearchCharge("tavily", Decimal("0.016"), "req-1"),
        SearchCharge("tavily", Decimal("0.008")),
    ]

    assert attempt_totals(charges, "task:attempt") == [
        SearchCharge("exa", Decimal("0.012"), "task:attempt"),
        SearchCharge("tavily", Decimal("0.016"), "req-1"),
        SearchCharge("tavily", Decimal("0.008"), "task:attempt"),
    ]


@pytest.mark.description("A credits line is priced at the configured rate per credit and keeps its credit count.")
def test_parse_prices_credits_at_the_configured_rate() -> None:
    content = "\n".join(
        [
            '{"provider": "tavily", "credits": 2, "source_id": "req-1"}',
            '{"provider": "tavily", "credits": 0}',
            '{"provider": "tavily", "credits": -1}',
            '{"provider": "tavily", "credits": "2"}',
            '{"provider": "tavily", "credits": true}',
            '{"provider": "tavily", "credits": 1e400}',
            '{"provider": "tavily", "credits": 1e1000010}',
            '{"provider": "tavily", "credits": 1e9999999999999999999}',
            '{"provider": "tavily", "credits": 23256}',
            '{"provider": "exa", "credits": 1}',
            '{"provider": "tavily", "credits": 1, "amount_usd": "0.0043"}',
        ]
    )

    charges, invalid = parse_search_costs(content)

    assert charges == [
        SearchCharge("tavily", Decimal("0.0086"), "req-1", Decimal(2)),
        SearchCharge("tavily", Decimal("0"), None, Decimal(0)),
    ]
    assert invalid == 9


@pytest.mark.description(
    "Unidentified credit charges sum their credits per attempt, apart from the same provider's amount-only charges."
)
def test_attempt_totals_sums_credits_apart_from_amounts() -> None:
    charges = [
        SearchCharge("tavily", Decimal("0.0043"), None, Decimal(1)),
        SearchCharge("tavily", Decimal("0.016")),
        SearchCharge("tavily", Decimal("0.0086"), None, Decimal(2)),
    ]

    assert attempt_totals(charges, "task:attempt") == [
        SearchCharge("tavily", Decimal("0.0129"), "task:attempt:credits", Decimal(3)),
        SearchCharge("tavily", Decimal("0.016"), "task:attempt"),
    ]
