import json
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import cast

SEARCH_COST_PATH_ENV = "VALKYRIE_SEARCH_COST_PATH"
SEARCH_COST_MAX_BYTES = 1024 * 1024
SEARCH_COST_MAX_USD = Decimal(100)
_PROVIDER = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}")
_SOURCE_ID = re.compile(r"[\x21-\x7e]{1,256}")
SEARCH_USD_PER_CREDIT = {"tavily": Decimal("0.0043")}


@dataclass(frozen=True)
class SearchCharge:
    provider: str
    amount_usd: Decimal
    source_id: str | None = None
    credits: Decimal | None = None


def _charge(line: str) -> SearchCharge:
    row = json.loads(line, parse_float=Decimal, parse_int=Decimal)
    if not isinstance(row, dict) or row.keys() - {"provider", "amount_usd", "credits", "source_id"}:
        raise ValueError("unexpected search cost fields")
    provider, source_id = row.get("provider"), row.get("source_id")
    if not isinstance(provider, str) or not _PROVIDER.fullmatch(provider):
        raise ValueError("invalid provider")
    if source_id is not None and (not isinstance(source_id, str) or not _SOURCE_ID.fullmatch(source_id)):
        raise ValueError("invalid source_id")
    if "credits" in row:
        if "amount_usd" in row:
            raise ValueError("a line has credits or amount_usd, not both")
        return _credit_charge(provider, cast(object, row["credits"]), source_id)
    amount = row.get("amount_usd")
    try:
        amount_usd = Decimal(amount) if isinstance(amount, (str, Decimal)) else None
    except InvalidOperation:
        amount_usd = None
    return SearchCharge(provider=provider, amount_usd=_checked(amount_usd), source_id=source_id)


def _credit_charge(provider: str, credits: object, source_id: str | None) -> SearchCharge:
    rate = SEARCH_USD_PER_CREDIT.get(provider)
    if rate is None:
        raise ValueError(f"no price per credit for {provider}")
    if not isinstance(credits, Decimal) or not credits.is_finite() or not 0 <= credits <= SEARCH_COST_MAX_USD / rate:
        raise ValueError(f"credits must be a number from 0 to {SEARCH_COST_MAX_USD / rate}")
    return SearchCharge(provider=provider, amount_usd=_checked(credits * rate), source_id=source_id, credits=credits)


def _checked(amount_usd: Decimal | None) -> Decimal:
    if amount_usd is None or not amount_usd.is_finite() or not 0 <= amount_usd <= SEARCH_COST_MAX_USD:
        raise ValueError(f"amount_usd must be a decimal from 0 to {SEARCH_COST_MAX_USD}")
    return amount_usd


def parse_search_costs(content: str) -> tuple[list[SearchCharge], int]:
    charges: list[SearchCharge] = []
    invalid = 0
    for line in content.splitlines():
        if not line.strip():
            continue
        try:
            charges.append(_charge(line))
        except (ValueError, TypeError, RecursionError, InvalidOperation):
            invalid += 1
    return charges, invalid


def search_cost_source_id(attempt_id: str, step_name: str | None) -> str:
    return attempt_id if step_name is None else f"{attempt_id}:{step_name}"


def attempt_totals(charges: list[SearchCharge], attempt_id: str) -> list[SearchCharge]:
    by_source: dict[tuple[str, str], SearchCharge] = {}
    for charge in charges:
        if charge.source_id is None:
            key = (charge.provider, attempt_id if charge.credits is None else f"{attempt_id}:credits")
            by_source[key] = _add(by_source.get(key), charge)
        else:
            by_source.setdefault((charge.provider, charge.source_id), charge)
    return [
        SearchCharge(provider, charge.amount_usd, source_id, charge.credits)
        for (provider, source_id), charge in by_source.items()
    ]


def _add(total: SearchCharge | None, charge: SearchCharge) -> SearchCharge:
    if total is None:
        return charge
    credits = None if total.credits is None or charge.credits is None else total.credits + charge.credits
    return SearchCharge(charge.provider, total.amount_usd + charge.amount_usd, None, credits)
