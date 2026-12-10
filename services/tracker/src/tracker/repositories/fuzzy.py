from collections.abc import Sequence
from typing import Any

from sqlalchemy import func
from sqlmodel import Session

_ERE_SPECIAL = frozenset(r"\.^$*+?()[]{}|")
_LIKE_SPECIAL = frozenset(r"\%_")
_SQLITE_MAX_SUBSEQUENCE_LEN = 32


def session_dialect(session: Session) -> str:
    return session.get_bind().dialect.name


def fuzzy_terms(query: str | None) -> list[str]:
    return (query or "").strip().split()


def fuzzy_matches_term(text: str, term: str) -> bool:
    haystack = text.casefold()
    needle = term.casefold()
    if needle in haystack:
        return True
    cursor = -1
    for char in needle:
        cursor = haystack.find(char, cursor + 1)
        if cursor < 0:
            return False
    return True


def fuzzy_matches(text: str, query: str | None) -> bool:
    return all(fuzzy_matches_term(text, term) for term in fuzzy_terms(query))


def fuzzy_column_match(column: Any, term: str, *, dialect: str) -> Any:
    if dialect == "postgresql":
        return column.op("~*")(".*".join(f"\\{char}" if char in _ERE_SPECIAL else char for char in term))
    if len(term) > _SQLITE_MAX_SUBSEQUENCE_LEN:
        return column.icontains(term, autoescape=True)
    return column.ilike(
        "%" + "%".join(f"\\{char}" if char in _LIKE_SPECIAL else char for char in term) + "%",
        escape="\\",
    )


def fuzzy_any_column_match(columns: Sequence[Any], term: str, *, dialect: str) -> Any:
    if len(columns) == 1:
        return fuzzy_column_match(columns[0], term, dialect=dialect)
    combined = func.coalesce(columns[0], "")
    for column in columns[1:]:
        combined = combined.concat(" ").concat(func.coalesce(column, ""))
    return fuzzy_column_match(combined, term, dialect=dialect)
