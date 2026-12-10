import pytest
from sqlalchemy import Column, String, table
from sqlalchemy.dialects import postgresql, sqlite

from tracker.repositories.fuzzy import fuzzy_column_match, fuzzy_matches, fuzzy_terms

_ITEMS = table("items", Column("name", String))


@pytest.mark.description("Fuzzy text matching supports substrings, ordered subsequences, and multi-word queries.")
def test_fuzzy_matches_subsequences_and_terms() -> None:
    assert fuzzy_terms("  term  2 ") == ["term", "2"]
    assert fuzzy_terms("research-proj") == ["research-proj"]
    assert fuzzy_matches("task_1", "task_1")
    assert not fuzzy_matches("taskA1", "task_1")
    assert fuzzy_matches("terminal-bench-2", "")
    assert fuzzy_matches("terminal-bench-2", "tb2")
    assert fuzzy_matches("terminal-bench-2", "term 2")
    assert not fuzzy_matches("terminal-bench-2", "z9")
    assert not fuzzy_matches("terminal-bench-2", "2term")


@pytest.mark.description("PostgreSQL fuzzy expressions compile to case-insensitive regex with escaped metacharacters.")
def test_fuzzy_column_match_postgresql_escapes_ere_metacharacters() -> None:
    compiled = fuzzy_column_match(_ITEMS.c.name, "a.b+c", dialect="postgresql").compile(dialect=postgresql.dialect())

    assert "~*" in str(compiled)
    assert list(compiled.params.values()) == [r"a.*\..*b.*\+.*c"]


@pytest.mark.description("SQLite fuzzy expressions escape LIKE wildcards and fall back to substring for long terms.")
def test_fuzzy_column_match_sqlite_escapes_like_and_caps_length() -> None:
    short_compiled = fuzzy_column_match(_ITEMS.c.name, "a_b%", dialect="sqlite").compile(dialect=sqlite.dialect())
    long_term = "a" * 40
    long_compiled = fuzzy_column_match(_ITEMS.c.name, long_term, dialect="sqlite").compile(dialect=sqlite.dialect())

    assert list(short_compiled.params.values()) == [r"%a%\_%b%\%%"]
    assert list(long_compiled.params.values()) == [long_term]
