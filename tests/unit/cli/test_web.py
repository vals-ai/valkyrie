from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
from click.testing import CliRunner

from valkyrie.cli.run.fetch import show
from valkyrie.cli.web import dataset_url, group_url, open_web_url, platform_url, resolve_organization, run_url


@pytest.mark.parametrize(
    ("tracker_url", "expected"),
    [
        ("https://benchmark-tracker-prod.vals.ai", "https://valkyrie.vals.ai"),
        ("https://api.valkyrie.vals.ai/tracker", "https://valkyrie.vals.ai"),
        ("https://benchmark-tracker-dev.vals.ai", "https://dev.valkyrie.vals.ai"),
        ("https://api.dev.valkyrie.vals.ai/tracker", "https://dev.valkyrie.vals.ai"),
        ("https://benchmark-tracker.vals.ai", "https://bench.valkyrie.vals.ai"),
        ("https://api.bench.valkyrie.vals.ai/tracker", "https://bench.valkyrie.vals.ai"),
        ("http://localhost:8000", None),
    ],
)
@pytest.mark.description("Hosted tracker hosts and API aliases resolve to their platform web UI origins.")
def test_platform_url_mapping(monkeypatch: pytest.MonkeyPatch, tracker_url: str, expected: str | None) -> None:
    monkeypatch.delenv("VALKYRIE_WEB_URL", raising=False)
    assert platform_url(tracker_url) == expected


@pytest.mark.description(
    "Web links include the organization segment on hosted trackers and omit links when no organization is known."
)
def test_web_url_builders_and_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("VALKYRIE_WEB_URL", raising=False)
    monkeypatch.delenv("VALKYRIE_ORGANIZATION", raising=False)
    monkeypatch.delenv("VALKYRIE_API_KEY", raising=False)
    run_id = uuid4()
    group_id = uuid4()
    tracker = "https://api.dev.valkyrie.vals.ai/tracker"

    with patch("valkyrie.sdk.LoginSession.load", return_value=None):
        assert run_url(run_id, tracker_url=tracker) is None
        assert group_url(group_id, tracker_url=tracker) is None
        assert dataset_url("swe-bench", "verified", version=2, tracker_url=tracker) is None

    assert run_url(run_id, tracker_url=tracker, organization="vals-ai") == (
        f"https://dev.valkyrie.vals.ai/vals-ai/runs/{run_id}"
    )
    assert run_url(run_id, group_id=group_id, tracker_url=tracker, organization="vals-ai") == (
        f"https://dev.valkyrie.vals.ai/vals-ai/runs/groups/{group_id}/runs/{run_id}"
    )
    assert group_url(group_id, tracker_url=tracker, organization="vals-ai") == (
        f"https://dev.valkyrie.vals.ai/vals-ai/runs/groups/{group_id}"
    )
    assert dataset_url("swe-bench", "verified", version=2, tracker_url=tracker, organization="vals-ai") == (
        "https://dev.valkyrie.vals.ai/vals-ai/benchmarks/swe-bench/verified?version=2"
    )

    monkeypatch.setenv("VALKYRIE_WEB_URL", "https://custom.example/")
    with patch("valkyrie.sdk.LoginSession.load", return_value=None):
        assert run_url(run_id, tracker_url="http://localhost:8000") == f"https://custom.example/runs/{run_id}"

    monkeypatch.setenv("VALKYRIE_WEB_URL", "https://dev.valkyrie.vals.ai/vals-ai/")
    assert run_url(run_id, tracker_url=tracker, organization="vals-ai") == (
        f"https://dev.valkyrie.vals.ai/vals-ai/runs/{run_id}"
    )


@pytest.mark.asyncio
@pytest.mark.description("resolve_organization reads the saved login tenant first and falls back to account identity.")
async def test_resolve_organization_sources(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("VALKYRIE_WEB_URL", raising=False)
    monkeypatch.delenv("VALKYRIE_ORGANIZATION", raising=False)
    monkeypatch.delenv("VALKYRIE_API_KEY", raising=False)
    tracker = "https://api.dev.valkyrie.vals.ai/tracker"

    client = SimpleNamespace(
        account=SimpleNamespace(identity=AsyncMock(return_value=SimpleNamespace(organization="api-org")))
    )
    with patch("valkyrie.sdk.LoginSession.load", return_value=SimpleNamespace(tenant="login-org")):
        assert await resolve_organization(client, tracker_url=tracker) == "login-org"  # type: ignore[arg-type]
    client.account.identity.assert_not_awaited()

    monkeypatch.setenv("VALKYRIE_API_KEY", "test-key")
    assert await resolve_organization(client, tracker_url=tracker) == "api-org"  # type: ignore[arg-type]
    client.account.identity.assert_awaited_once()


@pytest.mark.description("open_web_url launches the browser for a known URL and warns when no URL is available.")
def test_open_web_url(capsys: pytest.CaptureFixture[str]) -> None:
    with patch("valkyrie.cli.web.click.launch") as launch:
        open_web_url("https://valkyrie.vals.ai/vals-ai/runs/123")
        launch.assert_called_once_with("https://valkyrie.vals.ai/vals-ai/runs/123")

    with patch("valkyrie.cli.web.click.launch") as launch:
        open_web_url(None)
        launch.assert_not_called()
    assert "VALKYRIE_WEB_URL" in capsys.readouterr().err


@pytest.mark.description("valkyrie run show rejects --open when multiple run IDs are passed.")
def test_run_show_open_rejects_multiple_runs() -> None:
    result = CliRunner().invoke(show, [str(uuid4()), str(uuid4()), "--open"])
    assert result.exit_code != 0
    assert "--open require one run" in result.output
