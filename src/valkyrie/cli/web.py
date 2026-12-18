from __future__ import annotations

import os
from typing import TYPE_CHECKING
from urllib.parse import quote, urlsplit
from uuid import UUID

import click

from valkyrie.cli.display import warn

if TYPE_CHECKING:
    from valkyrie.sdk import ValkyrieClient

_TRACKER_WEB_URLS: dict[str, str] = {
    "benchmark-tracker-prod.vals.ai": "https://valkyrie.vals.ai",
    "api.valkyrie.vals.ai": "https://valkyrie.vals.ai",
    "benchmark-tracker-dev.vals.ai": "https://dev.valkyrie.vals.ai",
    "api.dev.valkyrie.vals.ai": "https://dev.valkyrie.vals.ai",
    "benchmark-tracker.vals.ai": "https://bench.valkyrie.vals.ai",
    "api.bench.valkyrie.vals.ai": "https://bench.valkyrie.vals.ai",
}


def _configured_tracker_url(tracker_url: str | None) -> str:
    if tracker_url is not None:
        return tracker_url
    from valkyrie.sdk import ValkyrieConfig

    return ValkyrieConfig().url


def _configured_web_url() -> str:
    return os.environ.get("VALKYRIE_WEB_URL", "").strip().rstrip("/")


def platform_url(tracker_url: str | None = None) -> str | None:
    if configured := _configured_web_url():
        return configured
    return _TRACKER_WEB_URLS.get((urlsplit(_configured_tracker_url(tracker_url)).hostname or "").lower())


def _saved_organization(tracker_url: str) -> str | None:
    if configured := os.environ.get("VALKYRIE_ORGANIZATION", "").strip():
        return configured
    if os.environ.get("VALKYRIE_API_KEY", "").strip():
        return None
    from valkyrie.sdk import LoginSession, ValkyrieConfigError

    try:
        session = LoginSession.load(tracker_url)
    except ValkyrieConfigError:
        return None
    return session.tenant if session is not None else None


async def resolve_organization(client: ValkyrieClient, *, tracker_url: str | None = None) -> str | None:
    resolved_tracker = _configured_tracker_url(tracker_url)
    if platform_url(resolved_tracker) is None:
        return None
    if saved := _saved_organization(resolved_tracker):
        return saved
    from valkyrie.sdk import ValkyrieSDKError

    try:
        return (await client.account.identity()).organization
    except (AttributeError, ValkyrieSDKError):
        return None


def _base_url(tracker_url: str | None, organization: str | None) -> str | None:
    resolved_tracker = _configured_tracker_url(tracker_url)
    base = platform_url(resolved_tracker)
    if base is None:
        return None
    if urlsplit(base).path.strip("/"):
        return base
    if org := organization or _saved_organization(resolved_tracker):
        return f"{base}/{quote(org, safe='')}"
    return base if _configured_web_url() else None


def run_url(
    run_id: UUID | str,
    *,
    group_id: UUID | str | None = None,
    tracker_url: str | None = None,
    organization: str | None = None,
) -> str | None:
    base = _base_url(tracker_url, organization)
    if base is None:
        return None
    if group_id is not None:
        return f"{base}/runs/groups/{quote(str(group_id), safe='')}/runs/{quote(str(run_id), safe='')}"
    return f"{base}/runs/{quote(str(run_id), safe='')}"


def group_url(
    group_id: UUID | str,
    *,
    tracker_url: str | None = None,
    organization: str | None = None,
) -> str | None:
    base = _base_url(tracker_url, organization)
    if base is None:
        return None
    return f"{base}/runs/groups/{quote(str(group_id), safe='')}"


def dataset_url(
    benchmark: str,
    dataset: str,
    *,
    version: int | None = None,
    tracker_url: str | None = None,
    organization: str | None = None,
) -> str | None:
    base = _base_url(tracker_url, organization)
    if base is None:
        return None
    path = f"{base}/benchmarks/{quote(benchmark, safe='')}/{quote(dataset, safe='')}"
    return f"{path}?version={version}" if version is not None else path


def open_web_url(url: str | None) -> None:
    if url is None:
        warn(
            "No web UI URL is known for this tracker or organization. Log in or set VALKYRIE_WEB_URL to open it in a browser."
        )
        return
    click.launch(url)
