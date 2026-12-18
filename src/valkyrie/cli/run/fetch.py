from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

import click

from valkyrie.cli.client import call
from valkyrie.cli.run.progress import follow_run_status, format_benchmark_status, run_snapshot_data
from valkyrie.cli.project import describe_run_spend
from valkyrie.cli.display import emit, json_option
from valkyrie.cli.run.status import show_statuses
from valkyrie.cli.web import open_web_url, resolve_organization, run_url

if TYPE_CHECKING:
    from valkyrie.sdk import ValkyrieClient
    from valkyrie.sdk.models import RunSnapshot


@click.command(help="Show one run's details or several runs' status. Use --follow to stream one run.")
@click.argument("run_ids", type=UUID, nargs=-1, required=True)
@click.option(
    "--follow",
    is_flag=True,
    required=False,
    help="Connect to the tracker service to stream run updates.",
)
@click.option("--open", "open_browser", is_flag=True, help="Open the run in your browser.")
@json_option(stream=True)
def show(run_ids: tuple[UUID, ...], follow: bool, open_browser: bool, output_format: str):
    run_ids = tuple(dict.fromkeys(run_ids))
    if len(run_ids) > 1:
        if follow or output_format == "jsonl" or open_browser:
            raise click.UsageError("--follow, --jsonl, and --open require one run.")
        show_statuses(list(run_ids), output_format)
        return
    run_id = run_ids[0]

    if follow and output_format == "json":
        raise click.UsageError("--json cannot be used with --follow; use --jsonl.")
    if not follow and output_format == "jsonl":
        raise click.UsageError("--jsonl requires --follow.")

    if follow:
        if open_browser:
            open_web_url(run_url(run_id, organization=call(resolve_organization)))
        if output_format == "jsonl":
            follow_run_status(run_id, output_format="jsonl")
        else:
            follow_run_status(run_id, show_identity=True)
        return

    async def fetch_snapshot(client: ValkyrieClient) -> tuple[RunSnapshot, str | None]:
        return (
            await client.runs.snapshot(run_id),
            await resolve_organization(client) if open_browser or output_format != "json" else None,
        )

    snapshot, organization = call(fetch_snapshot)
    if open_browser:
        open_web_url(run_url(run_id, organization=organization))
    if output_format == "json":
        emit(run_snapshot_data(snapshot))
    else:
        format_benchmark_status(
            snapshot.run, describe_run_spend(snapshot.metadata), snapshot.metadata, organization=organization
        )
