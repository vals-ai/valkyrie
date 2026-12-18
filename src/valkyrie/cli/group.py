from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING
from uuid import UUID

import click

from valkyrie.cli.client import call
from valkyrie.cli.display import command, confirm, done, emit, fail, format_table, json_option, local_time, one_line

if TYPE_CHECKING:
    from valkyrie.sdk import ValkyrieClient
    from valkyrie.sdk.models import BenchmarkStatus, RunGroupActionResponse, RunGroupResponse

_STATUSES = ("IN_PROGRESS", "STOPPING", "STOPPED", "ERROR", "FINISHED")


def _score(mean: float | None, stderr: float | None) -> str:
    if mean is None:
        return ""
    return f"{mean:.3f}" if stderr is None else f"{mean:.3f} ± {stderr:.3f}"


def _counts(counts: dict[BenchmarkStatus, int]) -> str:
    return ", ".join(f"{status.value}={count}" for status, count in counts.items())


def _group_row(entry: RunGroupResponse) -> dict[str, str]:
    return {
        "Group ID": str(entry.id),
        "Name": one_line(entry.name),
        "Status": entry.status.value if entry.status else "",
        "Runs": str(entry.run_count),
        "Variants": str(entry.variant_count),
        "Cost": f"${entry.cost_usd:.2f}",
        "Created": local_time(entry.created_at),
    }


@click.group(help="Launch, inspect and manage run groups.")
def group() -> None:
    pass


@group.command(name="list", help="List run groups, newest first, with run counts by status.")
@click.option("--project", default=None, help="Project handle to list groups from.")
@click.option("--name", default=None, help="Text the group name contains.")
@click.option(
    "--status", "statuses", multiple=True, type=click.Choice(_STATUSES), help="Group status to keep. Repeatable."
)
@click.option("--all", "include_archived", is_flag=True, help="Include archived groups.")
@click.option("--limit", type=click.IntRange(1, 200), default=50, show_default=True, help="Groups per page.")
@click.option("--offset", type=click.IntRange(min=0), default=0, show_default=True, help="Groups to skip.")
@json_option()
def list_groups(
    project: str | None,
    name: str | None,
    statuses: tuple[str, ...],
    include_archived: bool,
    limit: int,
    offset: int,
    output_format: str,
) -> None:
    from valkyrie.sdk.models import BenchmarkStatus

    response = call(
        lambda client: client.groups.list(
            project=project,
            name=name,
            status=[BenchmarkStatus(status) for status in statuses],
            include_archived=include_archived,
            limit=limit,
            offset=offset,
        )
    )
    if emit(response, output_format):
        return
    format_table(
        [_group_row(entry) for entry in response.groups],
        ["Group ID", "Name", "Status", "Runs", "Variants", "Cost", "Created"],
        total_count=response.total_count,
        item_name="group",
    )


@group.command(name="show", help="Show a run group's variants with their trials, score and cost.")
@click.argument("group_id", type=UUID)
@json_option()
def show_group(group_id: UUID, output_format: str) -> None:
    response = call(lambda client: client.groups.fetch(group_id))
    if emit(response, output_format):
        return
    format_table([_group_row(response)], list(_group_row(response)), item_name="group")
    format_table(
        [
            {
                "Variant ID": str(variant.id),
                "Benchmark": one_line(variant.benchmark_name),
                "Agent": one_line(variant.agent_name),
                "Model": one_line(variant.model or ""),
                "Trials": str(len(variant.runs)),
                "Score": _score(variant.score_mean, variant.score_stderr),
                "Statuses": _counts(variant.status_counts),
                "Cost": f"${variant.cost_usd:.2f}",
            }
            for variant in response.variants
        ],
        ["Variant ID", "Benchmark", "Agent", "Model", "Trials", "Score", "Statuses", "Cost"],
        item_name="variant",
    )
    click.echo(f"Runs: {command('run', 'list', '--group', str(group_id))}", err=True)


@group.command(name="errors", help="List a run group's task errors grouped by signature, most frequent first.")
@click.argument("group_id", type=UUID)
@click.option("--limit", type=click.IntRange(1, 200), default=50, show_default=True, help="Signatures to list.")
@json_option()
def group_errors(group_id: UUID, limit: int, output_format: str) -> None:
    response = call(lambda client: client.groups.errors(group_id, limit=limit))
    if emit(response, output_format):
        return
    format_table(
        [
            {
                "Phase": error.phase.value if error.phase else "",
                "Category": error.category.value if error.category else "",
                "Message": one_line(error.message)[:80],
                "Tasks": str(error.task_count),
                "Runs": str(error.run_count),
                "Occurrences": str(error.occurrences),
                "Last seen": local_time(error.last_seen),
            }
            for error in response.errors
        ],
        ["Phase", "Category", "Message", "Tasks", "Runs", "Occurrences", "Last seen"],
        item_name="error",
    )


@group.command(
    name="long-running", help="List a run group's active tasks whose current phase is past its usual p90 duration."
)
@click.argument("group_id", type=UUID)
@click.option("--limit", type=click.IntRange(1, 200), default=50, show_default=True, help="Tasks to list.")
@json_option()
def long_running(group_id: UUID, limit: int, output_format: str) -> None:
    response = call(lambda client: client.groups.long_running(group_id, limit=limit))
    if emit(response, output_format):
        return
    format_table(
        [
            {
                "Run ID": str(task.run_id),
                "Task ID": one_line(task.task_id),
                "Phase": task.phase.value,
                "Age": f"{task.phase_age_seconds / 60:.0f}m",
                "Usual p50": f"{task.usual_p50_seconds / 60:.0f}m",
                "Usual p90": f"{task.usual_p90_seconds / 60:.0f}m",
            }
            for task in response.tasks
        ],
        ["Run ID", "Task ID", "Phase", "Age", "Usual p50", "Usual p90"],
        item_name="task",
    )


def _act(
    prompt: str,
    yes: bool,
    output_format: str,
    action: Callable[[ValkyrieClient], Awaitable[RunGroupActionResponse]],
) -> None:
    if not confirm(prompt, yes=yes):
        click.echo("Cancelled.", err=True)
        return
    response = call(action)
    failed = [result for result in response.runs if not result.ok]
    if not emit(response, output_format):
        for result in failed:
            fail(f"{result.run_id}: {one_line(result.detail or 'failed')}")
        done(f"{len(response.runs) - len(failed)} of {len(response.runs)} runs succeeded.")
    if failed:
        raise click.exceptions.Exit(1)


@group.command(name="stop", help="Stop every in-progress run in a run group.")
@click.argument("group_id", type=UUID)
@click.option("--force", is_flag=True, help="Request immediate termination and confirm Budget-managed stops.")
@click.option("--yes", "-y", is_flag=True, help="Skip the confirmation prompt.")
@json_option()
def stop_group(group_id: UUID, force: bool, yes: bool, output_format: str) -> None:
    _act(
        f"{'Force stop' if force else 'Stop'} every in-progress run in group {group_id}?",
        yes,
        output_format,
        lambda client: client.groups.stop(group_id, force=force),
    )


@group.command(name="retry", help="Retry the errored tasks of every errored or finished run in a run group.")
@click.argument("group_id", type=UUID)
@click.option("--yes", "-y", is_flag=True, help="Skip the confirmation prompt.")
@json_option()
def retry_group(group_id: UUID, yes: bool, output_format: str) -> None:
    _act(f"Retry errored tasks in group {group_id}?", yes, output_format, lambda client: client.groups.retry(group_id))


@group.command(name="resume", help="Resume every stopped run in a run group.")
@click.argument("group_id", type=UUID)
@click.option("--yes", "-y", is_flag=True, help="Skip the confirmation prompt.")
@json_option()
def resume_group(group_id: UUID, yes: bool, output_format: str) -> None:
    _act(f"Resume stopped runs in group {group_id}?", yes, output_format, lambda client: client.groups.resume(group_id))


@group.command(name="archive", help="Archive a run group so it is hidden from lists and takes no new runs.")
@click.argument("group_id", type=UUID)
@click.option("--yes", "-y", is_flag=True, help="Skip the confirmation prompt.")
@json_option()
def archive_group(group_id: UUID, yes: bool, output_format: str) -> None:
    if not confirm(f"Archive group {group_id}?", yes=yes):
        click.echo("Cancelled.", err=True)
        return
    response = call(lambda client: client.groups.archive(group_id))
    if emit(response, output_format):
        return
    done(f"Group archived: {response.name}")
