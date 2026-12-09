from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

import click

from valkyrie.cli.client import call
from valkyrie.cli.display import Failure, emit, echo, json_option, one_line
from valkyrie.palette import status_label
from valkyrie.display import group_task_errors, terminal_safe

if TYPE_CHECKING:
    from valkyrie.sdk import ValkyrieClient
    from valkyrie.sdk.models import BenchmarkStatus, FinalViewResponse, TaskErrorEvent, TaskStatus

_TASK_ID_PREVIEW_LIMIT = 5


def _display_error_message(message: str, full: bool) -> str:
    if message == "":
        return "(empty error message)"
    safe = terminal_safe(message, preserve_newlines=True)
    if full:
        return safe
    if "Traceback (most recent call last):" in safe:
        return next(line for line in reversed(safe.split("\n")) if line.strip())
    return " ".join(safe.split("\n"))


def _indent_message(message: str) -> str:
    return "\n".join(f"  {line}" for line in message.split("\n"))


def _count_label(count: int, singular: str) -> str:
    return f"{count} {singular if count == 1 else f'{singular}s'}"


def _format_task_id_preview(task_ids: tuple[str, ...]) -> str:
    visible_ids = task_ids[:_TASK_ID_PREVIEW_LIMIT]
    preview = ", ".join(one_line(task_id) for task_id in visible_ids)
    omitted_count = len(task_ids) - len(visible_ids)
    return f"{preview} (+{omitted_count} more)" if omitted_count else preview


def format_run_errors_text(response: FinalViewResponse, *, full: bool = False) -> None:
    task_errors = response.task_errors or {}
    groups = group_task_errors(task_errors, response.task_failure_categories)

    echo(("Run Errors", "bold"), err=False)
    click.echo(f"{'Run ID:':<12}{response.benchmark_id}")
    click.echo(f"{'Benchmark:':<12}{one_line(response.benchmark_name)}")
    click.echo(f"{'Status:':<12}{status_label(response.status.value)}")

    if response.error_message is not None:
        click.echo()
        echo(("Stored run error", "bold"), err=False)
        click.echo(_indent_message(_display_error_message(response.error_message, full)))

    if groups:
        click.echo()
        echo(
            (
                f"Task errors ({_count_label(len(task_errors), 'task')}, "
                f"{_count_label(len(groups), 'distinct message')})",
                "bold",
            ),
            err=False,
        )

        for category, message, task_ids in groups:
            click.echo()
            label = _count_label(len(task_ids), "task")
            if category is not None:
                label = f"{label}, {category.value}"
            click.echo(f"[{label}] {_format_task_id_preview(task_ids)}")
            click.echo(_indent_message(_display_error_message(message, full)))
    elif response.error_message is None:
        click.echo()
        click.echo("No current error messages recorded.")


async def _read_history(client: ValkyrieClient, run_id: UUID) -> dict[str, object]:
    from valkyrie.sdk import ValkyrieAPIError

    events: dict[UUID, TaskErrorEvent] = {}
    task_statuses: dict[str, TaskStatus] = {}
    status: BenchmarkStatus | None = None
    while True:
        try:
            page = await client.benchmarks.error_history(run_id, offset=len(events))
        except ValkyrieAPIError as error:
            raise ValkyrieAPIError(
                error.status_code,
                "Run not found or this Tracker does not support task error history."
                if error.status_code == 404
                else "The Tracker could not return task error history.",
            ) from None
        except ValueError:
            raise Failure("The Tracker returned invalid task error history.") from None
        if page.benchmark_id != run_id or (status is not None and status != page.status):
            raise Failure("The Tracker returned inconsistent run details for task error history.")
        status = page.status
        if not page.events and (events or page.next_offset is not None):
            raise Failure("The Tracker returned incomplete task error history.")
        for event in page.events:
            if event.id in events:
                raise Failure("The Tracker returned a duplicate task error event.")
            if task_statuses.setdefault(event.task_id, event.task_status) != event.task_status:
                raise Failure("The Tracker returned conflicting statuses for the same task.")
            events[event.id] = event
        if page.next_offset is None:
            return {"benchmark_id": run_id, "status": status, "events": list(events.values())}
        if page.next_offset != len(events):
            raise Failure("The Tracker returned an invalid task error history offset.")


@click.command(
    help=(
        "Show stored run and current task error messages, one line each. Add `-v` for full tracebacks.\n"
        "\n"
        "Example:\n"
        "    valkyrie run errors 123e4567-e89b-12d3-a456-426614174000 --history --json"
    ),
)
@click.argument("run_id", type=UUID)
@click.option(
    "--history",
    is_flag=True,
    help="List recorded task failures and scheduled retries without messages. Requires `--json`.",
)
@json_option()
def errors(run_id: UUID, history: bool, output_format: str) -> None:
    if history:
        if output_format != "json":
            raise click.UsageError("Use --json with --history.")
        emit(call(lambda client: _read_history(client, run_id)))
        return
    response = call(lambda client: client.runs.results(run_id))
    if output_format == "json":
        emit(response)
    else:
        format_run_errors_text(response, full=bool(click.get_current_context().find_root().params.get("verbose")))
