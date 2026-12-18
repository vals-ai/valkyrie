import os
import traceback
from typing import Any

import click

from valkyrie.cli.entry import main
from valkyrie.cli.lazy import LazyGroup
from valkyrie.cli.logging import load_cli_environment
from valkyrie.cli.tracker_profiles import TrackerProfiles, checked_url


class _ValkyrieCLI(LazyGroup):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.prepare = _add_tracker_option

    def format_commands(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        sections = {
            "Runs": ("run", "group", "agent", "dataset", "benchmark"),
            "Organization": ("project", "secret", "provider", "org", "queue"),
            "Account": ("profile", "tracker", "login", "logout", "whoami", "token"),
            "Browse": ("tui", "completion"),
        }
        for section, names in sections.items():
            with formatter.section(section):
                formatter.write_dl([(name, self.lazy_commands[name][1]) for name in names])

    def invoke(self, ctx: click.Context) -> Any:
        try:
            return super().invoke(ctx)
        except Exception as error:
            if isinstance(error, (click.exceptions.Exit, click.Abort)):
                raise
            if ctx.params.get("verbose"):
                traceback.print_exc()
            from valkyrie.cli.display import Failure, command, subcommand_path

            if isinstance(error, Failure):
                raise
            if isinstance(error, click.UsageError):
                hint = command(*subcommand_path(error.ctx), "--help")
                raise Failure(error.format_message(), hint=hint, exit_code=error.exit_code) from error
            message = " ".join(str(error).splitlines())
            exit_code = error.exit_code if isinstance(error, click.ClickException) else 1
            raise Failure(message, exit_code=exit_code) from error


def _tracker_env(value: str) -> str | None:
    if not value:
        return None
    try:
        return checked_url(value) if "://" in value else TrackerProfiles.load().resolve(value)
    except click.BadParameter as error:
        from valkyrie.cli.display import Failure

        raise Failure(
            f"VALKYRIE_PROFILE: {error.message}", hint="unset VALKYRIE_PROFILE, or remove it from .env"
        ) from error


def _tracker(ctx: click.Context, param: click.Parameter, value: str | None) -> str | None:
    if value is None:
        return None
    if "://" in value:
        value = checked_url(value)
    ctx.meta["tracker"] = value
    return value if "://" in value else TrackerProfiles.load().resolve(value)


def _command_tracker(ctx: click.Context, param: click.Parameter, value: str | None) -> None:
    if value is not None:
        os.environ["VALKYRIE_URL"] = _tracker(ctx, param, value) or ""


_COMMAND_TRACKER = click.Option(
    ["-p", "--profile", "command_profile"], callback=_command_tracker, expose_value=False, hidden=True
)


def _add_tracker_option(command: click.Command) -> None:
    if _COMMAND_TRACKER not in command.params:
        command.params.append(_COMMAND_TRACKER)
    if isinstance(command, LazyGroup):
        command.prepare = _add_tracker_option
    elif isinstance(command, click.Group):
        for subcommand in command.commands.values():
            _add_tracker_option(subcommand)


def _version(ctx: click.Context, param: click.Parameter, value: bool) -> None:
    if not value or ctx.resilient_parsing:
        return
    from importlib.metadata import version

    click.echo(f"valkyrie CLI {version('valkyrie-cli')}\nvalkyrie SDK {version('valkyrie-sdk')}")
    ctx.exit()


@click.group(
    cls=_ValkyrieCLI,
    lazy_commands={
        "run": ("valkyrie.cli.run:run", "Start, monitor, manage, and retrieve runs."),
        "group": ("valkyrie.cli.group:group", "Launch, inspect and manage run groups."),
        "agent": ("valkyrie.cli.agent:agent", "Manage agents and releases."),
        "benchmark": (
            "valkyrie.cli.benchmark:benchmark",
            "Manage benchmarks and services.",
        ),
        "dataset": ("valkyrie.cli.dataset:dataset", "Publish and manage datasets."),
        "queue": ("valkyrie.cli.queue:queue", "Inspect your organization's sandbox scheduler."),
        "project": ("valkyrie.cli.project:project", "Manage the projects runs are started in."),
        "secret": ("valkyrie.cli.secret:secret", "Store secrets that your runs reference."),
        "provider": (
            "valkyrie.cli.provider:provider",
            "Configure sandbox providers.",
        ),
        "login": (
            "valkyrie.cli.login:login",
            "Sign in to a Tracker.",
        ),
        "logout": (
            "valkyrie.cli.login:logout",
            "Forget a saved login.",
        ),
        "profile": ("valkyrie.cli.profile:profile", "Save Valkyrie URLs by name and choose the default."),
        "tracker": ("valkyrie.cli.tracker:tracker", "Run a local Tracker."),
        "whoami": ("valkyrie.cli.login:whoami", "Show your Tracker and identity."),
        "token": ("valkyrie.cli.login:token", "Manage access keys."),
        "org": ("valkyrie.cli.org:org", "Manage organizations and members."),
        "tui": ("valkyrie.cli.tui:tui", "Browse runs, tasks and logs in a terminal UI."),
        "completion": ("valkyrie.cli.completion:completion", "Print a shell completion script."),
    },
    hidden_commands={"budget": "valkyrie.cli.budget:budget"},
    help="Run agents against benchmarks and manage their runs.",
)
@click.option(
    "--version", is_flag=True, is_eager=True, expose_value=False, callback=_version, help="Show CLI and SDK versions."
)
@click.option(
    "-p",
    "--profile",
    callback=_tracker,
    metavar="NAME|URL",
    help="Use this saved profile name or URL for this call. Defaults to `VALKYRIE_PROFILE`, `VALKYRIE_URL`, then `profile use`.",
)
@click.option("-v", "--verbose", is_flag=True, help="Show SDK logs and full tracebacks.")
@click.option("--no-color", is_flag=True, help="Disable colors. Also honors NO_COLOR.")
@click.pass_context
def cli(ctx: click.Context, profile: str | None, verbose: bool, no_color: bool) -> None:
    def override(name: str, value: str) -> None:
        previous = os.environ.get(name)

        def restore() -> None:
            if previous is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = previous

        ctx.call_on_close(restore)
        os.environ[name] = value

    if verbose:
        override("VALKYRIE_CLI_LOGS", "true")
    if no_color or "NO_COLOR" in os.environ:
        ctx.color = False
    load_cli_environment()
    ctx.meta["tracker_env"] = next(
        (name for name in ("VALKYRIE_PROFILE", "VALKYRIE_URL") if os.environ.get(name, "").strip()), None
    )
    override(
        "VALKYRIE_URL",
        profile
        or _tracker_env(os.environ.get("VALKYRIE_PROFILE", "").strip())
        or os.environ.get("VALKYRIE_URL", "").strip().rstrip("/")
        or TrackerProfiles.load().resolve(),
    )


__all__ = ["cli"]


if __name__ == "__main__":
    main()
