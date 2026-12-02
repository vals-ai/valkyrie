from collections.abc import Callable, Mapping
from importlib import import_module
from typing import Any

import click
from click.utils import make_default_short_help


class LazyGroup(click.Group):
    def __init__(
        self,
        *args: Any,
        lazy_commands: Mapping[str, tuple[str, str]],
        hidden_commands: Mapping[str, str] | None = None,
        removed_commands: Mapping[str, str | None] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.lazy_commands = dict(lazy_commands)
        self.hidden_commands = dict(hidden_commands or {})
        self.removed_commands = dict(removed_commands or {})
        self.prepare: Callable[[click.Command], None] | None = None

    def list_commands(self, ctx: click.Context) -> list[str]:
        return sorted(self.lazy_commands)

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        if cmd_name in self.removed_commands:
            replacement = self.removed_commands[cmd_name]
            message = (
                f"{self.name} {cmd_name} is now {self.name} {replacement}"
                if replacement
                else f"{self.name} {cmd_name} has been removed"
            )
            raise click.UsageError(message, ctx)
        if cmd_name in self.lazy_commands:
            target = self.lazy_commands[cmd_name][0]
        elif cmd_name in self.hidden_commands:
            target = self.hidden_commands[cmd_name]
        else:
            return None
        module, attribute = target.split(":")
        return getattr(import_module(module), attribute)

    def resolve_command(
        self, ctx: click.Context, args: list[str]
    ) -> tuple[str | None, click.Command | None, list[str]]:
        name, command, rest = super().resolve_command(ctx, args)
        if command is not None and self.prepare is not None:
            self.prepare(command)
        return name, command, rest

    def format_commands(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        names = self.list_commands(ctx)
        limit = formatter.width - 6 - max(map(len, names))
        with formatter.section("Commands"):
            formatter.write_dl([(name, make_default_short_help(self.lazy_commands[name][1], limit)) for name in names])
