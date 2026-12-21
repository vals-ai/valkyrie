from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from typing import Any

from textual import work
from textual.app import App, SystemCommand
from textual.binding import Binding
from textual.notifications import SeverityLevel
from textual.screen import Screen

from valkyrie.palette import DARK
from valkyrie.tui.run import RunCache
from valkyrie.tui.runs import RunsScreen
from valkyrie.sdk import ValkyrieConfigError
from valkyrie.tui.source import RunSource, Switcher
from valkyrie.tui.terminal import ProgressState, TerminalCaps, osc9_4_progress, osc_notify, write_osc
from valkyrie.tui import theme
from valkyrie.tui.browse import BrowseScreen
from valkyrie.tui.login import LoginScreen
from valkyrie.tui.widgets import shown

SYSTEM_CLIPBOARDS = (["pbcopy"], ["wl-copy"], ["xclip", "-selection", "clipboard"])


class ValkyrieApp(App[None]):
    CSS_PATH = "valkyrie.tcss"
    TITLE = "valkyrie"
    BINDINGS = [Binding("q", "quit", "quit"), Binding("t", "toggle_theme", "theme"), Binding("l", "log_in", "log in")]
    HORIZONTAL_BREAKPOINTS = [(0, "-narrow"), (120, "-wide")]

    def __init__(
        self,
        source: RunSource,
        *,
        now: Callable[[], datetime] | None = None,
        switcher: Switcher | None = None,
        terminal_caps: TerminalCaps | None = None,
    ) -> None:
        super().__init__()
        self.source = source
        self.launch_url = source.environment.url
        self.switcher = switcher
        self.now = now or (lambda: datetime.now(timezone.utc))
        self.cache = RunCache()
        self.terminal_caps = terminal_caps or TerminalCaps.detect()

    def on_mount(self) -> None:
        for item in theme.THEMES:
            self.register_theme(theme.textual_theme(item))
        self.theme = DARK.name
        self.push_screen(RunsScreen(self.source))

    def watch_theme(self, name: str) -> None:
        theme.use(name)
        for screen in self.screen_stack:
            if isinstance(screen, BrowseScreen):
                screen.restyle()

    def action_toggle_theme(self) -> None:
        names = [item.name for item in theme.THEMES]
        next_index = (names.index(self.theme) + 1) % len(names) if self.theme in names else 0
        self.theme = names[next_index]
        label = {"valkyrie": "dark", "valkyrie-transparent": "transparent", "valkyrie-light": "light"}.get(
            self.theme, self.theme
        )
        self.notify(f"Theme: {label}")

    def get_system_commands(self, screen: Screen[Any]) -> Iterable[SystemCommand]:
        return (command for command in super().get_system_commands(screen) if command.title != "Theme")

    def action_log_in(self) -> None:
        if self.switcher is None:
            self.notify("Sample data has no Tracker to log in to.")
            return
        environment = self.source.environment

        def logged_in(done: bool | None) -> None:
            if not done:
                return
            if os.environ.get("VALKYRIE_API_KEY", "").strip():
                self.notify(
                    "VALKYRIE_API_KEY is set and takes precedence over this login. Unset it to use the login.",
                    title=f"Logged in to {environment.name}",
                    severity="warning",
                )
            else:
                self.notify(f"Logged in to {environment.name}.")
            self.switch_environment(environment.url)

        self.push_screen(LoginScreen(environment, self.switcher.login), logged_in)

    @work(exclusive=True, group="environment")
    async def switch_environment(self, url: str) -> None:
        assert self.switcher is not None
        try:
            source = self.switcher.open(url)
        except ValkyrieConfigError as error:
            self.notify(str(error), severity="error")
            return
        previous, self.source = self.source, source
        self.cache = RunCache()
        while len(self.screen_stack) > 2:
            await self.pop_screen()
        await self.switch_screen(RunsScreen(source))
        await previous.close()

    async def on_unmount(self) -> None:
        self.set_progress("clear")
        await self.source.close()

    def set_progress(self, state: ProgressState, percent: int | None = None) -> None:
        write_osc(self, osc9_4_progress(state, percent, caps=self.terminal_caps))

    def notify_terminal(self, title: str, body: str) -> None:
        write_osc(self, osc_notify(title, body, caps=self.terminal_caps))

    def action_help_quit(self) -> None:
        for key, active_binding in self.active_bindings.items():
            if active_binding.binding.action in ("quit", "app.quit"):
                self.notify(f"Press {key} to quit.", title="Do you want to quit?")
                return

    def notify(
        self,
        message: str,
        *,
        title: str = "",
        severity: SeverityLevel = "information",
        timeout: float | None = None,
        markup: bool = False,
    ) -> None:
        super().notify(shown(message), title=shown(title), severity=severity, timeout=timeout, markup=markup)

    def copy(self, text: str) -> None:
        self.copy_to_clipboard(text)
        if self.is_headless:
            return
        command = next((command for command in SYSTEM_CLIPBOARDS if shutil.which(command[0])), None)
        if command:
            self.run_worker(
                lambda: subprocess.run(command, input=text.encode(), check=False, timeout=5),
                thread=True,
                exit_on_error=False,
            )
