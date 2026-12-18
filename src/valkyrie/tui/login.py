from __future__ import annotations

import asyncio
import os
import sys
import threading
import webbrowser
from collections.abc import Callable

from textual import work
from textual.app import ComposeResult
from textual.binding import Binding
from textual.screen import ModalScreen
from textual.widgets import Static

from valkyrie.sdk import LoginSession
from valkyrie.sdk.errors import ValkyrieSDKError
from valkyrie.tui.source import Environment
from valkyrie.tui.widgets import shown

Login = Callable[[str, Callable[[str, str], None]], LoginSession]


def _has_gui_browser() -> bool:
    return sys.platform != "linux" or bool(os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY"))


class LoginScreen(ModalScreen[bool]):
    BINDINGS = [Binding("escape", "cancel", show=False)]

    def __init__(self, environment: Environment, login: Login) -> None:
        super().__init__()
        self.environment = environment
        self.login = login

    def compose(self) -> ComposeResult:
        yield Static(shown(f"Contacting {self.environment.url}..."), id="login")

    def on_mount(self) -> None:
        box = self.query_one("#login")
        box.border_title = shown(f"Log in to {self.environment.name}")
        box.border_subtitle = "esc cancels"
        self.sign_in()

    def action_cancel(self) -> None:
        self.dismiss(False)

    def show_code(self, link: str, code: str) -> None:
        self.query_one("#login", Static).update(
            shown(f"Open {link}\nand confirm the code {code}.\n\nWaiting for you to confirm in the browser...")
        )

    @work(exclusive=True, group="login")
    async def sign_in(self) -> None:
        loop = asyncio.get_running_loop()
        finished: asyncio.Future[LoginSession] = loop.create_future()

        def settle(session: LoginSession | None, error: Exception | None) -> None:
            if finished.done():
                return
            if error is not None:
                finished.set_exception(error)
            elif session is not None:
                finished.set_result(session)

        def from_thread(callback: Callable[..., None], *args: object) -> None:
            try:
                loop.call_soon_threadsafe(callback, *args)
            except RuntimeError:
                pass

        def announce(link: str, code: str) -> None:
            from_thread(self.show_code, link, code)
            if _has_gui_browser():
                threading.Thread(target=webbrowser.open, args=(link,), daemon=True).start()

        def run() -> None:
            try:
                session = self.login(self.environment.url, announce)
            except Exception as error:
                from_thread(settle, None, error)
            else:
                from_thread(settle, session, None)

        threading.Thread(target=run, daemon=True).start()
        try:
            session = await finished
            session.save()
            session.remember()
        except (ValkyrieSDKError, OSError) as error:
            self.app.notify(str(error), title="Login failed", severity="error")
            self.dismiss(False)
            return
        self.dismiss(True)
