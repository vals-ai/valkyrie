from __future__ import annotations

import shlex
from collections.abc import Mapping
from typing import TYPE_CHECKING, cast

from rich.text import Text
from textual import events
from textual.message import Message
from textual.reactive import reactive
from textual.widget import Widget
from textual.binding import Binding
from textual.widgets import DataTable

from valkyrie.display import terminal_safe
from valkyrie.sdk.models import BenchmarkStatus, FailureCategory, TaskStatus
from valkyrie.palette import BRAND, STATUSES
from valkyrie.tui.theme import palette
from valkyrie.tui.source import Environment

if TYPE_CHECKING:
    from valkyrie.tui.app import ValkyrieApp


def shown(text: str) -> str:
    return terminal_safe(text, preserve_newlines=True)


CATEGORY_LABEL = {
    FailureCategory.INFRASTRUCTURE: "infra",
    FailureCategory.BENCHMARK_SERVICE: "service",
    FailureCategory.DATASET: "dataset",
    FailureCategory.AGENT: "agent",
    FailureCategory.CANCELLED: "cancelled",
    FailureCategory.UNKNOWN: "unknown",
}
BAR_SEGMENTS = [
    ((TaskStatus.FINISHED,), "finished"),
    ((TaskStatus.ERROR,), "error"),
    ((TaskStatus.EVALUATING, TaskStatus.IN_PROGRESS, TaskStatus.BUILDING), "running"),
    ((TaskStatus.STOPPED,), "faint"),
]


def status_glyph(status: BenchmarkStatus | TaskStatus) -> tuple[str, str]:
    glyph, role = STATUSES[status.value]
    return glyph, getattr(palette(), role)


def short_id(value: object) -> str:
    return str(value)[:8]


def run_status(status: BenchmarkStatus) -> Text:
    glyph, color = status_glyph(status)
    return Text(glyph, style=color)


_PARTIAL_BLOCKS = ("", "▏", "▎", "▍", "▌", "▋", "▊", "▉")


def progress_bar(counts: Mapping[str, int], total: int, width: int, *, compact: bool = False) -> Text:
    bar = Text()
    if width <= 0:
        return bar
    used = 0
    if compact:
        for statuses, role in BAR_SEGMENTS:
            color = getattr(palette(), role)
            count = sum(counts.get(status.value, 0) for status in statuses)
            cells = round(width * count / total) if total else 0
            cells = min(cells, width - used)
            bar.append("━" * cells, style=color)
            used += cells
        bar.append("━" * (width - used), style=palette().track)
        return bar
    for statuses, role in BAR_SEGMENTS:
        color = getattr(palette(), role)
        count = sum(counts.get(status.value, 0) for status in statuses)
        if not count or not total or used >= width:
            continue
        exact = width * count / total
        whole = min(int(exact), width - used)
        if whole:
            bar.append("█" * whole, style=color)
            used += whole
        remainder = int((exact - whole) * 8)
        if remainder > 0 and used < width:
            bar.append(_PARTIAL_BLOCKS[remainder], style=f"{color} on {palette().track}")
            used += 1
        elif whole == 0 and count > 0 and used < width:
            bar.append("▎", style=f"{color} on {palette().track}")
            used += 1
    if used < width:
        bar.append("░" * (width - used), style=palette().track)
    return bar


def keys_text(*pairs: tuple[str, str]) -> Text:
    colors = palette()
    text = Text()
    for index, (key, description) in enumerate(pairs):
        if index:
            text.append("  ")
        text.append(f" {key} ", style=f"bold {colors.accent} on {colors.panel}")
        text.append(f" {description}", style=colors.muted)
    return text


class TopBar(Widget):
    trail: reactive[tuple[tuple[str, str], ...]] = reactive(())
    status: reactive[tuple[str, str]] = reactive(("", "muted"))

    class BadgeClicked(Message):
        pass

    def __init__(self, environment: Environment) -> None:
        super().__init__()
        self.environment = environment

    def on_click(self, event: events.Click) -> None:
        start = len("◆ valkyrie  ")
        if start <= event.x < start + len(self.environment.name) + 2:
            self.post_message(self.BadgeClicked())

    def render(self) -> Text:
        name = self.environment.name
        colors = palette()
        badge_style = f"bold {colors.background} on {colors.warning}" if name == "fake" else f"bold #FFFFFF on {BRAND}"
        trail = [(text, getattr(colors, role)) for text, role in self.trail]
        left = Text.assemble(
            ("◆ ", colors.accent),
            ("valkyrie", f"bold {colors.text}"),
            "  ",
            (f" {name} ", badge_style),
            "  ",
            *trail,
        )
        status = Text(self.status[0], style=getattr(colors, self.status[1]))
        gap = max(self.content_size.width - left.cell_len - status.cell_len, 1)
        return left + Text(" " * gap) + status


class Table(DataTable[Text]):
    BINDINGS = [
        Binding("j", "cursor_down", show=False),
        Binding("k", "cursor_up", show=False),
        Binding("g", "scroll_top", show=False),
        Binding("G", "scroll_bottom", show=False),
    ]

    def __init__(self, *, id: str) -> None:
        super().__init__(id=id, classes="panel", cursor_type="row", cursor_foreground_priority="renderable")

    def on_mouse_scroll_down(self, event: events.MouseScrollDown) -> None:
        event.prevent_default()
        event.stop()
        self.action_cursor_down()

    def on_mouse_scroll_up(self, event: events.MouseScrollUp) -> None:
        event.prevent_default()
        event.stop()
        self.action_cursor_up()

    def highlighted_key(self) -> str | None:
        if not self.row_count:
            return None
        row_key, _ = self.coordinate_to_cell_key(self.cursor_coordinate)
        return str(row_key.value)

    def update_row(self, key: str, cells: list[Text]) -> None:
        for column, cell in zip(self.columns, cells, strict=True):
            self.update_cell(key, column, cell)

    def show_rows(self, rows: Mapping[str, list[Text]]) -> None:
        heights = {key: max(cell.plain.count("\n") + 1 for cell in cells) for key, cells in rows.items()}
        with self.app.batch_update():
            if list(heights.items()) == [(key.value, row.height) for key, row in self.rows.items()]:
                for key, cells in rows.items():
                    self.update_row(key, cells)
                return
            highlighted = self.highlighted_key()
            self.clear()
            for key, cells in rows.items():
                self.add_row(*cells, key=key, height=heights[key])
            if highlighted is not None and highlighted in rows:
                self.move_cursor(row=self.get_row_index(highlighted))


class KeyBar(Widget):
    pairs: reactive[tuple[tuple[str, str], ...]] = reactive(())

    def show(self, *pairs: tuple[str, str]) -> None:
        self.pairs = pairs

    def render(self) -> Text:
        return keys_text(*self.pairs)


class CommandLine(Widget):
    command: reactive[str] = reactive("")
    copied: reactive[bool] = reactive(False)

    def show(self, command: str) -> None:
        app = cast("ValkyrieApp", self.app)
        url = app.source.environment.url
        self.command = shown(command if url == app.launch_url else f"VALKYRIE_PROFILE={shlex.quote(url)} {command}")

    def flash_copied(self) -> None:
        self.copied = True
        self.set_timer(1.5, lambda: setattr(self, "copied", False))

    def render(self) -> Text:
        colors = palette()
        if self.copied:
            return Text.assemble(("✓ ", f"bold {colors.accent}"), (f"copied  {self.command}", colors.text))
        return Text.assemble(("$ ", f"bold {colors.accent}"), (self.command, colors.muted))
