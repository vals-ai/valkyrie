from __future__ import annotations

import asyncio
import json
import re
import shlex
import webbrowser
from bisect import bisect_left
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from urllib.parse import urlparse
from uuid import UUID
from typing import TYPE_CHECKING, ClassVar, Self, TypeVar, cast

from rich.ansi import AnsiDecoder
from rich.console import Group, RenderableType
from rich.highlighter import Highlighter
from rich.text import Text
from textual import events, on, work
from textual.app import ComposeResult
from textual.binding import Binding
from textual.cache import LRUCache
from textual.containers import Horizontal, VerticalScroll
from textual.markup import escape
from textual.reactive import reactive, var
from textual.strip import Strip
from textual.widget import Widget
from textual.widgets import ContentSwitcher, Input, Log, Static

from valkyrie.sdk.errors import ValkyrieSDKError
from valkyrie.sdk.models import (
    BenchmarkStatus,
    BenchmarkTableRow,
    FetchBenchmarkResponse,
    LogEvent,
    SingleTaskResponse,
    TaskArtifactsResponse,
    TasksResponse,
    TaskStatus,
    TaskSummary,
)
from valkyrie.display import ago, task_outcome_text
from valkyrie.palette import status_label
from valkyrie.tui.actions import (
    PaletteAction,
    PendingWrite,
    UndoBar,
    resume_run_command,
    retry_run_command,
    stop_run_command,
)
from valkyrie.tui.inspect import render_submission, render_trace
from valkyrie.tui.theme import palette
from valkyrie.tui.browse import BrowseScreen, matches
from valkyrie.tui.errors import ErrorsScreen, failed_tasks
from valkyrie.tui.source import ACTIVE_TASKS, FINAL_STATUSES, TRIAGE_ORDER, RunSource, TaskTrace
from valkyrie.tui.widgets import (
    CATEGORY_LABEL,
    CommandLine,
    KeyBar,
    Table,
    TopBar,
    progress_bar,
    short_id,
    shown,
    status_glyph,
)

if TYPE_CHECKING:
    from valkyrie.tui.app import ValkyrieApp

T = TypeVar("T")

TABS = ("logs", "trace", "submission", "detail")
TASK_REFRESH_SECONDS = 2
RECONNECT_SECONDS = 3
LOG_MAX_LINES = 50_000
ERROR_PREVIEW_LINES = 2
CONTROL_CHARACTERS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
MOVE_DELAY_SECONDS = 0.25
SETTLED_AFTER = timedelta(minutes=1)


@dataclass
class RunCache:
    tasks: dict[UUID, TasksResponse] = field(default_factory=dict)
    logs: LRUCache[tuple[UUID, str, datetime], list[str]] = field(default_factory=lambda: LRUCache(50))
    details: LRUCache[tuple[UUID, str, datetime], SingleTaskResponse] = field(default_factory=lambda: LRUCache(50))
    traces: LRUCache[tuple[UUID, str, datetime], TaskTrace | None] = field(default_factory=lambda: LRUCache(50))
    artifacts: LRUCache[tuple[UUID, str, datetime], tuple[datetime, TaskArtifactsResponse | None]] = field(
        default_factory=lambda: LRUCache(50)
    )


class RunSummary(Widget):
    run: reactive[BenchmarkTableRow | None] = reactive(None)

    def render(self) -> RenderableType:
        run = self.run
        if run is None:
            return Text()
        glyph, color = status_glyph(run.status)
        status = Text(f"{glyph} {status_label(run.status.value)}", style=f"bold {color}")
        tail = Text()
        if run.total_tasks:
            percent = round(100 * run.finished_tasks / run.total_tasks)
            tail.append(f"  {run.finished_tasks}/{run.total_tasks}  {percent}%", style=palette().muted)
        if run.final_score is not None:
            tail.append(f"   score {run.final_score:.3f}", style=palette().text)
        width = max(self.content_size.width - status.cell_len - tail.cell_len - 2, 10)
        bar = progress_bar(run.task_state_counts, run.total_tasks, width) if run.total_tasks else Text(" " * width)
        lines = [Text.assemble(status, "  ", bar, tail), self._counts(run)]
        if run.error_message:
            message = shown(run.error_message).splitlines()
            lines += [
                Text(line, style=palette().error, no_wrap=True, overflow="ellipsis")
                for line in message[:ERROR_PREVIEW_LINES]
            ]
            if len(message) > ERROR_PREVIEW_LINES:
                hidden = len(message) - ERROR_PREVIEW_LINES
                lines.append(Text(f"… {hidden} more lines", style=palette().muted))
        return Group(*lines)

    def _counts(self, run: BenchmarkTableRow) -> Text:
        line = Text(no_wrap=True, overflow="ellipsis")
        for status in TRIAGE_ORDER:
            count = run.task_state_counts.get(status.value, 0)
            if not count:
                continue
            if line:
                line.append("  ")
            glyph, color = status_glyph(status)
            line.append(f"{glyph} {count} ", style=color)
            line.append(status_label(status.value), style=palette().muted)
        return line


class LogHighlighter(Highlighter):
    def __init__(self) -> None:
        self.term = ""
        self.on_current_line = False

    def highlight(self, text: Text) -> None:
        text.stylize(palette().faint, 0, 8)
        if text.plain[10:].startswith("ERROR"):
            text.stylize(palette().error, 10)
        elif text.plain[10:].startswith("[agent]"):
            text.stylize(palette().muted, 10)
        if self.term:
            colors = palette()
            if self.on_current_line:
                text.highlight_words([self.term], f"bold {colors.background} on {colors.warning}")
            else:
                text.highlight_words([self.term], f"bold {colors.warning} on {colors.panel}")


class TaskLog(Log):
    BINDINGS = [
        Binding("j", "scroll_down", show=False),
        Binding("k", "scroll_up", show=False),
        Binding("g", "scroll_home", show=False),
        Binding("G", "scroll_end", show=False),
        Binding("slash", "screen.open_search", show=False),
        Binding("n", "next_match(1)", show=False),
        Binding("N", "next_match(-1)", show=False),
    ]

    matches: var[tuple[int, ...]] = var(())
    current: var[int | None] = var(None)

    def __init__(self) -> None:
        super().__init__(highlight=True, max_lines=LOG_MAX_LINES, id="logs")
        self.highlighter = self.marks = LogHighlighter()

    @property
    def search_term(self) -> str:
        return self.marks.term

    def search(self, term: str) -> None:
        self.marks.term = term
        self.notify_style_update()
        self.refresh()
        self._find_matches()
        self._jump(round(self.scroll_y) if self.current is None else self.current, 0)

    def action_next_match(self, step: int) -> None:
        self._jump(round(self.scroll_y) if self.current is None else self.current, step)

    def render_line(self, y: int) -> Strip:
        self.marks.on_current_line = self.scroll_offset.y + y == self.current
        return super().render_line(y)

    def watch_current(self) -> None:
        self.notify_style_update()
        self.refresh()

    def write_lines(self, lines: Iterable[str], scroll_end: bool | None = None) -> Self:
        super().write_lines(lines, scroll_end)
        self._find_matches()
        return self

    def clear(self) -> Self:
        super().clear()
        self.matches = ()
        self.current = None
        return self

    def _find_matches(self) -> None:
        term = self.search_term
        self.matches = tuple(y for y, line in enumerate(self.lines) if term in line) if term else ()

    def _jump(self, start: int, step: int) -> None:
        if not self.matches:
            self.current = None
            return
        if step < 0:
            index = bisect_left(self.matches, start) - 1
        else:
            index = bisect_left(self.matches, start + step) % len(self.matches)
        self.current = self.matches[index]
        region = self.scrollable_content_region
        column = self.lines[self.current].find(self.search_term)
        self.scroll_to(
            x=column - region.width // 3 if column + len(self.search_term) > region.width else 0,
            y=self.current - region.height // 3,
            animate=False,
        )


class SearchInput(Input):
    BINDINGS = [Binding("escape", "screen.clear_search", show=False)]

    def __init__(self) -> None:
        super().__init__(placeholder="type to search the log · enter keeps it · esc clears", id="search")


class RunScreen(BrowseScreen[None]):
    BINDINGS = [
        Binding("left_square_bracket", "switch_tab(-1)", "previous tab"),
        Binding("right_square_bracket", "switch_tab(1)", "next tab"),
        Binding("1", "select_tab('logs')", show=False),
        Binding("2", "select_tab('trace')", show=False),
        Binding("3", "select_tab('submission')", show=False),
        Binding("4", "select_tab('detail')", show=False),
        Binding("v", "toggle_trace_verbose", show=False),
        Binding("R", "retry_target", "retry"),
        Binding("X", "stop_target", "stop"),
        Binding("z", "zoom", "zoom"),
        Binding("e", "errors", "errors"),
        Binding("o", "open_docent", "open docent"),
    ]
    KEYS: ClassVar[list[tuple[str, str]]] = [
        ("j k ↑ ↓", "move through tasks, or scroll the log"),
        ("tab", "switch between the task list and the right pane"),
        ("1 2 3 4", "jump to logs, trace, submission, or detail"),
        ("[ ]", "cycle tabs, or click their titles"),
        ("v", "expand or collapse trace tool outputs"),
        ("R", "retry the highlighted task (with undo window)"),
        ("X", "stop the highlighted task or run (with undo window)"),
        ("u", "undo a pending write before it commits"),
        ("z", "zoom the right pane"),
        ("G", "jump to the end of the log and follow it"),
        ("/", "filter by task id, status, failure category or error message, or search the log when it has focus"),
        ("n N", "next or previous search match"),
        ("e", "errors grouped by category and message"),
        ("esc", "clear the search or the filter, or go back to the runs"),
        ("y", "copy the command on the bottom line"),
        ("o", "open the run's Docent reading"),
    ]
    CAN_GO_BACK = True

    def __init__(self, source: RunSource, run: BenchmarkTableRow) -> None:
        super().__init__()
        self.source = source
        self.run = run
        self.tasks: dict[str, TaskSummary] = {}
        self.docent_url: str | None = None
        self.tasks_stale = False
        self.shown_summary: TaskSummary | None = None
        self.shown_task: str | None = None
        self.detail_task: SingleTaskResponse | None = None
        self.trace_data: TaskTrace | None = None
        self.trace_expanded = False
        self.artifacts_data: TaskArtifactsResponse | None = None
        self.total_tasks = 0
        self.tab = TABS[0]

    def compose(self) -> ComposeResult:
        yield TopBar(self.source.environment)
        yield RunSummary(id="summary")
        with Horizontal(id="body"):
            yield Table(id="tasks")
            with ContentSwitcher(initial="logs", id="task-pane", classes="panel"):
                yield TaskLog()
                with VerticalScroll(id="trace"):
                    yield Static(id="trace-body")
                with VerticalScroll(id="submission"):
                    yield Static(id="submission-body")
                with VerticalScroll(id="detail"):
                    yield Static(id="detail-body")
        with Horizontal(id="search-bar"):
            yield Static("/", id="search-prompt")
            yield SearchInput()
        yield from self.footer()

    def on_mount(self) -> None:
        run = self.run
        model = f" ({shown(run.model)})" if run.model else ""
        self.query_one(TopBar).trail = (
            ("› ", "faint"),
            (short_id(run.id), "muted"),
            ("  ", "muted"),
            (shown(run.name), "text"),
            (f" · {shown(run.agent_name)}{model}", "muted"),
        )
        self.query_one(RunSummary).run = run
        table = self.query_one(Table)
        table.border_title = "Tasks"
        table.add_column("", key="status")
        table.add_column("task", key="task", width=30)
        table.add_column("", key="info")
        self._show_keys()
        self._show_tab()
        log = self.query_one(TaskLog)
        for attribute in ("scroll_y", "matches", "current"):
            self.watch(log, attribute, self._show_log_state)
        if cached := self.cache.tasks.get(run.id):
            self._show_tasks(cached)
        self.watch_run()
        self.load_tasks()
        self.set_interval(TASK_REFRESH_SECONDS, self._refresh_if_stale)

    @property
    def cache(self) -> RunCache:
        return cast("ValkyrieApp", self.app).cache

    @work(exclusive=True, group="stream")
    async def watch_run(self) -> None:
        try:
            async for snapshot in self.source.watch_run(self.run.id):
                self._apply_snapshot(snapshot)
        except ValkyrieSDKError as error:
            self.query_one(TopBar).status = ("⚠ run stream lost, reconnecting", "warning")
            self.notify(str(error), title="Tracker error", severity="error")
        if self.run.status not in FINAL_STATUSES:
            self.set_timer(RECONNECT_SECONDS, self.watch_run)

    def _apply_snapshot(self, snapshot: FetchBenchmarkResponse) -> None:
        details = snapshot.details
        previous_status = self.run.status
        counts = {status.value: count for status, count in details.task_breakdown.items()}
        if counts != self.run.task_state_counts:
            self.tasks_stale = True
        self.run = self.run.model_copy(
            update={
                "status": details.status,
                "total_tasks": details.total_tasks,
                "finished_tasks": details.finished_tasks,
                "task_state_counts": counts,
                "final_score": snapshot.final_score,
                "error_message": snapshot.error_message,
            }
        )
        self.docent_url = details.docent_reading_url
        self.query_one(RunSummary).run = self.run
        self._sync_terminal_progress(previous_status)
        self.fresh()

    def _sync_terminal_progress(self, previous_status: BenchmarkStatus) -> None:
        app = cast("ValkyrieApp", self.app)
        if self.run.status in FINAL_STATUSES:
            app.set_progress("clear")
            if previous_status not in FINAL_STATUSES:
                app.notify_terminal(
                    f"Run {status_label(self.run.status.value)}",
                    f"{self.run.name} ({short_id(self.run.id)}) · {self.run.finished_tasks}/{self.run.total_tasks}",
                )
        elif self.run.total_tasks:
            percent = round(100 * self.run.finished_tasks / self.run.total_tasks)
            has_errors = self.run.task_state_counts.get(TaskStatus.ERROR.value, 0) > 0
            app.set_progress("error" if has_errors else "normal", percent)
        else:
            app.set_progress("indeterminate")

    def on_unmount(self) -> None:
        cast("ValkyrieApp", self.app).set_progress("clear")

    def _refresh_if_stale(self) -> None:
        selected = self.tasks.get(self.shown_task) if self.shown_task else None
        if (
            (self.tasks_stale or (selected and selected.status in ACTIVE_TASKS))
            and not self.busy("tasks")
            and self.query_one(UndoBar).pending is None
        ):
            self.load_tasks()
        self._show_detail()

    @work(exclusive=True, group="tasks")
    async def load_tasks(self) -> None:
        self.tasks_stale = False
        try:
            page = await self.source.tasks(self.run.id)
        except ValkyrieSDKError as error:
            self.tasks_stale = True
            self.notify(str(error), title="Tracker error", severity="error")
            return
        self.cache.tasks[self.run.id] = page
        self._show_tasks(page)
        self._reload_shown_task()

    def _show_tasks(self, page: TasksResponse) -> None:
        ordered = sorted(page.tasks, key=_triage_key)
        self.tasks = {task.task_id: task for task in ordered}
        self.total_tasks = page.total_count
        self.refilter()

    def refilter(self) -> None:
        visible = [task for task in self.tasks.values() if self._matches(task)]
        now = cast("ValkyrieApp", self.app).now()
        self.query_one(Table).show_rows({task.task_id: _task_cells(task, now) for task in visible})
        loaded = len(self.tasks)
        count = f"{loaded} of {self.total_tasks}" if self.total_tasks > loaded else str(loaded)
        if self.filter:
            count = f"{len(visible)}/{count}"
        self.query_one(Table).border_title = f"Tasks · {count}{self.filter_label()}"
        if not visible:
            self._clear_task()

    def _clear_task(self) -> None:
        if self.shown_task is None:
            return
        self.shown_task = None
        self.workers.cancel_group(self, "logs")
        self.workers.cancel_group(self, "detail")
        self.workers.cancel_group(self, "trace")
        log = self.query_one(TaskLog)
        log.clear()
        log.border_title = ""
        self.detail_task = None
        self.trace_data = None
        self.artifacts_data = None
        self.query_one("#detail-body", Static).update("")
        self.query_one("#trace-body", Static).update("")
        self.query_one("#submission-body", Static).update("")
        self._show_log_state()
        self._show_command()

    def _matches(self, task: TaskSummary) -> bool:
        category = task.failure_category.value if task.failure_category else None
        return matches(self.filter, task.task_id, status_label(task.status.value), category, task.error_message)

    def on_data_table_row_highlighted(self, _event: Table.RowHighlighted) -> None:
        task_id = self.query_one(Table).highlighted_key()
        if task_id is None:
            return
        if task_id != self.shown_task:
            delay = 0 if self.shown_task is None else MOVE_DELAY_SECONDS
            self.shown_task = task_id
            self.shown_summary = self.tasks[task_id]
            self.load_logs(task_id, delay)
            self.load_detail(task_id, delay)
            self.load_trace(task_id, delay)
        self._show_log_state()
        self._show_command()

    def _reload_shown_task(self) -> None:
        task = self.tasks.get(self.shown_task) if self.shown_task else None
        previous = self.shown_summary
        if task is None or previous is None:
            return
        if (task.status, task.started_at) != (previous.status, previous.started_at):
            if task.started_at != previous.started_at or previous.status not in ACTIVE_TASKS:
                self.load_logs(task.task_id, 0)
            self.load_detail(task.task_id, 0)
            self.load_trace(task.task_id, 0)
        elif task.last_log_at != previous.last_log_at:
            self._show_detail()
            if task.status in ACTIVE_TASKS and self.tab == "trace":
                self.load_trace(task.task_id, 0)
        self.shown_summary = task

    @work(exclusive=True, group="logs")
    async def load_logs(self, task_id: str, delay: float) -> None:
        log = self.query_one(TaskLog)
        log.clear()
        log.border_title = escape(shown(task_id))
        task = self.tasks[task_id]
        active = task.status in ACTIVE_TASKS
        key = (self.run.id, task_id, task.started_at)
        lines = None if active else self.cache.logs.get(key)
        if lines is None:
            await asyncio.sleep(delay)
        try:
            if active:
                async for events in _batched(self.source.stream_logs(self.run.id, task_id)):
                    log.write_lines([log_line(event) for event in events])
            else:
                if lines is None:
                    lines = [log_line(event) for event in await self.source.fetch_logs(self.run.id, task_id)]
                    if self._settled(task):
                        self.cache.logs.set(key, lines)
                log.write_lines(lines)
        except ValkyrieSDKError as error:
            if active:
                log.write_line(f"⚠ log stream lost, reconnecting: {shown(str(error))}")
                self.set_timer(RECONNECT_SECONDS, lambda: self._reconnect_log(task_id))
            else:
                log.write_line(f"⚠ couldn't load the log: {shown(str(error))}")
        if not log.line_count:
            log.write_line("No log lines yet.")

    def _reconnect_log(self, task_id: str) -> None:
        if task_id == self.shown_task:
            self.load_logs(task_id, 0)

    @work(exclusive=True, group="detail")
    async def load_detail(self, task_id: str, delay: float) -> None:
        key = (self.run.id, task_id, self.tasks[task_id].started_at)
        body = self.query_one("#detail-body", Static)
        task = self.cache.details.get(key)
        now = cast("ValkyrieApp", self.app).now()
        cached_artifacts = self.cache.artifacts.get(key)
        artifacts = (
            cached_artifacts[1]
            if cached_artifacts is not None and now - cached_artifacts[0] < timedelta(minutes=4)
            else None
        )
        artifacts_fresh = cached_artifacts is not None and now - cached_artifacts[0] < timedelta(minutes=4)
        if task is None or not artifacts_fresh:
            await asyncio.sleep(delay)
            try:
                if task is None:
                    task, artifacts = await asyncio.gather(
                        self.source.task(self.run.id, task_id),
                        self.source.task_artifacts(self.run.id, task_id),
                    )
                else:
                    artifacts = await self.source.task_artifacts(self.run.id, task_id)
            except ValkyrieSDKError as error:
                if task is None:
                    self.detail_task = None
                    self.artifacts_data = None
                    body.update(Text(shown(str(error)), style=palette().error))
                    self.query_one("#submission-body", Static).update(Text(shown(str(error)), style=palette().error))
                    return
            if self._settled(self.tasks[task_id]):
                self.cache.details.set(key, task)
                self.cache.artifacts.set(key, (now, artifacts))
        self.detail_task = task
        self.artifacts_data = artifacts
        self._show_detail()
        self._show_submission()

    @work(exclusive=True, group="trace")
    async def load_trace(self, task_id: str, delay: float) -> None:
        task_summary = self.tasks[task_id]
        key = (self.run.id, task_id, task_summary.started_at)
        body = self.query_one("#trace-body", Static)
        if key in self.cache.traces and task_summary.status not in ACTIVE_TASKS:
            self.trace_data = self.cache.traces.get(key)
            self._show_trace()
            return
        body.update(Text("Loading trajectory…", style=palette().muted))
        await asyncio.sleep(delay)
        try:
            trace = await self.source.trajectory(self.run.id, task_id)
        except ValkyrieSDKError as error:
            self.trace_data = None
            body.update(Text(shown(str(error)), style=palette().error))
            return
        if self._settled(task_summary):
            self.cache.traces.set(key, trace)
        self.trace_data = trace
        self._show_trace()

    def _show_trace(self) -> None:
        self.query_one("#trace-body", Static).update(render_trace(self.trace_data, expanded=self.trace_expanded))
        self._update_tab_bar()

    def _show_submission(self) -> None:
        caps = cast("ValkyrieApp", self.app).terminal_caps
        self.query_one("#submission-body", Static).update(
            render_submission(self.detail_task, self.artifacts_data, caps=caps)
        )
        self._update_tab_bar()

    def _show_detail(self) -> None:
        if task := self.detail_task:
            summary = self.tasks.get(task.task_id)
            if (
                summary is not None
                and summary.started_at == task.started_at
                and summary.last_log_at is not None
                and (task.last_log_at is None or summary.last_log_at > task.last_log_at)
            ):
                task = task.model_copy(update={"last_log_at": summary.last_log_at})
            self.query_one("#detail-body", Static).update(_detail(task, cast("ValkyrieApp", self.app).now()))

    def restyle(self) -> None:
        super().restyle()
        self._show_detail()
        self._show_trace()
        self._show_submission()

    def _settled(self, task: TaskSummary) -> bool:
        now = cast("ValkyrieApp", self.app).now()
        return task.finished_at is not None and now - task.finished_at > SETTLED_AFTER

    def action_switch_tab(self, step: int) -> None:
        self.action_select_tab(TABS[(TABS.index(self.tab) + step) % len(TABS)])

    def action_select_tab(self, tab: str) -> None:
        self.tab = tab
        self._show_tab()
        if tab == "trace" and self.shown_task:
            task = self.tasks.get(self.shown_task)
            if task is not None and task.status in ACTIVE_TASKS:
                self.load_trace(task.task_id, 0)

    def action_open_search(self) -> None:
        self.add_class("-searching")
        self.query_one(SearchInput).focus()

    def action_clear_search(self) -> None:
        self.query_one(SearchInput).value = ""
        self.query_one(TaskLog).search("")
        self._close_search()

    @on(Input.Changed, "#search")
    def _search_changed(self, event: Input.Changed) -> None:
        self.query_one(TaskLog).search(event.value)
        self._show_command()

    @on(Input.Submitted, "#search")
    def _close_search(self) -> None:
        self.remove_class("-searching")
        self.query_one(TaskLog).focus()
        self._show_command()

    def action_back(self) -> None:
        if self.query_one(TaskLog).search_term:
            self.action_clear_search()
        else:
            super().action_back()

    def on_descendant_focus(self, _event: events.DescendantFocus) -> None:
        self._show_keys()

    def _show_keys(self) -> None:
        if isinstance(self.focused, TaskLog):
            keys = [("/", "search"), ("n N", "matches"), ("G", "follow")]
        elif self.tab == "trace":
            keys = [("v", "collapse" if self.trace_expanded else "expand"), ("R", "retry"), ("X", "stop")]
        else:
            keys = [(":", "palette"), ("/", "filter"), ("R", "retry"), ("X", "stop"), ("e", "errors")]
        self.query_one(KeyBar).show(
            ("esc", "back"), *keys, ("1-4", "tabs"), ("z", "zoom"), ("y", "copy cmd"), ("?", "keys")
        )

    def action_toggle_trace_verbose(self) -> None:
        if self.tab != "trace":
            return
        self.trace_expanded = not self.trace_expanded
        self._show_trace()
        self._show_keys()

    def _highlighted_task(self) -> TaskSummary | None:
        task_id = self.query_one(Table).highlighted_key()
        return self.tasks.get(task_id) if task_id else None

    def _replace_task(self, task: TaskSummary) -> None:
        self.tasks[task.task_id] = task
        table = self.query_one(Table)
        if task.task_id in table.rows:
            table.update_row(task.task_id, _task_cells(task, cast("ValkyrieApp", self.app).now()))

    def palette_actions(self) -> list[PaletteAction]:
        task = self._highlighted_task()
        sid = short_id(self.run.id)
        actions: list[PaletteAction] = []
        if task is not None:
            actions.append(
                PaletteAction("retry-task", f"Retry task {task.task_id}", "re-run this task", key="R", keywords="rerun")
            )
            actions.append(
                PaletteAction(
                    "retry-task-scratch",
                    "Retry task from scratch",
                    f"{task.task_id} without resume state",
                    keywords="rerun",
                )
            )
            if task.status in (*ACTIVE_TASKS, TaskStatus.PENDING):
                actions.append(
                    PaletteAction(
                        "stop-task", f"Stop task {task.task_id}", "stop only this task", key="X", keywords="cancel"
                    )
                )
        actions += [
            PaletteAction(
                "retry-run", f"Retry failed tasks ({sid})", "retry all errored/stopped tasks", keywords="rerun"
            ),
            PaletteAction("resume-run", f"Resume run ({sid})", "resume stopped/pending tasks", keywords="continue"),
        ]
        if self.run.status not in FINAL_STATUSES:
            actions += [
                PaletteAction("stop-run", f"Stop run ({sid})", "gracefully stop the run", keywords="cancel"),
                PaletteAction(
                    "force-stop-run", f"Force stop run ({sid})", "terminate sandboxes now", keywords="kill cancel"
                ),
            ]
        actions += [
            PaletteAction("tab-logs", "Switch to Logs tab", "live task logs", key="1", keywords="tab"),
            PaletteAction(
                "tab-trace", "Switch to Trace tab", "agent steps and tool calls", key="2", keywords="trajectory tab"
            ),
            PaletteAction(
                "tab-submission",
                "Switch to Submission tab",
                "evaluation, verifier output, and artifacts",
                key="3",
                keywords="eval tab",
            ),
            PaletteAction("tab-detail", "Switch to Detail tab", "task metadata and raw eval", key="4", keywords="tab"),
            PaletteAction("errors", "View grouped errors", "errors by failure category", key="e", keywords="triage"),
            PaletteAction(
                "zoom", "Toggle pane zoom", "expand right pane to full width", key="z", keywords="fullscreen"
            ),
            PaletteAction("docent", "Open Docent reading", "open in browser", key="o", keywords="browser"),
            *super().palette_actions(),
        ]
        return actions

    def run_palette_action(self, action_id: str | None) -> None:
        if action_id == "retry-task":
            self.action_retry_target()
        elif action_id == "retry-task-scratch":
            self.action_retry_target(from_scratch=True)
        elif action_id == "stop-task":
            self.action_stop_target()
        elif action_id == "retry-run":
            self._retry_whole_run()
        elif action_id == "resume-run":
            self._resume_whole_run()
        elif action_id == "stop-run":
            self._stop_whole_run()
        elif action_id == "force-stop-run":
            self._stop_whole_run(force=True)
        elif action_id and action_id.startswith("tab-"):
            self.action_select_tab(action_id.removeprefix("tab-"))
        elif action_id == "errors":
            self.action_errors()
        elif action_id == "zoom":
            self.action_zoom()
        elif action_id == "docent":
            self.action_open_docent()
        else:
            super().run_palette_action(action_id)

    def action_retry_target(self, *, from_scratch: bool = False) -> None:
        task = self._highlighted_task()
        if task is None:
            self._retry_whole_run(from_scratch=from_scratch)
            return
        cmd = retry_run_command(self.run.id, task_ids=[task.task_id], from_scratch=from_scratch)

        def proceed() -> None:
            previous = task
            self._replace_task(
                task.model_copy(
                    update={
                        "status": TaskStatus.BUILDING,
                        "finished_at": None,
                        "error_message": None,
                        "failure_category": None,
                        "execution_outcome": None,
                        "grading_outcome": None,
                        "score": None,
                    }
                )
            )

            async def commit() -> None:
                message = await self.source.retry_run(self.run.id, task_ids=[task.task_id], from_scratch=from_scratch)
                self.notify(message or f"Queued {task.task_id} for retry.")
                self.load_tasks()
                if not self.busy("watch"):
                    self.watch_run()

            self.stage_write(
                PendingWrite(
                    label=f"Retrying task {task.task_id}",
                    command=cmd,
                    commit=commit,
                    rollback=lambda: self._replace_task(previous),
                )
            )

        self.confirm_action(
            title="Retry task from scratch" if from_scratch else "Retry task",
            message=f"Retry task {task.task_id} in run {short_id(self.run.id)}?",
            command=cmd,
            confirm_label="Retry task",
            on_confirm=proceed,
        )

    def action_stop_target(self) -> None:
        task = self._highlighted_task()
        if task is not None and task.status in (*ACTIVE_TASKS, TaskStatus.PENDING):
            cmd = stop_run_command(self.run.id, task_ids=[task.task_id])

            def proceed() -> None:
                previous = task
                self._replace_task(
                    task.model_copy(
                        update={
                            "status": TaskStatus.STOPPED,
                            "execution_outcome": None,
                            "grading_outcome": None,
                            "score": None,
                        }
                    )
                )

                async def commit() -> None:
                    message = await self.source.stop_run(self.run.id, task_ids=[task.task_id])
                    self.notify(message or f"Stopped task {task.task_id}.")
                    self.load_tasks()

                self.stage_write(
                    PendingWrite(
                        label=f"Stopping task {task.task_id}",
                        command=cmd,
                        commit=commit,
                        rollback=lambda: self._replace_task(previous),
                    )
                )

            self.confirm_action(
                title="Stop task",
                message=f"Stop running task {task.task_id}?",
                command=cmd,
                confirm_label="Stop task",
                destructive=True,
                on_confirm=proceed,
            )
            return
        if task is not None:
            self.notify(f"Task {task.task_id} is not running. Use : to stop the whole run.")
            return
        self._stop_whole_run()

    def _retry_whole_run(self, *, from_scratch: bool = False) -> None:
        cmd = retry_run_command(self.run.id, from_scratch=from_scratch)
        sid = short_id(self.run.id)

        def proceed() -> None:
            previous = self.run
            self.run = self.run.model_copy(update={"status": BenchmarkStatus.IN_PROGRESS, "finished_at": None})
            self.query_one(RunSummary).run = self.run

            async def commit() -> None:
                message = await self.source.retry_run(self.run.id, from_scratch=from_scratch)
                self.notify(message or f"Retrying {sid}.")
                self.load_tasks()
                if not self.busy("watch"):
                    self.watch_run()

            def rollback() -> None:
                self.run = previous
                self.query_one(RunSummary).run = previous

            self.stage_write(
                PendingWrite(
                    label=f"Retrying failed tasks in {sid}",
                    command=cmd,
                    commit=commit,
                    rollback=rollback,
                )
            )

        self.confirm_action(
            title="Retry from scratch" if from_scratch else "Retry failed tasks",
            message=f"Retry failed tasks in run {sid}?",
            command=cmd,
            confirm_label="Retry",
            on_confirm=proceed,
        )

    def _resume_whole_run(self) -> None:
        cmd = resume_run_command(self.run.id)
        sid = short_id(self.run.id)

        def proceed() -> None:
            previous = self.run
            self.run = self.run.model_copy(update={"status": BenchmarkStatus.IN_PROGRESS, "finished_at": None})
            self.query_one(RunSummary).run = self.run

            async def commit() -> None:
                message = await self.source.resume_run(self.run.id)
                self.notify(message or f"Resumed {sid}.")
                self.load_tasks()
                if not self.busy("watch"):
                    self.watch_run()

            def rollback() -> None:
                self.run = previous
                self.query_one(RunSummary).run = previous

            self.stage_write(
                PendingWrite(
                    label=f"Resuming {sid}",
                    command=cmd,
                    commit=commit,
                    rollback=rollback,
                )
            )

        self.confirm_action(
            title="Resume run",
            message=f"Resume stopped or pending tasks in run {sid}?",
            command=cmd,
            confirm_label="Resume",
            on_confirm=proceed,
        )

    def _stop_whole_run(self, *, force: bool = False) -> None:
        if self.run.status in FINAL_STATUSES:
            self.notify(f"Run {short_id(self.run.id)} is already {status_label(self.run.status.value)}.")
            return
        cmd = stop_run_command(self.run.id, force=force)
        sid = short_id(self.run.id)

        def proceed() -> None:
            previous = self.run
            self.run = self.run.model_copy(
                update={"status": BenchmarkStatus.STOPPED if force else BenchmarkStatus.STOPPING}
            )
            self.query_one(RunSummary).run = self.run

            async def commit() -> None:
                message = await self.source.stop_run(self.run.id, force=force)
                self.notify(message or f"Stopped {sid}.")
                self.load_tasks()

            def rollback() -> None:
                self.run = previous
                self.query_one(RunSummary).run = previous

            self.stage_write(
                PendingWrite(
                    label=f"{'Force stopping' if force else 'Stopping'} run {sid}",
                    command=cmd,
                    commit=commit,
                    rollback=rollback,
                )
            )

        self.confirm_action(
            title="Force stop run" if force else "Stop run",
            message=(
                f"Terminate active sandboxes immediately for run {sid}?"
                if force
                else f"Gracefully stop active tasks in run {sid}?"
            ),
            command=cmd,
            confirm_label="Force stop" if force else "Stop run",
            destructive=True,
            on_confirm=proceed,
        )

    def action_zoom(self) -> None:
        self.toggle_class("-zoomed")

    def action_errors(self) -> None:
        if failed := failed_tasks(self.tasks.values()):
            self.app.push_screen(ErrorsScreen(self.source.environment, self.run, failed), self.show_task)
        else:
            self.notify("No task errors in this run.")

    def show_task(self, task_id: str | None) -> None:
        table = self.query_one(Table)
        if task_id is None or task_id not in self.tasks:
            return
        if task_id not in table.rows:
            self.action_clear_filter()
            self.filter = ""
            self.refilter()
        table.move_cursor(row=table.get_row_index(task_id))
        table.focus()

    def action_open_docent(self) -> None:
        url = self.docent_url
        if not url:
            self.notify("No Docent reading for this run yet.")
            return
        try:
            parts = urlparse(url)
            web = parts.scheme in ("http", "https") and bool(parts.hostname)
        except ValueError:
            web = False
        if web:
            webbrowser.open(url)
        else:
            self.notify(f"Not opening {url}: only web links open.", severity="warning")

    def _tab_label(self, index: int, tab: str) -> str:
        base = f"{index + 1} {tab.title()}"
        if tab == "trace" and self.trace_data and self.trace_data.steps:
            return f"{base} · {len(self.trace_data.steps)}"
        if tab == "submission" and self.detail_task and isinstance(self.detail_task.evaluation_result, dict):
            ev = self.detail_task.evaluation_result
            if isinstance(ev.get("resolved"), bool):
                return f"{base} · {'✓' if ev['resolved'] else '✗'}"
        return base

    def _update_tab_bar(self) -> None:
        titles: list[str] = []
        submission_failed = (
            self.detail_task is not None
            and isinstance(self.detail_task.evaluation_result, dict)
            and self.detail_task.evaluation_result.get("resolved") is False
        )
        for index, tab in enumerate(TABS):
            label = self._tab_label(index, tab)
            if tab == self.tab:
                bg = "$error" if tab == "submission" and submission_failed else "$accent"
                titles.append(f"[@click=screen.select_tab('{tab}')][bold $background on {bg}] {label} [/][/]")
            else:
                titles.append(f"[@click=screen.select_tab('{tab}')][$text-muted] {label} [/][/]")
        self.query_one(ContentSwitcher).border_title = " ".join(titles)

    def _show_tab(self) -> None:
        self.query_one(ContentSwitcher).current = self.tab
        self._update_tab_bar()
        self._show_keys()
        self._show_log_state()
        self._show_command()

    def _show_log_state(self) -> None:
        log = self.query_one(TaskLog)
        task_id = self.query_one(Table).highlighted_key()
        task = self.tasks.get(task_id) if task_id else None
        if self.tab != "logs" or task is None:
            subtitle = ""
        elif task.status not in ACTIVE_TASKS:
            subtitle = "[$text-muted]end of log[/]"
        elif log.is_vertical_scroll_end:
            subtitle = "[$accent]following[/]"
        else:
            subtitle = "[$warning]paused[/] [$text-muted]· G to follow[/]"
        if subtitle and self.tab == "logs" and log.search_term:
            subtitle = f"{_search_state(log)} [$text-muted]·[/] {subtitle}"
        self.query_one(ContentSwitcher).border_subtitle = subtitle

    def _show_command(self) -> None:
        task_id = self.query_one(Table).highlighted_key()
        task = self.tasks.get(task_id) if task_id else None
        if task is None:
            command = f"valk run show {self.run.id} --follow"
        elif self.tab in ("detail", "submission", "trace"):
            command = f"valk run task {self.run.id} {shlex.quote(task.task_id)}"
        else:
            term = self.query_one(TaskLog).search_term
            query = f" --query {shlex.quote(term)}" if term else ""
            follow = " --follow" if task.status in ACTIVE_TASKS else ""
            command = f"valk run logs {self.run.id} --task-id {shlex.quote(task.task_id)}{query}{follow}"
        self.query_one(CommandLine).show(command)


def _search_state(log: TaskLog) -> str:
    term = escape(log.search_term)
    if not log.matches:
        return f"[$error]/{term} not found[/]"
    if log.current is None:
        position = f"{len(log.matches)} matches"
    else:
        position = f"{bisect_left(log.matches, log.current) + 1}/{len(log.matches)}"
    return f"[$warning]/{term}[/] [$text-muted]{position}[/]"


def _triage_key(task: TaskSummary) -> tuple[int, str, str, str]:
    category = CATEGORY_LABEL[task.failure_category] if task.failure_category else ""
    return (TRIAGE_ORDER.index(task.status), category, task.error_message or "", task.task_id)


def _task_cells(task: TaskSummary, now: datetime) -> list[Text]:
    glyph, color = status_glyph(task.status)
    if task.failure_category:
        info = Text(CATEGORY_LABEL[task.failure_category], style=palette().error)
    elif task.status == TaskStatus.PENDING:
        info = Text()
    else:
        info = Text(ago(task.started_at, task.finished_at or now, compact=True), style=palette().faint)
    name = Text(shown(task.task_id), style=palette().text, no_wrap=True)
    if outcome := task_outcome_text(task):
        name.append(f"\n{outcome}", style=palette().muted)
    return [Text(glyph, style=color), name, info]


def log_line(event: LogEvent) -> str:
    lines = (
        CONTROL_CHARACTERS.sub("", AnsiDecoder().decode_line(line.rstrip("\r")).plain)
        for line in event.message.rstrip("\r\n").split("\n")
    )
    message = ("\n" + " " * 10).join(lines)
    return f"{event.timestamp.astimezone():%H:%M:%S}  {message}"


def _detail(task: SingleTaskResponse, now: datetime) -> Text:
    glyph, color = status_glyph(task.status)
    status = Text(f"{glyph} {status_label(task.status.value)}", style=f"bold {color}")
    if task.failure_category:
        status.append(f" · {task.failure_category.value}", style=palette().error)
    if outcome := task_outcome_text(task):
        status.append(f"\n{outcome}", style=palette().text)
    timing = f"started {task.started_at.astimezone():%H:%M:%S}"
    if task.status != TaskStatus.PENDING:
        timing += f" · ran {ago(task.started_at, task.finished_at or now)}"
    if task.last_log_at is not None:
        timing += f" · last log {ago(task.last_log_at, now, compact=True)} ago"
    lines = [
        Text(shown(task.task_id), style=f"bold {palette().text}"),
        status,
        Text(timing, style=palette().faint),
    ]
    if task.error_message:
        lines += [Text(), Text(shown(task.error_message), style=palette().error)]
    fields = [
        ("exit reason", task.agent_caused_exit_reason),
        ("evaluation", json.dumps(task.evaluation_result) if task.evaluation_result else None),
        ("id", str(task.id)),
    ]
    lines.append(Text())
    for label, value in fields:
        if value:
            lines.append(Text.assemble((f"{label:<12}", palette().muted), (shown(value), palette().text)))
    return Text("\n").join(lines)


async def _batched(events: AsyncIterator[T], size: int = 500, wait: float = 0.05) -> AsyncIterator[list[T]]:
    batch: list[T] = []
    pending: asyncio.Task[T] | None = None
    iterator = aiter(events)
    try:
        while True:
            pending = pending or asyncio.ensure_future(anext(iterator))
            done, _ = await asyncio.wait({pending}, timeout=wait if batch else None)
            if not done:
                yield batch
                batch = []
                continue
            try:
                batch.append(pending.result())
            except StopAsyncIteration:
                break
            finally:
                pending = None
            if len(batch) >= size:
                yield batch
                batch = []
    finally:
        if pending is not None:
            pending.cancel()
    if batch:
        yield batch
