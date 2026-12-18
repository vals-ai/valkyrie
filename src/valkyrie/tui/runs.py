from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, cast

from rich.console import Group, RenderableType
from rich.text import Text
from textual import events, work
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal
from textual.screen import ModalScreen
from textual.widgets import OptionList
from textual.widgets.option_list import Option
from textual.reactive import reactive
from textual.markup import escape
from textual.widget import Widget

from valkyrie.sdk.errors import ValkyrieSDKError
from valkyrie.sdk.models import BenchmarkStatus, BenchmarkStatusEntry, BenchmarkTableRow, TaskStatus
from valkyrie.palette import status_label
from valkyrie.tui.actions import (
    PaletteAction,
    PendingWrite,
    StartRunInput,
    StartRunModal,
    UndoBar,
    resume_run_command,
    retry_run_command,
    start_run_command,
    stop_run_command,
)
from valkyrie.tui.theme import palette
from valkyrie.tui.browse import BrowseScreen, matches
from valkyrie.tui.datasets import DatasetsScreen
from valkyrie.tui.run import RunScreen
from valkyrie.tui.source import FINAL_STATUSES, RunSource
from valkyrie.display import ago
from valkyrie.tui.widgets import (
    CommandLine,
    KeyBar,
    Table,
    TopBar,
    progress_bar,
    run_status,
    short_id,
    shown,
    status_glyph,
)

if TYPE_CHECKING:
    from valkyrie.tui.app import ValkyrieApp

WINDOW_DAYS = (2, 7, 30)
RUN_LIMIT = 1000
STATUS_POLL_SECONDS = 3
LIST_REFRESH_SECONDS = 30
CATALOG_TTL_SECONDS = 60.0


class CatalogCache:
    def __init__(self, environment: str, *, cache_dir: Path | None = None, ttl: float = CATALOG_TTL_SECONDS) -> None:
        self._environment = environment
        self._ttl = ttl
        self._cache_dir = (
            cache_dir
            if cache_dir is not None
            else Path(os.environ.get("XDG_CACHE_HOME") or "~/.cache").expanduser() / "valkyrie"
        )
        self._benchmarks: list[str] = []
        self._agents: list[str] = []
        self._models: list[str] = []
        self._fetched_at: float = 0.0
        self._loaded_disk = False

    def _path(self) -> Path | None:
        if not self._environment or self._environment == "fake":
            return None
        slug = re.sub(r"[^a-zA-Z0-9._-]+", "_", self._environment).strip("_") or "default"
        return self._cache_dir / f"tui-catalog-{slug}.json"

    def _load_disk_once(self) -> None:
        if self._loaded_disk:
            return
        self._loaded_disk = True
        path = self._path()
        if path is None or not path.exists():
            return
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(payload, dict):
            return
        self._benchmarks = [str(item) for item in payload.get("benchmarks", []) if isinstance(item, str)]
        self._agents = [str(item) for item in payload.get("agents", []) if isinstance(item, str)]
        self._models = [str(item) for item in payload.get("models", []) if isinstance(item, str)]
        saved_at = payload.get("saved_at", 0.0)
        self._fetched_at = float(saved_at) if isinstance(saved_at, (int, float)) else 0.0

    def read(self, *, now: float | None = None) -> tuple[list[str], list[str], list[str], bool]:
        self._load_disk_once()
        current = time.time() if now is None else now
        stale = self._fetched_at <= 0.0 or (current - self._fetched_at) >= self._ttl
        return list(self._benchmarks), list(self._agents), list(self._models), stale

    def write(
        self,
        *,
        benchmarks: Sequence[str],
        agents: Sequence[str],
        models: Sequence[str],
        now: float | None = None,
    ) -> None:
        self._loaded_disk = True
        self._benchmarks = sorted({*benchmarks})
        self._agents = sorted({*agents})
        self._models = sorted({*models})
        self._fetched_at = time.time() if now is None else now
        path = self._path()
        if path is None:
            return
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(
                    {
                        "saved_at": self._fetched_at,
                        "benchmarks": self._benchmarks,
                        "agents": self._agents,
                        "models": self._models,
                    }
                ),
                encoding="utf-8",
            )
            os.chmod(tmp, 0o600)
            tmp.replace(path)
        except OSError:
            pass


COUNT_ORDER = [
    TaskStatus.FINISHED,
    TaskStatus.ERROR,
    TaskStatus.EVALUATING,
    TaskStatus.IN_PROGRESS,
    TaskStatus.BUILDING,
    TaskStatus.STOPPED,
    TaskStatus.PENDING,
]


class RunPreview(Widget):
    run: reactive[BenchmarkTableRow | None] = reactive(None)

    def render(self) -> RenderableType:
        run = self.run
        if run is None:
            return Text("No runs yet.", style=palette().muted)
        now = cast("ValkyrieApp", self.app).now()
        title = _line((shown(run.name), f"bold {palette().text}"))
        if run.label:
            title.append(f"  {shown(run.label)}", style=palette().accent)
        started = shown(" · ".join(part for part in (f"{ago(run.started_at, now)} ago", run.started_by_email) if part))
        glyph, color = status_glyph(run.status)
        status = _line((f"{glyph} {status_label(run.status.value)}", f"bold {color}"))
        if run.final_score is not None:
            status.append(f"   score {run.final_score:.3f}", style=palette().text)

        lines: list[RenderableType] = [
            title,
            _line((shown(" · ".join(part for part in (run.agent_name, run.model) if part)), palette().muted)),
            _line((started, palette().faint)),
            Text(),
            status,
        ]
        if run.total_tasks:
            percent = round(100 * run.finished_tasks / run.total_tasks)
            summary = f"  {run.finished_tasks}/{run.total_tasks}  {percent}%"
            width = max(self.content_size.width - len(summary), 8)
            lines += [
                progress_bar(run.task_state_counts, run.total_tasks, width) + Text(summary, style=palette().muted)
            ]
            lines += [Text(), *_counts(run)]
        if run.error_message:
            lines += [Text(), Text(shown(run.error_message), style=palette().error)]
        return Group(*lines)


def _line(*parts: tuple[str, str]) -> Text:
    return Text.assemble(*parts, no_wrap=True, overflow="ellipsis")


def _counts(run: BenchmarkTableRow) -> list[Text]:
    lines = []
    for status in COUNT_ORDER:
        count = run.task_state_counts.get(status.value, 0)
        if count:
            glyph, color = status_glyph(status)
            lines.append(
                Text.assemble(
                    (f"{glyph} ", color), (f"{status_label(status.value):<12}", palette().muted), f"{count:>5}"
                )
            )
    return lines


class MenuScreen(ModalScreen[str | None]):
    BINDINGS = [Binding("escape,q", "dismiss", show=False)]

    def __init__(self, heading: str, choices: dict[str, str], current: str, key: str) -> None:
        super().__init__()
        self.heading = heading
        self.choices = choices
        self.current = current
        self.close_key = key

    def compose(self) -> ComposeResult:
        colors = palette()
        options = [
            Option(
                Text.assemble(
                    ("● " if choice == self.current else "  ", colors.accent), (label, f"bold {colors.text}")
                ),
                id=choice,
            )
            for choice, label in self.choices.items()
        ]
        yield OptionList(*options, id="menu")

    def on_mount(self) -> None:
        menu = self.query_one(OptionList)
        menu.border_title = self.heading
        menu.border_subtitle = "enter picks · esc closes"
        menu.highlighted = list(self.choices).index(self.current)

    def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
        self.dismiss(event.option.id)

    def on_key(self, event: events.Key) -> None:
        if event.key == self.close_key:
            event.stop()
            self.dismiss(None)

    def on_click(self, event: events.Click) -> None:
        if event.widget is self:
            self.dismiss(None)


class RunsScreen(BrowseScreen[None]):
    BINDINGS = [
        Binding("N", "start_run", "start"),
        Binding("R", "retry_run", "retry"),
        Binding("X", "stop_run", "stop"),
        Binding("r", "reload", "reload"),
        Binding("s", "pick_window", "since"),
        Binding("c", "switch_environment", "tracker"),
        Binding("d", "open_datasets", show=False),
    ]
    KEYS: ClassVar[list[tuple[str, str]]] = [
        ("j k ↑ ↓", "move"),
        ("g G", "top, bottom"),
        ("enter", "open the run"),
        ("N", "start a new run"),
        ("R", "retry failed tasks in the highlighted run"),
        ("X", "stop the highlighted run (with undo window)"),
        ("u", "undo a pending write before it commits"),
        ("/", "filter by benchmark, agent, model, label, status or who started it"),
        ("esc", "clear the filter"),
        ("s", "pick how far back the list goes, or click it in the title. Runs still going always show"),
        ("y", "copy the command on the bottom line"),
        ("r", "reload the list"),
        ("d", "browse datasets"),
        ("c", "switch to a saved profile or a Tracker you've logged in to. Clicking its name does too"),
    ]

    def __init__(self, source: RunSource) -> None:
        super().__init__()
        self.source = source
        self.rows: dict[str, BenchmarkTableRow] = {}
        self.window_days = WINDOW_DAYS[0]
        self.capped = False
        self.fetching = False
        self.catalog = CatalogCache(source.environment.cache_key)

    def compose(self) -> ComposeResult:
        yield TopBar(self.source.environment)
        with Horizontal(id="body"):
            yield Table(id="runs")
            yield RunPreview(id="preview", classes="panel")
        yield from self.footer()

    def on_mount(self) -> None:
        table = self.query_one(Table)
        table.border_title = "Runs"
        for label, key in [("", "status"), ("id", "id"), ("benchmark", "benchmark"), ("agent", "agent")]:
            table.add_column(label, key=key)
        for label, key in [("model", "model"), ("progress", "progress"), ("", "errors"), ("age", "age")]:
            table.add_column(label, key=key)
        self.query_one(KeyBar).show(
            ("enter", "open"),
            (":", "palette"),
            ("/", "filter"),
            ("N", "start"),
            ("R", "retry"),
            ("X", "stop"),
            ("y", "copy cmd"),
            ("?", "keys"),
        )
        self.query_one(CommandLine).show("valk run list")
        self.load_runs()
        self.revalidate_catalog()
        self.set_interval(STATUS_POLL_SECONDS, self._poll_statuses_when_idle)
        self.set_interval(LIST_REFRESH_SECONDS, self._load_runs_when_idle)

    def action_switch_environment(self) -> None:
        app = cast("ValkyrieApp", self.app)
        if app.switcher is None:
            self.notify("Sample data has no Trackers to switch to.")
            return
        current = self.source.environment
        choices = app.switcher.choices()
        if current.url not in {choice.url for choice in choices}:
            choices = [current, *choices]
        if len(choices) < 2:
            self.notify("There's no other profile to switch to. `valk profile add NAME URL` saves one.")
            return
        menu = MenuScreen("Tracker", {choice.url: choice.label for choice in choices}, current.url, key="c")
        app.push_screen(menu, self._switch_to)

    def on_top_bar_badge_clicked(self) -> None:
        self.action_switch_environment()

    def _switch_to(self, url: str | None) -> None:
        if url is not None and url != self.source.environment.url:
            cast("ValkyrieApp", self.app).switch_environment(url)

    def _load_runs_when_idle(self) -> None:
        if not self.busy("runs") and self.query_one(UndoBar).pending is None:
            self.load_runs()

    def _poll_statuses_when_idle(self) -> None:
        if not self.busy("statuses") and self.query_one(UndoBar).pending is None:
            self.poll_statuses()

    @work(exclusive=True, group="runs")
    async def load_runs(self) -> None:
        if self.rows and not self.is_current:
            return
        since = self._since()
        try:
            runs = await self.source.runs(since, RUN_LIMIT)
        except ValkyrieSDKError as error:
            self.fetching = False
            self.refilter()
            self.report(error)
            return
        self.rows = {str(run.id): run for run in runs}
        self.capped = sum(run.started_at > since for run in runs) >= RUN_LIMIT
        self.fetching = False
        self.refilter()
        self.fresh()

    def refilter(self) -> None:
        table = self.query_one(Table)
        visible = {key: run for key, run in self.rows.items() if self._matches(run)}
        table.show_rows({key: self._cells(run) for key, run in visible.items()})
        count = self.filter_count(len(visible), len(self.rows)) + ("+" if self.capped else "")
        window = f"[@click=screen.pick_window]last {self.window_days} days[/]{' · loading' if self.fetching else ''}"
        table.border_title = f"Runs · {count} · {window}{self.filter_label()}"
        self._show_highlighted()

    def _matches(self, run: BenchmarkTableRow) -> bool:
        fields = (run.name, run.agent_name, run.model, run.label, status_label(run.status.value), short_id(run.id))
        return matches(self.filter, *fields, run.started_by_email)

    @work(exclusive=True, group="statuses")
    async def poll_statuses(self) -> None:
        live = [run.id for run in self.rows.values() if run.status not in FINAL_STATUSES]
        if not live or not self.is_current:
            return
        try:
            entries = await self.source.statuses(live)
        except ValkyrieSDKError as error:
            self.report(error)
            return
        table = self.query_one(Table)
        app = cast("ValkyrieApp", self.app)
        changed = False
        for entry in entries:
            key = str(entry.id)
            if key in self.rows:
                previous_status = self.rows[key].status
                changed |= previous_status != entry.status
                self._apply_status(key, entry)
                if previous_status not in FINAL_STATUSES and entry.status in FINAL_STATUSES:
                    run = self.rows[key]
                    app.notify_terminal(
                        f"Run {status_label(entry.status.value)}",
                        f"{run.name} ({short_id(run.id)}) · {entry.finished_tasks}/{entry.total_tasks}",
                    )
                if key in table.rows:
                    table.update_row(key, self._cells(self.rows[key]))
        if changed and self.filter:
            self.refilter()
        else:
            self._show_highlighted()
        self.fresh()

    def _apply_status(self, key: str, entry: BenchmarkStatusEntry) -> None:
        run = self.rows[key].model_copy(
            update={
                "status": entry.status,
                "finished_at": entry.finished_at,
                "total_tasks": entry.total_tasks,
                "finished_tasks": entry.finished_tasks,
                "task_state_counts": entry.task_state_counts,
            }
        )
        self.rows[key] = run

    def _cells(self, run: BenchmarkTableRow) -> list[Text]:
        now = cast("ValkyrieApp", self.app).now()
        if run.total_tasks:
            progress = progress_bar(run.task_state_counts, run.total_tasks, 10, compact=True)
            progress.append(f" {run.finished_tasks}/{run.total_tasks}", style=palette().muted)
        else:
            progress = Text(status_label(run.status.value), style=status_glyph(run.status)[1])
        errors = run.task_state_counts.get(TaskStatus.ERROR.value, 0)
        return [
            run_status(run.status),
            Text(short_id(run.id), style=palette().muted),
            Text(shown(run.name), style=palette().text),
            Text(shown(run.agent_name), style=palette().muted),
            Text(shown(run.model or ""), style=palette().muted),
            progress,
            Text(f"✗ {errors}" if errors else "", style=palette().error),
            Text(ago(run.started_at, now, compact=True), style=palette().faint, justify="right"),
        ]

    def on_data_table_row_highlighted(self, _event: Table.RowHighlighted) -> None:
        self._show_highlighted()

    def on_data_table_row_selected(self, event: Table.RowSelected) -> None:
        self.app.push_screen(RunScreen(self.source, self.rows[str(event.row_key.value)]))

    def action_reload(self) -> None:
        self.load_runs()
        self.revalidate_catalog()

    def action_open_datasets(self) -> None:
        self.app.push_screen(DatasetsScreen(self.source))

    def action_pick_window(self) -> None:
        choices = {str(days): f"last {days} days" for days in WINDOW_DAYS}
        self.app.push_screen(MenuScreen("Runs from", choices, str(self.window_days), key="s"), self._pick_window)

    def _pick_window(self, days: str | None) -> None:
        if days is None or int(days) == self.window_days:
            return
        self.window_days = int(days)
        since = self._since()
        self.rows = {
            key: run for key, run in self.rows.items() if run.started_at > since or run.status not in FINAL_STATUSES
        }
        self.fetching = True
        self.refilter()
        self.load_runs()

    def _since(self) -> datetime:
        return cast("ValkyrieApp", self.app).now() - timedelta(days=self.window_days)

    def _highlighted_run(self) -> BenchmarkTableRow | None:
        key = self.query_one(Table).highlighted_key()
        return self.rows.get(key) if key else None

    def _replace_row(self, run: BenchmarkTableRow) -> None:
        key = str(run.id)
        self.rows[key] = run
        table = self.query_one(Table)
        if key in table.rows:
            table.update_row(key, self._cells(run))
        self._show_highlighted()

    def palette_actions(self) -> list[PaletteAction]:
        run = self._highlighted_run()
        actions = [
            PaletteAction(
                "start", "Start new run", "configure benchmark, agent, model", key="N", keywords="launch new"
            ),
        ]
        if run is not None:
            sid = short_id(run.id)
            actions.append(PaletteAction("open", f"Open run {sid}", run.name, key="enter", keywords="inspect"))
            if run.status not in FINAL_STATUSES:
                if run.status != BenchmarkStatus.STOPPING:
                    actions.append(
                        PaletteAction(
                            "stop", f"Stop run {sid}", "gracefully stop active tasks", key="X", keywords="cancel"
                        )
                    )
                actions.append(
                    PaletteAction(
                        "force-stop", f"Force stop run {sid}", "terminate sandboxes immediately", keywords="kill cancel"
                    )
                )
            actions.append(
                PaletteAction(
                    "retry", f"Retry failed tasks {sid}", "re-run errored or stopped tasks", key="R", keywords="rerun"
                )
            )
            actions.append(
                PaletteAction(
                    "retry-scratch", f"Retry from scratch {sid}", "re-run without resume state", keywords="rerun"
                )
            )
            if run.status in (BenchmarkStatus.STOPPED, BenchmarkStatus.ERROR):
                actions.append(
                    PaletteAction(
                        "resume", f"Resume run {sid}", "continue stopped or pending tasks", keywords="continue"
                    )
                )
        actions += [
            PaletteAction("datasets", "Browse datasets", "inspect benchmark datasets", key="d", keywords="tasks"),
            PaletteAction(
                "window", "Change time window", f"currently last {self.window_days} days", key="s", keywords="since"
            ),
            PaletteAction("tracker", "Switch tracker", self.source.environment.name, key="c", keywords="environment"),
            PaletteAction("reload", "Reload runs", "refresh run list now", key="r", keywords="refresh"),
            *super().palette_actions(),
        ]
        return actions

    def run_palette_action(self, action_id: str | None) -> None:
        if action_id == "start":
            self.action_start_run()
        elif action_id == "open":
            if run := self._highlighted_run():
                self.app.push_screen(RunScreen(self.source, run))
        elif action_id == "stop":
            self.action_stop_run()
        elif action_id == "force-stop":
            self.action_stop_run(force=True)
        elif action_id == "retry":
            self.action_retry_run()
        elif action_id == "retry-scratch":
            self.action_retry_run(from_scratch=True)
        elif action_id == "resume":
            self.action_resume_run()
        elif action_id == "datasets":
            self.action_open_datasets()
        elif action_id == "window":
            self.action_pick_window()
        elif action_id == "tracker":
            self.action_switch_environment()
        elif action_id == "reload":
            self.action_reload()
        else:
            super().run_palette_action(action_id)

    def action_start_run(self) -> None:
        run = self._highlighted_run()
        cached_benchmarks, cached_agents, cached_models, stale = self.catalog.read()
        benchmarks = sorted({*cached_benchmarks, *(item.name for item in self.rows.values())})
        agents = sorted({*cached_agents, *(item.agent_name for item in self.rows.values())})
        models = sorted({*cached_models, *(item.model for item in self.rows.values() if item.model)})
        modal = StartRunModal(
            benchmark=run.name if run else (benchmarks[0] if benchmarks else ""),
            agent=run.agent_name if run else (agents[0] if agents else ""),
            model=(run.model or "") if run else "",
            benchmarks=benchmarks,
            agents=agents,
            models=models,
            on_refresh=self.revalidate_catalog,
        )
        self.app.push_screen(modal, self._on_start_run)
        if stale:
            self.revalidate_catalog(modal)

    @work(exclusive=True, group="catalog")
    async def revalidate_catalog(self, modal: StartRunModal | None = None) -> None:
        raw_benchmarks, raw_agents = await asyncio.gather(
            self.source.benchmarks(),
            self.source.agents(),
            return_exceptions=True,
        )
        benchmarks_ok = isinstance(raw_benchmarks, list)
        agents_ok = isinstance(raw_agents, list)
        if not benchmarks_ok and not agents_ok:
            return
        cached_benchmarks, cached_agents, cached_models, _ = self.catalog.read()
        benchmarks = sorted(set(raw_benchmarks)) if benchmarks_ok else cached_benchmarks
        agents = sorted(set(raw_agents)) if agents_ok else cached_agents
        models = sorted({*cached_models, *(item.model for item in self.rows.values() if item.model)})
        self.catalog.write(benchmarks=benchmarks, agents=agents, models=models)
        if modal is not None and modal.is_mounted:
            modal.update_choices(benchmarks=benchmarks, agents=agents, models=models)

    def _on_start_run(self, params: StartRunInput | None) -> None:
        if params is None:
            return
        self.query_one(CommandLine).show(start_run_command(params))
        self._launch_run(params)

    @work(group="writes")
    async def _launch_run(self, params: StartRunInput) -> None:
        try:
            created = await self.source.start_run(
                benchmark=params.benchmark,
                agent=params.agent,
                model=params.model,
                provider=params.provider,
                concurrency=params.concurrency,
                dataset=params.dataset,
                label=params.label,
            )
        except ValkyrieSDKError as error:
            self.notify(str(error), title="Start failed", severity="error")
            return
        self.rows = {str(created.id): created, **self.rows}
        self.refilter()
        self.notify(f"Started {created.name} ({short_id(created.id)}).")

    def action_stop_run(self, *, force: bool = False) -> None:
        run = self._highlighted_run()
        if run is None:
            return
        if run.status in FINAL_STATUSES:
            self.notify(f"Run {short_id(run.id)} is already {status_label(run.status.value)}.")
            return
        cmd = stop_run_command(run.id, force=force)
        sid = short_id(run.id)

        def proceed() -> None:
            previous = run
            optimistic = run.model_copy(
                update={"status": BenchmarkStatus.STOPPED if force else BenchmarkStatus.STOPPING}
            )
            self._replace_row(optimistic)

            async def commit() -> None:
                message = await self.source.stop_run(run.id, force=force)
                self.notify(message or f"Stopped {sid}.")
                self.load_runs()

            self.stage_write(
                PendingWrite(
                    label=f"{'Force stopping' if force else 'Stopping'} {sid} ({run.name})",
                    command=cmd,
                    commit=commit,
                    rollback=lambda: self._replace_row(previous),
                )
            )

        self.confirm_action(
            title="Force stop run" if force else "Stop run",
            message=(
                f"Terminate active sandboxes immediately for {sid} ({run.name})?"
                if force
                else f"Gracefully stop active tasks in {sid} ({run.name})?"
            ),
            command=cmd,
            confirm_label="Force stop" if force else "Stop run",
            destructive=True,
            on_confirm=proceed,
        )

    def action_retry_run(self, *, from_scratch: bool = False) -> None:
        run = self._highlighted_run()
        if run is None:
            return
        cmd = retry_run_command(run.id, from_scratch=from_scratch)
        sid = short_id(run.id)

        def proceed() -> None:
            previous = run
            self._replace_row(run.model_copy(update={"status": BenchmarkStatus.IN_PROGRESS, "finished_at": None}))

            async def commit() -> None:
                message = await self.source.retry_run(run.id, from_scratch=from_scratch)
                self.notify(message or f"Retrying {sid}.")
                self.load_runs()

            self.stage_write(
                PendingWrite(
                    label=f"Retrying {sid} ({run.name})",
                    command=cmd,
                    commit=commit,
                    rollback=lambda: self._replace_row(previous),
                )
            )

        self.confirm_action(
            title="Retry from scratch" if from_scratch else "Retry run",
            message=(
                f"Re-run failed tasks from scratch for {sid} ({run.name})?"
                if from_scratch
                else f"Retry failed or stopped tasks in {sid} ({run.name})?"
            ),
            command=cmd,
            confirm_label="Retry",
            on_confirm=proceed,
        )

    def action_resume_run(self) -> None:
        run = self._highlighted_run()
        if run is None:
            return
        cmd = resume_run_command(run.id)
        sid = short_id(run.id)

        def proceed() -> None:
            previous = run
            self._replace_row(run.model_copy(update={"status": BenchmarkStatus.IN_PROGRESS, "finished_at": None}))

            async def commit() -> None:
                message = await self.source.resume_run(run.id)
                self.notify(message or f"Resumed {sid}.")
                self.load_runs()

            self.stage_write(
                PendingWrite(
                    label=f"Resuming {sid} ({run.name})",
                    command=cmd,
                    commit=commit,
                    rollback=lambda: self._replace_row(previous),
                )
            )

        self.confirm_action(
            title="Resume run",
            message=f"Resume stopped or pending tasks in {sid} ({run.name})?",
            command=cmd,
            confirm_label="Resume",
            on_confirm=proceed,
        )

    def _show_highlighted(self) -> None:
        key = self.query_one(Table).highlighted_key()
        run = self.rows.get(key) if key else None
        preview = self.query_one(RunPreview)
        preview.run = run
        preview.border_title = f"{short_id(run.id)} · {escape(shown(run.name))}" if run else ""
        self.query_one(CommandLine).show(f"valk run show {run.id} --follow" if run else "valk run list")
