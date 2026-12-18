from __future__ import annotations

import difflib
import shlex
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import cast
from uuid import UUID

from rich.text import Text
from textual import events, on
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.reactive import reactive
from textual.screen import ModalScreen
from textual.timer import Timer
from textual.widget import Widget
from textual.widgets import Button, Input, OptionList, Static
from textual.widgets.option_list import Option

from valkyrie.tui.theme import palette
from valkyrie.tui.widgets import shown

UNDO_SECONDS = 4


@dataclass(frozen=True)
class PaletteAction:
    id: str
    title: str
    hint: str
    key: str = ""
    keywords: str = ""


@dataclass(frozen=True)
class StartRunInput:
    benchmark: str
    agent: str
    model: str | None = None
    provider: str | None = None
    concurrency: int = 5
    dataset: str | None = None
    label: str | None = None


@dataclass
class PendingWrite:
    label: str
    command: str
    commit: Callable[[], Awaitable[None]]
    rollback: Callable[[], None]
    remaining: int = UNDO_SECONDS


def start_run_command(params: StartRunInput) -> str:
    parts = ["valk", "run", "start", "--agent", shlex.quote(params.agent), "--benchmark", shlex.quote(params.benchmark)]
    if params.model:
        parts += ["--model", shlex.quote(params.model)]
    if params.provider:
        parts += ["--provider", shlex.quote(params.provider)]
    if params.concurrency != 5:
        parts += ["--concurrency", str(params.concurrency)]
    if params.dataset:
        parts += ["--dataset", shlex.quote(params.dataset)]
    if params.label:
        parts += ["--label", shlex.quote(params.label)]
    return " ".join(parts)


def stop_run_command(run_id: UUID, *, force: bool = False, task_ids: Sequence[str] | None = None) -> str:
    parts = ["valk", "run", "stop", str(run_id)]
    if force:
        parts.append("--force")
    if task_ids:
        parts += ["--task-ids", shlex.quote(",".join(task_ids))]
    return " ".join(parts)


def retry_run_command(run_id: UUID, *, task_ids: Sequence[str] | None = None, from_scratch: bool = False) -> str:
    parts = ["valk", "run", "retry", str(run_id)]
    if from_scratch:
        parts.append("--from-scratch")
    if task_ids:
        parts += ["--task-ids", shlex.quote(",".join(task_ids))]
    return " ".join(parts)


def resume_run_command(run_id: UUID, *, task_ids: Sequence[str] | None = None) -> str:
    parts = ["valk", "run", "resume", str(run_id)]
    if task_ids:
        parts += ["--task-ids", shlex.quote(",".join(task_ids))]
    return " ".join(parts)


def _fuzzy_score(query: str, action: PaletteAction) -> int | None:
    needle = query.strip().lower()
    if not needle:
        return 0
    haystack = f"{action.title} {action.hint} {action.key} {action.keywords}".lower()
    if all(token in haystack for token in needle.split()):
        return 0 if action.title.lower().startswith(needle) else 1
    iterator = iter(haystack)
    if all(char in iterator for char in needle.replace(" ", "")):
        return 2
    return None


class UndoBar(Widget):
    pending: reactive[PendingWrite | None] = reactive(None)
    remaining: reactive[int] = reactive(0)

    def __init__(self) -> None:
        super().__init__(id="undo-bar")
        self._timer: Timer | None = None
        self._on_commit: Callable[[PendingWrite], object] | None = None

    def stage(self, write: PendingWrite, on_commit: Callable[[PendingWrite], object]) -> None:
        if self.pending is not None:
            self.commit_now()
        self._on_commit = on_commit
        self.pending = write
        self.remaining = write.remaining
        self.add_class("-active")
        self._timer = self.set_interval(1, self._tick)

    def _tick(self) -> None:
        if self.pending is None:
            self._stop_timer()
            return
        self.remaining -= 1
        if self.remaining <= 0:
            self.commit_now()

    def undo(self) -> bool:
        write = self.pending
        if write is None:
            return False
        self._clear()
        write.rollback()
        return True

    def commit_now(self) -> bool:
        write = self.pending
        callback = self._on_commit
        if write is None or callback is None:
            return False
        self._clear()
        callback(write)
        return True

    def _stop_timer(self) -> None:
        if self._timer is not None:
            self._timer.stop()
            self._timer = None

    def _clear(self) -> None:
        self._stop_timer()
        self.pending = None
        self._on_commit = None
        self.remaining = 0
        self.remove_class("-active")

    def render(self) -> Text:
        write = self.pending
        if write is None:
            return Text()
        colors = palette()
        return Text.assemble(
            ("● ", f"bold {colors.warning}"),
            (shown(write.label), f"bold {colors.text}"),
            (f"  ({self.remaining}s)   ", colors.muted),
            (" u ", f"bold {colors.accent} on {colors.surface}"),
            (" undo   ", colors.muted),
            (" ctrl+s ", f"bold {colors.warning} on {colors.surface}"),
            (" commit now", colors.muted),
        )


class CommandPaletteScreen(ModalScreen[str | None]):
    BINDINGS = [
        Binding("escape", "dismiss(None)", show=False),
        Binding("up,ctrl+p", "move(-1)", show=False, priority=True),
        Binding("down,ctrl+n", "move(1)", show=False, priority=True),
    ]

    def __init__(self, actions: Sequence[PaletteAction], *, heading: str = "Command palette") -> None:
        super().__init__()
        self.actions = list(actions)
        self.heading = heading
        self._visible: list[PaletteAction] = list(actions)

    def compose(self) -> ComposeResult:
        with Vertical(id="palette"):
            with Horizontal(id="palette-input-row"):
                yield Static(":", id="palette-prompt")
                yield Input(placeholder="Type a command...", id="palette-input")
            yield OptionList(id="palette-list")

    def on_mount(self) -> None:
        box = self.query_one("#palette")
        box.border_title = self.heading
        box.border_subtitle = "↑↓ move · enter runs · esc closes"
        self._populate("")
        self.query_one("#palette-input", Input).focus()

    def _populate(self, query: str) -> None:
        scored = [
            (score, index, action)
            for index, action in enumerate(self.actions)
            if (score := _fuzzy_score(query, action)) is not None
        ]
        scored.sort(key=lambda item: (item[0], item[1]))
        self._visible = [action for _, _, action in scored]
        colors = palette()
        option_list = self.query_one("#palette-list", OptionList)
        option_list.clear_options()
        if not self._visible:
            option_list.add_option(Option(Text("No matching commands", style=colors.muted), disabled=True))
            return
        title_width = max((len(action.title) for action in self._visible), default=24)
        for action in self._visible:
            key = f"{action.key:<6}" if action.key else "      "
            label = Text.assemble(
                (key, f"bold {colors.accent}"),
                (f"{action.title:<{title_width}}  ", f"bold {colors.text}"),
                (action.hint, colors.muted),
                no_wrap=True,
                overflow="ellipsis",
            )
            option_list.add_option(Option(label, id=action.id))
        option_list.highlighted = 0

    def action_move(self, step: int) -> None:
        option_list = self.query_one("#palette-list", OptionList)
        if not self._visible:
            return
        current = option_list.highlighted or 0
        option_list.highlighted = (current + step) % len(self._visible)

    @on(Input.Changed, "#palette-input")
    def _changed(self, event: Input.Changed) -> None:
        self._populate(event.value)

    @on(Input.Submitted, "#palette-input")
    def _submitted(self) -> None:
        option_list = self.query_one("#palette-list", OptionList)
        if self._visible and option_list.highlighted is not None:
            self.dismiss(self._visible[option_list.highlighted].id)

    def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
        if event.option.id:
            self.dismiss(event.option.id)

    def on_click(self, event: events.Click) -> None:
        if event.widget is self:
            self.dismiss(None)


class ConfirmModal(ModalScreen[bool]):
    BINDINGS = [
        Binding("y", "confirm", show=False),
        Binding("enter", "confirm", show=False),
        Binding("n", "cancel", show=False),
        Binding("escape", "cancel", show=False),
    ]

    def __init__(
        self,
        *,
        title: str,
        message: str,
        command: str,
        confirm_label: str = "Confirm",
        destructive: bool = False,
    ) -> None:
        super().__init__()
        self._title = title
        self._message = message
        self._command = command
        self._confirm_label = confirm_label
        self._destructive = destructive

    def compose(self) -> ComposeResult:
        with Vertical(id="confirm-modal", classes="-destructive" if self._destructive else ""):
            yield Static(self._message, id="confirm-message", markup=False)
            yield Static("", id="confirm-cmd")
            with Horizontal(id="confirm-buttons"):
                yield Button(
                    self._confirm_label,
                    variant="error" if self._destructive else "primary",
                    id="confirm-yes",
                    compact=True,
                )
                yield Button("Cancel", id="confirm-no", compact=True)

    def on_mount(self) -> None:
        box = self.query_one("#confirm-modal")
        box.border_title = self._title
        box.border_subtitle = "y / enter confirm · n / esc cancel"
        colors = palette()
        prompt_color = colors.error if self._destructive else colors.accent
        self.query_one("#confirm-cmd", Static).update(
            Text.assemble(("$ ", f"bold {prompt_color}"), (self._command, colors.muted))
        )
        self.query_one("#confirm-yes", Button).focus()

    def action_confirm(self) -> None:
        self.dismiss(True)

    def action_cancel(self) -> None:
        self.dismiss(False)

    @on(Button.Pressed, "#confirm-yes")
    def _yes(self) -> None:
        self.dismiss(True)

    @on(Button.Pressed, "#confirm-no")
    def _no(self) -> None:
        self.dismiss(False)

    def on_click(self, event: events.Click) -> None:
        if event.widget is self:
            self.dismiss(False)


DEFAULT_PROVIDERS = ("daytona_v2", "modal", "daytona", "docker")

PROVIDER_HINTS: dict[str, str] = {
    "daytona_v2": "recommended",
    "modal": "serverless",
    "daytona": "legacy",
    "docker": "local",
}

FIELD_TITLES: dict[str, str] = {
    "start-benchmark": "Benchmarks",
    "start-agent": "Agents",
    "start-model": "Models",
    "start-provider": "Providers",
}


class StartRunModal(ModalScreen[StartRunInput | None]):
    BINDINGS = [
        Binding("escape", "dismiss(None)", show=False),
        Binding("ctrl+s", "submit", show=False, priority=True),
        Binding("ctrl+g", "toggle_more", show=False, priority=True),
        Binding("ctrl+o", "toggle_more", show=False, priority=True),
        Binding("ctrl+r", "refresh_catalog", show=False, priority=True),
        Binding("down", "suggest_move(1)", show=False, priority=True),
        Binding("up", "suggest_move(-1)", show=False, priority=True),
    ]

    def __init__(
        self,
        *,
        benchmark: str = "",
        agent: str = "",
        model: str = "",
        provider: str = "",
        benchmarks: Sequence[str] = (),
        agents: Sequence[str] = (),
        models: Sequence[str] = (),
        providers: Sequence[str] = DEFAULT_PROVIDERS,
        on_refresh: Callable[[StartRunModal], object] | None = None,
    ) -> None:
        super().__init__()
        self._initial_benchmark = benchmark
        self._initial_agent = agent
        self._initial_model = model
        self._initial_provider = provider
        self._on_refresh = on_refresh
        self._choices: dict[str, list[str]] = {
            "start-benchmark": list(benchmarks),
            "start-agent": list(agents),
            "start-model": list(models),
            "start-provider": list(providers),
        }
        self._active_field: str | None = "start-benchmark"
        self._visible_suggestions: list[str] = []
        self._suggestion_navigated = False
        self._more_open = False
        self._acknowledged_fields: set[tuple[str, str]] = set()

    def compose(self) -> ComposeResult:
        with Vertical(id="start-modal"):
            yield Static("", id="start-brand")
            with Horizontal(classes="form-pair"):
                with Vertical(classes="form-field"):
                    yield Static("benchmark", classes="form-label")
                    yield Input(value=self._initial_benchmark, placeholder="e.g. terminal-bench", id="start-benchmark")
                with Vertical(classes="form-field form-field-right"):
                    yield Static("agent", classes="form-label")
                    yield Input(value=self._initial_agent, placeholder="e.g. openhands", id="start-agent")
            with Horizontal(classes="form-pair"):
                with Vertical(classes="form-field"):
                    yield Static("model", classes="form-label")
                    yield Input(value=self._initial_model, placeholder="optional model override", id="start-model")
                with Vertical(classes="form-field form-field-right"):
                    yield Static("provider", classes="form-label")
                    yield Input(
                        value=self._initial_provider, placeholder="default sandbox provider", id="start-provider"
                    )
            yield OptionList(id="start-suggest")
            yield Button("", id="start-more-toggle", compact=True)
            with Vertical(id="start-advanced"):
                with Horizontal(classes="form-pair"):
                    with Vertical(classes="form-field"):
                        yield Static("concurrency", classes="form-label")
                        yield Input(value="5", placeholder="5", id="start-concurrency")
                    with Vertical(classes="form-field form-field-right"):
                        yield Static("dataset", classes="form-label")
                        yield Input(placeholder="optional dataset name", id="start-dataset")
                with Horizontal(classes="form-pair"):
                    with Vertical(classes="form-field"):
                        yield Static("label", classes="form-label")
                        yield Input(placeholder="optional run label", id="start-label")
            yield Static("", id="start-error")
            yield Static("", id="start-cmd")
            with Horizontal(id="start-buttons"):
                yield Button("Start run", variant="primary", id="start-submit", compact=True)
                yield Button("Cancel", id="start-cancel", compact=True)

    def on_mount(self) -> None:
        box = self.query_one("#start-modal")
        box.border_title = "Start run"
        box.border_subtitle = "↑↓ pick · tab next · ctrl+g more · ctrl+r refresh · ctrl+s launch · esc close"
        colors = palette()
        self.query_one("#start-brand", Static).update(
            Text.assemble(
                ("◆ ", colors.accent),
                ("valkyrie", f"bold {colors.text}"),
                ("  launch benchmark run", colors.muted),
            )
        )
        self._render_more_toggle()
        self._refresh_preview()
        self.query_one("#start-benchmark", Input).focus()
        self._refresh_suggestions("start-benchmark")

    def _render_more_toggle(self) -> None:
        colors = palette()
        if self._more_open:
            label = Text.assemble(("▾ More options  ", f"bold {colors.muted}"), ("ctrl+g", colors.accent))
        else:
            label = Text.assemble(
                ("▸ More options  ", f"bold {colors.muted}"),
                ("concurrency · dataset · label  ", colors.faint),
                ("ctrl+g", colors.accent),
            )
        self.query_one("#start-more-toggle", Button).label = label
        self.query_one("#start-advanced").set_class(self._more_open, "-open")

    @on(Button.Pressed, "#start-more-toggle")
    def action_toggle_more(self) -> None:
        self._more_open = not self._more_open
        self._render_more_toggle()

    def action_refresh_catalog(self) -> None:
        if self._on_refresh is not None:
            self._on_refresh(self)
            self.notify("Refreshing benchmarks and agents…")

    @staticmethod
    def _highlight_match(item: str, query: str) -> Text:
        colors = palette()
        text = Text("  ")
        if not query:
            text.append(item, style=f"bold {colors.text}")
            return text
        lower = item.lower()
        idx = lower.find(query)
        if idx < 0:
            text.append(item, style=f"bold {colors.text}")
            return text
        if idx > 0:
            text.append(item[:idx], style=colors.text)
        text.append(item[idx : idx + len(query)], style=f"bold underline {colors.accent}")
        if idx + len(query) < len(item):
            text.append(item[idx + len(query) :], style=colors.text)
        return text

    def update_choices(
        self,
        *,
        benchmarks: Sequence[str] | None = None,
        agents: Sequence[str] | None = None,
        models: Sequence[str] | None = None,
    ) -> None:
        if benchmarks is not None:
            self._choices["start-benchmark"] = list(benchmarks)
        if agents is not None:
            self._choices["start-agent"] = list(agents)
        if models is not None:
            self._choices["start-model"] = list(models)
        if self.is_mounted and self._active_field:
            self._refresh_suggestions(self._active_field)

    def _refresh_suggestions(self, field_id: str | None) -> None:
        self._active_field = field_id
        menu = self.query_one("#start-suggest", OptionList)
        candidates = self._choices.get(field_id or "", [])
        if not field_id or not candidates:
            self._visible_suggestions = []
            menu.display = False
            return
        query = self.query_one(f"#{field_id}", Input).value.strip().lower()
        matches = sorted(
            (item for item in candidates if not query or query in item.lower()),
            key=lambda item: (item.lower() != query, not item.lower().startswith(query)),
        )
        if not matches and query:
            matches = self._closest_matches(query, candidates)
        self._suggestion_navigated = False
        if not matches or (len(matches) == 1 and matches[0].lower() == query):
            self._visible_suggestions = []
            menu.display = False
            return
        self._visible_suggestions = matches[:6]
        colors = palette()
        title = FIELD_TITLES.get(field_id, "Suggestions")
        menu.border_title = f"{title} · {len(matches)}"
        menu.border_subtitle = "↑↓ pick · tab/enter fill"
        menu.clear_options()
        pad_width = max((len(item) for item in self._visible_suggestions), default=16) + 4
        for item in self._visible_suggestions:
            row = self._highlight_match(item, query)
            hint = PROVIDER_HINTS.get(item, "") if field_id == "start-provider" else ""
            if item.lower() == query:
                hint = "current"
            if hint:
                row.append(" " * max(2, pad_width - len(item)))
                row.append(hint, style=colors.faint)
            menu.add_option(Option(row, id=item))
        menu.highlighted = 0
        menu.display = True

    def action_suggest_move(self, step: int) -> None:
        menu = self.query_one("#start-suggest", OptionList)
        if not menu.display or not self._visible_suggestions:
            return
        if not self._suggestion_navigated:
            menu.highlighted = 0 if step > 0 else len(self._visible_suggestions) - 1
            self._suggestion_navigated = True
            return
        current = menu.highlighted or 0
        menu.highlighted = (current + step) % len(self._visible_suggestions)

    def _apply_suggestion(self, value: str, *, advance: bool = False) -> None:
        if not self._active_field:
            return
        field = self.query_one(f"#{self._active_field}", Input)
        field.value = value
        self.query_one("#start-suggest", OptionList).display = False
        self._visible_suggestions = []
        self._refresh_preview()
        if advance:
            self.focus_next()
        else:
            field.focus()

    def _current_input(self) -> tuple[StartRunInput | None, str]:
        benchmark = self.query_one("#start-benchmark", Input).value.strip()
        agent = self.query_one("#start-agent", Input).value.strip()
        model = self.query_one("#start-model", Input).value.strip() or None
        provider = self.query_one("#start-provider", Input).value.strip() or None
        dataset = self.query_one("#start-dataset", Input).value.strip() or None
        label = self.query_one("#start-label", Input).value.strip() or None
        raw_concurrency = self.query_one("#start-concurrency", Input).value.strip() or "5"
        try:
            concurrency = int(raw_concurrency)
        except ValueError:
            return None, "Concurrency must be a positive integer."
        if concurrency < 1:
            return None, "Concurrency must be at least 1."
        if not benchmark or not agent:
            return None, "Benchmark and agent are required."
        return StartRunInput(benchmark, agent, model, provider, concurrency, dataset, label), ""

    def _refresh_preview(self) -> None:
        colors = palette()
        parsed, error = self._current_input()
        preview = self.query_one("#start-cmd", Static)
        error_view = self.query_one("#start-error", Static)
        if parsed is not None:
            preview.update(Text.assemble(("$ ", f"bold {colors.accent}"), (start_run_command(parsed), colors.muted)))
            error_view.update("")
            error_view.display = False
        else:
            preview.update(Text("$ valk run start --agent <agent> --benchmark <benchmark>", style=colors.faint))
            if error and (
                self.query_one("#start-benchmark", Input).value or self.query_one("#start-agent", Input).value
            ):
                error_view.update(Text(error, style=colors.error))
                error_view.display = True
            else:
                error_view.update("")
                error_view.display = False

    @on(events.DescendantFocus)
    def _focus_changed(self, event: events.DescendantFocus) -> None:
        if isinstance(event.widget, Input):
            self._refresh_suggestions(event.widget.id)

    @staticmethod
    def _closest_matches(value: str, choices: Sequence[str]) -> list[str]:
        needle = value.strip().lower()
        if not needle:
            return []
        direct = [item for item in choices if needle in item.lower()]
        if direct:
            direct.sort(key=lambda item: (not item.lower().startswith(needle), len(item)))
            return direct[:2]
        lower_map = {item.lower(): item for item in choices}
        return [lower_map[hit] for hit in difflib.get_close_matches(needle, list(lower_map), n=2, cutoff=0.5)]

    def _validate_before_submit(self, params: StartRunInput) -> tuple[str | None, str, str]:
        for field_id, label, value in (
            ("start-provider", "provider", params.provider or ""),
            ("start-benchmark", "benchmark", params.benchmark),
            ("start-agent", "agent", params.agent),
            ("start-model", "model", params.model or ""),
        ):
            choices = self._choices.get(field_id, [])
            if value and choices and value not in choices and (field_id, value) not in self._acknowledged_fields:
                near = self._closest_matches(value, choices)
                if near:
                    suggestion = " or ".join(near)
                    msg = f'Unknown {label} "{value}". Did you mean {suggestion}? Press ctrl+s again to use it anyway.'
                else:
                    msg = f'"{value}" is not in the loaded {label} list. Press ctrl+s again to use it anyway.'
                return field_id, value, msg
        return None, "", ""

    @on(Input.Changed)
    def _field_changed(self, event: Input.Changed) -> None:
        if event.input.id:
            self._acknowledged_fields = {entry for entry in self._acknowledged_fields if entry[0] != event.input.id}
        self._refresh_preview()
        if event.input is self.focused:
            self._refresh_suggestions(event.input.id)

    def _pending_suggestion(self, field: Input) -> str | None:
        menu = self.query_one("#start-suggest", OptionList)
        typed = field.value.strip().lower()
        exact = any(item.lower() == typed for item in self._choices.get(field.id or "", ()))
        if (
            menu.display
            and self._visible_suggestions
            and menu.highlighted is not None
            and (self._suggestion_navigated or (bool(typed) and not exact))
        ):
            return self._visible_suggestions[menu.highlighted]
        return None

    def on_key(self, event: events.Key) -> None:
        if event.key != "tab" or not isinstance(self.focused, Input):
            return
        if (suggestion := self._pending_suggestion(self.focused)) is not None:
            event.prevent_default()
            event.stop()
            self._apply_suggestion(suggestion, advance=True)

    @on(Input.Submitted)
    def _field_submitted(self, event: Input.Submitted) -> None:
        if (suggestion := self._pending_suggestion(event.input)) is not None:
            self._apply_suggestion(suggestion)
            return
        if event.input.id in ("start-provider", "start-label") and not self._more_open:
            self.action_submit()
        elif event.input.id == "start-label":
            self.action_submit()
        else:
            self.focus_next()

    @on(OptionList.OptionSelected, "#start-suggest")
    def _suggestion_selected(self, event: OptionList.OptionSelected) -> None:
        if event.option.id:
            self._apply_suggestion(event.option.id)

    @on(Button.Pressed, "#start-submit")
    def action_submit(self) -> None:
        parsed, error = self._current_input()
        if parsed is None:
            error_view = self.query_one("#start-error", Static)
            error_view.update(Text(error, style=palette().error))
            error_view.display = True
            return
        bad_field, bad_value, nudge = self._validate_before_submit(parsed)
        if bad_field is not None:
            self._acknowledged_fields.add((bad_field, bad_value))
            error_view = self.query_one("#start-error", Static)
            error_view.update(Text(nudge, style=palette().warning))
            error_view.display = True
            self.query_one(f"#{bad_field}", Input).focus()
            self._refresh_suggestions(bad_field)
            return
        cmd = start_run_command(parsed)
        summary = f"Start {parsed.benchmark} with {parsed.agent}"
        if parsed.model:
            summary += f" ({parsed.model})"
        if parsed.provider:
            summary += f" on {parsed.provider}"

        def _after_confirm(confirmed: bool | None) -> None:
            if confirmed:
                self.dismiss(parsed)

        self.app.push_screen(
            ConfirmModal(
                title="Confirm start run",
                message=f"{summary}?",
                command=cmd,
                confirm_label="Start run",
            ),
            _after_confirm,
        )

    @on(Button.Pressed, "#start-cancel")
    def _cancel(self) -> None:
        self.dismiss(None)

    def on_click(self, event: events.Click) -> None:
        if event.widget is self:
            self.dismiss(None)


def copy_text(app: object, text: str) -> None:
    cast(Callable[[str], None], getattr(app, "copy"))(text)
