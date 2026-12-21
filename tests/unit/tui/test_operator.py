from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
from uuid import UUID

import pytest
from rich.console import Console
from textual.widgets import ContentSwitcher, Input, Static

from valkyrie.sdk.errors import ValkyrieSDKError
from valkyrie.sdk.models import BenchmarkStatus, TaskStatus
from valkyrie.tui.actions import StartRunModal, UndoBar
from valkyrie.tui.app import ValkyrieApp
from valkyrie.tui.fake import FakeSource
from valkyrie.tui.inspect import render_submission, render_trace
from valkyrie.tui.run import RunScreen
from valkyrie.tui.runs import RunsScreen
from valkyrie.tui.terminal import TerminalCaps, hyperlink, osc9_4_progress, osc_notify
from valkyrie.tui.widgets import CommandLine

NOW = datetime(2026, 4, 15, 18, 0, tzinfo=timezone.utc)


def _plain(renderable) -> str:
    console = Console(width=120, record=True)
    console.print(renderable)
    return console.export_text()


async def _settle(pilot) -> None:
    for _ in range(4):
        await pilot.pause(0.1)
        await pilot.app.workers.wait_for_complete()
        await pilot.pause(0.05)


class _RecordingSource(FakeSource):
    def __init__(self, *, fail_retry: bool = False) -> None:
        super().__init__(follow=False, clock=lambda: NOW)
        self.fail_retry = fail_retry
        self.stopped: list[tuple[UUID, bool, tuple[str, ...]]] = []
        self.retried: list[tuple[UUID, tuple[str, ...], bool]] = []

    async def stop_run(self, run_id: UUID, *, force: bool = False, task_ids: Sequence[str] | None = None) -> str:
        self.stopped.append((run_id, force, tuple(task_ids or ())))
        return await super().stop_run(run_id, force=force, task_ids=task_ids)

    async def retry_run(
        self, run_id: UUID, *, task_ids: Sequence[str] | None = None, from_scratch: bool = False
    ) -> str:
        if self.fail_retry:
            raise ValkyrieSDKError("tracker unavailable")
        self.retried.append((run_id, tuple(task_ids or ()), from_scratch))
        return await super().retry_run(run_id, task_ids=task_ids, from_scratch=from_scratch)


@pytest.mark.parametrize(
    ("env", "has_progress", "notify_prefix", "has_links", "wrapped"),
    [
        ({"TERM_PROGRAM": "ghostty"}, True, "\x1b]99;", True, False),
        ({"KITTY_WINDOW_ID": "1"}, False, "\x1b]99;", True, False),
        ({"TERM_PROGRAM": "WezTerm"}, True, "\x1b]9;", True, False),
        ({"TERM": "xterm-256color"}, False, "", False, False),
        ({"TERM_PROGRAM": "ghostty", "TMUX": "/tmp/tmux"}, True, "\x1bPtmux;", True, True),
    ],
)
@pytest.mark.description(
    "Terminal capabilities emit progress, notification, hyperlink, and tmux passthrough sequences only when supported."
)
def test_terminal_protocols(
    env: dict[str, str],
    has_progress: bool,
    notify_prefix: str,
    has_links: bool,
    wrapped: bool,
) -> None:
    caps = TerminalCaps.detect(env)
    progress = osc9_4_progress("normal", 42, caps=caps)
    notice = osc_notify("Done", "Run finished", caps=caps)
    link = hyperlink("Logs", "https://example.com/logs", caps=caps)
    unsafe = hyperlink("Bad", "javascript:alert(1)", caps=caps)

    assert bool(progress) is has_progress
    assert ("9;4;1;42" in progress) is has_progress
    assert (progress.startswith("\x1bPtmux;")) is (has_progress and wrapped)
    assert notice.startswith(notify_prefix) if notify_prefix else notice == ""
    assert ("link https://example.com/logs" in str(link.style)) is has_links
    assert "link" not in str(unsafe.style)


@pytest.mark.description(
    "The command palette filters actions, launches the start modal with a live CLI preview, and creates a run."
)
async def test_command_palette_and_start_run() -> None:
    source = _RecordingSource()
    app = ValkyrieApp(source, now=lambda: NOW)
    async with app.run_test(size=(140, 38)) as pilot:
        await _settle(pilot)
        initial_count = len(app.screen.rows) if isinstance(app.screen, RunsScreen) else 0

        await pilot.press("colon")
        await pilot.pause(0.05)
        await pilot.press("s", "t", "a", "r", "t", "enter")
        await pilot.pause(0.05)
        assert isinstance(app.screen, StartRunModal)

        preview = str(app.screen.query_one("#start-cmd", Static).render())
        assert "valk run start" in preview

        await pilot.press("ctrl+g")
        await pilot.pause(0.05)
        app.screen.query_one("#start-label", Input).value = "smoke-check"
        app.screen.query_one("#start-provider", Input).value = "day"
        await pilot.pause(0.05)
        assert "--label smoke-check" in str(app.screen.query_one("#start-cmd", Static).render())

        await pilot.press("ctrl+s")
        await pilot.pause(0.05)
        assert isinstance(app.screen, StartRunModal)
        assert "Did you mean" in str(app.screen.query_one("#start-error", Static).render())

        app.screen.query_one("#start-provider", Input).value = "daytona"
        await pilot.pause(0.05)
        await pilot.press("ctrl+s")
        await pilot.pause(0.05)
        await pilot.press("n")
        await pilot.pause(0.05)
        assert isinstance(app.screen, StartRunModal)
        assert app.screen.query_one("#start-label", Input).value == "smoke-check"
        assert app.screen.query_one("#start-provider", Input).value == "daytona"

        await pilot.press("ctrl+s")
        await pilot.pause(0.05)
        await pilot.press("y")
        await _settle(pilot)

        assert isinstance(app.screen, RunsScreen)
        assert len(app.screen.rows) == initial_count + 1
        assert "valk run show" in app.screen.query_one(CommandLine).command


@pytest.mark.description(
    "Optimistic writes support immediate undo, immediate commit, and automatic rollback on failure."
)
async def test_optimistic_write_undo_commit_and_rollback() -> None:
    source = _RecordingSource(fail_retry=True)
    app = ValkyrieApp(source, now=lambda: NOW)
    async with app.run_test(size=(140, 38)) as pilot:
        await _settle(pilot)
        assert isinstance(app.screen, RunsScreen)
        run = app.screen._highlighted_run()
        assert run is not None
        original_status = run.status

        await pilot.press("X")
        await pilot.pause(0.05)
        await pilot.press("n")
        await pilot.pause(0.05)
        assert app.screen.query_one(UndoBar).pending is None

        await pilot.press("X")
        await pilot.pause(0.05)
        await pilot.press("y")
        await pilot.pause(0.05)
        assert app.screen.query_one(UndoBar).pending is not None
        assert app.screen.rows[str(run.id)].status == BenchmarkStatus.STOPPING
        assert f"valk run stop {run.id}" == app.screen.query_one(CommandLine).command

        await pilot.press("u")
        await pilot.pause(0.05)
        assert app.screen.query_one(UndoBar).pending is None
        assert app.screen.rows[str(run.id)].status == original_status
        assert source.stopped == []

        await pilot.press("X")
        await pilot.pause(0.05)
        await pilot.press("y")
        await pilot.pause(0.05)
        await pilot.press("ctrl+s")
        await _settle(pilot)
        assert len(source.stopped) == 1
        assert source.stopped[0][0] == run.id

        await pilot.press("R")
        await pilot.pause(0.05)
        await pilot.press("y")
        await pilot.pause(0.05)
        await pilot.press("ctrl+s")
        await _settle(pilot)
        assert app.screen.rows[str(run.id)].status == BenchmarkStatus.STOPPING


@pytest.mark.description("RunScreen renders Trace and Submission tabs and stages task-level retries optimistically.")
async def test_run_screen_trace_submission_and_task_writes() -> None:
    source = _RecordingSource()
    caps = TerminalCaps(progress=True, notify_osc99=True, hyperlinks=True)
    app = ValkyrieApp(source, now=lambda: NOW, terminal_caps=caps)
    async with app.run_test(size=(140, 38)) as pilot:
        await _settle(pilot)
        await pilot.press("j", "j", "j", "enter")
        await _settle(pilot)
        assert isinstance(app.screen, RunScreen)

        await pilot.press("2")
        await _settle(pilot)
        assert app.screen.query_one(ContentSwitcher).current == "trace"
        assert "steps" in _plain(render_trace(app.screen.trace_data))

        await pilot.press("v")
        await pilot.pause(0.05)
        assert app.screen.trace_expanded is True

        await pilot.press("G")
        await _settle(pilot)
        await pilot.press("3")
        await _settle(pilot)
        assert app.screen.query_one(ContentSwitcher).current == "submission"
        submission_text = _plain(render_submission(app.screen.detail_task, app.screen.artifacts_data, caps=caps))
        assert "Verifier output" in submission_text
        assert "Artifacts" in submission_text

        task = app.screen._highlighted_task()
        assert task is not None
        await pilot.press("R")
        await pilot.pause(0.05)
        await pilot.press("y")
        await pilot.pause(0.15)
        assert app.screen.tasks[task.task_id].status == TaskStatus.BUILDING
        assert f"--task-ids {task.task_id}" in app.screen.query_one(CommandLine).command

        await pilot.press("ctrl+s")
        await _settle(pilot)
        assert len(source.retried) == 1
        assert source.retried[0][1] == (task.task_id,)


@pytest.mark.description("CatalogCache serves cached entries immediately and reports staleness after the TTL expires.")
def test_catalog_cache_stale_while_revalidate(tmp_path: object) -> None:
    from pathlib import Path

    from valkyrie.tui.runs import CatalogCache

    cache_dir = Path(str(tmp_path))
    cache = CatalogCache("prod", cache_dir=cache_dir, ttl=60.0)
    assert cache.read(now=100.0) == ([], [], [], True)

    cache.write(benchmarks=["swebench-lite"], agents=["openhands"], models=["gpt-5.2"], now=100.0)
    reloaded = CatalogCache("prod", cache_dir=cache_dir, ttl=60.0)
    assert reloaded.read(now=120.0) == (["swebench-lite"], ["openhands"], ["gpt-5.2"], False)
    assert reloaded.read(now=170.0) == (["swebench-lite"], ["openhands"], ["gpt-5.2"], True)


@pytest.mark.description("Trace rendering shows a heatmap strip, formats bash calls, and deduplicates echoed answers.")
def test_render_trace_heatmap_and_deduplication() -> None:
    from valkyrie.tui.source import TaskTrace

    answer = "Apply on Form SSA-11."
    trace = TaskTrace(
        path="task-1/atif/trajectory.json",
        agent={"name": "openhands"},
        final_metrics={"total_steps": 3},
        steps=[
            {
                "step_id": 1,
                "source": "agent",
                "metrics": {"extra": {"vals": {"duration_seconds": 3.5}}},
                "tool_calls": [{"tool_call_id": "c1", "function_name": "bash", "arguments": {"command": "pytest"}}],
                "observation": {
                    "results": [{"source_call_id": "c1", "content": "1 failed", "extra": {"vals": {"exit_code": 1}}}]
                },
            },
            {
                "step_id": 2,
                "source": "agent",
                "tool_calls": [
                    {
                        "tool_call_id": "e1",
                        "function_name": "edit_file",
                        "arguments": {"path": "a.py", "old_str": "old", "new_str": "new"},
                    },
                    {
                        "tool_call_id": "e2",
                        "function_name": "edit_file",
                        "arguments": {"path": "b.py", "old_str": "x", "new_str": "y"},
                    },
                ],
                "observation": {
                    "results": [
                        {"source_call_id": "e1", "content": "Edited."},
                        {"source_call_id": "e2", "content": "Edited."},
                    ]
                },
            },
            {
                "step_id": 3,
                "source": "agent",
                "message": answer,
                "tool_calls": [
                    {
                        "tool_call_id": "c2",
                        "function_name": "submit_final_result",
                        "arguments": {"final_result": answer},
                    }
                ],
                "observation": {
                    "results": [
                        {"source_call_id": None, "content": answer},
                        {"source_call_id": "c2", "content": answer},
                    ]
                },
            },
        ],
    )
    rendered = _plain(render_trace(trace))
    expanded = _plain(render_trace(trace, expanded=True))
    assert "■" in rendered
    assert "1 failed" in rendered
    assert "$ pytest" in rendered
    assert "exit 1" in rendered
    assert rendered.count(answer) == 1
    assert rendered.count("Edited.") == 2
    assert "old_str" in expanded and "new_str" in expanded
