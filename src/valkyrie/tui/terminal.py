from __future__ import annotations

import os
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import urlparse

from rich.text import Text
from textual.app import App

ProgressState = Literal["clear", "normal", "error", "indeterminate", "paused"]

_PROGRESS_CODE: dict[ProgressState, int] = {
    "clear": 0,
    "normal": 1,
    "error": 2,
    "indeterminate": 3,
    "paused": 4,
}
_OSC_UNSAFE = re.compile(r"[\x00-\x1f\x7f;]")


@dataclass(frozen=True)
class TerminalCaps:
    progress: bool = False
    notify_osc99: bool = False
    notify_osc9: bool = False
    hyperlinks: bool = False
    clipboard_osc52: bool = True
    tmux: bool = False

    @classmethod
    def detect(cls, env: Mapping[str, str] | None = None) -> TerminalCaps:
        source = os.environ if env is None else env
        program = source.get("TERM_PROGRAM", "").lower()
        term = source.get("TERM", "").lower()
        tmux = bool(source.get("TMUX"))
        is_ghostty = program == "ghostty" or "ghostty" in term or bool(source.get("GHOSTTY_RESOURCES_DIR"))
        is_kitty = program == "kitty" or "kitty" in term or bool(source.get("KITTY_WINDOW_ID"))
        is_wezterm = program == "wezterm" or "wezterm" in term or bool(source.get("WEZTERM_EXECUTABLE"))
        is_iterm = program == "iterm.app"
        is_wt = bool(source.get("WT_SESSION"))
        is_foot = "foot" in term
        is_alacritty = program == "alacritty" or "alacritty" in term
        is_vte = bool(source.get("VTE_VERSION"))
        return cls(
            progress=is_ghostty or is_wezterm or is_wt or is_iterm or is_foot,
            notify_osc99=is_ghostty or is_kitty,
            notify_osc9=is_wezterm or is_iterm,
            hyperlinks=is_ghostty or is_kitty or is_wezterm or is_iterm or is_wt or is_foot or is_alacritty or is_vte,
            clipboard_osc52=True,
            tmux=tmux,
        )


def _clean(text: str) -> str:
    return _OSC_UNSAFE.sub(" ", text).strip()


def _wrap(sequence: str, *, tmux: bool) -> str:
    if not sequence or not tmux:
        return sequence
    escaped = sequence.replace("\x1b", "\x1b\x1b")
    return f"\x1bPtmux;{escaped}\x1b\\"


def osc9_4_progress(state: ProgressState, percent: int | None = None, *, caps: TerminalCaps) -> str:
    if not caps.progress:
        return ""
    code = _PROGRESS_CODE[state]
    if state in ("clear", "indeterminate"):
        raw = f"\x1b]9;4;{code}\x1b\\"
    else:
        clamped = max(0, min(100, percent or 0))
        raw = f"\x1b]9;4;{code};{clamped}\x1b\\"
    return _wrap(raw, tmux=caps.tmux)


def osc_notify(title: str, body: str, *, caps: TerminalCaps) -> str:
    clean_title = _clean(title)
    clean_body = _clean(body)
    if not clean_title and not clean_body:
        return ""
    if caps.notify_osc99:
        parts: list[str] = []
        if clean_title:
            parts.append(_wrap(f"\x1b]99;i=valk:d=0:p=title;{clean_title}\x1b\\", tmux=caps.tmux))
        parts.append(_wrap(f"\x1b]99;i=valk:d=1:p=body;{clean_body or clean_title}\x1b\\", tmux=caps.tmux))
        return "".join(parts)
    if caps.notify_osc9:
        message = f"{clean_title}: {clean_body}" if clean_title and clean_body else clean_title or clean_body
        return _wrap(f"\x1b]9;{message}\x1b\\", tmux=caps.tmux)
    return ""


def is_web_url(url: str) -> bool:
    try:
        parts = urlparse(url)
    except ValueError:
        return False
    return parts.scheme in ("http", "https") and bool(parts.hostname)


def hyperlink(label: str, url: str, style: str = "", *, caps: TerminalCaps) -> Text:
    if caps.hyperlinks and is_web_url(url):
        link_style = f"{style} link {url}".strip()
        return Text(label, style=link_style)
    return Text(label, style=style)


def write_osc(app: App[Any], sequence: str) -> None:
    if not sequence or app.is_headless:
        return
    stream = getattr(app, "_driver", None)
    target = getattr(stream, "_file", None) or sys.__stdout__
    if target is None:
        return
    try:
        target.write(sequence)
        target.flush()
    except OSError:
        return
