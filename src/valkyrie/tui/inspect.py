from __future__ import annotations

from datetime import datetime
import json
from typing import Any, cast

from rich.console import Group, RenderableType
from rich.table import Table
from rich.text import Text

from valkyrie.palette import status_label
from valkyrie.sdk.models import SingleTaskResponse, TaskArtifactsResponse, TaskStatus
from valkyrie.tui.source import TaskTrace
from valkyrie.tui.terminal import TerminalCaps, hyperlink
from valkyrie.tui.theme import palette
from valkyrie.tui.widgets import shown, status_glyph

PREVIEW_LINES = 3
PREVIEW_CHARS = 220
HEATMAP_MAX_CELLS = 48


def _compact(value: object, *, expanded: bool) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    lines = shown(text).splitlines()
    if expanded:
        return "\n".join(lines)
    clipped = lines[:PREVIEW_LINES]
    joined = "\n".join(clipped)
    if len(joined) > PREVIEW_CHARS:
        return joined[:PREVIEW_CHARS].rstrip() + " …"
    if len(lines) > PREVIEW_LINES:
        return f"{joined}\n… +{len(lines) - PREVIEW_LINES} lines"
    return joined


def _short_time(raw: object) -> str:
    if not isinstance(raw, str) or not raw:
        return ""
    if "T" in raw:
        return raw.split("T", 1)[1][:8]
    return raw[:8]


def _parse_iso(raw: object) -> float | None:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _step_duration(step: dict[str, Any], next_step: dict[str, Any] | None) -> float | None:
    metrics = step.get("metrics")
    if isinstance(metrics, dict):
        extra = metrics.get("extra")
        if isinstance(extra, dict):
            vals = extra.get("vals")
            raw = vals.get("duration_seconds") if isinstance(vals, dict) else None
            if raw is None:
                raw = extra.get("duration_seconds")
            if isinstance(raw, (int, float)) and raw >= 0:
                return float(raw)
    start = _parse_iso(step.get("timestamp"))
    end = _parse_iso(next_step.get("timestamp")) if next_step is not None else None
    if start is not None and end is not None and end >= start:
        return end - start
    return None


def _format_step_duration(seconds: float | None) -> str:
    if seconds is None:
        return ""
    if seconds < 1:
        return f"{round(seconds * 1000)}ms"
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes, rem = divmod(int(seconds), 60)
    return f"{minutes}m{rem:02d}s"


def _result_status(result: dict[str, Any]) -> tuple[str | None, int | None]:
    extra = result.get("extra")
    vals = extra.get("vals") if isinstance(extra, dict) else None
    exit_raw = vals.get("exit_code") if isinstance(vals, dict) else None
    exit_code = exit_raw if isinstance(exit_raw, int) and not isinstance(exit_raw, bool) else None
    is_error = (
        result.get("is_error") is True
        or (isinstance(extra, dict) and extra.get("is_error") is True)
        or (isinstance(vals, dict) and (vals.get("is_error") is True or vals.get("status") == "failed"))
    )
    if exit_code:
        return f"exit {exit_code}", exit_code
    if is_error:
        return "failed", exit_code
    return None, exit_code


def _observation_results(step: dict[str, Any]) -> list[dict[str, Any]]:
    observation = step.get("observation")
    if isinstance(observation, dict) and isinstance(observation.get("results"), list):
        return [cast(dict[str, Any], item) for item in observation["results"] if isinstance(item, dict)]
    return []


def _step_failed(step: dict[str, Any]) -> str | None:
    for result in _observation_results(step):
        err, _ = _result_status(result)
        if err:
            return err
    return None


def _render_heatmap(steps: list[dict[str, Any]], durations: list[float | None], failures: list[str | None]) -> Text:
    colors = palette()
    cell_count = min(len(steps), HEATMAP_MAX_CELLS)
    gap = " " if cell_count <= 32 else ""
    known = [d for d in durations if d is not None]
    min_dur = min(known) if known else 0.0
    max_dur = max(known) if known else 0.0
    uniform = len(known) > 0 and max_dur == min_dur
    strip = Text()
    failed_total = 0
    for idx in range(cell_count):
        if idx > 0 and gap:
            strip.append(gap)
        start = idx * len(steps) // cell_count
        end = (idx + 1) * len(steps) // cell_count
        cell_failed = any(failures[j] for j in range(start, end))
        if cell_failed:
            failed_total += 1
            strip.append("■", style=colors.error)
            continue
        cell_durations = [d for d in durations[start:end] if d is not None]
        if not cell_durations:
            strip.append("▁", style=colors.border)
        else:
            longest = max(cell_durations)
            if uniform:
                strip.append("▆", style=colors.muted)
            elif longest >= max(10.0, max_dur * 0.7):
                strip.append("█", style=colors.text)
            elif longest >= max(2.0, max_dur * 0.25):
                strip.append("▆", style=colors.muted)
            else:
                strip.append("▄", style=colors.faint)
    if known:
        strip.append("   fast ", style=colors.faint)
        strip.append("▁", style=colors.border)
        strip.append(" ", style=colors.faint)
        strip.append("▄", style=colors.faint)
        strip.append(" ", style=colors.faint)
        strip.append("▆", style=colors.muted)
        strip.append(" ", style=colors.faint)
        strip.append("█", style=colors.text)
        strip.append(" slow", style=colors.faint)
    if failed_total:
        strip.append(f"  ·  {failed_total} failed", style=colors.error)
    return strip


def _format_tool_call(call: dict[str, Any], *, expanded: bool) -> tuple[str, str]:
    name = str(call.get("function_name") or call.get("name") or "tool")
    args: object = call.get("arguments")
    if isinstance(args, dict):
        arg_dict = cast(dict[str, Any], args)
        command = arg_dict.get("command")
        path = arg_dict.get("path")
        symbol = arg_dict.get("symbol")
        if name == "bash" and isinstance(command, str) and len(arg_dict) == 1:
            return "bash", f"$ {_compact(command, expanded=expanded)}"
        if isinstance(path, str) and (command == "view" or name == "read_file"):
            return "read", shown(path)
        if isinstance(path, str) and (command == "str_replace" or name in ("str_replace_based_edit_tool", "edit_file")):
            if expanded:
                return "edit", _compact(arg_dict, expanded=True)
            detail = f"{shown(path)} · {shown(symbol)}" if isinstance(symbol, str) and symbol else shown(path)
            return "edit", detail
        return name, _compact(arg_dict, expanded=expanded) if arg_dict else ""
    return name, _compact(args, expanded=expanded) if args else ""


def _append_gutter(
    blocks: list[RenderableType],
    text: str,
    *,
    style: str,
    prefix: str = "│ ",
    last_prefix: str | None = None,
    suffix: tuple[str, str] | None = None,
) -> None:
    colors = palette()
    lines = text.splitlines() or [""]
    gutter_width = max(len(prefix), len(last_prefix or prefix))
    grid = Table.grid(padding=(0, 0), expand=True)
    grid.add_column(width=gutter_width, no_wrap=True)
    grid.add_column(ratio=1)
    for idx, line_text in enumerate(lines):
        gutter = last_prefix if last_prefix is not None and idx == len(lines) - 1 else prefix
        body = Text(line_text, style=style)
        if idx == len(lines) - 1 and suffix is not None:
            body.append(suffix[0], style=suffix[1])
        grid.add_row(Text(gutter, style=colors.border), body)
    blocks.append(grid)


def _final_answer_text(calls: list[dict[str, Any]]) -> str | None:
    for call in calls:
        if str(call.get("function_name") or call.get("name") or "") == "submit_final_result":
            args = call.get("arguments")
            if isinstance(args, dict):
                answer = cast(dict[str, Any], args).get("final_result") or cast(dict[str, Any], args).get("answer")
                if isinstance(answer, str) and answer.strip():
                    return answer.strip()
    return None


def _is_duplicate_final_call(call: dict[str, Any], body_text: str) -> bool:
    if not body_text or str(call.get("function_name") or call.get("name") or "") != "submit_final_result":
        return False
    args = call.get("arguments")
    if not isinstance(args, dict):
        return False
    answer = cast(dict[str, Any], args).get("final_result") or cast(dict[str, Any], args).get("answer")
    return isinstance(answer, str) and answer.strip() == body_text


def _append_result(
    blocks: list[RenderableType],
    result: dict[str, Any],
    *,
    body_text: str,
    seen: set[str],
    expanded: bool,
) -> None:
    colors = palette()
    err, exit_code = _result_status(result)
    content_raw: object = result.get("content")
    text = (
        content_raw
        if isinstance(content_raw, str)
        else (json.dumps(content_raw, ensure_ascii=False) if content_raw else "")
    )
    trimmed = text.strip()
    if not trimmed and err is None and exit_code != 0:
        return
    if trimmed and body_text and trimmed == body_text and err is None:
        return
    if trimmed and trimmed in seen and err is None:
        return
    if trimmed:
        seen.add(trimmed)
    suffix: tuple[str, str] | None = None
    if err:
        suffix = (f"  ✗ {err}" if trimmed else f"✗ {err}", colors.error)
    elif exit_code == 0:
        suffix = ("  ✓ exit 0" if trimmed else "✓ exit 0", colors.finished)
    _append_gutter(
        blocks,
        _compact(trimmed, expanded=expanded) if trimmed else "",
        style=colors.faint,
        prefix="│   ",
        last_prefix="╰   ",
        suffix=suffix,
    )


def render_trace(trace: TaskTrace | None, *, expanded: bool = False) -> RenderableType:
    colors = palette()
    if trace is None:
        return Text("No trajectory available for this task yet.", style=colors.muted)

    metrics = trace.final_metrics
    total_steps = metrics.get("total_steps", len(trace.steps))
    prompt_tokens = metrics.get("total_prompt_tokens")
    completion_tokens = metrics.get("total_completion_tokens")
    cost = metrics.get("total_cost_usd")

    summary_parts: list[tuple[str, str]] = [(f"{total_steps} steps", f"bold {colors.text}")]
    if isinstance(prompt_tokens, (int, float)) and isinstance(completion_tokens, (int, float)):
        summary_parts.append((f"  ·  {int(prompt_tokens):,} in / {int(completion_tokens):,} out tok", colors.muted))
    if isinstance(cost, (int, float)):
        summary_parts.append((f"  ·  ${cost:.4f}", colors.accent))

    blocks: list[RenderableType] = [Text.assemble(*summary_parts)]
    if trace.path:
        blocks.append(Text(shown(trace.path), style=colors.faint))

    if not trace.steps:
        blocks += [Text(), Text("Trajectory has no recorded steps.", style=colors.muted)]
        return Group(*blocks)

    durations = [
        _step_duration(step, trace.steps[idx + 1] if idx + 1 < len(trace.steps) else None)
        for idx, step in enumerate(trace.steps)
    ]
    failures = [_step_failed(step) for step in trace.steps]
    blocks.append(_render_heatmap(trace.steps, durations, failures))

    for index, step in enumerate(trace.steps, start=1):
        step_id = step.get("step_id", index)
        source = str(step.get("source") or "agent")
        timestamp = _short_time(step.get("timestamp"))
        step_metrics: dict[str, Any] = step["metrics"] if isinstance(step.get("metrics"), dict) else {}
        tok_in = step_metrics.get("prompt_tokens")
        tok_out = step_metrics.get("completion_tokens")
        step_err = failures[index - 1]
        step_dur = _format_step_duration(durations[index - 1])

        header = Text.assemble(
            ("● ", colors.error if step_err else colors.accent),
            (f"#{step_id} ", f"bold {colors.error if step_err else colors.accent}"),
            (source, f"bold {colors.text}"),
        )
        if step_err:
            header.append(f"  {step_err}", style=colors.error)
        if step_dur:
            header.append(f"  {step_dur}", style=colors.faint)
        elif timestamp:
            header.append(f"  {timestamp}", style=colors.faint)
        if isinstance(tok_in, (int, float)) and isinstance(tok_out, (int, float)):
            header.append(f"  {int(tok_in):,}→{int(tok_out):,} tok", style=colors.faint)
        blocks += [Text(), header]

        calls = (
            [cast(dict[str, Any], item) for item in step["tool_calls"] if isinstance(item, dict)]
            if isinstance(step.get("tool_calls"), list)
            else []
        )
        raw_message = step.get("message")
        message_text = (
            raw_message.strip()
            if isinstance(raw_message, str) and raw_message.strip()
            else (_final_answer_text(calls) or "")
        )

        reasoning = step.get("reasoning_content")
        if isinstance(reasoning, str) and reasoning.strip() and reasoning.strip() != message_text:
            _append_gutter(
                blocks, f"thought: {_compact(reasoning.strip(), expanded=expanded)}", style=f"italic {colors.muted}"
            )

        if message_text:
            _append_gutter(blocks, _compact(message_text, expanded=expanded), style=colors.text)

        results = _observation_results(step)
        call_ids = {str(call["tool_call_id"]) for call in calls if isinstance(call.get("tool_call_id"), str)}

        for call in calls:
            call_seen: set[str] = set()
            call_id = call.get("tool_call_id") if isinstance(call.get("tool_call_id"), str) else None
            matched = [res for res in results if call_id is not None and res.get("source_call_id") == call_id]
            duplicate_final = _is_duplicate_final_call(call, message_text)
            if duplicate_final:
                non_dup = [
                    res
                    for res in matched
                    if _result_status(res)[0] is not None
                    or (isinstance(res.get("content"), str) and res["content"].strip() not in ("", message_text))
                ]
                if not non_dup:
                    continue
                blocks.append(
                    Text.assemble(
                        ("│ ", colors.border),
                        (" ▸ submit_final_result ", f"bold {colors.text} on {colors.panel}"),
                    )
                )
                for result in non_dup:
                    _append_result(blocks, result, body_text=message_text, seen=call_seen, expanded=expanded)
                continue

            label, arg_text = _format_tool_call(call, expanded=expanded)
            blocks.append(
                Text.assemble(
                    ("│ ", colors.border),
                    (f" ▸ {label} ", f"bold {colors.text} on {colors.panel}"),
                    (f"  {arg_text}" if arg_text else "", colors.muted),
                )
            )
            for result in matched:
                _append_result(blocks, result, body_text=message_text, seen=call_seen, expanded=expanded)

        unmatched_seen: set[str] = set()
        for result in results:
            source_call_id = result.get("source_call_id")
            if isinstance(source_call_id, str) and source_call_id in call_ids:
                continue
            _append_result(blocks, result, body_text=message_text, seen=unmatched_seen, expanded=expanded)

    return Group(*blocks)


def _scalar_reward(evaluation: dict[str, Any]) -> float | None:
    rewards = evaluation.get("rewards")
    if isinstance(rewards, dict):
        value = cast(dict[str, Any], rewards).get("reward")
        if isinstance(value, (int, float)):
            return float(value)
    verifier = evaluation.get("verifier_result")
    if isinstance(verifier, dict):
        verifier_rewards = cast(dict[str, Any], verifier).get("rewards")
        if isinstance(verifier_rewards, dict):
            reward = cast(dict[str, Any], verifier_rewards).get("reward")
            if isinstance(reward, (int, float)):
                return float(reward)
    resolved = evaluation.get("resolved")
    if isinstance(resolved, bool):
        return 1.0 if resolved else 0.0
    if isinstance(evaluation.get("score"), (int, float)):
        return float(evaluation["score"])
    return None


def _extract_checks(evaluation: dict[str, Any]) -> list[dict[str, Any]]:
    for key in ("checks", "grader_checks", "rubric_checks", "criteria"):
        raw = evaluation.get(key)
        if isinstance(raw, list):
            return [item for item in raw if isinstance(item, dict)]
    return []


def _verifier_output(evaluation: dict[str, Any]) -> str | None:
    verifier = evaluation.get("verifier_result")
    if isinstance(verifier, dict) and isinstance(verifier.get("output"), str) and verifier["output"].strip():
        return verifier["output"]
    metadata = evaluation.get("metadata")
    if (
        isinstance(metadata, dict)
        and isinstance(metadata.get("verifier_output"), str)
        and metadata["verifier_output"].strip()
    ):
        return metadata["verifier_output"]
    if isinstance(evaluation.get("stdout"), str) and evaluation["stdout"].strip():
        return evaluation["stdout"]
    return None


def _check_passed(check: dict[str, Any]) -> bool | None:
    if check.get("eval_error"):
        return None
    if isinstance(check.get("passed"), bool):
        return check["passed"]
    if isinstance(check.get("auto_eval"), (int, float)):
        return float(check["auto_eval"]) > 0
    label = str(check.get("label") or "").upper()
    if label in ("PASS", "PASSED", "TRUE", "YES"):
        return True
    if label in ("FAIL", "FAILED", "FALSE", "NO"):
        return False
    return None


def render_submission(
    task: SingleTaskResponse | None,
    artifacts: TaskArtifactsResponse | None,
    *,
    caps: TerminalCaps,
) -> RenderableType:
    colors = palette()
    if task is None:
        return Text("Select a task to inspect its submission.", style=colors.muted)

    glyph, color = status_glyph(task.status)
    header = Text.assemble(
        (shown(task.task_id), f"bold {colors.text}"),
        ("  ", ""),
        (f"{glyph} {status_label(task.status.value)}", f"bold {color}"),
    )
    blocks: list[RenderableType] = [header]

    evaluation = task.evaluation_result if isinstance(task.evaluation_result, dict) else None
    if evaluation is None:
        if task.status in (TaskStatus.PENDING, TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING):
            blocks += [Text(), Text("Submission will appear once evaluation finishes.", style=colors.muted)]
        elif task.error_message:
            blocks += [Text(), Text(shown(task.error_message), style=colors.error)]
        else:
            blocks += [Text(), Text("No submission recorded for this task.", style=colors.muted)]
    else:
        reward = _scalar_reward(evaluation)
        ok = reward > 0 if reward is not None else None
        verdict = Text()
        if reward is not None:
            badge_bg = colors.finished if ok else colors.error
            verdict.append(
                " ✓ PASS " if ok else " ✗ FAIL ",
                style=f"bold {colors.background} on {badge_bg}",
            )
            verdict.append(f"  reward {reward:.3f}", style=f"bold {colors.text}")
        if task.agent_caused_exit_reason:
            if verdict:
                verdict.append("  ·  ", style=colors.muted)
            verdict.append(f"exit {shown(task.agent_caused_exit_reason)}", style=colors.warning)
        if verdict:
            blocks += [Text(), verdict]

        output = _verifier_output(evaluation)
        if output:
            gutter = colors.error if ok is False else (colors.finished if ok is True else colors.accent)
            blocks += [Text(), Text("Verifier output", style=f"bold {gutter}")]
            for line in shown(output).splitlines()[:25]:
                blocks.append(Text.assemble(("▎ ", gutter), (line, colors.text)))

        checks = _extract_checks(evaluation)
        if checks:
            blocks += [Text(), Text("Checks", style=f"bold {colors.muted}")]
            for check in checks:
                outcome = _check_passed(check)
                if outcome is True:
                    mark, mark_color = "✓", colors.finished
                elif outcome is False:
                    mark, mark_color = "✗", colors.error
                else:
                    mark, mark_color = "!", colors.warning
                operator = str(check.get("operator") or check.get("name") or "check")
                criteria = str(check.get("criteria") or check.get("description") or "")
                blocks.append(
                    Text.assemble(
                        (f"  {mark} ", f"bold {mark_color}"),
                        (f"[{shown(operator)}] ", colors.accent),
                        (shown(criteria), colors.text),
                    )
                )
                feedback = check.get("feedback")
                if isinstance(feedback, str) and feedback.strip():
                    blocks.append(Text(f"      {shown(feedback.strip())}", style=colors.muted))

        if artifacts is not None:
            links: list[tuple[str, str]] = []
            if artifacts.cloudwatch_url:
                links.append(("CloudWatch logs", artifacts.cloudwatch_url))
            if artifacts.agent_output_zip_url:
                links.append(("Agent output archive", artifacts.agent_output_zip_url))
            elif artifacts.agent_output_url:
                links.append(("Agent output", artifacts.agent_output_url))
            if links:
                blocks += [Text(), Text("Artifacts", style=f"bold {colors.muted}")]
                for label, url in links:
                    line = Text("  ↗ ", style=colors.accent)
                    line.append_text(hyperlink(label, url, f"underline {colors.accent}", caps=caps))
                    if not caps.hyperlinks:
                        line.append(f"  {shown(url)}", style=colors.faint)
                    blocks.append(line)

        blocks += [
            Text(),
            Text("Evaluation", style=f"bold {colors.muted}"),
            Text(shown(json.dumps(evaluation, indent=2)), style=colors.faint),
        ]
        return Group(*blocks)

    if artifacts is not None:
        artifact_links: list[tuple[str, str]] = []
        if artifacts.cloudwatch_url:
            artifact_links.append(("CloudWatch logs", artifacts.cloudwatch_url))
        if artifacts.agent_output_zip_url:
            artifact_links.append(("Agent output archive", artifacts.agent_output_zip_url))
        elif artifacts.agent_output_url:
            artifact_links.append(("Agent output", artifacts.agent_output_url))
        if artifact_links:
            blocks += [Text(), Text("Artifacts", style=f"bold {colors.muted}")]
            for label, url in artifact_links:
                line = Text("  ↗ ", style=colors.accent)
                line.append_text(hyperlink(label, url, f"underline {colors.accent}", caps=caps))
                if not caps.hyperlinks:
                    line.append(f"  {shown(url)}", style=colors.faint)
                blocks.append(line)

    return Group(*blocks)
