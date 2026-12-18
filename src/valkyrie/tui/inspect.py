from __future__ import annotations

import json
from typing import Any, cast

from rich.console import Group, RenderableType
from rich.text import Text

from valkyrie.palette import status_label
from valkyrie.sdk.models import SingleTaskResponse, TaskArtifactsResponse, TaskStatus
from valkyrie.tui.source import TaskTrace
from valkyrie.tui.terminal import TerminalCaps, hyperlink
from valkyrie.tui.theme import palette
from valkyrie.tui.widgets import shown, status_glyph

PREVIEW_LINES = 3
PREVIEW_CHARS = 220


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

    for index, step in enumerate(trace.steps, start=1):
        step_id = step.get("step_id", index)
        source = str(step.get("source") or "agent")
        timestamp = _short_time(step.get("timestamp"))
        step_metrics: dict[str, Any] = step["metrics"] if isinstance(step.get("metrics"), dict) else {}
        tok_in = step_metrics.get("prompt_tokens")
        tok_out = step_metrics.get("completion_tokens")

        header = Text.assemble(
            ("● ", colors.accent),
            (f"#{step_id} ", f"bold {colors.accent}"),
            (source, f"bold {colors.text}"),
        )
        if timestamp:
            header.append(f"  {timestamp}", style=colors.faint)
        if isinstance(tok_in, (int, float)) and isinstance(tok_out, (int, float)):
            header.append(f"  {int(tok_in):,}→{int(tok_out):,} tok", style=colors.faint)
        blocks += [Text(), header]

        reasoning = step.get("reasoning_content")
        if isinstance(reasoning, str) and reasoning.strip():
            blocks.append(
                Text.assemble(
                    ("│ ", colors.border),
                    (f"thought: {_compact(reasoning.strip(), expanded=expanded)}", f"italic {colors.muted}"),
                )
            )

        message = step.get("message")
        if isinstance(message, str) and message.strip():
            blocks.append(
                Text.assemble(
                    ("│ ", colors.border),
                    (_compact(message.strip(), expanded=expanded), colors.text),
                )
            )

        tool_calls = step.get("tool_calls")
        if isinstance(tool_calls, list):
            for call in tool_calls:
                if not isinstance(call, dict):
                    continue
                call_dict = cast(dict[str, Any], call)
                name = str(call_dict.get("function_name") or call_dict.get("name") or "tool")
                args: object = call_dict.get("arguments")
                arg_text = _compact(args, expanded=expanded) if args else ""
                blocks.append(
                    Text.assemble(
                        ("│ ", colors.border),
                        (f" ▸ {name} ", f"bold {colors.text} on {colors.panel}"),
                        (f"  {arg_text}" if arg_text else "", colors.muted),
                    )
                )

        observation = step.get("observation")
        if isinstance(observation, dict) and isinstance(observation.get("results"), list):
            for result in observation["results"]:
                if isinstance(result, dict):
                    content_raw: object = cast(dict[str, Any], result).get("content")
                    if content_raw:
                        content = _compact(content_raw, expanded=expanded)
                        blocks.append(
                            Text.assemble(
                                ("╰ ", colors.border),
                                (content, colors.faint),
                            )
                        )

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
