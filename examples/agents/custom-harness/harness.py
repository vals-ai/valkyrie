import argparse
import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path
from typing import Any

SYSTEM_PROMPT = (
    "You are an autonomous software engineering agent working inside a Linux container. "
    "Use the provided tools to inspect the workspace, edit files, run tests, and call finish when done."
)

TOOLS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "run_shell",
            "description": "Execute a shell command in the working directory and return exit code, stdout, and stderr.",
            "parameters": {
                "type": "object",
                "properties": {
                    "command": {"type": "string"},
                },
                "required": ["command"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read a UTF-8 text file from disk.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                },
                "required": ["path"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "write_file",
            "description": "Write UTF-8 content to a file, creating parent directories if needed.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "content": {"type": "string"},
                },
                "required": ["path", "content"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "finish",
            "description": "Signal that the task is complete and provide a short summary.",
            "parameters": {
                "type": "object",
                "properties": {
                    "summary": {"type": "string"},
                },
                "required": ["summary"],
            },
        },
    },
]


def resolve_endpoint(model: str, base_url: str) -> tuple[str, str, str]:
    cleaned_base = base_url.strip().rstrip("/")
    if cleaned_base:
        api_key = os.environ.get("CUSTOM_API_KEY", "")
        if not api_key:
            raise RuntimeError("Set CUSTOM_API_KEY when using --base-url.")
        return f"{cleaned_base}/chat/completions", api_key, model
    gateway_url = os.environ.get("MODEL_GATEWAY_URL", "").rstrip("/")
    gateway_key = os.environ.get("MODEL_GATEWAY_API_KEY", "")
    if gateway_url and gateway_key:
        provider, _, bare_model = model.partition("/")
        if provider == "openai" and bare_model:
            return f"{gateway_url}/passthrough/openai/v1/chat/completions", gateway_key, bare_model
        if provider == "openrouter" and bare_model:
            return f"{gateway_url}/passthrough/openrouter/api/v1/chat/completions", gateway_key, bare_model
        return f"{gateway_url}/passthrough/openai/v1/chat/completions", gateway_key, model
    openai_key = os.environ.get("OPENAI_API_KEY", "")
    if openai_key:
        bare_model = model.split("/", 1)[-1]
        return "https://api.openai.com/v1/chat/completions", openai_key, bare_model
    raise RuntimeError("Set MODEL_GATEWAY_URL and MODEL_GATEWAY_API_KEY, OPENAI_API_KEY, or --base-url.")


def execute_tool(name: str, arguments: dict[str, Any]) -> tuple[str, bool]:
    if name == "run_shell":
        command = str(arguments.get("command", ""))
        result = subprocess.run(command, shell=True, capture_output=True, text=True, timeout=120, check=False)
        output = f"exit_code={result.returncode}\nstdout:\n{result.stdout[-4000:]}\nstderr:\n{result.stderr[-4000:]}"
        return output, False
    if name == "read_file":
        path = Path(str(arguments.get("path", "")))
        if not path.is_file():
            return f"File not found: {path}", False
        return path.read_text(encoding="utf-8", errors="replace")[:16000], False
    if name == "write_file":
        path = Path(str(arguments.get("path", "")))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(arguments.get("content", "")), encoding="utf-8")
        return f"Wrote {path}", False
    if name == "finish":
        return str(arguments.get("summary", "done")), True
    return f"Unknown tool: {name}", False


def chat_completion(
    url: str,
    api_key: str,
    model: str,
    messages: list[dict[str, Any]],
    temperature: float,
) -> dict[str, Any]:
    payload = json.dumps(
        {
            "model": model,
            "temperature": temperature,
            "messages": messages,
            "tools": TOOLS,
            "tool_choice": "auto",
        }
    ).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "User-Agent": "valkyrie-custom-harness/1.0",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        return dict(json.loads(response.read().decode("utf-8")))


def run_rollout(
    problem_statement: str,
    task_id: str,
    model: str,
    max_turns: int,
    temperature: float,
    base_url: str,
    logs_dir: Path,
) -> dict[str, Any]:
    url, api_key, request_model = resolve_endpoint(model, base_url)
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": problem_statement},
    ]
    prompt_tokens = 0
    completion_tokens = 0
    tool_calls_executed = 0
    stop_reason = "max_turns"
    turns_run = 0

    for turn in range(1, max_turns + 1):
        turns_run = turn
        response = chat_completion(url, api_key, request_model, messages, temperature)
        usage = response.get("usage")
        if isinstance(usage, dict):
            prompt_tokens += int(usage.get("prompt_tokens", 0))
            completion_tokens += int(usage.get("completion_tokens", 0))
        message = response["choices"][0]["message"]
        messages.append(message)
        calls = message.get("tool_calls") or []
        if not calls:
            stop_reason = "assistant_stop"
            break
        finished = False
        for call in calls:
            tool_calls_executed += 1
            fn = call["function"]
            raw_args = fn.get("arguments", "{}")
            try:
                parsed_args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
                if not isinstance(parsed_args, dict):
                    raise TypeError("Tool arguments must be a JSON object.")
            except (json.JSONDecodeError, TypeError, ValueError) as error:
                output, is_finish = f"Invalid tool arguments: {error}", False
            else:
                output, is_finish = execute_tool(fn["name"], parsed_args)
            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": call["id"],
                    "content": output,
                }
            )
            if is_finish:
                finished = True
        if finished:
            stop_reason = "finish_tool"
            break

    summary: dict[str, Any] = {
        "agent": "custom-harness",
        "task_id": task_id,
        "model": model,
        "turns": turns_run,
        "tool_calls": tool_calls_executed,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "stop_reason": stop_reason,
    }
    logs_dir.mkdir(parents=True, exist_ok=True)
    (logs_dir / "trajectory.json").write_text(
        json.dumps({"summary": summary, "messages": messages}, indent=2) + "\n",
        encoding="utf-8",
    )
    (logs_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("problem_statement_path", type=Path)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--max-turns", type=int, default=15)
    parser.add_argument("--temperature", type=float, default=0.0)
    parser.add_argument("--base-url", default="")
    args = parser.parse_args()

    logs_dir = Path(os.environ.get("HARNESS_LOGS_DIR", "/logs/custom-harness"))
    try:
        run_rollout(
            problem_statement=args.problem_statement_path.read_text(encoding="utf-8"),
            task_id=args.task_id,
            model=args.model,
            max_turns=args.max_turns,
            temperature=args.temperature,
            base_url=args.base_url,
            logs_dir=logs_dir,
        )
    except Exception as error:
        error_path = os.environ.get("VALKYRIE_ERROR_PATH")
        if error_path:
            Path(error_path).write_text(f"{type(error).__name__}: {error}\n", encoding="utf-8")
        print(f"{type(error).__name__}: {error}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
