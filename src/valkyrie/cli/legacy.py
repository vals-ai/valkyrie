_COMMANDS = {
    "fetch": ["show"],
    "status": ["show"],
    "output": ["download"],
    "outputs": ["download"],
    "artifacts": ["files"],
    "task-artifacts": ["task", "--links"],
    "retag": ["update"],
    "shed": ["update", "--shed"],
}
_FLAGS = {
    "--connect": "--follow",
    "--agent-name": "--agent",
    "--benchmark-name": "--benchmark",
    "--order-by": "--order",
    "--output-dir": "--output",
    "--slice": "--task-range",
    "--tracker": "--profile",
}
_COMMAND_FLAGS = {"start": {"-n": "--count"}, "results": {"--path": "--output"}}
_POSITIONAL_FLAGS = {"status": "--ids", "artifacts": "--prefix"}
_PROFILE_COMMANDS = {"list", "add", "use", "remove"}
_FORMATS = {"json": ["--json"], "jsonl": ["--jsonl"], "text": []}
_VALUE_FLAGS = {"--format", "--task-ids-file", "--ids", "--prefix", "--path", *_FLAGS}


def _skip_options(args: list[str], index: int) -> int:
    while index < len(args) and args[index].startswith("-"):
        index += 2 if args[index] in ("-p", "--profile", "--tracker") else 1
    return index


def _subcommand_index(args: list[str], group: str) -> int | None:
    index = _skip_options(args, 0)
    if index >= len(args) or args[index] != group:
        return None
    index = _skip_options(args, index + 1)
    return index if index < len(args) else None


def _upgrade_tracker_group(args: list[str]) -> tuple[list[str], list[str]]:
    index = _subcommand_index(args, "tracker")
    if index is None or args[index] not in _PROFILE_COMMANDS:
        return args, []
    group = _skip_options(args, 0)
    return [*args[:group], "profile", *args[group + 1 :]], [f"tracker {args[index]} is now profile {args[index]}"]


def _split_values(args: list[str]) -> list[str]:
    split: list[str] = []
    for token in args:
        name, equals, value = token.partition("=")
        split += [name, value] if equals and name in _VALUE_FLAGS else [token]
    return split


def upgrade_args(args: list[str]) -> tuple[list[str], list[str]]:
    end = args.index("--") if "--" in args else len(args)
    head, notes = _upgrade_tracker_group(_split_values(args[:end]))
    tail = args[end:]
    command_index = _subcommand_index(head, "run")
    command = head[command_index] if command_index is not None else ""
    flags = _FLAGS | _COMMAND_FLAGS.get(command, {})
    upgraded: list[str] = []
    trailing: list[str] = []
    tokens = iter(enumerate(head))
    for index, token in tokens:
        if index == command_index and command in _COMMANDS:
            notes.append(f"run {command} is now run {' '.join(_COMMANDS[command])}")
            new_command, *trailing = _COMMANDS[command]
            upgraded.append(new_command)
        elif command == "start" and token.startswith("-n") and token[2:].isdigit():
            notes.append("-n is now --count")
            upgraded += ["--count", token[2:]]
        elif token in flags:
            notes.append(f"{token} is now {flags[token]}")
            upgraded.append(flags[token])
        elif token == "--format":
            value = next(tokens, (0, ""))[1]
            replacement = _FORMATS.get(value.lower())
            notes.append(f"--format {value} is now {' '.join(replacement or []) or 'the default'}")
            upgraded += [token, value] if replacement is None else replacement
        elif token == "--task-ids-file":
            notes.append("--task-ids-file FILE is now --task-ids @FILE")
            upgraded += ["--task-ids", f"@{next(tokens, (0, ''))[1]}"]
        elif token == _POSITIONAL_FLAGS.get(command):
            notes.append(f"{token} is now an argument")
            value = next(tokens, (0, ""))[1]
            trailing += value.replace(",", " ").split() if token == "--ids" else [value]
        elif token == "--retry" and command_index is not None and command in ("resume", "retry"):
            if command == "resume":
                notes.append("run resume --retry is now run retry")
            upgraded[command_index] = "retry"
        else:
            upgraded.append(token)
    if (
        command == "output"
        and command_index is not None
        and _count_arguments(upgraded[command_index + 1 :]) + len(tail[1:]) < 2
    ):
        trailing.append("")
    return upgraded + trailing + tail, notes


def _count_arguments(args: list[str]) -> int:
    count, skip = 0, False
    for token in args:
        if skip:
            skip = False
        elif token in ("-o", "--output", "-p", "--profile"):
            skip = True
        elif not token.startswith("-"):
            count += 1
    return count
