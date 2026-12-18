import base64
import os
import secrets
import signal
import socket
import subprocess
from pathlib import Path
from types import FrameType

import click

from valkyrie.cli.display import Failure, command, details
from valkyrie.cli.tracker_profiles import TrackerProfiles

_STOP_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
LOCAL_HOME = Path(os.environ.get("XDG_DATA_HOME") or "~/.local/share").expanduser() / "valkyrie" / "tracker"
COMPOSE_FILE = Path(__file__).with_name("local-tracker.yaml")


@click.group(help="Run a local Tracker.")
def tracker() -> None:
    pass


def _local_keys(path: Path) -> tuple[str, str]:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as file:
            file.write(secrets.token_hex(32) + "\n" + base64.b64encode(secrets.token_bytes(32)).decode() + "\n")
    except FileExistsError:
        pass
    bootstrap, payload = path.read_text().splitlines()
    return bootstrap, payload


def _run_until_stopped(command: list[str], env: dict[str, str]) -> int:
    stop_requested = False
    process: subprocess.Popen[bytes] | None = None

    def interrupt(_signal: int, _frame: FrameType | None) -> None:
        nonlocal stop_requested
        stop_requested = True
        if process is not None:
            os.killpg(process.pid, signal.SIGINT)

    for stop_signal in _STOP_SIGNALS:
        signal.signal(stop_signal, interrupt)
    process = subprocess.Popen(command, env=env, start_new_session=True)
    if stop_requested:
        os.killpg(process.pid, signal.SIGINT)
    return process.wait()


def _image(name: str) -> str:
    from importlib.metadata import version

    return f"ghcr.io/vals-ai/valkyrie-{name}:{version('valkyrie-cli')}"


def _published_tracker(env: dict[str, str]) -> list[str]:
    try:
        socket.create_connection(("127.0.0.1", 8000), timeout=1).close()
    except OSError:
        pass
    else:
        running = subprocess.run(
            [
                "docker",
                "ps",
                "-q",
                "--filter",
                "label=com.docker.compose.project=valkyrie-local",
                "--filter",
                "label=com.docker.compose.service=tracker",
            ],
            capture_output=True,
            text=True,
        )
        if not running.stdout.strip():
            raise Failure(
                "Port 8000 is already in use.",
                detail="The local Tracker listens on 127.0.0.1:8000.",
                hint="lsof -iTCP:8000 -sTCP:LISTEN",
            )
    (LOCAL_HOME / "local-server.yaml").write_text("data_root: /data\n")
    env["VALKYRIE_LOCAL_HOME"] = str(LOCAL_HOME)
    env.setdefault("VALKYRIE_TRACKER_IMAGE", _image("tracker"))
    env.setdefault("VALKYRIE_PROJECTS_IMAGE", _image("projects"))
    return [
        "docker",
        "compose",
        "-f",
        str(COMPOSE_FILE),
        "up",
        "--attach",
        "tracker",
        "--no-log-prefix",
        "--quiet-pull",
        "--menu=false",
    ]


@tracker.command(
    "start",
    help="Run a local Tracker until Ctrl+C. Outside a Valkyrie checkout it runs the published images with Docker.",
)
@click.option(
    "--config",
    type=click.Path(exists=True, dir_okay=False, resolve_path=True, path_type=Path),
    help="Checkout Tracker configuration file. Defaults to `local-server.yaml` with `.env` as the secrets file.",
)
def tracker_start(config: Path | None) -> None:
    cwd = Path.cwd()
    checkout = next(
        (
            path
            for path in (cwd, *cwd.parents)
            if (path / "local-server.yaml").is_file() and (path / "services" / "tracker").is_dir()
        ),
        None,
    )
    if checkout is None and config is not None:
        raise click.UsageError("--config needs a Valkyrie checkout.")

    profiles = TrackerProfiles.load()
    try:
        bootstrap, payload = _local_keys((LOCAL_HOME if checkout is None else checkout / ".local") / "executor.keys")
        env = os.environ.copy()
        env.setdefault("EXECUTOR_BOOTSTRAP_KEY", bootstrap)
        env.setdefault("EXECUTOR_PAYLOAD_LOCAL_KEY", payload)
        if checkout is None:
            command_line = _published_tracker(env)
            dotenv = LOCAL_HOME / ".env"
        else:
            command_line = [
                "make",
                "--no-print-directory",
                "-C",
                str(checkout / "services" / "tracker"),
                "local-tracker",
            ]
            if config is not None:
                command_line.append(f"CONFIG={config}")
            dotenv = checkout / ".env"
        details(
            "Local Tracker",
            [
                ("URL", profiles.built_in["local"]),
                ("Secrets", str(dotenv) if checkout is None or (config is None and dotenv.is_file()) else None),
            ],
            [("Use it by default", command("profile", "use", "local") if profiles.default != "local" else None)],
            err=True,
        )
        try:
            code = _run_until_stopped(command_line, env)
        except FileNotFoundError as error:
            if error.filename != command_line[0]:
                raise
            raise Failure(f"`{command_line[0]}` is not installed.", detail="A local Tracker needs Docker.") from error
    except (OSError, ValueError) as error:
        raise click.ClickException(str(error)) from error
    if code:
        raise click.exceptions.Exit(code)
