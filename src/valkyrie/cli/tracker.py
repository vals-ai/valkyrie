import base64
import os
import secrets
import signal
import subprocess
from pathlib import Path
from types import FrameType

import click

from valkyrie.cli.display import command, details
from valkyrie.cli.tracker_profiles import TrackerProfiles

_STOP_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)


@click.group(help="Run a local Tracker from a Valkyrie checkout.")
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


@tracker.command("start", help="Run a local Tracker from a Valkyrie checkout until Ctrl+C.")
@click.option(
    "--config",
    type=click.Path(exists=True, dir_okay=False, resolve_path=True, path_type=Path),
    help="Local Tracker configuration file. Defaults to `local-server.yaml` with `.env` as the secrets file.",
)
def tracker_start(config: Path | None) -> None:
    cwd = Path.cwd()
    checkout = next((path for path in (cwd, *cwd.parents) if (path / "local-server.yaml").is_file()), None)
    if checkout is None:
        raise click.ClickException("Run this command from a Valkyrie checkout.")

    profiles = TrackerProfiles.load()
    try:
        bootstrap, payload = _local_keys(checkout / ".local" / "executor.keys")
        env = os.environ.copy()
        env.setdefault("EXECUTOR_BOOTSTRAP_KEY", bootstrap)
        env.setdefault("EXECUTOR_PAYLOAD_LOCAL_KEY", payload)
        command_line = ["make", "--no-print-directory", "-C", str(checkout / "services" / "tracker"), "local-tracker"]
        if config is not None:
            command_line.append(f"CONFIG={config}")
        dotenv = checkout / ".env"
        details(
            "Local Tracker",
            [
                ("URL", profiles.built_in["local"]),
                ("Secrets", str(dotenv) if config is None and dotenv.is_file() else None),
            ],
            [("Use it by default", command("profile", "use", "local") if profiles.default != "local" else None)],
            err=True,
        )
        code = _run_until_stopped(command_line, env)
    except (OSError, ValueError) as error:
        raise click.ClickException(str(error)) from error
    if code:
        raise click.exceptions.Exit(code)
