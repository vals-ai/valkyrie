import asyncio
import gzip
import io
import logging
import posixpath
import re
import shlex
import tarfile
import tempfile
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from typing import Any, NamedTuple
from uuid import uuid4

from benchmark_service import (
    ComposeSource,
    DockerfileSource,
    ImageSource,
    Resources,
    Sandbox,
    SandboxBuildError,
    SandboxCreateRequest,
    SandboxError,
    SandboxProvider,
    UnsupportedSandboxConfigError,
)
from benchmark_service.sandbox.created import AnnouncedSandboxProvider, sandbox_created_scope
from benchmark_service.sandbox.types import SandboxSource
from benchmark_service.schemas import SandboxCreatedData

from tracker.services.datasets.artifacts import (
    MAX_ARTIFACT_BYTES,
    MAX_ARTIFACT_FILES,
    ArtifactSink,
    SkippedArtifact,
    StagedArtifact,
    collect_verifier_output,
)
from tracker.services.datasets.compose import ComposeRuntime, compose_runtime, compose_source, start_compose_runtime
from tracker.services.datasets.config import EnvironmentConfig, TaskConfig
from tracker.services.datasets.folder import COMPOSE_FILE, DOCKERFILE
from tracker.services.datasets.grading import (
    ARTIFACTS_DIR,
    OPEN_LOG_DIRS,
    VERIFIER_DIR,
    GradingSandbox,
    grade_task,
    keep,
)
from tracker.services.datasets.retrieve_task import sandbox_resources, stage_egress, with_gateway
from tracker.services.datasets.steps import step_config, step_layers
from tracker.sandbox import apply_egress_policy, format_image_build_error, runtime_sandbox
from tracker.egress import select_policy

logger = logging.getLogger(__name__)

TRANSFER_DIR = "/var/tmp/valkyrie-transfer"
CREATE_TIMEOUT_SEC = 900
CREATE_ATTEMPTS = 2
AUTO_STOP_MARGIN_MINUTES = 30
NAME_PREFIX_LENGTH = 40
RETRYABLE_CREATE_MESSAGES = ("already exists", "entered error state")
MAX_UNPACKED_BYTES = MAX_ARTIFACT_BYTES + MAX_ARTIFACT_FILES * 1024
NAME_CHARS_IN_MESSAGES = 80
_VERIFIER_UID_FIXES = {
    "harborframework/terminal-bench:cumulative-layout-shift-verifier-233a2643a4c87dc8"
    "@sha256:42cc205ae28a1aef26f4d2bf67e896179316ad7bc8397bfd28e1d84073c78be4": ("worker.py", r"2\*\*30"),
    "harborframework/terminal-bench:vba-userform-port-verifier-2561c54d4ae37e58"
    "@sha256:ce013facbe7cdaf21cd60b1930282bcfc3cdb6b0543682bed253453952e82a28": ("app_worker.py", "1000000000"),
}


class SeparateVerifierError(RuntimeError):
    pass


class ArtifactCarryError(SeparateVerifierError):
    pass


class _BoundedReader(io.RawIOBase):
    def __init__(self, source: io.BufferedIOBase, limit: int) -> None:
        self._source = source
        self._left = limit

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        data = self._source.read(len(buffer))
        self._left -= len(data)
        if self._left < 0:
            raise SeparateVerifierError("An artifact unpacks to more than this run will carry")
        buffer[: len(data)] = data
        return len(data)


class VerifierEnvironment(NamedTuple):
    source: SandboxSource
    upload_tests: bool
    compose: ComposeRuntime | None = None


class VerifierKind(StrEnum):
    IMAGE = "image"
    COMPOSE = "compose"
    DOCKERFILE = "dockerfile"
    AGENT = "agent"


Layers = Sequence[tuple[EnvironmentConfig | None, Path]]


def _layer_kind(environment: EnvironmentConfig | None, tests_dir: Path) -> VerifierKind | None:
    if (tests_dir / COMPOSE_FILE).is_file():
        return VerifierKind.COMPOSE
    if environment is not None and environment.docker_image:
        return VerifierKind.IMAGE
    if (tests_dir / DOCKERFILE).is_file():
        return VerifierKind.DOCKERFILE
    return None


def verifier_kind(layers: Layers) -> VerifierKind:
    return next((kind for layer in layers if (kind := _layer_kind(*layer)) is not None), VerifierKind.AGENT)


def verifier_environment(
    task_id: str,
    tests_dir: Path,
    config: TaskConfig,
    agent_source: SandboxSource,
    agent_compose: ComposeRuntime | None,
    layers: Layers | None = None,
) -> VerifierEnvironment:
    environment = config.verifier.environment
    for layer_environment, layer_tests in layers or [(environment, tests_dir)]:
        match _layer_kind(layer_environment, layer_tests):
            case VerifierKind.IMAGE if layer_environment is not None and layer_environment.docker_image:
                return VerifierEnvironment(ImageSource(image=layer_environment.docker_image), False)
            case VerifierKind.COMPOSE:
                own = config.model_copy(update={"environment": environment or EnvironmentConfig()})
                return VerifierEnvironment(compose_source(task_id, own), False, compose_runtime(tests_dir, own))
            case VerifierKind.DOCKERFILE:
                build_timeout = (environment or config.environment).build_timeout_sec
                return VerifierEnvironment(
                    DockerfileSource(dockerfile=str((tests_dir / DOCKERFILE).absolute()), build_timeout=build_timeout),
                    False,
                )
            case _:
                continue
    return VerifierEnvironment(agent_source, True, agent_compose)


def compose_verifier_resources(config: TaskConfig, task_dir: Path) -> list[Resources]:
    verifiers = (
        [(step_config(config, step), step_layers(config, step, task_dir)) for step in config.steps]
        if config.steps
        else [(config, [(config.verifier.environment, task_dir / "tests")])]
    )
    return [
        sandbox_resources(own.verifier.environment or own.environment, own.environment)
        for own, layers in verifiers
        if own.verifier.is_separate and verifier_kind(layers) == VerifierKind.COMPOSE
    ]


def _sandbox_name(task_id: str) -> str:
    prefix = re.sub(r"[^a-z0-9-]", "-", task_id.lower())[:NAME_PREFIX_LENGTH].strip("-") or "task"
    return f"{prefix}-verifier-{uuid4().hex[:12]}"


@contextmanager
def _collect_announcements(enabled: bool) -> Iterator[list[SandboxCreatedData]]:
    announced: list[SandboxCreatedData] = []
    if not enabled:
        yield announced
        return

    async def announce(provider: AnnouncedSandboxProvider, sandbox_id: str) -> None:
        announced.append(SandboxCreatedData(provider=provider, sandbox_id=sandbox_id))

    with sandbox_created_scope(announce):
        yield announced


def verifier_request(
    task_id: str, config: TaskConfig, source: SandboxSource, env_vars: dict[str, str], labels: dict[str, str]
) -> SandboxCreateRequest:
    environment = config.verifier.environment or config.environment
    policy = stage_egress(config.verifier, environment)
    return SandboxCreateRequest(
        source=source.outer if isinstance(source, ComposeSource) else source,
        requires_nested_docker=isinstance(source, ComposeSource),
        resources=sandbox_resources(environment, config.environment),
        name=_sandbox_name(task_id),
        labels=labels,
        env_vars=env_vars,
        auto_stop_interval=int(config.verifier.timeout_sec // 60) + AUTO_STOP_MARGIN_MINUTES,
        create_timeout=CREATE_TIMEOUT_SEC,
        network_block_all=policy == [] and not isinstance(source, ComposeSource),
    )


async def _create_sandbox(
    provider: SandboxProvider,
    task_id: str,
    config: TaskConfig,
    source: SandboxSource,
    env_vars: dict[str, str],
    labels: dict[str, str],
) -> Sandbox:
    for attempt in range(1, CREATE_ATTEMPTS + 1):
        try:
            return await provider.create_sandbox(verifier_request(task_id, config, source, env_vars, labels))
        except UnsupportedSandboxConfigError:
            raise
        except SandboxBuildError as error:
            if isinstance(source, DockerfileSource):
                raise format_image_build_error(f"verifier for {task_id}", error) from error
            raise
        except SandboxError as error:
            if attempt == CREATE_ATTEMPTS or not any(
                message in str(error).lower() for message in RETRYABLE_CREATE_MESSAGES
            ):
                raise
            logger.warning("The verifier sandbox for %s failed on attempt %d, retrying: %s", task_id, attempt, error)
    raise SeparateVerifierError(f"The verifier sandbox for {task_id} could not be created")


def _inside(path: str, name: str) -> bool:
    return path == name or path.startswith(f"{name}/")


def _plain(member: tarfile.TarInfo) -> tarfile.TarInfo:
    member.uid = member.gid = 0
    member.uname = member.gname = ""
    member.mode &= 0o777
    return member


def _clean_archive(
    archive_path: Path, name: str, source: str, scratch: Path, archive_root: str | None = None
) -> tuple[Path, bool]:
    unpacked = scratch / "unpacked"
    unpacked.mkdir()
    files = 0

    def keep_inside(member: tarfile.TarInfo, destination: str) -> tarfile.TarInfo | None:
        nonlocal files
        files += 1
        if files > MAX_ARTIFACT_FILES:
            raise SeparateVerifierError(f"Artifact {source} holds more than {MAX_ARTIFACT_FILES} entries")
        if archive_root is not None:
            path = posixpath.normpath(member.name.lstrip("/"))
            if archive_root and not _inside(path, archive_root):
                return None
            member = member.replace(
                name=posixpath.normpath(posixpath.join(name, posixpath.relpath(path, archive_root or "."))), deep=False
            )
            if member.islnk():
                member = member.replace(
                    linkname=posixpath.normpath(
                        posixpath.join(name, posixpath.relpath(member.linkname, archive_root or "."))
                    ),
                    deep=False,
                )
        member = tarfile.data_filter(member, destination)
        path = posixpath.normpath(member.name)
        if name and not _inside(path, name):
            raise SeparateVerifierError(
                f"Artifact {source} holds {member.name[:NAME_CHARS_IN_MESSAGES]!r}, outside itself"
            )
        if member.issym() or member.islnk():
            base = posixpath.dirname(path) if member.issym() else ""
            target = posixpath.normpath(posixpath.join(base, member.linkname))
            if name and not _inside(target, name):
                raise SeparateVerifierError(f"Artifact {source} holds a link that leaves it")
        return member

    try:
        with gzip.open(archive_path, "rb") as compressed:
            reader = io.BufferedReader(_BoundedReader(compressed, MAX_UNPACKED_BYTES))
            with tarfile.open(fileobj=reader, mode="r|") as archive:
                archive.extractall(unpacked, filter=keep_inside)
        if archive_root is not None and not (unpacked / name).exists():
            raise ArtifactCarryError(
                f"Artifact {source} is missing subtree {archive_root!r}. "
                "Re-run generation or align the artifact paths in task.toml with the saved run."
            )
        clean = scratch / "clean.tar.gz"
        with tarfile.open(clean, "w:gz") as repacked:
            repacked.add(unpacked / name, arcname=name, filter=_plain)
    except (tarfile.TarError, OSError, EOFError, KeyError) as error:
        raise SeparateVerifierError(f"Artifact {source} can't be carried: {str(error)[:200]}") from error
    return clean, (unpacked / name).is_dir()


async def _download(artifact: StagedArtifact, destination: Path) -> None:
    total = 0
    sink = await asyncio.to_thread(destination.open, "wb")
    try:
        async for chunk in artifact.read():
            total += len(chunk)
            if total > MAX_ARTIFACT_BYTES:
                raise SeparateVerifierError(f"Artifact {artifact.source} is over {MAX_ARTIFACT_BYTES} bytes")
            await asyncio.to_thread(sink.write, chunk)
    finally:
        await asyncio.to_thread(sink.close)


def ignore(_message: str) -> None:
    return None


async def _carry(verifier: Sandbox, artifact: StagedArtifact) -> None:
    name = posixpath.basename(artifact.source)
    parent = posixpath.dirname(artifact.source) or "/"
    with tempfile.TemporaryDirectory(prefix="artifact-") as scratch_name:
        scratch = Path(scratch_name)
        archive_path = scratch / "artifact.tar.gz"
        await _download(artifact, archive_path)
        try:
            clean, folder = await asyncio.to_thread(
                _clean_archive, archive_path, name, artifact.source, scratch, artifact.archive_root
            )
        except ArtifactCarryError as error:
            if artifact.archive_root is None:
                raise
            raise ArtifactCarryError(f"Saved agent output {artifact.archive_path}: {error}") from error
        except SeparateVerifierError as error:
            if artifact.archive_root is None:
                raise
            raise SeparateVerifierError(f"Saved agent output {artifact.archive_path}: {error}") from error
        remote = f"{TRANSFER_DIR}/{uuid4().hex}.tar.gz"
        await verifier.exec(f"mkdir -p {shlex.quote(TRANSFER_DIR)} {shlex.quote(parent)}")
        await verifier.upload_file(remote, await asyncio.to_thread(clean.read_bytes))
    target = shlex.quote(posixpath.join(parent, name))
    unpacked = await verifier.exec(
        f"{f'rm -rf {target} && ' if folder else ''}"
        f"tar -xzf {shlex.quote(remote)} -C {shlex.quote(parent)} && rm -f {shlex.quote(remote)} && "
        f"if [ -d {target} ]; then chmod a+rwx {target}; "
        f"elif [ {shlex.quote(parent)} != / ]; then chmod a+rwx {shlex.quote(parent)}; fi"
    )
    if unpacked.exit_code != 0:
        raise SeparateVerifierError(f"Could not unpack artifact {artifact.source}: {unpacked.output.strip()[-300:]}")


async def _carry_artifacts(
    verifier: Sandbox,
    staged: Sequence[StagedArtifact],
    skipped: Sequence[SkippedArtifact],
    say: Callable[[str], None] = ignore,
) -> None:
    for artifact in skipped:
        if artifact.absent:
            continue
        if artifact.source != ARTIFACTS_DIR:
            if artifact.user_error:
                raise ArtifactCarryError(f"Artifact {artifact.source} {artifact.reason}")
            raise SeparateVerifierError(f"Artifact {artifact.source} can't be carried: {artifact.reason}")
        say(f"The folder {ARTIFACTS_DIR} could not be carried to the verifier: {artifact.reason}")
    for artifact in staged:
        try:
            await _carry(verifier, artifact)
        except SeparateVerifierError as error:
            if artifact.source != ARTIFACTS_DIR or artifact.archive_root is not None:
                raise
            say(f"The folder {ARTIFACTS_DIR} could not be carried to the verifier: {error}")
    await verifier.exec(f"rm -rf {shlex.quote(VERIFIER_DIR)}")
    await verifier.exec(OPEN_LOG_DIRS)


async def grade_separately(
    task_id: str,
    config: TaskConfig,
    env: dict[str, str],
    sandbox_env: dict[str, str],
    tests_dir: Path,
    labels: Mapping[str, str],
    agent_source: SandboxSource,
    agent_compose: ComposeRuntime | None,
    provider: SandboxProvider,
    staged: Sequence[StagedArtifact],
    skipped: Sequence[SkippedArtifact],
    on_message: Callable[[str], None] | None = None,
    on_created: Callable[[SandboxCreatedData], None] | None = None,
    redact: Callable[[str], str] = keep,
    layers: Layers | None = None,
    gateway_url: str | None = None,
    default_user: str | None = None,
    image_workdir: Callable[[GradingSandbox, SandboxSource], Awaitable[str | None]] | None = None,
    *,
    artifact_sink: ArtifactSink | None = None,
    artifact_folder: str = "artifacts",
) -> dict[str, Any]:
    environment = verifier_environment(task_id, tests_dir, config, agent_source, agent_compose, layers)
    source = environment.source
    if on_message is not None:
        on_message(f"Starting a separate verifier for {task_id}")
    labels = {**labels, "valkyrie-role": "verifier"}
    policy = select_policy(
        stage_egress(config.verifier, config.verifier.environment or config.environment),
        "evaluation",
        phase="separate_verifier",
    )
    if gateway_url is not None:
        policy = with_gateway(policy, gateway_url)
    with _collect_announcements(on_created is not None) as announced:
        verifier = await _create_sandbox(provider, task_id, config, source, sandbox_env, labels)
    try:
        if on_created is not None:
            for created in announced:
                on_created(created)
        if isinstance(source, ComposeSource) and environment.compose is not None:
            await start_compose_runtime(verifier, source, environment.compose, sandbox_env)
        if policy != "*" and (policy or isinstance(source, ComposeSource)):
            await apply_egress_policy(verifier, policy)
        grader = runtime_sandbox(verifier, source)
        cwd = (
            await image_workdir(grader, source)
            if image_workdir is not None and not (config.verifier.environment or config.environment).workdir
            else None
        )
        await _carry_artifacts(grader, staged, skipped, on_message or ignore)
        if isinstance(source, ImageSource) and not environment.upload_tests:
            if uid_fix := _VERIFIER_UID_FIXES.get(source.image):
                script, bound = uid_fix
                fixed = await grader.exec(rf"sed -i '/secrets\.randbelow/s/{bound}/50000/' /tests/{script}")
                if fixed.exit_code != 0:
                    raise SeparateVerifierError(f"Could not limit the verifier worker UID for {task_id}")
        async with collect_verifier_output(
            task_id, grader, artifact_sink, artifact_folder, result_file=config.verifier.result_file
        ):
            result = await grade_task(
                task_id,
                config,
                env,
                tests_dir,
                grader,
                on_message,
                redact=redact,
                upload_tests=environment.upload_tests,
                cwd=cwd,
                default_user=default_user if source is agent_source else None,
            )
        result["metadata"]["verifier_environment_mode"] = "separate"
        return result
    finally:
        try:
            await provider.delete_sandbox(verifier.id)
        except Exception:
            logger.warning("The verifier sandbox %s for %s was not deleted", verifier.id, task_id, exc_info=True)
