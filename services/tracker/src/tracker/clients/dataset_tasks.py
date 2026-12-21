import asyncio
import logging
import posixpath
import tempfile
from collections import defaultdict
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from hashlib import sha256
from itertools import batched
from pathlib import Path
from typing import Any, NamedTuple, TypeVar

from benchmark_service import (
    ComposeSandbox,
    ComposeSource,
    DockerfileSource,
    ImageSource,
    Resources,
    SandboxCreateRequest,
    SandboxProvider,
    SandboxProviders,
    SandboxRecoveryAttempt,
    run_with_sandbox_recovery,
)
from benchmark_service.sandbox import SandboxProviderConfig
from benchmark_service.sandbox.command_env import CommandEnvSandbox
from benchmark_service.remote_grading import RemoteGradingAuthorization
from benchmark_service.sandbox.types import Sandbox, SandboxSource
from benchmark_service.schemas import (
    EgressPolicy,
    ChildEgress,
    GradingRequirementsResponse,
    JsonValue,
    MonitoringRequirementsResponse,
    RetrieveTaskResponse,
    SandboxCreatedData,
    SetupTaskResponse,
    TaskFilter,
    VerifyTaskIdsResponse,
)

from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.services.datasets.compose import start_compose_runtime
from tracker.services.datasets.config import MAIN_SERVICE, StepConfig, TaskConfig, VerifierConfig
from tracker.services.datasets.artifacts import (
    CONVENTION_ARTIFACT,
    SAVED_ARTIFACTS_RUN,
    ArtifactSink,
    collect_verifier_output,
    discard_staged,
    run_collect_hooks,
    saved_artifacts,
    stage_artifacts,
    upload_artifacts,
)
from tracker.services.datasets.env import SecretReader, resolve_env
from tracker.services.datasets.folder import (
    ENVIRONMENT_DIR,
    INSTRUCTION_FILE,
    STEP_TESTS,
    STEPS_DIR,
    WORKDIR,
    SandboxKind,
    read_instruction,
    sandbox_kind,
)
from tracker.services.datasets.grading import (
    ARTIFACTS_DIR,
    OPEN_LOG_DIRS,
    GradingSandbox,
    VerifierResultError,
    copy_workdir,
    grade_task,
    upload_dir,
)
from tracker.services.datasets.healthcheck import wait_until_healthy
from tracker.services.datasets.dockerfile import DockerfileLimitError, final_stage
from tracker.services.datasets.extract import UnsafeArchiveError
from tracker.services.datasets.image_config import ImageConfig, image_config
from tracker.services.datasets.oracle import SOLUTION_DIR, SOLUTION_REMOTE, SOLVE_SCRIPT
from tracker.services.datasets.ref import DatasetRef, LocalDataset
from tracker.services.datasets.retrieve_task import (
    TaskFolderResponse,
    retrieve_task_response,
    stage_egress,
    with_gateway,
    with_image_user,
)
from tracker.services.datasets.user import non_root_user, root_source
from tracker.services.datasets.rewards import extract_rewards
from tracker.services.datasets.separate_verifier import (
    Layers,
    VerifierKind,
    compose_verifier_resources,
    grade_separately,
    verifier_environment,
    verifier_kind,
    verifier_request,
)
from tracker.services.datasets.source import ArchiveSource, LocalFolderSource, TaskSource
from tracker.services.datasets.steps import (
    StepOutcome,
    below_min_reward,
    merged_tests,
    prepare_step,
    step_config,
    step_dir,
    step_layers,
    step_verifier,
)
from tracker.services.datasets.validate import validate_task
from tracker.runtime.run_egress import ScopedGateway
from tracker.runtime.storage import ObjectStore
from tracker.exceptions import InvalidSandboxConfigurationError
from tracker.sandbox import (
    apply_egress_policy,
    create_agent_error_redactor,
    runtime_sandbox,
    working_directory_command,
)

logger = logging.getLogger(__name__)

_Result = TypeVar("_Result")
TESTS_PART = "tests"
REGRADE_CHECK_CONCURRENCY = 32
MAX_REGRADE_PROBLEMS = 100


class TaskSelectionError(ValueError):
    pass


class InvalidTaskError(ValueError):
    pass


PROCESS_CWD_COMMAND = "readlink /proc/1/cwd"
UNREADABLE_IMAGE_CWDS = ("", "/")
UNDECLARED_IMAGE_CWDS = (*UNREADABLE_IMAGE_CWDS, "/root")


class ResolvedStep(NamedTuple):
    instruction: str
    verifier_env: dict[str, str]
    verifier_sandbox_env: dict[str, str]
    verifier: VerifierConfig


class ResolvedTask(NamedTuple):
    response: TaskFolderResponse
    instruction: str
    verifier_env: dict[str, str]
    verifier_sandbox_env: dict[str, str]
    secret_values: list[str]
    compose_verifier_resources: list[Resources]
    steps: dict[str, ResolvedStep]
    verifier: VerifierConfig
    verifier_image: SandboxCreateRequest | None


class DatasetTaskService:
    def __init__(
        self,
        source: TaskSource,
        read_secret: SecretReader | None = None,
        artifact_sink: ArtifactSink | None = None,
        *,
        regrade_only: bool = False,
        restrict_snapshots: bool = False,
    ) -> None:
        self._sandbox_providers = SandboxProviders()
        self.source = source
        self._read_secret = read_secret
        self._artifact_sink = artifact_sink
        self._regrade_only = regrade_only
        self._restrict_snapshots = restrict_snapshots
        self._tasks: dict[str, ResolvedTask] = {}
        self._image_configs: dict[str, ImageConfig] = {}
        self._image_config_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._build_contexts = AsyncExitStack()
        self._preparing: set[asyncio.Task[None]] = set()

    async def verify_task_ids(
        self, task_ids: list[str] | None, slice_str: str | None, dataset: str | None = None
    ) -> VerifyTaskIdsResponse:
        available = await self.source.task_ids()
        if not available:
            raise TaskSelectionError("The dataset has no tasks")
        if task_ids:
            missing = [task_id for task_id in dict.fromkeys(task_ids) if task_id not in available]
            if missing:
                raise TaskSelectionError(f"Tasks not found in the dataset: {', '.join(missing)}")
            return VerifyTaskIdsResponse(task_ids=list(dict.fromkeys(task_ids)))
        if slice_str:
            try:
                selected = available[TaskFilter(slice_str=slice_str).parse_slice()]
            except ValueError as error:
                raise TaskSelectionError(f"Invalid slice {slice_str!r}: {error}") from error
            if not selected:
                raise TaskSelectionError(f"The slice {slice_str!r} selects no tasks")
            return VerifyTaskIdsResponse(task_ids=selected)
        return VerifyTaskIdsResponse(task_ids=available)

    async def validate_local_tasks(self, task_ids: list[str]) -> None:
        await self.validate_run_preflight(task_ids)

    async def validate_run_preflight(
        self, task_ids: list[str], *, oracle: bool = False, has_grading_gateway: bool = True
    ) -> None:
        if isinstance(self.source, LocalFolderSource):

            def validate(source: LocalFolderSource) -> None:
                folders = source.task_folders()
                for task_id in task_ids:
                    if task_id not in folders:
                        raise FileNotFoundError(f"Task {task_id!r} is no longer in the dataset")
                    task_dir = folders[task_id]
                    config = self._config(task_id, task_dir)
                    if oracle:
                        _check_oracle_solution(task_id, task_dir, config)
                    _check_grading_gateway_available(task_id, config, has_grading_gateway=has_grading_gateway)

            await asyncio.to_thread(validate, self.source)
            return
        if not oracle and has_grading_gateway:
            return
        parts = (f"{SOLUTION_DIR}/{SOLVE_SCRIPT}", f"{STEPS_DIR}/*/{SOLUTION_DIR}/*") if oracle else ()

        async def check(task_id: str) -> None:
            async with self.source.open_task(task_id, parts) as task_dir:
                config = self._config(task_id, task_dir)
                if oracle:
                    _check_oracle_solution(task_id, task_dir, config)
                _check_grading_gateway_available(task_id, config, has_grading_gateway=has_grading_gateway)

        for batch in batched(task_ids, REGRADE_CHECK_CONCURRENCY):
            try:
                async with asyncio.TaskGroup() as group:
                    for task_id in batch:
                        group.create_task(check(task_id))
            except ExceptionGroup as failed:
                error = failed.exceptions[0]
                if isinstance(error, (DockerfileLimitError, UnsafeArchiveError)):
                    raise InvalidTaskError(str(error)) from error
                raise error from None

    async def retrieve_task(
        self, task_id: str, skip_validation: bool = False, dataset: str | None = None
    ) -> RetrieveTaskResponse:
        return (await self._task(task_id)).response

    async def _task(self, task_id: str) -> ResolvedTask:
        if task_id not in self._tasks:
            async with self.source.open_task(task_id) as task_dir:
                config = self._config(task_id, task_dir)
                build_dir = task_dir
                async with AsyncExitStack() as pending:
                    if sandbox_kind(task_dir, config) in (SandboxKind.DOCKERFILE, SandboxKind.COMPOSE):
                        build_dir = await pending.enter_async_context(self.source.open_task(task_id, [ENVIRONMENT_DIR]))
                    response = retrieve_task_response(build_dir, config)
                    if isinstance(response.source, (ImageSource, DockerfileSource)) and (
                        user := await self._image_user(task_id, response.source)
                    ):
                        response = with_image_user(
                            response,
                            user,
                            root_source(
                                response.source,
                                Path(pending.enter_context(tempfile.TemporaryDirectory())),
                                config.environment.build_timeout_sec,
                            ),
                        )
                    env, secret_env = await resolve_env(
                        {} if self._regrade_only else response.env,
                        self._read_secret,
                        f"Task {task_id!r} [environment].env",
                    )
                    verifier_env, sandbox_env, secret_values = await self._resolve_grader(
                        f"Task {task_id!r}", config.verifier
                    )
                    secret_values.extend(env[name] for name in secret_env)
                    steps: dict[str, ResolvedStep] = {}
                    for step in [] if self._regrade_only else config.steps:
                        verifier = step_verifier(config, step)
                        step_env, step_sandbox_env, step_secrets = await self._resolve_grader(
                            f"Task {task_id!r} step {step.name!r}", verifier
                        )
                        instruction = read_instruction(step_dir(task_dir, step) / INSTRUCTION_FILE)
                        steps[step.name] = ResolvedStep(instruction, step_env, step_sandbox_env, verifier)
                        secret_values.extend(step_secrets)
                    instruction_path = task_dir / INSTRUCTION_FILE
                    verifier_image = None
                    if config.verifier.is_separate and not config.steps:
                        verifier = verifier_environment(
                            task_id, task_dir / TESTS_PART, config, response.source, response.compose
                        )
                        if verifier.source is not response.source:
                            verifier_image = verifier_request(task_id, config, verifier.source, sandbox_env, {})
                    self._tasks[task_id] = ResolvedTask(
                        response.model_copy(update={"env": env, "secret_env": secret_env}),
                        read_instruction(instruction_path) if instruction_path.is_file() else "",
                        verifier_env,
                        sandbox_env,
                        secret_values,
                        compose_verifier_resources(config, task_dir),
                        steps,
                        config.verifier,
                        verifier_image,
                    )
                    self._build_contexts.push_async_exit(pending.pop_all())
        return self._tasks[task_id]

    async def _resolve_grader(
        self, scope: str, grader: VerifierConfig
    ) -> tuple[dict[str, str], dict[str, str], list[str]]:
        env, from_secrets = await resolve_env(grader.env, self._read_secret, f"{scope} [verifier].env")
        sandbox_env, sandbox_secrets = await resolve_env(
            grader.environment.env if grader.environment else {},
            self._read_secret,
            f"{scope} [verifier.environment].env",
        )
        return (
            env,
            sandbox_env,
            [*(env[name] for name in from_secrets), *(sandbox_env[name] for name in sandbox_secrets)],
        )

    async def regrade_requirements(self, task_ids: list[str]) -> bool:
        incompatible: list[str] = []
        checked: set[bytes] = set()

        async def check(task_id: str) -> VerifierConfig | str:
            async with self.source.open_task(task_id) as task_dir:
                config = self._config(task_id, task_dir)
                try:
                    _check_regradable(task_id, config, lambda: retrieve_task_response(task_dir, config).cwd_from_image)
                except InvalidTaskError as error:
                    return str(error)
                return config.verifier

        async def check_batch(batch: tuple[str, ...]) -> bool:
            try:
                async with asyncio.TaskGroup() as group:
                    checks = [group.create_task(check(task_id)) for task_id in batch]
            except ExceptionGroup as failed:
                error = failed.exceptions[0]
                if isinstance(error, (DockerfileLimitError, UnsafeArchiveError)):
                    raise InvalidTaskError(str(error)) from error
                raise error from None
            verifiers: list[tuple[str, VerifierConfig]] = []
            for task_id, task in zip(batch, checks, strict=True):
                result = task.result()
                if isinstance(result, str):
                    incompatible.append(result)
                else:
                    verifiers.append((task_id, result))
            if incompatible:
                return False
            needs_gateway = False
            for task_id, verifier in verifiers:
                needs_gateway |= bool(verifier.models)
                settings = sha256(verifier.model_dump_json(include={"env", "environment"}).encode()).digest()
                if settings not in checked:
                    await self._resolve_grader(f"Task {task_id!r}", verifier)
                    checked.add(settings)
            return needs_gateway

        needs_gateway = False
        for batch in batched(task_ids, REGRADE_CHECK_CONCURRENCY):
            needs_gateway |= await check_batch(batch)
            if len(incompatible) > MAX_REGRADE_PROBLEMS:
                raise InvalidTaskError("; ".join([*incompatible[:MAX_REGRADE_PROBLEMS], "Additional problems omitted"]))
        if incompatible:
            raise InvalidTaskError("; ".join(incompatible))
        return needs_gateway

    async def regrade(
        self,
        task_id: str,
        eval_resume_state: Mapping[str, Any],
        *,
        objects: ObjectStore,
        labels: Mapping[str, str],
        sandbox_provider: SandboxProviderConfig | None,
        on_message: Callable[[str], None] | None = None,
        on_sandbox_created: Callable[[SandboxCreatedData], None] | None = None,
        grading_gateway: ScopedGateway | None = None,
    ) -> JsonValue:
        run_id = eval_resume_state.get(SAVED_ARTIFACTS_RUN)
        if not isinstance(run_id, str):
            raise InvalidSandboxConfigurationError(f"Task {task_id} of a dataset has no saved artifacts to regrade")
        task = await self._task(task_id)
        async with self.source.open_task(task_id, [TESTS_PART]) as task_dir:
            config = self._config(task_id, task_dir)
            _check_regradable(task_id, config, lambda: task.response.cwd_from_image)
            staged, skipped = await saved_artifacts(objects, run_id, task_id, config.artifacts, task.response.cwd)
            verifier_env, redact, gateway = _grading_gateway(task_id, config, task, task.verifier_env, grading_gateway)
            return await grade_separately(
                task_id,
                config,
                verifier_env,
                task.verifier_sandbox_env,
                task_dir / TESTS_PART,
                labels,
                task.response.source,
                task.response.compose,
                self._provider(sandbox_provider),
                staged,
                skipped,
                on_message,
                on_sandbox_created,
                redact,
                None,
                gateway.url if gateway is not None else None,
                task.response.image_user,
                self._image_workdir,
                artifact_sink=self._artifact_sink,
            )

    def get_sandbox_provider(self, provider: SandboxProviderConfig) -> SandboxProvider:
        return self._sandbox_providers.get(provider)

    async def run_with_sandbox_recovery(
        self,
        task_id: str,
        run_id: str,
        operation: Callable[[SandboxRecoveryAttempt], Awaitable[_Result]],
        *,
        dataset: str | None = None,
        retryable_attempt_errors: tuple[type[Exception], ...] = (),
        default_max_attempts: int = 1,
        retry_delay_s: float = 2.0,
        on_retry: Callable[[SandboxRecoveryAttempt, Exception], Awaitable[None] | None] | None = None,
        attempt_id: str | None = None,
        email: str | None = None,
    ) -> _Result:
        return await run_with_sandbox_recovery(
            lambda: self.retrieve_task(task_id, dataset=dataset),
            task_id,
            run_id,
            operation,
            retryable_attempt_errors=retryable_attempt_errors,
            default_max_attempts=default_max_attempts,
            retry_delay_s=retry_delay_s,
            on_retry=on_retry,
            attempt_id=attempt_id,
            email=email,
        )

    async def __aenter__(self) -> "DatasetTaskService":
        return self

    async def __aexit__(self, *_args: object) -> None:
        await self.close()

    async def close(self) -> None:
        for preparing in self._preparing:
            preparing.cancel()
        async with self._build_contexts:
            await self._sandbox_providers.close()

    async def setup_task(
        self,
        task_id: str,
        instance_id: str,
        sandbox_provider: SandboxProviderConfig | None = None,
        on_message: Callable[[str], None] | None = None,
        dataset: str | None = None,
        child_egress: dict[str, ChildEgress] | None = None,
        remote_grading_authorization: RemoteGradingAuthorization | None = None,
        env_vars: Mapping[str, str] | None = None,
    ) -> SetupTaskResponse:
        task = await self._task(task_id)
        for resources in task.compose_verifier_resources:
            self._provider(sandbox_provider).fit(resources, requires_nested_docker=True)
        if task.verifier_image is not None:
            self._prepare_image(self._provider(sandbox_provider), task_id, task.verifier_image)
        outer = await self._sandbox(instance_id, sandbox_provider)
        if env_vars:
            outer = CommandEnvSandbox(outer, env_vars)
        if isinstance(task.response.source, ComposeSource) and task.response.compose is not None:
            await start_compose_runtime(outer, task.response.source, task.response.compose, task.response.env)
        sandbox = runtime_sandbox(outer, task.response.source)
        if env_vars and sandbox is not outer:
            sandbox = CommandEnvSandbox(sandbox, env_vars)
        await sandbox.exec(OPEN_LOG_DIRS)
        if not task.response.steps:
            await sandbox.exec(working_directory_command(task.response.cwd, task.response.agent_user))
            async with self.source.open_task(task_id, [WORKDIR]) as task_dir:
                if (task_dir / WORKDIR).is_dir():
                    if on_message is not None:
                        on_message(f"Copying {WORKDIR}/ into {task.response.cwd}")
                    await copy_workdir(sandbox, task_dir / WORKDIR, task.response.cwd, task.response.agent_user)

        if task.response.healthcheck is not None:
            await wait_until_healthy(sandbox, task.response.healthcheck)

        if not task.response.steps:
            await sandbox.upload_file(task.response.problem_path, task.instruction.encode())
        return SetupTaskResponse(status="ok")

    def _prepare_image(self, provider: SandboxProvider, task_id: str, request: SandboxCreateRequest) -> None:
        async def prepare() -> None:
            try:
                await provider.prepare_image(request)
            except Exception:
                logger.warning("The verifier image of %s was not prepared", task_id, exc_info=True)

        preparing = asyncio.create_task(prepare())
        self._preparing.add(preparing)
        preparing.add_done_callback(self._preparing.discard)

    async def use_image_workdir(
        self, task_id: str, instance_id: str, sandbox_provider: SandboxProviderConfig | None = None
    ) -> TaskFolderResponse:
        task = await self._task(task_id)
        if not task.response.cwd_from_image:
            return task.response
        workdir = await self._image_workdir(await self._sandbox(instance_id, sandbox_provider), task.response.source)
        cwd = workdir or task.response.cwd
        response = task.response.model_copy(
            update={
                "cwd": cwd,
                "problem_path": f"{cwd}/{INSTRUCTION_FILE}",
                "cwd_from_image": False,
                "workdir": workdir,
            }
        )
        self._tasks[task_id] = task._replace(response=response)
        return response

    async def _image_workdir(self, sandbox: GradingSandbox, source: SandboxSource) -> str | None:
        if isinstance(source, DockerfileSource) and (declared := final_stage(Path(source.dockerfile)).workdir):
            return declared
        result = await sandbox.exec(PROCESS_CWD_COMMAND)
        image_cwd = result.output.strip() if result.exit_code == 0 else ""
        if image_cwd in UNDECLARED_IMAGE_CWDS:
            image_cwd = await self._registry_workdir(source) or ""
        return image_cwd if image_cwd not in UNREADABLE_IMAGE_CWDS else None

    async def _registry_workdir(self, source: SandboxSource) -> str | None:
        match source:
            case ImageSource(image=image):
                pass
            case DockerfileSource(dockerfile=dockerfile):
                image = final_stage(Path(dockerfile)).base
            case _:
                image = None
        config = await self._image_config(image)
        return config.workdir if config is not None else None

    async def _image_user(self, task_id: str, source: ImageSource | DockerfileSource) -> str | None:
        if isinstance(source, DockerfileSource):
            stage = final_stage(Path(source.dockerfile))
            declared, image = stage.user, stage.base
        else:
            declared, image = None, source.image
        if declared is None:
            config = await self._image_config(image)
            if config is None:
                return None
            declared = config.user
        try:
            return non_root_user(declared)
        except ValueError as error:
            logger.warning("Task %r runs as its image's default user because its USER is not valid: %s", task_id, error)
            return None

    async def _image_config(self, image: str | None) -> ImageConfig | None:
        if image is None:
            return None
        async with self._image_config_locks[image]:
            if image not in self._image_configs and (config := await image_config(image)) is not None:
                self._image_configs[image] = config
        return self._image_configs.get(image)

    async def prepare_step(
        self,
        task_id: str,
        instance_id: str,
        step_name: str,
        sandbox_provider: SandboxProviderConfig | None = None,
        on_message: Callable[[str], None] | None = None,
    ) -> None:
        task = await self._task(task_id)
        outer = await self._sandbox(instance_id, sandbox_provider)
        async with self.source.open_task(task_id, [f"{STEPS_DIR}/{step_name}"]) as task_dir:
            config = self._config(task_id, task_dir)
            step = _find_step(config, step_name)
            await prepare_step(
                runtime_sandbox(outer, task.response.source),
                step,
                step_dir(task_dir, step),
                task.steps[step.name].instruction,
                task.response.problem_path,
                task.response.cwd,
                next(plan.agent_user for plan in task.response.steps if plan.name == step.name),
                lambda message: on_message(message) if on_message is not None else None,
            )

    async def upload_solution(
        self,
        task_id: str,
        instance_id: str,
        step_name: str | None = None,
        sandbox_provider: SandboxProviderConfig | None = None,
    ) -> tuple[dict[str, str], list[str]]:
        task = await self._task(task_id)
        step_solution = f"{STEPS_DIR}/{step_name}/{SOLUTION_DIR}" if step_name else None
        async with self.source.open_task(
            task_id, [SOLUTION_DIR, *([step_solution] if step_solution else [])]
        ) as task_dir:
            config = self._config(task_id, task_dir)
            solution = step_solution if step_solution and (task_dir / step_solution).is_dir() else SOLUTION_DIR
            if not (task_dir / solution / SOLVE_SCRIPT).is_file():
                raise InvalidTaskError(f"Task {task_id!r} has no {solution}/{SOLVE_SCRIPT} for the oracle to run")
            agent = runtime_sandbox(await self._sandbox(instance_id, sandbox_provider), task.response.source)
            await agent.exec(f"rm -rf {SOLUTION_REMOTE}")
            await upload_dir(agent, task_dir / solution, SOLUTION_REMOTE)
            await agent.exec(f"chmod -R a+rX {SOLUTION_REMOTE}")
        env, from_secrets = await resolve_env(
            config.solution.env, self._read_secret, f"Task {task_id!r} [solution].env"
        )
        return env, [env[name] for name in from_secrets]

    async def grade_step(
        self,
        task_id: str,
        instance_id: str,
        step_name: str,
        sandbox_provider: SandboxProviderConfig | None = None,
        on_message: Callable[[str], None] | None = None,
        on_sandbox_created: Callable[[SandboxCreatedData], None] | None = None,
        grading_gateway: ScopedGateway | None = None,
    ) -> StepOutcome:
        provider = self._provider(sandbox_provider)
        outer = await provider.get_sandbox(instance_id)
        task = await self._task(task_id)
        parts = [TESTS_PART, f"{STEPS_DIR}/{step_name}/{STEP_TESTS}"]
        async with self.source.open_task(task_id, parts) as task_dir:
            config = self._config(task_id, task_dir)
            step = _find_step(config, step_name)
            own_tests = step_dir(task_dir, step) / STEP_TESTS
            with merged_tests(task_dir / TESTS_PART, own_tests) as tests_dir:
                resolved = task.steps[step.name]
                try:
                    result = await self._grade(
                        task_id,
                        step_config(config, step),
                        task,
                        tests_dir,
                        resolved.verifier_env,
                        resolved.verifier_sandbox_env,
                        outer,
                        provider,
                        on_message,
                        on_sandbox_created,
                        folder=f"{STEPS_DIR}/{step.name}/artifacts",
                        reset_tests=True,
                        layers=step_layers(config, step, task_dir),
                        gateway=grading_gateway,
                    )
                except VerifierResultError as error:
                    return StepOutcome(step.name, None, problem=str(error))
        rewards = extract_rewards(result)
        stopped = below_min_reward(step, rewards) if rewards is not None else None
        return StepOutcome(
            step.name,
            rewards,
            stopped,
            metadata=result.get("metadata"),
            details=result.get("verifier_result", {}).get("details"),
        )

    async def grading_requirements(self, task_id: str, dataset: str | None = None) -> list[str]:
        task = await self._task(task_id)
        models = dict.fromkeys(task.verifier.models)
        for step in task.steps.values():
            models.update(dict.fromkeys(step.verifier.models))
        return list(models)

    async def grading_verifier(self, task_id: str, step_name: str | None = None) -> VerifierConfig:
        task = await self._task(task_id)
        verifier = task.verifier if step_name is None else task.steps[step_name].verifier
        return verifier.model_copy(update={"models": list(dict.fromkeys(verifier.models))})

    async def grading_requirements_response(
        self, task_id: str, dataset: str | None = None
    ) -> GradingRequirementsResponse:
        return GradingRequirementsResponse(models=await self.grading_requirements(task_id, dataset))

    async def monitoring_requirements(
        self, task_ids: list[str], dataset: str | None = None
    ) -> MonitoringRequirementsResponse:
        return MonitoringRequirementsResponse()

    def _config(self, task_id: str, task_dir: Path) -> TaskConfig:
        report = validate_task(task_dir)
        if report.config is None or not report.ok:
            raise InvalidTaskError(f"Task {task_id!r} is not valid: {'; '.join(report.errors)}")
        config = report.config
        if self._restrict_snapshots and config.environment.snapshot:
            if (
                not self._regrade_only
                or not config.verifier.is_separate
                or verifier_kind([(config.verifier.environment, task_dir / TESTS_PART)]) == VerifierKind.AGENT
            ):
                raise InvalidTaskError(
                    f"Task {task_id!r} uses a snapshot. Connect your own sandbox provider to use dataset snapshots."
                )
        return config

    async def evaluate_instance(
        self,
        task_id: str,
        instance_id: str,
        sandbox_provider: SandboxProviderConfig | None = None,
        on_message: Callable[[str], None] | None = None,
        on_sandbox_created: Callable[[SandboxCreatedData], None] | None = None,
        grading_gateway: ScopedGateway | None = None,
    ) -> JsonValue:
        provider = self._provider(sandbox_provider)
        outer = await provider.get_sandbox(instance_id)
        task = await self._task(task_id)
        if task.response.steps:
            raise InvalidTaskError(f"Task {task_id!r} has steps, which are graded one at a time")
        async with self.source.open_task(task_id, [TESTS_PART]) as task_dir:
            config = self._config(task_id, task_dir)
            return await self._grade(
                task_id,
                config,
                task,
                task_dir / TESTS_PART,
                task.verifier_env,
                task.verifier_sandbox_env,
                outer,
                provider,
                on_message,
                on_sandbox_created,
                gateway=grading_gateway,
            )

    async def _grade(
        self,
        task_id: str,
        config: TaskConfig,
        task: ResolvedTask,
        tests_dir: Path,
        verifier_env: dict[str, str],
        verifier_sandbox_env: dict[str, str],
        outer: Sandbox,
        provider: SandboxProvider,
        on_message: Callable[[str], None] | None,
        on_created: Callable[[SandboxCreatedData], None] | None,
        *,
        folder: str = "artifacts",
        reset_tests: bool = False,
        layers: Layers | None = None,
        gateway: ScopedGateway | None = None,
    ) -> dict[str, Any]:
        def say(message: str) -> None:
            if on_message is not None:
                on_message(message)

        verifier_env, redact, gateway = _grading_gateway(task_id, config, task, verifier_env, gateway)
        services = _services(outer, task.response.source, config)
        sandbox = services[MAIN_SERVICE]

        await run_collect_hooks(services, config.verifier.collect, say, task.response.cwd)
        artifacts = list(config.artifacts)
        declared = any(
            posixpath.normpath(artifact.source) == ARTIFACTS_DIR and artifact.service in (None, MAIN_SERVICE)
            for artifact in artifacts
        )
        if not declared and (await sandbox.exec(f"find {ARTIFACTS_DIR} -mindepth 1 -print -quit")).output.strip():
            artifacts.append(CONVENTION_ARTIFACT)
        staged, skipped = await stage_artifacts(services, artifacts, task.response.cwd) if artifacts else ([], [])
        try:
            for artifact in skipped:
                say(f"Artifact {artifact.source} was skipped: {artifact.reason}")
            if self._artifact_sink is not None:
                await upload_artifacts(task_id, staged, skipped, self._artifact_sink, say, folder)
            if not config.verifier.is_separate:
                await discard_staged(services, staged)
                async with (
                    collect_verifier_output(
                        task_id, sandbox, self._artifact_sink, folder, result_file=config.verifier.result_file
                    ),
                    _open_to_gateway(outer, stage_egress(config.verifier, config.environment), gateway),
                ):
                    return await grade_task(
                        task_id,
                        config,
                        verifier_env,
                        tests_dir,
                        sandbox,
                        on_message,
                        redact=redact,
                        reset_tests=reset_tests,
                        cwd=task.response.workdir,
                        default_user=task.response.image_user,
                    )
            return await grade_separately(
                task_id,
                config,
                verifier_env,
                verifier_sandbox_env,
                tests_dir,
                services[MAIN_SERVICE].labels or {},
                task.response.source,
                task.response.compose,
                provider,
                staged,
                skipped,
                on_message,
                on_created,
                redact,
                layers,
                gateway.url if gateway is not None else None,
                task.response.image_user,
                self._image_workdir,
                artifact_sink=self._artifact_sink,
                artifact_folder=folder,
            )
        finally:
            await discard_staged(services, staged)

    def _provider(self, config: SandboxProviderConfig | None) -> SandboxProvider:
        if config is None:
            raise ValueError("A sandbox provider is needed to reach the task's sandbox")
        return self.get_sandbox_provider(config)

    async def _sandbox(self, instance_id: str, config: SandboxProviderConfig | None) -> Sandbox:
        return await self._provider(config).get_sandbox(instance_id)


@asynccontextmanager
async def _open_to_gateway(
    sandbox: Sandbox, policy: EgressPolicy | None, gateway: ScopedGateway | None
) -> AsyncIterator[None]:
    if gateway is None or not isinstance(policy, list):
        yield
        return

    await apply_egress_policy(sandbox, with_gateway(policy, gateway.url))
    try:
        yield
    finally:
        await apply_egress_policy(sandbox, policy)


def _check_regradable(task_id: str, config: TaskConfig, cwd_from_image: Callable[[], bool]) -> None:
    if config.steps or not config.verifier.is_separate:
        raise InvalidTaskError(f"Task {task_id!r} has steps or grades in the agent's sandbox, so it can't be regraded")
    if cwd_from_image() and any(not artifact.source.startswith("/") for artifact in config.artifacts):
        raise InvalidTaskError(
            f"Task {task_id!r} has a relative artifact path and takes its working directory from its image"
        )


def _find_step(config: TaskConfig, name: str) -> StepConfig:
    for step in config.steps:
        if step.name == name:
            return step
    raise InvalidTaskError(f"The task has no step named {name!r}")


def _services(outer: Sandbox, source: SandboxSource, config: TaskConfig) -> dict[str, Sandbox]:
    if not isinstance(source, ComposeSource):
        return {MAIN_SERVICE: outer}
    named = {MAIN_SERVICE, *(hook.service for hook in config.verifier.collect)}
    named |= {artifact.service for artifact in config.artifacts if artifact.service}
    return {name: ComposeSandbox(outer, source.model_copy(update={"service": name})) for name in named}


def _check_oracle_solution(task_id: str, task_dir: Path, config: TaskConfig) -> None:
    if not config.steps:
        if not (task_dir / SOLUTION_DIR / SOLVE_SCRIPT).is_file():
            raise InvalidTaskError(f"Task {task_id!r} has no {SOLUTION_DIR}/{SOLVE_SCRIPT} for the oracle to run")
        return
    for step in config.steps:
        step_solution = f"{STEPS_DIR}/{step.name}/{SOLUTION_DIR}"
        solution = step_solution if (task_dir / step_solution).is_dir() else SOLUTION_DIR
        if not (task_dir / solution / SOLVE_SCRIPT).is_file():
            raise InvalidTaskError(f"Task {task_id!r} has no {solution}/{SOLVE_SCRIPT} for the oracle to run")


def _check_grading_gateway_available(task_id: str, config: TaskConfig, *, has_grading_gateway: bool) -> None:
    if has_grading_gateway:
        return
    needs_gateway = (
        any(step_verifier(config, step).models for step in config.steps)
        if config.steps
        else bool(config.verifier.models)
    )
    if needs_gateway:
        raise InvalidSandboxConfigurationError(
            f"Task {task_id!r} lists [verifier].models, but this run has no Model Gateway grading token. "
            "Start the run in a project that has a Gateway key."
        )


def _grading_gateway(
    task_id: str, config: TaskConfig, task: ResolvedTask, verifier_env: dict[str, str], gateway: ScopedGateway | None
) -> tuple[dict[str, str], Callable[[str], str], ScopedGateway | None]:
    if not config.verifier.models:
        return verifier_env, create_agent_error_redactor(task.secret_values), None
    if gateway is None:
        raise InvalidSandboxConfigurationError(
            f"Task {task_id!r} lists [verifier].models, but this run has no Model Gateway grading token. "
            "Start the run in a project that has a Gateway key."
        )
    return (
        verifier_env | {MODEL_GATEWAY_URL: gateway.url, MODEL_GATEWAY_API_KEY: gateway.token},
        create_agent_error_redactor([*task.secret_values, gateway.token]),
        gateway,
    )


def dataset_service(
    ref: DatasetRef,
    objects: ObjectStore,
    read_secret: SecretReader | None = None,
    artifact_sink: ArtifactSink | None = None,
    tasks: Mapping[str, str] | None = None,
    *,
    regrade_only: bool = False,
    restrict_snapshots: bool = False,
) -> DatasetTaskService:
    if isinstance(ref, LocalDataset):
        return DatasetTaskService(
            LocalFolderSource(Path(ref.path)), read_secret, artifact_sink, regrade_only=regrade_only
        )
    if ref.dataset_id is None or tasks is None:
        raise ValueError(f"The dataset {ref.benchmark}/{ref.dataset} has not been resolved to a version")
    return DatasetTaskService(
        ArchiveSource(objects, ref.dataset_id, tasks),
        read_secret,
        artifact_sink,
        regrade_only=regrade_only,
        restrict_snapshots=restrict_snapshots,
    )
