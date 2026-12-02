import math
from pathlib import Path

import httpx
from benchmark_service import (
    ComposeSource,
    DockerfileSource,
    ImageSource,
    MCPServer,
    Resources,
    SnapshotSource,
    TargetedSnapshotSource,
)
from benchmark_service.schemas import BenchmarkEgressPlan, EgressPolicy, RetrieveTaskResponse
from pydantic import BaseModel, Field

from tracker.services.datasets.compose import ComposeRuntime, compose_runtime, compose_source
from tracker.services.datasets.config import (
    EnvironmentConfig,
    HealthcheckConfig,
    MultiStepRewardStrategy,
    NetworkMode,
    NetworkSettings,
    TaskConfig,
)
from tracker.services.datasets.dockerfile import final_stage
from tracker.services.datasets.folder import (
    COMPOSE_FILE,
    DOCKERFILE,
    ENVIRONMENT_DIR,
    INSTRUCTION_FILE,
    SandboxKind,
    sandbox_kind,
)
from tracker.services.datasets.steps import step_agent, step_verifier

DEFAULT_CWD = "/workspace"
DEFAULT_MEMORY_GB = 1
DEFAULT_DISK_GB = 15


class UnsupportedTaskError(ValueError):
    pass


class StepPlan(BaseModel):
    name: str
    agent_timeout: float | None = None
    agent_user: str | None = None
    egress_run: EgressPolicy | None
    egress_evaluation: EgressPolicy | None


class TaskFolderResponse(RetrieveTaskResponse):
    env: dict[str, str] = Field(default_factory=dict)
    secret_env: list[str] = Field(default_factory=list)
    agent_user: str | None = None
    image_user: str | None = None
    healthcheck: HealthcheckConfig | None = None
    compose: ComposeRuntime | None = None
    steps: list[StepPlan] = Field(default_factory=list)
    reward_strategy: MultiStepRewardStrategy = MultiStepRewardStrategy.MEAN
    cwd_from_image: bool = False
    workdir: str | None = None


def stage_egress(stage: NetworkSettings, environment: EnvironmentConfig) -> EgressPolicy | None:
    settings = stage if stage.network_mode is not None else environment
    match settings.network_mode:
        case None:
            return None
        case NetworkMode.NO_NETWORK:
            return []
        case NetworkMode.ALLOWLIST:
            return list(settings.allowed_hosts or [])
        case _:
            return "*"


def with_gateway(policy: EgressPolicy, gateway_url: str) -> EgressPolicy:
    if policy == "*":
        return policy

    host = httpx.URL(gateway_url).host
    return policy if host in policy else [*policy, host]


FolderSource = ImageSource | DockerfileSource | ComposeSource | SnapshotSource | TargetedSnapshotSource


def sandbox_source(task_dir: Path, config: TaskConfig) -> FolderSource:
    environment = config.environment
    match sandbox_kind(task_dir, config):
        case SandboxKind.SNAPSHOT if snapshot := environment.snapshot:
            if target := environment.snapshot_target:
                return TargetedSnapshotSource(snapshot=snapshot, target=target)
            return SnapshotSource(snapshot=snapshot)
        case SandboxKind.COMPOSE:
            return compose_source(task_dir.name, config)
        case SandboxKind.IMAGE if image := environment.docker_image:
            return ImageSource(image=image)
        case SandboxKind.DOCKERFILE:
            return DockerfileSource(
                dockerfile=str((task_dir / ENVIRONMENT_DIR / DOCKERFILE).absolute()),
                build_timeout=environment.build_timeout_sec,
            )
        case _:
            raise UnsupportedTaskError(
                f"Task {task_dir.name!r} has no snapshot, docker_image, {ENVIRONMENT_DIR}/{DOCKERFILE} "
                f"or {ENVIRONMENT_DIR}/{COMPOSE_FILE} to run"
            )


def sandbox_resources(environment: EnvironmentConfig, fallback: EnvironmentConfig | None = None) -> Resources:
    gpus = environment.gpus or 0
    cpus = environment.cpus or (fallback.cpus if fallback else None)
    memory_mb = environment.memory_mb or (fallback.memory_mb if fallback else None)
    storage_mb = environment.storage_mb or (fallback.storage_mb if fallback else None)
    return Resources(
        vcpu=cpus or 1,
        memory=math.ceil(memory_mb / 1024) if memory_mb else DEFAULT_MEMORY_GB,
        disk=math.ceil(storage_mb / 1024) if storage_mb else DEFAULT_DISK_GB,
        gpu=gpus,
        gpu_type=environment.gpu_types if gpus and environment.gpu_types else None,
    )


def retrieve_task_response(task_dir: Path, config: TaskConfig) -> TaskFolderResponse:
    environment = config.environment
    source = sandbox_source(task_dir, config)
    compose = isinstance(source, ComposeSource)
    workdir = environment.workdir or final_stage(task_dir / ENVIRONMENT_DIR / DOCKERFILE).workdir
    cwd = workdir or DEFAULT_CWD
    return TaskFolderResponse(
        source=source,
        problem_path=f"{cwd}/{INSTRUCTION_FILE}",
        cwd=cwd,
        agent_timeout=config.agent.timeout_sec,
        resources=sandbox_resources(environment),
        egress=BenchmarkEgressPlan(
            run_through_proxy=config.egress.run_through_proxy,
            run_inspect=config.egress.run_inspect,
            setup_task="*" if compose else stage_egress(environment, environment),
            run=stage_egress(config.agent, environment),
            evaluation=stage_egress(config.verifier, environment),
        ),
        env=dict(environment.env),
        agent_user=config.agent.user,
        healthcheck=environment.healthcheck,
        compose=compose_runtime(task_dir / ENVIRONMENT_DIR, config) if compose else None,
        steps=[
            StepPlan(
                name=step.name,
                agent_timeout=step_agent(config, step).timeout_sec,
                agent_user=step_agent(config, step).user,
                egress_run=stage_egress(step_agent(config, step), environment),
                egress_evaluation=stage_egress(step_verifier(config, step), environment),
            )
            for step in config.steps
        ],
        reward_strategy=config.reward_strategy,
        cwd_from_image=workdir is None and not compose,
        workdir=workdir,
        mcp_servers=[MCPServer.model_validate(server.model_dump()) for server in environment.mcp_servers],
        skills_dir=environment.skills_dir,
    )


def with_image_user(response: TaskFolderResponse, user: str, source: DockerfileSource) -> TaskFolderResponse:
    return response.model_copy(
        update={
            "source": source,
            "image_user": user,
            "agent_user": response.agent_user or user,
            "steps": [step.model_copy(update={"agent_user": step.agent_user or user}) for step in response.steps],
        }
    )
