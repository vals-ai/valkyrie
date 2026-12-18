from __future__ import annotations

import json
import os
import sys
import time
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Protocol, cast

import boto3
from pydantic import BaseModel, ConfigDict, Field
from sqlmodel import Session

from executor_protocol import (
    SUPPORTED_PROTOCOL_VERSION,
    SUPPORTED_PROTOCOL_VERSIONS,
    validate_executor_image_uri,
)

if TYPE_CHECKING:
    from tracker.database.models import ExecutorRelease


class ReleaseInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    artifact_uri: str
    artifact_digest: str
    protocol_version: str = SUPPORTED_PROTOCOL_VERSION


class MaintenanceInput(BaseModel):
    target_sha: str = Field(pattern=r"^[0-9a-f]{40,64}$")


class ReleaseTaskConfig(BaseModel):
    db_secret_arn: str
    db_host: str
    db_port: int
    db_name: str
    image_repository: str
    cluster_arn: str
    tracker_service_name: str
    tracker_desired_count: int
    runner_task_family: str


class SecretsManagerClient(Protocol):
    def get_secret_value(self, *, SecretId: str) -> Mapping[str, object]: ...


class ServicesStableWaiter(Protocol):
    def wait(self, **kwargs: object) -> None: ...


class EcsClient(Protocol):
    def get_waiter(self, name: str) -> ServicesStableWaiter: ...

    def update_service(self, **kwargs: object) -> Mapping[str, object]: ...

    def list_tasks(self, **kwargs: object) -> Mapping[str, object]: ...

    def stop_task(self, **kwargs: object) -> Mapping[str, object]: ...

    def describe_services(self, **kwargs: object) -> Mapping[str, object]: ...

    def describe_tasks(self, **kwargs: object) -> Mapping[str, object]: ...

    def describe_task_definition(self, **kwargs: object) -> Mapping[str, object]: ...

    def register_task_definition(self, **kwargs: object) -> Mapping[str, object]: ...


class EcrClient(Protocol):
    def describe_images(self, **kwargs: object) -> Mapping[str, object]: ...


class DatabaseSecret(BaseModel):
    username: str
    password: str


_CALLER_CONTROLLED_ENV = (
    "ALL_PROXY",
    "AWS_ACCESS_KEY_ID",
    "AWS_CONFIG_FILE",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_DEFAULT_PROFILE",
    "AWS_PROFILE",
    "AWS_ROLE_ARN",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "DATABASE_URL",
    "DB_HOST",
    "DB_NAME",
    "DB_PASSWORD",
    "DB_PORT",
    "DB_USERNAME",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "MODEL_BUDGET_SERVICE_TOKEN",
    "MODEL_BUDGET_TRACKER_ID",
    "MODEL_BUDGET_URL",
    "all_proxy",
    "https_proxy",
    "http_proxy",
)


def create_secrets_manager_client() -> SecretsManagerClient:
    return cast(
        SecretsManagerClient,
        boto3.client("secretsmanager"),
    )


def create_ecs_client() -> EcsClient:
    return cast(EcsClient, boto3.client("ecs"))


def create_ecr_client() -> EcrClient:
    return cast(EcrClient, boto3.client("ecr"))


def _configure_database(task: ReleaseTaskConfig) -> None:
    for name in tuple(os.environ):
        if name in _CALLER_CONTROLLED_ENV or name.startswith("AWS_ENDPOINT_URL"):
            os.environ.pop(name, None)

    response = create_secrets_manager_client().get_secret_value(SecretId=task.db_secret_arn)
    secret = DatabaseSecret.model_validate_json(str(response["SecretString"]))
    os.environ.update(
        DB_USERNAME=secret.username,
        DB_PASSWORD=secret.password,
        DB_HOST=task.db_host,
        DB_PORT=str(task.db_port),
        DB_NAME=task.db_name,
    )


_TASK_DEFINITION_OUTPUT_FIELDS = (
    "taskDefinitionArn",
    "revision",
    "status",
    "requiresAttributes",
    "compatibilities",
    "registeredAt",
    "registeredBy",
    "deregisteredAt",
)


def _register_release_task_definition(client: EcsClient, task: ReleaseTaskConfig, release: ReleaseInput) -> str:
    described = client.describe_task_definition(taskDefinition=task.runner_task_family)
    template = dict(cast(Mapping[str, object], described["taskDefinition"]))
    for field in _TASK_DEFINITION_OUTPUT_FIELDS:
        template.pop(field, None)
    template["containerDefinitions"] = [
        {
            **container,
            "image": release.artifact_uri,
            "environment": [
                entry
                for entry in cast(Sequence[Mapping[str, str]], container.get("environment", []))
                if entry["name"] != "SENTRY_RELEASE"
            ]
            + [{"name": "SENTRY_RELEASE", "value": release.release_id}],
        }
        for container in cast(Sequence[Mapping[str, object]], template["containerDefinitions"])
    ]
    registered = client.register_task_definition(**template)
    return str(cast(Mapping[str, object], registered["taskDefinition"])["taskDefinitionArn"])


def _sealed_candidate(
    session: Session, release: ReleaseInput, ecs: EcsClient, task: ReleaseTaskConfig
) -> ExecutorRelease:
    from tracker.database.models import ExecutorRelease
    from tracker.repositories.executor_release import ExecutorReleaseRepository

    existing = ExecutorReleaseRepository(session).get(release.release_id)
    task_definition_arn = existing.task_definition_arn if existing is not None else None
    if task_definition_arn is None:
        task_definition_arn = _register_release_task_definition(ecs, task, release)
    return ExecutorRelease(
        id=release.release_id,
        artifact_uri=release.artifact_uri,
        artifact_digest=release.artifact_digest,
        protocol_version=release.protocol_version,
        task_definition_arn=task_definition_arn,
    )


def _activate_sealed_release(release: ReleaseInput, ecs: EcsClient, task: ReleaseTaskConfig) -> None:
    from tracker.database.session import engine
    from tracker.executor.release_control import ReleaseControlError, activate_release

    try:
        with Session(engine) as session:
            candidate = _sealed_candidate(session, release, ecs, task)
            activate_release(session, candidate)
            session.commit()
    except ReleaseControlError as error:
        raise SystemExit(f"Executor release activation failed: {error}") from error


MAINTENANCE_DRAIN_TIMEOUT_SECONDS = 600
MAINTENANCE_DRAIN_POLL_SECONDS = 5


def _runner_tasks(client: EcsClient, task: ReleaseTaskConfig, desired_status: str) -> list[str]:
    task_arns: list[str] = []
    next_token: str | None = None
    while True:
        arguments: dict[str, object] = {
            "cluster": task.cluster_arn,
            "family": task.runner_task_family,
            "desiredStatus": desired_status,
        }
        if next_token is not None:
            arguments["nextToken"] = next_token
        response = client.list_tasks(**arguments)
        task_arns.extend(str(value) for value in cast(Sequence[object], response["taskArns"]))
        raw_next_token = response.get("nextToken")
        if raw_next_token is None:
            return task_arns
        next_token = str(raw_next_token)


def _stop_runner_tasks(client: EcsClient, task: ReleaseTaskConfig, task_arns: Sequence[str], stopped: set[str]) -> None:
    for task_arn in task_arns:
        if task_arn not in stopped:
            client.stop_task(cluster=task.cluster_arn, task=task_arn, reason="Deployment maintenance")
            stopped.add(task_arn)


def _wait_for_maintenance_drain(client: EcsClient, task: ReleaseTaskConfig, stopped: set[str]) -> None:
    deadline = time.monotonic() + MAINTENANCE_DRAIN_TIMEOUT_SECONDS
    while True:
        running = _runner_tasks(client, task, "RUNNING")
        pending = _runner_tasks(client, task, "PENDING")
        _stop_runner_tasks(client, task, [*running, *pending], stopped)
        active_stopped_tasks = False
        stopped_arns = sorted(stopped | set(_runner_tasks(client, task, "STOPPED")))
        for start in range(0, len(stopped_arns), 100):
            batch = stopped_arns[start : start + 100]
            response = client.describe_tasks(cluster=task.cluster_arn, tasks=batch)
            tasks = cast(Sequence[Mapping[str, object]], response["tasks"])
            described = {str(item["taskArn"]) for item in tasks}
            active_stopped_tasks |= described != set(batch) or any(item["lastStatus"] != "STOPPED" for item in tasks)
        services = client.describe_services(cluster=task.cluster_arn, services=[task.tracker_service_name])
        tracker = cast(Sequence[Mapping[str, object]], services["services"])[0]
        if not running and not pending and not active_stopped_tasks and tracker["runningCount"] == 0:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Maintenance drain timed out waiting for runner tasks and Tracker to stop")
        time.sleep(min(MAINTENANCE_DRAIN_POLL_SECONDS, remaining))


def _begin_maintenance(task: ReleaseTaskConfig, maintenance: MaintenanceInput) -> dict[str, int]:
    from sqlmodel import Session

    from tracker.database.session import engine
    from tracker.executor.maintenance_control import MaintenanceOwnershipError, begin_maintenance

    try:
        with Session(engine) as session:
            summary = begin_maintenance(session, target_sha=maintenance.target_sha)
            session.commit()
    except MaintenanceOwnershipError as error:
        raise SystemExit(f"Maintenance begin failed: {error}") from error

    client = create_ecs_client()
    client.update_service(cluster=task.cluster_arn, service=task.tracker_service_name, desiredCount=0)
    stopped_tasks: set[str] = set()
    _stop_runner_tasks(client, task, _runner_tasks(client, task, "RUNNING"), stopped_tasks)
    _wait_for_maintenance_drain(client, task, stopped_tasks)
    return {
        "benchmarks": summary.benchmarks,
        "tasks": summary.tasks,
        "dispatches": summary.dispatches,
        "runner_tasks": len(stopped_tasks),
    }


def _finish_maintenance(task: ReleaseTaskConfig, maintenance: MaintenanceInput) -> None:
    from sqlmodel import Session

    from tracker.database.session import engine
    from tracker.executor.maintenance_control import MaintenanceOwnershipError, finish_maintenance

    client = create_ecs_client()
    client.update_service(
        cluster=task.cluster_arn,
        service=task.tracker_service_name,
        desiredCount=task.tracker_desired_count,
    )
    client.get_waiter("services_stable").wait(
        cluster=task.cluster_arn,
        services=[task.tracker_service_name],
    )

    try:
        with Session(engine) as session:
            finish_maintenance(session, target_sha=maintenance.target_sha)
            session.commit()
    except MaintenanceOwnershipError as error:
        raise SystemExit(f"Maintenance finish failed: {error}") from error


def _migration_operation(operation: str, arguments: list[str]) -> None:
    from alembic import command
    from alembic.config import Config
    from sqlmodel import Session

    from tracker.database.session import engine
    from tracker.repositories.executor_release import ExecutorReleaseRepository

    if operation == "migration-check-admission" and len(arguments) == 1:
        expected_revision = arguments[0]
        with Session(engine) as session:
            actual_revision = ExecutorReleaseRepository(session).schema_revision()
        if actual_revision != expected_revision:
            raise SystemExit("Candidate schema revision does not match deployed database")
        return
    if operation == "migration-safe-migrate" and len(arguments) == 3:
        target_sha, source_revision, destination_revision = arguments
        MaintenanceInput(target_sha=target_sha)
        with Session(engine) as session:
            repository = ExecutorReleaseRepository(session)
            current_revision = repository.schema_revision()
            owner = repository.maintenance_owner()
        if current_revision != source_revision or owner not in (None, target_sha):
            raise SystemExit("Safe migration source revision or admission ownership does not match")
        command.upgrade(Config("alembic.ini"), destination_revision)
        with Session(engine) as session:
            upgraded_revision = ExecutorReleaseRepository(session).schema_revision()
        if upgraded_revision != destination_revision:
            raise SystemExit("Safe migration destination revision was not verified")
        return
    if operation == "migration-adoption-migrate" and len(arguments) == 3:
        target_sha, source_revision, destination_revision = arguments
        with Session(engine) as session:
            repository = ExecutorReleaseRepository(session)
            owner = repository.maintenance_owner()
            current_revision = repository.schema_revision()
        if owner != target_sha or current_revision != source_revision:
            raise SystemExit("One-time adoption owner or old schema revision does not match")
        command.upgrade(Config("alembic.ini"), destination_revision)
        return
    raise SystemExit(f"Invalid migration operation: {operation}")


def main() -> None:
    arguments = sys.argv[1:]
    if len(arguments) <= 10 or arguments[8] != "--runner-task-family":
        raise SystemExit("Release task requires its sealed configuration and an operation")
    task = ReleaseTaskConfig(
        db_secret_arn=arguments[0],
        db_host=arguments[1],
        db_port=int(arguments[2]),
        db_name=arguments[3],
        image_repository=arguments[4],
        cluster_arn=arguments[5],
        tracker_service_name=arguments[6],
        tracker_desired_count=int(arguments[7]),
        runner_task_family=arguments[9],
    )
    operation, *operation_arguments = arguments[10:]

    if operation == "activate" and len(operation_arguments) == 3:
        release = ReleaseInput(
            release_id=operation_arguments[0],
            artifact_uri=operation_arguments[1],
            artifact_digest=validate_executor_image_uri(operation_arguments[1], task.image_repository),
            protocol_version=operation_arguments[2],
        )
        if release.protocol_version not in SUPPORTED_PROTOCOL_VERSIONS:
            raise ValueError(f"Unsupported executor protocol version: {release.protocol_version}")
        _configure_database(task)
        create_ecr_client().describe_images(
            repositoryName=task.image_repository.split("/", 1)[1],
            imageIds=[{"imageDigest": f"sha256:{release.artifact_digest}"}],
        )
        _activate_sealed_release(release, create_ecs_client(), task)
        return

    if operation.startswith("migration-"):
        _configure_database(task)
        _migration_operation(operation, operation_arguments)
        return
    if operation not in ("maintenance-begin", "maintenance-finish") or len(operation_arguments) != 1:
        raise SystemExit(f"Invalid sealed release task operation: {operation}")
    maintenance = MaintenanceInput(target_sha=operation_arguments[0])
    _configure_database(task)
    if operation == "maintenance-begin":
        print(json.dumps(_begin_maintenance(task, maintenance), sort_keys=True))
    else:
        _finish_maintenance(task, maintenance)
        print(json.dumps({"status": "open"}, sort_keys=True))


if __name__ == "__main__":
    main()
