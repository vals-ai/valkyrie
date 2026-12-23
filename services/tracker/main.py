import asyncio
import json
import math
import os
import tarfile
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import aclosing, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, NamedTuple, TypeVar, cast
from uuid import UUID, uuid4, uuid5

import httpx
import logfire
import sentry_sdk
from benchmark_service import BenchmarkServiceClient
from benchmark_service.client import BenchmarkServiceError, BenchmarkServiceUnauthenticatedError
from benchmark_service.schemas import DatasetVersion as BenchmarkDatasetVersion
from benchmark_service.schemas import ResolveDatasetResponse, VerifyTaskIdsResponse
from botocore.config import Config
from fastapi import APIRouter, Body, Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from opentelemetry.propagate import inject
from pydantic import ValidationError
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import IntegrityError
from sqlmodel import Session
from starlette.requests import ClientDisconnect

from executor_protocol import ExecutorTelemetryContext
from tracker._lambda import dry_run_lambda, invoke_lambda, is_allowed_lambda_function
from tracker.agent.contract import get_contract_from_zip_bytes
from tracker.agent.releases import resolve_agent_release
from tracker.agent.schemas import AgentConfig, validate_agent_name
from tracker.api.admin import router as admin_router
from tracker.api.admin_explore import router as admin_explore_router
from tracker.api.admin_incidents import router as admin_incidents_router
from tracker.api.org_explore import router as org_explore_router
from tracker.api.admin_members import router as admin_members_router
from tracker.api.login import router as login_router
from tracker.api.agents import router as agents_router
from tracker.api.benchmark_definitions import router as benchmark_definitions_router
from tracker.api.benchmark_services import router as benchmark_services_router
from tracker.api.benchmarks_status import router as benchmarks_status_router
from tracker.api.billing import router as billing_router
from tracker.api.cost_reports import router as cost_reports_router
from tracker.api.costs import router as costs_router
from tracker.api.dataset_uploads import router as dataset_uploads_router
from tracker.api.dataset_versions import router as dataset_versions_router
from tracker.api.datasets import router as datasets_router
from tracker.api.dependencies import (
    RunBenchmarkDependency,
    RunRuntimeDependency,
    TrackedBenchmarkId,
    bind_benchmark_id,
    get_agent_library_runtime,
    get_run_runtime,
)
from tracker.api.usage_export import router as usage_export_router
from tracker.api.filter_options import router as filter_options_router
from tracker.api.models import router as models_router
from tracker.api.logs import monitor_router
from tracker.api.logs import router as logs_router
from tracker.api.model_budget import router as model_budget_policy_router
from tracker.api.organizations import router as organizations_router
from tracker.api.project_service import router as project_service_router
from tracker.repositories.cost import CostRepository
from tracker.repositories.wallet import WalletRepository
from tracker.database.models import WalletStopCleanup
from tracker.api.projects import (
    PROJECT_NOT_FOUND,
    find_project,
    gateway_services_router,
    key_requests_router,
    limit_requests_router,
    project_key_directory_router,
    project_limits_router,
    preliminary_projects,
    raw_key_links_router,
    reject_archived_project,
    reject_missing_project,
)
from tracker.api.projects import (
    router as projects_router,
)
from tracker.api.providers import router as providers_router
from tracker.api.remote_grader import router as remote_grader_router
from tracker.api.run_artifacts import router as run_artifacts_router
from tracker.api.run_costs import router as run_costs_router
from tracker.api.run_groups import RUN_GROUP_NOT_FOUND, find_group, summarize_group
from tracker.api.run_groups import router as run_groups_router
from tracker.api.run_settings import require_service_secret_admin
from tracker.api.run_settings import router as run_settings_router
from tracker.api.run_settings import user_run_settings
from tracker.api.scheduler_overview import router as scheduler_overview_router
from tracker.api.secrets import router as secrets_router
from tracker.api.secrets import secret_store
from tracker.api.single_benchmark import router as single_benchmark_router
from tracker.api.single_task import router as single_task_router
from tracker.api.storage_errors import storage_errors
from tracker.api.usage_tokens import router as usage_tokens_router
from tracker.audit import audited
from tracker.auth.identity import (
    RequestIdentity,
    get_current_identity,
    get_current_org,
    get_current_runner,
    get_current_starter,
    restrict_acceptance_routes,
)
from tracker.auth.keys import forward_tracker_api_key
from tracker.aws.resolver import (
    resolve_run_aws_runtime,
    resolve_run_metadata_aws_runtime,
    resolve_start_aws_runtime,
)
from tracker.aws.runtime import AWSResources, AWSRuntime
from tracker.aws.s3 import (
    S3_BENCHMARKS_PREFIX,
    S3ObjectStore,
    copy_s3_object,
    create_console_url,
    create_presigned_url,
    s3_object_exists,
)
from tracker.aws.services import CloudRuntimeFactory, CloudRuntimeServices
from tracker.clients import model_budget as budget_client
from tracker.clients.benchmark_service import create_benchmark_service_client
from tracker.clients.dataset_tasks import InvalidTaskError, TaskSelectionError, dataset_service
from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.clients.model_gateway.machine import validate_enabled_project_gateway
from tracker.clients.projects import ProjectServiceUnavailableError, project_service
from tracker.config import (
    AUTH_REQUIRED,
    ENVIRONMENT,
    PLATFORM_ORIGINS,
    SANDBOX_QUEUE_ENABLED,
    VALS_SANDBOX_POOL_PROVIDER,
    BenchmarkServiceDestination,
    classify_benchmark_service_destination,
    create_benchmark_service_url,
    default_sandbox_provider,
    is_default_sandbox_provider_secret,
)
from tracker.database.models import (
    Benchmark,
    Dataset,
    DatasetVersion,
    ExecutorDispatch,
    ExecutorDispatchPayload,
    Org,
    Project,
    RunAccessKey,
    RunGroup,
    RunLaunch,
    RunProject,
    Task,
)
from tracker.database.models import FinalEvaluation as FinalEvaluationRow
from tracker.database.scoping import assert_org
from tracker.database.session import (
    check_database_connection,
    configure_server_threads,
    database_call,
    engine,
    get_session,
)
from tracker.docent_analysis import (
    analyze_event_stream,
)
from tracker.domain import BenchmarkStatus, DocentReadingStatus, ExecutorDispatchKind, RetryMode, TaskStatus
from tracker.exceptions import (
    AmbiguousDigestError,
    BundlerError,
    GatewayUnavailableError,
    InvalidRetryRequestError,
    InvalidSandboxConfigurationError,
    KeyConflictError,
    LambdaError,
    ModelGatewayConfigurationError,
    PersonalKeyForbiddenError,
    ProjectNotFoundError,
    ProjectServiceNotFoundError,
    RunLimitExceededError,
    S3Error,
    SecretAccessDeniedError,
    SecretConfigurationError,
    SecretDecryptionError,
    SecretNotFoundError,
    TrackerServiceError,
)
from tracker.executor.control_queue import queue_pool_id
from tracker.executor.dispatch_control import (
    EnqueueFailureResolution,
    admit_recovery_dispatch,
    admit_start_dispatch,
    preflight_dispatch_policies,
    resolve_enqueue_failure,
    validate_managed_execution_release,
)
from tracker.executor.dispatch_payload import PayloadKey, generate_payload_key, seal_payload
from tracker.executor.dispatch_recovery import AutomaticDispatchRecovery
from tracker.executor.launcher import launch_dispatch, stop_local_watchdogs
from tracker.executor.release_control import (
    MaintenanceModeError,
    ReleaseControlError,
    get_executor_admission,
    lock_executor_admission,
)
from tracker.executor.release_retirement import AutomaticReleaseRetirement
from tracker.local import config as local_config
from tracker.local.resources import LocalResources, reads_secrets_file
from tracker.local.runtime import LocalRuntimeFactory
from tracker.local.secrets import load_sandbox_provider_file
from tracker.logging import add_request_fields, configure_logging, get_logger, request_id_var
from tracker.middleware import (
    JsonGZipMiddleware,
    LocalTrustedHostMiddleware,
    RequestConcurrencyLimitMiddleware,
    RequestContextMiddleware,
    RequestInputValidationMiddleware,
    RequestSizeLimitMiddleware,
)
from tracker.observability import configure_observability, set_run_context
from tracker.secret_access import (
    OrgSecretStore,
    may_use_shared_secrets,
    reject_managed_secret,
    resolve_secret_name,
    validate_contract_secrets,
    validate_secret_env_names,
    validate_secret_names,
)
from tracker.run_access_keys import IssuedKeys, IssuedRunKey, run_service_key
from tracker.sandbox_cost import AutomaticSandboxCost
from tracker.services.health import (
    Readiness,
    background_jobs_running,
    dispatches_recovered,
    readiness,
    scheduler_running,
)
from tracker.services.run_holds import AutomaticRunHolds, OrgRunsHeldError, ensure_not_held
from tracker.outbound_security import (
    should_restrict_custom_destination,
    validate_custom_service_destination,
    validate_service_headers,
    validate_service_url_syntax,
)
from tracker.repositories.benchmark import BenchmarkRepository, BenchmarkRepositoryDependency, Order
from tracker.repositories.benchmark_definition import BenchmarkDefinitionRepository
from tracker.repositories.dataset import DatasetRepository
from tracker.repositories.dataset_version import DatasetVersionRepository
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.repositories.organization import OrganizationRepository
from tracker.repositories.project import DEFAULT_PROJECT_HANDLE, ProjectRepository, ProjectRepositoryDependency
from tracker.repositories.provider_secret import ProviderSecretRepository
from tracker.repositories.run_group import RunGroupRepository
from tracker.repositories.run_settings import RunSettingsRepository
from tracker.repositories.scheduler import SchedulerRepository
from tracker.runtime.artifacts import (
    AGENT_OUTPUT,
    AGENT_OUTPUT_ZIP,
    agent_bundle_key,
    benchmark_agent_bundle_key,
    copy_agent_to_benchmark,
)
from tracker.runtime.artifacts import (
    benchmark_prefix as benchmark_artifact_prefix,
)
from tracker.runtime.secrets import (
    SecretStore,
    fetch_sandbox_provider_config,
    is_vals_sandbox_credential,
    resolve_secrets,
    require_host_pool,
    validate_provider_secret_type,
)
from tracker.runtime.services import RuntimeServices
from tracker.runtime.storage import ObjectReader, ObjectStore, StoredObject, StoredObjectCopy
from tracker.scheduler.coordinator import SharedPoolScheduler
from tracker.scheduler.service_capacity import API_WAKE_SECONDS, ServiceCapacityScheduler, wake_benchmark_service
from tracker.secret_access import (
    PROJECT_SERVICE_GATEWAY_SECRET_PREFIX,
    selected_project_gateway_reference,
    tenant_secret_prefix,
)
from tracker.services.benchmarks import (
    BenchmarkConcurrencyUpdate,
    fetch_benchmark_row,
    start_benchmark_request_to_benchmark,
    update_benchmark_concurrency,
    update_benchmark_resume_arguments,
)
from tracker.services.cost_reports import issued_cost_report_tokens, with_cost_report_token
from tracker.services.datasets.oracle import ORACLE_AGENT, ORACLE_CONTRACT
from tracker.services.datasets.ref import DatasetRef, HostedDataset, LocalDataset
from tracker.services.datasets.scoring import scorer_for
from tracker.services.datasets.version_ref import parse_version_ref
from tracker.services.datasets.versions import UnresolvedDatasetError, dataset_tasks
from tracker.services.failures import is_rejected_request
from tracker.services.final_views import create_final_view, final_view_s3_key, stored_final_view_key, upload_final_view
from tracker.services.gateway.keys import prepare_project_gateway_key, selects_project_gateway_key
from tracker.services.gateway.personal_key_sweep import AutomaticPersonalKeySweep
from tracker.services.checkpoints.sweep import AutomaticCheckpointSweep
from tracker.services.gateway.tokens import requires_scoped_gateway, scoped_gateway_url, validate_gateway_models
from tracker.services.model_budgets import binding as budget_binding
from tracker.services.model_budgets import policy as budget_policy
from tracker.services.model_budgets.binding import (
    dispatch_scope,
    refresh_workload_binding,
    workload_binding,
)
from tracker.services.results import (
    InvalidCursorError,
    build_benchmark_table_rows,
    fetch_benchmark_response,
    fetch_filtered_benchmark_rows,
    fetch_final_score_inputs,
    stream_benchmark_results,
)
from tracker.services.run_groups import AutomaticPhaseDurations, variant_of
from tracker.services.runs.attempts import record_prior_attempts
from tracker.services.runs.limits import RUN_LIMIT_RETRY_AFTER_SECONDS, AutomaticRunLimitsRefresh, ensure_run_capacity
from tracker.services.runs.providers import validate_provider_destination
from tracker.services.runs.regrade import RegradeTasks, regrade_run, regrade_task_rows, regrade_tasks, validate_regrade
from tracker.services.runs.retry import (
    RetryState,
    ShedTeardownPending,
    handoff_queued_attempts,
    prepare_retry_state,
    regrade_rerun_error,
    reset_to_in_progress_status,
)
from tracker.services.runs.stop import (
    ForceStopTargets,
    PendingStop,
    apply_shed_benchmark,
    commit_stop_benchmark,
    confirm_shed_stops,
    has_managed_stop_target,
    pending_shed_attempts,
    stop_executor_tasks,
)
from tracker.services.sandboxes import (
    RECORDED_SANDBOX_LOOKUPS,
    ForceStopError,
    SandboxNotObserved,
    capture_stop_sandboxes,
    confirm_task_sandboxes_stopped,
    force_stop_sandboxes,
    sandbox_generator,
)
from tracker.services.tasks.execute import task_attempt_id
from tracker.types import (
    AgentContractRequest,
    AgentExecutionAttempt,
    AgentReleaseSelection,
    AnalyzeBenchmarkRequest,
    AWSRuntimeResponse,
    BenchmarkArguments,
    ErrorMessage,
    FetchBenchmarkMetadataResponse,
    FetchBenchmarkResponse,
    FetchBenchmarksRequest,
    FetchBenchmarksResponse,
    FetchBenchmarkTasksRequest,
    FinalEvaluation,
    FinalViewResponse,
    LaunchCell,
    LaunchedRun,
    LaunchOutcome,
    ManagedExecutionContext,
    ModelKeys,
    ModelBudgetBinding,
    NewRunGroupRequest,
    OrgContext,
    ProjectResponse,
    RegradeBenchmarkRequest,
    RegradeBenchmarkResponse,
    RescoreBenchmarkResponse,
    RetrieveResultsResponse,
    RetryOrResumeBenchmarkResponse,
    RunActionResult,
    RunArchiveResponse,
    RunConcurrency,
    RunExecutionRequest,
    RunGroupActionResponse,
    RunGroupLaunchRequest,
    RunGroupLaunchResponse,
    RunMonitoringRules,
    RunProjectRequest,
    S3UploadResultsResponse,
    ShedBenchmarkRequest,
    ShedBenchmarkResponse,
    StartBenchmarkRequest,
    StartBenchmarkResponse,
    StopBenchmarkResponse,
    UpdateBenchmarkConcurrencyRequest,
    UpdateBenchmarkConcurrencyResponse,
    validate_managed_execution_request,
)
from tracker.services.sandboxes import (
    cleanup_stopped_attempts,
)

configure_logging()
validate_enabled_project_gateway()
configure_observability("valkyrie-tracker", environment=ENVIRONMENT)

logger = get_logger(__name__)

_COMPLETION_CALLBACK_CONFIG = Config(read_timeout=60, retries={"total_max_attempts": 1})

_TaskResult = TypeVar("_TaskResult")
_executor_launch_tasks: set[asyncio.Task[None]] = set()


def _operation_id(route: APIRoute) -> str:
    return route.name


async def _stop_held_run(benchmark_row: Benchmark, org: Org, reason: str) -> None:
    with Session(engine, expire_on_commit=False) as session:
        _, task_arns, _ = await database_call(
            lambda: _commit_stop(
                benchmark_row.id,
                session,
                True,
                org,
                None,
                None,
                reason=f"Run stopped automatically because its organization is on hold. {reason}",
                queue_cleanup=True,
            )
        )
    await stop_executor_tasks(task_arns)


async def _cleanup_wallet_run(cleanup: WalletStopCleanup, benchmark_row: Benchmark, org: Org) -> None:
    await cleanup_stopped_attempts(
        benchmark_row,
        _force_stop_runtime(benchmark_row, org),
        org,
        set(cleanup.sandbox_ids),
        set(cleanup.attempt_ids),
    )


def _hold_arguments(arguments: BenchmarkArguments, secrets: dict[str, str]) -> dict[str, Any]:
    held = arguments.model_dump(mode="json")
    held["contract"]["secrets"] = held["contract"].get("secrets", {}) | secrets
    return held


def _require_unheld_org(session: Session, org: Org, arguments: dict[str, Any]) -> None:
    try:
        ensure_not_held(session, org, arguments)
    except OrgRunsHeldError as error:
        raise HTTPException(status_code=402, detail=str(error)) from error


_ORG_RUNS_HELD: dict[int | str, dict[str, Any]] = {
    402: {"model": ErrorMessage, "description": "The organization's runs are on hold, and the detail says why."}
}


@asynccontextmanager
async def tracker_lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    from tracker.services.access_keys import access_key_usage

    configure_server_threads()
    _ = project_service()
    retirement = AutomaticReleaseRetirement()
    dispatch_recovery = AutomaticDispatchRecovery()
    sandbox_cost = AutomaticSandboxCost()
    personal_key_sweep = AutomaticPersonalKeySweep()
    checkpoint_sweep = AutomaticCheckpointSweep()
    run_holds = AutomaticRunHolds(_stop_held_run, _cleanup_wallet_run)
    scheduler = SharedPoolScheduler()
    service_capacity = ServiceCapacityScheduler()
    run_limits_refresh = AutomaticRunLimitsRefresh()
    phase_durations = AutomaticPhaseDurations()
    run_limits_refresh.start()
    phase_durations.start()
    retirement.start()
    dispatch_recovery.start()
    sandbox_cost.start()
    personal_key_sweep.start()
    checkpoint_sweep.start()
    run_holds.start()
    scheduler.start()
    service_capacity.start()
    access_key_usage.start()
    try:
        yield
    finally:
        access_key_usage.stop()
        if local_config.resources is not None:
            await stop_local_watchdogs()
        await service_capacity.stop()
        await scheduler.stop()
        run_holds.stop()
        sandbox_cost.stop()
        personal_key_sweep.stop()
        checkpoint_sweep.stop()
        dispatch_recovery.stop()
        retirement.stop()
        run_limits_refresh.stop()
        phase_durations.stop()


app = FastAPI(
    generate_unique_id_function=_operation_id,
    redirect_slashes=False,
    lifespan=tracker_lifespan,
    dependencies=[Depends(restrict_acceptance_routes)],
)

logfire.instrument_fastapi(app, excluded_urls="/health(/ready)?$")

app.add_middleware(RequestInputValidationMiddleware)
app.add_middleware(RequestSizeLimitMiddleware)
app.add_middleware(RequestConcurrencyLimitMiddleware)
app.add_middleware(RequestContextMiddleware)
app.add_middleware(LocalTrustedHostMiddleware)
app.add_middleware(JsonGZipMiddleware, minimum_size=1000)
if PLATFORM_ORIGINS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=sorted(PLATFORM_ORIGINS),
        allow_credentials=True,
        allow_methods=["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"],
        allow_headers=["Authorization", "X-Api-Key", "X-Valkyrie-Tenant", "Content-Type"],
    )

app.include_router(admin_router)
app.include_router(admin_explore_router)
app.include_router(admin_incidents_router)
app.include_router(org_explore_router)
app.include_router(admin_members_router)
app.include_router(agents_router)
app.include_router(login_router)
app.include_router(model_budget_policy_router)
app.include_router(organizations_router)
app.include_router(benchmark_services_router)
app.include_router(benchmarks_status_router)
app.include_router(costs_router)
app.include_router(cost_reports_router)
app.include_router(run_costs_router)
app.include_router(billing_router)
app.include_router(usage_export_router)
app.include_router(project_service_router)
app.include_router(filter_options_router)
app.include_router(models_router)
app.include_router(logs_router)
app.include_router(monitor_router)
app.include_router(scheduler_overview_router)
app.include_router(single_benchmark_router)
app.include_router(single_task_router)
app.include_router(run_artifacts_router)
app.include_router(providers_router)
app.include_router(run_settings_router)
app.include_router(secrets_router)
app.include_router(remote_grader_router)
app.include_router(projects_router)
app.include_router(limit_requests_router)
app.include_router(project_key_directory_router)
app.include_router(project_limits_router)
app.include_router(raw_key_links_router)
app.include_router(key_requests_router)
app.include_router(gateway_services_router)
app.include_router(run_groups_router)
app.include_router(usage_tokens_router)
v1 = APIRouter(prefix="/v1")
v1.include_router(benchmark_definitions_router)
v1.include_router(datasets_router)
v1.include_router(dataset_versions_router)
v1.include_router(dataset_uploads_router)
app.include_router(v1)


def _executor_telemetry_context() -> ExecutorTelemetryContext:
    trace_headers: dict[str, str] = {}
    inject(trace_headers)
    return {
        "request_id": request_id_var.get(),
        "trace_headers": trace_headers,
    }


def _process_benchmark_kwargs(
    benchmark_row: Benchmark,
    request: RunExecutionRequest,
    verified_task_ids: list[str],
) -> dict[str, Any]:
    return {
        "execution_context_json": ManagedExecutionContext(
            version=3,
            benchmark_id=benchmark_row.id,
            verified_task_ids=verified_task_ids,
            start_benchmark_request=request,
        ).model_dump(mode="json")
    }


def _persist_dispatch_payload(
    session: Session,
    dispatch: ExecutorDispatch,
    payload: dict[str, Any],
    execution_contract: AgentContractRequest,
    telemetry_context: ExecutorTelemetryContext,
    payload_key: PayloadKey,
) -> None:
    benchmark = BenchmarkRepository(session).get_by_id(dispatch.benchmark_id)
    if benchmark is None:
        raise RuntimeError("Dispatch requires a durable benchmark selection")
    dispatch.model_budget_scope = dispatch_scope(
        execution_contract,
        benchmark.model_budget_binding,
    )
    if dispatch.assigned_task_ids and budget_binding.has_managed_binding(dispatch.model_budget_scope):
        BenchmarkRepository(session).assign_model_budget_dispatch(benchmark.id, dispatch.assigned_task_ids, dispatch.id)
    contract = benchmark.arguments.contract
    if contract.agent_release is not None:
        attempt = AgentExecutionAttempt(
            dispatch_id=str(dispatch.id),
            agent_release=contract.agent_release.model_dump(mode="json"),
            model=contract.model or contract.kwargs.get("model"),
            effective_configuration={key: value for key, value in contract.kwargs.items() if key != "model"},
            task_ids=list(dispatch.assigned_task_ids or []),
        )
        benchmark.arguments = benchmark.arguments.model_copy(
            update={"agent_attempts": [*benchmark.arguments.agent_attempts, attempt]}
        )
        BenchmarkRepository(session).save(benchmark)
    sealed = seal_payload(dispatch.id, {**payload, "telemetry_context_json": telemetry_context}, payload_key)
    BenchmarkRepository(session).save(
        ExecutorDispatchPayload(
            dispatch_id=dispatch.id,
            ciphertext=sealed.ciphertext,
            encrypted_data_key=sealed.encrypted_data_key,
            nonce=sealed.nonce,
        )
    )


def _resolve_enqueue_failure(
    bind: Engine | Connection,
    benchmark_id: UUID,
    dispatch_id: UUID,
    task_ids: list[str],
    error_message: str = "Executor dispatch enqueue failed",
) -> EnqueueFailureResolution:
    with Session(bind) as session:
        return resolve_enqueue_failure(
            session,
            benchmark_id=benchmark_id,
            dispatch_id=dispatch_id,
            task_ids=task_ids,
            states=preflight_dispatch_policies(session, {benchmark_id}),
            error_message=error_message,
        )


class _TaskFailedAfterCancellation(Exception):
    def __init__(self, task_error: Exception, cancellation: asyncio.CancelledError) -> None:
        super().__init__(str(task_error))
        self.task_error = task_error
        self.cancellation = cancellation


async def _await_before_cancellation(
    task: asyncio.Task[_TaskResult],
    cancellation: asyncio.CancelledError | None = None,
) -> tuple[_TaskResult, asyncio.CancelledError | None]:
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            if cancellation is None:
                cancellation = error
        except Exception:
            pass
    try:
        result = task.result()
    except Exception as error:
        if cancellation is not None:
            raise _TaskFailedAfterCancellation(error, cancellation) from error
        raise
    return result, cancellation


async def _launch_executor_dispatch(
    dispatch: ExecutorDispatch,
    *,
    session: Session,
    verified_task_ids: list[str],
) -> None:
    try:
        await launch_dispatch(dispatch)
    except Exception as exc:
        logger.exception(
            "Executor dispatch launch acknowledgement failed",
            extra={"executor_dispatch_id": str(dispatch.id)},
        )
        resolution = await asyncio.to_thread(
            _resolve_enqueue_failure,
            session.get_bind(),
            dispatch.benchmark_id,
            dispatch.id,
            verified_task_ids,
            f"Executor launch failed: {str(exc) or type(exc).__name__}",
        )
        if resolution == EnqueueFailureResolution.DELIVERED:
            return
        if resolution == EnqueueFailureResolution.SUPERSEDED:
            raise HTTPException(status_code=409, detail="Executor dispatch was superseded by a newer Retry") from exc
        raise HTTPException(
            status_code=503,
            detail={
                "message": "Executor dispatch enqueue acknowledgement failed; use Retry to continue",
                "benchmark_id": str(dispatch.benchmark_id),
                "executor_dispatch_id": str(dispatch.id),
            },
        ) from exc


def _executor_launch_finished(task: asyncio.Task[None]) -> None:
    _executor_launch_tasks.discard(task)
    if task.cancelled():
        logger.warning("Background executor launch cancelled before completion")
        return
    if error := task.exception():
        logger.error("Background executor launch failed", exc_info=error)


async def _background_executor_launch(
    dispatch: ExecutorDispatch, bind: Engine | Connection, verified_task_ids: list[str]
) -> None:
    with Session(bind) as session:
        await _launch_executor_dispatch(dispatch, session=session, verified_task_ids=verified_task_ids)


async def _enqueue_executor_dispatch(
    dispatch: ExecutorDispatch,
    *,
    session: Session,
    verified_task_ids: list[str],
    cancellation: asyncio.CancelledError | None,
) -> asyncio.CancelledError | None:
    if os.environ.get("EXECUTOR_LAUNCHER") == "ecs":
        task = asyncio.create_task(
            _background_executor_launch(
                ExecutorDispatch.model_validate(dispatch.model_dump()), session.get_bind(), list(verified_task_ids)
            )
        )
        _executor_launch_tasks.add(task)
        task.add_done_callback(_executor_launch_finished)
        return cancellation
    task = asyncio.create_task(
        _launch_executor_dispatch(dispatch, session=session, verified_task_ids=verified_task_ids)
    )
    try:
        _, cancellation = await _await_before_cancellation(task, cancellation)
    except _TaskFailedAfterCancellation as failure:
        raise failure.cancellation from failure.task_error
    return cancellation


async def _delete_uncommitted_agent_copy(
    *,
    created_copy: StoredObjectCopy | None,
    benchmark_id: UUID,
    request: StartBenchmarkRequest,
    object_store: ObjectStore,
) -> None:
    if created_copy is None:
        return
    try:
        await object_store.delete(
            benchmark_agent_bundle_key(str(benchmark_id), request.contract.name),
            deletion_token=created_copy.deletion_token,
        )
    except Exception:
        logger.exception(
            "Failed to delete uncommitted benchmark agent copy",
            extra={"benchmark_id": str(benchmark_id)},
        )


def _start_admission_is_absent(
    bind: Engine | Connection,
    *,
    benchmark_id: UUID,
    dispatch_id: UUID,
) -> bool:
    try:
        with Session(bind) as verification_session:
            benchmark = BenchmarkRepository(verification_session).get_by_id(benchmark_id)
            dispatch = ExecutorDispatchRepository(verification_session).get(dispatch_id)
    except Exception:
        logger.exception(
            "Could not verify failed benchmark admission; retaining its agent copy",
            extra={"benchmark_id": str(benchmark_id), "executor_dispatch_id": str(dispatch_id)},
        )
        return False
    return benchmark is None and dispatch is None


async def _rollback_failed_start_admission(
    session: Session,
    *,
    benchmark_id: UUID,
    dispatch_id: UUID,
    created_copy: StoredObjectCopy | None,
    request: StartBenchmarkRequest,
    object_store: ObjectStore,
) -> None:
    try:
        session.rollback()
    except Exception:
        logger.exception(
            "Failed to roll back benchmark admission",
            extra={"benchmark_id": str(benchmark_id), "executor_dispatch_id": str(dispatch_id)},
        )
        return
    if not await asyncio.to_thread(
        _start_admission_is_absent,
        session.get_bind(),
        benchmark_id=benchmark_id,
        dispatch_id=dispatch_id,
    ):
        return
    await _delete_uncommitted_agent_copy(
        created_copy=created_copy,
        benchmark_id=benchmark_id,
        request=request,
        object_store=object_store,
    )


@app.exception_handler(SecretNotFoundError)
async def secret_not_found_handler(_request: Request, exc: SecretNotFoundError):
    return JSONResponse(status_code=404, content={"detail": str(exc.args[0])})


@app.exception_handler(SecretConfigurationError)
async def secret_configuration_handler(_request: Request, exc: SecretConfigurationError):
    return JSONResponse(status_code=exc.status_code, content={"detail": str(exc.args[0])})


@app.exception_handler(InvalidSandboxConfigurationError)
async def invalid_sandbox_configuration_handler(_request: Request, exc: InvalidSandboxConfigurationError):
    return JSONResponse(status_code=400, content={"detail": str(exc.args[0]) if exc.args else str(exc)})


@app.exception_handler(BundlerError)
async def bundler_error_handler(_request: Request, exc: BundlerError):
    return JSONResponse(status_code=400, content={"detail": str(exc)})


@app.exception_handler(InvalidRetryRequestError)
async def invalid_retry_request_handler(_request: Request, exc: InvalidRetryRequestError):
    return JSONResponse(status_code=400, content={"detail": str(exc)})


@app.exception_handler(ClientDisconnect)
async def client_disconnect_handler(_request: Request, _exc: ClientDisconnect):
    return Response(status_code=499)


@app.exception_handler(ProjectNotFoundError)
async def project_not_found_handler(_request: Request, exc: ProjectNotFoundError):
    raise HTTPException(status_code=404, detail="Project not found") from exc


@app.exception_handler(ProjectServiceNotFoundError)
async def project_service_not_found_handler(_request: Request, exc: ProjectServiceNotFoundError):
    raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.exception_handler(KeyConflictError)
async def key_conflict_handler(_request: Request, exc: KeyConflictError):
    raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.exception_handler(PersonalKeyForbiddenError)
async def personal_key_forbidden_handler(_request: Request, exc: PersonalKeyForbiddenError):
    raise HTTPException(status_code=403, detail=str(exc)) from exc


@app.exception_handler(TrackerServiceError)
async def tracker_service_error_handler(request: Request, exc: TrackerServiceError):
    add_request_fields(error_class=type(exc).__name__)
    logger.error("Tracker service operation failed on %s %s: %s", request.method, request.url.path, exc, exc_info=exc)
    sentry_sdk.capture_exception(exc)
    if isinstance(exc, (SecretAccessDeniedError, SecretDecryptionError)):
        return JSONResponse(status_code=500, content={"detail": str(exc.args[0])})
    return JSONResponse(status_code=500, content={"detail": "Tracker service operation failed"})


@app.exception_handler(BenchmarkServiceUnauthenticatedError)
async def benchmark_service_unauth_error_handler(_request: Request, exc: BenchmarkServiceUnauthenticatedError):
    logger.warning("Benchmark service authentication failed: %s", exc)
    raise HTTPException(status_code=502, detail="Benchmark service authentication failed") from exc


@app.exception_handler(ProjectServiceUnavailableError)
async def project_service_unavailable_handler(request: Request, exc: ProjectServiceUnavailableError):
    add_request_fields(error_class=type(exc).__name__)
    logger.warning("Project service unavailable on %s %s: %s", request.method, request.url.path, exc)
    sentry_sdk.capture_exception(exc)
    return JSONResponse(status_code=503, content={"detail": "Project service unavailable, try again."})


@app.exception_handler(BenchmarkServiceError)
async def benchmark_service_error_handler(request: Request, exc: BenchmarkServiceError):
    add_request_fields(error_class=type(exc).__name__)
    logger.error("Benchmark service request failed on %s %s: %s", request.method, request.url.path, exc, exc_info=exc)
    sentry_sdk.capture_exception(exc)
    return JSONResponse(status_code=502, content={"detail": "Benchmark service request failed"})


async def _monitoring_rules(
    benchmark_service: BenchmarkServiceClient, task_ids: list[str], dataset: str | None
) -> RunMonitoringRules | None:
    try:
        rules = await benchmark_service.monitoring_requirements(task_ids, dataset=dataset)
    except BenchmarkServiceError as exc:
        if exc.status_code == 404:
            return None
        raise HTTPException(status_code=502, detail="Failed to read the benchmark's monitoring rules") from exc
    return RunMonitoringRules(**rules.model_dump())


def _verify_task_ids_failure(benchmark_name: str, exc: Exception) -> HTTPException:
    if isinstance(exc, BenchmarkServiceError) and is_rejected_request(exc.status_code):
        logger.warning("Benchmark service rejected the task ids for %s: %s", benchmark_name, exc)
        return HTTPException(
            status_code=400,
            detail=exc.detail if isinstance(exc.detail, str) else "Benchmark service rejected the task IDs",
        )
    logger.error("Failed to verify task ids for %s", benchmark_name, exc_info=exc)
    return HTTPException(status_code=502, detail="Failed to verify task ids")


_MAX_VALIDATION_ERROR_DEPTH = 32


def _sanitize_validation_value(value: Any, *, _depth: int = 0) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, str):
        return value.encode("utf-8", errors="replace").decode("utf-8")
    if isinstance(value, (dict, list, tuple)):
        if _depth >= _MAX_VALIDATION_ERROR_DEPTH:
            return "<max depth exceeded>"
        next_depth = _depth + 1
        if isinstance(value, dict):
            return {
                _sanitize_validation_value(k, _depth=next_depth): _sanitize_validation_value(v, _depth=next_depth)
                for k, v in value.items()
            }
        if isinstance(value, list):
            return [_sanitize_validation_value(item, _depth=next_depth) for item in value]
        return tuple(_sanitize_validation_value(item, _depth=next_depth) for item in value)
    return value


@app.exception_handler(RequestValidationError)
async def request_validation_error_handler(request: Request, exc: RequestValidationError):
    errors = exc.errors()
    path = request.url.path
    is_budget_request = path.startswith(f"{model_budget_policy_router.prefix}/")
    if is_budget_request and any(
        isinstance(value := error.get("input"), float) and not math.isfinite(value) for error in errors
    ):
        return JSONResponse(status_code=422, content={"detail": "Policy settings must contain valid JSON values"})
    if is_budget_request or path.startswith(f"{secrets_router.prefix}/"):
        errors = [{k: v for k, v in error.items() if k != "input"} for error in errors]
    if not is_budget_request:
        errors = _sanitize_validation_value(errors)
    return await request_validation_exception_handler(request, RequestValidationError(errors))


@app.get(
    "/health",
    description="Report whether the Tracker and its database are up. Returns 503 when the database is unreachable.",
)
def health_check() -> dict[str, str]:
    if not check_database_connection():
        raise HTTPException(status_code=503, detail="Database is not accessible")
    return {"status": "ok"}


@app.get(
    "/health/ready",
    description="Return whether the database, scheduler, dispatch recovery and background jobs of this Tracker are working.",
    responses={503: {"model": Readiness, "description": "At least one check is failing."}},
)
async def readiness_check(response: Response) -> Readiness:
    database = await run_in_threadpool(check_database_connection)
    result = readiness(
        {
            "database": database,
            "scheduler": scheduler_running(),
            "dispatch_recovery": database and await run_in_threadpool(dispatches_recovered),
            "background_jobs": background_jobs_running(),
        }
    )
    if result.status != "ok":
        response.status_code = 503
    return result


def _org_context(org: Org) -> OrgContext:
    return OrgContext(id=org.id, name=org.name, storage_key=org.storage_key)


@app.get(
    "/aws-runtime",
    response_model=AWSRuntimeResponse,
    description="Return managed AWS resource locations without credential material.",
)
def fetch_aws_runtime_metadata(org: Org = Depends(get_current_org)) -> AWSRuntimeResponse:
    resources = resolve_start_aws_runtime(_org_context(org)).resources
    return AWSRuntimeResponse(
        mode="managed",
        region=resources.region,
        s3_bucket=resources.s3_bucket,
    )


async def _resolve_contract_from_s3(request: StartBenchmarkRequest, object_store: ObjectStore) -> AgentContractRequest:
    try:
        zip_bytes = await object_store.get_bytes(agent_bundle_key(request.contract.name))
    except FileNotFoundError as error:
        raise HTTPException(status_code=404, detail=f"Agent '{request.contract.name}' not found") from error
    agent_config = AgentConfig(model=request.contract.model, kwargs=dict(request.contract.kwargs))
    try:
        resolved = get_contract_from_zip_bytes(request.contract.name, zip_bytes, agent_config)
    except BundlerError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    if request.contract.secrets:
        resolved.secrets = {**resolved.secrets, **request.contract.secrets}
    resolved.inference_settings_attested = True
    return resolved


def _authorize_lambda_function(function_name: str | None, org: Org) -> None:
    if not function_name or not AUTH_REQUIRED:
        return
    if not may_use_shared_secrets(org.name) or not is_allowed_lambda_function(function_name):
        raise HTTPException(status_code=403, detail=f"Lambda function '{function_name}' is not allowed")


def _authorize_custom_benchmark_destination(url: str, org: Org) -> None:
    try:
        validate_custom_service_destination(
            url,
            org_name=org.name,
            auth_required=AUTH_REQUIRED,
        )
    except ValueError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc


async def _authorize_custom_benchmark_destination_async(url: str, org: Org) -> None:
    await asyncio.to_thread(_authorize_custom_benchmark_destination, url, org)


def _replace_headers(headers: Mapping[str, str], replacements: Mapping[str, str]) -> dict[str, str]:
    names = {name.lower() for name in replacements}
    return {name: value for name, value in headers.items() if name.lower() not in names} | dict(replacements)


def _resolve_secret_name(name: str, org: Org) -> str:
    return resolve_secret_name(name, org_id=org.id, org_name=org.name, auth_required=AUTH_REQUIRED)


def _org_secrets(store: SecretStore, names: Iterable[str], org: Org) -> SecretStore:
    if not AUTH_REQUIRED:
        return store
    return OrgSecretStore(store, names, org_id=org.id, org_name=org.name, auth_required=True)


def _allowed_gateway_secrets(reference: str | None) -> dict[str, str]:
    if not reference:
        return {}
    return {MODEL_GATEWAY_URL: reference, MODEL_GATEWAY_API_KEY: reference}


def _authorize_secret_names(
    request: StartBenchmarkRequest,
    org: Org,
    *,
    provider_secret_names: Iterable[str] = (),
    allowed_gateway_secrets: Mapping[str, str] | None = None,
) -> StartBenchmarkRequest:
    try:
        validate_secret_env_names(request.contract.secrets)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    secrets = {env_name: _resolve_secret_name(name, org) for env_name, name in request.contract.secrets.items()}
    uses_default_provider_secret = is_default_sandbox_provider_secret(request.sandbox_provider_secret_name)
    service_auth_secret_name = request.service_auth_secret_name and _resolve_secret_name(
        request.service_auth_secret_name, org
    )
    for resolved_name in (
        *secrets.values(),
        *([service_auth_secret_name] if service_auth_secret_name else []),
    ):
        if is_default_sandbox_provider_secret(resolved_name) or is_vals_sandbox_credential(resolved_name):
            raise HTTPException(status_code=404, detail=f"Secret '{resolved_name}' does not exist")
    request = request.model_copy(
        update={
            "contract": request.contract.model_copy(update={"secrets": secrets}),
            "sandbox_provider_secret_name": (
                request.sandbox_provider_secret_name
                if uses_default_provider_secret
                else request.sandbox_provider_secret_name
                and _resolve_secret_name(request.sandbox_provider_secret_name, org)
            ),
            "service_auth_secret_name": service_auth_secret_name,
        }
    )
    resolved_provider_secrets = [
        *provider_secret_names,
        *(
            [request.sandbox_provider_secret_name]
            if request.sandbox_provider_secret_name and not uses_default_provider_secret
            else []
        ),
    ]
    resolved_allowed_gateway = {
        env_name: _resolve_secret_name(name, org) for env_name, name in (allowed_gateway_secrets or {}).items()
    }
    try:
        validate_contract_secrets(
            secrets,
            org_id=org.id,
            provider_secret_names=resolved_provider_secrets,
            allowed_gateway_secrets=resolved_allowed_gateway,
        )
    except ValueError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    names = [*secrets.values()]
    if request.sandbox_provider_secret_name and not uses_default_provider_secret:
        names.append(request.sandbox_provider_secret_name)
    try:
        if service_auth_secret_name:
            reject_managed_secret(service_auth_secret_name)
            names.append(service_auth_secret_name)
        validate_secret_names(names, org_id=org.id, org_name=org.name, auth_required=AUTH_REQUIRED)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return request


def _uses_project_gateway_key(project: Project | None, org: Org, model_keys: ModelKeys = "vals") -> bool:
    if project is None or model_keys == "own" or not selects_project_gateway_key(org):
        return False
    return (
        project.handle != DEFAULT_PROJECT_HANDLE
        or project.gateway_request_id is not None
        or project.gateway_key_id is not None
    )


async def _with_project_gateway_secrets(
    request: StartBenchmarkRequest, project: Project, org: Org, bind: Engine | Connection
) -> StartBenchmarkRequest:
    references = await asyncio.to_thread(prepare_project_gateway_key, bind, project, org, secret_store(org))
    return request.model_copy(
        update={"contract": request.contract.model_copy(update={"secrets": request.contract.secrets | references})}
    )


def _project_gateway_minter_id(references: dict[str, str], environment: dict[str, str], org_id: UUID) -> UUID | None:
    prefix = tenant_secret_prefix(org_id) + PROJECT_SERVICE_GATEWAY_SECRET_PREFIX
    reference = references[MODEL_GATEWAY_API_KEY]
    if (
        references[MODEL_GATEWAY_URL] == reference
        and reference.startswith(prefix)
        and environment[MODEL_GATEWAY_API_KEY].startswith("mgwk_")
    ):
        return UUID(reference.removeprefix(prefix))
    return None


async def _wake_hosted_service(
    benchmark_name: str,
    custom_benchmark_service: str | None,
    client: BenchmarkServiceClient,
) -> None:
    if (
        classify_benchmark_service_destination(benchmark_name, custom_benchmark_service).value
        != BenchmarkServiceDestination.HOSTED.value
    ):
        return
    try:
        await wake_benchmark_service(benchmark_name, client, timeout_seconds=API_WAKE_SECONDS)
    except TrackerServiceError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Benchmark service '{benchmark_name}' is starting, retry in a minute",
            headers={"Retry-After": "60"},
        ) from exc


def _reject_docker_with_hosted_service(sandbox_provider: str, destination: BenchmarkServiceDestination) -> None:
    if sandbox_provider == "docker" and destination == BenchmarkServiceDestination.HOSTED:
        raise HTTPException(status_code=400, detail="The Docker sandbox provider requires a local benchmark service")


def _authorize_saved_service(benchmark: Benchmark, url: str, org: Org) -> None:
    validate_provider_destination(
        benchmark.arguments, classify_benchmark_service_destination(benchmark.name, url), org.name
    )
    _authorize_custom_benchmark_destination(url, org)


class _StartAdmissionRollbackError(Exception):
    pass


def _validate_start_release(bind: Engine | Connection) -> None:
    with Session(bind) as session:
        validate_managed_execution_release(session)


def _ensure_run_capacity(session: Session, org_id: UUID, run_id: UUID) -> None:
    try:
        ensure_run_capacity(session, org_id, run_id)
    except RunLimitExceededError as exc:
        raise HTTPException(
            status_code=429,
            detail=str(exc),
            headers={
                "Retry-After": str(RUN_LIMIT_RETRY_AFTER_SECONDS),
                "X-RateLimit-Limit": str(exc.limit),
                "X-RateLimit-Remaining": "0",
            },
        ) from exc


class RepeatedAdmissionError(HTTPException):
    def __init__(self, benchmark_id: UUID | None) -> None:
        detail = {"message": "Admission already exists"}
        if benchmark_id is not None:
            detail["benchmark_id"] = str(benchmark_id)
        super().__init__(status_code=409, detail=detail)


def _check_start_admission(
    repository: BenchmarkRepository,
    benchmark_id: UUID,
    org_id: UUID,
    started_by_id: str | None,
    started_by_email: str | None,
) -> None:
    existing = repository.get_by_id(benchmark_id)
    if existing is None:
        return
    attempts = existing.arguments.agent_attempts
    same_owner = existing.started_by_id == started_by_id and (
        started_by_id is not None or existing.started_by_email == started_by_email
    )
    if existing.org_id == org_id and same_owner and attempts and attempts[0].agent_release is not None:
        raise RepeatedAdmissionError(existing.id)
    raise RepeatedAdmissionError(None)


class RunMembership(NamedTuple):
    run_id: UUID
    group_id: UUID


def _commit_start(
    *,
    bind: Engine | Connection,
    benchmark_json: str,
    request: RunExecutionRequest,
    dispatch_id: UUID,
    task_ids: list[str],
    queue_pool_id: str | None,
    telemetry_context: ExecutorTelemetryContext,
    issued_keys: Sequence[IssuedRunKey],
    project_id: UUID | None,
    selected_project_gateway_root: bool,
    model_key: str | None = None,
    gateway_minter_id: UUID | None = None,
    membership: RunMembership | None = None,
) -> tuple[str, "AdmissionResult", bool]:
    payload_key = generate_payload_key(dispatch_id)
    with Session(bind, expire_on_commit=False) as session:
        benchmark = Benchmark.model_validate(json.loads(benchmark_json))
        benchmark.arguments = benchmark.arguments.model_copy(
            update={
                "priority": request.priority,
                "queue_pool_id": queue_pool_id,
                "use_default_concurrency": request.concurrency_was_omitted,
                "dataset_ref": request.dataset_ref,
                "selected_project_gateway_secret_ref": (
                    request.contract.secrets[MODEL_GATEWAY_API_KEY] if selected_project_gateway_root else None
                ),
                "uses_default_sandbox_provider": is_default_sandbox_provider_secret(
                    request.sandbox_provider_secret_name
                ),
            }
        )
        benchmark.model_budget_binding = workload_binding(
            benchmark,
            model_key,
            gateway_minter_id,
            managed=model_key is not None and gateway_minter_id is not None,
        )
        budget_state = budget_policy.scope_budget_state(
            dispatch_scope(request.contract, benchmark.model_budget_binding),
            lambda key: budget_policy.model_budget_state(key, session),
        )
        if budget_state is not budget_policy.BudgetState.OFF:
            try:
                if not budget_client.has_opening_history(benchmark.name):
                    raise HTTPException(
                        status_code=400,
                        detail=f"Benchmark '{benchmark.name}' has no usable Budget history from any model.",
                    )
            except (httpx.HTTPError, httpx.InvalidURL) as exc:
                raise HTTPException(
                    status_code=503,
                    detail="Model Budget is unavailable; benchmark history could not be verified",
                ) from exc
        budget_uncapped = budget_policy.budget_controls_concurrency(benchmark, budget_state)
        try:
            repository = BenchmarkRepository(session)
            projects = ProjectRepository(session)
            linked = None
            if project_id is not None:
                linked = projects.get_for_link(benchmark.org_id, project_id)
            if request.admission_id is not None or membership is not None:
                repository.lock_admission(benchmark.id)
                _check_start_admission(
                    repository, benchmark.id, benchmark.org_id, benchmark.started_by_id, benchmark.started_by_email
                )
            if membership is not None:
                groups = RunGroupRepository(session)
                group = groups.get(benchmark.org_id, membership.group_id, for_update=True)
                assert group is not None
                if group.archived_at is not None:
                    raise HTTPException(status_code=409, detail=f"Run group {group.id} is archived")
                benchmark.group_id = group.id
                benchmark.variant_id = groups.variant(variant_of(group.id, benchmark)).id
            if project_id is not None:
                reject_archived_project(linked or projects.get_for_link(benchmark.org_id, project_id))
            repository.add_tasks(benchmark.org_id, benchmark.id, task_ids)
            payload = _process_benchmark_kwargs(benchmark, request, task_ids)
            repository.save(*(RunAccessKey(key_id=key.key_id, benchmark_id=benchmark.id) for key in issued_keys))
            repository.save(*issued_cost_report_tokens(benchmark.id, request.service_headers))
            if project_id is not None:
                repository.save(
                    RunProject(
                        benchmark_id=benchmark.id,
                        project_id=project_id,
                        created_by_email=benchmark.started_by_email,
                    )
                )
            dispatch = admit_start_dispatch(session, benchmark=benchmark, dispatch_id=dispatch_id, task_ids=task_ids)
            _ensure_run_capacity(session, benchmark.org_id, benchmark.id)
            _persist_dispatch_payload(session, dispatch, payload, request.contract, telemetry_context, payload_key)
            session.commit()
            return benchmark.model_dump_json(), _admission_result(dispatch, task_ids), budget_uncapped
        except Exception as exc:
            try:
                session.rollback()
            except Exception:
                logger.exception("Failed to roll back benchmark admission")
                raise _StartAdmissionRollbackError() from exc
            raise


async def _resolve_dataset_version(
    benchmark_service: BenchmarkServiceClient,
    benchmark_name: str,
    dataset: str,
    dataset_version: str | None,
) -> ResolveDatasetResponse | None:
    try:
        try:
            version_metadata = await benchmark_service.version(dataset=dataset)
        except BenchmarkServiceError as exc:
            if exc.status_code not in {404, 405, 501}:
                raise
            if dataset_version is not None:
                raise HTTPException(
                    status_code=400, detail="This benchmark service cannot select a dataset version"
                ) from exc
            logger.info("Benchmark service does not expose version metadata; starting run without a pinned version")
            return None
        if version_metadata.dataset_version_selection:
            return await benchmark_service.resolve_dataset(dataset, version=dataset_version)
        if dataset_version is not None:
            raise HTTPException(status_code=400, detail="This benchmark service cannot select a dataset version")
        return None
    except BenchmarkServiceUnauthenticatedError:
        raise
    except (BenchmarkServiceError, httpx.HTTPError, ValueError) as exc:
        if isinstance(exc, BenchmarkServiceError) and exc.status_code == 403:
            raise
        logger.exception("Failed to select dataset version for %s", benchmark_name)
        raise HTTPException(status_code=502, detail="Failed to select dataset version") from exc


async def _verify_through_benchmark_service(
    request: StartBenchmarkRequest, execution_request: RunExecutionRequest
) -> VerifyTaskIdsResponse:
    benchmark_service = request.benchmark_service_client(
        restrict_custom_destination=execution_request.restrict_custom_destination
    )

    try:
        try:
            await _wake_hosted_service(
                request.benchmark_name,
                request.custom_benchmark_service,
                benchmark_service,
            )
            await benchmark_service.health_check()
        except BenchmarkServiceUnauthenticatedError:
            raise
        except httpx.ConnectError as exc:
            raise HTTPException(
                status_code=502,
                detail=f"Benchmark service '{request.benchmark_name}' is not reachable",
            ) from exc
        except (BenchmarkServiceError, httpx.HTTPError, ValueError) as exc:
            logger.warning("Benchmark service health check failed for %s: %s", request.benchmark_name, exc)
            raise HTTPException(
                status_code=502,
                detail=f"Benchmark service '{request.benchmark_name}' failed health check",
            ) from exc

        try:
            resolved_dataset = await _resolve_dataset_version(
                benchmark_service, request.benchmark_name, request.dataset or "default", request.dataset_version
            )
            if resolved_dataset is not None:
                execution_request.dataset = resolved_dataset.dataset
                execution_request.resolved_dataset_version = resolved_dataset.version
                await benchmark_service.close()
                benchmark_service = execution_request.benchmark_service

            verify_response = await benchmark_service.verify_task_ids(
                task_ids=request.task_ids, slice_str=request.slice_str, dataset=execution_request.dataset
            )
        except BenchmarkServiceUnauthenticatedError as exc:
            logger.warning("Benchmark service authentication failed for %s: %s", request.benchmark_name, exc)
            raise HTTPException(status_code=502, detail="Benchmark service authentication failed") from exc
        except (BenchmarkServiceError, httpx.HTTPError, ValueError) as exc:
            raise _verify_task_ids_failure(request.benchmark_name, exc) from exc

        if execution_request.monitoring is not None:
            execution_request.monitoring_rules = await _monitoring_rules(
                benchmark_service, verify_response.task_ids, execution_request.dataset
            )
    finally:
        try:
            await benchmark_service.close()
        except Exception:
            logger.exception("Failed to close benchmark service client for %s", request.benchmark_name)

    return verify_response


def _find_dataset(
    bind: Engine | Connection, org_id: UUID, ref: HostedDataset, allowed_dataset_id: UUID | None
) -> tuple[Dataset, DatasetVersion | None] | None:
    with Session(bind=bind) as session:
        benchmark = BenchmarkDefinitionRepository(session).get(org_id, ref.benchmark)
        dataset = None if benchmark is None else DatasetRepository(session).get(benchmark.id, ref.dataset)
        if dataset is None or (allowed_dataset_id is not None and dataset.id != allowed_dataset_id):
            return None
        return dataset, DatasetVersionRepository(session).get(dataset.id, parse_version_ref(ref.ref))


async def _resolve_hosted_dataset(
    ref: HostedDataset, bind: Engine | Connection, org_id: UUID, allowed_dataset_id: UUID | None = None
) -> HostedDataset:
    try:
        found = await asyncio.to_thread(_find_dataset, bind, org_id, ref, allowed_dataset_id)
    except AmbiguousDigestError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    if found is None:
        if allowed_dataset_id is not None:
            raise HTTPException(status_code=403, detail="The acceptance client cannot launch this dataset")
        raise HTTPException(status_code=404, detail=f"Dataset '{ref.benchmark}/{ref.dataset}' not found")
    dataset, version = found
    if dataset.archived_at is not None:
        raise HTTPException(
            status_code=409, detail=f"Dataset '{ref.benchmark}/{ref.dataset}' is archived; restore it first"
        )
    if version is None:
        raise HTTPException(
            status_code=404, detail=f"Version '{ref.ref}' of dataset '{ref.benchmark}/{ref.dataset}' not found"
        )
    return ref.model_copy(update={"dataset_id": dataset.id, "revision": version.revision})


async def _verify_dataset_task_ids(
    ref: DatasetRef,
    bind: Engine | Connection,
    objects: ObjectStore,
    task_ids: list[str] | None,
    slice_str: str | None,
    *,
    oracle: bool = False,
    has_grading_gateway: bool = True,
) -> VerifyTaskIdsResponse:
    try:
        tasks = await dataset_tasks(bind, ref) if isinstance(ref, HostedDataset) else None
    except UnresolvedDatasetError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    service = dataset_service(ref, objects, tasks=tasks)
    try:
        verified = await service.verify_task_ids(task_ids, slice_str)
        await service.validate_run_preflight(verified.task_ids, oracle=oracle, has_grading_gateway=has_grading_gateway)
        return verified
    except (InvalidTaskError, TaskSelectionError, FileNotFoundError) as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    finally:
        await service.close()


@app.post(
    "/start-benchmark",
    dependencies=[audited("run.start")],
    description="Start a benchmark run from an uploaded agent or a complete contract.",
    responses={
        **_ORG_RUNS_HELD,
        400: {"model": ErrorMessage, "description": "The run request does not meet admission requirements."},
        503: {"model": ErrorMessage, "description": "A dependency required to admit the run is unavailable."},
    },
)
async def start_benchmark(
    http_request: Request,
    request: StartBenchmarkRequest,
    issued_keys: IssuedKeys,
    session: Session = Depends(get_session),
    run_starter: RequestIdentity = Depends(get_current_runner),
) -> StartBenchmarkResponse:
    return await _start_run(http_request, request, issued_keys, session, run_starter, None)


async def _start_run(
    http_request: Request,
    request: StartBenchmarkRequest,
    issued_keys: list[IssuedRunKey],
    session: Session,
    run_starter: RequestIdentity,
    membership: RunMembership | None,
) -> StartBenchmarkResponse:
    set_run_context(request)
    oracle = request.contract.name == ORACLE_AGENT
    if oracle and request.contract.agent_release is not None:
        raise HTTPException(status_code=400, detail="The oracle agent cannot select an agent release")
    admission_run_id: UUID | None = None
    if request.admission_id is not None:
        if request.contract.agent_release is None:
            raise HTTPException(status_code=400, detail="admission_id requires an exact agent release")
        admission_run_id = uuid5(run_starter.org.id, str(request.admission_id))
        await database_call(
            lambda: _check_start_admission(
                BenchmarkRepository(session),
                admission_run_id,
                run_starter.org.id,
                run_starter.access_key_id or run_starter.user_id,
                run_starter.email,
            )
        )
    acceptance_dataset = None
    if run_starter.acceptance_dataset_id is not None:
        if not isinstance(request.dataset_ref, HostedDataset):
            raise HTTPException(status_code=403, detail="The acceptance client requires its assigned dataset")
        acceptance_dataset = await _resolve_hosted_dataset(
            request.dataset_ref, session.get_bind(), run_starter.org.id, run_starter.acceptance_dataset_id
        )
    if request.model_keys == "own" and requires_scoped_gateway(run_starter.org.name):
        raise HTTPException(status_code=400, detail=f"Runs in {run_starter.org.name} must use Vals-provided model keys")
    provider_file_config = None
    if local_config.resources is not None and (provider_file := os.environ.get("SANDBOX_PROVIDER_FILE")):
        try:
            provider_file_config = await asyncio.to_thread(
                load_sandbox_provider_file,
                Path(provider_file),
                request.sandbox_provider if "sandbox_provider" in request.model_fields_set else None,
            )
        except InvalidSandboxConfigurationError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        request.sandbox_provider = provider_file_config.type
    settings = await asyncio.to_thread(user_run_settings, RunSettingsRepository(session), run_starter)
    org_provider_secrets = await asyncio.to_thread(ProviderSecretRepository(session).list_all, run_starter.org.id)
    provider_secret_names = tuple(org_provider_secrets.values())
    configured_default = default_sandbox_provider()
    request.use_settings(
        settings,
        {configured_default[0]: configured_default[1], **org_provider_secrets}
        if configured_default is not None
        else org_provider_secrets,
    )
    pool_selected = (
        request.sandbox_provider == VALS_SANDBOX_POOL_PROVIDER and request.sandbox_provider_secret_name is not None
    )
    if pool_selected:
        request.sandbox_provider = "vals_sandbox"
    set_run_context(request)
    if request.custom_benchmark_service is not None:
        await _authorize_custom_benchmark_destination_async(request.custom_benchmark_service, run_starter.org)
    _authorize_lambda_function(request.lambda_function, run_starter.org)
    if request.service_auth_header_name and request.service_auth_secret_name:
        session.close()
        await require_service_secret_admin(run_starter, auth_required=AUTH_REQUIRED)
    try:
        validate_agent_name(request.contract.name)
        validate_secret_env_names(request.contract.secrets)
        validate_service_headers(request.service_headers)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    reject_missing_project(run_starter.org, request.project)
    if oracle:
        if request.dataset_ref is None:
            raise HTTPException(status_code=400, detail="The oracle agent runs only on a dataset")
        request = request.model_copy(update={"contract": ORACLE_CONTRACT})
    projects = ProjectRepository(session)
    named_project = (
        await preliminary_projects.get(projects, run_starter.org.id, request.project)
        if request.project is not None
        else None
    )
    project = named_project or projects.get_or_create_default(run_starter.org.id, run_starter.email)
    selected_project_gateway_root = False
    allowed_gateway_secrets: dict[str, str] = {}

    bind = session.get_bind()
    session.close()
    aws_runtime: AWSRuntime | None = None
    if local_config.resources is not None:
        if request.properties is not None:
            raise HTTPException(status_code=400, detail="Local resources are configured by the server")
        try:
            request = StartBenchmarkRequest.model_validate(
                {
                    **request.execution_payload(),
                    "environment": "local",
                    "properties": local_config.resources,
                    **({"sandbox_provider_secret_name": None} if reads_secrets_file(local_config.resources) else {}),
                }
            )
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        if not reads_secrets_file(local_config.resources):
            request = _authorize_secret_names(
                request,
                run_starter.org,
                provider_secret_names=provider_secret_names,
            )
            if await asyncio.to_thread(_uses_project_gateway_key, project, run_starter.org, request.model_keys):
                request = await _with_project_gateway_secrets(request, project, run_starter.org, bind)
                selected_project_gateway_root = True
                allowed_gateway_secrets = _allowed_gateway_secrets(request.contract.secrets.get(MODEL_GATEWAY_API_KEY))
                request = _authorize_secret_names(
                    request,
                    run_starter.org,
                    provider_secret_names=provider_secret_names,
                    allowed_gateway_secrets=allowed_gateway_secrets,
                )
        runtime = LocalRuntimeFactory.create_runtime(
            local_config.resources,
            run_starter.org.id,
            sandbox_provider=request.sandbox_provider,
            sandbox_provider_secret_name=request.sandbox_provider_secret_name,
        )
        try:
            if provider_file_config is None:
                await runtime.get_sandbox_provider_config()
        except InvalidSandboxConfigurationError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
    else:
        if request.environment == "local":
            raise HTTPException(status_code=400, detail="Server has no local configuration")
        if isinstance(request.dataset_ref, LocalDataset):
            raise HTTPException(status_code=400, detail="A dataset folder can only run on a local Tracker")
        if request.sandbox_provider == "docker":
            raise HTTPException(status_code=400, detail="AWS execution does not support the Docker sandbox provider")
        if request.sandbox_provider_secret_name is None:
            provider = request.sandbox_provider
            raise HTTPException(
                status_code=400,
                detail=f"No secret is set for provider {provider}; run `valkyrie provider set {provider} SECRET`, "
                "or choose another with --provider or `valkyrie provider default`",
            )
        validate_provider_secret_type(
            request.sandbox_provider,
            _resolve_secret_name(request.sandbox_provider_secret_name, run_starter.org),
            run_starter.org.id,
            operator_approved=may_use_shared_secrets(run_starter.org.name),
        )
        assert not isinstance(request.properties, LocalResources)
        aws_runtime = resolve_start_aws_runtime(_org_context(run_starter.org), request.properties)
        runtime = CloudRuntimeFactory.create_runtime(aws_runtime)
    object_store = runtime.objects

    if aws_runtime is not None:
        try:
            validate_managed_execution_request(request)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        request = _authorize_secret_names(
            request,
            run_starter.org,
            provider_secret_names=provider_secret_names,
        )
        if await asyncio.to_thread(_uses_project_gateway_key, project, run_starter.org, request.model_keys):
            request = await _with_project_gateway_secrets(request, project, run_starter.org, bind)
            selected_project_gateway_root = True
            allowed_gateway_secrets = _allowed_gateway_secrets(request.contract.secrets.get(MODEL_GATEWAY_API_KEY))
            request = _authorize_secret_names(
                request,
                run_starter.org,
                provider_secret_names=provider_secret_names,
                allowed_gateway_secrets=allowed_gateway_secrets,
            )

        try:
            await asyncio.to_thread(_validate_start_release, bind)
        except ReleaseControlError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    service_headers = dict(request.service_headers)
    if request.service_auth_header_name and request.service_auth_secret_name:
        resolved = await resolve_secrets(
            {request.service_auth_header_name: request.service_auth_secret_name},
            runtime.secrets
            if request.environment == "local" and reads_secrets_file(local_config.resources)
            else _org_secrets(runtime.secrets, [request.service_auth_secret_name], run_starter.org),
        )
        service_headers = _replace_headers(service_headers, resolved)

    if request.dataset_ref is None:
        destination = classify_benchmark_service_destination(request.benchmark_name, request.custom_benchmark_service)
        _reject_docker_with_hosted_service(request.sandbox_provider, destination)
        validate_provider_destination(request, destination, run_starter.org.name)
        run_key = await run_service_key(http_request, run_starter.org, destination, service_headers, issued_keys)
        service_headers = forward_tracker_api_key(service_headers, run_key, destination=destination)
        service_headers = with_cost_report_token(service_headers)
    request = request.model_copy(
        update={
            **({"properties": aws_runtime.resources} if aws_runtime is not None else {}),
            "service_headers": service_headers,
        }
    )

    if aws_runtime is not None:
        try:
            validate_managed_execution_request(request)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    request = request.model_copy(
        update={"contract": request.contract.model_copy(update={"inference_settings_attested": False})}
    )

    provider_config = provider_file_config
    if request.sandbox_provider != "docker":
        if request.environment == "local":
            provider_config = provider_file_config or await runtime.get_sandbox_provider_config()
        else:
            provider_secret_name = request.sandbox_provider_secret_name
            assert provider_secret_name is not None
            provider_config = await fetch_sandbox_provider_config(
                provider_secret_name,
                runtime.secrets,
                request.sandbox_provider,
                run_starter.org.id,
                operator_approved=may_use_shared_secrets(run_starter.org.name),
            )
    if pool_selected:
        require_host_pool(provider_config)

    resolved_queue_pool_id: str | None = None
    if not SANDBOX_QUEUE_ENABLED:
        if request.priority is not None:
            raise HTTPException(
                status_code=400,
                detail="Queue priority requires sandbox queue to be enabled",
            )
    elif request.sandbox_provider in {"modal", "docker"}:
        if request.priority is not None:
            raise HTTPException(
                status_code=400,
                detail="Queue priority requires a sandbox provider configured for admission",
            )
    else:
        assert provider_config is not None
        provider = provider_config.create_provider()
        try:
            provider_pool_id = provider.admission_pool_id
        finally:
            await provider.close()

        if provider_pool_id is not None:
            if request.priority is None:
                request = request.model_copy(update={"priority": 3})
            resolved_queue_pool_id = queue_pool_id(provider_pool_id)
        elif request.priority is not None:
            raise HTTPException(
                status_code=400,
                detail="Queue priority requires a sandbox provider configured for admission",
            )

    if request.contract.agent_release is not None:
        with storage_errors("Retained agent release"):
            request = request.model_copy(
                update={"contract": await resolve_agent_release(object_store, request.contract)}
            )
        try:
            validate_secret_env_names(request.contract.secrets)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if aws_runtime is not None:
            try:
                validate_managed_execution_request(request)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
        if not reads_secrets_file(request.properties):
            request = _authorize_secret_names(
                request,
                run_starter.org,
                provider_secret_names=provider_secret_names,
                allowed_gateway_secrets=allowed_gateway_secrets,
            )

    if (
        request.contract.agent_release is None
        and aws_runtime is not None
        and not oracle
        and not await object_store.exists(agent_bundle_key(request.contract.name))
    ):
        raise HTTPException(
            status_code=404,
            detail=f"Agent '{request.contract.name}' is not in your organization's agent library. Push it first.",
        )

    if request.contract.agent_release is None and not request.contract.install_cmd and not request.contract.run_cmd:
        request = request.model_copy(update={"contract": await _resolve_contract_from_s3(request, object_store)})
        try:
            validate_secret_env_names(request.contract.secrets)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if aws_runtime is not None:
            try:
                validate_managed_execution_request(request)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
        if not reads_secrets_file(request.properties):
            request = _authorize_secret_names(
                request,
                run_starter.org,
                provider_secret_names=provider_secret_names,
                allowed_gateway_secrets=allowed_gateway_secrets,
            )

    budget_model_key: str | None = None
    budget_minter_id: UUID | None = None
    if request.contract.inference_settings_attested and request.contract.model:
        requires_budget_gateway = (
            selected_project_gateway_root
            and budget_client.budget_configured()
            and not request.contract.model.endswith("/*")
            and request.contract.kwargs.get("model", request.contract.model) == request.contract.model
            and await database_call(
                lambda: (
                    budget_policy.model_budget_state(request.contract.model, session)
                    is not budget_policy.BudgetState.OFF
                )
            )
        )
        gateway_secrets = {
            name: reference
            for name, reference in request.contract.secrets.items()
            if name in {MODEL_GATEWAY_URL, MODEL_GATEWAY_API_KEY}
        }
        if len(gateway_secrets) == 2:
            try:
                gateway_env = await resolve_secrets(
                    gateway_secrets,
                    runtime.secrets
                    if request.environment == "local"
                    else _org_secrets(runtime.secrets, request.contract.secrets.values(), run_starter.org),
                )
            except Exception:
                if requires_budget_gateway:
                    raise HTTPException(status_code=503, detail="Model Gateway credentials unavailable") from None
                logger.warning("Model Gateway credentials unavailable for start-time model validation")
            else:
                try:
                    project_minter = (
                        _project_gateway_minter_id(gateway_secrets, gateway_env, run_starter.org.id)
                        if selected_project_gateway_root and gateway_env.get(MODEL_GATEWAY_API_KEY)
                        else None
                    )
                    validated_url = await validate_gateway_models(
                        gateway_env,
                        attested_model=request.contract.model,
                        companion_models=request.contract.kwargs.get("companion_models"),
                        model_defaults=request.contract.model_defaults(),
                        org_name=run_starter.org.name,
                        budget_gateway_url=None,
                        require_registry_for_url=budget_client.TRUSTED_GATEWAY_URL
                        if project_minter is not None and requires_budget_gateway
                        else None,
                    )
                    if (
                        selected_project_gateway_root
                        and validated_url is not None
                        and validated_url == budget_client.TRUSTED_GATEWAY_URL
                    ):
                        budget_model_key = request.contract.model
                        budget_minter_id = project_minter
                except GatewayUnavailableError as exc:
                    raise HTTPException(status_code=503, detail=str(exc)) from None
                except ModelGatewayConfigurationError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from None
                except ValueError:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Invalid {MODEL_GATEWAY_URL} setting for this Valkyrie run. "
                        "Set it to a valid Model Gateway service URL.",
                    ) from None

    with Session(bind) as hold_session:
        await asyncio.to_thread(_require_unheld_org, hold_session, run_starter.org, request.model_dump(mode="json"))
    logger.info("Starting benchmark run - contract: %s, benchmark: %s", request.contract.name, request.benchmark_name)

    execution_request = RunExecutionRequest.model_validate(
        {
            **request.execution_payload(),
            "restrict_custom_destination": should_restrict_custom_destination(
                run_starter.org.name, auth_required=AUTH_REQUIRED
            ),
        }
    )
    if request.dataset_ref is None:
        verify_response = await _verify_through_benchmark_service(request, execution_request)
    else:
        execution_request.dataset_ref = acceptance_dataset or (
            request.dataset_ref
            if isinstance(request.dataset_ref, LocalDataset)
            else await _resolve_hosted_dataset(request.dataset_ref, bind, run_starter.org.id)
        )
        verify_response = await _verify_dataset_task_ids(
            execution_request.dataset_ref,
            bind,
            object_store,
            request.task_ids,
            request.slice_str,
            oracle=oracle,
            has_grading_gateway=selected_project_gateway_reference(
                request.contract.secrets,
                run_starter.org,
                request.contract.secrets.get(MODEL_GATEWAY_API_KEY) if selected_project_gateway_root else None,
                request.benchmark_name,
                request.custom_benchmark_service,
                dataset_task=True,
            )
            is not None,
        )

    benchmark_row = start_benchmark_request_to_benchmark(
        execution_request,
        run_starter,
        queue_pool_id=resolved_queue_pool_id,
    )
    if membership is not None:
        benchmark_row.id = membership.run_id
    elif admission_run_id is not None:
        benchmark_row.id = admission_run_id
    dispatch_id = uuid4()
    created_agent_copy: StoredObjectCopy | None = None
    try:
        if request.contract.agent_release is None and not oracle:
            created_agent_copy = await copy_agent_to_benchmark(
                object_store,
                str(benchmark_row.id),
                request.contract.name,
            )
        telemetry_context = _executor_telemetry_context()
        commit_task = asyncio.create_task(
            asyncio.to_thread(
                _commit_start,
                bind=bind,
                benchmark_json=benchmark_row.model_dump_json(),
                request=execution_request,
                dispatch_id=dispatch_id,
                task_ids=verify_response.task_ids,
                queue_pool_id=resolved_queue_pool_id,
                telemetry_context=telemetry_context,
                issued_keys=issued_keys,
                project_id=project.id,
                selected_project_gateway_root=selected_project_gateway_root,
                model_key=budget_model_key,
                gateway_minter_id=budget_minter_id,
                membership=membership,
            )
        )
        (benchmark_json, result, budget_uncapped), cancellation = await _await_before_cancellation(commit_task)
        benchmark_row = Benchmark.model_validate(json.loads(benchmark_json))
        benchmark_row.arguments = benchmark_row.arguments.model_copy(
            update={"dataset_ref": execution_request.dataset_ref}
        )
        executor_dispatch = ExecutorDispatch.model_validate(json.loads(result.dispatch_json))
    except Exception as error:
        cancellation_after_failure: asyncio.CancelledError | None = None
        exc = error
        if isinstance(exc, _TaskFailedAfterCancellation):
            cancellation_after_failure = exc.cancellation
            exc = exc.task_error
        if isinstance(exc, RepeatedAdmissionError):
            raise exc
        if isinstance(exc, _StartAdmissionRollbackError):
            assert exc.__cause__ is not None
            exc = exc.__cause__
        else:
            await _rollback_failed_start_admission(
                session,
                benchmark_id=benchmark_row.id,
                dispatch_id=dispatch_id,
                created_copy=created_agent_copy,
                request=request,
                object_store=object_store,
            )
        if cancellation_after_failure is not None:
            raise cancellation_after_failure from exc
        if isinstance(exc, ReleaseControlError):
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        if isinstance(exc, HTTPException | ProjectServiceUnavailableError):
            raise exc
        raise TrackerServiceError("Failed to admit benchmark execution") from exc
    bind_failure: Exception | None = None
    try:
        await bind_benchmark_id(benchmark_row.id)
    except Exception as error:
        if cancellation is None:
            raise
        logger.exception(
            "Failed to bind benchmark context after cancelled admission",
            extra={"benchmark_id": str(benchmark_row.id), "executor_dispatch_id": str(dispatch_id)},
        )
        bind_failure = error

    if run_starter.access_key_id is not None and run_starter.email is None:
        logger.warning(
            "Access key %s resolved no user email; run attribution for this run will be empty",
            run_starter.access_key_id,
        )

    cancellation = await _enqueue_executor_dispatch(
        executor_dispatch,
        session=session,
        verified_task_ids=verify_response.task_ids,
        cancellation=cancellation,
    )
    if cancellation is not None:
        if bind_failure is not None:
            raise cancellation from bind_failure
        raise cancellation

    pinned_version = benchmark_row.arguments.with_dataset_metadata().dataset_version
    return StartBenchmarkResponse(
        benchmark_name=benchmark_row.name,
        agent_name=request.contract.name,
        benchmark_id=benchmark_row.id,
        concurrency=request.concurrency,
        model_budget_uncapped=budget_uncapped,
        started_at=benchmark_row.started_at,
        task_count=len(verify_response.task_ids),
        dataset_version=pinned_version,
        dataset_version_warning=(
            "Unversioned — dataset consistency is not guaranteed." if pinned_version is None else None
        ),
        cloudwatch_url=(
            str(http_request.url_for("get_logs", benchmark_id=benchmark_row.id))
            if request.environment == "local"
            else _console_location(run_starter.org, runtime.log_locations.benchmark_location(str(benchmark_row.id)))
        ),
        s3_bucket_url=(
            str(http_request.url_for("list_run_artifacts", benchmark_id=benchmark_row.id))
            if request.environment == "local"
            else _console_location(
                run_starter.org, runtime.artifacts.prefix_location(benchmark_artifact_prefix(str(benchmark_row.id)))
            )
        ),
        storage_bucket=aws_runtime.resources.s3_bucket if aws_runtime is not None else None,
        executor_release_id=benchmark_row.executor_release_id,
        current_execution_release_id=benchmark_row.current_execution_release_id,
        executor_artifact_digest=benchmark_row.executor_artifact_digest,
        executor_protocol_version=benchmark_row.executor_protocol_version,
        project=ProjectResponse.from_row(project),
        group_id=benchmark_row.group_id,
        variant_id=benchmark_row.variant_id,
    )


@app.post("/fetch-benchmark-tasks", description="List every task ID in a benchmark's dataset.")
async def fetch_benchmark_tasks(
    http_request: Request,
    request: FetchBenchmarkTasksRequest,
    issued_keys: IssuedKeys,
    identity: RequestIdentity = Depends(get_current_identity),
    session: Session = Depends(get_session),
) -> VerifyTaskIdsResponse:
    credential = request.use_saved_service(
        await asyncio.to_thread(user_run_settings, RunSettingsRepository(session), identity)
    )
    session.close()
    if request.custom_benchmark_service is not None:
        await _authorize_custom_benchmark_destination_async(request.custom_benchmark_service, identity.org)

    service_headers = dict(request.service_headers)
    if credential:
        await require_service_secret_admin(identity, auth_required=AUTH_REQUIRED)
        header, name = credential
        org = identity.org
        reference = _resolve_secret_name(name, org)
        if is_vals_sandbox_credential(reference):
            raise HTTPException(status_code=404, detail="Service credential not found")
        try:
            reject_managed_secret(reference)
            validate_secret_names([reference], org_id=org.id, org_name=org.name, auth_required=AUTH_REQUIRED)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        service_headers = _replace_headers(
            service_headers,
            await resolve_secrets({header: reference}, _org_secrets(secret_store(org), [reference], org)),
        )

    destination = classify_benchmark_service_destination(request.benchmark_name, request.custom_benchmark_service)
    service_key = await run_service_key(
        http_request, identity.org, destination, service_headers, issued_keys, for_run=False
    )
    try:
        benchmark_service = create_benchmark_service_client(
            url=request.custom_benchmark_service or create_benchmark_service_url(request.benchmark_name),
            service_headers=forward_tracker_api_key(service_headers, service_key, destination=destination),
            pin_public_ips=bool(request.custom_benchmark_service)
            and should_restrict_custom_destination(identity.org.name, auth_required=AUTH_REQUIRED),
        )
        try:
            await _wake_hosted_service(
                request.benchmark_name,
                request.custom_benchmark_service,
                benchmark_service,
            )
            return await benchmark_service.verify_task_ids(
                task_ids=None,
                slice_str=None,
                dataset=request.dataset,
            )
        finally:
            await benchmark_service.close()
    except (BenchmarkServiceError, httpx.HTTPError, ValueError) as exc:
        logger.warning("Failed to fetch task ids from benchmark service %s: %s", request.benchmark_name, exc)
        raise HTTPException(status_code=502, detail="Failed to fetch task ids from benchmark service") from exc


@app.get(
    "/fetch-benchmark",
    response_model=FetchBenchmarkResponse,
    responses={
        200: {"content": {"text/event-stream": {"schema": {"$ref": "#/components/schemas/FetchBenchmarkResponse"}}}}
    },
    description=(
        "Return a run with its progress by its ID. With `connect`, it streams the run's updates as server-sent events "
        "instead. Returns 404 when the run does not exist."
    ),
)
async def fetch_benchmark(
    http_request: Request,
    benchmark_id: TrackedBenchmarkId,
    runtime: RunRuntimeDependency,
    benchmark_row: RunBenchmarkDependency,
    connect: bool = Query(default=False),
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> FetchBenchmarkResponse | StreamingResponse:
    s3_bucket_url = (
        str(http_request.url_for("list_run_artifacts", benchmark_id=benchmark_row.id))
        if benchmark_row.arguments.environment == "local"
        else _console_location(org, runtime.artifacts.prefix_location(benchmark_artifact_prefix(str(benchmark_row.id))))
    )
    storage_bucket = runtime.aws_runtime.resources.s3_bucket if isinstance(runtime, CloudRuntimeServices) else None
    if connect:
        bind = session.bind
        org_id = org.id
        session.close()
        return StreamingResponse(
            stream_benchmark_results(benchmark_id, bind, s3_bucket_url, org_id, storage_bucket=storage_bucket),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    return await database_call(lambda: fetch_benchmark_response(benchmark_row, session, s3_bucket_url, storage_bucket))


@app.post(
    "/analyze-benchmark/{benchmark_id}",
    response_model=None,
    description=(
        "Analyze a run with Docent and stream progress as server-sent events. The last event is `done` with the reading plan URL, or `error` with a message.\n"
        "\n"
        "A run that was already analyzed returns its existing reading plan URL unless no_cache is set."
    ),
)
async def analyze_benchmark(
    benchmark_id: TrackedBenchmarkId,
    benchmark_row: RunBenchmarkDependency,
    body: AnalyzeBenchmarkRequest,
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> dict[str, str] | StreamingResponse:
    if isinstance(benchmark_row.arguments.properties, LocalResources):
        raise HTTPException(status_code=400, detail="Docent analysis requires S3 storage")
    aws_runtime = resolve_run_aws_runtime(
        org=_org_context(org),
        properties=benchmark_row.arguments.properties,
    )

    if benchmark_row.status != BenchmarkStatus.FINISHED:
        raise HTTPException(
            status_code=400,
            detail=f"Cannot analyze run {benchmark_id}: status is {benchmark_row.status.value} (must be FINISHED).",
        )

    if (
        not body.no_cache
        and benchmark_row.docent_reading_status == DocentReadingStatus.DONE
        and benchmark_row.docent_reading_url
    ):
        return {
            "status": "done",
            "reading_plan_url": benchmark_row.docent_reading_url,
        }

    if not body.lambda_function:
        raise HTTPException(
            status_code=400,
            detail=(
                f"No ingest_lambda provided for agent '{benchmark_row.arguments.contract.name}'. "
                "The CLI normally resolves this from the agent's pushed contract — if you're "
                "calling this endpoint directly, supply `lambda_function` in the request body."
            ),
        )
    _authorize_lambda_function(body.lambda_function, org)

    payload: dict[str, Any] = {
        "benchmark_id": str(benchmark_id),
        "benchmark_name": benchmark_row.name,
        "s3_bucket": aws_runtime.resources.s3_bucket,
        "contract": {"name": benchmark_row.arguments.contract.name},
    }
    benchmark_id = benchmark_row.id
    session.close()

    return StreamingResponse(
        analyze_event_stream(
            benchmark_id=benchmark_id,
            lambda_function=body.lambda_function,
            payload=payload,
            clients=aws_runtime.clients,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


def _filter_final_view_to_tasks(final_view: FinalViewResponse, task_ids: set[str]) -> None:
    def _filter_task_map(task_map: dict[str, Any] | None) -> dict[str, Any] | None:
        return {task_id: value for task_id, value in (task_map or {}).items() if task_id in task_ids} or None

    final_view.evaluation_results = _filter_task_map(final_view.evaluation_results)
    final_view.task_errors = _filter_task_map(final_view.task_errors)
    final_view.task_failure_categories = _filter_task_map(final_view.task_failure_categories)


async def _recompute_final_evaluation(
    benchmark_row: Benchmark,
    session: Session,
    org: Org,
    http_request: Request,
    issued_keys: list[IssuedRunKey],
    task_ids: set[str] | None,
    *,
    fail_on_metric_error: bool = False,
) -> FinalEvaluation:
    scored_results = fetch_final_score_inputs(session, benchmark_row, org)
    if task_ids is not None:
        scored_results = {task_id: result for task_id, result in scored_results.items() if task_id in task_ids}

    ref = benchmark_row.arguments.dataset_ref
    script_digest = (
        DatasetVersionRepository(session).metric_digest(ref.dataset_id, ref.revision)
        if isinstance(ref, HostedDataset) and ref.dataset_id is not None and ref.revision is not None
        else None
    )
    session.commit()

    if ref is not None:
        scorer = await scorer_for(ref, org.id, script_digest, get_agent_library_runtime(org).objects)
        scored = await scorer.score(scored_results)
        if fail_on_metric_error and scored.error is not None:
            raise HTTPException(status_code=502, detail=f"The metric script failed: {scored.error}")
        return FinalEvaluation(
            org_id=org.id, benchmark=benchmark_row.id, final_score=scored.final_score, properties=scored.properties
        )

    if benchmark_row.custom_benchmark_service is not None:
        await _authorize_custom_benchmark_destination_async(benchmark_row.custom_benchmark_service, org)

    destination = classify_benchmark_service_destination(benchmark_row.name, benchmark_row.custom_benchmark_service)
    service_key = await run_service_key(http_request, org, destination, None, issued_keys, for_run=False)
    benchmark_service = benchmark_row.benchmark_service(
        service_headers=forward_tracker_api_key(None, service_key, destination=destination),
        restrict_custom_destination=should_restrict_custom_destination(org.name, auth_required=AUTH_REQUIRED),
    )
    try:
        await _wake_hosted_service(
            benchmark_row.name,
            benchmark_row.custom_benchmark_service,
            benchmark_service,
        )
        response = await benchmark_service.final_score(
            evaluation_results=scored_results,
            dataset=benchmark_row.arguments.dataset,
        )
    finally:
        await benchmark_service.close()

    return FinalEvaluation(
        org_id=org.id,
        benchmark=benchmark_row.id,
        final_score=response.final_score,
        properties=response.metadata,
    )


async def _invoke_preview_lambda(benchmark_row: Benchmark, aws_runtime: AWSRuntime, org: Org) -> None:
    lambda_function = benchmark_row.arguments.lambda_function
    if lambda_function is None:
        return
    _authorize_lambda_function(lambda_function, org)

    lambda_payload = benchmark_row.arguments.model_dump()
    lambda_payload.update(
        {
            "benchmark_id": str(benchmark_row.id),
            "benchmark_name": benchmark_row.name,
            "bucket": aws_runtime.resources.s3_bucket,
            "preview": True,
        }
    )
    await invoke_lambda(
        aws_runtime.clients,
        lambda_function,
        lambda_payload,
        config=_COMPLETION_CALLBACK_CONFIG,
    )


async def _archive_final_view(benchmark_row: Benchmark, aws_runtime: AWSRuntime) -> None:
    s3_key = final_view_s3_key(benchmark_row)
    if not await s3_object_exists(s3_key, aws_runtime):
        return
    timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    archive_key = f"{S3_BENCHMARKS_PREFIX}/{benchmark_row.id}/archive/{timestamp}/{benchmark_row.name}.json"
    await copy_s3_object(s3_key, archive_key, aws_runtime)


async def _s3_results_response(s3_key: str, aws_runtime: AWSRuntime) -> S3UploadResultsResponse:
    expires_in = aws_runtime.clients.maximum_presign_ttl(86400)
    return S3UploadResultsResponse(
        s3_url=f"s3://{aws_runtime.resources.s3_bucket}/{s3_key}",
        presigned_url=await create_presigned_url(s3_key, aws_runtime, expiration=expires_in),
        console_url=create_console_url(s3_key, aws_runtime.resources),
        expires_in=expires_in,
    )


async def _retrieve_results(
    benchmark_id: UUID,
    http_request: Request,
    issued_keys: list[IssuedRunKey],
    s3: bool,
    preview: bool,
    task_ids: list[str] | None,
    session: Session,
    org: Org,
    identity: RequestIdentity,
) -> RetrieveResultsResponse:
    if s3 and identity.read_only:
        raise HTTPException(status_code=403, detail="This access key is read-only")
    repository = BenchmarkRepository(session)
    benchmark_row = assert_org(repository.get(org.id, benchmark_id), org)
    if preview and s3:
        _authorize_lambda_function(benchmark_row.arguments.lambda_function, org)

    final_view = create_final_view(benchmark_row, session, org)
    task_ids_set = set(task_ids) if task_ids else None

    if task_ids_set is not None:
        unknown_task_ids = task_ids_set - repository.task_ids(org.id, benchmark_id)
        if unknown_task_ids:
            raise HTTPException(
                status_code=400,
                detail=f"Task IDs not found in this run: {', '.join(sorted(unknown_task_ids))}",
            )

        _filter_final_view_to_tasks(final_view, task_ids_set)

    if task_ids_set is not None or preview:
        final_view.final_evaluation = await _recompute_final_evaluation(
            benchmark_row,
            session,
            org,
            http_request,
            issued_keys,
            task_ids_set,
        )

    if not s3:
        return final_view

    session.commit()
    if isinstance(benchmark_row.arguments.properties, LocalResources):
        raise HTTPException(status_code=400, detail="S3 export requires S3 storage")
    aws_runtime = resolve_run_aws_runtime(
        properties=benchmark_row.arguments.properties,
        org=_org_context(org),
    )

    object_store = S3ObjectStore(aws_runtime)
    s3_key = await stored_final_view_key(final_view, object_store) if preview else None
    if s3_key is None:
        if preview:
            await _archive_final_view(benchmark_row, aws_runtime)
        s3_key = await upload_final_view(final_view, object_store)
    if preview:
        await _invoke_preview_lambda(benchmark_row, aws_runtime, org)
    return await _s3_results_response(s3_key, aws_runtime)


@app.get(
    "/retrieve-results", description="Retrieve a benchmark's current results, optionally filtered or uploaded to S3."
)
async def retrieve_results(
    benchmark_id: TrackedBenchmarkId,
    http_request: Request,
    issued_keys: IssuedKeys,
    s3: bool = Query(default=False),
    task_ids: list[str] | None = Query(default=None),
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
    identity: RequestIdentity = Depends(get_current_identity),
) -> RetrieveResultsResponse:
    return await _retrieve_results(benchmark_id, http_request, issued_keys, s3, False, task_ids, session, org, identity)


@app.post(
    "/rescore-benchmark/{benchmark_id}",
    description=(
        "Score a finished dataset run again, running its metric script again and replacing the stored score. "
        "Returns 502 and keeps the stored score when the metric script fails."
    ),
)
async def rescore_benchmark(
    benchmark_id: TrackedBenchmarkId,
    http_request: Request,
    issued_keys: IssuedKeys,
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> RescoreBenchmarkResponse:
    try:
        benchmark_row = fetch_benchmark_row(benchmark_id, session, org)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    if benchmark_row.arguments.dataset_ref is None:
        raise HTTPException(status_code=400, detail="Only a run on a dataset has a scorer to run again")
    if benchmark_row.status != BenchmarkStatus.FINISHED:
        raise HTTPException(status_code=409, detail="Only a finished run can be scored again")
    rescored = await _recompute_final_evaluation(
        benchmark_row, session, org, http_request, issued_keys, None, fail_on_metric_error=True
    )
    stored = benchmark_row.final_evaluation
    if stored is None:
        stored = FinalEvaluationRow(org_id=org.id, benchmark=benchmark_row.id, final_score=None)
        BenchmarkRepository(session).save(stored)
    stored.final_score = rescored.final_score
    stored.properties = rescored.properties
    session.commit()
    final_view = create_final_view(benchmark_row, session, org)
    final_view.final_evaluation = FinalEvaluation.model_validate(stored)
    await upload_final_view(final_view, _run_objects(benchmark_row, org))
    return RescoreBenchmarkResponse(
        benchmark_id=benchmark_row.id, final_score=stored.final_score, properties=stored.properties
    )


@app.get(
    "/preview-results",
    description="Archive the current S3 final view, replace it with a recomputed one, and run the completion callback.",
)
async def preview_results(
    benchmark_id: TrackedBenchmarkId,
    http_request: Request,
    issued_keys: IssuedKeys,
    task_ids: list[str] | None = Query(default=None),
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
    identity: RequestIdentity = Depends(get_current_identity),
) -> S3UploadResultsResponse:
    response = await _retrieve_results(
        benchmark_id, http_request, issued_keys, True, True, task_ids, session, org, identity
    )
    return cast(S3UploadResultsResponse, response)


@app.get(
    "/check-results-exist",
    description="Report whether a run's final results already exist in S3.",
)
async def check_results_exist(
    benchmark_id: TrackedBenchmarkId,
    runtime: RunRuntimeDependency,
    benchmark_row: RunBenchmarkDependency,
) -> dict[str, bool]:
    s3_key = f"{S3_BENCHMARKS_PREFIX}/{benchmark_id}/{benchmark_row.name}.json"
    exists = await runtime.objects.exists(s3_key)
    return {"exists": exists}


async def validate_tasks_exist(
    benchmark_row: Benchmark,
    task_ids: list[str],
    session: Session,
    org: Org,
) -> list[str]:
    if not task_ids:
        raise HTTPException(status_code=400, detail="task_ids cannot be empty")

    requested_task_ids = list(dict.fromkeys(task_ids))
    existing_task_ids = await database_call(
        lambda: BenchmarkRepository(session).task_ids(org.id, benchmark_row.id, requested_task_ids)
    )
    missing_task_ids = [task_id for task_id in requested_task_ids if task_id not in existing_task_ids]
    if missing_task_ids:
        raise HTTPException(
            status_code=400,
            detail=f"Task IDs are not part of run {benchmark_row.id}: {', '.join(missing_task_ids)}",
        )

    return requested_task_ids


def _resolve_force_stop_provider_secret_name(benchmark_row: Benchmark) -> str:
    provider_secret_name = benchmark_row.arguments.sandbox_provider_secret_name
    if provider_secret_name:
        return provider_secret_name
    raise HTTPException(status_code=400, detail="The run does not have a sandbox provider secret name.")


@app.get(
    "/benchmarks/{benchmark_id}/monitor/stop-receipt",
    description="Report whether any provider sandbox labeled for the task remains, for a current attempt.",
)
async def monitor_stop_receipt(
    benchmark_id: TrackedBenchmarkId,
    task_id: str = Query(min_length=1),
    expected_attempt_id: str = Query(min_length=1),
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> dict[str, str]:
    repository = BenchmarkRepository(session)
    benchmark_row = assert_org(repository.get(org.id, benchmark_id), org)
    task = repository.get_task(org.id, benchmark_id, task_id)
    if task is None or task_attempt_id(task.id, task.started_at) != expected_attempt_id:
        raise HTTPException(status_code=409, detail="Task attempt has changed")

    async def inspect() -> str:
        runtime = _force_stop_runtime(benchmark_row, org)
        config = await runtime.get_sandbox_provider_config()
        async with config.create_provider() as provider:
            sandboxes = [sandbox async for sandbox in sandbox_generator(benchmark_row, provider, [task_id])]
        return "tracked_sandboxes_present" if sandboxes else "tracked_sandboxes_absent"

    try:
        state = await asyncio.wait_for(inspect(), timeout=15)
    except Exception:
        logger.warning("Provider inventory inspection failed", exc_info=True)
        raise HTTPException(status_code=503, detail="Provider inventory unavailable") from None
    session.expire_all()
    current = repository.get_task(org.id, benchmark_id, task_id, refresh=True)
    if current is None or task_attempt_id(current.id, current.started_at) != expected_attempt_id:
        raise HTTPException(status_code=409, detail="Task attempt has changed")
    return {"state": state}


@app.post(
    "/stop-benchmark/{benchmark_id}",
    dependencies=[audited("run.stop")],
    responses={503: {"model": ErrorMessage, "description": "Could not confirm force-stop targets or termination."}},
    description=(
        "Stop a run by its ID.\n"
        "\n"
        "With force, request sandbox termination immediately. Budget retains quota until teardown is confirmed."
    ),
)
async def stop_benchmark(
    benchmark_id: TrackedBenchmarkId,
    http_request: Request,
    force: bool = Query(default=False),
    task_ids: list[str] | None = Body(default=None, embed=True),
    expected_attempt_ids: dict[str, str] | None = Body(default=None, embed=True),
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> StopBenchmarkResponse:
    benchmark_row = assert_org(await database_call(lambda: BenchmarkRepository(session).get(org.id, benchmark_id)), org)

    if expected_attempt_ids is not None:
        if not task_ids or set(expected_attempt_ids) != set(task_ids):
            raise HTTPException(status_code=422, detail="expected_attempt_ids must cover exactly the selected task_ids")
        if any(not attempt.strip() for attempt in expected_attempt_ids.values()):
            raise HTTPException(status_code=422, detail="expected_attempt_ids values must not be blank")

    valid_stop_states = [BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.ERROR, BenchmarkStatus.STOPPING]
    if force:
        valid_stop_states.append(BenchmarkStatus.STOPPED)

    if benchmark_row.status not in valid_stop_states:
        raise HTTPException(
            status_code=400,
            detail=f"Run {benchmark_id} is currently in the {benchmark_row.status.value} state. Can only pause an in progress or error run.",
        )

    selected_task_ids = (
        await validate_tasks_exist(benchmark_row, task_ids, session, org) if task_ids is not None else None
    )

    runtime = _force_stop_runtime(benchmark_row, org) if force else None

    captured_sandboxes = None
    capture_task_ids = []
    if expected_attempt_ids is not None:
        tasks = await database_call(
            lambda: BenchmarkRepository(session).list_tasks(org.id, benchmark_id, task_ids=selected_task_ids or [])
        )
        if len(tasks) != len(expected_attempt_ids) or any(
            task_attempt_id(task.id, task.started_at) != expected_attempt_ids[task.task_id] for task in tasks
        ):
            raise HTTPException(status_code=409, detail="Task attempt has changed")
        managed_task_ids = {task.task_id for task in tasks if has_managed_stop_target(task)}
        capture_task_ids = [task_id for task_id in selected_task_ids or [] if task_id not in managed_task_ids]
        if runtime is not None and capture_task_ids:
            try:
                captured_sandboxes = await capture_stop_sandboxes(benchmark_row, runtime, capture_task_ids, strict=True)
            except ForceStopError:
                raise HTTPException(
                    status_code=503, detail="Unable to capture force-stop targets; retry the request"
                ) from None

    benchmark_row, task_arns, targets = await database_call(
        lambda: _commit_stop(benchmark_id, session, force, org, selected_task_ids, expected_attempt_ids)
    )
    await stop_executor_tasks(task_arns)

    if runtime is not None:
        legacy_task_ids = targets.legacy_task_ids
        bind = session.get_bind()

        async def stop_legacy() -> bool:
            if expected_attempt_ids is None:
                if targets.legacy_inventory is not None:
                    await force_stop_sandboxes(benchmark_row, runtime, org, legacy_inventory=targets.legacy_inventory)
                elif legacy_task_ids is None or legacy_task_ids:
                    await force_stop_sandboxes(benchmark_row, runtime, org, task_ids=legacy_task_ids)
            elif captured_sandboxes is not None and legacy_task_ids:
                sandboxes = captured_sandboxes
                if legacy_task_ids != capture_task_ids:
                    sandboxes = [
                        sandbox for sandbox in sandboxes if (sandbox.labels or {}).get("Task") in legacy_task_ids
                    ]
                try:
                    await force_stop_sandboxes(
                        benchmark_row, runtime, org, task_ids=legacy_task_ids, sandboxes=sandboxes, strict=True
                    )
                except ForceStopError:
                    return False
            return True

        managed_confirmed, legacy_confirmed = await asyncio.gather(
            _confirm_managed_stops(bind, benchmark_row, runtime, org, targets.pending), stop_legacy()
        )
        if not managed_confirmed:
            raise HTTPException(
                status_code=503, detail=f"Sandbox stop not confirmed. Retry force-stop for run {benchmark_id}."
            )
        if not legacy_confirmed:
            raise HTTPException(
                status_code=503, detail=f"Unable to send force-stop signals. Retry force-stop for run {benchmark_id}."
            )

    return StopBenchmarkResponse(status="success")


def _commit_stop(
    benchmark_id: UUID,
    session: Session,
    force: bool,
    org: Org,
    task_ids: list[str] | None,
    expected_attempt_ids: dict[str, str] | None,
    *,
    reason: str | None = None,
    queue_cleanup: bool = False,
) -> tuple[Benchmark, list[str], ForceStopTargets]:
    get_executor_admission(session, for_update=True)
    benchmark_row = fetch_benchmark_row(benchmark_id, session, org, for_update=True)
    valid_stop_states = [BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.ERROR, BenchmarkStatus.STOPPING]
    if force and expected_attempt_ids is not None:
        valid_stop_states.append(BenchmarkStatus.STOPPED)
    elif force and not queue_cleanup and benchmark_row.status == BenchmarkStatus.STOPPED:
        pending = pending_shed_attempts(session, org.id, benchmark_id, task_ids)
        if pending:
            session.commit()
            return benchmark_row, [], ForceStopTargets([], pending, None)
    if benchmark_row.status not in valid_stop_states:
        raise HTTPException(
            status_code=400,
            detail=f"Run {benchmark_id} is currently in the {benchmark_row.status.value} state. Can only pause an in progress or error run.",
        )
    if expected_attempt_ids is not None:
        tasks = BenchmarkRepository(session).lock_tasks(org.id, benchmark_id, task_ids=task_ids or [])
        if len(tasks) != len(expected_attempt_ids) or any(
            task_attempt_id(task.id, task.started_at) != expected_attempt_ids[task.task_id] for task in tasks
        ):
            raise HTTPException(status_code=409, detail="Task attempt has changed")
    if reason is not None and benchmark_row.error_message is None:
        benchmark_row.error_message = reason
    if queue_cleanup:
        attempt_ids = [
            task_attempt_id(task_id, started_at)
            for task_id, _, started_at, _ in BenchmarkRepository(session).task_attempts(
                org.id, benchmark_row.id, for_update=True
            )
        ]
        WalletRepository(session).add_stop_cleanup(
            WalletStopCleanup(
                run_id=benchmark_row.id,
                sandbox_ids=CostRepository(session).sandbox_ids(
                    benchmark_row.id, benchmark_row.arguments.sandbox_provider, attempt_ids=attempt_ids
                ),
                attempt_ids=attempt_ids,
            )
        )
    task_arns, targets = commit_stop_benchmark(
        benchmark_row, session, force, org, task_ids, force and not queue_cleanup
    )
    return benchmark_row, task_arns, targets


def _update_benchmark_concurrency(
    benchmark_id: UUID,
    concurrency: int,
    session: Session,
    org: Org,
) -> BenchmarkConcurrencyUpdate:
    try:
        with session.no_autoflush:
            lock_executor_admission(session)
        benchmark_row = update_benchmark_concurrency(benchmark_id, concurrency, session, org)
    except MaintenanceModeError as exc:
        session.rollback()
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=404, detail="Not found") from exc

    if benchmark_row.status != BenchmarkStatus.IN_PROGRESS:
        raise HTTPException(
            status_code=409,
            detail=f"Run {benchmark_id} is currently in the {benchmark_row.status.value} state.",
        )
    return benchmark_row


def _console_location(org: Org, location: str) -> str:
    return location if may_use_shared_secrets(org.name) else ""


def _run_objects(benchmark_row: Benchmark, org: Org) -> ObjectStore:
    properties = benchmark_row.arguments.properties
    if isinstance(properties, LocalResources):
        return LocalRuntimeFactory.create_runtime(properties, org.id).objects
    return S3ObjectStore(resolve_run_aws_runtime(properties=properties, org=org))


def _force_stop_runtime(benchmark_row: Benchmark, org: Org) -> RuntimeServices:
    try:
        _validate_run_sandbox_provider(benchmark_row.arguments, org)
    except SecretConfigurationError as error:
        raise HTTPException(
            status_code=400,
            detail="Cannot force stop this sandbox provider. Stop without force and contact an operator for cleanup.",
        ) from error
    if benchmark_row.arguments.environment == "local":
        return LocalRuntimeFactory.create_runtime(
            benchmark_row.arguments.properties,
            org.id,
            sandbox_provider=benchmark_row.arguments.sandbox_provider,
            sandbox_provider_secret_name=benchmark_row.arguments.sandbox_provider_secret_name,
        )
    aws_runtime = resolve_run_aws_runtime(
        properties=benchmark_row.arguments.properties,
        org=_org_context(org),
    )
    return CloudRuntimeFactory.create_runtime(
        aws_runtime,
        sandbox_provider=benchmark_row.arguments.sandbox_provider,
        sandbox_provider_secret_name=_resolve_force_stop_provider_secret_name(benchmark_row),
    )


async def _confirm_managed_stops(
    bind: Engine | Connection,
    benchmark_row: Benchmark,
    runtime: RuntimeServices,
    org: Org,
    pending: dict[str, PendingStop],
) -> bool:
    gate = asyncio.Semaphore(RECORDED_SANDBOX_LOOKUPS)

    async def confirm(task_id: str, stop: PendingStop) -> bool:
        async with gate:
            return await _confirm_managed_stop(bind, benchmark_row, runtime, org, task_id, stop)

    return all(await asyncio.gather(*(confirm(task_id, stop) for task_id, stop in pending.items())))


async def _confirm_managed_stop(
    bind: Engine | Connection,
    benchmark_row: Benchmark,
    runtime: RuntimeServices,
    org: Org,
    task_id: str,
    stop: PendingStop,
) -> bool:
    async def terminate(attempt_id: str) -> bool:
        try:
            await force_stop_sandboxes(benchmark_row, runtime, org, strict=True, attempts={task_id: attempt_id})
        except SandboxNotObserved:
            return attempt_id != stop.required_id
        except ForceStopError:
            return False
        return True

    if not all(await asyncio.gather(*(terminate(key) for key in stop.attempt_ids))) or stop.replacement_pending:
        return False
    if stop.attempt_ids != {stop.execution_id}:
        try:
            await confirm_task_sandboxes_stopped(benchmark_row, runtime, task_id)
        except ForceStopError:
            return False
    await asyncio.to_thread(confirm_shed_stops, bind, org.id, benchmark_row.id, {task_id: stop.execution_id})
    return True


def _commit_shed(
    bind: Engine | Connection,
    org_id: UUID,
    benchmark_id: UUID,
    request: ShedBenchmarkRequest,
) -> tuple[list[str], dict[str, PendingStop], set[str]]:
    with Session(bind) as session:
        org = OrganizationRepository(session).get(org_id)
        assert org is not None
        try:
            with session.no_autoflush:
                lock_executor_admission(session)
        except MaintenanceModeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        benchmark_row = fetch_benchmark_row(benchmark_id, session, org, for_update=True)
        current = benchmark_row.arguments.concurrency
        if not request.dry_run and request.concurrency == current:
            pending = pending_shed_attempts(session, org.id, benchmark_id)
            if pending:
                return list(pending), pending, set()
        if benchmark_row.status != BenchmarkStatus.IN_PROGRESS:
            raise HTTPException(
                status_code=409,
                detail=f"Run {benchmark_id} is currently in the {benchmark_row.status.value} state.",
            )
        if request.concurrency >= current and not budget_policy.confirmed_budget_controls_concurrency(
            benchmark_row, ModelBudgetRepository(session)
        ):
            raise HTTPException(
                status_code=400,
                detail=f"Run {benchmark_id} concurrency is {current}; shed can only lower it.",
            )

        retired_without_sandbox: set[str] = set()
        task_ids = apply_shed_benchmark(
            benchmark_row, request.concurrency, session, org, retired_without_sandbox=retired_without_sandbox
        )
        if request.dry_run:
            return task_ids, {}, set()
        pending = pending_shed_attempts(session, org.id, benchmark_id)
        session.commit()
        return list(dict.fromkeys([*task_ids, *pending])), pending, retired_without_sandbox


@app.post(
    "/benchmarks/{benchmark_id}/shed",
    description="Lower an active run's concurrency and force stop the newest tasks above the new limit.",
)
async def shed_benchmark(
    benchmark_id: TrackedBenchmarkId,
    request: ShedBenchmarkRequest,
    http_request: Request,
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> ShedBenchmarkResponse:
    benchmark_row = assert_org(BenchmarkRepository(session).get(org.id, benchmark_id), org)
    runtime = None if request.dry_run else _force_stop_runtime(benchmark_row, org)
    session.close()
    bind = session.get_bind()
    task_ids, pending, retired = await asyncio.to_thread(_commit_shed, bind, org.id, benchmark_id, request)
    if runtime is not None:
        legacy_tasks = [task_id for task_id in task_ids if task_id not in pending and task_id not in retired]
        if legacy_tasks:
            await force_stop_sandboxes(benchmark_row, runtime, org, task_ids=legacy_tasks)
        confirmed = True
        for task_id, stop in pending.items():
            if not await _confirm_managed_stop(bind, benchmark_row, runtime, org, task_id, stop):
                confirmed = False
        if not confirmed:
            raise HTTPException(
                status_code=503, detail="Sandbox stop not confirmed. Retry shed at the current concurrency."
            )
    return ShedBenchmarkResponse(benchmark_id=benchmark_id, concurrency=request.concurrency, task_ids=task_ids)


@app.patch("/benchmarks/{benchmark_id}/concurrency", description="Set how many of a run's tasks may execute at once.")
def patch_benchmark_concurrency(
    benchmark_id: TrackedBenchmarkId,
    request: UpdateBenchmarkConcurrencyRequest,
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> UpdateBenchmarkConcurrencyResponse:
    benchmark_row = _update_benchmark_concurrency(benchmark_id, request.concurrency, session, org)
    return UpdateBenchmarkConcurrencyResponse(
        benchmark_id=benchmark_row.benchmark_id,
        status=benchmark_row.status,
        concurrency=benchmark_row.concurrency,
    )


@app.post(
    "/benchmarks/{benchmark_id}/project",
    dependencies=[audited("run.move_project")],
    description="Put a run in another project, in any run state, by adding a link. Earlier links are kept.",
)
def retag_benchmark(
    benchmark_id: TrackedBenchmarkId,
    request: RunProjectRequest,
    session: Session = Depends(get_session),
    identity: RequestIdentity = Depends(get_current_starter),
) -> ProjectResponse:
    benchmark_row = assert_org(BenchmarkRepository(session).lock(identity.org.id, benchmark_id), identity.org)
    projects = ProjectRepository(session)
    project = projects.get_for_link(identity.org.id, find_project(projects, identity.org.id, request.project).id)
    BenchmarkRepository(session).save(
        RunProject(benchmark_id=benchmark_row.id, project_id=project.id, created_by_email=identity.email)
    )
    session.commit()
    return ProjectResponse.from_row(project)


@app.post(
    "/benchmarks/{benchmark_id}/archive",
    dependencies=[audited("run.archive")],
    description="Archive a finished run by its ID. The platform hides archived runs from its default run list.",
    responses={409: {"model": ErrorMessage, "description": "The run is still active."}},
)
def archive_benchmark(
    benchmark_id: TrackedBenchmarkId,
    session: Session = Depends(get_session),
    identity: RequestIdentity = Depends(get_current_starter),
) -> RunArchiveResponse:
    benchmark_row = assert_org(BenchmarkRepository(session).lock(identity.org.id, benchmark_id), identity.org)
    if benchmark_row.status in (BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.STOPPING):
        raise HTTPException(status_code=409, detail="Stop the run before archiving it")
    BenchmarkRepository(session).archive(benchmark_row)
    return RunArchiveResponse(benchmark_id=benchmark_row.id, archived_at=benchmark_row.archived_at)


@app.post(
    "/benchmarks/{benchmark_id}/restore",
    dependencies=[audited("run.restore")],
    description="Restore an archived run by its ID so it shows in run lists again.",
)
def restore_benchmark(
    benchmark_id: TrackedBenchmarkId,
    session: Session = Depends(get_session),
    identity: RequestIdentity = Depends(get_current_starter),
) -> RunArchiveResponse:
    benchmark_row = assert_org(BenchmarkRepository(session).lock(identity.org.id, benchmark_id), identity.org)
    BenchmarkRepository(session).restore(benchmark_row)
    return RunArchiveResponse(benchmark_id=benchmark_row.id, archived_at=None)


@dataclass(frozen=True)
class AdmissionResult:
    dispatch_json: str
    verified_task_ids: tuple[str, ...]


def _admission_result(dispatch: ExecutorDispatch, task_ids: list[str]) -> AdmissionResult:
    return AdmissionResult(dispatch.model_dump_json(), tuple(task_ids))


@dataclass(frozen=True)
class RecoveryPreparation:
    state: RetryState | None
    benchmark_name: str
    service_url: str | None
    dataset: str | None
    dataset_version: BenchmarkDatasetVersion | None
    dataset_ref: DatasetRef | None
    queued_recovery: bool
    agent_name: str
    sandbox_provider: str
    budget_binding: ModelBudgetBinding | None
    properties: AWSResources | LocalResources | None = None
    resolved_properties: AWSResources | None = None
    contract: AgentContractRequest | None = None
    replacement_contract: AgentContractRequest | None = None
    artifact_store: ObjectStore | None = None
    prepared_status: BenchmarkStatus | None = None
    retained_outputs: str | None = None
    gateway_project: Project | None = None
    project_gateway_secrets: dict[str, str] | None = None
    project_gateway_minter_id: UUID | None = None


def _rebinding_project(session: Session, benchmark: Benchmark, org: Org, state: RetryState | None) -> Project | None:
    if state is None or (benchmark.status == BenchmarkStatus.IN_PROGRESS and not state.dispatch_task_ids):
        return None
    if benchmark.arguments.selected_project_gateway_secret_ref is None:
        return None
    if reads_secrets_file(benchmark.arguments.properties) or not selects_project_gateway_key(org):
        return None
    return ProjectRepository(session).get_for_run(benchmark.id, strict=True)


async def _validate_recovery_gateway_minter(
    preparation: RecoveryPreparation, references: dict[str, str], store: SecretStore, org: Org, session: Session
) -> UUID | None:
    binding = preparation.budget_binding
    if binding is None or not binding.managed or binding.model_key is None:
        return None
    prefix = tenant_secret_prefix(org.id) + PROJECT_SERVICE_GATEWAY_SECRET_PREFIX
    previous_reference = f"{prefix}{binding.gateway_minter_id}"
    if references[MODEL_GATEWAY_API_KEY] == previous_reference:
        return None
    contract = preparation.replacement_contract or preparation.contract
    assert contract is not None
    if (
        not contract.inference_settings_attested
        or contract.model != binding.model_key
        or contract.kwargs.get("model", contract.model) != contract.model
        or binding.gateway_source != budget_client.GATEWAY_SOURCE
    ):
        return None
    if not budget_client.TRUSTED_GATEWAY_URL:
        return None

    environment = await resolve_secrets(references, _org_secrets(store, references.values(), org))
    try:
        minter_id = _project_gateway_minter_id(references, environment, org.id)
        if minter_id is None:
            raise HTTPException(status_code=409, detail="The current project has no reusable Model Budget Gateway key.")
        if (
            await database_call(lambda: budget_policy.model_budget_state(binding.model_key, session))
            is budget_policy.BudgetState.ON
        ):
            await validate_gateway_models(
                environment,
                attested_model=binding.model_key,
                companion_models=contract.kwargs.get("companion_models"),
                org_name=org.name,
                budget_gateway_url=budget_client.TRUSTED_GATEWAY_URL,
            )
        elif (
            scoped_gateway_url(environment, attested_model=binding.model_key, org_name=org.name)
            != budget_client.TRUSTED_GATEWAY_URL
        ):
            raise ModelGatewayConfigurationError(
                "Use the Tracker's configured Model Gateway for Model Budget admission."
            )
    except GatewayUnavailableError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None
    except (ModelGatewayConfigurationError, ValueError) as exc:
        raise HTTPException(
            status_code=409, detail="The current project has no reusable Model Budget Gateway key."
        ) from exc
    return minter_id


def _validate_run_sandbox_provider(arguments: BenchmarkArguments, org: Org) -> None:
    if arguments.environment == "local" and (provider_file := os.environ.get("SANDBOX_PROVIDER_FILE")):
        try:
            load_sandbox_provider_file(Path(provider_file), arguments.sandbox_provider)
        except InvalidSandboxConfigurationError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
    elif arguments.environment == "local" and (
        arguments.sandbox_provider == "docker" or reads_secrets_file(arguments.properties)
    ):
        return
    elif arguments.sandbox_provider_secret_name:
        validate_provider_secret_type(
            arguments.sandbox_provider,
            arguments.sandbox_provider_secret_name,
            org.id if arguments.environment == "aws" else None,
            operator_approved=arguments.environment == "aws" and may_use_shared_secrets(org.name),
        )


def _require_recovery_concurrency(saved: int, override: int | None) -> None:
    if saved < 1 and override is None:
        raise HTTPException(status_code=400, detail="Set a positive concurrency to reuse this run.")


def _prepare_recovery(
    bind: Engine | Connection,
    benchmark_id: UUID,
    org_id: UUID,
    retry: bool,
    retry_mode: RetryMode,
    concurrency: int | None,
    task_ids: list[str],
    benchmark_url: str | None,
    secrets: dict[str, str],
    *,
    force: bool = False,
) -> RecoveryPreparation:
    with Session(bind) as session:
        org = OrganizationRepository(session).get(org_id)
        assert org is not None
        benchmark = assert_org(BenchmarkRepository(session).get(org.id, benchmark_id), org)
        _validate_run_sandbox_provider(benchmark.arguments, org)
        _require_recovery_concurrency(benchmark.arguments.concurrency, concurrency)
        if benchmark.arguments.dataset_version is not None and benchmark_url is not None:
            raise HTTPException(status_code=400, detail="A pinned run cannot change its benchmark service URL")
        if benchmark.status == BenchmarkStatus.STOPPING:
            raise HTTPException(
                status_code=400,
                detail=f"Run {benchmark_id} is in the {benchmark.status.value} state. Cannot continue a run that is stopping.",
            )
        if benchmark.status == BenchmarkStatus.IN_PROGRESS and not retry and secrets:
            raise HTTPException(
                status_code=409, detail="Secret overrides require retry=true while a run is in progress."
            )
        effective_url = benchmark_url if benchmark_url is not None else benchmark.custom_benchmark_service
        if effective_url is not None:
            _authorize_saved_service(benchmark, effective_url, org)
        queued = (
            benchmark.status == BenchmarkStatus.IN_PROGRESS
            and not retry
            and concurrency is None
            and benchmark.arguments.queue_pool_id is not None
        )
        state = None
        try:
            if benchmark.status != BenchmarkStatus.IN_PROGRESS or retry or queued:
                state = prepare_retry_state(
                    benchmark, session, retry, task_ids, org, force=force, queued_recovery=queued
                )
            if not queued and (
                error := regrade_rerun_error(benchmark, session, retry, task_ids, org, retry_mode, force=force)
            ):
                raise HTTPException(status_code=400, detail=error)
        except ShedTeardownPending as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return RecoveryPreparation(
            state,
            benchmark.name,
            effective_url,
            benchmark.arguments.dataset,
            benchmark.arguments.dataset_version,
            benchmark.arguments.dataset_ref,
            queued,
            benchmark.arguments.contract.name,
            benchmark.arguments.sandbox_provider,
            benchmark.model_budget_binding,
            benchmark.arguments.properties,
            contract=benchmark.arguments.contract,
            prepared_status=benchmark.status,
            gateway_project=_rebinding_project(session, benchmark, org, state),
        )


def _recovery_objects(preparation: RecoveryPreparation, aws_runtime: AWSRuntime | None, org_id: UUID) -> ObjectStore:
    if isinstance(preparation.properties, LocalResources):
        return LocalRuntimeFactory.create_runtime(preparation.properties, org_id).objects
    if aws_runtime is None:
        raise TrackerServiceError("Managed recovery has no resolved AWS resources")
    return S3ObjectStore(aws_runtime)


def _commit_recovery(
    bind: Engine | Connection,
    org_id: UUID,
    *,
    benchmark_id: UUID,
    issued_keys: Sequence[IssuedRunKey],
    retry: bool,
    retry_mode: RetryMode,
    concurrency: int | None,
    task_ids: list[str],
    service_headers: dict[str, str],
    secrets: dict[str, str],
    benchmark_url: str | None,
    lambda_function: str | None,
    preparation: RecoveryPreparation,
    verified_task_ids: list[str],
    telemetry_context: ExecutorTelemetryContext,
    force: bool = False,
    update_agent: bool = False,
) -> AdmissionResult | None:
    with Session(bind, expire_on_commit=False) as session:
        org = OrganizationRepository(session).get(org_id)
        assert org is not None
        return _apply_recovery(
            benchmark_id,
            issued_keys,
            retry,
            retry_mode,
            concurrency,
            task_ids,
            service_headers,
            secrets,
            benchmark_url,
            lambda_function,
            session,
            org,
            preparation,
            verified_task_ids,
            telemetry_context,
            force=force,
            update_agent=update_agent,
        )


_UPDATE_AGENT_IN_PROGRESS = "Updating the agent of an in-progress run requires stopping the run first."


async def _discard_attempt_records(store: ObjectStore | None, benchmark_id: UUID, keys: Sequence[str]) -> None:
    if store is None:
        return
    for outcome in await asyncio.gather(*(store.delete(key) for key in keys), return_exceptions=True):
        if isinstance(outcome, Exception):
            logger.error(
                "Attempt record of a retry that did not commit was not deleted",
                exc_info=outcome,
                extra={"benchmark_id": str(benchmark_id)},
            )
            sentry_sdk.capture_exception(outcome)


async def _refresh_recovered_agent(
    copier: ObjectStore,
    *,
    benchmark_id: UUID,
    agent_name: str,
    session: Session,
    admission: AdmissionResult,
) -> None:
    try:
        await copier.copy(agent_bundle_key(agent_name), benchmark_agent_bundle_key(str(benchmark_id), agent_name))
    except Exception as exc:
        dispatch = ExecutorDispatch.model_validate(json.loads(admission.dispatch_json))
        logger.exception(
            "Failed to refresh the agent bundle for an admitted recovery",
            extra={"executor_dispatch_id": str(dispatch.id)},
        )
        _ = await asyncio.to_thread(
            _resolve_enqueue_failure,
            session.get_bind(),
            dispatch.benchmark_id,
            dispatch.id,
            list(admission.verified_task_ids),
        )
        raise HTTPException(
            status_code=503,
            detail={
                "message": "Agent bundle refresh failed; use Retry to continue",
                "benchmark_id": str(dispatch.benchmark_id),
                "executor_dispatch_id": str(dispatch.id),
            },
        ) from exc


@app.post(
    "/retry-or-resume-benchmark/{benchmark_id}",
    dependencies=[audited("run.retry_or_resume"), Depends(get_current_runner)],
    responses=_ORG_RUNS_HELD,
    description=(
        "Retry a run's errored tasks or resume its stopped ones.\n"
        "\n"
        "The request can change concurrency, refresh the agent, pick task IDs, replace the benchmark URL, or replace the Lambda callback. A valid task ID with no row yet gets a new pending task."
    ),
)
async def retry_or_resume_benchmark(
    benchmark_id: TrackedBenchmarkId,
    http_request: Request,
    issued_keys: IssuedKeys,
    retry: bool = Query(default=False),
    retry_mode: RetryMode = Query(default=RetryMode.AUTO),
    force: bool = False,
    update_agent: bool = False,
    agent_release: Annotated[AgentReleaseSelection | None, Body()] = None,
    concurrency: Annotated[RunConcurrency | None, Query()] = None,
    task_ids: list[str] = Body(default=[]),
    service_headers: dict[str, str] = Body(default={}),
    secrets: dict[str, str] = Body(default={}),
    benchmark_url: str | None = Body(default=None),
    lambda_function: Annotated[str | None, Body(min_length=1)] = None,
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> RetryOrResumeBenchmarkResponse:
    org_id, bind = org.id, session.get_bind()
    if force and not retry:
        raise HTTPException(status_code=400, detail="Force retry requires retry=true.")
    if force and not task_ids:
        raise HTTPException(status_code=400, detail="Force retry requires explicit task_ids.")
    try:
        validate_service_headers(service_headers)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    run = assert_org(BenchmarkRepository(session).get(org.id, benchmark_id), org)
    _authorize_lambda_function(lambda_function or run.arguments.lambda_function, org)
    if run.archived_at is not None:
        raise HTTPException(status_code=409, detail="Restore the archived run before retrying or resuming it")
    project = await asyncio.to_thread(ProjectRepository(session).get_for_run, run.id, strict=True)
    if project is not None:
        reject_archived_project(project)
    await asyncio.to_thread(_require_unheld_org, session, org, _hold_arguments(run.arguments, secrets))
    session.close()
    if benchmark_url is not None:
        try:
            benchmark_url = validate_service_url_syntax(benchmark_url)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    preparation = await asyncio.to_thread(
        _prepare_recovery,
        bind,
        benchmark_id,
        org_id,
        retry,
        retry_mode,
        concurrency,
        task_ids,
        benchmark_url,
        secrets,
        force=force,
    )
    if preparation.dataset_ref is not None and (service_headers or benchmark_url is not None):
        raise HTTPException(
            status_code=400, detail="A dataset run has no benchmark service to send headers or a URL to"
        )
    aws_runtime: AWSRuntime | None = None
    if isinstance(preparation.properties, LocalResources):
        if local_config.resources is None:
            raise HTTPException(status_code=400, detail="Server has no local configuration")
        if lambda_function:
            raise HTTPException(status_code=400, detail="Lambda callbacks require S3 storage")
    else:
        aws_runtime = resolve_run_aws_runtime(
            properties=preparation.properties,
            org=_org_context(org),
        )
        preparation = replace(preparation, resolved_properties=aws_runtime.resources)
        if lambda_function:
            try:
                await dry_run_lambda(aws_runtime.clients, lambda_function)
            except LambdaError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
    if agent_release is not None or (
        preparation.contract is not None and preparation.contract.agent_release is not None
    ):
        recovery_store = _recovery_objects(preparation, aws_runtime, org_id)
        preparation = replace(preparation, artifact_store=recovery_store)
        if agent_release is None:
            from tracker.agent.releases import retained_agent_key, validate_archive

            assert preparation.contract is not None and preparation.contract.agent_release is not None
            with storage_errors("Retained agent release"):
                content = await recovery_store.get_bytes(
                    retained_agent_key(preparation.contract.name, preparation.contract.agent_release)
                )
                validate_archive(content, preparation.contract.agent_release)

    if agent_release is not None:
        if not update_agent or retry_mode != RetryMode.FROM_SCRATCH:
            raise HTTPException(
                status_code=400, detail="An exact agent update requires update_agent and from-scratch recovery"
            )
        if preparation.contract is None:
            raise HTTPException(status_code=409, detail="Run has no recorded contract")
        assert preparation.artifact_store is not None
        candidate = preparation.contract.model_copy(update={"agent_release": agent_release, "kwargs": {}})
        with storage_errors("Retained agent release"):
            replacement = await resolve_agent_release(preparation.artifact_store, candidate)
        preparation = replace(preparation, replacement_contract=replacement)
    elif update_agent and preparation.contract is not None and preparation.contract.agent_release is not None:
        raise HTTPException(status_code=400, detail="Versioned runs require an explicit replacement agent release")
    if preparation.replacement_contract is not None:
        replaced = run.arguments.model_copy(update={"contract": preparation.replacement_contract})
        with Session(bind) as hold_session:
            await asyncio.to_thread(_require_unheld_org, hold_session, org, _hold_arguments(replaced, secrets))

    effective_headers = service_headers
    if preparation.dataset_ref is None:
        destination = classify_benchmark_service_destination(preparation.benchmark_name, preparation.service_url)
        _reject_docker_with_hosted_service(preparation.sandbox_provider, destination)
        run_key = await run_service_key(http_request, org, destination, service_headers, issued_keys)
        effective_headers = forward_tracker_api_key(service_headers, run_key, destination=destination)
        effective_headers = with_cost_report_token(effective_headers)
    verified_task_ids = list(preparation.state.task_ids) if preparation.state is not None else []
    if verified_task_ids and not preparation.queued_recovery:
        if preparation.dataset_ref is None:
            service = create_benchmark_service_client(
                preparation.service_url or create_benchmark_service_url(preparation.benchmark_name),
                effective_headers,
                preparation.dataset_version,
                sandbox_provider=preparation.sandbox_provider,
                pin_public_ips=bool(preparation.service_url)
                and should_restrict_custom_destination(org.name, auth_required=AUTH_REQUIRED),
            )
            try:
                await _wake_hosted_service(preparation.benchmark_name, preparation.service_url, service)
                verified = await service.verify_task_ids(
                    task_ids=verified_task_ids, slice_str=None, dataset=preparation.dataset
                )
                verified_task_ids = verified.task_ids
            except BenchmarkServiceUnauthenticatedError:
                raise
            except (BenchmarkServiceError, httpx.HTTPError, ValueError) as exc:
                raise _verify_task_ids_failure(preparation.benchmark_name, exc) from exc
            finally:
                await service.close()
        else:
            objects = _recovery_objects(preparation, aws_runtime, org_id)
            verified_task_ids = (
                await _verify_dataset_task_ids(preparation.dataset_ref, bind, objects, verified_task_ids, None)
            ).task_ids
    needs_agent = preparation.state is not None and preparation.state.needs_agent(
        retry_mode, queued_recovery=preparation.queued_recovery
    )
    if preparation.gateway_project is not None:
        gateway_store = secret_store(org)
        references = await asyncio.to_thread(
            prepare_project_gateway_key, bind, preparation.gateway_project, org, gateway_store
        )
        minter_id = (
            await _validate_recovery_gateway_minter(preparation, references, gateway_store, org, session)
            if needs_agent
            else None
        )
        preparation = replace(preparation, project_gateway_secrets=references, project_gateway_minter_id=minter_id)
        await database_call(session.commit)
    telemetry_context = _executor_telemetry_context()
    prior_attempts = preparation.state.attempts if preparation.state is not None else ()
    run_store: ObjectStore | None = None
    if update_agent or prior_attempts:
        run_store = _recovery_objects(preparation, aws_runtime, org_id)
    library_store: ObjectStore | None = None
    if update_agent and agent_release is None:
        assert run_store is not None
        library_store = run_store
        if not await library_store.exists(agent_bundle_key(preparation.agent_name)):
            raise HTTPException(
                status_code=404,
                detail=f"Agent {preparation.agent_name!r} was not found. Push the agent before using --update-agent.",
            )
    if preparation.artifact_store is not None:
        if preparation.prepared_status == BenchmarkStatus.IN_PROGRESS:
            raise HTTPException(status_code=409, detail="Stop a versioned run before admitting recovery")
        from tracker.agent.releases import preserve_attempt_outputs

        retained_outputs = await preserve_attempt_outputs(preparation.artifact_store, str(benchmark_id), str(uuid4()))
        preparation = replace(preparation, retained_outputs=retained_outputs)

    recorded_attempts: list[str] = []
    if prior_attempts:
        assert run_store is not None
        with storage_errors("Task attempt"):
            recorded_attempts = await record_prior_attempts(run_store, str(benchmark_id), prior_attempts)
    commit_task = asyncio.create_task(
        asyncio.to_thread(
            _commit_recovery,
            bind,
            org_id,
            benchmark_id=benchmark_id,
            issued_keys=issued_keys,
            retry=retry,
            retry_mode=retry_mode,
            concurrency=concurrency,
            task_ids=task_ids,
            service_headers=effective_headers,
            secrets=secrets,
            benchmark_url=benchmark_url,
            lambda_function=lambda_function,
            preparation=preparation,
            verified_task_ids=verified_task_ids,
            telemetry_context=telemetry_context,
            force=force,
            update_agent=update_agent,
        )
    )
    try:
        result, cancellation = await _await_before_cancellation(commit_task)
    except _TaskFailedAfterCancellation as failure:
        await _discard_attempt_records(run_store, benchmark_id, recorded_attempts)
        raise failure.cancellation from failure.task_error
    except Exception:
        await _discard_attempt_records(run_store, benchmark_id, recorded_attempts)
        raise
    if result is not None:
        if library_store is not None:
            refresh_task = asyncio.create_task(
                _refresh_recovered_agent(
                    library_store,
                    benchmark_id=benchmark_id,
                    agent_name=preparation.agent_name,
                    session=session,
                    admission=result,
                )
            )
            try:
                _, cancellation = await _await_before_cancellation(refresh_task, cancellation)
            except _TaskFailedAfterCancellation as failure:
                raise failure.cancellation from failure.task_error
        cancellation = await _enqueue_executor_dispatch(
            ExecutorDispatch.model_validate(json.loads(result.dispatch_json)),
            session=session,
            verified_task_ids=list(result.verified_task_ids),
            cancellation=cancellation,
        )
    if cancellation is not None:
        raise cancellation
    return RetryOrResumeBenchmarkResponse(status="success")


@dataclass(frozen=True)
class RegradeSource:
    run: Benchmark
    tasks: RegradeTasks
    dataset_ref: DatasetRef | None
    gateway_secret_ref: str | None


def _regrade_source(session: Session, org: Org, source_run_id: UUID, *, for_update: bool = False) -> RegradeSource:
    repository = BenchmarkRepository(session)
    source = assert_org(
        repository.lock(org.id, source_run_id) if for_update else repository.get(org.id, source_run_id), org
    )
    _validate_run_sandbox_provider(source.arguments, org)
    if source.status not in (BenchmarkStatus.FINISHED, BenchmarkStatus.ERROR):
        raise HTTPException(
            status_code=409,
            detail=f"Run {source_run_id} is {source.status.value}; only runs in FINISHED or ERROR can be regraded.",
        )
    dataset_ref = source.arguments.dataset_ref
    tasks = regrade_tasks(repository.list_tasks(org.id, source.id), source.id if dataset_ref is not None else None)
    if not tasks.eval_resume_states:
        raise HTTPException(status_code=400, detail=f"Run {source_run_id} has no tasks with saved evaluation state.")
    snapshot = Benchmark.model_validate(source.model_dump())
    snapshot.arguments = snapshot.arguments.model_copy(
        update={
            "selected_project_gateway_secret_ref": source.arguments.selected_project_gateway_secret_ref,
            "uses_default_sandbox_provider": source.arguments.uses_default_sandbox_provider,
        }
    )
    return RegradeSource(
        snapshot,
        tasks,
        dataset_ref,
        source.arguments.selected_project_gateway_secret_ref,
    )


def _prepare_regrade(bind: Engine | Connection, org: Org, source_run_id: UUID) -> RegradeSource:
    with Session(bind) as session:
        return _regrade_source(session, org, source_run_id)


def _commit_regrade(
    bind: Engine | Connection,
    org: Org,
    source_id: UUID,
    run_json: str,
    service_headers: dict[str, str],
    tasks: RegradeTasks,
    dispatch_id: UUID,
    telemetry_context: ExecutorTelemetryContext,
    issued_keys: Sequence[IssuedRunKey],
    dataset_ref: DatasetRef | None,
) -> AdmissionResult:
    payload_key = generate_payload_key(dispatch_id)
    with Session(bind, expire_on_commit=False) as session:
        run = Benchmark.model_validate(json.loads(run_json))
        _validate_run_sandbox_provider(run.arguments, org)
        run.arguments = run.arguments.model_copy(
            update={
                "regraded_from_run_id": source_id,
                "regrade_skipped_task_ids": tasks.skipped_task_ids,
                "dataset_ref": dataset_ref,
            }
        )
        try:
            projects = ProjectRepository(session)
            project = _linked_project(projects, source_id)
            locked = _regrade_source(session, org, source_id, for_update=True)
            if locked.tasks != tasks:
                raise HTTPException(status_code=409, detail="Source run changed during regrade; retry the request.")
            run.arguments = run.arguments.model_copy(
                update={
                    "selected_project_gateway_secret_ref": locked.gateway_secret_ref,
                    "uses_default_sandbox_provider": locked.run.arguments.uses_default_sandbox_provider,
                }
            )
            dispatch = admit_start_dispatch(session, benchmark=run, dispatch_id=dispatch_id, task_ids=tasks.task_ids)
            _ensure_run_capacity(session, run.org_id, run.id)
            repository = BenchmarkRepository(session)
            repository.add_tasks_with_errors(*regrade_task_rows(run, tasks, dispatch.created_at))
            if project is not None:
                repository.save(
                    RunProject(benchmark_id=run.id, project_id=project.id, created_by_email=run.started_by_email)
                )
            restrict_destination = should_restrict_custom_destination(org.name, auth_required=AUTH_REQUIRED)
            request = (
                run.local_start_benchmark_request(
                    service_headers=service_headers,
                    restrict_custom_destination=restrict_destination,
                )
                if run.arguments.environment == "local"
                else run.managed_start_benchmark_request(
                    service_headers=service_headers,
                    restrict_custom_destination=restrict_destination,
                )
            )
            _persist_dispatch_payload(
                session,
                dispatch,
                _process_benchmark_kwargs(run, request, tasks.task_ids),
                request.contract,
                telemetry_context,
                payload_key,
            )
            repository.save(*(RunAccessKey(key_id=key.key_id, benchmark_id=run.id) for key in issued_keys))
            repository.save(*issued_cost_report_tokens(run.id, service_headers))
            session.commit()
        except ReleaseControlError as exc:
            session.rollback()
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except Exception:
            session.rollback()
            raise
        return _admission_result(dispatch, tasks.task_ids)


async def _service_regrade(
    source: RegradeSource,
    request: RegradeBenchmarkRequest,
    http_request: Request,
    issued_keys: IssuedKeys,
    run_starter: RequestIdentity,
) -> tuple[Benchmark, dict[str, str]]:
    org, arguments = run_starter.org, source.run.arguments
    if source.run.custom_benchmark_service is not None:
        await _authorize_custom_benchmark_destination_async(source.run.custom_benchmark_service, org)
    destination = classify_benchmark_service_destination(source.run.name, source.run.custom_benchmark_service)
    validate_provider_destination(arguments, destination, org.name)
    _reject_docker_with_hosted_service(arguments.sandbox_provider, destination)
    run_key = await run_service_key(http_request, org, destination, request.service_headers, issued_keys)
    service_headers = forward_tracker_api_key(request.service_headers, run_key, destination=destination)
    service_headers = with_cost_report_token(service_headers)
    benchmark_url = source.run.custom_benchmark_service or create_benchmark_service_url(source.run.name)
    pin_public_ips = bool(source.run.custom_benchmark_service) and should_restrict_custom_destination(
        org.name, auth_required=AUTH_REQUIRED
    )
    service = create_benchmark_service_client(
        benchmark_url,
        service_headers,
        None,
        sandbox_provider=arguments.sandbox_provider,
        pin_public_ips=pin_public_ips,
    )
    try:
        await _wake_hosted_service(source.run.name, source.run.custom_benchmark_service, service)
        resolved_dataset = await _resolve_dataset_version(
            service, source.run.name, request.dataset, request.dataset_version
        )
        dataset = resolved_dataset.dataset if resolved_dataset is not None else request.dataset
        dataset_version = resolved_dataset.version if resolved_dataset is not None else None
        if dataset_version is not None:
            await service.close()
            service = create_benchmark_service_client(
                benchmark_url,
                service_headers,
                dataset_version,
                sandbox_provider=arguments.sandbox_provider,
                pin_public_ips=pin_public_ips,
            )
        verified = await service.verify_task_ids(task_ids=source.tasks.task_ids, slice_str=None, dataset=dataset)
    except BenchmarkServiceUnauthenticatedError:
        raise
    except (BenchmarkServiceError, httpx.HTTPError, ValueError) as exc:
        raise _verify_task_ids_failure(source.run.name, exc) from exc
    finally:
        await service.close()
    missing = sorted(set(source.tasks.task_ids) - set(verified.task_ids))
    if missing:
        raise HTTPException(status_code=400, detail=f"Dataset {dataset} has no tasks {', '.join(missing)}")
    run = regrade_run(
        source.run,
        source.tasks,
        run_starter,
        dataset=dataset,
        dataset_version=dataset_version,
        concurrency=request.concurrency,
    )
    return run, service_headers


async def _dataset_regrade(
    source: RegradeSource, request: RegradeBenchmarkRequest, run_starter: RequestIdentity, bind: Engine | Connection
) -> Benchmark:
    if request.service_headers:
        raise HTTPException(status_code=400, detail="A dataset run can't set benchmark service headers")
    benchmark, _, rest = request.dataset.partition("/")
    name, at, ref = rest.partition("@")
    if not benchmark or not name or (at and not ref) or (ref and request.dataset_version):
        raise HTTPException(
            status_code=400,
            detail="Name the dataset as BENCHMARK/DATASET, with its version after @ or in dataset_version",
        )
    target = await _resolve_hosted_dataset(
        HostedDataset(benchmark=benchmark, dataset=name, ref=request.dataset_version or ref or "latest"),
        bind,
        run_starter.org.id,
    )
    available = await dataset_tasks(bind, target)
    missing = [task_id for task_id in source.tasks.task_ids if task_id not in available]
    if missing:
        raise HTTPException(status_code=400, detail=f"Tasks not found in the dataset: {', '.join(missing)}")
    return regrade_run(source.run, source.tasks, run_starter, concurrency=request.concurrency, dataset_ref=target)


@app.post(
    "/regrade-benchmark/{benchmark_id}",
    description=(
        "Regrade a finished or errored run's saved task states into a new run on another dataset.\n"
        "\n"
        "The source run, its tasks and its evaluation stay unchanged. Tasks without saved evaluation state are skipped and listed on the new run.\n"
        "\n"
        "A dataset run's graded tasks are graded again from their saved artifacts in a fresh separate verifier."
    ),
)
async def regrade_benchmark(
    benchmark_id: TrackedBenchmarkId,
    http_request: Request,
    request: RegradeBenchmarkRequest,
    issued_keys: IssuedKeys,
    session: Session = Depends(get_session),
    run_starter: RequestIdentity = Depends(get_current_runner),
) -> RegradeBenchmarkResponse:
    org, bind = run_starter.org, session.get_bind()
    try:
        validate_service_headers(request.service_headers)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    session.close()
    source = await asyncio.to_thread(_prepare_regrade, bind, org, benchmark_id)
    arguments = source.run.arguments
    _require_recovery_concurrency(arguments.concurrency, request.concurrency)
    resolved_properties: AWSResources | None = None
    if isinstance(arguments.properties, LocalResources):
        if local_config.resources is None:
            raise HTTPException(status_code=400, detail="Server has no local configuration")
    else:
        resolved_properties = resolve_start_aws_runtime(org).resources
    if source.dataset_ref is None:
        run, service_headers = await _service_regrade(source, request, http_request, issued_keys, run_starter)
    else:
        run, service_headers = await _dataset_regrade(source, request, run_starter, bind), {}
    if resolved_properties is not None:
        run.arguments = run.arguments.model_copy(update={"properties": resolved_properties})
    if not reads_secrets_file(run.arguments.properties):
        prospective_request = run.managed_start_benchmark_request(service_headers=service_headers)
        if prospective_request.environment == "aws":
            try:
                validate_managed_execution_request(prospective_request)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

        def _list_regrade_provider_secrets() -> tuple[str, ...]:
            with Session(bind) as provider_session:
                return tuple(ProviderSecretRepository(provider_session).list_all(org.id).values())

        regrade_provider_secrets = await asyncio.to_thread(_list_regrade_provider_secrets)
        _ = _authorize_secret_names(
            prospective_request,
            org,
            provider_secret_names=regrade_provider_secrets,
            allowed_gateway_secrets=_allowed_gateway_secrets(run.arguments.selected_project_gateway_secret_ref),
        )
    try:
        await validate_regrade(
            run,
            await get_run_runtime(run, org),
            org,
            await dataset_tasks(bind, run.arguments.dataset_ref)
            if isinstance(run.arguments.dataset_ref, HostedDataset)
            else None,
        )
    except InvalidTaskError as error:
        ref = run.arguments.dataset_ref
        dataset = f"{ref.benchmark}/{ref.dataset}@{ref.ref}" if isinstance(ref, HostedDataset) else request.dataset
        raise HTTPException(
            status_code=400,
            detail=f"Valkyrie cannot regrade dataset '{dataset}': {error}. Run `valkyrie run start` instead.",
        ) from None
    commit_task = asyncio.create_task(
        asyncio.to_thread(
            _commit_regrade,
            bind,
            org,
            source.run.id,
            run.model_dump_json(),
            service_headers,
            source.tasks,
            uuid4(),
            _executor_telemetry_context(),
            issued_keys,
            run.arguments.dataset_ref,
        )
    )
    try:
        result, cancellation = await _await_before_cancellation(commit_task)
    except _TaskFailedAfterCancellation as failure:
        raise failure.cancellation from failure.task_error
    cancellation = await _enqueue_executor_dispatch(
        ExecutorDispatch.model_validate(json.loads(result.dispatch_json)),
        session=session,
        verified_task_ids=list(result.verified_task_ids),
        cancellation=cancellation,
    )
    if cancellation is not None:
        raise cancellation
    return RegradeBenchmarkResponse(
        benchmark_id=run.id,
        regraded_from_run_id=source.run.id,
        task_ids=source.tasks.task_ids,
        skipped_task_ids=source.tasks.skipped_task_ids,
    )


def _linked_project(projects: ProjectRepository, run_id: UUID) -> Project | None:
    project = projects.get_for_run(run_id, strict=True)
    if project is not None:
        project = projects.get_for_link(project.org_id, project.id)
        reject_archived_project(project)
    return project


def _rebind_recovery_gateway(
    benchmark: Benchmark, projects: ProjectRepository, preparation: RecoveryPreparation
) -> None:
    prepared, secrets = preparation.gateway_project, preparation.project_gateway_secrets
    if prepared is None or secrets is None:
        return
    project = _linked_project(projects, benchmark.id)
    if project is None or project.id != prepared.id:
        raise HTTPException(status_code=409, detail="Run changed project during recovery; retry the request.")
    arguments = benchmark.arguments
    previous = preparation.budget_binding
    binding = benchmark.model_budget_binding
    if binding is not None and previous is not None and previous.managed:
        binding = binding.model_copy(
            update={
                "model_key": previous.model_key,
                "gateway_minter_id": preparation.project_gateway_minter_id
                or (
                    previous.gateway_minter_id
                    if arguments.selected_project_gateway_secret_ref == secrets[MODEL_GATEWAY_API_KEY]
                    else None
                ),
            }
        )
    elif binding is not None and any(arguments.contract.secrets.get(name) != ref for name, ref in secrets.items()):
        binding = binding.model_copy(update={"model_key": None, "gateway_minter_id": None})
    benchmark.arguments = arguments.model_copy(
        update={
            "contract": arguments.contract.model_copy(update={"secrets": arguments.contract.secrets | secrets}),
            "selected_project_gateway_secret_ref": secrets[MODEL_GATEWAY_API_KEY],
        }
    )
    benchmark.model_budget_binding = binding


def _apply_recovery(
    benchmark_id: UUID,
    issued_keys: Sequence[IssuedRunKey],
    retry: bool,
    retry_mode: RetryMode,
    concurrency: int | None,
    task_ids: list[str],
    service_headers: dict[str, str],
    secrets: dict[str, str],
    benchmark_url: str | None,
    lambda_function: str | None,
    session: Session,
    org: Org,
    preparation: RecoveryPreparation,
    verified_task_ids: list[str],
    telemetry_context: ExecutorTelemetryContext,
    *,
    force: bool = False,
    update_agent: bool = False,
) -> AdmissionResult | None:
    projects = ProjectRepository(session)
    current_project = _linked_project(projects, benchmark_id)
    get_executor_admission(session, for_update=True)
    benchmark_row = assert_org(BenchmarkRepository(session).get(org.id, benchmark_id), org)
    _validate_run_sandbox_provider(benchmark_row.arguments, org)
    protect_project_gateway = (
        not reads_secrets_file(preparation.properties)
        and (
            MODEL_GATEWAY_API_KEY in secrets
            or MODEL_GATEWAY_URL in secrets
            or preparation.replacement_contract is not None
        )
        and _uses_project_gateway_key(current_project, org, benchmark_row.arguments.model_keys)
    )
    if protect_project_gateway and not reads_secrets_file(benchmark_row.arguments.properties):
        secrets = {
            env_name: name
            for env_name, name in secrets.items()
            if env_name not in {MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL}
        }
    secrets = {env_name: _resolve_secret_name(name, org) for env_name, name in secrets.items()}

    if benchmark_row.status == BenchmarkStatus.STOPPING:
        raise HTTPException(
            status_code=400,
            detail=f"Run {benchmark_id} is in the {benchmark_row.status.value} state. Cannot continue a run that is stopping.",
        )

    if update_agent and benchmark_row.status == BenchmarkStatus.IN_PROGRESS:
        raise HTTPException(status_code=409, detail=_UPDATE_AGENT_IN_PROGRESS)

    if benchmark_row.status == BenchmarkStatus.IN_PROGRESS and not retry and secrets:
        raise HTTPException(
            status_code=409,
            detail="Secret overrides require retry=true while a run is in progress.",
        )

    if benchmark_url is not None:
        try:
            benchmark_url = validate_service_url_syntax(benchmark_url)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    effective_benchmark_url = benchmark_url if benchmark_url is not None else benchmark_row.custom_benchmark_service
    if effective_benchmark_url is not None:
        _authorize_saved_service(benchmark_row, effective_benchmark_url, org)

    queued_running_recovery = (
        benchmark_row.status == BenchmarkStatus.IN_PROGRESS
        and not retry
        and concurrency is None
        and benchmark_row.arguments.queue_pool_id is not None
    )
    recovery_tasks: tuple[Task, ...] | None = None
    if (
        preparation.state is None
        and benchmark_row.status == BenchmarkStatus.IN_PROGRESS
        and not retry
        and concurrency is None
        and not queued_running_recovery
    ):
        if secrets or benchmark_url is not None or lambda_function is not None:
            update_benchmark_resume_arguments(
                benchmark_id,
                session,
                org,
                secrets=secrets,
                concurrency=None,
                benchmark_url=benchmark_url,
                lambda_function=lambda_function,
            )
            session.commit()
        return None

    if concurrency is not None and concurrency < 1:
        raise HTTPException(status_code=400, detail="Concurrency must be greater than 0.")

    if (
        preparation.state is None
        and benchmark_row.status == BenchmarkStatus.IN_PROGRESS
        and not retry
        and concurrency is not None
    ):
        _update_benchmark_concurrency(benchmark_id, concurrency, session, org)
        if secrets or benchmark_url is not None or lambda_function is not None:
            update_benchmark_resume_arguments(
                benchmark_id,
                session,
                org,
                secrets=secrets,
                concurrency=None,
                benchmark_url=benchmark_url,
                lambda_function=lambda_function,
            )
            session.commit()
        return None

    session.rollback()
    dispatch_id = uuid4()
    payload_key = generate_payload_key(dispatch_id)
    pre_action_status: BenchmarkStatus | None = None
    try:
        with session.no_autoflush:
            lock_executor_admission(session)
        benchmark_row = fetch_benchmark_row(benchmark_id, session, org, for_update=True)
        effective_benchmark_url = benchmark_url if benchmark_url is not None else benchmark_row.custom_benchmark_service
        if effective_benchmark_url is not None:
            _authorize_saved_service(benchmark_row, effective_benchmark_url, org)
        if benchmark_row.status == BenchmarkStatus.STOPPING:
            raise HTTPException(
                status_code=400,
                detail=f"Run {benchmark_id} is in the {benchmark_row.status.value} state. Cannot continue a run that is stopping.",
            )
        pre_action_status = benchmark_row.status
        if pre_action_status != BenchmarkStatus.IN_PROGRESS:
            _ensure_run_capacity(session, org.id, benchmark_row.id)

        try:
            current_state = prepare_retry_state(
                benchmark_row,
                session,
                retry,
                task_ids,
                org,
                force=force,
                queued_recovery=preparation.queued_recovery,
                for_update=True,
            )
        except TrackerServiceError as exc:
            raise HTTPException(
                status_code=409, detail="Run changed during task verification; retry the request."
            ) from exc
        needs_agent = current_state.needs_agent(retry_mode, queued_recovery=preparation.queued_recovery)
        if (
            preparation.state is None
            or current_state != preparation.state
            or (
                needs_agent
                and not preparation.state.needs_agent(retry_mode, queued_recovery=preparation.queued_recovery)
            )
            or (
                preparation.contract is not None
                and benchmark_row.arguments.contract.model_dump(exclude={"secrets"})
                != preparation.contract.model_dump(exclude={"secrets"})
            )
        ):
            raise HTTPException(status_code=409, detail="Run changed during task verification; retry the request.")
        if not preparation.queued_recovery and set(verified_task_ids) != set(current_state.task_ids):
            raise HTTPException(status_code=502, detail="Failed to verify exactly the selected recovery tasks")
        if queued_running_recovery and pre_action_status == BenchmarkStatus.IN_PROGRESS:
            scheduler_rows = current_state.locked_tasks
            if any(
                task_row.status == TaskStatus.IN_PROGRESS
                or (task_row.status == TaskStatus.EVALUATING and task_row.eval_resume_state is None)
                for task_row in scheduler_rows
            ):
                raise HTTPException(
                    status_code=409,
                    detail="Run has active tasks that cannot be resumed safely; stop the run before resuming",
                )
            recovery_tasks = tuple(
                task for task in scheduler_rows if task.task_id not in current_state.held_build_task_ids
            )
            verified_task_ids = [task.task_id for task in recovery_tasks]

        if not reads_secrets_file(benchmark_row.arguments.properties):
            prospective_request = benchmark_row.managed_start_benchmark_request(
                service_headers=service_headers,
                concurrency=concurrency,
            )
            if preparation.replacement_contract is not None:
                prospective_request = prospective_request.model_copy(
                    update={"contract": preparation.replacement_contract}
                )
            if secrets:
                prospective_contract = prospective_request.contract.model_copy(
                    update={"secrets": {**prospective_request.contract.secrets, **secrets}}
                )
                prospective_request = prospective_request.model_copy(update={"contract": prospective_contract})
            if prospective_request.environment == "aws":
                try:
                    validate_managed_execution_request(prospective_request)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from exc
            recovery_provider_secrets = tuple(ProviderSecretRepository(session).list_all(org.id).values())
            authorized_request = _authorize_secret_names(
                prospective_request,
                org,
                provider_secret_names=recovery_provider_secrets,
                allowed_gateway_secrets=_allowed_gateway_secrets(
                    benchmark_row.arguments.selected_project_gateway_secret_ref
                ),
            )
            if preparation.replacement_contract is not None:
                preparation = replace(preparation, replacement_contract=authorized_request.contract)

        if preparation.artifact_store is not None:
            if pre_action_status == BenchmarkStatus.IN_PROGRESS:
                raise HTTPException(status_code=409, detail="Stop a versioned run before admitting recovery")
            if preparation.retained_outputs is None:
                raise RuntimeError("Recovery requires retained prior outputs")
            attempts = list(benchmark_row.arguments.agent_attempts)
            if not attempts:
                previous_contract = benchmark_row.arguments.contract
                attempts.append(
                    AgentExecutionAttempt(
                        agent_release=None,
                        model=previous_contract.model or previous_contract.kwargs.get("model"),
                        effective_configuration={
                            key: value for key, value in previous_contract.kwargs.items() if key != "model"
                        },
                        task_ids=list(BenchmarkRepository(session).task_ids(org.id, benchmark_id)),
                    )
                )
            if attempts:
                attempts[-1] = attempts[-1].model_copy(
                    update={
                        "retained_outputs": preparation.retained_outputs,
                        "results": benchmark_row.fetch_evaluation_results(session),
                        "final_evaluation": benchmark_row.final_evaluation.model_dump(mode="json")
                        if benchmark_row.final_evaluation is not None
                        else None,
                    }
                )
                benchmark_row.arguments = benchmark_row.arguments.model_copy(update={"agent_attempts": attempts})

        if preparation.replacement_contract is not None:
            all_task_ids = BenchmarkRepository(session).task_ids(org.id, benchmark_id)
            if set(verified_task_ids) != all_task_ids:
                raise HTTPException(
                    status_code=400, detail="An agent update requires from-scratch recovery of every task"
                )
            if pre_action_status == BenchmarkStatus.IN_PROGRESS:
                raise HTTPException(status_code=409, detail=_UPDATE_AGENT_IN_PROGRESS)
            replacement_contract = preparation.replacement_contract
            if protect_project_gateway and not reads_secrets_file(benchmark_row.arguments.properties):
                replacement_secrets = dict(replacement_contract.secrets)
                for name in (MODEL_GATEWAY_URL, MODEL_GATEWAY_API_KEY):
                    replacement_secrets.pop(name, None)
                    if name in benchmark_row.arguments.contract.secrets:
                        replacement_secrets[name] = benchmark_row.arguments.contract.secrets[name]
                replacement_contract = replacement_contract.model_copy(update={"secrets": replacement_secrets})
            benchmark_row.arguments = benchmark_row.arguments.model_copy(update={"contract": replacement_contract})

        if recovery_tasks is not None or retry_mode == RetryMode.AUTO:
            evaluation_candidates = BenchmarkRepository(session).lock_tasks(
                org.id,
                benchmark_row.id,
                task_ids=verified_task_ids,
                statuses=[TaskStatus.EVALUATING],
            )
            for task in evaluation_candidates:
                if task.eval_resume_state is None or task.evaluation_phase_token is None:
                    continue
                if BenchmarkRepository(session).has_active_evaluation_owner(task.evaluation_phase_dispatch_id):
                    raise HTTPException(
                        status_code=409,
                        detail="Run has an evaluation that is already owned by an active executor",
                    )

        if recovery_tasks is None:
            verified_task_ids = reset_to_in_progress_status(
                benchmark_row=benchmark_row,
                session=session,
                current_state=current_state,
                retry_mode=retry_mode,
                org=org,
                verified_task_ids=verified_task_ids,
            )

        if update_agent or preparation.replacement_contract is not None:
            refresh_workload_binding(benchmark_row, gateway_credentials_changed=False)

        if (
            pre_action_status == BenchmarkStatus.IN_PROGRESS
            and not verified_task_ids
            and (recovery_tasks is None or current_state.held_build_task_ids)
        ):
            if secrets or concurrency is not None or benchmark_url is not None or lambda_function is not None:
                update_benchmark_resume_arguments(
                    benchmark_id,
                    session,
                    org,
                    secrets=secrets,
                    concurrency=concurrency,
                    benchmark_url=benchmark_url,
                    lambda_function=lambda_function,
                )
                session.commit()
            else:
                session.rollback()
            return None

        resumable_evaluations = [
            task
            for task in BenchmarkRepository(session).lock_tasks(
                org.id, benchmark_row.id, task_ids=verified_task_ids, statuses=[TaskStatus.EVALUATING]
            )
            if task.eval_resume_state is not None
        ]
        for task in resumable_evaluations:
            if not SchedulerRepository(session).try_task_evaluation_transaction_lock(task.id):
                raise HTTPException(
                    status_code=409,
                    detail="Run has an evaluation that is already owned by an active executor",
                )

        if secrets or concurrency is not None or benchmark_url is not None or lambda_function is not None:
            benchmark_row = update_benchmark_resume_arguments(
                benchmark_id,
                session,
                org,
                secrets=secrets,
                concurrency=concurrency,
                benchmark_url=benchmark_url,
                lambda_function=lambda_function,
            )

        _rebind_recovery_gateway(benchmark_row, projects, preparation)
        restrict_destination = should_restrict_custom_destination(org.name, auth_required=AUTH_REQUIRED)
        if benchmark_row.arguments.environment == "local":
            resume_request = benchmark_row.local_start_benchmark_request(
                service_headers=service_headers,
                restrict_custom_destination=restrict_destination,
            )
        else:
            if benchmark_row.arguments.properties is None:
                if preparation.resolved_properties is None:
                    raise TrackerServiceError("Managed recovery has no resolved AWS resources")
                benchmark_row.arguments = benchmark_row.arguments.model_copy(
                    update={"properties": preparation.resolved_properties}
                )

            resume_request = benchmark_row.managed_start_benchmark_request(
                service_headers=service_headers,
                restrict_custom_destination=restrict_destination,
            )
        if recovery_tasks is not None:
            handoff_queued_attempts(session, benchmark_row, recovery_tasks)
        dispatch_kind = ExecutorDispatchKind.RETRY if retry else ExecutorDispatchKind.RESUME
        executor_dispatch = admit_recovery_dispatch(
            session,
            benchmark=benchmark_row,
            pre_action_status=pre_action_status,
            dispatch_id=dispatch_id,
            kind=dispatch_kind,
            task_ids=verified_task_ids,
        )
        if resumable_evaluations:
            transferred = BenchmarkRepository(session).restart_evaluations(
                [task.id for task in resumable_evaluations], executor_dispatch
            )
            if transferred != len(resumable_evaluations):
                raise TrackerServiceError("Recovery evaluation ownership changed before dispatch admission")
        executor_payload = _process_benchmark_kwargs(benchmark_row, resume_request, verified_task_ids)
        _persist_dispatch_payload(
            session, executor_dispatch, executor_payload, resume_request.contract, telemetry_context, payload_key
        )
        BenchmarkRepository(session).save(
            *(RunAccessKey(key_id=key.key_id, benchmark_id=benchmark_row.id) for key in issued_keys)
        )
        BenchmarkRepository(session).save(*issued_cost_report_tokens(benchmark_row.id, resume_request.service_headers))
        session.commit()
    except ReleaseControlError as exc:
        session.rollback()
        status_code = (
            503
            if isinstance(exc, MaintenanceModeError)
            else (409 if pre_action_status == BenchmarkStatus.IN_PROGRESS else 503)
        )
        raise HTTPException(status_code=status_code, detail=str(exc)) from exc
    except Exception:
        session.rollback()
        raise

    return _admission_result(executor_dispatch, verified_task_ids)


LAUNCH_CONFLICT: dict[int | str, dict[str, Any]] = {
    409: {
        "model": ErrorMessage,
        "description": "The launch ID belongs to a different request, or the group is archived or in another project.",
    }
}
_GROUP_FAN_OUT = 4
_Result = TypeVar("_Result")


def _open_launch(
    session: Session,
    request: RunGroupLaunchRequest,
    starter: RequestIdentity,
    group: RunGroup,
    project: str | None,
    *,
    adding: bool,
) -> tuple[RunGroup, list[LaunchCell]]:
    groups = RunGroupRepository(session)
    launch = groups.launch(starter.org.id, request.launch_id)
    launch_request = request.replay(launch.request_digest) if launch is not None else request
    cells = _launch_cells(request if launch_request is None else launch_request, project)
    if launch is None:
        try:
            groups.save(
                group,
                RunLaunch(
                    id=request.launch_id,
                    org_id=starter.org.id,
                    group_id=group.id,
                    request_digest=request.digest,
                    created_by_email=starter.email,
                ),
            )
            session.commit()
        except IntegrityError as error:
            session.rollback()
            raise HTTPException(status_code=409, detail="This launch is already being started") from error
        return group, cells
    if launch_request is None or (adding and launch.group_id != group.id):
        raise HTTPException(status_code=409, detail=f"Launch {request.launch_id} was used for a different request")
    existing = groups.get(starter.org.id, launch.group_id)
    assert existing is not None
    if existing.archived_at is not None:
        raise HTTPException(status_code=409, detail=f"Run group {existing.id} is archived")
    return existing, cells


def _launch_cells(request: RunGroupLaunchRequest, project: str | None) -> list[LaunchCell]:
    try:
        return request.cells(project)
    except ValidationError as error:
        raise HTTPException(
            status_code=422, detail=json.loads(error.json(include_url=False, include_input=False))
        ) from error


async def _with_own_keys(
    issued_keys: list[IssuedRunKey], act: Callable[[list[IssuedRunKey]], Awaitable[_Result]]
) -> _Result:
    own: list[IssuedRunKey] = []
    try:
        return await act(own)
    finally:
        issued_keys.extend(own)


async def _launch(
    http_request: Request,
    request: RunGroupLaunchRequest,
    issued_keys: list[IssuedRunKey],
    bind: Engine | Connection,
    starter: RequestIdentity,
    group: RunGroup,
    cells: list[LaunchCell],
) -> RunGroupLaunchResponse:
    with Session(bind) as session:
        existing = RunGroupRepository(session).run_variants(starter.org.id, [cell.run_id for cell in cells])
    gate = asyncio.Semaphore(_GROUP_FAN_OUT)

    async def start(cell: LaunchCell) -> LaunchedRun:
        launched = LaunchedRun(
            run_id=cell.run_id,
            benchmark_name=cell.benchmark_name,
            model=cell.model,
            trial=cell.trial,
            outcome=LaunchOutcome.EXISTING,
            variant_id=existing.get(cell.run_id),
        )
        if cell.run_id in existing:
            return launched
        async with gate:
            try:
                with Session(bind) as session:
                    started = await _with_own_keys(
                        issued_keys,
                        lambda keys: _start_run(
                            http_request, cell.request, keys, session, starter, RunMembership(cell.run_id, group.id)
                        ),
                    )
            except HTTPException as error:
                if error.status_code == 409 and isinstance(error.detail, dict):
                    return launched
                return launched.model_copy(update={"outcome": LaunchOutcome.FAILED, "error": str(error.detail)})
            except Exception as error:
                logger.exception("Failed to start a run in group %s", group.id)
                return launched.model_copy(update={"outcome": LaunchOutcome.FAILED, "error": str(error)})
        return launched.model_copy(
            update={"outcome": LaunchOutcome.STARTED, "variant_id": started.variant_id, "start": started}
        )

    runs = await asyncio.gather(*(start(cell) for cell in cells))
    with Session(bind) as session:
        summary = await summarize_group(RunGroupRepository(session), group, include_model_spend=False)
    return RunGroupLaunchResponse(group=summary, runs=list(runs))


@app.post(
    "/run-groups",
    description=(
        "Create a named run group and start its first launch of runs, one per benchmark, model and repeat.\n"
        "\n"
        "Each run reports whether it started, already existed or failed. Replaying a `launch_id` starts only the runs that are missing."
    ),
    responses={**PROJECT_NOT_FOUND, **LAUNCH_CONFLICT},
    dependencies=[audited("run_group.launch")],
)
async def create_run_group(
    http_request: Request,
    request: NewRunGroupRequest,
    issued_keys: IssuedKeys,
    session: Session = Depends(get_session),
    run_starter: RequestIdentity = Depends(get_current_runner),
) -> RunGroupLaunchResponse:
    reject_missing_project(run_starter.org, request.run.project)
    projects = ProjectRepository(session)
    project = (
        await preliminary_projects.get(projects, run_starter.org.id, request.run.project)
        if request.run.project is not None
        else None
    ) or projects.get_or_create_default(run_starter.org.id, run_starter.email)
    group = RunGroup(
        org_id=run_starter.org.id, project_id=project.id, name=request.name, created_by_email=run_starter.email
    )
    group, cells = await asyncio.to_thread(
        _open_launch, session, request, run_starter, group, request.run.project, adding=False
    )
    return await _launch(http_request, request, issued_keys, session.get_bind(), run_starter, group, cells)


@app.post(
    "/run-groups/{group_id}/runs",
    description=(
        "Start another launch of runs in an existing run group, one per benchmark, model and repeat.\n"
        "\n"
        "Runs join the group's project. Replaying a `launch_id` starts only the runs that are missing."
    ),
    responses={**RUN_GROUP_NOT_FOUND, **LAUNCH_CONFLICT},
    dependencies=[audited("run_group.add_runs")],
)
async def add_run_group_runs(
    group_id: UUID,
    http_request: Request,
    request: RunGroupLaunchRequest,
    issued_keys: IssuedKeys,
    session: Session = Depends(get_session),
    run_starter: RequestIdentity = Depends(get_current_runner),
) -> RunGroupLaunchResponse:
    group = find_group(RunGroupRepository(session), run_starter.org.id, group_id)
    if group.archived_at is not None:
        raise HTTPException(status_code=409, detail=f"Run group {group_id} is archived")
    project = ProjectRepository(session).get_by_id(run_starter.org.id, group.project_id)
    if project is None:
        raise HTTPException(status_code=409, detail=f"Run group {group_id} belongs to a deleted project")
    if request.run.project not in (None, project.handle):
        raise HTTPException(status_code=409, detail=f"Run group {group_id} belongs to project '{project.handle}'")
    group, cells = await asyncio.to_thread(
        _open_launch,
        session,
        request,
        run_starter,
        group,
        None if project.handle == DEFAULT_PROJECT_HANDLE else project.handle,
        adding=True,
    )
    return await _launch(http_request, request, issued_keys, session.get_bind(), run_starter, group, cells)


async def _fan_out(
    bind: Engine | Connection,
    org: Org,
    group_id: UUID,
    targets: Callable[[RunGroupRepository, UUID], list[UUID]],
    act: Callable[[UUID, Session], Awaitable[object]],
) -> RunGroupActionResponse:
    with Session(bind) as session:
        groups = RunGroupRepository(session)
        run_ids = targets(groups, find_group(groups, org.id, group_id).id)
    gate = asyncio.Semaphore(_GROUP_FAN_OUT)

    async def one(run_id: UUID) -> RunActionResult:
        async with gate:
            try:
                with Session(bind) as session:
                    await act(run_id, session)
            except HTTPException as error:
                return RunActionResult(run_id=run_id, ok=False, detail=str(error.detail))
            except Exception as error:
                logger.exception("Group action failed for run %s", run_id)
                return RunActionResult(run_id=run_id, ok=False, detail=str(error))
        return RunActionResult(run_id=run_id, ok=True)

    return RunGroupActionResponse(runs=list(await asyncio.gather(*(one(run_id) for run_id in run_ids))))


@app.post(
    "/run-groups/{group_id}/stop",
    description="Stop every in-progress run in a run group and return each run's result.",
    responses=RUN_GROUP_NOT_FOUND,
    dependencies=[audited("run_group.stop")],
)
async def stop_run_group(
    group_id: UUID,
    http_request: Request,
    force: bool = Query(default=False),
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> RunGroupActionResponse:
    return await _fan_out(
        session.get_bind(),
        org,
        group_id,
        lambda groups, found: groups.run_ids(
            found, [BenchmarkStatus.IN_PROGRESS, BenchmarkStatus.STOPPING] if force else [BenchmarkStatus.IN_PROGRESS]
        ),
        lambda run_id, run_session: stop_benchmark(run_id, http_request, force, None, None, run_session, org),
    )


async def _retry_or_resume_group(
    group_id: UUID,
    http_request: Request,
    issued_keys: list[IssuedRunKey],
    session: Session,
    org: Org,
    *,
    retry: bool,
) -> RunGroupActionResponse:
    return await _fan_out(
        session.get_bind(),
        org,
        group_id,
        (lambda groups, found: groups.retryable_run_ids(found))
        if retry
        else (lambda groups, found: groups.run_ids(found, [BenchmarkStatus.STOPPED])),
        lambda run_id, run_session: _with_own_keys(
            issued_keys,
            lambda keys: retry_or_resume_benchmark(
                run_id,
                http_request,
                keys,
                retry=retry,
                retry_mode=RetryMode.AUTO,
                force=False,
                update_agent=False,
                agent_release=None,
                concurrency=None,
                task_ids=[],
                service_headers={},
                secrets={},
                benchmark_url=None,
                lambda_function=None,
                session=run_session,
                org=org,
            ),
        ),
    )


@app.post(
    "/run-groups/{group_id}/retry",
    dependencies=[audited("run_group.retry"), Depends(get_current_runner)],
    description="Retry the errored tasks of every errored or finished run in a run group and return each run's result.",
    responses=RUN_GROUP_NOT_FOUND,
)
async def retry_run_group(
    group_id: UUID,
    http_request: Request,
    issued_keys: IssuedKeys,
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> RunGroupActionResponse:
    return await _retry_or_resume_group(group_id, http_request, issued_keys, session, org, retry=True)


@app.post(
    "/run-groups/{group_id}/resume",
    dependencies=[audited("run_group.resume"), Depends(get_current_runner)],
    description="Resume every stopped run in a run group and return each run's result.",
    responses=RUN_GROUP_NOT_FOUND,
)
async def resume_run_group(
    group_id: UUID,
    http_request: Request,
    issued_keys: IssuedKeys,
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> RunGroupActionResponse:
    return await _retry_or_resume_group(group_id, http_request, issued_keys, session, org, retry=False)


@app.get(
    "/fetch-benchmarks",
    description="List runs that match the filters, a page at a time.",
    responses=PROJECT_NOT_FOUND,
)
def fetch_benchmarks(
    agent_name: list[str] | None = Query(default=None),
    benchmark_name: list[str] | None = Query(default=None),
    status: list[BenchmarkStatus] | None = Query(default=None),
    started_by: list[str] | None = Query(default=None),
    model: str | None = Query(default=None),
    dataset: str | None = Query(default=None),
    label: str | None = Query(default=None),
    q: str | None = Query(
        default=None,
        max_length=200,
        description="Match runs whose ID, name, dataset, agent, model, starter, label, project or group contains every word.",
    ),
    started_after: datetime | None = Query(default=None),
    started_before: datetime | None = Query(default=None),
    project: str | None = Query(default=None),
    archived: bool | None = Query(
        default=None,
        description="List only archived runs when true and only unarchived runs when false. Unset lists both.",
    ),
    group_id: UUID | None = Query(default=None),
    variant_id: UUID | None = Query(default=None),
    order_by: Order = Query(default=Order.DESC),
    cursor: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0, le=2**63 - 1),
    session: Session = Depends(get_session),
    org: Org = Depends(get_current_org),
) -> FetchBenchmarksResponse:
    text_filters = [
        model,
        dataset,
        label,
        q,
        project,
        *(agent_name or []),
        *(benchmark_name or []),
        *(started_by or []),
    ]
    if any("\x00" in value for value in text_filters if value is not None):
        raise HTTPException(status_code=400, detail="Filters must not contain NUL characters")

    request = FetchBenchmarksRequest(
        agent_name=agent_name,
        benchmark_name=benchmark_name,
        status=status,
        started_by=started_by,
        model=model,
        dataset=dataset,
        label=label,
        q=q,
        started_after=started_after,
        started_before=started_before,
        project=project,
        archived=archived,
        group_id=group_id,
        variant_id=variant_id,
        order_by=order_by,
        cursor=cursor,
        limit=limit,
        offset=offset,
    )

    try:
        benchmark_rows, total_count, next_cursor = fetch_filtered_benchmark_rows(request, session, org)
    except InvalidCursorError as error:
        raise HTTPException(status_code=400, detail="Invalid cursor") from error

    return FetchBenchmarksResponse(
        benchmarks=build_benchmark_table_rows(benchmark_rows, session, org.id),
        total_count=total_count,
        next_cursor=next_cursor,
    )


@app.get(
    "/fetch-benchmark-metadata/{benchmark_id}",
    description="Return a run's metadata by its ID.",
)
def fetch_benchmark_metadata(
    benchmark_id: TrackedBenchmarkId,
    benchmarks: BenchmarkRepositoryDependency,
    projects: ProjectRepositoryDependency,
    org: Org = Depends(get_current_org),
) -> FetchBenchmarkMetadataResponse:
    benchmark_row = assert_org(benchmarks.get(org.id, benchmark_id), org)
    project = projects.get_for_run(benchmark_row.id)
    metadata = benchmark_row.benchmark_metadata.model_copy(
        update={"project": ProjectResponse.from_row(project) if project is not None else None}
    )
    if benchmark_row.arguments.environment == "local":
        return metadata

    assert not isinstance(benchmark_row.arguments.properties, LocalResources)
    aws_runtime = resolve_run_metadata_aws_runtime(
        properties=benchmark_row.arguments.properties,
        org=_org_context(org),
    )

    return metadata.model_copy(
        update={"storage_bucket": aws_runtime.resources.s3_bucket if aws_runtime is not None else None}
    )


def _safe_output_tar_member(s3_key: str, benchmark_prefix: str) -> str | None:
    if not s3_key.startswith(benchmark_prefix):
        return None

    relative_path = s3_key[len(benchmark_prefix) :]
    parts = relative_path.split("/")
    if (
        not relative_path
        or "\x00" in relative_path
        or "\\" in relative_path
        or any(part in {"", ".", ".."} for part in parts)
        or (len(parts[0]) >= 2 and parts[0][1] == ":")
    ):
        return None

    return relative_path


async def _output_objects(
    benchmark_prefix: str,
    task_ids: list[str] | None,
    reader: ObjectReader,
    benchmark_id: TrackedBenchmarkId,
    include_zip_outputs: bool = True,
) -> AsyncIterator[StoredObject]:
    prefixes = [f"{benchmark_prefix}{task_id}/" for task_id in task_ids] if task_ids else [benchmark_prefix]
    for prefix in prefixes:
        tarballs: set[str] = set()
        zips_waiting_for_tarball: dict[str, StoredObject] = {}
        async for stored_object in reader.list_objects(prefix):
            key = stored_object.key
            if key.startswith(f"{benchmark_prefix}agent-attempts/"):
                continue
            if _safe_output_tar_member(key, benchmark_prefix) is None:
                logger.warning("Skipping unsafe output archive member for benchmark %s", benchmark_id)
                continue
            if not include_zip_outputs:
                if key.endswith(f"/{AGENT_OUTPUT}"):
                    tarballs.add(key)
                    zips_waiting_for_tarball.pop(key, None)
                elif key.endswith(f"/{AGENT_OUTPUT_ZIP}"):
                    tarball = key.removesuffix(AGENT_OUTPUT_ZIP) + AGENT_OUTPUT
                    if tarball not in tarballs:
                        zips_waiting_for_tarball[tarball] = stored_object
                    continue
            yield stored_object
        for stored_object in zips_waiting_for_tarball.values():
            yield stored_object


async def _output_reader(runtime: RunRuntimeDependency) -> AsyncGenerator[ObjectReader]:
    async with runtime.objects.read_session() as reader:
        yield reader


async def _tar_output_stream(
    first: StoredObject, remaining: AsyncIterator[StoredObject], prefix: str, reader: ObjectReader
) -> AsyncGenerator[bytes]:
    async def objects() -> AsyncIterator[StoredObject]:
        yield first
        async for item in remaining:
            yield item

    async for item in objects():
        async with aclosing(reader.get_stream(item.key)) as stream:
            try:
                chunk = await anext(stream, None)
            except (FileNotFoundError, S3Error) as error:
                logger.warning("Failed to download %s: %s", item.key, error)
                continue
            member = tarfile.TarInfo(item.key.removeprefix(prefix))
            member.size = item.size
            yield member.tobuf()
            left = item.size
            while chunk is not None:
                left -= len(chunk)
                if left < 0:
                    raise TrackerServiceError("Output grew during download")
                yield chunk
                chunk = await anext(stream, None)
            if left:
                raise TrackerServiceError("Output shrank during download")
            if padding := -item.size % tarfile.BLOCKSIZE:
                yield bytes(padding)
    yield bytes(2 * tarfile.BLOCKSIZE)


@app.get(
    "/fetch-run-outputs/{benchmark_id}",
    response_model=None,
    description="Stream a run's outputs as a tar file.",
)
async def fetch_run_outputs(
    benchmark_id: TrackedBenchmarkId,
    reader: ObjectReader = Depends(_output_reader),
    task_ids: list[str] | None = Query(default=None),
    include_zip_outputs: bool = Query(
        default=True,
        description="Include each task's and step's `agent_output.zip`. Pass `false` to stream only the tarball copy.",
    ),
) -> StreamingResponse:
    benchmark_prefix = benchmark_artifact_prefix(str(benchmark_id))
    objects = _output_objects(benchmark_prefix, task_ids, reader, benchmark_id, include_zip_outputs)
    first = await anext(objects, None)
    if first is None:
        raise HTTPException(status_code=404, detail=f"No outputs found for run '{benchmark_id}'")

    return StreamingResponse(
        _tar_output_stream(first, objects, benchmark_prefix, reader),
        media_type="application/x-tar",
        headers={"Content-Disposition": f"attachment; filename=benchmark_{benchmark_id}_outputs.tar"},
    )
