import asyncio
import hmac
import logging
import os
import time
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import cache
from typing import Annotated, Any, Literal
from uuid import UUID, uuid4

import boto3
import httpx
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, ConnectionError, HTTPClientError, SSLError
from fastapi import BackgroundTasks, Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import ColumnElement, Engine, Nullable, Select, delete, exists, func, literal, select, text, update
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import InstrumentedAttribute, Session

from projects import models
from projects.budget_sweep import SPEND_ERRORS, BudgetSweep
from projects.cost import router as cost_router
from projects.cost import run_budget_router
from projects.database import database_reachable, engine
from projects.gateway import (
    TIMEOUT_SECONDS,
    GatewayClient,
    KeyRequestStatus,
    KeyStatus,
    SecretStore,
    VerifierOutcome,
    gateway,
    gateway_project_environment,
    gateway_serves_project_environment,
    new_secret,
    projects_own_keys,
    push_budgets,
    registry_gateway,
    secret_name,
    set_project_archived,
    tracker_copy_name,
    verifier,
)
from projects.key_sync import push_key_changes, queue_key_change
from projects.models import (
    LIVE,
    LIVE_PERSONAL_KEY,
    OPEN_KEY_REQUEST,
    GatewayKeyOperation,
    LimitRequestStatus,
    ManagedKeyLimit,
    Project,
    ProjectKey,
    ProjectKeyKind,
    ProjectKeyRequest,
    ProjectKeyStatus,
    ProjectLimit,
    ProjectLimitRequest,
    RawKeyLink,
    Service,
)
from projects.schemas import (
    Archive,
    CatalogProject,
    GatewayKey,
    GatewayKeySecret,
    GatewayLimitPeriod,
    GatewayRequest,
    KeyApproval,
    KeyRequestRecord,
    KeyRevision,
    LimitDecision,
    LimitInput,
    LimitRecord,
    LimitRequestInput,
    LimitRequestRecord,
    LimitedProject,
    ListedProjectKey,
    ManagedKeyCap,
    ModelsResponse,
    OwnerInOrg,
    OwnerRevision,
    OwnerSweep,
    PersonalKeyOwner,
    PersonalKeyRequest,
    OrgLimit,
    OrgLimits,
    ProjectCatalog,
    ProjectChanges,
    ProjectCopy,
    ProjectDirectoryAllowance,
    ProjectDirectoryEntry,
    ProjectDirectoryResponse,
    ProjectKeyRecord,
    ProjectKeySecret,
    ProjectKeysRecord,
    ProjectRecord,
    ProjectResponse,
    ProjectsResponse,
    QueuedKeyRequest,
    QueuedLimitRequest,
    ServiceInput,
    ServiceKeyRequest,
    ServiceRecord,
    RawKey,
    RawKeyLinkInput,
    RawKeyLinkRecord,
    project_budget_start,
)
from projects.spend_upstreams import SpendUnavailable
from projects.usage_spend import SETTINGS as USAGE_SETTINGS
from projects.usage_spend import (
    BudgetTotal,
    ProjectBudgetSpend,
    read_budget_spend,
    read_budget_total,
    read_budget_totals,
)

logger = logging.getLogger(__name__)
PUSH_INTERVAL_SECONDS = 30
MAX_LIMIT_REQUESTS_PER_ORG = 50
BUDGET_SWEEP_INTERVAL_SECONDS = 300
AUTO_APPROVE_LIMIT_DOLLARS = Decimal(500)
MODEL_CATALOG_TTL_SECONDS = 300.0
_model_catalog_cache: dict[bool, tuple[float, tuple[tuple[str, str | None], ...]]] = {}


def _models_response(entries: tuple[tuple[str, str | None], ...]) -> ModelsResponse:
    return ModelsResponse(
        models=[key for key, _ in entries],
        labels={key: label for key, label in entries if label},
    )


def clear_model_catalog_cache() -> None:
    _model_catalog_cache.clear()


SWEEP_SETTINGS = (
    "MODEL_GATEWAY_URL",
    "MODEL_GATEWAY_PROJECT_AUTH_KEY",
    *USAGE_SETTINGS,
)
KEY_SWEEP_SETTINGS = (*SWEEP_SETTINGS, "VALKYRIE_STAGE")


@cache
def project_service_token() -> str:
    token = os.environ.get("PROJECT_SERVICE_TOKEN", "")
    if not token:
        raise RuntimeError("PROJECT_SERVICE_TOKEN must be set")
    return token


KEY_LIMITS_NOT_ENFORCED = "key limits are not enforced on this stage yet"


def _key_sweep_ready() -> bool:
    return all(os.environ.get(name) for name in KEY_SWEEP_SETTINGS) and gateway_serves_project_environment(
        os.environ["GATEWAY_STAGE"], gateway_project_environment()
    )


def _missing_sweep_settings() -> list[str]:
    return [name for name in SWEEP_SETTINGS if not os.environ.get(name)]


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    sweep = BudgetSweep()
    sweeper = None
    missing = _missing_sweep_settings()
    if missing:
        logger.info("Limit exceeded sweep disabled: missing %s", ", ".join(missing))
    _ = project_service_token()
    if not missing:
        sweeper = asyncio.create_task(
            run_periodic_job(sweep.sweep_limit_exceeded, "Limit exceeded sweep", BUDGET_SWEEP_INTERVAL_SECONDS)
        )
    pushers: list[asyncio.Task[None]] = []
    if not projects_own_keys():
        pushers.append(asyncio.create_task(run_periodic_job(push_budgets, "Gateway budget outbox drain")))
    pushers.append(asyncio.create_task(run_periodic_job(push_key_changes, "Gateway key sync")))
    try:
        yield
    finally:
        for pusher in pushers:
            _ = pusher.cancel()
        if sweeper is not None:
            _ = sweeper.cancel()
            _ = await asyncio.gather(sweeper, return_exceptions=True)
            await asyncio.to_thread(sweep.close)


async def run_periodic_job(job: Callable[[Engine], None], label: str, interval: int = PUSH_INTERVAL_SECONDS) -> None:
    while True:
        try:
            running = asyncio.create_task(asyncio.to_thread(job, engine()))
            try:
                await asyncio.shield(running)
            except asyncio.CancelledError:
                _ = await asyncio.gather(running, return_exceptions=True)
                raise
        except Exception:
            logger.exception("%s failed", label)
        await asyncio.sleep(interval)


app = FastAPI(title="Valkyrie project service", lifespan=lifespan)
logger = logging.getLogger(__name__)
TRANSIENT_AWS_CODES = {"InternalServiceError", "ThrottlingException"}


@app.exception_handler(httpx.HTTPError)
async def gateway_unavailable(_request: Request, error: Exception) -> JSONResponse:
    logger.warning("Gateway call failed: %r", error)
    if (
        isinstance(error, httpx.HTTPStatusError)
        and error.response.status_code != 429
        and error.response.status_code < 500
    ):
        detail = f"Gateway refused the request with HTTP {error.response.status_code}"
        return JSONResponse(status_code=500, content={"detail": detail})
    return JSONResponse(status_code=503, content={"detail": "Gateway unavailable, try again"})


def _secrets_retryable(error: Exception) -> bool:
    if isinstance(error, HTTPClientError | ConnectionError) and not isinstance(error, SSLError):
        return True
    return isinstance(error, ClientError) and error.response.get("Error", {}).get("Code", "") in TRANSIENT_AWS_CODES


@app.exception_handler(BotoCoreError)
@app.exception_handler(ClientError)
async def secrets_failed(_request: Request, error: Exception) -> JSONResponse:
    logger.warning("Secrets Manager call failed: %r", error)
    if _secrets_retryable(error):
        return JSONResponse(status_code=503, content={"detail": "Secrets Manager unavailable, try again"})
    return JSONResponse(status_code=500, content={"detail": "Secrets Manager refused the request"})


def _verify_machine_token(supplied: str, expected: str, *, status_code: int, detail: str) -> None:
    if not hmac.compare_digest(supplied.encode(), expected.encode()):
        raise HTTPException(status_code=status_code, detail=detail)


def machine_caller(authorization: Annotated[str, Header()] = "") -> None:
    _verify_machine_token(
        authorization, f"Bearer {project_service_token()}", status_code=401, detail="Invalid project service token"
    )


@cache
def secret_store() -> SecretStore:
    config = Config(
        connect_timeout=TIMEOUT_SECONDS,
        read_timeout=TIMEOUT_SECONDS,
        retries={"total_max_attempts": 2, "mode": "standard"},
    )
    return SecretStore(boto3.client("secretsmanager", config=config), os.environ["MODEL_GATEWAY_URL"])  # pyright: ignore[reportUnknownMemberType]


def _list(session: Session, org_id: UUID, include_archived: bool, include_deleted: bool = False) -> ProjectsResponse:
    query = select(Project).where(Project.org_id == org_id).order_by(Project.handle)
    if not include_deleted:
        query = query.where(LIVE)
    if not include_archived:
        query = query.where(Project.archived_at.is_(None))
    return ProjectsResponse(projects=[ProjectResponse.model_validate(row) for row in session.scalars(query)])


@app.get(
    "/orgs/{org_id}/projects",
    dependencies=[Depends(machine_caller)],
    description="List an org's projects by handle, in the same body as Tracker's `GET /projects`. "
    "Archived projects are left out unless `include_archived` is true, and deleted ones unless `include_deleted` is.",
)
def list_projects(
    org_id: UUID,
    bound: Annotated[Engine, Depends(engine)],
    include_archived: bool = False,
    include_deleted: bool = False,
) -> ProjectsResponse:
    with Session(bound) as session:
        return _list(session, org_id, include_archived, include_deleted)


@app.get(
    "/models",
    dependencies=[Depends(machine_caller)],
    description="List available Model Gateway model IDs for the current stage. Internal models are included only when `include_internal` is true in `dev`.",
)
def list_models(include_internal: bool = False) -> ModelsResponse:
    allow_internal = include_internal and os.environ.get("VALKYRIE_STAGE", "").strip().lower() == "dev"
    now = time.monotonic()
    cached = _model_catalog_cache.get(allow_internal)
    if cached is not None and cached[0] > now:
        return _models_response(cached[1])
    try:
        models = registry_gateway().available_models(include_internal=allow_internal)
    except (KeyError, SpendUnavailable):
        raise HTTPException(status_code=503, detail="Model catalog is unavailable") from None
    _model_catalog_cache[allow_internal] = (now + MODEL_CATALOG_TTL_SECONDS, models)
    return _models_response(models)


@app.get(
    "/projects",
    dependencies=[Depends(machine_caller)],
    response_model_exclude_unset=True,
    description="List every project in every org by org ID and handle, archived and deleted ones included. "
    "Opt in to available budget spend for nondeleted projects with positive limits.",
)
def project_catalog(bound: Annotated[Engine, Depends(engine)], include_spend: bool = False) -> ProjectCatalog:
    with Session(bound) as session:
        rows = session.execute(
            select(Project, Nullable(ProjectLimit.limit_dollars), ProjectLimit.gateway_started_at)
            .outerjoin(ProjectLimit, ProjectLimit.project_id == Project.id)
            .order_by(Project.org_id, Project.handle, Project.created_at)
        )
        projects = [
            CatalogProject(
                id=project.id,
                org_id=project.org_id,
                handle=project.handle,
                name=project.name,
                spend_type=project.spend_type,
                created_at=project.created_at,
                archived_at=project.archived_at,
                deleted_at=project.deleted_at,
                limit_dollars=limit_dollars,
                budget_started_at=(
                    project_budget_start(project.created_at, gateway_started_at) if limit_dollars is not None else None
                ),
            )
            for project, limit_dollars, gateway_started_at in rows
        ]
    if include_spend:
        scopes = [
            LimitedProject(project.id, project.org_id, project.budget_started_at, project.limit_dollars)
            for project in projects
            if project.deleted_at is None
            and project.budget_started_at is not None
            and project.limit_dollars is not None
            and project.limit_dollars > 0
        ]
        if scopes:
            try:
                totals = read_budget_totals(scopes)
            except SPEND_ERRORS as error:
                raise HTTPException(503, "Project budget spend is unavailable") from error
            for project in projects:
                if project.id in totals:
                    project.spend_usd = totals[project.id].total
    return ProjectCatalog(projects=projects)


def _project(session: Session, org_id: UUID, project_id: UUID, lock: bool = False) -> Project:
    query = select(Project).where(Project.id == project_id, Project.org_id == org_id, LIVE)
    project = session.scalar(query.with_for_update().execution_options(populate_existing=True) if lock else query)
    if project is None:
        raise HTTPException(status_code=404, detail=f"Project '{project_id}' not found")
    return project


def _commit(session: Session, project: Project) -> ProjectRecord:
    try:
        session.commit()
    except IntegrityError as error:
        raise HTTPException(status_code=409, detail="The project's ID, handle or name is taken") from error
    return ProjectRecord.model_validate(project)


@app.post(
    "/orgs/{org_id}/projects",
    status_code=201,
    dependencies=[Depends(machine_caller)],
    description="Create one project with the ID Tracker gave it and return it with its Gateway IDs. "
    "Returns 409 when the ID is taken in any org or the handle or name is taken in this org.",
)
def create_project(org_id: UUID, body: ProjectCopy, bound: Annotated[Engine, Depends(engine)]) -> ProjectRecord:
    with Session(bound) as session:
        project = Project(org_id=org_id, **body.model_dump())
        if project.gateway_key_id is not None and session.get(ProjectKey, project.gateway_key_id) is not None:
            raise HTTPException(status_code=409, detail="The legacy Gateway key is managed by Projects")
        session.add(project)
        return _commit(session, project)


@app.get(
    "/orgs/{org_id}/projects/{project_id}",
    dependencies=[Depends(machine_caller)],
    description="Return one of the org's projects with its Gateway IDs. Returns 404 when the org has no project with that ID.",
)
def get_project(org_id: UUID, project_id: UUID, bound: Annotated[Engine, Depends(engine)]) -> ProjectRecord:
    with Session(bound) as session:
        return ProjectRecord.model_validate(_project(session, org_id, project_id))


@app.put(
    "/orgs/{org_id}/projects/{project_id}",
    dependencies=[Depends(machine_caller)],
    description="Save the metadata Tracker's `PUT /projects/{handle}` changes and return the project. "
    "Returns 404 for an unknown ID and 409 when the name is taken.",
)
def save_project(
    org_id: UUID, project_id: UUID, body: ProjectChanges, bound: Annotated[Engine, Depends(engine)]
) -> ProjectRecord:
    with Session(bound) as session:
        project = _project(session, org_id, project_id)
        for field, value in body.model_dump().items():
            setattr(project, field, value)
        return _commit(session, project)


@app.post(
    "/orgs/{org_id}/projects/{project_id}/archive",
    dependencies=[Depends(machine_caller)],
    description="Archive a project at the time sent unless it is archived already. Turn off its active Gateway keys.",
)
def archive_project(
    org_id: UUID,
    project_id: UUID,
    body: Archive,
    bound: Annotated[Engine, Depends(engine)],
    background: BackgroundTasks,
) -> ProjectRecord:
    with Session(bound) as session:
        project = _project(session, org_id, project_id, lock=True)
        if project.archived_at is None:
            project.archived_at = body.archived_at
            _queue_active_keys(session, project_id, GatewayKeyOperation.ARCHIVE)
        _send_archived(session, project, True)
        result = _commit(session, project)
    background.add_task(push_key_changes, bound, project_id)
    return result


@app.post(
    "/orgs/{org_id}/projects/{project_id}/unarchive",
    dependencies=[Depends(machine_caller)],
    description="Let new runs use an archived project again. Turn its active Gateway keys back on.",
)
def unarchive_project(
    org_id: UUID, project_id: UUID, bound: Annotated[Engine, Depends(engine)], background: BackgroundTasks
) -> ProjectRecord:
    with Session(bound) as session:
        project = _project(session, org_id, project_id, lock=True)
        if project.archived_at is not None:
            project.archived_at = None
            _queue_active_keys(session, project_id, GatewayKeyOperation.ACTIVATE)
        _send_archived(session, project, False)
        result = _commit(session, project)
    background.add_task(push_key_changes, bound, project_id)
    return result


def _queue_active_keys(session: Session, project_id: UUID, operation: GatewayKeyOperation) -> None:
    states = [ProjectKeyStatus.ACTIVE]
    if operation == GatewayKeyOperation.REVOKE:
        states.append(ProjectKeyStatus.PENDING_COLLECTION)
    keys = session.scalars(
        select(ProjectKey).where(ProjectKey.project_id == project_id, ProjectKey.status.in_(states)).with_for_update()
    )
    for key in keys:
        if operation == GatewayKeyOperation.REVOKE:
            _revoke(key)
        elif operation != GatewayKeyOperation.ACTIVATE or key.suspended_at is None:
            queue_key_change(key, operation)


def _send_archived(session: Session, project: Project, archived: bool) -> None:
    if projects_own_keys() or project.gateway_key_id is None:
        return
    stored = (key := session.get(ProjectKey, project.gateway_key_id)) is not None and key.project_id == project.id
    if stored and (archived or project.gateway_request_id is None):
        request = session.get(ProjectKeyRequest, project.gateway_key_id)
        if request is not None and request.project_id == project.id and request.status == LimitRequestStatus.APPROVED:
            return
    try:
        set_project_archived(project.id, archived)
    except httpx.HTTPError as error:
        if stored and isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 404:
            with suppress(ValueError):
                if error.response.json() == {"detail": "Project policy not found"}:
                    return
        raise HTTPException(status_code=503, detail="The Gateway failed") from error


def _require_key_revoke_authority() -> None:
    if not projects_own_keys():
        raise HTTPException(status_code=503, detail="Projects does not own Gateway keys")


@app.post(
    "/orgs/{org_id}/projects/{project_id}/keys/{key_id}/revoke",
    status_code=204,
    dependencies=[Depends(machine_caller)],
    description="Revoke a Gateway key owned by the project.",
    responses={503: {"description": "The legacy key is not imported, or Gateway acknowledgment is pending."}},
)
def revoke_project_key(org_id: UUID, project_id: UUID, key_id: UUID, bound: Annotated[Engine, Depends(engine)]) -> None:
    with Session(bound) as session:
        project = _project(session, org_id, project_id, lock=True)
        key = session.scalar(
            select(ProjectKey).where(ProjectKey.project_id == project_id, ProjectKey.id == key_id).with_for_update()
        )
        if not projects_own_keys() and (key is None or key.issued_in_projects is not False):
            raise HTTPException(status_code=503, detail="Legacy key is not imported")
        if key is None:
            raise HTTPException(status_code=404, detail=f"Project key '{key_id}' not found")
        if key.status != ProjectKeyStatus.REVOKED:
            _revoke(key)
        elif key.gateway_operation == GatewayKeyOperation.REVOKE:
            key.gateway_sync_pending = True
        if project.gateway_key_id == key_id:
            project.gateway_key_id = None
        version = key.gateway_changed_at_us
        session.commit()
    _confirm_revoke(bound, project_id, key_id, version)


def _confirm_revoke(bound: Engine, project_id: UUID, key_id: UUID, version: int | None) -> ProjectKey:
    push_key_changes(bound, project_id, key_ids={key_id})
    with Session(bound) as session:
        key = session.get_one(ProjectKey, key_id)
        if key.project_id != project_id or key.status != ProjectKeyStatus.REVOKED:
            raise HTTPException(status_code=409, detail="Key state changed")
        if key.gateway_sync_pending or key.gateway_changed_at_us != version:
            raise HTTPException(status_code=503, detail="Revocation saved; Gateway acknowledgment pending")
        if key.gateway_operation is None and key.verifier_hash is None and version is None:
            return key
        if key.gateway_operation != GatewayKeyOperation.REVOKE or version is None:
            raise HTTPException(status_code=503, detail="Gateway revocation not confirmed")
        return key


def _revoke(key: ProjectKey) -> None:
    key.status, key.revision = ProjectKeyStatus.REVOKED, key.revision + 1
    if key.gateway_sync_pending or key.verifier_hash is not None:
        queue_key_change(key, GatewayKeyOperation.REVOKE)


@app.post(
    "/orgs/{org_id}/projects/{project_id}/delete",
    status_code=204,
    dependencies=[Depends(machine_caller)],
    description="Mark a project deleted, free its handle and name, and revoke its active keys. "
    "Only GET /projects can list it afterward.",
)
def delete_project(
    org_id: UUID, project_id: UUID, bound: Annotated[Engine, Depends(engine)], background: BackgroundTasks
) -> None:
    with Session(bound) as session:
        live = update(Project).where(Project.id == project_id, Project.org_id == org_id, LIVE)
        if session.scalar(live.values(deleted_at=datetime.now(UTC)).returning(Project.id)) is None:
            raise HTTPException(status_code=404, detail=f"Project '{project_id}' not found")
        _queue_active_keys(session, project_id, GatewayKeyOperation.REVOKE)
        session.commit()
    background.add_task(push_key_changes, bound, project_id)


@app.post(
    "/orgs/{org_id}/projects/{project_id}/gateway-key-id",
    dependencies=[Depends(machine_caller)],
    description="Set a project's Gateway key ID only when it has none, and return the project with the key ID that won. "
    "Returns 404 when the org has no project with that ID.",
)
def set_gateway_key(
    org_id: UUID, project_id: UUID, body: GatewayKey, bound: Annotated[Engine, Depends(engine)]
) -> ProjectRecord:
    return _set_once(bound, org_id, project_id, Project.gateway_key_id, body.gateway_key_id)


@app.post(
    "/orgs/{org_id}/projects/{project_id}/gateway-request",
    dependencies=[Depends(machine_caller)],
    description="Set a project's Gateway request ID only when it has none, and return the project with the request ID "
    "that won. Returns 404 when the org has no project with that ID.",
)
def set_gateway_request(
    org_id: UUID, project_id: UUID, body: GatewayRequest, bound: Annotated[Engine, Depends(engine)]
) -> ProjectRecord:
    return _set_once(bound, org_id, project_id, Project.gateway_request_id, body.gateway_request_id)


def _binding_key(session: Session, project: Project, key_id: UUID | None) -> ProjectKey | None:
    key = session.get(ProjectKey, key_id) if key_id is not None else None
    if key is not None:
        if project.archived_at is not None:
            raise HTTPException(status_code=409, detail="Project is archived")
        _require_bound_root_key(project, key)
    return key


def _require_bound_root_key(project: Project, key: ProjectKey) -> None:
    if (
        project.gateway_key_id != key.id
        or key.project_id != project.id
        or key.status != ProjectKeyStatus.ACTIVE
        or key.kind != ProjectKeyKind.PROJECT
    ):
        raise HTTPException(status_code=409, detail="The legacy Gateway key is managed by Projects")


def _set_once(
    bound: Engine, org_id: UUID, project_id: UUID, column: InstrumentedAttribute[UUID | None], value: UUID
) -> ProjectRecord:
    with Session(bound) as session:
        if column is Project.gateway_key_id:
            project = _project(session, org_id, project_id, lock=True)
            _ = _binding_key(session, project, project.gateway_key_id or value)
        _ = session.execute(
            update(Project)
            .where(Project.id == project_id, Project.org_id == org_id, LIVE, column.is_(None))
            .values({column: value})
        )
        session.commit()
        return ProjectRecord.model_validate(_project(session, org_id, project_id))


@app.put(
    "/orgs/{org_id}/projects/{project_id}/limit",
    dependencies=[Depends(machine_caller)],
    description="Set a project's limit. Before legacy Gateway retirement, retry delivery until the Gateway accepts it. "
    "Returns 404 when the project is not in this org.",
)
def set_limit(
    org_id: UUID,
    project_id: UUID,
    body: LimitInput,
    bound: Annotated[Engine, Depends(engine)],
    background: BackgroundTasks,
) -> LimitInput:
    with Session(bound) as session:
        project = _project(session, org_id, project_id, lock=True)
        previous = session.get(ProjectLimit, project_id)
        if previous is not None and body.limit_dollars < previous.limit_dollars:
            start = project_budget_start(project.created_at, previous.gateway_started_at)
            try:
                spent = read_budget_total(LimitedProject(project_id, org_id, start, None)).total
            except SPEND_ERRORS as error:
                raise HTTPException(503, "Project budget spend is unavailable") from error
            if body.limit_dollars < spent:
                raise HTTPException(409, f"The new budget ${body.limit_dollars} is below the ${spent} already spent")
        _save_limit(session, project_id, body)
        session.commit()
    if not projects_own_keys():
        background.add_task(push_budgets, bound, project_id)
    return body


class ProjectBudgetSpendWithLimit(ProjectBudgetSpend):
    limit_dollars: Decimal | None
    started_at: datetime


def _grouped_budget_spend(project: Project, limit: ProjectLimit | None) -> ProjectBudgetSpendWithLimit:
    start = project_budget_start(project.created_at, limit.gateway_started_at if limit is not None else None)
    try:
        spend = read_budget_spend(LimitedProject(project.id, project.org_id, start, None))
    except SPEND_ERRORS as error:
        raise HTTPException(503, "Project budget spend is unavailable") from error
    return ProjectBudgetSpendWithLimit(
        data_through=spend.data_through,
        rows=spend.rows,
        limit_dollars=limit.limit_dollars if limit is not None else None,
        started_at=start,
    )


@app.get(
    "/orgs/{org_id}/projects/{project_id}/budget-spend",
    dependencies=[Depends(machine_caller)],
    description="Return the project's limit and Analytics spend grouped by managed key, day, contributor, model and benchmark.",
)
def get_grouped_budget_spend(
    org_id: UUID, project_id: UUID, bound: Annotated[Engine, Depends(engine)]
) -> ProjectBudgetSpendWithLimit:
    with Session(bound) as session:
        row = session.execute(
            select(Project, ProjectLimit)
            .outerjoin(ProjectLimit, ProjectLimit.project_id == Project.id)
            .where(Project.id == project_id, Project.org_id == org_id, LIVE)
        ).one_or_none()
        if row is None:
            raise HTTPException(status_code=404, detail=f"Project '{project_id}' not found")
        project, limit = row
    return _grouped_budget_spend(project, limit)


class KeyLimitInput(ManagedKeyCap):
    expected_revision: Annotated[int, Field(gt=0, strict=True)] | None


class KeyLimitRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    limit_dollars: Decimal | None = Field(ge=0)
    period: GatewayLimitPeriod
    key_id: UUID
    revision: int


_KEY_LIMITS_PATH = "/orgs/{org_id}/projects/{project_id}/key-limits"
_KEY_LIMIT_CHANGED = "Managed key cap changed; reload it before saving"


@app.get(
    _KEY_LIMITS_PATH,
    dependencies=[Depends(machine_caller)],
    description="List cap records for a project's managed keys, including cleared caps.",
)
def get_key_limits(org_id: UUID, project_id: UUID, bound: Annotated[Engine, Depends(engine)]) -> list[KeyLimitRecord]:
    with Session(bound) as session:
        _ = _project(session, org_id, project_id)
        rows = session.scalars(
            select(ManagedKeyLimit).where(ManagedKeyLimit.project_id == project_id).order_by(ManagedKeyLimit.key_id)
        )
        return [KeyLimitRecord.model_validate(row) for row in rows]


@app.put(
    _KEY_LIMITS_PATH + "/{key_id}",
    dependencies=[Depends(machine_caller)],
    description="Set a managed key's cap and calendar period if the expected cap revision matches.",
)
def set_key_limit(
    org_id: UUID, project_id: UUID, key_id: UUID, body: KeyLimitInput, bound: Annotated[Engine, Depends(engine)]
) -> KeyLimitRecord:
    with Session(bound) as session:
        _ = _project(session, org_id, project_id, lock=True)
        key = session.get(ProjectKey, key_id)
        if key is None and not projects_own_keys():
            try:
                ref = registry_gateway().managed_key_project(key_id)
            except (httpx.HTTPError, httpx.InvalidURL, ValueError, KeyError) as error:
                raise HTTPException(503, "Managed key project is unavailable") from error
            if ref is None or ref.org_id != org_id or ref.project_id != project_id:
                raise HTTPException(404, "Managed key not found in project")
        elif key is None or key.project_id != project_id:
            raise HTTPException(404, "Managed key not found in project")
        elif key.status == ProjectKeyStatus.REVOKED:
            raise HTTPException(409, "Key is revoked or replaced")
        row = session.get(ManagedKeyLimit, key_id)
        if row is not None and row.project_id != project_id:
            raise HTTPException(409, "Key cap belongs to a different project")
        current_revision = row.revision if row is not None else None
        if body.expected_revision != current_revision:
            raise HTTPException(409, _KEY_LIMIT_CHANGED)
        if row is None:
            insert = postgresql.insert if bound.dialect.name == "postgresql" else sqlite.insert
            revision = session.scalar(
                insert(ManagedKeyLimit)
                .values(key_id=key_id, project_id=project_id, limit_dollars=body.limit_dollars, period=body.period)
                .on_conflict_do_nothing(index_elements=[ManagedKeyLimit.key_id])
                .returning(ManagedKeyLimit.revision)
            )
            if revision is None:
                raise HTTPException(409, _KEY_LIMIT_CHANGED)
        else:
            row.limit_dollars = body.limit_dollars
            row.period = body.period
            row.revision += 1
            revision = row.revision
        session.commit()
    return KeyLimitRecord(key_id=key_id, limit_dollars=body.limit_dollars, period=body.period, revision=revision)


@app.delete(
    _KEY_LIMITS_PATH + "/{key_id}",
    status_code=204,
    dependencies=[Depends(machine_caller)],
    description="Clear a managed key's cap if the expected cap revision matches.",
)
def clear_key_limit(
    org_id: UUID,
    project_id: UUID,
    key_id: UUID,
    expected_revision: Annotated[int, Query(gt=0)],
    bound: Annotated[Engine, Depends(engine)],
) -> None:
    with Session(bound) as session:
        _ = _project(session, org_id, project_id, lock=True)
        row = session.get(ManagedKeyLimit, key_id)
        if (
            row is None
            or row.project_id != project_id
            or row.limit_dollars is None
            or row.revision != expected_revision
        ):
            raise HTTPException(409, _KEY_LIMIT_CHANGED)
        row.limit_dollars = None
        row.revision += 1
        session.commit()


@app.get(
    "/orgs/{org_id}/projects/{project_id}/limit",
    dependencies=[Depends(machine_caller)],
    description="Return a project's limit, null when none is set.\n\n"
    "`applied` reports legacy Gateway confirmation "
    "of the dollar limit and is false after legacy Gateway retirement. It does not report spend-sweep status. "
    "Returns 404 when the project is not in this org.",
)
def get_limit(org_id: UUID, project_id: UUID, bound: Annotated[Engine, Depends(engine)]) -> LimitRecord:
    with Session(bound) as session:
        _ = _project(session, org_id, project_id)
        row = session.get(ProjectLimit, project_id)
    if row is None:
        return LimitRecord(limit_dollars=None, reason=None, applied=False, updated_at=None)
    return LimitRecord(
        limit_dollars=row.limit_dollars,
        reason=row.reason,
        applied=not projects_own_keys() and row.gateway_confirmed_limit == row.limit_dollars,
        updated_at=row.updated_at,
    )


@app.get(
    "/orgs/{org_id}/limits",
    dependencies=[Depends(machine_caller)],
    response_model_exclude_unset=True,
    description="List an org's project limits by handle, including archived projects. "
    "Opt in to spend counted against each limit.\n\n"
    "`applied` reports legacy Gateway confirmation and is false after legacy Gateway retirement.",
)
def list_limits(org_id: UUID, bound: Annotated[Engine, Depends(engine)], include_spend: bool = False) -> OrgLimits:
    query = (
        select(Project.handle, Project.created_at, ProjectLimit)
        .join(ProjectLimit, ProjectLimit.project_id == Project.id)
        .where(Project.org_id == org_id, LIVE)
        .order_by(Project.handle)
    )
    with Session(bound) as session:
        rows = session.execute(query).all()
    limits = [
        OrgLimit(
            handle=handle,
            limit_dollars=row.limit_dollars,
            reason=row.reason,
            applied=not projects_own_keys() and row.gateway_confirmed_limit == row.limit_dollars,
            since=row.gateway_started_at or since,
        )
        for handle, since, row in rows
    ]
    if include_spend and rows:
        try:
            totals = read_budget_totals(
                [
                    LimitedProject(
                        row.project_id, org_id, project_budget_start(since, row.gateway_started_at), row.limit_dollars
                    )
                    for _, since, row in rows
                ]
            )
        except SPEND_ERRORS as error:
            raise HTTPException(503, "Project budget spend is unavailable") from error
        for (_, _, row), limit in zip(rows, limits, strict=True):
            if row.project_id in totals:
                limit.spend_usd = totals[row.project_id].total
    return OrgLimits(limits=limits)


def _save_limit(
    session: Session,
    project_id: UUID,
    body: LimitInput,
    *,
    mode: Literal["replace", "raise_or_conflict", "raise_or_noop"] = "replace",
) -> None:
    insert = postgresql.insert if session.get_bind().dialect.name == "postgresql" else sqlite.insert
    values = {
        "limit_dollars": body.limit_dollars,
        "reason": body.reason,
        "gateway_confirmed_limit": None,
        "updated_at": datetime.now(UTC),
    }
    upsert = insert(ProjectLimit).values(project_id=project_id, version=1, **values)
    saved = values | {"version": ProjectLimit.version + 1}
    changed = upsert.on_conflict_do_update(
        index_elements=[ProjectLimit.project_id],
        set_=saved,
        where=ProjectLimit.limit_dollars < body.limit_dollars if mode != "replace" else None,
    )
    if mode == "raise_or_conflict":
        if session.scalar(changed.returning(ProjectLimit.project_id)) is None:
            raise HTTPException(status_code=409, detail="Requested limit must exceed the project's current limit")
    else:
        _ = session.execute(changed)


@app.post(
    "/orgs/{org_id}/projects/{project_id}/limit-requests",
    status_code=201,
    dependencies=[Depends(machine_caller)],
    description="Request a new total for a project. Only increases to an existing limit with a new total of "
    "$500 or less are approved automatically.",
    responses={
        404: {"model": dict[str, str], "description": "No live project with that ID exists in this organization."},
        409: {
            "model": dict[str, str],
            "description": "The organization has reached its daily or pending request quota.",
        },
    },
)
def file_limit_request(
    org_id: UUID,
    project_id: UUID,
    body: LimitRequestInput,
    bound: Annotated[Engine, Depends(engine)],
    background: BackgroundTasks,
) -> LimitRequestRecord:
    with Session(bound) as session:
        within_auto_approve_limit = body.limit_dollars <= AUTO_APPROVE_LIMIT_DOLLARS
        _ = _project(session, org_id, project_id, lock=within_auto_approve_limit)
        if bound.dialect.name == "postgresql":
            _ = session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": f"limit-requests:{org_id}"}
            )
        now = datetime.now(UTC)
        at_capacity = (
            select(ProjectLimitRequest.project_id)
            .join(Project, Project.id == ProjectLimitRequest.project_id)
            .where(Project.org_id == org_id)
            .offset(MAX_LIMIT_REQUESTS_PER_ORG - 1)
            .limit(1)
        )
        if session.scalar(at_capacity.where(ProjectLimitRequest.created_at > now - timedelta(days=1))) is not None:
            raise HTTPException(status_code=409, detail="Daily limit request quota reached. Try again later.")
        if (
            session.scalar(at_capacity.where(LIVE, ProjectLimitRequest.status == LimitRequestStatus.PENDING))
            is not None
        ):
            raise HTTPException(status_code=409, detail="Resolve a pending limit request before filing another")
        previous = session.get(ProjectLimit, project_id) if within_auto_approve_limit else None
        auto_approve = previous is not None and body.limit_dollars > previous.limit_dollars
        item = ProjectLimitRequest(
            id=uuid4(),
            project_id=project_id,
            status=LimitRequestStatus.APPROVED if auto_approve else LimitRequestStatus.PENDING,
            created_at=now,
            decided_at=now if auto_approve else None,
            **body.model_dump(),
        )
        session.add(item)
        if auto_approve:
            _save_limit(
                session,
                project_id,
                LimitInput(limit_dollars=item.limit_dollars, reason=item.reason),
                mode="raise_or_conflict",
            )
        session.commit()
        record = LimitRequestRecord.model_validate(item)
    if auto_approve and not projects_own_keys():
        background.add_task(push_budgets, bound, project_id)
    return record


@app.get(
    "/orgs/{org_id}/projects/{project_id}/limit-requests",
    dependencies=[Depends(machine_caller)],
    description="List a project's limit requests, newest first. Returns 404 when the project is not in this org.",
)
def list_limit_requests(
    org_id: UUID, project_id: UUID, bound: Annotated[Engine, Depends(engine)]
) -> list[LimitRequestRecord]:
    with Session(bound) as session:
        _ = _project(session, org_id, project_id)
        query = select(ProjectLimitRequest).where(ProjectLimitRequest.project_id == project_id)
        rows = session.scalars(query.order_by(ProjectLimitRequest.created_at.desc()))
        return [LimitRequestRecord.model_validate(row) for row in rows]


@app.post(
    "/orgs/{org_id}/projects/{project_id}/limit-requests/{request_id}/approve",
    dependencies=[Depends(machine_caller)],
    description="Approve a pending limit request and save its limit as `PUT .../limit` does. "
    "Returns 404 for an unknown request and 409 when already decided or no longer a raise.",
)
def approve_limit_request(
    org_id: UUID,
    project_id: UUID,
    request_id: UUID,
    body: LimitDecision,
    bound: Annotated[Engine, Depends(engine)],
    background: BackgroundTasks,
) -> LimitRequestRecord:
    with Session(bound) as session:
        item = _decide(session, org_id, project_id, request_id, LimitRequestStatus.APPROVED, body)
        _save_limit(
            session,
            project_id,
            LimitInput(limit_dollars=item.limit_dollars, reason=item.reason),
            mode="raise_or_conflict",
        )
        session.commit()
        record = LimitRequestRecord.model_validate(item)
    if not projects_own_keys():
        background.add_task(push_budgets, bound, project_id)
    return record


@app.post(
    "/orgs/{org_id}/projects/{project_id}/limit-requests/{request_id}/deny",
    dependencies=[Depends(machine_caller)],
    description="Deny a pending limit request and leave the limit as it is. "
    "Returns 404 for an unknown request and 409 when it is already decided.",
)
def deny_limit_request(
    org_id: UUID, project_id: UUID, request_id: UUID, body: LimitDecision, bound: Annotated[Engine, Depends(engine)]
) -> LimitRequestRecord:
    with Session(bound) as session:
        item = _decide(session, org_id, project_id, request_id, LimitRequestStatus.DENIED, body)
        session.commit()
        return LimitRequestRecord.model_validate(item)


@app.get(
    "/limit-requests",
    dependencies=[Depends(machine_caller)],
    description="List every org's limit requests on live projects, newest first, optionally with one status.",
)
def queue_limit_requests(
    bound: Annotated[Engine, Depends(engine)], status: LimitRequestStatus | None = None
) -> list[QueuedLimitRequest]:
    query = (
        select(ProjectLimitRequest, Project.org_id)
        .join(Project, Project.id == ProjectLimitRequest.project_id)
        .where(LIVE)
        .order_by(ProjectLimitRequest.created_at.desc())
    )
    if status is not None:
        query = query.where(ProjectLimitRequest.status == status)
    with Session(bound) as session:
        return [
            QueuedLimitRequest(**LimitRequestRecord.model_validate(item).model_dump(), org_id=org_id)
            for item, org_id in session.execute(query)
        ]


def _decide(
    session: Session, org_id: UUID, project_id: UUID, request_id: UUID, status: LimitRequestStatus, body: LimitDecision
) -> ProjectLimitRequest:
    _ = _project(session, org_id, project_id, lock=status == LimitRequestStatus.APPROVED)
    item = session.get(ProjectLimitRequest, request_id)
    if item is None or item.project_id != project_id:
        raise HTTPException(status_code=404, detail=f"Limit request '{request_id}' not found")
    pending = update(ProjectLimitRequest).where(
        ProjectLimitRequest.id == request_id, ProjectLimitRequest.status == LimitRequestStatus.PENDING
    )
    decided = pending.values(status=status, decided_by_email=body.decided_by_email, decided_at=datetime.now(UTC))
    if session.scalar(decided.returning(ProjectLimitRequest.id)) is None:
        raise HTTPException(status_code=409, detail=f"Limit request '{request_id}' is already {item.status}")
    session.refresh(item)
    return item


@app.get(
    "/orgs/{org_id}/raw-key-links",
    dependencies=[Depends(machine_caller)],
    description="List the org's raw provider keys that are linked to a live project, each with the project's ID and handle.",
)
def list_raw_key_links(org_id: UUID, bound: Annotated[Engine, Depends(engine)]) -> list[RawKeyLinkRecord]:
    linked = select(RawKeyLink, Project.handle).join(Project, Project.id == RawKeyLink.project_id)
    ordered = linked.where(RawKeyLink.org_id == org_id, LIVE).order_by(
        RawKeyLink.provider, RawKeyLink.account, RawKeyLink.key_id
    )
    with Session(bound) as session:
        return [
            RawKeyLinkRecord(
                provider=link.provider,
                account=link.account,
                key_id=link.key_id,
                project_id=link.project_id,
                handle=handle,
            )
            for link, handle in session.execute(ordered)
        ]


@app.put(
    "/orgs/{org_id}/raw-key-links",
    dependencies=[Depends(machine_caller)],
    description="Link a raw provider key to a live project by handle, replacing the key's earlier link.",
)
def set_raw_key_link(
    org_id: UUID, body: RawKeyLinkInput, bound: Annotated[Engine, Depends(engine)]
) -> RawKeyLinkRecord:
    insert = postgresql.insert if bound.dialect.name == "postgresql" else sqlite.insert
    key = [RawKeyLink.org_id, RawKeyLink.provider, RawKeyLink.account, RawKeyLink.key_id]
    with Session(bound) as session:
        project = session.scalar(
            select(Project)
            .where(Project.org_id == org_id, Project.handle == body.project_handle, LIVE)
            .with_for_update()
        )
        if project is None:
            raise HTTPException(status_code=404, detail=f"Project '{body.project_handle}' not found")
        values = {"project_id": project.id}
        fields = body.model_dump(exclude={"project_handle"})
        upsert = insert(RawKeyLink).values(org_id=org_id, **fields, **values)
        record = RawKeyLinkRecord(
            provider=body.provider,
            account=body.account,
            key_id=body.key_id,
            project_id=project.id,
            handle=project.handle,
        )
        _ = session.execute(upsert.on_conflict_do_update(index_elements=key, set_=values))
        session.commit()
    return record


@app.delete(
    "/orgs/{org_id}/raw-key-links",
    status_code=204,
    dependencies=[Depends(machine_caller)],
    description="Remove a raw provider key's project link in this org. Returns 204 whether or not the key was linked.",
)
def delete_raw_key_link(
    org_id: UUID, key: Annotated[RawKey, Query()], bound: Annotated[Engine, Depends(engine)]
) -> None:
    with Session(bound) as session:
        _ = session.execute(delete(RawKeyLink).where(RawKeyLink.org_id == org_id).filter_by(**key.model_dump()))
        session.commit()


@app.post(
    "/orgs/{org_id}/projects/{project_id}/key-requests",
    status_code=201,
    dependencies=[Depends(machine_caller)],
    description="Initial filing reuses any prior key request and its decision. "
    "Automatic approval requires the request and existing project limit to be at most $500.",
    responses={
        404: {"description": "The project is not in this org."},
        409: {"description": "The project already has a Gateway key or the requested key ID is taken."},
        500: {"description": "Secrets Manager refused the secret before approval."},
        503: {"description": "Gateway authentication is not configured or Secrets Manager is unavailable."},
    },
)
def file_key_request(
    org_id: UUID,
    project_id: UUID,
    body: LimitRequestInput,
    bound: Annotated[Engine, Depends(engine)],
    store: Annotated[SecretStore, Depends(secret_store)],
    initial_only: bool = False,
) -> LimitRequestRecord:
    with Session(bound) as session:
        project = _project(session, org_id, project_id, lock=True)
        requests = select(ProjectKeyRequest).where(ProjectKeyRequest.project_id == project_id)
        if initial_only:
            if project.gateway_request_id is not None:
                raise HTTPException(status_code=409, detail="Project already has a Gateway request")
            requests = requests.order_by(ProjectKeyRequest.created_at.desc()).limit(1)
        else:
            requests = requests.where(OPEN_KEY_REQUEST)
        item = session.scalar(requests)
        if project.gateway_key_id is not None:
            binding = session.get(ProjectKeyRequest, project.gateway_key_id)
            if binding is None or binding.project_id != project_id or binding.status != LimitRequestStatus.APPROVED:
                raise HTTPException(status_code=409, detail="Project already has a Gateway key")
            item = binding
        if item is None:
            item = ProjectKeyRequest(
                id=uuid4(),
                project_id=project_id,
                status=LimitRequestStatus.PENDING,
                created_at=datetime.now(UTC),
                **body.model_dump(),
            )
            session.add(item)
            session.commit()
        if item.status == LimitRequestStatus.PENDING and item.limit_dollars <= AUTO_APPROVE_LIMIT_DOLLARS:
            item = _approve_key_request(session, bound, org_id, project_id, item.id, None, store)
        return LimitRequestRecord.model_validate(item)


@app.get(
    "/key-requests",
    dependencies=[Depends(machine_caller)],
    description="List every org's key requests on live projects, newest first, optionally with one status.",
)
def queue_key_requests(
    bound: Annotated[Engine, Depends(engine)], status: LimitRequestStatus | None = None
) -> list[QueuedKeyRequest]:
    query = (
        select(
            ProjectKeyRequest,
            Project.org_id,
            Project.name,
            Project.archived_at.is_not(None),
            ProjectLimit.project_id.is_not(None),
        )
        .join(Project, Project.id == ProjectKeyRequest.project_id)
        .outerjoin(ProjectLimit, ProjectLimit.project_id == Project.id)
        .where(LIVE)
        .order_by(ProjectKeyRequest.created_at.desc())
    )
    if status is not None:
        query = query.where(ProjectKeyRequest.status == status)
    with Session(bound) as session:
        return [
            QueuedKeyRequest(
                **_key_request_record(item).model_dump(),
                org_id=org_id,
                project_name=name,
                project_archived=archived,
                has_project_limit=has_limit,
            )
            for item, org_id, name, archived, has_limit in session.execute(query)
        ]


def _key_request_record(item: ProjectKeyRequest) -> KeyRequestRecord:
    return KeyRequestRecord(
        **LimitRequestRecord.model_validate(item).model_dump(),
        key_id=item.id if item.status == LimitRequestStatus.APPROVED else None,
    )


@app.post(
    "/orgs/{org_id}/projects/{project_id}/key-requests/{request_id}/approve",
    dependencies=[Depends(machine_caller)],
    description="Approve a pending key request. Set an explicit initial limit only when the project has no limit yet. "
    "The key ID is the request ID.\n\nApproval commits before Gateway synchronization. Failed writes stay queued for retry.",
    responses={
        404: {"description": "The request is not on this project."},
        409: {"description": "The request is decided, the key ID is in use, or the initial limit cannot be set."},
        500: {"description": "Secrets Manager refused the secret before approval."},
        503: {"description": "Gateway authentication is not configured or Secrets Manager is unavailable."},
    },
)
def approve_key_request(
    org_id: UUID,
    project_id: UUID,
    request_id: UUID,
    body: KeyApproval,
    bound: Annotated[Engine, Depends(engine)],
    store: Annotated[SecretStore, Depends(secret_store)],
) -> LimitRequestRecord:
    with Session(bound) as session:
        item = _approve_key_request(session, bound, org_id, project_id, request_id, body, store)
        return LimitRequestRecord.model_validate(item)


@app.post(
    "/orgs/{org_id}/projects/{project_id}/key-requests/{request_id}/deny",
    dependencies=[Depends(machine_caller)],
    description="Deny a pending key request whose activation was never attempted. No key is made, and the project "
    "may file again.",
    responses={
        404: {"description": "The request is not on this project."},
        409: {"description": "The request is already decided, or its approval was started."},
    },
)
def deny_key_request(
    org_id: UUID,
    project_id: UUID,
    request_id: UUID,
    body: LimitDecision,
    bound: Annotated[Engine, Depends(engine)],
    store: Annotated[SecretStore, Depends(secret_store)],
) -> LimitRequestRecord:
    with Session(bound) as session:
        _, item = _locked_key_request(session, org_id, project_id, request_id)
        _require_pending(item)
        if store.get(secret_name(org_id, request_id)) is not None:
            raise HTTPException(status_code=409, detail="Key request approval was started, approve it again")
        _decided(item, LimitRequestStatus.DENIED, body)
        session.commit()
        return LimitRequestRecord.model_validate(item)


def _locked_key_request(
    session: Session, org_id: UUID, project_id: UUID, request_id: UUID
) -> tuple[Project, ProjectKeyRequest]:
    project = _project(session, org_id, project_id, lock=True)
    item = session.get(ProjectKeyRequest, request_id, populate_existing=True)
    if item is None or item.project_id != project_id:
        raise HTTPException(status_code=404, detail=f"Key request '{request_id}' not found")
    return project, item


def _require_pending(item: ProjectKeyRequest) -> None:
    if item.status != LimitRequestStatus.PENDING:
        raise HTTPException(status_code=409, detail=f"Key request '{item.id}' is already {item.status}")


def _decided(item: ProjectKeyRequest, status: LimitRequestStatus, body: LimitDecision) -> None:
    item.status, item.decided_by_email, item.decided_at = status, body.decided_by_email, datetime.now(UTC)


def _approve_key_request(
    session: Session,
    bound: Engine,
    org_id: UUID,
    project_id: UUID,
    request_id: UUID,
    body: KeyApproval | None,
    store: SecretStore,
) -> ProjectKeyRequest:
    project, item = _locked_key_request(session, org_id, project_id, request_id)
    if body is None and item.status != LimitRequestStatus.PENDING:
        return item
    _require_pending(item)
    if project.gateway_key_id is not None:
        raise HTTPException(status_code=409, detail="Project already has a Gateway key")
    if session.get(ProjectKey, request_id) is not None:
        raise HTTPException(status_code=409, detail="Project key ID is already in use")
    initial = body.initial_limit_dollars if body is not None else None
    if initial is not None and session.get(ProjectLimit, project_id) is not None:
        raise HTTPException(status_code=409, detail="The project already has a limit")
    limit = LimitInput(limit_dollars=item.limit_dollars if initial is None else initial, reason=item.reason)
    _save_limit(session, project_id, limit, mode="raise_or_noop")
    if (
        body is None
        and session.get_one(ProjectLimit, project_id, populate_existing=True).limit_dollars > AUTO_APPROVE_LIMIT_DOLLARS
    ):
        return item
    if not os.environ.get("MODEL_GATEWAY_PROJECT_AUTH_KEY"):
        raise HTTPException(status_code=503, detail="The project auth key for the Gateway is not set")
    secret = store.keep_first(secret_name(org_id, request_id), org_id, new_secret())
    key = ProjectKey(
        id=request_id,
        project_id=project_id,
        verifier_hash=verifier(secret),
        status=ProjectKeyStatus.ACTIVE,
        created_at=datetime.now(UTC),
    )
    session.add(key)
    _decided(item, LimitRequestStatus.APPROVED, body or LimitDecision())
    queue_key_change(
        key, GatewayKeyOperation.ARCHIVE if project.archived_at is not None else GatewayKeyOperation.ACTIVATE
    )
    project.gateway_key_id = request_id
    session.commit()
    push_key_changes(bound, project_id)
    return item


@app.get(
    "/services",
    dependencies=[Depends(machine_caller)],
    description="List the registered services that may own Gateway keys, by name.",
)
def list_services(bound: Annotated[Engine, Depends(engine)]) -> list[ServiceRecord]:
    with Session(bound) as session:
        return [
            ServiceRecord.model_validate(row)
            for row in session.scalars(select(Service).order_by(Service.name, Service.id))
        ]


@app.get(
    "/services/{service_id}",
    dependencies=[Depends(machine_caller)],
    description="Return one registered service by its ID.",
    responses={404: {"description": "No service has this ID."}},
)
def get_service(service_id: UUID, bound: Annotated[Engine, Depends(engine)]) -> ServiceRecord:
    with Session(bound) as session:
        service = session.get(Service, service_id)
        if service is None:
            raise HTTPException(status_code=404, detail="Service not found")
        return ServiceRecord.model_validate(service)


def require_new_key_owner_support() -> None:
    if not projects_own_keys():
        raise HTTPException(status_code=409, detail="Gateway cannot verify newly issued key owners")


@app.post(
    "/services",
    status_code=201,
    dependencies=[Depends(machine_caller), Depends(require_new_key_owner_support)],
    description="Register a service that may own Gateway keys, with the person who registered it. "
    "Services with the same name have distinct IDs.",
)
def create_service(body: ServiceInput, bound: Annotated[Engine, Depends(engine)]) -> ServiceRecord:
    service = Service(id=uuid4(), created_at=datetime.now(UTC), **body.model_dump())
    with Session(bound) as session:
        session.add(service)
        session.commit()
        return ServiceRecord.model_validate(service)


app.include_router(cost_router, dependencies=[Depends(machine_caller)])
app.include_router(run_budget_router)


@app.get(
    "/health",
    description="Report whether the project service and its database are up. Returns 503 when the database is unreachable.",
)
def health(bound: Annotated[Engine, Depends(engine)]) -> dict[str, str]:
    if not database_reachable(bound):
        raise HTTPException(status_code=503, detail="Database is not accessible")
    return {"status": "ok"}


@app.get(
    "/orgs/{org_id}/key-directory",
    dependencies=[Depends(machine_caller)],
    description="List Gateway key names, pending project approvals and allowances on the organization's live projects.",
)
def list_key_directory(org_id: UUID, bound: Annotated[Engine, Depends(engine)]) -> ProjectDirectoryResponse:
    if not projects_own_keys():
        raise HTTPException(503, "Projects does not own Gateway keys")
    pending = exists().where(ProjectKeyRequest.project_id == Project.id, OPEN_KEY_REQUEST)
    approved = exists().where(
        ProjectKeyRequest.project_id == Project.id, ProjectKeyRequest.status == LimitRequestStatus.APPROVED
    )
    query = (
        select(
            Project.id,
            Project.name,
            Project.created_at,
            ProjectLimit.gateway_started_at,
            Nullable(ProjectLimit.limit_dollars),
            pending,
            Project.gateway_key_id.is_(None) & ~approved,
            Nullable(ProjectKey.kind),
            ProjectKey.display_name,
        )
        .select_from(Project)
        .outerjoin(ProjectLimit, ProjectLimit.project_id == Project.id)
        .outerjoin(
            ProjectKey,
            (ProjectKey.project_id == Project.id)
            & (ProjectKey.status == ProjectKeyStatus.ACTIVE)
            & ProjectKey.suspended_at.is_(None),
        )
        .where(Project.org_id == org_id, LIVE)
        .order_by(Project.handle, ProjectKey.created_at.desc(), ProjectKey.id)
    )
    projects: dict[UUID, ProjectDirectoryEntry] = {}
    scopes: list[LimitedProject] = []
    with Session(bound) as session:
        rows = session.execute(query).tuples()
        for project_id, name, created_at, imported_start, limit, is_pending, unapproved, kind, display_name in rows:
            if project_id not in projects:
                projects[project_id] = ProjectDirectoryEntry(
                    project_id=project_id,
                    active_key_names=[],
                    pending_key_names=[name] if is_pending else [],
                    awaiting_project_approval=is_pending and unapproved,
                    allowance=None,
                )
                if limit is not None:
                    scopes.append(
                        LimitedProject(project_id, org_id, project_budget_start(created_at, imported_start), limit)
                    )
            if kind is not None:
                fallback_name = "Project key" if kind == ProjectKeyKind.PROJECT else "Unnamed key"
                projects[project_id].active_key_names.append(
                    display_name if display_name is not None else fallback_name
                )
    totals: dict[UUID, BudgetTotal] = {}
    if scopes:
        try:
            totals = read_budget_totals(scopes)
        except SPEND_ERRORS:
            logger.exception("Directory allowance spend is unavailable")
    for scope in scopes:
        spend = totals.get(scope.id)
        assert scope.limit is not None
        projects[scope.id].allowance = ProjectDirectoryAllowance(
            limit_dollars=scope.limit,
            spend_dollars=spend.total if spend is not None else None,
            remaining_dollars=spend.remaining(scope.limit) if spend is not None else None,
        )
    return ProjectDirectoryResponse(projects=list(projects.values()))


@app.get(
    "/orgs/{org_id}/projects/{project_id}/keys",
    dependencies=[Depends(machine_caller)],
    description="List a project's key records with approval state and action prerequisites.",
    responses={404: {"description": "The project is not in this org."}},
)
def list_project_keys(org_id: UUID, project_id: UUID, bound: Annotated[Engine, Depends(engine)]) -> ProjectKeysRecord:
    with Session(bound) as session:
        project = _project(session, org_id, project_id)
        project_ready = False
        with suppress(HTTPException):
            _require_approved_project(session, project)
            project_ready = True
        requests = session.scalars(
            select(ProjectKeyRequest)
            .where(ProjectKeyRequest.project_id == project_id)
            .order_by(ProjectKeyRequest.created_at.desc())
        )
        key_requests = [_key_request_record(item) for item in requests]
        query = (
            select(ProjectKey, Service.name)
            .outerjoin(Service, Service.id == ProjectKey.service_id)
            .where(ProjectKey.project_id == project_id)
            .order_by(ProjectKey.created_at.desc())
        )
        project_limit = session.get(ProjectLimit, project_id)
        return ProjectKeysRecord(
            project_name=project.name,
            project_archived=project.archived_at is not None,
            project_approved=project.gateway_key_id is not None
            or any(item.status == LimitRequestStatus.APPROVED for item in key_requests),
            project_ready=project_ready,
            owner_mode=projects_own_keys(),
            personal_key_issuer=os.environ.get("PROJECTS_PERSONAL_KEY_ISSUER"),
            project_limit_dollars=str(project_limit.limit_dollars) if project_limit is not None else None,
            key_requests=key_requests,
            keys=[
                ListedProjectKey(
                    **ProjectKeyRecord.model_validate(key).model_dump(),
                    owner_issuer=key.owner_issuer,
                    service_name=service_name,
                    rotation_ready=_rotation_prior(key) is not None,
                    revoke_pending=key.gateway_sync_pending and key.gateway_operation == GatewayKeyOperation.REVOKE,
                )
                for key, service_name in session.execute(query)
            ],
        )


@app.get(
    "/orgs/{org_id}/projects/{project_id}/keys/{key_id}",
    dependencies=[Depends(machine_caller)],
    description="Return one key record for the project.",
    responses={404: {"description": "The project or key is not in this org."}},
)
def get_project_key(
    org_id: UUID, project_id: UUID, key_id: UUID, bound: Annotated[Engine, Depends(engine)]
) -> ProjectKeyRecord:
    with Session(bound) as session:
        _ = _project(session, org_id, project_id)
        return ProjectKeyRecord.model_validate(_project_key(session, project_id, key_id))


def _project_key(session: Session, project_id: UUID, key_id: UUID) -> ProjectKey:
    key = session.scalar(_issued_keys(project_id).where(ProjectKey.id == key_id))
    if key is None:
        raise HTTPException(status_code=404, detail=f"Project key '{key_id}' not found")
    return key


def _issued_keys(project_id: UUID) -> Select[ProjectKey]:
    return select(ProjectKey).where(ProjectKey.project_id == project_id)


@app.post(
    "/orgs/{org_id}/projects/{project_id}/gateway-key",
    dependencies=[Depends(machine_caller)],
    description="Mint the project's Gateway key secret, store it, send the Gateway only its hash and return the key ID. "
    "Returns 409 while the request is unapproved or the key was collected elsewhere.\n\n"
    "Returns 503 to retry when the Gateway holds another secret's hash. The unused secret stays stored but unconfirmed, "
    "and every route treats it as missing until Tracker hands its own over.\n\n"
    "Once the Gateway accepts the hash, a copy goes under Tracker's `model-gateway-` name so an older Tracker can start runs.\n\n"
    "Returns 503 when the Gateway or Secrets Manager is unavailable, and 500 when the Gateway refuses the request.",
)
def mint_gateway_key(
    org_id: UUID,
    project_id: UUID,
    bound: Annotated[Engine, Depends(engine)],
    client: Annotated[GatewayClient, Depends(gateway)],
    store: Annotated[SecretStore, Depends(secret_store)],
) -> GatewayKey:
    owned_by_projects = projects_own_keys()
    with Session(bound) as session:
        project = _project(session, org_id, project_id)
        request_id, key_id = project.gateway_request_id, project.gateway_key_id
        project_key = _binding_key(session, project, key_id)
        key_request = session.get(ProjectKeyRequest, key_id) if key_id is not None else None
    if key_request is not None:
        not_this_projects_approved_key = (
            key_request.project_id != project_id or key_request.status != LimitRequestStatus.APPROVED
        )
        if not_this_projects_approved_key:
            raise HTTPException(status_code=409, detail="Gateway key names another project's key request")
        if project_key is None or project_key.gateway_sync_pending:
            raise HTTPException(status_code=503, detail="Gateway has not confirmed the project key; retry")
        if not owned_by_projects:
            return GatewayKey(gateway_key_id=key_request.id)
    if key_id is not None and project_key is not None:
        if owned_by_projects and project_key.gateway_sync_pending:
            raise HTTPException(status_code=503, detail="Gateway has not confirmed the project key; retry")
        held_secret = store.get(secret_name(org_id, key_id))
        if held_secret is not None and verifier(held_secret) == project_key.verifier_hash:
            return GatewayKey(gateway_key_id=key_id)
    if owned_by_projects:
        if project_key is None:
            raise HTTPException(status_code=409, detail="Project has no active Projects Gateway key")
        raise HTTPException(status_code=409, detail="Gateway key was collected elsewhere")
    if key_id is not None:
        if not _held_by_gateway(client, key_id, store.get(secret_name(org_id, key_id))):
            raise HTTPException(status_code=409, detail="Gateway key was collected elsewhere")
        return GatewayKey(gateway_key_id=key_id)
    if request_id is None:
        raise HTTPException(status_code=409, detail="Project has no Gateway key request")
    status, key_id = client.request_status(request_id)
    if status != KeyRequestStatus.APPROVED or key_id is None:
        raise HTTPException(status_code=409, detail=f"Gateway key request is {status}")
    with Session(bound) as session:
        imported = session.get(ProjectKey, key_id)
        if imported is not None:
            raise HTTPException(status_code=409, detail="The legacy Gateway key is managed by Projects")
    name = secret_name(org_id, key_id)
    state, revision = client.key_state(key_id)
    if state not in (KeyStatus.PENDING_COLLECTION, KeyStatus.ACTIVE):
        raise HTTPException(status_code=409, detail="Gateway key was collected elsewhere")
    secret = store.keep_first(name, org_id, new_secret()) if state == KeyStatus.PENDING_COLLECTION else store.get(name)
    if secret is None:
        raise HTTPException(status_code=409, detail="Gateway key was collected elsewhere")
    outcome = client.set_verifier(key_id, revision, verifier(secret))
    if outcome == VerifierOutcome.CHANGED:
        raise HTTPException(status_code=409, detail="Gateway key changed while minting; retry")
    if outcome == VerifierOutcome.SET:
        _ = store.keep_first(tracker_copy_name(org_id, key_id), org_id, secret)
    with Session(bound) as session:
        current = _project(session, org_id, project_id, lock=True)
        if current.gateway_request_id != request_id or current.gateway_key_id not in (None, key_id):
            raise HTTPException(status_code=503, detail="Project key changed during collection; retry")
        _ = _binding_key(session, current, key_id)
        current.gateway_key_id = key_id
        session.commit()
    if outcome == VerifierOutcome.ANOTHER:
        raise HTTPException(status_code=503, detail="Gateway key was collected elsewhere; retry to hand it over")
    return GatewayKey(gateway_key_id=key_id)


@app.put(
    "/orgs/{org_id}/projects/{project_id}/gateway-key/secret",
    dependencies=[Depends(machine_caller)],
    status_code=204,
    description="Take over the secret Tracker already collected for the project's own key. "
    "A synced key's matching verifier allows custody transfer without reactivating an archived project.",
    responses={
        409: {"description": "The key is ineligible for handover or the secret failed verification."},
        503: {"description": "Key confirmation is pending or Gateway or Secrets Manager is unavailable."},
    },
)
def hand_over_gateway_key_secret(
    org_id: UUID,
    project_id: UUID,
    body: GatewayKeySecret,
    bound: Annotated[Engine, Depends(engine)],
    client: Annotated[GatewayClient, Depends(gateway)],
    store: Annotated[SecretStore, Depends(secret_store)],
) -> None:
    with Session(bound) as session:
        project = _project(session, org_id, project_id, lock=True)
        if project.gateway_key_id != body.gateway_key_id:
            raise HTTPException(status_code=409, detail="Secret is not for the project's Gateway key")
        project_key = session.get(ProjectKey, body.gateway_key_id)
        if project_key is not None:
            _require_bound_root_key(project, project_key)
        archived_root = project.archived_at is not None and project_key is not None
        check_project_verifier = projects_own_keys() or archived_root
        if check_project_verifier:
            if project_key is None:
                raise HTTPException(status_code=409, detail="Project has no active Projects Gateway key")
            if project_key.gateway_sync_pending:
                if archived_root:
                    raise HTTPException(status_code=409, detail="Project is archived")
                raise HTTPException(status_code=503, detail="Gateway has not confirmed the project key; retry")
            if verifier(body.secret) != project_key.verifier_hash:
                raise HTTPException(status_code=409, detail="Secret does not match the project key verifier")
        name = secret_name(org_id, body.gateway_key_id)
        stored = store.keep_first(name, org_id, body.secret)
        if stored != body.secret:
            if not check_project_verifier and not _held_by_gateway(client, body.gateway_key_id, body.secret):
                raise HTTPException(status_code=409, detail="Project already has a stored Gateway key secret")
            store.replace(name, body.secret)


def _held_by_gateway(client: GatewayClient, key_id: UUID, secret: str | None) -> bool:
    if secret is None:
        return False
    state, revision = client.key_state(key_id)
    return state == KeyStatus.ACTIVE and client.set_verifier(key_id, revision, verifier(secret)) == VerifierOutcome.SET


def _require_approved_project(session: Session, project: Project) -> None:
    if project.archived_at is not None:
        raise HTTPException(status_code=409, detail="Project is archived")
    if project.gateway_key_id is None:
        raise HTTPException(status_code=409, detail="Project is not approved")
    root = session.get(ProjectKey, project.gateway_key_id)
    if root is None and not projects_own_keys():
        return
    if (
        root is None
        or root.project_id != project.id
        or root.kind != ProjectKeyKind.PROJECT
        or root.status != ProjectKeyStatus.ACTIVE
        or root.suspended_at is not None
        or root.gateway_sync_pending
        or (projects_own_keys() and _rotation_prior(root) is None)
    ):
        raise HTTPException(status_code=409, detail="Project key is not active and confirmed")


def require_personal_key_support() -> None:
    if not projects_own_keys():
        raise HTTPException(status_code=503, detail="Projects personal keys are not enabled")


def _require_personal_issuer(issuer: str) -> None:
    expected = os.environ.get("PROJECTS_PERSONAL_KEY_ISSUER")
    if not expected or not expected.strip():
        raise HTTPException(status_code=503, detail="Personal key issuer is not configured")
    if issuer != expected:
        raise HTTPException(status_code=403, detail="Key owner required")


@app.post(
    "/orgs/{org_id}/projects/{project_id}/personal-keys",
    status_code=201,
    dependencies=[Depends(machine_caller), Depends(require_personal_key_support)],
    description="Issue a personal key for the specified owner to collect.",
    responses={
        404: {"description": "The project is not in this org."},
        409: {
            "description": "The project is unapproved or archived, the owner is suspended, or spend is not enforced."
        },
    },
)
def request_personal_key(
    org_id: UUID, project_id: UUID, body: PersonalKeyRequest, bound: Annotated[Engine, Depends(engine)]
) -> ProjectKeyRecord:
    _require_personal_issuer(body.owner_issuer)
    with Session(bound) as session:
        _lock_personal_owner(session, body.owner_subject)
        _require_approved_project(session, _project(session, org_id, project_id, lock=True))
        owned = (
            _owner_keys(body.owner_subject, org_id)
            & (ProjectKey.owner_issuer == body.owner_issuer)
            & ProjectKey.suspended_at.is_not(None)
        )
        if session.execute(select(exists().where(owned))).scalar_one():
            raise HTTPException(status_code=409, detail="Key owner is suspended")
        if body.key_limit is not None and not _key_sweep_ready():
            raise HTTPException(status_code=409, detail=KEY_LIMITS_NOT_ENFORCED)
        now = datetime.now(UTC)
        key = ProjectKey(
            id=uuid4(),
            project_id=project_id,
            kind=ProjectKeyKind.PERSONAL,
            issued_in_projects=True,
            owner_subject=body.owner_subject,
            owner_issuer=body.owner_issuer,
            display_name=body.display_name,
            description=body.description,
            status=ProjectKeyStatus.PENDING_COLLECTION,
            revision=1,
            created_at=now,
            gateway_sync_pending=False,
        )
        session.add(key)
        if body.key_limit is not None:
            session.add(ManagedKeyLimit(key_id=key.id, project_id=project_id, **body.key_limit.model_dump()))
        session.commit()
        return ProjectKeyRecord.model_validate(key)


SECRET_ONCE = "Returns the secret once. Only its hash is saved, and the Gateway gets only the hash."
OWNER_ROUTE_ERRORS: dict[int | str, dict[str, Any]] = {
    403: {"description": "The key is not this person's personal key."},
    404: {"description": "The project or key is not in this org."},
    409: {"description": "The key's state or revision changed."},
}


@app.post(
    "/orgs/{org_id}/projects/{project_id}/personal-keys/{key_id}/collect",
    dependencies=[Depends(machine_caller), Depends(require_personal_key_support)],
    description="Collect the owner's personal key. " + SECRET_ONCE,
    responses=OWNER_ROUTE_ERRORS
    | {
        409: {"description": "The key's state or revision changed, or the project is archived or no longer approved."},
    },
)
def collect_personal_key(
    org_id: UUID,
    project_id: UUID,
    key_id: UUID,
    body: OwnerRevision,
    bound: Annotated[Engine, Depends(engine)],
    background: BackgroundTasks,
) -> ProjectKeySecret:
    with Session(bound) as session:
        _lock_personal_owner(session, body.owner_subject)
        project = _project(session, org_id, project_id, lock=True)
        key = _owned_key(session, project_id, key_id, body, ProjectKeyStatus.PENDING_COLLECTION)
        _require_approved_project(session, project)
        result = _collect_key(session, key, body.expected_revision)
    background.add_task(push_key_changes, bound, project_id)
    return result


@app.post(
    "/orgs/{org_id}/projects/{project_id}/personal-keys/{key_id}/rotate",
    dependencies=[Depends(machine_caller), Depends(require_personal_key_support)],
    description="Rotate the owner's secret at `expected_revision` without changing the key ID. "
    "Gateway replaces the old secret asynchronously. " + SECRET_ONCE,
    responses=OWNER_ROUTE_ERRORS
    | {409: {"description": "The key is not confirmed, or the key or project state prevents rotation."}},
)
def rotate_personal_key(
    org_id: UUID,
    project_id: UUID,
    key_id: UUID,
    body: OwnerRevision,
    bound: Annotated[Engine, Depends(engine)],
    background: BackgroundTasks,
) -> ProjectKeySecret:
    with Session(bound) as session:
        _lock_personal_owner(session, body.owner_subject)
        project = _project(session, org_id, project_id, lock=True)
        old = _owned_key(session, project_id, key_id, body, ProjectKeyStatus.ACTIVE)
        _require_approved_project(session, project)
        result = _rotate_key(session, old, body.expected_revision)
    background.add_task(push_key_changes, bound, project_id)
    return result


@app.post(
    "/orgs/{org_id}/projects/{project_id}/personal-keys/{key_id}/revoke",
    dependencies=[Depends(machine_caller)],
    description="Revoke the owner's personal key at `expected_revision`.",
    responses=OWNER_ROUTE_ERRORS
    | {503: {"description": "Projects does not own Gateway keys, or Gateway acknowledgment is pending."}},
)
def revoke_personal_key(
    org_id: UUID,
    project_id: UUID,
    key_id: UUID,
    body: OwnerRevision,
    bound: Annotated[Engine, Depends(engine)],
) -> ProjectKeyRecord:
    _require_key_revoke_authority()
    with Session(bound) as session:
        _lock_personal_owner(session, body.owner_subject)
        _ = _project(session, org_id, project_id, lock=True)
        key = _owned_key(session, project_id, key_id, body, None)
        if key.status != ProjectKeyStatus.REVOKED:
            _revoke_owned_key(session, key, body.expected_revision)
        version = key.gateway_changed_at_us
        session.commit()
    return ProjectKeyRecord.model_validate(_confirm_revoke(bound, project_id, key_id, version))


SERVICE_KEY_ERRORS: dict[int | str, dict[str, Any]] = {
    404: {"description": "The project or service key is not in this org, or the service is not registered."},
}


@app.post(
    "/orgs/{org_id}/projects/{project_id}/service-keys",
    status_code=201,
    dependencies=[Depends(machine_caller), Depends(require_new_key_owner_support)],
    description="Issue a key for a registered service to collect.",
    responses=SERVICE_KEY_ERRORS
    | {
        409: {
            "description": "The project has no active project key, is archived, or "
            "a `key_limit` was sent but key caps are not enforced on this stage yet."
        }
    },
)
def request_service_key(
    org_id: UUID, project_id: UUID, body: ServiceKeyRequest, bound: Annotated[Engine, Depends(engine)]
) -> ProjectKeyRecord:
    with Session(bound) as session:
        _require_approved_project(session, _project(session, org_id, project_id, lock=True))
        if session.get(Service, body.service_id) is None:
            raise HTTPException(status_code=404, detail="Service not found")
        if body.key_limit is not None and not _key_sweep_ready():
            raise HTTPException(status_code=409, detail=KEY_LIMITS_NOT_ENFORCED)
        now = datetime.now(UTC)
        key = ProjectKey(
            id=uuid4(),
            project_id=project_id,
            kind=ProjectKeyKind.SERVICE,
            issued_in_projects=True,
            service_id=body.service_id,
            display_name=body.display_name,
            description=body.description,
            status=ProjectKeyStatus.PENDING_COLLECTION,
            revision=1,
            created_at=now,
            gateway_sync_pending=False,
        )
        session.add(key)
        if body.key_limit is not None:
            session.add(ManagedKeyLimit(key_id=key.id, project_id=project_id, **body.key_limit.model_dump()))
        session.commit()
        return ProjectKeyRecord.model_validate(key)


@app.post(
    "/orgs/{org_id}/projects/{project_id}/service-keys/{key_id}/collect",
    dependencies=[Depends(machine_caller), Depends(require_new_key_owner_support)],
    description="Collect a registered service's key. " + SECRET_ONCE,
    responses=SERVICE_KEY_ERRORS
    | {409: {"description": "The key's state or revision changed, or the project is archived or not approved."}},
)
def collect_service_key(
    org_id: UUID,
    project_id: UUID,
    key_id: UUID,
    body: KeyRevision,
    bound: Annotated[Engine, Depends(engine)],
    background: BackgroundTasks,
) -> ProjectKeySecret:
    with Session(bound) as session:
        project = _project(session, org_id, project_id, lock=True)
        key = _service_key(session, project_id, key_id)
        _require_approved_project(session, project)
        result = _collect_key(session, key, body.expected_revision)
    background.add_task(push_key_changes, bound, project_id)
    return result


@app.post(
    "/orgs/{org_id}/projects/{project_id}/service-keys/{key_id}/rotate",
    dependencies=[Depends(machine_caller), Depends(require_new_key_owner_support)],
    description="Rotate the service secret at `expected_revision` without changing the key ID or cap. "
    "Gateway replaces the old secret asynchronously. " + SECRET_ONCE,
    responses=SERVICE_KEY_ERRORS
    | {409: {"description": "The key is not confirmed, or the key or project state prevents rotation."}},
)
def rotate_service_key(
    org_id: UUID,
    project_id: UUID,
    key_id: UUID,
    body: KeyRevision,
    bound: Annotated[Engine, Depends(engine)],
    background: BackgroundTasks,
) -> ProjectKeySecret:
    with Session(bound) as session:
        project = _project(session, org_id, project_id, lock=True)
        old = _service_key(session, project_id, key_id)
        _require_approved_project(session, project)
        result = _rotate_key(session, old, body.expected_revision)
    background.add_task(push_key_changes, bound, project_id)
    return result


def _service_key(session: Session, project_id: UUID, key_id: UUID) -> ProjectKey:
    key = _project_key(session, project_id, key_id)
    if key.kind != ProjectKeyKind.SERVICE:
        raise HTTPException(status_code=404, detail=f"Project key '{key_id}' not found")
    return key


def _collect_key(session: Session, key: ProjectKey, revision: int) -> ProjectKeySecret:
    if key.status != ProjectKeyStatus.PENDING_COLLECTION or key.revision != revision:
        raise HTTPException(status_code=409, detail="Key state or revision changed")
    secret = new_secret()
    changed = session.scalar(
        update(ProjectKey)
        .where(
            ProjectKey.id == key.id,
            ProjectKey.revision == revision,
            ProjectKey.status == ProjectKeyStatus.PENDING_COLLECTION,
        )
        .values(status=ProjectKeyStatus.ACTIVE, revision=revision + 1, verifier_hash=verifier(secret))
        .returning(ProjectKey.id)
    )
    if changed is None:
        raise HTTPException(status_code=409, detail="Key state or revision changed")
    queue_key_change(key, GatewayKeyOperation.ACTIVATE)
    session.commit()
    return ProjectKeySecret(key=ProjectKeyRecord.model_validate(key), secret=secret)


def _rotation_prior(key: ProjectKey) -> str | None:
    if (
        key.gateway_sync_pending
        or key.gateway_operation != GatewayKeyOperation.ACTIVATE
        or key.verifier_hash is None
        or key.gateway_changed_at_us is None
    ):
        return None
    return f"{key.verifier_hash}/{key.gateway_changed_at_us:016d}"


def _rotate_key(session: Session, old: ProjectKey, revision: int) -> ProjectKeySecret:
    if old.status != ProjectKeyStatus.ACTIVE or old.revision != revision:
        raise HTTPException(status_code=409, detail="Key state or revision changed")
    previous = _rotation_prior(old)
    if previous is None:
        raise HTTPException(status_code=409, detail="Gateway has not confirmed the current key activation")
    secret = new_secret()
    changed = session.scalar(
        update(ProjectKey)
        .where(ProjectKey.id == old.id, ProjectKey.revision == revision, ProjectKey.status == ProjectKeyStatus.ACTIVE)
        .values(revision=revision + 1, verifier_hash=verifier(secret))
        .returning(ProjectKey.id)
    )
    if changed is None:
        raise HTTPException(status_code=409, detail="Key state or revision changed")
    old.gateway_previous_binding = previous
    queue_key_change(old, GatewayKeyOperation.ACTIVATE)
    session.commit()
    return ProjectKeySecret(key=ProjectKeyRecord.model_validate(old), secret=secret)


def _revoke_owned_key(session: Session, key: ProjectKey, revision: int) -> None:
    changed = session.scalar(
        update(ProjectKey)
        .where(ProjectKey.id == key.id, ProjectKey.revision == revision, ProjectKey.status != ProjectKeyStatus.REVOKED)
        .values(status=ProjectKeyStatus.REVOKED, revision=revision + 1)
        .returning(ProjectKey.id)
    )
    if changed is None:
        raise HTTPException(status_code=409, detail="Key state or revision changed")
    if key.gateway_sync_pending or key.verifier_hash is not None:
        queue_key_change(key, GatewayKeyOperation.REVOKE)


def _owned_key(
    session: Session,
    project_id: UUID,
    key_id: UUID,
    body: OwnerRevision,
    status: ProjectKeyStatus | None,
) -> ProjectKey:
    key = _project_key(session, project_id, key_id)
    _require_personal_issuer(body.owner_issuer)
    owned = (
        key.kind == ProjectKeyKind.PERSONAL
        and key.owner_subject == body.owner_subject
        and key.owner_issuer == body.owner_issuer
    )
    if not owned:
        raise HTTPException(status_code=403, detail="Key owner required")
    if status is not None and key.suspended_at is not None:
        raise HTTPException(status_code=409, detail="Key owner is suspended")
    if status is None:
        pending_revoke = key.gateway_sync_pending and key.gateway_operation == GatewayKeyOperation.REVOKE
        usable = key.status != ProjectKeyStatus.REVOKED or pending_revoke
    else:
        usable = key.status == status
    current = usable and key.revision == body.expected_revision
    if not current:
        raise HTTPException(status_code=409, detail="Key state or revision changed")
    return key


@app.get(
    "/personal-key-owners",
    dependencies=[Depends(machine_caller)],
    description="List each live personal key owner once per issuer and organization.",
)
def list_personal_key_owners(bound: Annotated[Engine, Depends(engine)]) -> list[PersonalKeyOwner]:
    observed_at = func.statement_timestamp() if bound.dialect.name == "postgresql" else literal(datetime.now(UTC))
    query = (
        select(
            Project.org_id,
            ProjectKey.owner_subject,
            ProjectKey.owner_issuer,
            observed_at.label("observed_at"),
        )
        .join(Project, Project.id == ProjectKey.project_id)
        .where(LIVE_PERSONAL_KEY)
        .distinct()
        .order_by(Project.org_id, ProjectKey.owner_subject, ProjectKey.owner_issuer)
    )
    with Session(bound) as session:
        return [PersonalKeyOwner.model_validate(row, from_attributes=True) for row in session.execute(query)]


@app.post(
    "/personal-key-owners/verified",
    status_code=204,
    dependencies=[Depends(machine_caller)],
    description="Restore a verified member of the required company tenant. "
    "This lifts a suspension of their keys in that org and turns them back on at the Gateway.",
)
def mark_personal_key_owner_verified(
    body: OwnerInOrg, bound: Annotated[Engine, Depends(engine)], background: BackgroundTasks
) -> None:
    with Session(bound) as session:
        changed: set[UUID] = set()
        for project, key in _locked_owner_keys(session, body):
            key.owner_verified_at = body.observed_at
            if key.suspended_at is not None:
                key.suspended_at = None
                key.revision += 1
                if key.verifier_hash is not None and project.archived_at is None and project.deleted_at is None:
                    queue_key_change(key, GatewayKeyOperation.ACTIVATE)
                    changed.add(key.id)
        session.commit()
    if changed:
        background.add_task(push_key_changes, bound, key_ids=changed)


@app.post(
    "/personal-key-owners/suspend",
    status_code=204,
    dependencies=[Depends(machine_caller)],
    description="Suspend every live personal key the person owns, in one org when `org_id` is given, else in all, "
    "and turn them off at the Gateway.\n\n"
    "The keys keep their IDs and secrets. A later `/verified` for that org lifts the suspension.",
)
def suspend_personal_key_owner(
    body: OwnerSweep, bound: Annotated[Engine, Depends(engine)], background: BackgroundTasks
) -> None:
    with Session(bound) as session:
        now = datetime.now(UTC)
        changed: set[UUID] = set()
        for _, key in _locked_owner_keys(session, body):
            key.owner_verified_at = body.observed_at
            if key.suspended_at is None:
                key.suspended_at = now
                key.revision += 1
                if key.verifier_hash is not None:
                    queue_key_change(key, GatewayKeyOperation.ARCHIVE)
                    changed.add(key.id)
        session.commit()
    if changed:
        background.add_task(push_key_changes, bound, key_ids=changed)


def _lock_personal_owner(session: Session, subject: str) -> None:
    insert = postgresql.insert if session.get_bind().dialect.name == "postgresql" else sqlite.insert
    _ = session.execute(insert(models.PersonalKeyOwnerLock).values(subject=subject).on_conflict_do_nothing())
    _ = session.get_one(models.PersonalKeyOwnerLock, subject, with_for_update=True)


def _locked_owner_keys(session: Session, body: OwnerInOrg | OwnerSweep) -> list[tuple[Project, ProjectKey]]:
    if not body.owner_issuer or body.owner_issuer != os.environ.get("PROJECTS_PERSONAL_KEY_ISSUER"):
        return []
    _lock_personal_owner(session, body.owner_subject)
    owned = (
        _owner_keys(body.owner_subject, body.org_id)
        & (ProjectKey.owner_issuer == body.owner_issuer)
        & (ProjectKey.owner_verified_at.is_(None) | (ProjectKey.owner_verified_at < body.observed_at))
    )
    project_ids = select(ProjectKey.project_id).where(owned)
    projects = {
        project.id: project
        for project in session.scalars(
            select(Project).where(Project.id.in_(project_ids)).order_by(Project.id).with_for_update()
        )
    }
    if not projects:
        return []
    keys = session.scalars(
        select(ProjectKey)
        .where(owned, ProjectKey.project_id.in_(projects))
        .order_by(ProjectKey.project_id)
        .with_for_update()
    )
    return [(projects[key.project_id], key) for key in keys]


def _owner_keys(owner_subject: str, org_id: UUID | None) -> ColumnElement[bool]:
    owned = LIVE_PERSONAL_KEY & (ProjectKey.owner_subject == owner_subject)
    if org_id is None:
        return owned
    return owned & ProjectKey.project_id.in_(select(Project.id).where(Project.org_id == org_id))
