import asyncio
from decimal import Decimal
from typing import cast
from uuid import UUID

from fastapi import HTTPException
from sqlalchemy.engine import Connection, Engine
from sqlmodel import Session

from tracker.aws.secrets import SecretsManagerStore
from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.clients.model_gateway.machine import (
    ProjectGatewayKeysMode,
    initial_budget_reason,
    project_service_owns_key_requests,
    project_gateway_keys_mode,
    request_project_gateway_key,
    requested_key_id,
    wait_for_gateway_to_accept,
)
from tracker.clients.projects import GatewayKeyConflictError, ProjectServiceUnavailableError, project_service
from tracker.database.models import Org, Project
from tracker.types import GatewayKeyHandOverResponse, ProjectLimit
from tracker.exceptions import SecretAccessDeniedError, SecretNotFoundError
from tracker.repositories.project import ProjectRepository
from tracker.repositories.run_hold import RunHoldRepository
from tracker.local import config as local_config
from tracker.local.resources import reads_secrets_file
from tracker.services.gateway.tokens import requires_scoped_gateway
from tracker.secret_access import (
    GATEWAY_SECRET_NAME_PREFIX,
    PROJECT_SERVICE_GATEWAY_SECRET_PREFIX,
    is_valsmith_org,
    may_use_shared_secrets,
    tenant_secret_prefix,
)

_GATEWAY_AUTO_APPROVAL_CAP_USD = Decimal("500")
_WALLET_BUDGET_REASON = "Organization wallet balance"


def automatic_project_gateway(_org: Org | None = None) -> bool:
    return not reads_secrets_file(local_config.resources)


def requests_project_gateway_key(org: Org) -> bool:
    return project_gateway_keys_mode() in {
        ProjectGatewayKeysMode.PROVISION,
        ProjectGatewayKeysMode.AUTOMATIC,
    } and automatic_project_gateway(org)


def selects_project_gateway_key(org: Org) -> bool:
    return project_gateway_keys_mode() is ProjectGatewayKeysMode.AUTOMATIC and automatic_project_gateway(org)


def allows_own_model_keys(org: Org) -> bool:
    return selects_project_gateway_key(org) and not requires_scoped_gateway(org.name)


def file_initial_key_request(
    projects: ProjectRepository, project: Project, amount: Decimal, reason: str | None, email: str | None
) -> None:
    body = {"limit_dollars": str(amount), "reason": initial_budget_reason(project, reason), "requested_by_email": email}
    _ = projects.limit_requests(project, "POST", path="?initial_only=true", body=body, kind="key")


def sync_default_project_budget(
    org: Org, budget_usd: Decimal, projects: ProjectRepository, created_by_email: str | None
) -> bool:
    if (
        budget_usd <= 0
        or not requests_project_gateway_key(org)
        or is_valsmith_org(org.name)
        or may_use_shared_secrets(org.name)
    ):
        return False
    default_project = projects.get_or_create_default(org.id, created_by_email)
    if default_project.gateway_request_id is None and default_project.gateway_key_id is None:
        initial = min(budget_usd, _GATEWAY_AUTO_APPROVAL_CAP_USD)
        if project_service_owns_key_requests():
            file_initial_key_request(projects, default_project, initial, _WALLET_BUDGET_REASON, created_by_email)
        else:
            projects.set_gateway_request(
                default_project,
                asyncio.run(request_project_gateway_key(default_project, initial, _WALLET_BUDGET_REASON)),
            )
    current = projects.limit(default_project).get("limit_dollars")
    if current is None or Decimal(str(current)) < budget_usd:
        projects.set_limit(default_project, ProjectLimit(limit_dollars=budget_usd, reason=_WALLET_BUDGET_REASON))
    return True


def _gateway_secret_reference(org: Org, key_id: UUID) -> str:
    return f"{tenant_secret_prefix(org.id)}{PROJECT_SERVICE_GATEWAY_SECRET_PREFIX}{key_id}"


async def _project_service_gateway_key(project: Project, org: Org, secret_store: SecretsManagerStore) -> UUID:
    projects = project_service()
    try:
        key_id = projects.mint_gateway_key(org.id, project.id)
    except GatewayKeyConflictError as conflict:
        held_key_id = project.gateway_key_id or await requested_key_id(project)
        held = None
        if held_key_id is not None:
            try:
                held = await secret_store.get(
                    f"{tenant_secret_prefix(org.id)}{GATEWAY_SECRET_NAME_PREFIX}{held_key_id}"
                )
            except (SecretNotFoundError, SecretAccessDeniedError):
                held = None
        if held is None or held_key_id is None:
            raise HTTPException(status_code=409, detail=f"{conflict} for project '{project.handle}'") from conflict
        try:
            if project.gateway_key_id is None:
                _ = projects.set_gateway_key(org.id, project.id, held_key_id)
            projects.hand_over_gateway_key(
                org.id, project.id, held_key_id, cast(dict[str, str], held)[MODEL_GATEWAY_API_KEY]
            )
        except GatewayKeyConflictError as refused:
            raise HTTPException(status_code=409, detail=f"{refused} for project '{project.handle}'") from refused
        return held_key_id
    await wait_for_gateway_to_accept(
        cast(dict[str, str], await secret_store.get(_gateway_secret_reference(org, key_id)))[MODEL_GATEWAY_API_KEY],
        project,
    )
    return key_id


def _gateway_key(project: Project, org: Org, secret_store: SecretsManagerStore) -> UUID:
    try:
        return asyncio.run(_project_service_gateway_key(project, org, secret_store))
    except ProjectServiceUnavailableError as error:
        raise HTTPException(
            status_code=503, detail=f"Project service unavailable for project '{project.handle}', try again"
        ) from error


def prepare_project_gateway_key(
    bind: Engine | Connection, project: Project, org: Org, secret_store: SecretsManagerStore
) -> dict[str, str]:
    if project.org_id != org.id:
        raise HTTPException(status_code=404, detail=f"Project {project.id} not found")
    if project.gateway_key_id is not None:
        reference = _gateway_secret_reference(org, _gateway_key(project, org, secret_store))
        return {MODEL_GATEWAY_URL: reference, MODEL_GATEWAY_API_KEY: reference}
    with Session(bind, expire_on_commit=False) as session:
        hold = RunHoldRepository(session).get(org.id)
        if hold is not None:
            raise HTTPException(status_code=402, detail=hold.reason)
        repository = ProjectRepository(session)
        repository.lock_gateway_key(project.id)
        locked = repository.get_by_id(org.id, project.id)
        if locked is None:
            raise HTTPException(status_code=404, detail=f"Project {project.id} not found")
        if locked.gateway_key_id is None and locked.gateway_request_id is None:
            raise HTTPException(
                status_code=409,
                detail=f"Project '{locked.handle}' has no Gateway key request; configure its Gateway binding before starting a run",
            )
        reference = _gateway_secret_reference(org, _gateway_key(locked, org, secret_store))
        return {MODEL_GATEWAY_URL: reference, MODEL_GATEWAY_API_KEY: reference}


async def _collected_key_id(project: Project, tracker_copies: set[str]) -> UUID | None:
    if project.gateway_key_id is not None or project.gateway_request_id is None:
        return project.gateway_key_id
    key_id = await requested_key_id(project)
    return (
        key_id
        if f"{tenant_secret_prefix(project.org_id)}{GATEWAY_SECRET_NAME_PREFIX}{key_id}" in tracker_copies
        else None
    )


async def hand_over_gateway_keys(
    org: Org, secret_store: SecretsManagerStore, apply: bool
) -> GatewayKeyHandOverResponse:
    service = project_service()
    projects = [
        project
        for row in service.list_rows(org.id, include_archived=True)
        if (project := service.get(org.id, row.id)) is not None
    ]
    tenant = tenant_secret_prefix(org.id)
    held = set(await secret_store.list_names(f"{tenant}{PROJECT_SERVICE_GATEWAY_SECRET_PREFIX}"))
    copies = set(await secret_store.list_names(f"{tenant}{GATEWAY_SECRET_NAME_PREFIX}"))
    key_ids = [(project, await _collected_key_id(project, copies)) for project in projects]
    keyed = [(project, key_id) for project, key_id in key_ids if key_id is not None]
    copied = [project for project, key_id in keyed if f"{tenant}{GATEWAY_SECRET_NAME_PREFIX}{key_id}" in copies]
    missing = [(project, key_id) for project, key_id in keyed if _gateway_secret_reference(org, key_id) not in held]
    movable = [project for project, _ in missing if project in copied]
    if apply:
        for project in copied:
            _ = await _project_service_gateway_key(project, org, secret_store)
    return GatewayKeyHandOverResponse(
        applied=apply,
        projects_with_key=len(keyed),
        held=len(keyed) - len(missing),
        to_hand_over=len(movable),
        without_tracker_copy=sorted(project.handle for project, _ in missing if project not in movable),
    )
