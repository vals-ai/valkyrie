import os
from typing import Annotated, Any

import httpx
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, TypeAdapter, ValidationError

from model_budget_wire import BudgetModelPolicy, ModelPolicyView
from tracker.auth.identity import LoginIdentity, get_current_login
from tracker.clients.model_budget import BUDGET_URL, BudgetPolicyUpdate, operator_request
from tracker.config import PLATFORM_ADMIN_PERMISSION
from tracker.repositories.benchmark import BenchmarkRepository, BenchmarkRepositoryDependency
from tracker.repositories.model_budget import ModelBudgetRepository, ModelBudgetRepositoryDependency
from tracker.services.model_budgets.policy import MODEL_BUDGET_UNREACHABLE, remember_operator_policy
from tracker.types import ErrorMessage

router = APIRouter(prefix="/budget/models")
OPERATOR_TOKEN = os.getenv("MODEL_BUDGET_OPERATOR_TOKEN")

_READ_ERRORS: dict[int | str, dict[str, Any]] = {
    403: {"model": ErrorMessage, "description": "The caller is not a platform administrator."},
    404: {"model": ErrorMessage, "description": "This Tracker does not support operator login."},
    503: {"model": ErrorMessage, "description": "Model Budget is not configured or reachable."},
}
_WRITE_ERRORS: dict[int | str, dict[str, Any]] = {
    **_READ_ERRORS,
    409: {"model": ErrorMessage, "description": "The change conflicts with the current quota or active holds."},
}


class BudgetModelPolicyDetail(BudgetModelPolicy):
    running_tasks: int
    held_tasks: int


class BudgetPolicyValidationError(BaseModel):
    detail: str | list[dict[str, object]]


_POLICY_ERRORS: dict[int | str, dict[str, Any]] = {
    **_WRITE_ERRORS,
    422: {"model": BudgetPolicyValidationError, "description": "The change does not produce a valid model policy."},
}


_POLICIES = TypeAdapter(list[ModelPolicyView])


def require_operator(login: Annotated[LoginIdentity, Depends(get_current_login)]) -> None:
    if PLATFORM_ADMIN_PERMISSION not in login.permissions:
        raise HTTPException(status_code=403, detail="Platform administrator required")


def _request(
    method: str,
    model_key: str | None = None,
    body: BudgetPolicyUpdate | None = None,
    *,
    expected_quota_key: str | None = None,
) -> httpx.Response:
    if not BUDGET_URL or not OPERATOR_TOKEN:
        raise HTTPException(status_code=503, detail="Model Budget administration is not configured")
    try:
        response = operator_request(
            BUDGET_URL, OPERATOR_TOKEN, method, model_key, body, expected_quota_key=expected_quota_key
        )
    except (httpx.HTTPError, httpx.InvalidURL) as exc:
        raise HTTPException(status_code=503, detail=MODEL_BUDGET_UNREACHABLE) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Policy settings must contain valid JSON values") from exc
    if response.status_code in (409, 422):
        try:
            detail = response.json()["detail"]
        except (ValueError, KeyError, TypeError) as exc:
            raise HTTPException(status_code=503, detail=MODEL_BUDGET_UNREACHABLE) from exc
        raise HTTPException(status_code=response.status_code, detail=detail)
    if response.status_code != 200:
        raise HTTPException(status_code=503, detail=MODEL_BUDGET_UNREACHABLE)
    return response


def _show(
    model_key: str,
    repository: BenchmarkRepository,
    response: httpx.Response,
    *,
    policy_repository: ModelBudgetRepository | None = None,
) -> BudgetModelPolicyDetail:
    try:
        policy = ModelPolicyView.model_validate_json(response.content)
    except ValidationError as exc:
        raise HTTPException(status_code=503, detail=MODEL_BUDGET_UNREACHABLE) from exc
    if policy_repository is not None:
        effective = policy.effective
        remember_operator_policy(
            policy_repository,
            enabled=effective is not None and effective.enabled,
            members={*policy.quota_members, model_key},
            revision=policy.policy_revision,
            quota_key=policy.quota_key,
            reachable=not (effective is not None and effective.enabled and policy.registry_policy_invalid),
            pending_enabled_members=set(policy.pending_enabled_members),
        )
    counts = repository.budget_task_counts(policy.quota_members)
    return BudgetModelPolicyDetail(
        **policy.model_dump(), running_tasks=counts.running_tasks, held_tasks=counts.held_tasks
    )


@router.get(
    "",
    dependencies=[Depends(require_operator)],
    description="List configured Budget model policies.",
    responses=_READ_ERRORS,
)
def list_models() -> list[BudgetModelPolicy]:
    try:
        return [
            BudgetModelPolicy.model_validate(policy.model_dump())
            for policy in _POLICIES.validate_json(_request("GET").content)
        ]
    except ValidationError as exc:
        raise HTTPException(status_code=503, detail=MODEL_BUDGET_UNREACHABLE) from exc


@router.get(
    "/{model_key:path}",
    dependencies=[Depends(require_operator)],
    description="Return a model's effective Budget policy.",
    responses=_READ_ERRORS,
)
def show_model(model_key: str, repository: BenchmarkRepositoryDependency) -> BudgetModelPolicyDetail:
    return _show(model_key, repository, _request("GET", model_key))


@router.patch(
    "/{model_key:path}",
    dependencies=[Depends(require_operator)],
    description="Update a model's Budget policy.",
    responses=_POLICY_ERRORS,
)
def set_model(
    model_key: str,
    body: BudgetPolicyUpdate,
    repository: BenchmarkRepositoryDependency,
    policy_repository: ModelBudgetRepositoryDependency,
    expected_quota_key: str | None = None,
) -> BudgetModelPolicyDetail:
    return _show(
        model_key,
        repository,
        _request("PATCH", model_key, body, expected_quota_key=expected_quota_key),
        policy_repository=policy_repository,
    )


@router.delete(
    "/{model_key:path}",
    dependencies=[Depends(require_operator)],
    description="Reset a model's Budget policy. When the registry is stale, only turn admission off.",
    responses=_POLICY_ERRORS,
)
def reset_model(
    model_key: str,
    repository: BenchmarkRepositoryDependency,
    policy_repository: ModelBudgetRepositoryDependency,
    expected_quota_key: str | None = None,
) -> BudgetModelPolicyDetail:
    return _show(
        model_key,
        repository,
        _request("DELETE", model_key, expected_quota_key=expected_quota_key),
        policy_repository=policy_repository,
    )
