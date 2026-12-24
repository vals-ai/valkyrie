from collections.abc import Callable, Collection, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import datetime
from enum import Enum, auto
from threading import Lock
from time import monotonic
from uuid import UUID

import httpx
import sentry_sdk
from sqlalchemy.engine import Connection, Engine
from sqlmodel import Session

from tracker.clients import model_budget as budget_client
from tracker.database.models import Benchmark, ExecutorDispatch
from tracker.domain import BudgetWaitReason
from tracker.logging import get_logger
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.services.model_budgets.binding import dispatch_scope, has_managed_binding
from tracker.types import ModelBudgetDispatchScope

logger = get_logger(__name__)

POLICY_CACHE_TTL_SECONDS = 30
_UNREACHABLE_POLICY_CACHE_TTL_SECONDS = 5
_POLICY_WORKERS = 4


class BudgetState(Enum):
    OFF = auto()
    ON = auto()
    UNREACHABLE = auto()
    MISCONFIGURED = auto()


@dataclass(frozen=True)
class _PolicyCheck:
    state: BudgetState
    failure: BudgetState | None


_PolicyLookup = budget_client.PolicyResolution | BudgetState | None
_policy_cache: dict[str, tuple[float, _PolicyCheck, int | None]] = {}
_policy_cache_lock = Lock()
_policy_workers = ThreadPoolExecutor(max_workers=_POLICY_WORKERS, thread_name_prefix="budget-policy")
_policy_resolutions: dict[str, Future[_PolicyCheck]] = {}
MODEL_BUDGET_UNREACHABLE = "model budget unreachable"


def remember_operator_policy(
    repository: ModelBudgetRepository,
    *,
    enabled: bool,
    members: set[str],
    revision: int | None,
    quota_key: str | None,
    reachable: bool,
    pending_enabled_members: set[str],
) -> None:
    updated, pending = repository.commit_operator_policy(
        members - pending_enabled_members,
        enabled,
        revision,
        pending_enabled_members,
        quota_key=quota_key,
    )
    if updated:
        state = BudgetState.ON if enabled else BudgetState.OFF
        _cache_policy(updated, state if reachable else None, revision)
    if pending:
        _cache_policy(pending, BudgetState.ON, revision)


def _stage_policy_cache(
    session: Session, members: set[str], policy: budget_client.PolicyResolution | None, revision: int | None
) -> None:
    if members:
        session.info.setdefault("model_budget_policy_updates", []).append((members, policy, revision))


def _cache_policy(members: set[str], policy: _PolicyLookup, revision: int | None) -> _PolicyCheck:
    result = _PolicyCheck(_state(policy), BudgetState.UNREACHABLE if policy is None else None)
    with _policy_cache_lock:
        entry = (monotonic() + POLICY_CACHE_TTL_SECONDS, result, revision)
        for member in members:
            cached = _policy_cache.get(member)
            if cached is None or cached[2] is None or (revision is not None and revision >= cached[2]):
                _policy_cache[member] = entry
    return result


def _cached_policy_applies(policy: _PolicyCheck, *, known_enabled: bool) -> bool:
    return (policy.state is not BudgetState.OFF) == known_enabled


def _fetch_policy(model_key: str) -> _PolicyLookup:
    try:
        return budget_client.lookup_policy(model_key)
    except (httpx.HTTPError, httpx.InvalidURL, ValueError) as error:
        unreachable = isinstance(error, httpx.TransportError) or (
            isinstance(error, httpx.HTTPStatusError) and error.response.is_server_error
        )
        message = MODEL_BUDGET_UNREACHABLE if unreachable else "model budget misconfigured"
        logger.warning(message, extra={"model_key": model_key})
        return None if unreachable else BudgetState.MISCONFIGURED


def quota_pause_label(reason: str) -> str:
    return f"Model Budget quota paused: {reason.replace('_', ' ')}"


def _cache_failure(
    model_key: str, failure: _PolicyLookup, cached: tuple[float, _PolicyCheck, int | None] | None, known_enabled: bool
) -> _PolicyCheck:
    failure_state = _state(failure)
    result = _PolicyCheck(failure_state if known_enabled else BudgetState.OFF, failure_state)
    with _policy_cache_lock:
        latest = _policy_cache.get(model_key)
        if latest is not None and latest is not cached:
            latest_policy = latest[1]
            if _cached_policy_applies(latest_policy, known_enabled=known_enabled):
                return latest_policy
            return result
        ttl = (
            _UNREACHABLE_POLICY_CACHE_TTL_SECONDS
            if result.state is BudgetState.UNREACHABLE
            else POLICY_CACHE_TTL_SECONDS
        )
        _policy_cache[model_key] = (monotonic() + ttl, result, cached[2] if cached else None)
    return result


def _state(policy: _PolicyLookup) -> BudgetState:
    if policy is None:
        return BudgetState.UNREACHABLE
    if isinstance(policy, BudgetState):
        return policy
    return BudgetState.ON if policy.enabled else BudgetState.OFF


def model_budget_state(model_key: str | None, session: Session) -> BudgetState:
    if model_key is None:
        return BudgetState.OFF
    return resolve_budget_policy_state(model_key, session)


def resolve_budget_policy_state(model_key: str, session: Session) -> BudgetState:
    return preflight_budget_policies({model_key}, session).get(model_key, BudgetState.OFF)


def scope_budget_keys(scope: ModelBudgetDispatchScope | None) -> set[str]:
    if scope is None or not has_managed_binding(scope):
        return set()
    return {key for key in (scope.selected_model, scope.agent_model) if key is not None}


def dispatch_budget_keys(scopes: Collection[ModelBudgetDispatchScope | None]) -> set[str]:
    return {key for scope in scopes for key in scope_budget_keys(scope)}


def _resolve_policy(engine: Engine, key: str) -> _PolicyCheck:
    with _policy_cache_lock:
        cached = _policy_cache.get(key)
    with Session(engine) as reader:
        enabled = ModelBudgetRepository(reader).known_enabled(key)
    if cached is not None and monotonic() < cached[0] and _cached_policy_applies(cached[1], known_enabled=enabled):
        return cached[1]

    policy = _fetch_policy(key)
    with Session(engine) as writer:
        repository = ModelBudgetRepository(writer)
        if isinstance(policy, budget_client.PolicyResolution):
            accepted = repository.remember(
                {*policy.quota_members, key}, policy.enabled, policy.policy_revision, quota_key=policy.quota_key
            )
            writer.commit()
            return _cache_policy(accepted, policy, policy.policy_revision)

        enabled = repository.known_enabled(key)
    return _cache_failure(key, policy, cached, enabled)


def preflight_budget_policies(
    keys: Collection[str], source: Session | Engine, *, wait_seconds: float | None = None
) -> dict[str, BudgetState]:
    if not keys or not budget_client.budget_configured():
        return {}
    bind = source.get_bind() if isinstance(source, Session) else source
    engine = bind.engine if isinstance(bind, Connection) else bind
    remaining = sorted(set(keys))
    checks: dict[str, Future[_PolicyCheck]] = {}
    completed: dict[str, _PolicyCheck] = {}
    deadline = monotonic() + wait_seconds if wait_seconds is not None else None
    while remaining or checks:
        with _policy_cache_lock:
            for key, future in tuple(_policy_resolutions.items()):
                if future.done():
                    del _policy_resolutions[key]
            unscheduled: list[str] = []
            for key in remaining:
                if key in _policy_resolutions:
                    checks[key] = _policy_resolutions[key]
                elif len(_policy_resolutions) < _POLICY_WORKERS:
                    checks[key] = _policy_resolutions[key] = _policy_workers.submit(_resolve_policy, engine, key)
                else:
                    unscheduled.append(key)
            remaining = unscheduled
            pending = {*checks.values(), *_policy_resolutions.values()} if remaining else set(checks.values())

        timeout = max(0.0, deadline - monotonic()) if deadline is not None else None
        done, _ = wait(pending, timeout=timeout, return_when=FIRST_COMPLETED)
        for key, future in tuple(checks.items()):
            if future in done:
                completed[key] = future.result()
                del checks[key]
        if deadline is not None and monotonic() >= deadline:
            break
    with Session(engine) as reader:
        enabled = ModelBudgetRepository(reader).known_enabled_keys(keys)
    states = dict.fromkeys(keys, BudgetState.OFF)
    for key in enabled:
        result = completed.get(key)
        states[key] = BudgetState.UNREACHABLE if result is None else result.failure or BudgetState.ON
    return states


def preflight_after_rollback(keys: Collection[str], session: Session) -> dict[str, BudgetState]:
    session.rollback()
    return preflight_budget_policies(keys, session)


def preflight_dispatch(session: Session, dispatch: ExecutorDispatch) -> dict[str, BudgetState]:
    return preflight_after_rollback(scope_budget_keys(dispatch.model_budget_scope), session)


def fence_budget_off(session: Session, model_keys: set[str]) -> bool:
    if not model_keys or not budget_client.budget_configured():
        return True
    repository = ModelBudgetRepository(session)
    repository.fence_policy_state(shared=True)
    return not repository.known_enabled_keys(model_keys)


def snapshot_scope_budget_state(
    scope: ModelBudgetDispatchScope | None, states: Mapping[str, BudgetState]
) -> BudgetState:
    if not budget_client.budget_configured():
        return BudgetState.OFF
    return scope_budget_state(scope, lambda key: states.get(key, BudgetState.UNREACHABLE))


def scope_budget_state(
    scope: ModelBudgetDispatchScope | None,
    resolve: Callable[[str], BudgetState],
) -> BudgetState:
    states = {resolve(model) for model in scope_budget_keys(scope)}
    if BudgetState.MISCONFIGURED in states:
        return BudgetState.MISCONFIGURED
    if BudgetState.UNREACHABLE in states:
        return BudgetState.UNREACHABLE
    return BudgetState.ON if BudgetState.ON in states else BudgetState.OFF


def budget_controls_concurrency(benchmark: Benchmark, state: BudgetState) -> bool:
    return benchmark.arguments.use_default_concurrency and state is BudgetState.ON


def run_budget_model(benchmark: Benchmark) -> str | None:
    scope = dispatch_scope(benchmark.arguments.contract, benchmark.model_budget_binding)
    return scope.selected_model if budget_client.budget_configured() and has_managed_binding(scope) else None


def run_budget_policy(model_key: str, run_ids: tuple[UUID, ...]) -> budget_client.PolicyResolution | None:
    try:
        policy = budget_client.lookup_policy(model_key, run_ids=run_ids)
    except (httpx.HTTPError, httpx.InvalidURL, ValueError):
        return None
    return policy if policy.enabled else None


def confirmed_budget_controls_concurrency(benchmark: Benchmark, repository: ModelBudgetRepository) -> bool:
    if not benchmark.arguments.use_default_concurrency:
        return False
    scope = dispatch_scope(benchmark.arguments.contract, benchmark.model_budget_binding)
    state = (
        scope_budget_state(scope, lambda key: BudgetState.ON if repository.known_enabled(key) else BudgetState.OFF)
        if budget_client.budget_configured()
        else BudgetState.OFF
    )
    return budget_controls_concurrency(benchmark, state)


def remember_claim_policies(
    session: Session, policies: Mapping[str, budget_client.PolicyResolution | None], *, deadline: float | None = None
) -> dict[tuple[str, str], int]:
    repository = ModelBudgetRepository(session)
    seen: set[tuple[str | None, int]] = set()
    observed: dict[tuple[str, str], int] = {}
    for key, policy in sorted(policies.items()):
        if policy is not None and policy.policy_revision is not None:
            observation = (policy.quota_key, policy.policy_revision)
            if observation in seen:
                continue
            seen.add(observation)
            quota_members = {key, *policy.quota_members}
            repository.set_cycle_timeouts(deadline)
            members = repository.remember(
                quota_members, policy.enabled, policy.policy_revision, quota_key=policy.quota_key
            )
            _stage_policy_cache(session, members, policy, policy.policy_revision)
            if policy.enabled and policy.quota_key is not None:
                for member in quota_members:
                    observed[member, policy.quota_key] = policy.policy_revision
    return observed


def apply_claim_cycle_policies(
    session: Session,
    repository: ModelBudgetRepository,
    policies: Mapping[str, budget_client.PolicyResolution | None],
    model_keys: set[str],
    *,
    observed_at: datetime,
    deadline: float | None,
) -> dict[str, str]:
    remember_claim_policies(session, policies, deadline=deadline)
    repository.set_cycle_timeouts(deadline)
    current = repository.quota_pauses(model_keys)
    repository.set_cycle_timeouts(deadline)
    unresolved = repository.enabled_quota_keys({key for key, policy in policies.items() if policy is None})
    pauses: dict[str, str | None] = {}
    for key, policy in policies.items():
        if policy is None or policy.quota_key is None:
            continue
        if not policy.enabled or current.get(key) in {"budget_unreachable", "registry_snapshot_stale"}:
            pauses[policy.quota_key] = None
    pauses.update(dict.fromkeys(unresolved.values(), "registry_snapshot_stale"))
    return _write_quota_pauses(repository, pauses, observed_at=observed_at, deadline=deadline)


def pause_unreachable_quotas(
    repository: ModelBudgetRepository,
    model_keys: set[str],
    *,
    observed_at: datetime,
    deadline: float | None,
) -> dict[str, str]:
    repository.set_cycle_timeouts(deadline)
    return _write_quota_pauses(
        repository,
        dict.fromkeys(repository.enabled_quota_keys(model_keys).values(), "budget_unreachable"),
        observed_at=observed_at,
        deadline=deadline,
    )


def _write_quota_pauses(
    repository: ModelBudgetRepository,
    pauses: Mapping[str, str | None],
    *,
    observed_at: datetime,
    deadline: float | None,
) -> dict[str, str]:
    alerts: dict[str, str] = {}
    for key, reason in sorted(pauses.items()):
        repository.set_cycle_timeouts(deadline)
        if repository.set_quota_pause(key, reason, observed_at=observed_at, deadline=deadline) and reason is not None:
            alerts[key] = reason
    return alerts


def report_quota_pauses(pauses: Mapping[str, str]) -> None:
    for quota_key, reason in pauses.items():
        with sentry_sdk.new_scope() as scope:
            scope.set_tag("budget.quota", quota_key)
            scope.set_tag("budget.pause", reason)
            scope.fingerprint = ["model-budget-quota-pause", quota_key]
            sentry_sdk.capture_message("Model Budget quota paused", level="error")


def budget_scope_wait(state: BudgetState) -> BudgetWaitReason | None:
    if state is BudgetState.UNREACHABLE:
        return BudgetWaitReason.UNREACHABLE
    if state is BudgetState.MISCONFIGURED:
        return BudgetWaitReason.MISCONFIGURED
    return None


def publish_policy_updates(session: Session) -> None:
    for members, policy, revision in session.info.pop("model_budget_policy_updates", ()):
        _cache_policy(members, policy, revision)
