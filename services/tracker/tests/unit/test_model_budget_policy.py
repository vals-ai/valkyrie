from datetime import UTC, datetime
from unittest.mock import Mock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from sqlmodel import Session

from main import request_validation_error_handler
from tracker.api import model_budget as budget_api
from tracker.auth.identity import LoginIdentity, get_current_login
from tracker.clients import model_budget as budget_client
from tracker.database.models import ModelBudgetPolicyState
from tracker.database.session import get_session
from tracker.domain import BudgetWaitReason
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.services.model_budgets import admission as budget_admission
from tracker.services.model_budgets import binding as budget_binding
from tracker.services.model_budgets import policy as budget_policy
from tracker.types import AgentContractRequest, ModelBudgetBinding


@pytest.mark.description("Independent Budget waits keep their own retry times across admission passes.")
def test_pool_budget_reservation_waits_are_independent(monkeypatch: pytest.MonkeyPatch) -> None:
    budget = budget_admission.PoolBudgetAdmission()
    first, second = uuid4(), uuid4()
    started = datetime(2026, 1, 1, tzinfo=UTC)
    now = 0.0
    monkeypatch.setattr(budget_admission, "monotonic", lambda: now)
    budget.waits[first] = budget_admission.BudgetHeadWait(uuid4(), started, frozenset(), BudgetWaitReason.QUOTA)
    now = 2.0
    budget.waits[second] = budget_admission.BudgetHeadWait(uuid4(), started, frozenset(), BudgetWaitReason.QUOTA)

    now = 4.0
    budget.begin_pass()
    assert set(budget.waits) == {first, second}
    now = 5.0
    budget.begin_pass()
    assert set(budget.waits) == {second}
    now = 7.0
    budget.begin_pass()
    assert not budget.waits


def _offline(url: str, **_kwargs: object) -> httpx.Response:
    raise httpx.ConnectError("offline", request=httpx.Request("POST", url))


def _policy_response(url: str, enabled: bool, *members: str, revision: int | None = None) -> httpx.Response:
    return httpx.Response(
        200,
        json={"enabled": enabled, "quota_members": members, "policy_revision": revision},
        request=httpx.Request("POST", url),
    )


@pytest.fixture
def confirmed_enabled_model(database_session: Session) -> str:
    database_session.add(ModelBudgetPolicyState(model_key="enabled", enabled=True))
    database_session.commit()

    return "enabled"


@pytest.fixture
def budget_operator_app(database_session: Session) -> FastAPI:
    app = FastAPI()
    app.add_exception_handler(RequestValidationError, request_validation_error_handler)
    app.include_router(budget_api.router)
    app.dependency_overrides[get_session] = lambda: database_session

    return app


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("Tracker rejects renewal responses that do not match the submitted claim batch.")
@pytest.mark.parametrize(
    ("status", "reply"),
    [
        pytest.param(204, None, id="missing-policies"),
        pytest.param(200, {"sequence": 1, "policies": {}}, id="stale-sequence"),
        pytest.param(
            200,
            {"sequence": 2, "policies": {"unrequested": None}},
            id="unrequested-policy",
        ),
    ],
)
def test_admission_cycle_rejects_unmatched_replies(
    monkeypatch: pytest.MonkeyPatch, status: int, reply: dict[str, object] | None
) -> None:
    def respond(url: str, **_kwargs: object) -> httpx.Response:
        return httpx.Response(status, json=reply, request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx, "post", respond)

    with pytest.raises(ValueError, match="claim batch"):
        budget_client.request_admission_cycle(
            budget_client.AdmissionCycleRequest(
                tracker_id="tracker",
                sequence=2,
                snapshot_captured_at=datetime(2026, 12, 5, tzinfo=UTC),
                attempts=[],
                finishes=[],
                model_keys=["model"],
            )
        )


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("Renewal and reservation send snapshot and claim times without Tracker storage fields.")
def test_budget_request_serialization(monkeypatch: pytest.MonkeyPatch) -> None:
    stored = {
        "tracker_id": "tracker",
        "run_id": str(UUID(int=1)),
        "task_id": "task",
        "attempt_id": "attempt",
        "model_key": "model",
        "workload_key": "workload",
        "gateway_source": "dev",
        "gateway_minter_id": str(UUID(int=2)),
        "grant_generation": 1,
        "claim_token": str(UUID(int=3)),
        "task_started_at": "2026-12-05T11:00:00+00:00",
        "benchmark_name": "benchmark",
    }
    requested_at = "2026-12-05T12:00:00+00:00"
    snapshot_captured_at = datetime.fromisoformat(requested_at)
    candidate = budget_client.AdmissionCandidate.model_validate(
        {**stored, "claim_started_at": requested_at, "tracker_state": {"status": "pending"}}
    )

    def respond(path: str, body: dict[str, object]) -> httpx.Response:
        url = f"https://budget.test{path}"
        if path == "/v1/reserve":
            assert body == {**stored, "claim_started_at": requested_at}
            return httpx.Response(200, json={"admitted": True}, request=httpx.Request("POST", url))
        assert path == "/v1/renew"
        assert "candidates" not in body
        assert body["snapshot_captured_at"] == requested_at
        return httpx.Response(
            200,
            json={"sequence": 2, "policies": {}},
            request=httpx.Request("POST", url),
        )

    monkeypatch.setattr(budget_client, "post_tracker", respond)

    cycle = budget_client.request_admission_cycle(
        budget_client.AdmissionCycleRequest(
            tracker_id="tracker",
            sequence=2,
            snapshot_captured_at=snapshot_captured_at,
            attempts=[],
            finishes=[],
            model_keys=["model"],
        )
    )

    assert cycle.sequence == 2
    assert budget_client.request_reservation(candidate).admitted


@pytest.mark.description("Tracker refuses an admission request with an incomplete delivery claim.")
def test_reservation_requires_claim_timestamp() -> None:
    with pytest.raises(ValueError, match="claim_token and claim_started_at must be supplied together"):
        budget_client.AdmissionCandidate(
            tracker_id="tracker",
            run_id=str(UUID(int=1)),
            task_id="task",
            attempt_id="attempt",
            model_key="model",
            workload_key="workload",
            gateway_source="dev",
            gateway_minter_id=UUID(int=2),
            grant_generation=1,
            claim_token=UUID(int=3),
            task_started_at=datetime.fromisoformat("2026-12-05T11:00:00+00:00"),
            benchmark_name="benchmark",
        )


@pytest.mark.description("The operator proxy rejects policy numbers that cannot be forwarded as JSON.")
def test_operator_proxy_rejects_infinity(monkeypatch: pytest.MonkeyPatch, budget_operator_app: FastAPI) -> None:
    budget_operator_app.dependency_overrides[budget_api.require_operator] = lambda: None
    monkeypatch.setattr(budget_api, "BUDGET_URL", "https://budget.test")
    monkeypatch.setattr(budget_api, "OPERATOR_TOKEN", "test-operator-token")

    with TestClient(budget_operator_app) as client:
        response = client.patch(
            "/budget/models/model", content='{"target":1e400}', headers={"Content-Type": "application/json"}
        )

    assert response.status_code == 422
    assert response.json()["detail"] == "Policy settings must contain valid JSON values"


@pytest.mark.description("Budget policy updates forward explicit nulls without including omitted overrides.")
def test_operator_patch_preserves_explicit_null(monkeypatch: pytest.MonkeyPatch, budget_operator_app: FastAPI) -> None:
    budget_operator_app.dependency_overrides[budget_api.require_operator] = lambda: None
    monkeypatch.setattr(budget_api, "BUDGET_URL", "https://budget.test")
    monkeypatch.setattr(budget_api, "OPERATOR_TOKEN", "test-operator-token")
    upstream = Mock(return_value=httpx.Response(409, json={"detail": "Quota owner changed"}))
    monkeypatch.setattr(httpx, "request", upstream)

    with TestClient(budget_operator_app) as client:
        response = client.patch("/budget/models/model?expected_quota_key=owner", json={"enabled": False, "tpm": None})

    assert response.status_code == 409
    assert upstream.call_args.kwargs["json"] == {"enabled": False, "tpm": None}
    assert upstream.call_args.kwargs["params"] == {"expected_quota_key": "owner"}


@pytest.mark.description("Budget policy routes deny a signed-in caller who lacks platform administrator permissions.")
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/budget/models"),
        ("GET", "/budget/models/model"),
        ("PATCH", "/budget/models/model"),
        ("DELETE", "/budget/models/model"),
    ],
)
def test_operator_policy_requires_platform_admin(budget_operator_app: FastAPI, method: str, path: str) -> None:
    budget_operator_app.dependency_overrides[get_current_login] = lambda: LoginIdentity(
        user_id="user", login_id="login", email=None, organizations={}, organization=None
    )

    with TestClient(budget_operator_app) as client:
        response = client.request(method, path, json={} if method == "PATCH" else None)

    assert response.status_code == 403
    assert response.json()["detail"] == "Platform administrator required"


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("A model selected through agent keyword arguments matches an enabled Budget policy.")
def test_budget_policy_matches_agent_model(monkeypatch: pytest.MonkeyPatch, database_session: Session) -> None:
    def policy_reply(url: str, *, json: dict[str, str], **_kwargs: object) -> httpx.Response:
        model = json["model_key"]

        return _policy_response(url, model == "allowed", model)

    monkeypatch.setattr(httpx, "post", policy_reply)
    contract = AgentContractRequest(
        name="agent", model="other", install_cmd="true", run_cmd="true", kwargs={"model": "allowed"}
    )
    binding = ModelBudgetBinding(
        model_key="allowed", workload_key="test-workload", gateway_source="dev", gateway_minter_id=uuid4(), managed=True
    )

    state = budget_policy.scope_budget_state(
        budget_binding.dispatch_scope(contract, binding),
        lambda key: budget_policy.model_budget_state(key, database_session),
    )

    assert state is budget_policy.BudgetState.ON


@pytest.mark.description("Budget denials distinguish quota pressure and an unavailable meter.")
@pytest.mark.parametrize(
    ("reason", "meter_unavailable", "expected"),
    [
        ("merged_fit", False, BudgetWaitReason.QUOTA),
        ("cache_accounting_in_use", False, BudgetWaitReason.QUOTA),
        ("shared_meter_unavailable", True, BudgetWaitReason.UNREACHABLE),
        ("registry_snapshot_stale", True, BudgetWaitReason.UNREACHABLE),
    ],
)
def test_budget_wait_reason(reason: str, meter_unavailable: bool, expected: BudgetWaitReason) -> None:
    denial = budget_client.ReservationDecision(
        admitted=False, reason=reason, shared_meter_unavailable=meter_unavailable
    )

    assert budget_admission._wait_for_reservation(denial) is expected


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("After a restart and an outage, only previously enabled quota members remain blocked.")
@pytest.mark.parametrize("enabled", [True, False])
def test_confirmed_policy_survives_restart(
    monkeypatch: pytest.MonkeyPatch, database_session: Session, enabled: bool
) -> None:
    revision = 1
    policy_enabled = True

    def reply(url: str, **_kwargs: object) -> httpx.Response:
        return _policy_response(url, policy_enabled, "model", "alias", revision=revision)

    monkeypatch.setattr(httpx, "post", reply)

    assert budget_policy.resolve_budget_policy_state("model", database_session) is budget_policy.BudgetState.ON
    if not enabled:
        policy_enabled = False
        revision = 2
        monkeypatch.setattr(budget_policy, "_policy_cache", {})
        assert budget_policy.resolve_budget_policy_state("model", database_session) is budget_policy.BudgetState.OFF

    database_session.rollback()
    monkeypatch.setattr(httpx, "post", _offline)
    monkeypatch.setattr(budget_policy, "_policy_cache", {})

    with Session(database_session.get_bind()) as restarted_session:
        expected = budget_policy.BudgetState.UNREACHABLE if enabled else budget_policy.BudgetState.OFF
        assert budget_policy.model_budget_state("model", restarted_session) is expected
        assert budget_policy.model_budget_state("alias", restarted_session) is expected
        assert budget_policy.model_budget_state("unconfirmed", restarted_session) is budget_policy.BudgetState.OFF


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description(
    "Policy preflight releases its read transaction before contacting Budget and does not commit unrelated writes."
)
def test_policy_preflight_leaves_caller_writes_uncommitted(
    monkeypatch: pytest.MonkeyPatch, database_session: Session
) -> None:
    unrelated = ModelBudgetPolicyState(model_key="unrelated", enabled=True, policy_revision=1)
    database_session.add(unrelated)

    def reply(url: str, **_kwargs: object) -> httpx.Response:
        assert unrelated in database_session.new
        return _policy_response(url, True, "model", revision=1)

    monkeypatch.setattr(httpx, "post", reply)

    states = budget_policy.preflight_budget_policies({"model"}, database_session)

    assert states == {"model": budget_policy.BudgetState.ON}
    assert unrelated in database_session.new
    database_session.rollback()
    assert ModelBudgetRepository(database_session).known_enabled("model")
    assert not ModelBudgetRepository(database_session).known_enabled("unrelated")


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("An older successful policy reply keeps the newer committed enablement state.")
@pytest.mark.parametrize("enabled", [True, False])
def test_older_policy_reply_uses_committed_state(
    monkeypatch: pytest.MonkeyPatch, database_session: Session, enabled: bool
) -> None:
    database_session.add(ModelBudgetPolicyState(model_key="model", enabled=enabled, policy_revision=2))
    database_session.commit()

    def stale_reply(url: str, **_kwargs: object) -> httpx.Response:
        return _policy_response(url, not enabled, "model", revision=1)

    monkeypatch.setattr(httpx, "post", stale_reply)

    state = budget_policy.resolve_budget_policy_state("model", database_session)

    assert state is (budget_policy.BudgetState.ON if enabled else budget_policy.BudgetState.OFF)
    stored = database_session.get(ModelBudgetPolicyState, "model", populate_existing=True)
    assert stored is not None and stored.enabled is enabled


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("A durable disable overrides a previously cached policy during an outage.")
@pytest.mark.parametrize(
    "cached",
    [
        budget_policy._PolicyCheck(budget_policy.BudgetState.ON, None),
        budget_policy._PolicyCheck(budget_policy.BudgetState.UNREACHABLE, budget_policy.BudgetState.UNREACHABLE),
        budget_policy._PolicyCheck(budget_policy.BudgetState.MISCONFIGURED, budget_policy.BudgetState.MISCONFIGURED),
    ],
)
def test_remote_disable_invalidates_cache(
    monkeypatch: pytest.MonkeyPatch, database_session: Session, cached: budget_policy._PolicyCheck
) -> None:
    database_session.add(ModelBudgetPolicyState(model_key="model", enabled=False, policy_revision=2))
    database_session.commit()
    monkeypatch.setattr(budget_policy, "_policy_cache", {"model": (30.0, cached, 1)})
    monkeypatch.setattr(budget_policy, "monotonic", lambda: 1.0)

    monkeypatch.setattr(httpx, "post", _offline)

    assert budget_policy.model_budget_state("model", database_session) is budget_policy.BudgetState.OFF


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("A known enabled model recovers from a failed lookup before its normal cache window expires.")
def test_transient_policy_failure_retries_quickly(
    monkeypatch: pytest.MonkeyPatch, database_session: Session, confirmed_enabled_model: str
) -> None:
    clock = 0.0

    def lookup(url: str, **_kwargs: object) -> httpx.Response:
        if not clock:
            return _offline(url)

        return _policy_response(url, True, confirmed_enabled_model)

    monkeypatch.setattr(budget_policy, "monotonic", lambda: clock)
    monkeypatch.setattr(httpx, "post", lookup)

    assert (
        budget_policy.model_budget_state(confirmed_enabled_model, database_session)
        is budget_policy.BudgetState.UNREACHABLE
    )
    clock = 1.0
    assert (
        budget_policy.model_budget_state(confirmed_enabled_model, database_session)
        is budget_policy.BudgetState.UNREACHABLE
    )
    clock = 10.0
    assert budget_policy.model_budget_state(confirmed_enabled_model, database_session) is budget_policy.BudgetState.ON


@pytest.mark.usefixtures("configured_model_budget")
@pytest.mark.description("Invalid Budget replies report a different wait reason from upstream server errors.")
@pytest.mark.parametrize(
    ("status", "reason"),
    [(200, BudgetWaitReason.MISCONFIGURED), (401, BudgetWaitReason.MISCONFIGURED), (503, BudgetWaitReason.UNREACHABLE)],
)
def test_policy_resolve_failure_wait_reason(
    monkeypatch: pytest.MonkeyPatch,
    database_session: Session,
    confirmed_enabled_model: str,
    status: int,
    reason: BudgetWaitReason,
) -> None:
    monkeypatch.setattr(
        httpx, "post", lambda url, **_: httpx.Response(status, json={}, request=httpx.Request("POST", url))
    )

    state = budget_policy.model_budget_state(confirmed_enabled_model, database_session)

    assert budget_policy.budget_scope_wait(state) is reason
