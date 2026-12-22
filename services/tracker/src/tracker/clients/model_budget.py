import asyncio
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from time import monotonic
from urllib.parse import quote
from uuid import UUID

import httpx

from model_budget_wire import (
    AdmissionCycleRequest as AdmissionCycleRequest,
)
from model_budget_wire import AdmissionCycleResponse as AdmissionCycleReply
from model_budget_wire import (
    BudgetPolicyUpdate as BudgetPolicyUpdate,
)
from model_budget_wire import ClaimAttempt as AdmissionClaim
from model_budget_wire import ClaimFinish as AttemptFinish
from model_budget_wire import (
    ClaimOwner,
    HistoryAttempt,
    HistoryCursor,
    HistoryPage,
    ModelPolicyResolutionRequest,
    OpeningHistoryRequest,
)
from model_budget_wire import ModelPolicyCapacity as PolicyResolution
from model_budget_wire import ReservationRequest as AdmissionCandidate
from model_budget_wire import ReservationResponse as ReservationDecision

__all__ = ["AdmissionCandidate", "AdmissionClaim", "AttemptFinish", "ReservationDecision"]

BUDGET_URL = os.getenv("MODEL_BUDGET_URL", "").rstrip("/")
BUDGET_SERVICE_TOKEN = os.getenv("MODEL_BUDGET_SERVICE_TOKEN", "")
TRACKER_ID = os.getenv("MODEL_BUDGET_TRACKER_ID", "")
TRUSTED_GATEWAY_URL = os.getenv("MODEL_BUDGET_GATEWAY_URL", "").rstrip("/")
GATEWAY_SOURCE = os.getenv("MODEL_BUDGET_GATEWAY_SOURCE", "")
_DEFAULT_SSL_CONTEXT = httpx.create_ssl_context()
_cycle_deadline: ContextVar[float | None] = ContextVar("model_budget_cycle_deadline", default=None)


@contextmanager
def admission_cycle_deadline(deadline: float) -> Iterator[None]:
    token = _cycle_deadline.set(deadline)
    try:
        yield
    finally:
        _cycle_deadline.reset(token)


def budget_configured() -> bool:
    return bool(TRACKER_ID and BUDGET_URL and BUDGET_SERVICE_TOKEN)


def operator_request(
    url: str,
    token: str,
    method: str,
    model_key: str | None,
    body: BudgetPolicyUpdate | None,
    *,
    expected_quota_key: str | None = None,
) -> httpx.Response:
    path = "/v1/models"
    if model_key is not None:
        path += "/" + quote(model_key, safe="")
    return httpx.request(
        method,
        url + path,
        headers={"Authorization": f"Bearer {token}"},
        params={"expected_quota_key": expected_quota_key} if expected_quota_key is not None else None,
        json=body.model_dump(mode="json", exclude_unset=True) if body is not None else None,
        timeout=5.0,
    )


def lookup_policy(model_key: str, *, run_ids: tuple[UUID, ...] = ()) -> PolicyResolution:
    request = ModelPolicyResolutionRequest(model_key=model_key, run_ids=run_ids)
    response = httpx.post(
        f"{BUDGET_URL}/v1/policies/resolve",
        headers={"Authorization": f"Bearer {BUDGET_SERVICE_TOKEN}", "X-Model-Budget-Tracker-Id": TRACKER_ID},
        json=request.model_dump(mode="json", exclude_defaults=True),
        timeout=2.0,
    )
    response.raise_for_status()
    return PolicyResolution.model_validate_json(response.content)


def post_tracker(path: str, body: Mapping[str, object]) -> httpx.Response:
    url = f"{BUDGET_URL}{path}"
    headers = {"Authorization": f"Bearer {BUDGET_SERVICE_TOKEN}"}
    timeout = 7.75 if path == "/v1/renew" else 2.0
    deadline = _cycle_deadline.get()
    if deadline is None:
        response = httpx.post(url, json=body, headers=headers, timeout=timeout)
    else:

        async def post() -> httpx.Response:
            remaining = min(timeout, deadline - monotonic())
            if remaining <= 0:
                raise httpx.TimeoutException("Model Budget admission cycle exceeded its deadline")
            try:
                async with (
                    asyncio.timeout(remaining),
                    httpx.AsyncClient(timeout=remaining, verify=_DEFAULT_SSL_CONTEXT) as client,
                ):
                    return await client.post(url, json=body, headers=headers)
            except TimeoutError as exc:
                raise httpx.TimeoutException("Model Budget admission request exceeded its deadline") from exc

        response = asyncio.run(post())
    response.raise_for_status()
    return response


def send_history_page(cursor: HistoryCursor | None, attempts: list[HistoryAttempt]) -> HistoryCursor | None:
    payload = post_tracker(
        "/v1/history-page",
        HistoryPage(
            tracker_id=TRACKER_ID,
            source=GATEWAY_SOURCE,
            cursor=cursor,
            attempts=attempts,
        ).model_dump(mode="json"),
    ).json()
    return HistoryCursor.model_validate(payload) if payload is not None else None


def request_reservation(request: AdmissionCandidate) -> ReservationDecision:
    deadline = monotonic() + 2.0
    if (cycle_deadline := _cycle_deadline.get()) is not None:
        deadline = min(deadline, cycle_deadline)
    with admission_cycle_deadline(deadline):
        response = post_tracker("/v1/reserve", request.model_dump(mode="json", exclude_unset=True))
    return ReservationDecision.model_validate_json(response.content)


def has_opening_history(benchmark_name: str) -> bool:
    return post_tracker(
        "/v1/opening-history",
        OpeningHistoryRequest(tracker_id=TRACKER_ID, benchmark_name=benchmark_name).model_dump(),
    ).json()


def next_budget_claim_sequence() -> int:
    sequence = post_tracker("/v1/claim-sequence", ClaimOwner(tracker_id=TRACKER_ID).model_dump()).json()
    if type(sequence) is not int or sequence <= 0:
        raise ValueError("Model Budget returned an invalid claim sequence")
    return sequence


def request_admission_cycle(request: AdmissionCycleRequest) -> AdmissionCycleReply:
    response = post_tracker(
        "/v1/renew",
        request.model_dump(mode="json", exclude_unset=True),
    )
    if response.status_code == 204 and not request.model_keys and not request.outcomes:
        return AdmissionCycleReply(sequence=request.sequence, policies={})
    if response.status_code != 200:
        raise ValueError("Model Budget did not confirm the claim batch")
    reply = AdmissionCycleReply.model_validate_json(response.content)
    if reply.sequence != request.sequence or not reply.policies.keys() <= set(request.model_keys):
        raise ValueError("Model Budget returned policies for a different claim batch")
    return reply
