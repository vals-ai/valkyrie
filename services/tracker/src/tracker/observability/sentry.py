from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import logging
import os
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import UUID

if TYPE_CHECKING:
    from tracker.types import StartBenchmarkRequest

import sentry_sdk
from sentry_sdk.consts import INSTRUMENTER
from sentry_sdk.integrations.fastapi import FastApiIntegration
from sentry_sdk.integrations.logging import LoggingIntegration
from sentry_sdk.integrations.otlp import OTLPIntegration
from sentry_sdk.integrations.starlette import StarletteIntegration
from sentry_sdk.types import Event, Hint, Log

from tracker.exceptions import (
    InvalidSandboxConfigurationError,
    ModelGatewayConfigurationError,
    SecretConfigurationError,
    SSLConnectionError,
)
from tracker.logging import task_id_var
from tracker.logging.context import (
    attempt_started_at_var,
    get_context_tags,
    get_sandbox_fields,
    get_trace_fields,
    sandbox_id_var,
)

logger = logging.getLogger(__name__)

_REPORTED_HTTP_STATUS_CODES = {500}


@contextmanager
def task_scope(task_id: str, *, attempt_started_at: str) -> Iterator[None]:
    with sentry_sdk.isolation_scope():
        token = task_id_var.set(task_id)
        attempt_token = attempt_started_at_var.set(attempt_started_at)
        try:
            yield
        finally:
            attempt_started_at_var.reset(attempt_token)
            task_id_var.reset(token)


def _omit_remote_grader_worker_key(event: Event) -> None:
    headers = event.get("request", {}).get("headers", {})
    for name in headers:
        if name.lower() == "x-remote-grader-worker-key":
            headers[name] = "[Filtered]"


def _before_send(
    event: Event,
    hint: Hint,
) -> Event | None:
    exc_info = hint.get("exc_info")
    if exc_info:
        exc = exc_info[1]
        if isinstance(
            exc,
            (SecretConfigurationError, ModelGatewayConfigurationError, InvalidSandboxConfigurationError),
        ):
            return None
        if isinstance(exc, SSLConnectionError):
            event["fingerprint"] = ["{{ default }}", "SSLConnectionError"]

    tags = event.setdefault("tags", {})
    for key, value in get_context_tags().items():
        if value:
            tags[key] = value
    _omit_remote_grader_worker_key(event)
    return event


def _before_send_transaction(event: Event, _hint: Hint) -> Event | None:
    attributes = event.get("contexts", {}).get("otel", {}).get("attributes", {})
    for key in get_context_tags():
        if key in attributes:
            event.setdefault("tags", {})[key] = attributes[key]
    _omit_remote_grader_worker_key(event)
    return event


def _apply_current_otel_trace_context(telemetry: dict[str, Any]) -> None:
    trace_fields = get_trace_fields()
    if trace_fields["trace_id"]:
        telemetry.update(trace_fields)


def _before_send_log(log: Log, _hint: Hint) -> Log | None:
    attributes = log.setdefault("attributes", {})
    for key, value in (get_context_tags() | get_sandbox_fields()).items():
        if value:
            attributes[key] = value
    _apply_current_otel_trace_context(cast(dict[str, Any], log))
    return log


def init_sentry(service_name: str, environment: str) -> None:
    dsn = os.environ.get("SENTRY_DSN", "")
    if not dsn:
        return

    try:
        sentry_sdk.init(
            dsn=dsn,
            environment=os.environ.get("SENTRY_ENVIRONMENT", environment),
            release=os.environ.get("SENTRY_RELEASE", ""),
            server_name=service_name,
            traces_sample_rate=1.0,
            instrumenter=INSTRUMENTER.OTEL,
            enable_logs=True,
            send_default_pii=False,
            max_request_body_size="never",
            include_local_variables=False,
            before_send=_before_send,
            before_send_transaction=_before_send_transaction,
            before_send_log=_before_send_log,
            integrations=[
                LoggingIntegration(
                    level=logging.INFO,
                    event_level=None,
                    sentry_logs_level=logging.INFO,
                ),
                OTLPIntegration(
                    setup_otlp_traces_exporter=False,
                    setup_propagator=False,
                ),
                StarletteIntegration(failed_request_status_codes=_REPORTED_HTTP_STATUS_CODES),
                FastApiIntegration(failed_request_status_codes=_REPORTED_HTTP_STATUS_CODES),
            ],
        )
    except Exception as e:
        logger.warning("Failed to initialize Sentry: %s: %s", type(e).__name__, e)


def capture_exception(error: BaseException) -> None:
    if isinstance(
        error,
        (SecretConfigurationError, ModelGatewayConfigurationError, InvalidSandboxConfigurationError),
    ):
        return
    try:
        sentry_sdk.capture_exception(error)
    except Exception as telemetry_error:
        logger.warning("Failed to capture exception: %s: %s", type(telemetry_error).__name__, telemetry_error)


def clear_sandbox_context() -> None:
    sandbox_id_var.set("")
    try:
        scope = sentry_sdk.get_isolation_scope()
        scope.remove_tag("sandbox_id")
        scope.remove_tag("sandbox_name")
        scope.remove_context("sandbox")
    except Exception as e:
        logger.warning("clear_sandbox_context failed: %s: %s", type(e).__name__, e)


def set_sandbox_context(sandbox: Any, *, image: str | None = None) -> None:
    sandbox_id_var.set(sandbox.id)
    try:
        sentry_sdk.set_tag("sandbox_id", sandbox.id)
        sentry_sdk.set_tag("sandbox_name", sandbox.name)

        state = getattr(sandbox, "state", None)
        context = {
            "id": sandbox.id,
            "name": sandbox.name,
            "state": str(state) if state is not None else None,
        }
        if image is not None:
            context["image"] = image

        sentry_sdk.set_context("sandbox", context)
    except Exception as e:
        logger.warning("set_sandbox_context failed: %s: %s", type(e).__name__, e)


def _clean_attribution_value(value: UUID | str | None) -> str | None:
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned or None


def set_user_context(
    *,
    org_id: UUID | str | None = None,
    user_id: str | None = None,
    email: str | None = None,
) -> None:
    try:
        existing_user = getattr(sentry_sdk.get_isolation_scope(), "_user", None)
        user: dict[str, str] = (
            {
                key: value
                for key, value in existing_user.items()
                if key in ("id", "email") and isinstance(value, str) and value
            }
            if isinstance(existing_user, dict)
            else {}
        )
        if cleaned_org_id := _clean_attribution_value(org_id):
            sentry_sdk.set_tag("org_id", cleaned_org_id)
        if cleaned_user_id := _clean_attribution_value(user_id):
            user["id"] = cleaned_user_id
        if cleaned_email := _clean_attribution_value(email):
            normalized_email = cleaned_email.lower()
            user["email"] = normalized_email
            sentry_sdk.set_tag("user_email", normalized_email)
        if user:
            sentry_sdk.set_user(user)
    except Exception as e:
        logger.warning("set_user_context failed: %s: %s", type(e).__name__, e)


def _egress_mode(egress_allowlist: list[str], install_egress: Literal["*"] | list[str] | None) -> str:
    if egress_allowlist:
        return "allowlist"
    if install_egress == "*":
        return "open"
    if isinstance(install_egress, list):
        return "allowlist"
    return "default"


def _dataset_name_tag(request: StartBenchmarkRequest) -> str | None:
    if request.dataset_ref is not None:
        return getattr(request.dataset_ref, "dataset", None) or request.dataset_ref.kind
    return request.dataset


def _dataset_version_tag(request: StartBenchmarkRequest) -> str | None:
    if request.dataset_ref is not None:
        return getattr(request.dataset_ref, "ref", None)
    if (resolved := getattr(request, "resolved_dataset_version", None)) is not None:
        return getattr(resolved, "id", None)
    return request.dataset_version


def set_run_context(
    request: StartBenchmarkRequest,
    *,
    sandbox_provider: str | None = None,
) -> None:
    try:
        contract = request.contract
        tags: dict[str, str | None] = {
            "benchmark_name": request.benchmark_name,
            "agent_name": contract.name,
            "sandbox_provider": sandbox_provider or request.sandbox_provider,
            "model": contract.model,
            "agent_release": contract.agent_release.reference if contract.agent_release is not None else None,
            "dataset_name": _dataset_name_tag(request),
            "dataset_version": _dataset_version_tag(request),
            "egress_mode": _egress_mode(contract.egress_allowlist, contract.install_egress),
            "run_environment": request.environment,
            "model_keys": request.model_keys,
        }
        for key, value in tags.items():
            if cleaned := _clean_attribution_value(value):
                sentry_sdk.set_tag(key, cleaned)
    except Exception as e:
        logger.warning("set_run_context failed: %s: %s", type(e).__name__, e)
