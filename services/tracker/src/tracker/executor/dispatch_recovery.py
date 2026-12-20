from __future__ import annotations

import logging
import os
import re
from datetime import timedelta
from threading import Event, Thread
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from sqlmodel import Session

from executor_protocol import ExecutorDispatchStatus
from tracker.aws.clients import ECS_CONFIG
from tracker.database.models import ExecutorDispatch
from tracker.database.session import engine
from tracker.domain import FailureCategory
from tracker.egress_proxy.policy import PolicyStore
from tracker.executor.dispatch_control import (
    DISPATCH_CLAIM_WINDOW,
    REQUEUED_AWAITING_LAUNCH,
    DispatchStop,
    fail_unlisted_pending_tasks,
    preflight_dispatch_policies,
    record_dispatch_failure,
    requeue_stopped_dispatch,
    unowned_pending_task_ids,
)
from tracker.executor.launcher import DefinitiveLaunchFailure, relaunch_dispatch
from tracker.executor.release_control import share_executor_admission
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.repositories.executor_dispatch import ExecutorDispatchRepository
from tracker.repositories.remote_grader import RemoteGraderRepository
from tracker.repositories.scheduler import SchedulerRepository
from tracker.run_access_keys import delete_finished_run_keys

_ECS_MISSING_GRACE = timedelta(minutes=10)
_MAX_PULL_RELAUNCHES = 3
_RELAUNCH_CLAIM_ALLOWANCE = timedelta(seconds=90)
_RECONCILIATION_INTERVAL_SECONDS = 60.0
_SHUTDOWN_TIMEOUT_SECONDS = 5.0
_logger = logging.getLogger(__name__)
_ECS_ERROR_CODE = re.compile(r"\w+(?=:)")


_STOPPED_TASK_FAILURES = {
    ExecutorDispatchStatus.QUEUED: ("Executor task stopped before claim", "ExecutorTaskStoppedBeforeClaim"),
    ExecutorDispatchStatus.RUNNING: ("Executor task stopped without finishing", "ExecutorTaskStopped"),
}


def _record_replacement(
    session: Session,
    dispatch: ExecutorDispatch,
    stopped_task_arn: str,
    replacement_task_arn: str,
    stopped_reason: str,
    *,
    is_pull_failure: bool,
) -> bool:
    dispatch_id = dispatch.id
    benchmark_id = dispatch.benchmark_id
    error_code = _ECS_ERROR_CODE.match(stopped_reason)
    relaunch_reason = "CannotPullContainerError" if is_pull_failure else error_code.group() if error_code else None
    share_executor_admission(session)
    repository = ExecutorDispatchRepository(session)
    recorded = repository.record_relaunch(
        dispatch_id,
        stopped_task_arn,
        replacement_task_arn,
        relaunch_reason,
        max_relaunches=_MAX_PULL_RELAUNCHES if is_pull_failure else 1,
        claim_deadline_at=repository.now() + DISPATCH_CLAIM_WINDOW if is_pull_failure else None,
    )
    session.commit()
    if recorded:
        _logger.warning(
            "executor_dispatch_relaunched",
            extra={
                "event": "executor_dispatch_relaunched",
                "executor_dispatch_id": str(dispatch_id),
                "benchmark_id": str(benchmark_id),
                "relaunch_reason": relaunch_reason,
                "stopped_task_arn": stopped_task_arn,
                "stopped_reason": stopped_reason,
                "ecs_task_arn": replacement_task_arn,
                "relaunch_count": dispatch.relaunch_count + 1,
            },
        )

    return recorded


def describe_executor_tasks(task_arns: list[str]) -> dict[str, Any]:
    ecs = boto3.client("ecs", config=ECS_CONFIG)
    return ecs.describe_tasks(cluster=os.environ["EXECUTOR_RUNNER_CLUSTER"], tasks=task_arns)


def stop_executor_tasks(task_arns: list[str], *, reason: str) -> None:
    if not task_arns:
        return
    ecs = boto3.client("ecs", config=ECS_CONFIG)
    cluster = os.environ["EXECUTOR_RUNNER_CLUSTER"]
    for task_arn in task_arns:
        try:
            ecs.stop_task(cluster=cluster, task=task_arn, reason=reason)
        except (BotoCoreError, ClientError):
            _logger.warning(
                "executor_dispatch_stop_task_failed",
                extra={"event": "executor_dispatch_stop_task_failed", "ecs_task_arn": task_arn},
                exc_info=True,
            )


def _reconcile_stopped_tasks(session: Session) -> int:
    repository = ExecutorDispatchRepository(session)
    now = repository.now()
    cutoff = now - _ECS_MISSING_GRACE
    relaunch_cutoff = now - DISPATCH_CLAIM_WINDOW + _RELAUNCH_CLAIM_ALLOWANCE
    candidates = [ExecutorDispatch.model_validate(row.model_dump()) for row in repository.list_with_task_arn()]
    if not candidates:
        return 0
    recovered = 0
    for offset in range(0, len(candidates), 100):
        batch = {dispatch.ecs_task_arn: dispatch for dispatch in candidates[offset : offset + 100]}
        session.commit()
        response = describe_executor_tasks(list(batch))
        stopped = {task["taskArn"]: task for task in response["tasks"] if task["lastStatus"] == "STOPPED"}
        stopped |= {
            failure["arn"]: {}
            for failure in response["failures"]
            if failure["reason"] == "MISSING" and batch[failure["arn"]].created_at <= cutoff
        }
        failures: list[tuple[str, ExecutorDispatch, str]] = []
        for task_arn, task in stopped.items():
            dispatch = batch[task_arn]
            reasons = [task.get("stoppedReason"), *(c.get("reason") for c in task.get("containers", []))]
            details = "; ".join(reason for reason in reasons if reason) or "ECS no longer reports the task"
            is_pull_failure = any(reason and reason.startswith("CannotPullContainerError:") for reason in reasons)
            eligible = (
                dispatch.relaunch_count < _MAX_PULL_RELAUNCHES
                if is_pull_failure
                else dispatch.relaunch_count == 0 and dispatch.created_at > relaunch_cutoff
            )
            if not (
                dispatch.status == ExecutorDispatchStatus.QUEUED
                and task.get("stopCode") == "TaskFailedToStart"
                and eligible
            ):
                failures.append((task_arn, dispatch, details))
                continue
            try:
                replacement_task_arn = relaunch_dispatch(dispatch)
            except DefinitiveLaunchFailure:
                failures.append((task_arn, dispatch, details))
                continue
            except (BotoCoreError, ClientError, RuntimeError):
                _logger.exception(
                    "executor_dispatch_relaunch_failed",
                    extra={"event": "executor_dispatch_relaunch_failed", "executor_dispatch_id": str(dispatch.id)},
                )
                continue
            if _record_replacement(
                session, dispatch, task_arn, replacement_task_arn, details, is_pull_failure=is_pull_failure
            ):
                recovered += 1
        if failures:
            states = preflight_dispatch_policies(session, {dispatch.benchmark_id for _, dispatch, _ in failures})
            share_executor_admission(session)
        else:
            states = {}
        for task_arn, dispatch, details in failures:
            message, error_type = _STOPPED_TASK_FAILURES[dispatch.status]
            if dispatch.status == ExecutorDispatchStatus.RUNNING:
                stop = requeue_stopped_dispatch(
                    session,
                    benchmark_id=dispatch.benchmark_id,
                    dispatch_id=dispatch.id,
                    task_ids=dispatch.assigned_task_ids or [],
                    states=states,
                    stopped_task_arn=task_arn,
                    error_message=f"{message}: {details}",
                    error_type=error_type,
                )
                session.commit()
                if stop is DispatchStop.RELAUNCH:
                    recovered += _relaunch_requeued_dispatch(session, dispatch)
                elif stop is DispatchStop.FAILED:
                    recovered += 1
                continue
            if record_dispatch_failure(
                session,
                benchmark_id=dispatch.benchmark_id,
                dispatch_id=dispatch.id,
                task_ids=dispatch.assigned_task_ids or [],
                states=states,
                error_message=f"{message}: {details}",
                producer="executor_dispatch",
                operation="dispatch_reconciliation",
                error_type=error_type,
                category=FailureCategory.INFRASTRUCTURE,
                cause_code="ECS_TASK_STOPPED",
                failure_reason="ECS_TASK_STOPPED",
                dispatch_status=dispatch.status,
                ecs_task_arn=task_arn,
            ):
                recovered += 1
    return recovered


def _relaunch_requeued_dispatch(session: Session, dispatch: ExecutorDispatch) -> int:
    try:
        replacement_task_arn = relaunch_dispatch(dispatch)
    except (DefinitiveLaunchFailure, BotoCoreError, ClientError, RuntimeError):
        _logger.warning(
            "executor_dispatch_relaunch_retry",
            extra={"event": "executor_dispatch_relaunch_retry", "executor_dispatch_id": str(dispatch.id)},
            exc_info=True,
        )
        return 0
    share_executor_admission(session)
    recorded = ExecutorDispatchRepository(session).record_requeued_launch(
        dispatch.id, replacement_task_arn, REQUEUED_AWAITING_LAUNCH
    )
    session.commit()
    if recorded:
        _logger.warning(
            "executor_dispatch_relaunched",
            extra={
                "event": "executor_dispatch_relaunched",
                "executor_dispatch_id": str(dispatch.id),
                "benchmark_id": str(dispatch.benchmark_id),
                "ecs_task_arn": replacement_task_arn,
                "relaunch_count": dispatch.relaunch_count + 1,
            },
        )
    return int(recorded)


def _launch_requeued_dispatches(session: Session) -> int:
    awaiting = [
        ExecutorDispatch.model_validate(row.model_dump())
        for row in ExecutorDispatchRepository(session).list_awaiting_relaunch(REQUEUED_AWAITING_LAUNCH)
    ]
    session.commit()
    return sum(_relaunch_requeued_dispatch(session, dispatch) for dispatch in awaiting)


def _reconcile_expired_dispatches(session: Session) -> int:
    repository = ExecutorDispatchRepository(session)
    now = repository.now()
    expired = [ExecutorDispatch.model_validate(row.model_dump()) for row in repository.list_expired(now)]
    states = preflight_dispatch_policies(session, {dispatch.benchmark_id for dispatch in expired})
    share_executor_admission(session)
    stopped_arns: list[str] = []
    recovered = 0
    for dispatch in expired:
        if record_dispatch_failure(
            session,
            benchmark_id=dispatch.benchmark_id,
            dispatch_id=dispatch.id,
            task_ids=dispatch.assigned_task_ids or [],
            states=states,
            error_message="Executor dispatch did not claim or renew its local lease before the deadline",
            producer="executor_dispatch",
            operation="dispatch_reconciliation",
            error_type="ExecutorDispatchDeadlineExpired",
            category=FailureCategory.INFRASTRUCTURE,
            cause_code="CLAIM_DEADLINE_EXPIRED"
            if dispatch.status == ExecutorDispatchStatus.QUEUED
            else "LEASE_EXPIRED",
            failure_reason="CLAIM_DEADLINE_EXPIRED"
            if dispatch.status == ExecutorDispatchStatus.QUEUED
            else "LEASE_EXPIRED",
            dispatch_status=dispatch.status,
            expired_before=now if dispatch.status == ExecutorDispatchStatus.RUNNING else None,
            claim_expired_before=now if dispatch.status == ExecutorDispatchStatus.QUEUED else None,
        ):
            recovered += 1
            if dispatch.ecs_task_arn:
                stopped_arns.append(dispatch.ecs_task_arn)
    if stopped_arns and os.environ.get("EXECUTOR_LAUNCHER") == "ecs":
        session.commit()
        stop_executor_tasks(stopped_arns, reason="Executor dispatch expired")
    return recovered


def recover_unowned_pending_tasks() -> None:
    with Session(engine) as session:
        recover_unowned_pending_tasks_in(session)


def recover_unowned_pending_tasks_in(session: Session) -> None:
    benchmarks = BenchmarkRepository(session).list_in_progress_with_pending_tasks()
    benchmark_ids = {benchmark.id for benchmark in benchmarks}
    for benchmark in benchmarks:
        failed = fail_unlisted_pending_tasks(session, benchmark)
        session.commit()
        if failed:
            _logger.warning(
                "Run %s had %d PENDING task(s) that no active executor dispatch lists, now ERROR: %s",
                benchmark.id,
                len(failed),
                ", ".join(failed),
                extra={"event": "pending_tasks_without_executor_failed", "benchmark_id": str(benchmark.id)},
            )

    states = preflight_dispatch_policies(session, benchmark_ids)
    for benchmark in benchmarks:
        if task_ids := unowned_pending_task_ids(session, benchmark, states):
            _logger.warning(
                "Run %s has %d PENDING task(s) that no active executor dispatch will run: %s",
                benchmark.id,
                len(task_ids),
                ", ".join(task_ids),
                extra={"event": "pending_tasks_without_executor", "benchmark_id": str(benchmark.id)},
            )


def recover_interrupted_local_dispatches() -> int:
    with Session(engine) as session:
        scheduler = SchedulerRepository(session)
        dispatches = [
            ExecutorDispatch.model_validate(dispatch.model_dump())
            for dispatch in ExecutorDispatchRepository(session).list_active()
            if dispatch.executor_artifact_uri.startswith("source:///")
        ]
        states = preflight_dispatch_policies(session, {dispatch.benchmark_id for dispatch in dispatches})
        for dispatch in dispatches:
            scheduler.handoff_dispatch_phases(dispatch.id)
        recovered = sum(
            record_dispatch_failure(
                session,
                benchmark_id=dispatch.benchmark_id,
                dispatch_id=dispatch.id,
                task_ids=dispatch.assigned_task_ids or [],
                states=states,
                error_message="Local Tracker stopped before the run finished",
                producer="executor_dispatch",
                operation="dispatch_reconciliation",
                error_type="LocalTrackerInterrupted",
                category=FailureCategory.INFRASTRUCTURE,
                cause_code="LOCAL_TRACKER_INTERRUPTED",
                failure_reason="LOCAL_TRACKER_INTERRUPTED",
                dispatch_status=dispatch.status,
            )
            for dispatch in dispatches
        )
        session.commit()
    return recovered


def reconcile_dispatches_once() -> int:
    with Session(engine) as session:
        ExecutorDispatchRepository(session).delete_terminal_payloads()
        session.commit()
    recovered = 0
    try:
        with Session(engine) as session:
            if os.environ["EXECUTOR_LAUNCHER"] == "ecs":
                recovered += _launch_requeued_dispatches(session)
                recovered += _reconcile_stopped_tasks(session)
                session.commit()
    finally:
        with Session(engine) as session:
            recovered += _reconcile_expired_dispatches(session)
            session.commit()
    return recovered


def run_dispatch_recovery_loop(
    stop_event: Event,
    *,
    interval_seconds: float = _RECONCILIATION_INTERVAL_SECONDS,
) -> None:
    while not stop_event.is_set():
        try:
            reconcile_dispatches_once()
        except Exception:
            _logger.exception(
                "executor_dispatch_recovery_failed",
                extra={"event": "automatic_dispatch_recovery_failed"},
            )
        try:
            recover_unowned_pending_tasks()
        except Exception:
            _logger.exception("pending_tasks_without_executor_report_failed")
        try:
            delete_finished_run_keys(engine)
        except Exception:
            _logger.exception("run_access_key_cleanup_failed")
        try:
            PolicyStore(engine).revoke_finished()
        except Exception:
            _logger.exception("egress_proxy_policy_cleanup_failed")
        try:
            with Session(engine) as session:
                RemoteGraderRepository(session).clear_expired_child_tokens()
                session.commit()
        except Exception:
            _logger.exception("remote_grader_token_cleanup_failed")
        stop_event.wait(interval_seconds)


class AutomaticDispatchRecovery:
    def __init__(
        self,
        *,
        interval_seconds: float = _RECONCILIATION_INTERVAL_SECONDS,
        shutdown_timeout_seconds: float = _SHUTDOWN_TIMEOUT_SECONDS,
    ) -> None:
        self._stop_event = Event()
        self._shutdown_timeout_seconds = shutdown_timeout_seconds
        self._thread = Thread(
            target=run_dispatch_recovery_loop,
            args=(self._stop_event,),
            kwargs={"interval_seconds": interval_seconds},
            name="executor-dispatch-recovery",
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._thread.join(self._shutdown_timeout_seconds)
        if self._thread.is_alive():
            _logger.error(
                "executor_dispatch_recovery_shutdown_timeout",
                extra={"event": "automatic_dispatch_recovery_shutdown_timeout"},
            )
