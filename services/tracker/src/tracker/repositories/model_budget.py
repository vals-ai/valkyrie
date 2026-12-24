from collections.abc import Collection
from datetime import datetime
from time import monotonic
from typing import Annotated, cast
from uuid import UUID

from fastapi import Depends
from sqlalchemy import delete, text, tuple_
from sqlalchemy import select as sa_select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import aliased
from sqlmodel import Session, col, func, select

from model_budget_wire import ClaimFinish, ClaimOutcome, HistoryAttempt, HistoryCursor, StartupHistoryFinish
from tracker.database.models import (
    Benchmark,
    BenchmarkStatus,
    ErrorResult,
    ExecutorDispatch,
    ExecutorDispatchStatus,
    ModelBudgetAttemptFinish,
    ModelBudgetAttemptOutcome,
    ModelBudgetPolicyState,
    Task,
)
from tracker.database.session import get_session
from tracker.domain import RUNNABLE_TASK_STATUSES, TaskStatus
from tracker.executor.control_queue import task_attempt_id
from tracker.repositories.advisory_lock import advisory_lock_key
from tracker.types import ModelBudgetDispatchScope, ModelBudgetGrantBinding

_CLAIM_FENCE_KEY = 816376413065400731


def history_attempts(session: Session, cursor: HistoryCursor, source: str) -> list[HistoryAttempt]:
    rows = session.connection().execute(
        text(
            """SELECT t.id AS task_row_id, t.task_id, b.id::text AS run_id, b.name AS benchmark_name,
                      t.started_at AT TIME ZONE 'UTC' AS started_at, t.finished_at AT TIME ZONE 'UTC' AS finished_at,
                      b.arguments->'contract'->>'model' AS model_key
               FROM task t JOIN benchmark b ON b.id = t.benchmark
               WHERE t.status = 'FINISHED' AND t.started_at <= t.finished_at
                 AND t.finished_at <= (:through AT TIME ZONE 'UTC')
                 AND (t.finished_at, t.id) >
                     (coalesce(CAST(:after_finished_at AS timestamptz) AT TIME ZONE 'UTC', '-infinity'),
                      CAST(:after_task_id AS uuid))
                 AND b.arguments->'contract'->>'model' <> ''
                 AND (b.arguments->'contract'->'kwargs'->>'model' = b.arguments->'contract'->>'model') IS NOT FALSE
                 AND (b.model_budget_binding->>'model_key' = b.arguments->'contract'->>'model') IS NOT FALSE
                 AND (b.model_budget_binding->>'gateway_source' = :source) IS NOT FALSE
               ORDER BY t.finished_at, t.id LIMIT 500"""
        ),
        {**cursor.model_dump(), "source": source},
    )
    return [
        HistoryAttempt(**row, attempt_id=task_attempt_id(row["task_row_id"], row["started_at"]))
        for row in rows.mappings()
    ]


class ModelBudgetRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session

    def lock_task_row(self, task_row_id: UUID) -> Task | None:
        return self._session.exec(select(Task).where(Task.id == task_row_id).with_for_update()).one_or_none()

    def benchmark_name(self, benchmark_id: UUID) -> str:
        return self._session.get_one(Benchmark, benchmark_id).name

    def policy_state(self, model_key: str, *, lock: bool) -> ModelBudgetPolicyState | None:
        return self._session.get(ModelBudgetPolicyState, model_key, populate_existing=True, with_for_update=lock)

    def known_enabled(self, model_key: str) -> bool:
        state = self.policy_state(model_key, lock=False)
        return state is not None and state.enabled

    def fail_pending_attempt(self, task: Task, attempt_id: str, message: str, now: datetime) -> None:
        task.status = TaskStatus.ERROR
        task.finished_at = now
        task.phase_started_at = now
        task.admission_wait_reason = None
        self._session.add(ErrorResult(org_id=task.org_id, task=task.id, attempt_id=attempt_id, error_message=message))

    def set_cycle_timeouts(self, deadline: float | None = None) -> None:
        remaining = 2000 if deadline is None else min(2000, int((deadline - monotonic()) * 1000))
        if remaining <= 0:
            raise TimeoutError("Model Budget admission cycle exceeded its deadline")
        self._session.connection().execute(
            text(
                "SELECT set_config('lock_timeout', :lock, true), set_config('statement_timeout', :statement, true),"
                " set_config('idle_in_transaction_session_timeout', :statement, true)"
            ),
            {"lock": f"{min(1000, remaining)}ms", "statement": f"{remaining}ms"},
        )

    def fence_claim_batch(self, *, shared: bool) -> None:
        function = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
        self._session.connection().execute(text(f"SELECT {function}(:key)"), {"key": _CLAIM_FENCE_KEY})

    def fence_policy_state(self, *, shared: bool) -> None:
        function = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
        self._session.connection().execute(
            text(f"SELECT {function}(:key)"), {"key": advisory_lock_key("model-budget-policy-state")}
        )

    def try_fence_scheduler_writeback(self, resource_id: str) -> bool:
        return bool(
            self._session.connection()
            .execute(text("SELECT pg_try_advisory_xact_lock_shared(:key)"), {"key": advisory_lock_key(resource_id)})
            .scalar_one()
        )

    def active_dispatch_scopes(self) -> list[ModelBudgetDispatchScope]:
        return [
            scope
            for scope in self._session.exec(
                select(col(ExecutorDispatch.model_budget_scope))
                .join(Benchmark, col(Benchmark.id) == col(ExecutorDispatch.benchmark_id))
                .where(
                    col(Benchmark.status) == BenchmarkStatus.IN_PROGRESS,
                    col(ExecutorDispatch.status) == ExecutorDispatchStatus.RUNNING,
                    col(ExecutorDispatch.model_budget_scope).is_not(None),
                )
            )
            if scope is not None
        ]

    def claim_attempts(self) -> list[tuple[UUID, str, ModelBudgetGrantBinding]]:
        binding = col(Task.model_budget_grant_binding)
        statement = (
            select(col(Task.benchmark), col(Task.task_id), binding)
            .where(col(Task.status).in_(RUNNABLE_TASK_STATUSES) | binding["shed_stop_pending"].as_boolean().is_(True))
            .where(binding["attempt_id"].as_string().is_not(None))
        )
        return cast(list[tuple[UUID, str, ModelBudgetGrantBinding]], list(self._session.exec(statement)))

    def record_outcome(self, task_row_id: UUID, binding: ModelBudgetGrantBinding, *, adopted: bool) -> None:
        self._session.connection().execute(
            insert(ModelBudgetAttemptOutcome)
            .values(
                task_row_id=task_row_id,
                attempt_id=binding.attempt_id,
                model_key=binding.model_key,
                workload_key=binding.workload_key,
                adopted=adopted,
            )
            .on_conflict_do_nothing()
        )

    def pending_outcomes(self) -> tuple[list[tuple[UUID, ClaimOutcome]], bool]:
        rows = self._session.exec(
            select(ModelBudgetAttemptOutcome, col(Task.benchmark), col(Task.task_id))
            .join(Task, col(Task.id) == col(ModelBudgetAttemptOutcome.task_row_id))
            .order_by(col(ModelBudgetAttemptOutcome.task_row_id), col(ModelBudgetAttemptOutcome.attempt_id))
            .limit(1001)
        ).all()
        return [
            (
                row.task_row_id,
                ClaimOutcome(
                    run_id=str(run_id),
                    task_id=task_id,
                    attempt_id=row.attempt_id,
                    model_key=row.model_key,
                    workload_key=row.workload_key,
                    adopted=row.adopted,
                ),
            )
            for row, run_id, task_id in rows[:1000]
        ], len(rows) <= 1000

    def acknowledge_outcomes(self, identities: list[tuple[UUID, str]]) -> None:
        if identities:
            self._session.connection().execute(
                delete(ModelBudgetAttemptOutcome).where(
                    tuple_(col(ModelBudgetAttemptOutcome.task_row_id), col(ModelBudgetAttemptOutcome.attempt_id)).in_(
                        identities
                    )
                )
            )

    def record_finish(
        self, task_row_id: UUID, attempt_id: str, finished_at: datetime, history: StartupHistoryFinish | None = None
    ) -> None:
        self._session.connection().execute(
            insert(ModelBudgetAttemptFinish)
            .values(task_row_id=task_row_id, attempt_id=attempt_id, finished_at=finished_at, startup_history=history)
            .on_conflict_do_nothing()
        )

    def pending_finishes(self) -> list[tuple[UUID, ClaimFinish]]:
        pending = self._session.connection().execute(
            sa_select(
                col(ModelBudgetAttemptFinish.task_row_id),
                col(Task.benchmark),
                col(Task.task_id),
                col(ModelBudgetAttemptFinish.attempt_id),
                col(ModelBudgetAttemptFinish.finished_at),
                col(ModelBudgetAttemptFinish.startup_history),
            )
            .join(Task, col(Task.id) == col(ModelBudgetAttemptFinish.task_row_id))
            .order_by(col(ModelBudgetAttemptFinish.finished_at))
            .limit(1000)
        )
        return [
            (
                row_id,
                ClaimFinish(
                    run_id=str(run_id),
                    task_id=task_id,
                    attempt_id=attempt_id,
                    task_finished_at=finished_at,
                    startup_history=history,
                ),
            )
            for row_id, run_id, task_id, attempt_id, finished_at, history in pending
        ]

    def acknowledge_finishes(self, identities: list[tuple[UUID, str]]) -> None:
        if not identities:
            return
        self._session.connection().execute(
            delete(ModelBudgetAttemptFinish).where(
                tuple_(col(ModelBudgetAttemptFinish.task_row_id), col(ModelBudgetAttemptFinish.attempt_id)).in_(
                    identities
                )
            )
        )

    def known_enabled_keys(self, model_keys: Collection[str]) -> set[str]:
        return set(
            self._session.exec(
                select(col(ModelBudgetPolicyState.model_key)).where(
                    col(ModelBudgetPolicyState.model_key).in_(model_keys), col(ModelBudgetPolicyState.enabled).is_(True)
                )
            )
        )

    def enabled_quota_policies(self, model_keys: Collection[str]) -> dict[str, tuple[str, int | None]]:
        return {
            model_key: (quota_key or model_key, policy_revision)
            for model_key, quota_key, policy_revision in self._session.exec(
                select(
                    col(ModelBudgetPolicyState.model_key),
                    col(ModelBudgetPolicyState.quota_key),
                    col(ModelBudgetPolicyState.policy_revision),
                ).where(
                    col(ModelBudgetPolicyState.model_key).in_(model_keys), col(ModelBudgetPolicyState.enabled).is_(True)
                )
            )
        }

    def enabled_quota_keys(self, model_keys: Collection[str]) -> dict[str, str]:
        return {model_key: quota_key for model_key, (quota_key, _) in self.enabled_quota_policies(model_keys).items()}

    def set_quota_pause(
        self,
        quota_key: str,
        reason: str | None,
        *,
        observed_at: datetime,
        deadline: float | None = None,
    ) -> bool:
        state = self._session.get(ModelBudgetPolicyState, quota_key, populate_existing=True, with_for_update=True)
        if state is None and reason is not None:
            if deadline is not None:
                self.set_cycle_timeouts(deadline)
            self._session.connection().execute(
                insert(ModelBudgetPolicyState).values(model_key=quota_key, enabled=False).on_conflict_do_nothing()
            )
            if deadline is not None:
                self.set_cycle_timeouts(deadline)
            state = self._session.get(ModelBudgetPolicyState, quota_key, populate_existing=True, with_for_update=True)
        if state is None:
            return False
        if state.pause_observed_at is not None and state.pause_observed_at >= observed_at:
            return False
        newly_paused = state.pause_reason is None and reason is not None
        state.pause_reason = reason
        state.pause_observed_at = observed_at
        return newly_paused

    def quota_pauses(self, model_keys: Collection[str]) -> dict[str, str]:
        quota = aliased(ModelBudgetPolicyState)
        return {
            model_key: reason
            for model_key, reason in self._session.exec(
                select(col(ModelBudgetPolicyState.model_key), col(quota.pause_reason))
                .join(
                    quota,
                    col(quota.model_key)
                    == func.coalesce(col(ModelBudgetPolicyState.quota_key), col(ModelBudgetPolicyState.model_key)),
                )
                .where(
                    col(ModelBudgetPolicyState.enabled).is_(True), col(ModelBudgetPolicyState.model_key).in_(model_keys)
                )
            )
            if reason is not None
        }

    def commit_operator_policy(
        self,
        members: set[str],
        enabled: bool,
        revision: int | None,
        pending_enabled_members: set[str],
        *,
        quota_key: str | None,
    ) -> tuple[set[str], set[str]]:
        updated: set[str] = self.remember(members, enabled, revision, quota_key=quota_key) if members else set()
        pending: set[str] = self.remember(pending_enabled_members, True, revision) if pending_enabled_members else set()
        self._session.commit()
        return updated, pending

    def remember(
        self, members: Collection[str], enabled: bool, revision: int | None = None, *, quota_key: str | None = None
    ) -> set[str]:
        self.fence_policy_state(shared=False)
        statement = insert(ModelBudgetPolicyState).values(
            [
                {"model_key": key, "enabled": enabled, "policy_revision": revision, "quota_key": quota_key}
                for key in sorted(members)
            ]
        )
        stored = col(ModelBudgetPolicyState.policy_revision)
        where = stored.is_(None)
        if revision is not None:
            where = where | (stored < revision)
            if quota_key is not None:
                where = where | (
                    (stored == revision)
                    & (col(ModelBudgetPolicyState.enabled) == enabled)
                    & col(ModelBudgetPolicyState.quota_key).is_distinct_from(quota_key)
                )
        return set(
            self._session.exec(
                statement.on_conflict_do_update(
                    index_elements=["model_key"],
                    set_={
                        "enabled": enabled,
                        "policy_revision": revision,
                        "quota_key": func.coalesce(statement.excluded.quota_key, col(ModelBudgetPolicyState.quota_key)),
                    },
                    where=where,
                ).returning(col(ModelBudgetPolicyState.model_key))
            ).scalars()
        )


ModelBudgetRepositoryDependency = Annotated[ModelBudgetRepository, Depends(ModelBudgetRepository)]
