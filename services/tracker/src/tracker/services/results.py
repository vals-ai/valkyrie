import asyncio
import base64
import binascii
import json
from asyncio import CancelledError
from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from functools import partial
from typing import Any, Sequence
from uuid import UUID

import httpx
from sqlalchemy.engine import Connection, Engine
from sqlmodel import Session

from tracker.clients.projects import ProjectServiceUnavailableError
from tracker.database.models import (
    FINISHED_BENCHMARK_STATUSES,
    Benchmark,
    Org,
)
from tracker.database.session import database_call
from tracker.domain import BenchmarkStatus, TaskStatus, count_finished_tasks
from tracker.logging import get_logger
from tracker.observability.sentry import capture_exception
from tracker.repositories.benchmark import BenchmarkRepository, FinishedEvaluationRow
from tracker.repositories.fuzzy import fuzzy_matches_term, fuzzy_terms
from tracker.repositories.model_budget import ModelBudgetRepository
from tracker.repositories.project import ProjectRepository
from tracker.services.datasets.ref import HostedDataset
from tracker.services.model_budgets.policy import (
    confirmed_budget_controls_concurrency,
    quota_pause_label,
    run_budget_model,
    run_budget_policy,
)
from tracker.types import (
    AverageTaskBreakdown,
    BenchmarkDetails,
    BenchmarkTableRow,
    FetchBenchmarkResponse,
    FetchBenchmarksRequest,
    RunBudgetStatus,
)

logger = get_logger(__name__)
PROJECT_HANDLE_TIMEOUT = httpx.Timeout(2)


def benchmark_details(
    benchmark_row: Benchmark,
    breakdown: dict[TaskStatus, int],
    *,
    model_budget_uncapped: bool,
    admission_wait_reason: str | None,
    budget: RunBudgetStatus | None,
) -> BenchmarkDetails:
    return BenchmarkDetails(
        status=benchmark_row.status,
        model_budget_uncapped=model_budget_uncapped,
        admission_wait_reason=admission_wait_reason,
        budget=budget,
        started_at=benchmark_row.started_at,
        total_tasks=sum(breakdown.values()),
        finished_tasks=count_finished_tasks(breakdown),
        task_breakdown=breakdown,
        docent_reading_status=benchmark_row.docent_reading_status,
        docent_reading_url=benchmark_row.docent_reading_url,
    )


def benchmark_response(
    benchmark_row: Benchmark,
    breakdown: dict[TaskStatus, int],
    s3_bucket_url: str,
    storage_bucket: str | None,
    *,
    model_budget_uncapped: bool,
    admission_wait_reason: str | None,
    budget: RunBudgetStatus | None,
) -> FetchBenchmarkResponse:
    return FetchBenchmarkResponse(
        benchmark_name=benchmark_row.name,
        benchmark_id=benchmark_row.id,
        details=benchmark_details(
            benchmark_row,
            breakdown,
            model_budget_uncapped=model_budget_uncapped,
            admission_wait_reason=admission_wait_reason,
            budget=budget,
        ),
        s3_bucket_url=s3_bucket_url,
        storage_bucket=storage_bucket,
        label=benchmark_row.label,
        executor_release_id=benchmark_row.executor_release_id,
        current_execution_release_id=benchmark_row.current_execution_release_id,
        executor_artifact_digest=benchmark_row.executor_artifact_digest,
        executor_protocol_version=benchmark_row.executor_protocol_version,
        regraded_from_run_id=benchmark_row.arguments.regraded_from_run_id,
        regrade_skipped_task_ids=benchmark_row.arguments.regrade_skipped_task_ids,
        final_score=benchmark_row.final_evaluation.final_score if benchmark_row.final_evaluation else None,
        error_message=benchmark_row.error_message
        if benchmark_row.status in (BenchmarkStatus.ERROR, BenchmarkStatus.STOPPED)
        else None,
    )


def fetch_benchmark_response(
    benchmark_row: Benchmark,
    session: Session,
    s3_bucket_url: str,
    storage_bucket: str | None,
) -> FetchBenchmarkResponse:
    repository = BenchmarkRepository(session)
    breakdown = repository.task_state_counts([benchmark_row.id]).get(benchmark_row.id, {})
    policies = ModelBudgetRepository(session)
    waits = run_admission_waits([benchmark_row], repository, policies)
    response = benchmark_response(
        benchmark_row,
        breakdown,
        s3_bucket_url,
        storage_bucket,
        model_budget_uncapped=confirmed_budget_controls_concurrency(benchmark_row, policies),
        admission_wait_reason=waits[benchmark_row.id][1] if benchmark_row.id in waits else None,
        budget=None,
    )
    session.commit()
    return response


def run_admission_waits(
    runs: Sequence[Benchmark], benchmarks: BenchmarkRepository, policies: ModelBudgetRepository
) -> dict[UUID, tuple[int, str]]:
    waits = benchmarks.admission_waits([run.id for run in runs])
    models = {
        run.id: model
        for run in runs
        if run.status not in FINISHED_BENCHMARK_STATUSES and (model := run_budget_model(run)) is not None
    }
    pauses = policies.quota_pauses(set(models.values())) if models else {}
    for run_id, model in models.items():
        if model in pauses:
            waits[run_id] = (waits.get(run_id, (0, ""))[0], quota_pause_label(pauses[model]))
    return waits


def _run_budget_statuses(runs: Sequence[Benchmark], waits: dict[UUID, tuple[int, str]]) -> dict[UUID, RunBudgetStatus]:
    models: dict[str, list[UUID]] = defaultdict(list)
    for run in runs:
        if run.status not in FINISHED_BENCHMARK_STATUSES and (model := run_budget_model(run)) is not None:
            models[model].append(run.id)
    enabled = {
        run_id: policy
        for model, run_ids in models.items()
        if (policy := run_budget_policy(model, tuple(run_ids))) is not None
        for run_id in run_ids
    }
    return {
        run_id: RunBudgetStatus(
            used_tpm=policy.used_tpm,
            admission_limit_tpm=policy.admission_limit_tpm,
            holding_tasks=policy.holding_tasks.get(run_id, 0),
            waiting_tasks=waits[run_id][0] if run_id in waits else 0,
        )
        for run_id, policy in enabled.items()
    }


def _fetch_result_histories(
    session: Session,
    task_row_ids: Sequence[UUID],
    evaluation_rows: Sequence[tuple[UUID, datetime, dict[str, Any]]],
    org_id: UUID,
) -> dict[UUID, list[dict[str, Any]]]:
    error_rows = BenchmarkRepository(session).final_errors(org_id, task_row_ids)

    histories: dict[UUID, list[dict[str, Any]]] = {}
    for task_row_id, created_at, result in evaluation_rows:
        histories.setdefault(task_row_id, []).append({"created_at": created_at.isoformat(), "result": dict(result)})
    for task_row_id, created_at, error_message, category in error_rows:
        histories.setdefault(task_row_id, []).append(
            {
                "created_at": created_at.isoformat(),
                "error_message": error_message,
                "failure_category": category.value if category else None,
            }
        )

    for entries in histories.values():
        entries.sort(key=lambda entry: entry["created_at"], reverse=True)
    return histories


def fetch_evaluation_results(benchmark_id: UUID, session: Session, org_id: UUID) -> dict[str, dict[str, Any]]:
    results = BenchmarkRepository(session).finished_evaluations(org_id, benchmark_id)

    latest_results: list[FinishedEvaluationRow] = []
    historical_results: list[tuple[UUID, datetime, dict[str, Any]]] = []
    seen_task_row_ids: set[UUID] = set()
    for row in results:
        _evaluation_id, created_at, result, _exit_reason, task_row_id, _task_id, _task_breakdown = row
        if task_row_id not in seen_task_row_ids:
            latest_results.append(row)
            seen_task_row_ids.add(task_row_id)
        else:
            historical_results.append((task_row_id, created_at, result))

    latest_results.sort(
        key=lambda row: (row[1], row[0]),
        reverse=True,
    )

    histories = _fetch_result_histories(
        session,
        list(seen_task_row_ids),
        historical_results,
        org_id,
    )

    evaluation_results: dict[str, dict[str, Any]] = {}
    for _evaluation_id, _created_at, result, exit_reason, task_row_id, task_id, task_breakdown in latest_results:
        result_data = dict(result)
        result_data["agent_caused_exit_reason"] = exit_reason
        if task_breakdown is not None:
            result_data["task_breakdown"] = task_breakdown.model_dump()
        elif isinstance(benchmark_breakdown := result_data.get("task_breakdown"), dict):
            benchmark_breakdown = benchmark_breakdown.copy()
            benchmark_breakdown.pop("generation_elapsed_seconds", None)
            benchmark_breakdown.pop("external_service_credit_applied_seconds", None)
            result_data["task_breakdown"] = benchmark_breakdown
        task_history = histories.get(task_row_id, [])
        result_data["attempts"] = len(task_history) + 1
        if task_history:
            result_data["history"] = task_history
        evaluation_results[task_id] = result_data

    return evaluation_results


def fetch_final_score_inputs(session: Session, benchmark_row: Benchmark, org: Org) -> dict[str, dict[str, Any] | None]:
    return BenchmarkRepository(session).final_score_inputs(org.id, benchmark_row.id)


def fetch_average_task_breakdown(benchmark_id: UUID, session: Session, org_id: UUID) -> AverageTaskBreakdown | None:
    row = BenchmarkRepository(session).average_task_breakdown(org_id, benchmark_id)

    if all(v is None for v in row):
        return None

    return AverageTaskBreakdown(
        sandbox_build_duration=row[0],
        agent_run_duration=row[1],
        evaluation_run_duration=row[2],
        sandbox_run_duration=row[3],
    )


RESULT_POLL_INTERVAL = 5

_RunSnapshot = dict[UUID, tuple[Benchmark, dict[TaskStatus, int], bool, str | None, RunBudgetStatus | None]]


def _read_runs(bind: Engine | Connection | None, benchmark_ids: Sequence[UUID]) -> _RunSnapshot:
    with Session(bind=bind) as session:
        repository = BenchmarkRepository(session)
        breakdowns = repository.task_state_counts(benchmark_ids)
        rows = repository.list_with_final_evaluation(benchmark_ids)
        policies = ModelBudgetRepository(session)
        waits = run_admission_waits(rows, repository, policies)
        concurrency = {row.id: confirmed_budget_controls_concurrency(row, policies) for row in rows}
    budgets = _run_budget_statuses(rows, waits)
    return {
        row.id: (
            row,
            breakdowns.get(row.id, {}),
            concurrency[row.id],
            waits[row.id][1] if row.id in waits else None,
            budgets.get(row.id),
        )
        for row in rows
    }


class _ResultPoller:
    def __init__(self, bind: Engine | Connection | None) -> None:
        self._bind = bind
        self._subscribers: dict[UUID, set[asyncio.Queue[_RunSnapshot]]] = {}
        self._task: asyncio.Task[None] | None = None

    @asynccontextmanager
    async def subscribe(self, benchmark_id: UUID) -> AsyncIterator[asyncio.Queue[_RunSnapshot]]:
        updates: asyncio.Queue[_RunSnapshot] = asyncio.Queue(maxsize=1)
        self._subscribers.setdefault(benchmark_id, set()).add(updates)
        if self._task is None:
            self._task = asyncio.create_task(self._poll())
        try:
            yield updates
        finally:
            watchers = self._subscribers[benchmark_id]
            watchers.discard(updates)
            if not watchers:
                del self._subscribers[benchmark_id]
            if not self._subscribers and self._task is not None:
                self._task.cancel()
                self._task = None

    async def _poll(self) -> None:
        while True:
            await asyncio.sleep(RESULT_POLL_INTERVAL)
            benchmark_ids = list(self._subscribers)
            try:
                snapshot = await database_call(partial(_read_runs, self._bind, benchmark_ids))
            except Exception as error:
                logger.exception("Result stream poll failed for %d runs", len(benchmark_ids))
                capture_exception(error)
                continue
            for benchmark_id in benchmark_ids:
                for updates in self._subscribers.get(benchmark_id, ()):
                    if updates.full():
                        updates.get_nowait()
                    updates.put_nowait(snapshot)


_result_pollers: dict[Engine | Connection | None, _ResultPoller] = {}


async def stream_benchmark_results(
    benchmark_id: UUID,
    bind: Engine | Connection | None,
    s3_bucket_url: str,
    org_id: UUID,
    *,
    storage_bucket: str | None,
) -> AsyncGenerator[str]:
    EVENT_COMPLETE = "event: complete\ndata: {}\n\n"
    EVENT_ERROR = "event: error\ndata:"
    DATA_PREFIX = "data:"
    DISCONNECT = "event: disconnect\n\n"

    def stream_event(snapshot: _RunSnapshot) -> tuple[str, bool]:
        run = snapshot.get(benchmark_id)
        if run is None or run[0].org_id != org_id:
            return f"{EVENT_ERROR} {json.dumps({'error': 'Run not found'})}\n\n", True
        benchmark_row, breakdown, model_budget_uncapped, admission_wait_reason, budget = run
        response = benchmark_response(
            benchmark_row,
            breakdown,
            s3_bucket_url,
            storage_bucket,
            model_budget_uncapped=model_budget_uncapped,
            admission_wait_reason=admission_wait_reason,
            budget=budget,
        )
        data = f"{DATA_PREFIX} {response.model_dump_json()}\n\n"
        if benchmark_row.status in FINISHED_BENCHMARK_STATUSES:
            return data + EVENT_COMPLETE, True
        return data, False

    try:
        snapshot = await database_call(partial(_read_runs, bind, [benchmark_id]))
        async with _result_pollers.setdefault(bind, _ResultPoller(bind)).subscribe(benchmark_id) as updates:
            while True:
                event, complete = stream_event(snapshot)
                yield event
                if complete:
                    break
                snapshot = await updates.get()
    except CancelledError:
        logger.info("Client disconnected from benchmark %s stream", benchmark_id)
        yield DISCONNECT


class InvalidCursorError(ValueError):
    pass


def encode_cursor(started_at: datetime, row_id: UUID) -> str:
    payload = json.dumps({"started_at": started_at.isoformat(), "id": str(row_id)})
    return base64.urlsafe_b64encode(payload.encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    padded = cursor + "=" * (-len(cursor) % 4)
    try:
        payload = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
        return datetime.fromisoformat(payload["started_at"]), UUID(payload["id"])
    except (binascii.Error, UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        raise InvalidCursorError("Invalid benchmark cursor") from exc


def fetch_filtered_benchmark_rows(
    request: FetchBenchmarksRequest, session: Session, org: Org
) -> tuple[Sequence[Benchmark], int | None, str | None]:

    repository = BenchmarkRepository(session)
    project_id = None if request.project is None else ProjectRepository(session).resolve(org.id, request.project).id
    search_projects = _search_projects(ProjectRepository(session), org.id, request.q)
    if request.cursor is not None:
        after = decode_cursor(request.cursor) if request.cursor else None
        benchmark_rows = repository.list_filtered(
            request,
            org.id,
            limit=request.limit + 1,
            after=after,
            project_id=project_id,
            search_projects=search_projects,
        )

        next_cursor: str | None = None
        if len(benchmark_rows) > request.limit:
            benchmark_rows = benchmark_rows[: request.limit]
            last_row = benchmark_rows[-1]
            next_cursor = encode_cursor(last_row.started_at, last_row.id)

        return benchmark_rows, None, next_cursor

    total_count = repository.count_filtered(request, org.id, project_id=project_id, search_projects=search_projects)

    if not total_count:
        return [], 0, None

    benchmark_rows = repository.list_filtered(
        request,
        org.id,
        limit=request.limit,
        offset=request.offset,
        project_id=project_id,
        search_projects=search_projects,
    )

    return benchmark_rows, total_count, None


def _search_projects(projects: ProjectRepository, org_id: UUID, q: str | None) -> dict[str, list[UUID]]:
    if not (terms := fuzzy_terms(q)):
        return {}
    try:
        rows = projects.list_all(org_id, include_archived=True)
    except ProjectServiceUnavailableError:
        return {}
    return {term: [row.id for row in rows if fuzzy_matches_term(f"{row.handle} {row.name}", term)] for term in terms}


def _task_subsets(repository: BenchmarkRepository, org_id: UUID, benchmarks: Sequence[Benchmark]) -> dict[UUID, bool]:
    arguments = {b.id: b.arguments for b in benchmarks}
    found = arguments
    while (
        wanted := {
            source
            for args in found.values()
            if (source := args.regraded_from_run_id) is not None and not args.regrade_skipped_task_ids
        }
        - arguments.keys()
    ):
        found = {b.id: b.arguments for b in repository.list_by_ids(org_id, list(wanted))}
        arguments.update(found)

    def subset(run_id: UUID) -> bool:
        args = arguments.get(run_id)
        if args is None:
            return False
        if args.regraded_from_run_id is None:
            return bool(args.task_ids or args.slice_str)
        return bool(args.regrade_skipped_task_ids) or subset(args.regraded_from_run_id)

    return {b.id: subset(b.id) for b in benchmarks}


def build_benchmark_table_rows(
    benchmarks: Sequence[Benchmark], session: Session, org_id: UUID
) -> list[BenchmarkTableRow]:
    if not benchmarks:
        return []

    repository = BenchmarkRepository(session)
    benchmark_ids = [b.id for b in benchmarks]
    counts_by_bench = repository.task_state_counts(benchmark_ids)
    project_ids = repository.newest_project_ids(org_id, benchmark_ids)
    subsets = _task_subsets(repository, org_id, benchmarks)

    rows: list[BenchmarkTableRow] = []
    for b in benchmarks:
        counts = counts_by_bench.get(b.id, {})
        arguments = b.arguments.with_dataset_metadata()
        ref = b.arguments.dataset_ref
        dataset_version = (
            arguments.dataset_version if isinstance(ref, HostedDataset) and ref.revision is not None else None
        )
        rows.append(
            BenchmarkTableRow(
                id=b.id,
                name=b.name,
                agent_name=b.arguments.contract.name,
                label=b.label,
                archived_at=b.archived_at,
                model=b.arguments.contract.model,
                dataset=arguments.dataset or "default",
                dataset_version=dataset_version.id if dataset_version is not None else None,
                task_subset=subsets[b.id],
                executor_release_id=b.executor_release_id,
                current_execution_release_id=b.current_execution_release_id,
                executor_artifact_digest=b.executor_artifact_digest,
                executor_protocol_version=b.executor_protocol_version,
                error_message=b.error_message if b.status == BenchmarkStatus.ERROR else None,
                started_by_email=b.started_by_email,
                started_at=b.started_at,
                finished_at=b.finished_at,
                status=b.status,
                total_tasks=sum(counts.values()),
                finished_tasks=count_finished_tasks(counts),
                task_state_counts={k.value: v for k, v in counts.items()},
                final_score=b.final_evaluation.final_score if b.final_evaluation else None,
                group_id=b.group_id,
                variant_id=b.variant_id,
            )
        )
    if not project_ids:
        return rows
    session.rollback()
    try:
        projects = ProjectRepository(session).list_all(org_id, True, True, timeout=PROJECT_HANDLE_TIMEOUT)
    except (ProjectServiceUnavailableError, httpx.HTTPError) as error:
        logger.warning("Project handle lookup failed: %s", type(error).__name__)
        return rows
    handles = {project.id: project.handle for project in projects}
    for row in rows:
        if row.id in project_ids:
            row.project_handle = handles.get(project_ids[row.id])
    return rows
