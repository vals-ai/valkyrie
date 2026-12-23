from __future__ import annotations

import asyncio
import json
import random
from collections import Counter
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from valkyrie.sdk.models import (
    BenchmarkDetails,
    BenchmarkStatus,
    BenchmarkStatusEntry,
    BenchmarkTableRow,
    DatasetResponse,
    DatasetTaskResponse,
    DocentReadingStatus,
    ExecutionOutcome,
    FailureCategory,
    FetchBenchmarkResponse,
    GradingOutcome,
    LogEvent,
    SingleTaskResponse,
    TaskArtifactsResponse,
    TasksResponse,
    TaskStatus,
    TaskSummary,
)

from valkyrie.tui.source import ACTIVE_TASKS, FINAL_STATUSES, TASK_PAGE_LIMIT, TRIAGE_ORDER, Environment, TaskTrace

FIXTURES = Path(__file__).parent / "fixtures"

ERRORS = [
    (FailureCategory.INFRASTRUCTURE, "dockerd not ready after 120s", 30),
    (FailureCategory.INFRASTRUCTURE, "Container killed: OOMKilled (memory limit 8 GiB)", 8),
    (FailureCategory.INFRASTRUCTURE, "Sandbox creation timed out after 600s (daytona)", 5),
    (FailureCategory.AGENT, "Agent exited with code 1", 10),
    (FailureCategory.AGENT, "Required output artifact /tmp/valkyrie/patch.diff was not produced", 6),
    (FailureCategory.AGENT, "Agent exceeded the 3600s time limit", 4),
    (FailureCategory.BENCHMARK_SERVICE, "Benchmark service returned 502 Bad Gateway from POST /evaluate", 5),
    (FailureCategory.UNKNOWN, "KeyError: 'test_results'", 2),
]

SWEBENCH_REPOS = [
    "django__django",
    "sympy__sympy",
    "astropy__astropy",
    "scikit-learn__scikit-learn",
    "matplotlib__matplotlib",
    "sphinx-doc__sphinx",
    "pytest-dev__pytest",
    "pydata__xarray",
    "psf__requests",
    "pylint-dev__pylint",
]
TASK_NAMES = {
    "terminal": [
        "fix-git",
        "build-linux-kernel-qemu",
        "crack-7z-hash",
        "sqlite-with-gcov",
        "train-fasttext",
        "configure-git-webserver",
        "hf-model-inference",
        "openssl-selfsigned-cert",
        "polyglot-c-py",
        "kv-store-grpc",
        "write-compressor",
        "path-tracing",
        "chess-best-move",
        "regex-log",
        "count-dataset-tokens",
        "pytorch-model-cli",
        "qemu-startup",
        "fix-pandas-version",
        "nginx-request-logging",
        "password-recovery",
    ],
    "aider": [
        f"{language}-{exercise}"
        for language in ("python", "rust", "go", "cpp", "java", "javascript")
        for exercise in ("bowling", "forth", "bank-account", "react", "zipper", "grep", "poker", "dominoes")
    ],
    "tau": [f"{domain}-{number}" for domain in ("airline", "retail", "telecom") for number in range(50)],
    "mle": [
        "spaceship-titanic",
        "aerial-cactus-identification",
        "denoising-dirty-documents",
        "dog-breed-identification",
        "jigsaw-toxic-comment",
        "leaf-classification",
        "plant-pathology-2020",
        "random-acts-of-pizza",
        "spooky-author-identification",
        "tabular-playground-may-2022",
        "detecting-insults-in-social-commentary",
        "histopathologic-cancer-detection",
        "mlsp-2013-birds",
        "new-york-city-taxi-fare-prediction",
        "siim-isic-melanoma-classification",
        "tweet-sentiment-extraction",
        "us-patent-phrase-matching",
        "ranzcr-clip-catheter-line",
        "google-quest-challenge",
        "text-normalization-challenge",
        "whale-categorization",
        "nomad2018-transparent-conductors",
    ],
}
AGENT_STEPS = [
    "read_file {path}",
    'grep -rn "{symbol}" {directory}',
    "run pytest {test} -x -q",
    "edit {path} (+{added} -{removed})",
    "think: {symbol} returns None when the input is empty, which the caller never checks",
    "list_dir {directory}",
]
PATHS = ["src/core/query.py", "src/core/expressions.py", "lib/utils/encoding.py", "src/io/reader.py"]
TESTS = ["tests/test_query.py", "tests/regression/test_issue.py", "tests/io/test_reader.py"]
SYMBOLS = ["resolve_expression", "_combine", "as_sql", "get_prep_value", "parse_header"]
DIRECTORIES = ["src/core", "lib/utils", "tests", "src/io"]


@dataclass
class _Task:
    task_id: str
    status: TaskStatus
    started_at: datetime
    finished_at: datetime | None = None
    error: tuple[FailureCategory, str] | None = None
    resolved: bool = False


@dataclass
class _Run:
    row: BenchmarkTableRow
    tasks: list[_Task]
    concurrency: int


class FakeSource:
    environment = Environment("fake", "built-in sample data")

    def __init__(self, *, clock: Callable[[], datetime] | None = None, follow: bool = True, seed: int = 7) -> None:
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self.follow = follow
        self._rng = random.Random(seed)
        self._last_tick = self._clock()
        fixture = json.loads((FIXTURES / "runs.json").read_text())
        offset = self._last_tick - datetime.fromisoformat(fixture["captured_at"])
        rows = [BenchmarkTableRow.model_validate(raw) for raw in fixture["runs"]]
        self._runs = [self._load_run(row, offset) for row in rows]

    async def runs(self, since: datetime, limit: int) -> list[BenchmarkTableRow]:
        self._advance()
        rows = [self._row(run) for run in self._runs]
        recent = [row for row in rows if row.started_at > since][:limit]
        shown = {row.id for row in recent}
        return recent + [row for row in rows if row.id not in shown and row.status not in FINAL_STATUSES]

    async def statuses(self, run_ids: Sequence[UUID]) -> list[BenchmarkStatusEntry]:
        self._advance()
        wanted = set(run_ids)
        return [
            BenchmarkStatusEntry.model_validate(self._row(run).model_dump())
            for run in self._runs
            if run.row.id in wanted
        ]

    async def datasets(self) -> list[DatasetResponse]:
        now = self._clock()
        return [
            DatasetResponse(
                benchmark="aider",
                name="polyglot",
                description="Polyglot coding exercises from the Aider benchmark",
                created_by_email="ada@vals.ai",
                created_at=now - timedelta(days=12),
                updated_at=now - timedelta(days=2),
            ),
            DatasetResponse(
                benchmark="swe-bench",
                name="lite",
                description="A 300-issue subset of SWE-bench",
                created_by_email="ada@vals.ai",
                created_at=now - timedelta(days=9),
                updated_at=now - timedelta(days=9),
            ),
            DatasetResponse(
                benchmark="swe-bench",
                name="verified",
                description="Human-verified GitHub issues from SWE-bench",
                created_by_email="grace@vals.ai",
                created_at=now - timedelta(days=5),
                updated_at=now - timedelta(hours=7),
            ),
            DatasetResponse(
                benchmark="terminal-bench",
                name="core",
                description="",
                created_by_email=None,
                created_at=now - timedelta(minutes=40),
                updated_at=now - timedelta(minutes=40),
            ),
        ]

    async def dataset_tasks(self, benchmark: str, dataset: str) -> list[DatasetTaskResponse]:
        return [
            DatasetTaskResponse(
                task_id=f"{dataset}-{number:03}", digest=f"sha256:{number:064x}", size=4096 * number + 512
            )
            for number in range(1, 6)
        ]

    async def agents(self) -> list[str]:
        return sorted({run.row.agent_name for run in self._runs} | {"openhands", "codex-cli", "swe-agent"})

    async def benchmarks(self) -> list[str]:
        return sorted({run.row.name for run in self._runs} | {"terminal-bench", "swebench-verified", "aider-polyglot"})

    async def watch_run(self, run_id: UUID) -> AsyncIterator[FetchBenchmarkResponse]:
        run = self._run(run_id)
        last: FetchBenchmarkResponse | None = None
        while True:
            self._advance()
            snapshot = self._snapshot(run)
            if snapshot != last:
                yield snapshot
                last = snapshot
            if not self.follow or run.row.status in FINAL_STATUSES:
                return
            await asyncio.sleep(1)

    async def tasks(self, run_id: UUID) -> TasksResponse:
        self._advance()
        run = self._run(run_id)
        ordered = sorted(run.tasks, key=lambda task: TRIAGE_ORDER.index(task.status))
        summaries = [self._summary(run, task) for task in ordered[:TASK_PAGE_LIMIT]]
        return TasksResponse(tasks=summaries, total_count=len(run.tasks))

    async def task(self, run_id: UUID, task_id: str) -> SingleTaskResponse:
        run = self._run(run_id)
        task = self._task(run, task_id)
        summary = self._summary(run, task)
        evaluation = self._evaluation(run, task) if task.status == TaskStatus.FINISHED else None
        return SingleTaskResponse(**summary.model_dump(), evaluation_result=evaluation)

    async def trajectory(self, run_id: UUID, task_id: str) -> TaskTrace | None:
        self._advance()
        run = self._run(run_id)
        task = self._task(run, task_id)
        if task.status in (TaskStatus.PENDING, TaskStatus.BUILDING):
            return None
        rng = random.Random(f"trace:{run.row.id}/{task.task_id}")
        count = rng.randint(4, 10)
        if task.status == TaskStatus.IN_PROGRESS:
            count = max(2, count // 2)
        steps: list[dict[str, Any]] = []
        total_prompt = 0
        total_completion = 0
        for index in range(1, count + 1):
            path = rng.choice(PATHS)
            test = rng.choice(TESTS)
            symbol = rng.choice(SYMBOLS)
            prompt_tokens = rng.randint(1200, 4800)
            completion_tokens = rng.randint(180, 900)
            total_prompt += prompt_tokens
            total_completion += completion_tokens
            timestamp = (task.started_at + timedelta(seconds=55 + index * 18)).isoformat()
            if index == 1:
                step = {
                    "step_id": index,
                    "source": "agent",
                    "timestamp": timestamp,
                    "model_name": run.row.model or "default",
                    "reasoning_content": f"Inspecting {path} to locate {symbol} handling on empty inputs.",
                    "message": f"Reading {path} and searching callers of {symbol}.",
                    "tool_calls": [
                        {"tool_call_id": f"tc_{index}", "function_name": "read_file", "arguments": {"path": path}}
                    ],
                    "observation": {
                        "results": [
                            {
                                "source_call_id": f"tc_{index}",
                                "content": f"def {symbol}(value):\n    return value.strip()",
                            }
                        ]
                    },
                    "metrics": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens},
                }
            elif index == count and task.status == TaskStatus.FINISHED:
                step = {
                    "step_id": index,
                    "source": "agent",
                    "timestamp": timestamp,
                    "model_name": run.row.model or "default",
                    "message": f"All tests in {test} pass. Submitting patch.",
                    "tool_calls": [
                        {
                            "tool_call_id": f"tc_{index}",
                            "function_name": "bash",
                            "arguments": {"command": f"pytest {test} -q"},
                        }
                    ],
                    "observation": {"results": [{"source_call_id": f"tc_{index}", "content": "3 passed in 0.42s"}]},
                    "metrics": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens},
                }
            else:
                step = {
                    "step_id": index,
                    "source": "agent",
                    "timestamp": timestamp,
                    "model_name": run.row.model or "default",
                    "message": f"Updating {path} and running {test}.",
                    "tool_calls": [
                        {
                            "tool_call_id": f"tc_{index}",
                            "function_name": "edit_file",
                            "arguments": {"path": path, "symbol": symbol},
                        }
                    ],
                    "observation": {"results": [{"source_call_id": f"tc_{index}", "content": "Applied edit cleanly."}]},
                    "metrics": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens},
                }
            steps.append(step)
        return TaskTrace(
            path=f"{task.task_id}/atif/trajectory.json",
            steps=steps,
            final_metrics={
                "total_steps": len(steps),
                "total_prompt_tokens": total_prompt,
                "total_completion_tokens": total_completion,
                "total_cost_usd": round((total_prompt * 0.000003) + (total_completion * 0.000015), 4),
            },
            agent={"name": run.row.agent_name, "model_name": run.row.model or ""},
        )

    async def task_artifacts(self, run_id: UUID, task_id: str) -> TaskArtifactsResponse | None:
        run = self._run(run_id)
        task = self._task(run, task_id)
        if task.status == TaskStatus.PENDING:
            return None
        return TaskArtifactsResponse(
            cloudwatch_url=f"https://logs.example.com/runs/{run.row.id}/tasks/{task.task_id}",
            agent_output_url=None,
            agent_output_expires_in=None,
            agent_output_zip_url=f"https://artifacts.example.com/{run.row.id}/{task.task_id}/agent_output.zip",
            agent_output_zip_expires_in=3600,
        )

    async def start_run(
        self,
        *,
        benchmark: str,
        agent: str,
        model: str | None = None,
        provider: str | None = None,
        concurrency: int = 5,
        dataset: str | None = None,
        label: str | None = None,
    ) -> BenchmarkTableRow:
        now = self._clock()
        run_id = uuid5(NAMESPACE_URL, f"fake-start/{benchmark}/{agent}/{now.isoformat()}/{len(self._runs)}")
        rng = random.Random(str(run_id))
        ids = _task_ids(benchmark, 12, rng)
        tasks = [
            _Task(task_id, TaskStatus.BUILDING if index < min(concurrency, 2) else TaskStatus.PENDING, now)
            for index, task_id in enumerate(ids)
        ]
        row = BenchmarkTableRow(
            id=run_id,
            name=benchmark,
            agent_name=agent,
            model=model or None,
            started_at=now,
            finished_at=None,
            status=BenchmarkStatus.IN_PROGRESS,
            total_tasks=len(tasks),
            finished_tasks=0,
            task_state_counts={},
            started_by_email="operator@vals.ai",
            label=label or (f"dataset:{dataset}" if dataset else None),
        )
        created = _Run(row, tasks, concurrency=max(concurrency, 1))
        self._runs.insert(0, created)
        return self._row(created)

    async def stop_run(self, run_id: UUID, *, force: bool = False, task_ids: Sequence[str] | None = None) -> str:
        now = self._clock()
        run = self._run(run_id)
        if task_ids:
            targets = set(task_ids)
            stopped = 0
            for task in run.tasks:
                if task.task_id in targets and task.status in (*ACTIVE_TASKS, TaskStatus.PENDING):
                    task.status = TaskStatus.STOPPED
                    task.finished_at = now
                    stopped += 1
            return f"Stopped {stopped} task(s)"
        for task in run.tasks:
            if task.status in (*ACTIVE_TASKS, TaskStatus.PENDING):
                task.status = TaskStatus.STOPPED
                task.finished_at = now
        run.row = run.row.model_copy(
            update={
                "status": BenchmarkStatus.STOPPED if force else BenchmarkStatus.STOPPING,
                "finished_at": now if force else None,
            }
        )
        return "Force stopped run" if force else "Stopping run"

    async def retry_run(
        self, run_id: UUID, *, task_ids: Sequence[str] | None = None, from_scratch: bool = False
    ) -> str:
        now = self._clock()
        run = self._run(run_id)
        targets = set(task_ids) if task_ids else None
        retried = 0
        for task in run.tasks:
            should_retry = (
                task.task_id in targets
                if targets is not None
                else task.status in (TaskStatus.ERROR, TaskStatus.STOPPED)
            )
            if should_retry:
                task.status = TaskStatus.BUILDING if retried < run.concurrency else TaskStatus.PENDING
                task.started_at = now
                task.finished_at = None
                task.error = None
                retried += 1
        if retried:
            run.row = run.row.model_copy(update={"status": BenchmarkStatus.IN_PROGRESS, "finished_at": None})
        return f"Queued {retried} task(s) for retry" + (" (from scratch)" if from_scratch else "")

    async def resume_run(self, run_id: UUID, *, task_ids: Sequence[str] | None = None) -> str:
        now = self._clock()
        run = self._run(run_id)
        targets = set(task_ids) if task_ids else None
        resumed = 0
        for task in run.tasks:
            should_resume = (
                task.task_id in targets
                if targets is not None
                else task.status in (TaskStatus.STOPPED, TaskStatus.PENDING)
            )
            if should_resume:
                task.status = TaskStatus.BUILDING if resumed < run.concurrency else TaskStatus.PENDING
                task.started_at = now
                task.finished_at = None
                resumed += 1
        if resumed:
            run.row = run.row.model_copy(update={"status": BenchmarkStatus.IN_PROGRESS, "finished_at": None})
        return f"Resumed {resumed} task(s)"

    def _evaluation(self, run: _Run, task: _Task) -> dict[str, object]:
        reward = 1.0 if task.resolved else 0.0
        output = (
            "===== test session starts =====\ncollected 14 items\n14 passed in 1.24s\n"
            if task.resolved
            else "===== test session starts =====\nFAILED tests/test_query.py::test_empty_input - AssertionError\n2 failed, 12 passed in 1.48s\n"
        )
        return {
            "resolved": task.resolved,
            "rewards": {"reward": reward},
            "verifier_result": {
                "rewards": {"reward": reward},
                "exit_code": 0 if task.resolved else 1,
                "output": output,
            },
            "metadata": {"verifier_exit_code": 0 if task.resolved else 1, "verifier_output": output},
        }

    async def fetch_logs(self, run_id: UUID, task_id: str) -> list[LogEvent]:
        self._advance()
        run = self._run(run_id)
        return self._log(run, self._task(run, task_id))

    async def stream_logs(self, run_id: UUID, task_id: str) -> AsyncIterator[LogEvent]:
        run = self._run(run_id)
        task = self._task(run, task_id)
        emitted = 0
        while True:
            self._advance()
            events = self._log(run, task)
            for event in events[emitted:]:
                yield event
            emitted = len(events)
            if not self.follow or task.status not in ACTIVE_TASKS:
                return
            await asyncio.sleep(0.8)

    async def close(self) -> None:
        return None

    def _load_run(self, row: BenchmarkTableRow, offset: timedelta) -> _Run:
        row = row.model_copy(
            update={
                "started_at": row.started_at + offset,
                "finished_at": row.finished_at and row.finished_at + offset,
            }
        )
        rng = random.Random(str(row.id))
        ids = _task_ids(row.name, row.total_tasks, rng)
        rng.shuffle(ids)
        end = row.finished_at or self._last_tick
        tasks: list[_Task] = []
        for status_name, count in row.task_state_counts.items():
            status = TaskStatus(status_name)
            for _ in range(count):
                task = _Task(ids.pop(), status, row.started_at)
                if status in ACTIVE_TASKS:
                    task.started_at = end - timedelta(seconds=rng.randint(20, 1200))
                elif status != TaskStatus.PENDING:
                    task.started_at = row.started_at + (end - row.started_at) * rng.random() * 0.8
                    task.finished_at = min(end, task.started_at + timedelta(seconds=rng.randint(180, 1500)))
                if status == TaskStatus.ERROR:
                    task.error = _pick_error(rng)
                task.resolved = rng.random() < (row.final_score or 0.65)
                tasks.append(task)
        active = sum(task.status in ACTIVE_TASKS for task in tasks)
        return _Run(row, tasks, concurrency=max(active, 1))

    def _advance(self) -> None:
        now = self._clock()
        steps = min(int((now - self._last_tick).total_seconds()), 5)
        if steps <= 0:
            return
        self._last_tick = now
        for _ in range(steps):
            for run in self._runs:
                if run.row.status not in FINAL_STATUSES:
                    self._step(run, now)

    def _step(self, run: _Run, now: datetime) -> None:
        stopping = run.row.status == BenchmarkStatus.STOPPING
        for task in run.tasks:
            if task.status not in ACTIVE_TASKS or self._rng.random() > 0.06:
                continue
            if stopping:
                task.status, task.finished_at = TaskStatus.STOPPED, now
            elif task.status == TaskStatus.BUILDING and self._rng.random() < 0.05:
                task.status, task.finished_at = TaskStatus.ERROR, now
                task.error = (FailureCategory.INFRASTRUCTURE, ERRORS[0][1])
            elif task.status == TaskStatus.EVALUATING:
                failed = self._rng.random() < 0.1
                task.status, task.finished_at = (TaskStatus.ERROR if failed else TaskStatus.FINISHED), now
                task.error = _pick_error(self._rng) if failed else None
            else:
                task.status = ACTIVE_TASKS[ACTIVE_TASKS.index(task.status) + 1]
        pending = [task for task in run.tasks if task.status == TaskStatus.PENDING]
        free = run.concurrency - sum(task.status in ACTIVE_TASKS for task in run.tasks)
        if not stopping:
            for task in pending[: max(free, 0)]:
                task.status, task.started_at = TaskStatus.BUILDING, now
        if not any(task.status in ACTIVE_TASKS or task.status == TaskStatus.PENDING for task in run.tasks):
            done = BenchmarkStatus.STOPPED if stopping else BenchmarkStatus.FINISHED
            resolved = sum(task.resolved and task.status == TaskStatus.FINISHED for task in run.tasks)
            score = None if stopping else round(resolved / len(run.tasks), 3)
            run.row = run.row.model_copy(update={"status": done, "finished_at": now, "final_score": score})

    def _run(self, run_id: UUID) -> _Run:
        return next(run for run in self._runs if run.row.id == run_id)

    def _task(self, run: _Run, task_id: str) -> _Task:
        return next(task for task in run.tasks if task.task_id == task_id)

    def _row(self, run: _Run) -> BenchmarkTableRow:
        counts = Counter(task.status.value for task in run.tasks)
        finished = counts[TaskStatus.FINISHED.value] + counts[TaskStatus.ERROR.value]
        return run.row.model_copy(update={"task_state_counts": dict(counts), "finished_tasks": finished})

    def _snapshot(self, run: _Run) -> FetchBenchmarkResponse:
        row = self._row(run)
        done = row.status == BenchmarkStatus.FINISHED
        return FetchBenchmarkResponse(
            benchmark_name=row.name,
            benchmark_id=row.id,
            details=BenchmarkDetails(
                status=row.status,
                started_at=row.started_at,
                total_tasks=row.total_tasks,
                finished_tasks=row.finished_tasks,
                task_breakdown={TaskStatus(name): count for name, count in row.task_state_counts.items()},
                docent_reading_status=DocentReadingStatus.DONE if done else DocentReadingStatus.IDLE,
                docent_reading_url=f"https://docent.example.com/runs/{row.id}" if done else None,
            ),
            s3_bucket_url=f"s3://valkyrie-benchmarks/{row.id}",
            label=row.label,
            final_score=row.final_score,
            error_message=row.error_message,
        )

    def _summary(self, run: _Run, task: _Task) -> TaskSummary:
        category, message = task.error or (None, None)
        execution_outcome = {
            TaskStatus.FINISHED: ExecutionOutcome.COMPLETED,
            TaskStatus.STOPPED: ExecutionOutcome.STOPPED,
        }.get(task.status)
        grading_outcome = {
            TaskStatus.EVALUATING: GradingOutcome.GRADING,
            TaskStatus.FINISHED: GradingOutcome.GRADED,
            TaskStatus.STOPPED: GradingOutcome.NOT_GRADED,
        }.get(task.status)
        score = (1.0 if task.resolved else 0.0) if grading_outcome == GradingOutcome.GRADED else None
        return TaskSummary(
            id=uuid5(NAMESPACE_URL, f"{run.row.id}/{task.task_id}"),
            task_id=task.task_id,
            status=task.status,
            started_at=task.started_at,
            finished_at=task.finished_at,
            error_message=message,
            failure_category=category,
            execution_outcome=execution_outcome,
            grading_outcome=grading_outcome,
            score=score,
        )

    def _log(self, run: _Run, task: _Task) -> list[LogEvent]:
        if task.status == TaskStatus.PENDING:
            return []
        rng = random.Random(f"{run.row.id}/{task.task_id}")
        lines = [
            (0, f"Creating sandbox (daytona) from image ghcr.io/vals-ai/{run.row.name}:{task.task_id}"),
            (38, f"Sandbox sb-{rng.randrange(16**6):06x} ready in {rng.uniform(20, 60):.1f}s"),
            (41, f"Uploading agent bundle {run.row.agent_name} ({rng.uniform(4, 30):.1f} MB)"),
        ]
        category = task.error[0] if task.error else None
        if category == FailureCategory.INFRASTRUCTURE and task.error:
            lines.append((150, f"ERROR {task.error[1]}"))
        if task.status == TaskStatus.BUILDING or category == FailureCategory.INFRASTRUCTURE:
            return self._events(task, lines)
        lines.append(
            (52, f"Starting agent: {run.row.agent_name} --model {run.row.model} --problem /tmp/valkyrie/problem.md")
        )
        steps = rng.randint(8, 30)
        if task.status == TaskStatus.IN_PROGRESS:
            elapsed = (self._clock() - task.started_at).total_seconds()
            steps = min(steps, max(1, int((elapsed - 52) / 20)))
        for step in range(steps):
            template = rng.choice(AGENT_STEPS)
            text = template.format(
                path=rng.choice(PATHS),
                test=rng.choice(TESTS),
                symbol=rng.choice(SYMBOLS),
                directory=rng.choice(DIRECTORIES),
                added=rng.randint(1, 40),
                removed=rng.randint(0, 12),
            )
            lines.append((60 + step * 20, f"[agent] step {step + 1}: {text}"))
        if task.status == TaskStatus.IN_PROGRESS:
            return self._events(task, lines)
        offset = 60 + steps * 20
        if category == FailureCategory.AGENT:
            lines.append((offset, f"ERROR {task.error[1] if task.error else ''}"))
            return self._events(task, lines)
        lines.append((offset, "Agent exited with code 0"))
        lines.append((offset + 4, "Collecting artifacts from /tmp/valkyrie (3 files)"))
        lines.append((offset + 9, "Evaluating"))
        if task.status == TaskStatus.EVALUATING:
            return self._events(task, lines)
        if task.error:
            lines.append((offset + 60, f"ERROR {task.error[1]}"))
        elif task.status == TaskStatus.STOPPED:
            lines.append((offset + 10, "Task stopped by user"))
        else:
            lines.append((offset + 70, f"Evaluation finished: {'resolved' if task.resolved else 'unresolved'}"))
        return self._events(task, lines)

    @staticmethod
    def _events(task: _Task, lines: list[tuple[int, str]]) -> list[LogEvent]:
        return [
            LogEvent(timestamp=task.started_at + timedelta(seconds=offset), message=message, task_id=task.task_id)
            for offset, message in lines
        ]


def _task_ids(benchmark: str, count: int, rng: random.Random) -> list[str]:
    if benchmark.startswith("swebench"):
        ids: set[str] = set()
        while len(ids) < count:
            ids.add(f"{rng.choice(SWEBENCH_REPOS)}-{rng.randint(1000, 26000)}")
        return sorted(ids)
    names = next((names for prefix, names in TASK_NAMES.items() if benchmark.startswith(prefix)), None)
    if names is None:
        return [f"task-{index:04}" for index in range(count)]
    return [
        names[index % len(names)] + (f"-{index // len(names) + 1}" if index >= len(names) else "")
        for index in range(count)
    ]


def _pick_error(rng: random.Random) -> tuple[FailureCategory, str]:
    category, message, _ = rng.choices(ERRORS, weights=[weight for *_, weight in ERRORS])[0]
    return category, message
