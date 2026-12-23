import json
import socket
import time
from collections.abc import Generator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from threading import Thread
from uuid import UUID, uuid4

import httpx
import pytest
import uvicorn
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import event, text
from sqlalchemy.engine import Connection, Engine
from sqlmodel import Session, SQLModel, create_engine
from testcontainers.postgres import PostgresContainer

import tracker.services.results as results_module
from tests.factories import make_benchmark, make_task
from tests.utils import TEST_ORG_ID
from tracker.aws.runtime import AWSResources
from tracker.clients import model_budget as budget_client
from tracker.database.models import (
    DEFAULT_ORG_NAME,
    Benchmark,
    ErrorResult,
    EvaluationResult,
    ExecutorRelease,
    FinalEvaluation,
    Org,
    TaskBreakdown,
)
from tracker.database.session import get_session
from tracker.domain import (
    AgentCausedExitReason,
    BenchmarkStatus,
    BudgetWaitReason,
    FailureCategory,
    FailurePhase,
    TaskStatus,
)
from tracker.local.resources import LocalResources
from tracker.types import LocalBenchmarkArguments, ModelBudgetBinding


@pytest.mark.description("Single benchmark responses and missing runs.")
class TestSingleBenchmark:
    @pytest.mark.description("Reading a run needs an API key.")
    @pytest.mark.parametrize("headers", [{}, {"X-Descope-Api-Key": "fake"}])
    def test_read_requires_api_key(self, client: TestClient, headers: dict[str, str]) -> None:
        response = client.get(f"/benchmarks/{uuid4()}", headers=headers)

        assert response.status_code == 401
        assert response.json()["detail"] == "Missing Authorization or x-api-key header"

    @pytest.mark.description(
        "The dashboard signs in with a Descope session and still sends legacy X-Harness-* headers."
    )
    def test_dashboard_session_reads_run_and_ignores_aws_headers(
        self, session_client: TestClient, database_session: Session
    ) -> None:
        benchmark = make_benchmark(name="dashboard-run", session=database_session)
        headers = {"Authorization": "Bearer session-token", "X-Harness-Aws-Access-Key-Id": "legacy-key"}

        response = session_client.get(f"/benchmarks/{benchmark.id}", headers=headers)

        assert response.status_code == 200, response.text
        assert response.json()["id"] == str(benchmark.id)

    @pytest.mark.description("Reading a run only sees runs in the API key's tenant.")
    def test_read_is_scoped_to_api_key_tenant(self, client: TestClient, database_session: Session) -> None:
        other_org = Org(id=uuid4(), name="other-tenant")
        database_session.add(other_org)
        database_session.commit()
        own_benchmark = make_benchmark(name="own-run", session=database_session)
        other_benchmark = make_benchmark(name="other-run", org_id=other_org.id, session=database_session)
        headers = {"X-Api-Key": "fake"}

        own_response = client.get(f"/benchmarks/{own_benchmark.id}", headers=headers)
        other_response = client.get(f"/benchmarks/{other_benchmark.id}", headers=headers)

        assert own_response.status_code == 200
        assert own_response.json()["id"] == str(own_benchmark.id)
        assert other_response.status_code == 404
        assert "other-run" not in other_response.text

    @pytest.mark.description(
        (
            "Run detail must combine persisted benchmark metadata and task progress.\n"
            "\n"
            "Test cases:\n"
            "- An authenticated request returns the expected run payload and counts."
        )
    )
    def test_get_single_benchmark_returns_payload(self, client: TestClient, database_session: Session) -> None:
        initial_release = ExecutorRelease(
            id="initial-release",
            artifact_uri="source:///initial-release",
            artifact_digest="a" * 64,
            protocol_version="1",
        )
        current_release = ExecutorRelease(
            id="current-release",
            artifact_uri="source:///current-release",
            artifact_digest="b" * 64,
            protocol_version="1",
        )
        database_session.add_all([initial_release, current_release])
        database_session.commit()
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        benchmark.executor_release_id = initial_release.id
        benchmark.current_execution_release_id = current_release.id
        benchmark.executor_artifact_uri = initial_release.artifact_uri
        benchmark.executor_artifact_digest = initial_release.artifact_digest
        benchmark.executor_protocol_version = initial_release.protocol_version
        database_session.add(benchmark)
        database_session.commit()

        response = client.get(f"/benchmarks/{benchmark.id}", headers={"X-Api-Key": "fake"})

        assert response.status_code == 200, response.text
        response_body = response.json()
        assert response_body["id"] == str(benchmark.id)
        assert response_body["name"] == "bench-1"
        assert response_body["status"] == "FINISHED"
        assert response_body["executor_release_id"] == initial_release.id
        assert response_body["current_execution_release_id"] == current_release.id
        assert response_body["final_score"] is None
        assert response_body["total_tasks"] == 0

    @pytest.mark.description(
        (
            "Completed run detail must include its persisted final score.\n"
            "\n"
            "Test cases:\n"
            "- A final-evaluation row appears in the API response."
        )
    )
    def test_get_single_benchmark_includes_final_score(self, client: TestClient, database_session: Session) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        database_session.add(FinalEvaluation(org_id=benchmark.org_id, benchmark=benchmark.id, final_score=0.42))
        database_session.commit()

        response = client.get(f"/benchmarks/{benchmark.id}", headers={"X-Api-Key": "fake"})

        assert response.json()["final_score"] == 0.42

    @pytest.mark.description(
        (
            "Unknown run IDs must return a stable not-found response.\n"
            "\n"
            "Test cases:\n"
            "- A missing benchmark UUID receives 404."
        )
    )
    def test_get_single_benchmark_unknown_returns_404(self, client: TestClient) -> None:
        unknown_benchmark_id = uuid4()

        response = client.get(f"/benchmarks/{unknown_benchmark_id}", headers={"X-Api-Key": "fake"})

        assert response.status_code == 404


@pytest.mark.description("Live status streams on PostgreSQL.")
class TestBenchmarkStatusStreamPostgres:
    @pytest.mark.description("An open status stream must not hold benchmark locks between events.")
    @pytest.mark.usefixtures("access_key_auth")
    def test_open_stream_releases_postgres_request_and_poll_transactions(self, local_app: FastAPI) -> None:
        with PostgresContainer("postgres:16-alpine") as postgres:
            engine = create_engine(
                postgres.get_connection_url(), connect_args={"application_name": "tracker-sse-test-app"}
            )
            SQLModel.metadata.create_all(engine)
            with Session(engine, expire_on_commit=False) as seed_session:
                seed_session.add(Org(id=TEST_ORG_ID, name=DEFAULT_ORG_NAME, storage_key="test-bucket"))
                seed_session.commit()
                benchmark_id = make_benchmark(name="open-stream", session=seed_session).id

            def postgres_request_session() -> Generator[Session, None, None]:
                with Session(engine, expire_on_commit=False) as request_session:
                    yield request_session

            local_app.dependency_overrides[get_session] = postgres_request_session
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                listener.listen()
                port = listener.getsockname()[1]
                server = uvicorn.Server(uvicorn.Config(local_app, log_level="error", lifespan="off"))
                server_thread = Thread(target=server.run, kwargs={"sockets": [listener]})
                server_thread.start()
                try:
                    deadline = time.monotonic() + 10
                    while not server.started and server_thread.is_alive() and time.monotonic() < deadline:
                        time.sleep(0.01)
                    assert server.started

                    with httpx.Client(timeout=10) as http_client:
                        with http_client.stream(
                            "GET",
                            f"http://127.0.0.1:{port}/fetch-benchmark",
                            params={"benchmark_id": str(benchmark_id), "connect": "true"},
                            headers={"X-Api-Key": "fake"},
                        ) as response:
                            assert response.status_code == 200
                            lines = response.iter_lines()
                            assert next(lines).startswith("data: ")
                            with engine.connect() as observer:
                                idle_backends = observer.execute(
                                    text(
                                        "SELECT pid FROM pg_stat_activity "
                                        "WHERE datname = current_database() "
                                        "AND application_name = 'tracker-sse-test-app' "
                                        "AND state = 'idle in transaction' AND pid <> pg_backend_pid()"
                                    )
                                ).all()
                            assert idle_backends == []
                finally:
                    server.should_exit = True
                    server_thread.join(timeout=10)
                    engine.dispose()
                    assert not server_thread.is_alive()


@pytest.mark.description("Single-benchmark status streaming.")
class TestBenchmarkStatusStream:
    @pytest.mark.description("Only active monitor snapshots report live Budget quota with the persisted wait reason.")
    @pytest.mark.parametrize("connect", [False, True])
    @pytest.mark.parametrize("enabled", [False, True])
    def test_run_snapshot_budget_status(
        self,
        client: TestClient,
        database_session: Session,
        monkeypatch: pytest.MonkeyPatch,
        connect: bool,
        enabled: bool,
    ) -> None:
        run = make_benchmark(model="fixture-model", status=BenchmarkStatus.IN_PROGRESS)
        run.model_budget_binding = ModelBudgetBinding(
            model_key="fixture-model",
            workload_key="workload",
            gateway_source="dev",
            gateway_minter_id=uuid4(),
            managed=True,
        )
        pending = make_task(run, "pending")
        pending.admission_wait_reason = BudgetWaitReason.QUOTA
        building = make_task(run, "building", status=TaskStatus.BUILDING)
        building.admission_wait_reason = BudgetWaitReason.UNREACHABLE
        finished = make_task(run, "finished", status=TaskStatus.FINISHED)
        finished.admission_wait_reason = BudgetWaitReason.UNREACHABLE
        database_session.add_all([run, pending, building, finished, make_task(run, "pending-without-budget-wait")])
        database_session.commit()
        run_id = run.id
        monkeypatch.setattr(budget_client, "budget_configured", lambda: True)
        budget_calls = 0

        def post_policy(url: str, *, json: dict[str, object], **_kwargs: object) -> httpx.Response:
            nonlocal budget_calls
            budget_calls += 1
            assert url.endswith("/v1/policies/resolve")
            assert json["run_ids"] == [str(run_id)]
            return httpx.Response(
                200,
                request=httpx.Request("POST", url),
                json={
                    "enabled": enabled,
                    "quota_members": ["fixture-model"],
                    "used_tpm": 2_100_000,
                    "admission_limit_tpm": 2_800_000,
                    "holding_tasks": {str(run_id): 1},
                },
            )

        monkeypatch.setattr(httpx, "post", post_policy)

        if connect:
            reads = 0
            read_runs = results_module._read_runs

            def finish_before_poll(
                bind: Engine | Connection | None, benchmark_ids: Sequence[UUID]
            ) -> results_module._RunSnapshot:
                nonlocal reads
                reads += 1
                if reads == 2:
                    with Session(bind=bind) as poll_session:
                        persisted_run = poll_session.get(Benchmark, run_id)
                        assert persisted_run is not None
                        persisted_run.status = BenchmarkStatus.FINISHED
                        poll_session.commit()
                return read_runs(bind, benchmark_ids)

            monkeypatch.setattr(results_module, "_read_runs", finish_before_poll)
            monkeypatch.setattr(results_module, "RESULT_POLL_INTERVAL", 0)

        response = client.get(
            "/fetch-benchmark",
            params={"benchmark_id": str(run_id), "connect": str(connect).lower()},
            headers={"X-Api-Key": "fake"},
        )

        assert response.status_code == 200
        payload = json.loads(response.text.splitlines()[0].removeprefix("data: ")) if connect else response.json()
        assert payload["details"]["admission_wait_reason"] == BudgetWaitReason.UNREACHABLE.label
        assert payload["details"]["budget"] == (
            {"used_tpm": 2_100_000, "admission_limit_tpm": 2_800_000, "holding_tasks": 1, "waiting_tasks": 2}
            if enabled and connect
            else None
        )

        if connect:
            lines = [line for line in response.text.splitlines() if line]
            terminal = json.loads(lines[1].removeprefix("data: "))
            assert lines[-2:] == ["event: complete", "data: {}"]
        else:
            run.status = BenchmarkStatus.FINISHED
            database_session.commit()
            terminal_response = client.get(
                "/fetch-benchmark", params={"benchmark_id": str(run_id)}, headers={"X-Api-Key": "fake"}
            )
            assert terminal_response.status_code == 200
            terminal = terminal_response.json()

        assert payload["details"]["status"] == "IN_PROGRESS"
        assert terminal["details"]["status"] == "FINISHED"
        assert terminal["details"]["budget"] is None
        assert terminal["details"]["admission_wait_reason"] == BudgetWaitReason.UNREACHABLE.label
        assert budget_calls == int(connect)

    @pytest.mark.description(
        (
            "An active run must remain streamable while its task rows are being discovered.\n"
            "\n"
            "Test cases:\n"
            "- The first status event reports a valid empty task breakdown.\n"
            "- A later poll reports the discovered task and completes normally."
        )
    )
    def test_stream_survives_task_discovery_transition(
        self,
        client: TestClient,
        database_session: Session,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        benchmark = make_benchmark(name="discovering-benchmark", session=database_session)
        reads = 0

        def finish_task_discovery_before_poll(
            bind: Engine | Connection | None, benchmark_ids: Sequence[UUID]
        ) -> results_module._RunSnapshot:
            nonlocal reads
            reads += 1
            if reads == 2:
                with Session(bind=bind) as poll_session:
                    persisted_benchmark = poll_session.get(Benchmark, benchmark.id)
                    assert persisted_benchmark is not None

                    persisted_benchmark.status = BenchmarkStatus.FINISHED
                    poll_session.add(make_task(persisted_benchmark, "discovered-task", status=TaskStatus.FINISHED))
                    poll_session.commit()
            return read_runs(bind, benchmark_ids)

        read_runs = results_module._read_runs
        monkeypatch.setattr(results_module, "_read_runs", finish_task_discovery_before_poll)
        monkeypatch.setattr(results_module, "RESULT_POLL_INTERVAL", 0)

        with client.stream(
            "GET",
            "/fetch-benchmark",
            params={"benchmark_id": str(benchmark.id), "connect": "true"},
            headers={"X-Api-Key": "fake"},
        ) as response:
            event_lines = [line for line in response.iter_lines() if line]

        assert response.status_code == 200
        assert event_lines[-2:] == ["event: complete", "data: {}"]

        streamed_statuses = [
            json.loads(line.removeprefix("data: ")) for line in event_lines if line.startswith("data:")
        ]
        assert streamed_statuses[0]["details"]["total_tasks"] == 0
        assert streamed_statuses[0]["details"]["finished_tasks"] == 0
        assert streamed_statuses[0]["details"]["task_breakdown"] == {}
        assert streamed_statuses[1]["details"]["task_breakdown"] == {"FINISHED": 1}

    @pytest.mark.description(
        (
            "Terminal run streams must return persisted state and close without polling.\n"
            "\n"
            "Test cases:\n"
            "- A finished benchmark emits its current payload as a data event.\n"
            "- The stream emits a completion event with SSE response headers.\n"
            "- Local and AWS streams retain the artifact URL from ordinary fetches."
        )
    )
    @pytest.mark.parametrize("local", [False, True])
    def test_terminal_benchmark_streams_status_and_completes(
        self,
        client: TestClient,
        database_session: Session,
        tmp_path: Path,
        local: bool,
    ) -> None:
        benchmark = make_benchmark(name="streamed-benchmark", status=BenchmarkStatus.FINISHED, session=database_session)
        if local:
            benchmark.arguments = LocalBenchmarkArguments.model_validate(
                {
                    **benchmark.arguments.model_dump(),
                    "environment": "local",
                    "properties": LocalResources(data_root=tmp_path),
                    "sandbox_provider": "docker",
                }
            )
            database_session.add(benchmark)
        database_session.add_all(
            [
                make_task(benchmark, "completed-task", status=TaskStatus.FINISHED),
                FinalEvaluation(org_id=benchmark.org_id, benchmark=benchmark.id, final_score=0.75),
            ]
        )
        database_session.commit()

        with client.stream(
            "GET",
            "/fetch-benchmark",
            params={"benchmark_id": str(benchmark.id), "connect": "true"},
            headers={"X-Api-Key": "fake"},
        ) as response:
            event_lines = [line for line in response.iter_lines() if line]

        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        assert response.headers["cache-control"] == "no-cache"
        assert event_lines[-2:] == ["event: complete", "data: {}"]

        streamed_status = json.loads(event_lines[0].removeprefix("data: "))
        assert streamed_status["benchmark_id"] == str(benchmark.id)
        assert streamed_status["benchmark_name"] == "streamed-benchmark"
        assert streamed_status["details"]["status"] == "FINISHED"
        assert streamed_status["final_score"] == 0.75
        fetched = client.get(
            "/fetch-benchmark", params={"benchmark_id": str(benchmark.id)}, headers={"X-Api-Key": "fake"}
        )
        assert fetched.status_code == 200
        assert streamed_status["s3_bucket_url"] == fetched.json()["s3_bucket_url"]
        assert streamed_status["storage_bucket"] == fetched.json()["storage_bucket"]
        if not local:
            assert benchmark.arguments.properties is None
            assert streamed_status["storage_bucket"] is not None
        if local:
            assert streamed_status["s3_bucket_url"] == f"http://testserver/benchmarks/{benchmark.id}/artifacts"

    @pytest.mark.description("Terminal error streams expose the saved run error and current release ownership.")
    def test_error_benchmark_streams_release_provenance_and_message(
        self,
        client: TestClient,
        database_session: Session,
    ) -> None:
        initial_release = ExecutorRelease(
            id="initial-release",
            artifact_uri="source:///initial-release",
            artifact_digest="a" * 64,
            protocol_version="1",
        )
        current_release = ExecutorRelease(
            id="current-release",
            artifact_uri="source:///current-release",
            artifact_digest="b" * 64,
            protocol_version="1",
        )
        database_session.add_all([initial_release, current_release])
        database_session.commit()

        benchmark = make_benchmark(name="errored-benchmark", status=BenchmarkStatus.ERROR, session=database_session)
        benchmark.error_message = "Dominant task error"
        benchmark.executor_release_id = initial_release.id
        benchmark.current_execution_release_id = current_release.id
        benchmark.executor_artifact_uri = initial_release.artifact_uri
        benchmark.executor_artifact_digest = initial_release.artifact_digest
        benchmark.executor_protocol_version = initial_release.protocol_version
        database_session.add(benchmark)
        database_session.commit()

        with client.stream(
            "GET",
            "/fetch-benchmark",
            params={"benchmark_id": str(benchmark.id), "connect": "true"},
            headers={"X-Api-Key": "fake"},
        ) as response:
            event_lines = [line for line in response.iter_lines() if line]

        assert response.status_code == 200
        assert event_lines[-2:] == ["event: complete", "data: {}"]

        streamed_status = json.loads(event_lines[0].removeprefix("data: "))
        assert streamed_status["error_message"] == "Dominant task error"
        assert streamed_status["executor_release_id"] == initial_release.id
        assert streamed_status["current_execution_release_id"] == current_release.id
        assert streamed_status["executor_artifact_digest"] == initial_release.artifact_digest
        assert streamed_status["executor_protocol_version"] == initial_release.protocol_version


@pytest.mark.description("Benchmark task pagination, filtering, and status sorting.")
class TestBenchmarkTaskListing:
    @pytest.mark.description("Build handoff waits appear in task detail, task listings, and run snapshots.")
    @pytest.mark.parametrize("surface", ["task", "tasks", "snapshot"])
    def test_build_handoff_wait(self, client: TestClient, database_session: Session, surface: str) -> None:
        benchmark = make_benchmark(model="model", session=database_session)
        task = make_task(benchmark, "held", status=TaskStatus.BUILDING)
        task.admission_wait_reason = BudgetWaitReason.UNREACHABLE.value
        database_session.add(task)
        database_session.commit()
        path = {
            "task": f"/benchmarks/{benchmark.id}/tasks/held",
            "tasks": f"/benchmarks/{benchmark.id}/tasks",
            "snapshot": f"/fetch-benchmark?benchmark_id={benchmark.id}",
        }[surface]

        response = client.get(path, headers={"X-Api-Key": "fake"})

        assert response.status_code == 200
        body = response.json()
        item = body["tasks"][0] if surface == "tasks" else body["details"] if surface == "snapshot" else body
        assert item["admission_wait_reason"] == "model budget unreachable"

    @pytest.mark.description(
        (
            "Task listing must honor limit and offset while reporting the full count.\n"
            "\n"
            "Test cases:\n"
            "- A page contains the requested rows and the unpaginated total."
        )
    )
    def test_get_benchmark_tasks_paginates(self, client: TestClient, database_session: Session) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        for task_index in range(3):
            database_session.add(
                make_task(
                    benchmark,
                    f"task-{task_index}",
                    started_at=datetime(2026, 1, task_index + 1, tzinfo=UTC),
                )
            )
        database_session.commit()

        statements: list[str] = []
        bind = database_session.get_bind()

        def record_statement(
            _connection: object,
            _cursor: object,
            statement: str,
            _parameters: object,
            _context: object,
            _executemany: bool,
        ) -> None:
            statements.append(statement)

        event.listen(bind, "before_cursor_execute", record_statement)
        try:
            response = client.get(
                f"/benchmarks/{benchmark.id}/tasks?limit=2&offset=1",
                headers={"X-Api-Key": "fake"},
            )
        finally:
            event.remove(bind, "before_cursor_execute", record_statement)

        assert response.status_code == 200
        response_body = response.json()
        assert len(response_body["tasks"]) == 2
        assert response_body["total_count"] == 3
        assert [task["task_id"] for task in response_body["tasks"]] == [
            "task-1",
            "task-0",
        ]

        task_queries: list[str] = []
        for statement in statements:
            normalized_statement = " ".join(statement.split())
            if normalized_statement.upper().startswith("SELECT") and " FROM task" in normalized_statement:
                task_queries.append(normalized_statement)
        assert len(task_queries) == 3
        page_query = next(statement for statement in task_queries if " OFFSET " in statement)
        count_query = next(statement for statement in task_queries if "COUNT(" in statement.upper())
        assert "ORDER BY" in page_query.upper()
        assert "CASE WHEN" in page_query.upper()
        assert "COUNT(*)" in count_query.upper()

    @pytest.mark.description(
        (
            "Task listing must apply comma-separated status filters.\n"
            "\n"
            "Test cases:\n"
            "- Only tasks in the requested statuses are returned and counted.\n"
            "- Error tasks return the newest non-retry error from their organization.\n"
            "- Non-error tasks skip error-message output even when error rows exist.\n"
            "- Tasks and error rows from another organization are excluded."
        )
    )
    def test_get_benchmark_tasks_filters_by_status(self, client: TestClient, database_session: Session) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        other_org = Org(name="other-task-list-org")
        finished_task = make_task(benchmark, "ok", status=TaskStatus.FINISHED)
        error_task = make_task(benchmark, "err", status=TaskStatus.ERROR)
        foreign_task = make_task(benchmark, "foreign", status=TaskStatus.ERROR)
        foreign_task.org_id = other_org.id
        database_session.add_all([other_org, finished_task, error_task, foreign_task])
        database_session.flush()
        database_session.add_all(
            [
                ErrorResult(
                    org_id=benchmark.org_id,
                    task=finished_task.id,
                    error_message="finished-task error",
                    created_at=datetime(2026, 1, 1, tzinfo=UTC),
                ),
                ErrorResult(
                    org_id=benchmark.org_id,
                    task=error_task.id,
                    error_message="older error",
                    created_at=datetime(2026, 1, 1, tzinfo=UTC),
                ),
                ErrorResult(
                    org_id=benchmark.org_id,
                    task=error_task.id,
                    error_message="newest non-retry error",
                    created_at=datetime(2026, 1, 2, tzinfo=UTC),
                ),
                ErrorResult(
                    org_id=benchmark.org_id,
                    task=error_task.id,
                    error_message="scheduled retry",
                    created_at=datetime(2026, 1, 3, tzinfo=UTC),
                    retry_scheduled=True,
                ),
                ErrorResult(
                    org_id=other_org.id,
                    task=error_task.id,
                    error_message="foreign organization error",
                    created_at=datetime(2026, 1, 4, tzinfo=UTC),
                ),
            ]
        )
        database_session.commit()

        error_response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?status=ERROR",
            headers={"X-Api-Key": "fake"},
        )
        error_response_body = error_response.json()

        finished_response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?status=FINISHED",
            headers={"X-Api-Key": "fake"},
        )
        finished_response_body = finished_response.json()

        assert error_response_body["total_count"] == 1
        assert len(error_response_body["tasks"]) == 1
        assert error_response_body["tasks"][0]["task_id"] == "err"
        assert error_response_body["tasks"][0]["error_message"] == "newest non-retry error"
        assert finished_response_body["total_count"] == 1
        assert len(finished_response_body["tasks"]) == 1
        assert finished_response_body["tasks"][0]["task_id"] == "ok"
        assert finished_response_body["tasks"][0]["error_message"] is None

    @pytest.mark.description(
        (
            "Attention sorting must place task errors ahead of less urgent states.\n"
            "\n"
            "Test cases:\n"
            "- Descending status order returns errors before terminal and active tasks."
        )
    )
    def test_get_benchmark_tasks_sort_by_status_surfaces_errors_first(
        self,
        client: TestClient,
        database_session: Session,
    ) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)

        for task_id, status in [
            ("a-pending", TaskStatus.PENDING),
            ("b-finished", TaskStatus.FINISHED),
            ("c-error", TaskStatus.ERROR),
            ("d-in-progress", TaskStatus.IN_PROGRESS),
        ]:
            database_session.add(make_task(benchmark, task_id, status=status))
        database_session.commit()

        response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?sort=status",
            headers={"X-Api-Key": "fake"},
        )

        statuses = [task["status"] for task in response.json()["tasks"]]
        assert statuses == ["ERROR", "FINISHED", "IN_PROGRESS", "PENDING"]

    @pytest.mark.description(
        (
            "Task listing must support stable ascending task-ID order.\n"
            "\n"
            "Test cases:\n"
            "- Ascending task sort returns IDs in lexical order."
        )
    )
    def test_get_benchmark_tasks_sort_by_task_id_ascending(
        self,
        client: TestClient,
        database_session: Session,
    ) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        for task_id in ["t-c", "t-a", "t-b"]:
            database_session.add(make_task(benchmark, task_id))
        database_session.commit()

        response_body = client.get(
            f"/benchmarks/{benchmark.id}/tasks?sort=task_id&sort_dir=asc",
            headers={"X-Api-Key": "fake"},
        ).json()

        assert [task["task_id"] for task in response_body["tasks"]] == ["t-a", "t-b", "t-c"]

    @pytest.mark.description(
        "Sorting by last log orders known timestamps before pagination and puts unknown values last."
    )
    @pytest.mark.parametrize(("sort_dir", "first_day"), [("asc", 1), ("desc", 2)])
    def test_get_benchmark_tasks_sort_by_last_log(
        self, client: httpx.Client, database_session: Session, sort_dir: str, first_day: int
    ) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.IN_PROGRESS, session=database_session)
        for index in (2, None, 1):
            task = make_task(benchmark, f"task-{index}", status=TaskStatus.IN_PROGRESS)
            task.last_log_at = datetime(2026, 9, index, tzinfo=UTC) if index else None
            database_session.add(task)
        database_session.commit()

        response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?sort=last_log_at&sort_dir={sort_dir}&limit=1",
            headers={"X-Api-Key": "fake"},
        )

        assert response.status_code == 200
        assert response.json()["tasks"][0]["last_log_at"] == datetime(2026, 9, first_day, tzinfo=UTC).isoformat()


@pytest.mark.description("Task pages retain every row when sort values match.")
class TestBenchmarkTaskPagination:
    @pytest.fixture
    def database_session(self, control_postgres_session: Session) -> Session:
        return control_postgres_session

    @pytest.mark.description(
        "Paging tasks with tied sort values returns the same rows in the same order as one full page."
    )
    @pytest.mark.parametrize("sort", ["started_at", "status", "duration", "last_log_at"])
    @pytest.mark.parametrize("sort_dir", ["asc", "desc"])
    def test_tied_task_pages_are_complete(
        self, client: httpx.Client, database_session: Session, sort: str, sort_dir: str
    ) -> None:
        benchmark = make_benchmark(session=database_session)
        tasks = [
            make_task(benchmark, f"task-{index}", started_at=datetime(2026, 12, 1, tzinfo=UTC)) for index in range(204)
        ]
        database_session.add_all(tasks)
        database_session.commit()

        full = client.get(
            f"/benchmarks/{benchmark.id}/tasks",
            params={"sort": sort, "sort_dir": sort_dir, "limit": 500},
            headers={"X-Api-Key": "fake"},
        )
        assert full.status_code == 200, full.text
        assert full.json()["total_count"] == len(tasks)
        full_ids = [task["id"] for task in full.json()["tasks"]]
        assert set(full_ids) == {str(task.id) for task in tasks}

        paged_ids: list[str] = []
        for offset in (0, 100, 200):
            response = client.get(
                f"/benchmarks/{benchmark.id}/tasks",
                params={"sort": sort, "sort_dir": sort_dir, "limit": 100, "offset": offset},
                headers={"X-Api-Key": "fake"},
            )
            assert response.status_code == 200, response.text
            assert response.json()["total_count"] == len(tasks)
            paged_ids.extend(task["id"] for task in response.json()["tasks"])

        assert paged_ids == full_ids
        assert len(set(paged_ids)) == len(tasks)


class TestBenchmarkConsoleUrls:
    @pytest.mark.description("A fetched run carries console URLs for its runtime.")
    def test_get_single_benchmark_builds_run_console_urls(
        self,
        client: TestClient,
        database_session: Session,
    ) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)

        response = client.get(f"/benchmarks/{benchmark.id}", headers={"X-Api-Key": "fake"})

        assert response.status_code == 200
        body = response.json()
        assert "cloudwatch/home" in body["cloudwatch_url"]
        assert str(benchmark.id) in body["cloudwatch_url"]
        assert "s3/buckets/test-bucket" in body["s3_bucket_url"]
        assert str(benchmark.id) in body["s3_bucket_url"]

    @pytest.mark.description("A fetched run leaves out runtime links that are not available.")
    def test_get_single_benchmark_omits_unavailable_runtime_links(
        self,
        client: TestClient,
        database_session: Session,
    ) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        benchmark.arguments = benchmark.arguments.model_copy(
            update={
                "properties": AWSResources(
                    region="us-east-1", s3_bucket="customer-bucket", log_group="benchmarks", log_retention_days=7
                )
            }
        )
        database_session.add(benchmark)
        database_session.commit()

        response = client.get(f"/benchmarks/{benchmark.id}", headers={"X-Api-Key": "fake"})

        assert response.status_code == 200
        body = response.json()
        assert body["cloudwatch_url"] is None
        assert body["s3_bucket_url"] is None


@pytest.mark.description(
    (
        "Single-run routes must require authentication.\n"
        "\n"
        "Test cases:\n"
        "- A request without a bearer session receives 401."
    )
)
def test_unauth_returns_401(client: TestClient) -> None:
    unknown_benchmark_id = uuid4()

    assert client.get(f"/benchmarks/{unknown_benchmark_id}").status_code == 401
    assert client.get(f"/benchmarks/{unknown_benchmark_id}/tasks").status_code == 401


@pytest.mark.description("Benchmark task search matching and filter composition.")
class TestBenchmarkTaskSearch:
    @pytest.mark.description(
        (
            "Task-ID search must narrow a run without changing the original rows.\n"
            "\n"
            "Test cases:\n"
            "- A substring query returns only matching task IDs."
        )
    )
    def test_get_benchmark_tasks_filters_by_task_id_search(self, client: TestClient, database_session: Session) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        database_session.add_all(
            [
                make_task(benchmark, "astropy__astropy-12907", status=TaskStatus.FINISHED),
                make_task(benchmark, "django__django-11400", status=TaskStatus.FINISHED),
                make_task(benchmark, "astropy__astropy-13033", status=TaskStatus.ERROR),
            ]
        )
        database_session.commit()

        response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?task_id_search=astropy",
            headers={"X-Api-Key": "fake"},
        )

        assert response.status_code == 200, response.text
        response_body = response.json()
        assert response_body["total_count"] == 2
        task_ids = sorted(task["task_id"] for task in response_body["tasks"])
        assert task_ids == ["astropy__astropy-12907", "astropy__astropy-13033"]

    @pytest.mark.description(
        (
            "Task-ID search must treat SQL wildcard characters as user text.\n"
            "\n"
            "Test cases:\n"
            "- Percent and underscore characters match only literal task IDs."
        )
    )
    def test_get_benchmark_tasks_search_treats_like_wildcards_literally(
        self,
        client: TestClient,
        database_session: Session,
    ) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        database_session.add_all(
            [
                make_task(benchmark, "task_1"),
                make_task(benchmark, "taskA1"),
                make_task(benchmark, "task%1"),
            ]
        )
        database_session.commit()

        underscore_response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?task_id_search=task_1",
            headers={"X-Api-Key": "fake"},
        )

        percent_response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?task_id_search=task%251",
            headers={"X-Api-Key": "fake"},
        )

        assert underscore_response.status_code == 200, underscore_response.text
        assert underscore_response.json()["total_count"] == 1
        assert underscore_response.json()["tasks"][0]["task_id"] == "task_1"
        assert percent_response.status_code == 200, percent_response.text
        assert percent_response.json()["total_count"] == 1
        assert percent_response.json()["tasks"][0]["task_id"] == "task%1"

    @pytest.mark.description(
        (
            "Task-ID search must be case-insensitive for CLI and UI parity.\n"
            "\n"
            "Test cases:\n"
            "- A differently cased query still finds the persisted task ID."
        )
    )
    def test_get_benchmark_tasks_search_case_insensitive(self, client: TestClient, database_session: Session) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        database_session.add_all(
            [
                make_task(benchmark, "DJANGO__django-1"),
                make_task(benchmark, "astropy__1"),
            ]
        )
        database_session.commit()

        response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?task_id_search=django",
            headers={"X-Api-Key": "fake"},
        )

        response_body = response.json()
        assert response_body["total_count"] == 1
        assert response_body["tasks"][0]["task_id"] == "DJANGO__django-1"

    @pytest.mark.description(
        (
            "Task search and status filters must compose as an intersection.\n"
            "\n"
            "Test cases:\n"
            "- Results satisfy both the task-ID substring and requested status."
        )
    )
    def test_get_benchmark_tasks_search_combines_with_status(
        self, client: TestClient, database_session: Session
    ) -> None:
        benchmark = make_benchmark(name="bench-1", status=BenchmarkStatus.FINISHED, session=database_session)
        database_session.add_all(
            [
                make_task(benchmark, "astropy__12907", status=TaskStatus.FINISHED),
                make_task(benchmark, "astropy__13033", status=TaskStatus.ERROR),
                make_task(benchmark, "django__11400", status=TaskStatus.ERROR),
            ]
        )
        database_session.commit()

        response = client.get(
            f"/benchmarks/{benchmark.id}/tasks?task_id_search=astropy&status=ERROR",
            headers={"X-Api-Key": "fake"},
        )

        response_body = response.json()
        assert response_body["total_count"] == 1
        assert response_body["tasks"][0]["task_id"] == "astropy__13033"

    @pytest.mark.description("Task lists and details agree on execution and grading outcomes.")
    def test_get_benchmark_tasks_summarizes_overlapping_issues(
        self, client: TestClient, database_session: Session
    ) -> None:
        benchmark = make_benchmark(name="outcomes-run", status=BenchmarkStatus.FINISHED, session=database_session)
        breakdown = TaskBreakdown(agent_caused_exit_reason=AgentCausedExitReason.TIMEOUT)
        database_session.add(breakdown)
        database_session.flush()
        timed_out = make_task(benchmark, "timed-out", status=TaskStatus.ERROR)
        timed_out.task_breakdown = breakdown.id
        killed = make_task(benchmark, "killed-zero", status=TaskStatus.FINISHED)
        infrastructure = make_task(benchmark, "sandbox", status=TaskStatus.ERROR)
        unknown = make_task(benchmark, "unknown", status=TaskStatus.PENDING)
        database_session.add_all([timed_out, killed, infrastructure, unknown])
        database_session.flush()
        database_session.add_all(
            [
                ErrorResult(
                    org_id=benchmark.org_id,
                    task=timed_out.id,
                    error_message="grading failed",
                    category=FailureCategory.BENCHMARK_SERVICE,
                    phase=FailurePhase.EVALUATION,
                ),
                EvaluationResult(
                    org_id=benchmark.org_id,
                    task=killed.id,
                    agent_caused_exit_reason=AgentCausedExitReason.OS_KILLED,
                    result={"rewards": {"reward": 0.0}},
                ),
                ErrorResult(
                    org_id=benchmark.org_id,
                    task=infrastructure.id,
                    error_message="provider unavailable",
                    category=FailureCategory.INFRASTRUCTURE,
                    phase=FailurePhase.SANDBOX,
                ),
            ]
        )
        database_session.commit()

        url = f"/benchmarks/{benchmark.id}/tasks"
        headers = {"X-Api-Key": "fake"}
        response = client.get(url, headers=headers).json()
        listed = {task["task_id"]: task for task in response["tasks"]}
        expected = {
            timed_out.task_id: ("ERROR", "TIMEOUT", "FAILED"),
            killed.task_id: ("FINISHED", "OS_KILLED", "GRADED"),
            infrastructure.task_id: ("ERROR", None, "NOT_GRADED"),
            unknown.task_id: ("PENDING", None, None),
        }
        assert response["issue_counts"] == {
            "timed_out": 1,
            "timed_out_graded": 0,
            "killed": 1,
            "grading_failed": 1,
            "infrastructure": 1,
        }
        for task_id, outcomes in expected.items():
            detail = client.get(f"{url}/{task_id}", headers=headers).json()
            for task in (listed[task_id], detail):
                assert (task["status"], task["execution_outcome"], task["grading_outcome"]) == outcomes
        assert listed[timed_out.task_id]["failure_phase"] == "evaluation"
        assert listed[timed_out.task_id]["error_message"] == "grading failed"
        assert listed[infrastructure.task_id]["failure_phase"] == "sandbox"
        assert listed[infrastructure.task_id]["error_message"] == "provider unavailable"

        filtered = client.get(
            url,
            params={"issue": "killed", "outcome": "unsolved"},
            headers=headers,
        ).json()
        (listed_killed,) = filtered["tasks"]
        killed_detail = client.get(f"{url}/{killed.task_id}", headers=headers).json()
        assert filtered["total_count"] == 1
        assert listed_killed["task_id"] == killed_detail["task_id"] == killed.task_id
        assert listed_killed["reward"] == killed_detail["reward"] == 0.0
        assert listed_killed["score"] == killed_detail["score"] == 0.0

    @pytest.mark.description(
        "Filtering graded timeouts on Postgres preserves rewards and stderr when stored JSON contains null bytes."
    )
    def test_get_benchmark_tasks_handles_null_bytes_in_postgres_json(
        self, client: TestClient, local_app: FastAPI
    ) -> None:
        with PostgresContainer("postgres:16-alpine") as postgres:
            engine = create_engine(postgres.get_connection_url())
            SQLModel.metadata.create_all(engine)
            with Session(engine, expire_on_commit=False) as seed_session:
                seed_session.add(Org(id=TEST_ORG_ID, name=DEFAULT_ORG_NAME, storage_key="test-bucket"))
                seed_session.commit()
                benchmark = make_benchmark(name="null-byte-run", status=BenchmarkStatus.FINISHED, session=seed_session)
                task = make_task(benchmark, "task-null", status=TaskStatus.FINISHED)
                seed_session.add_all([task, make_task(benchmark, "task-pending")])
                seed_session.flush()
                seed_session.add(
                    EvaluationResult(
                        org_id=benchmark.org_id,
                        task=task.id,
                        agent_caused_exit_reason=AgentCausedExitReason.TIMEOUT,
                        result={"rewards": {"reward": 1.0}, "rationale": "face amount \x00 tail"},
                    )
                )
                seed_session.add(
                    FinalEvaluation(
                        org_id=benchmark.org_id,
                        benchmark=benchmark.id,
                        final_score=100.0,
                        properties={"score_stderr": 0.0, "note": "null \x00 byte"},
                    )
                )
                seed_session.commit()

            def postgres_request_session() -> Generator[Session, None, None]:
                with Session(engine, expire_on_commit=False) as request_session:
                    yield request_session

            previous_override = local_app.dependency_overrides.get(get_session)
            local_app.dependency_overrides[get_session] = postgres_request_session
            try:
                response = client.get(
                    f"/benchmarks/{benchmark.id}/tasks?issue=timed_out_graded",
                    headers={"X-Api-Key": "fake"},
                )
            finally:
                if previous_override is None:
                    local_app.dependency_overrides.pop(get_session, None)
                else:
                    local_app.dependency_overrides[get_session] = previous_override
                engine.dispose()

            assert response.status_code == 200, response.text
            body = response.json()
            assert body["solved_count"] == 1
            assert body["score_stderr"] == 0.0
            assert body["total_count"] == body["issue_counts"]["timed_out_graded"] == 1
            assert body["tasks"][0]["reward"] == 1.0
            assert body["tasks"][0]["agent_caused_exit_reason"] == "TIMEOUT"
