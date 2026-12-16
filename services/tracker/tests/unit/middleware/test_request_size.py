from collections.abc import Iterator

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from tracker.executor.control_app import app as control_app
from tracker.middleware.request_size import MAX_BATCH_BYTES, MAX_REQUEST_BYTES, RequestSizeLimitMiddleware


@pytest.fixture
def client() -> TestClient:
    app = FastAPI()
    app.add_middleware(RequestSizeLimitMiddleware)

    async def echo_size(request: Request) -> dict[str, int]:
        return {"bytes": len(await request.body())}

    for path in (
        "/start-benchmark",
        "/retry-or-resume-benchmark/run-1",
        "/run-groups",
        "/run-groups/group-1/runs",
        "/other",
        "/stop-benchmark/run-1",
        "/agents/my-agent",
        "/v1/benchmarks/sample/datasets/data/blobs/digest",
        "/v1/benchmarks/sample/datasets/data/versions",
    ):
        app.add_api_route(path, echo_size, methods=["POST", "PATCH", "PUT"])
    return TestClient(app)


def _chunks(total: int) -> Iterator[bytes]:
    chunk = b"x" * 65536
    for _ in range(total // len(chunk)):
        yield chunk
    yield b"x" * (total % len(chunk))


@pytest.mark.description("A run request of exactly `MAX_REQUEST_BYTES` returns 200, and one byte more returns 413.")
@pytest.mark.parametrize(
    "path", ["/start-benchmark", "/retry-or-resume-benchmark/run-1", "/run-groups", "/run-groups/group-1/runs"]
)
def test_run_request_at_limit_passes_and_one_byte_over_is_rejected(client: TestClient, path: str) -> None:
    accepted = client.post(path, content=b"x" * MAX_REQUEST_BYTES)
    rejected = client.post(path, content=b"x" * (MAX_REQUEST_BYTES + 1))

    assert accepted.status_code == 200
    assert accepted.json() == {"bytes": MAX_REQUEST_BYTES}
    assert rejected.status_code == 413


@pytest.mark.description("A streamed run request with no content length is rejected once it passes the limit.")
def test_streamed_run_request_without_content_length_is_rejected_once_over_limit(client: TestClient) -> None:
    response = client.post("/start-benchmark", content=_chunks(MAX_REQUEST_BYTES + 1))

    assert response.status_code == 413


@pytest.mark.description("Ordinary endpoints enforce the body limit even without a content length or JSON header.")
@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH"])
def test_default_limit(client: TestClient, method: str) -> None:
    response = client.request(method, "/other", content=_chunks(MAX_REQUEST_BYTES + 1))

    assert response.status_code == 413


@pytest.mark.description("Only the specific upload method gets a larger body limit.")
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/stop-benchmark/run-1"),
        ("PUT", "/agents/my-agent"),
        ("PUT", "/v1/benchmarks/sample/datasets/data/blobs/digest"),
        ("POST", "/v1/benchmarks/sample/datasets/data/versions"),
    ],
)
def test_upload_limits(client: TestClient, method: str, path: str) -> None:
    content = b"x" * (MAX_REQUEST_BYTES + 1)

    assert client.request(method, path, content=content).status_code == 200
    assert client.patch(path, content=content).status_code == 413


@pytest.mark.description("The executor accepts large task lists for authentication and rejects oversized requests.")
def test_control_request_limit() -> None:
    client = TestClient(control_app)
    path = "/executor-control/v1/read_run_state"
    ref = {
        "benchmark_id": "438c61df-d976-4179-bd81-5244425355eb",
        "dispatch_id": "4957e203-8c14-49fc-878c-99604fd2f6d6",
    }
    body = {"ref": ref, "tracked_task_ids": ["task" * 32] * 10000, "create_missing_tasks": False}

    assert client.post(path, json=body).status_code in (401, 403)
    assert client.post(path, headers={"content-length": str(MAX_BATCH_BYTES + 1)}).status_code == 413
