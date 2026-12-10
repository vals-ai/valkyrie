from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from tracker.aws.s3 import S3ObjectStore
from tracker.runtime.storage import StoredObject
import tracker.auth.identity as auth_identity
from tracker.auth.identity import get_current_org
from tracker.local.resources import LocalResources
from main import app
from tests.factories import make_error_result, make_evaluation_result, make_task
from tracker.database.models import (
    Benchmark,
    Org,
    TaskBreakdown,
)
from tracker.types import LocalBenchmarkArguments
from tracker.domain import AgentCausedExitReason, FailureCategory, TaskStatus

_client = TestClient(app)


@pytest.mark.description(
    (
        "Task detail must expose the latest terminal result without leaking another organization.\n"
        "\n"
        "Test cases:\n"
        "- Finished, error, and pending tasks return status-appropriate result fields.\n"
        "- The newest terminal result wins when a newer scheduled-retry row exists.\n"
        "- A benchmark from another organization returns 404."
    )
)
def test_single_task_returns_latest_terminal_result_and_enforces_org_scope(
    database_session: Session,
    example_benchmark_object: Benchmark,
) -> None:
    now = datetime.now(ZoneInfo("UTC"))
    benchmark = example_benchmark_object
    database_session.add(benchmark)
    database_session.flush()

    finished_task = make_task(
        benchmark,
        "finished-task",
        status=TaskStatus.FINISHED,
        finished_at=now,
    )
    task_breakdown = TaskBreakdown(
        sandbox_build_duration=1.0,
        agent_run_duration=2.0,
        evaluation_run_duration=3.0,
        sandbox_run_duration=4.0,
        accounting_id="accounting-session",
        base_generation_allowance_seconds=300.0,
        cumulative_time_credit_cap_seconds=120.0,
        external_service_overhead_seconds=45.0,
        external_service_credit_applied_seconds=45.0,
        external_service_credit_revision=2,
        generation_elapsed_seconds=20.0,
    )
    finished_task.task_breakdown = task_breakdown.id
    database_session.add(task_breakdown)
    error_task = make_task(
        benchmark,
        "error-task",
        status=TaskStatus.ERROR,
        finished_at=now,
    )
    pending_task = make_task(benchmark, "pending-task")
    database_session.add_all([finished_task, error_task, pending_task])
    database_session.flush()
    database_session.add_all(
        [
            make_evaluation_result(
                finished_task,
                "old-attempt",
                {"score": 0.0},
                now - timedelta(minutes=1),
            ),
            make_evaluation_result(
                finished_task,
                "new-attempt",
                {"score": 1.0},
                now,
                exit_reason=AgentCausedExitReason.TIMEOUT,
            ),
            make_error_result(error_task, "old failure", now - timedelta(minutes=1)),
            make_error_result(
                error_task,
                "latest failure",
                now,
                producer="tracker",
                operation="process_task",
                error_type="AgentRunFailedError",
                category=FailureCategory.AGENT,
            ),
            make_error_result(
                error_task,
                "scheduled retry",
                now + timedelta(minutes=1),
                producer="sandbox_provider",
                operation="setup",
                error_type="SandboxSetupError",
                retry_scheduled=True,
                failed_attempt_number=1,
            ),
        ]
    )

    other_org = Org(id=uuid4(), name="other-org")
    other_benchmark = Benchmark(
        org_id=other_org.id,
        name=benchmark.name,
        arguments=benchmark.arguments,
    )
    database_session.add_all([other_org, other_benchmark])
    database_session.commit()

    finished_response = _client.get(f"/benchmarks/{benchmark.id}/tasks/{finished_task.task_id}")
    error_response = _client.get(f"/benchmarks/{benchmark.id}/tasks/{error_task.task_id}")
    pending_response = _client.get(f"/benchmarks/{benchmark.id}/tasks/{pending_task.task_id}")
    other_org_response = _client.get(f"/benchmarks/{other_benchmark.id}/tasks/unknown")

    assert finished_response.status_code == 200
    assert finished_response.json()["evaluation_result"] == {"score": 1.0}
    assert finished_response.json()["agent_caused_exit_reason"] == "TIMEOUT"
    assert finished_response.json()["error_message"] is None
    assert finished_response.json()["task_breakdown"] == {
        "sandbox_build_duration": 1.0,
        "agent_run_duration": 2.0,
        "evaluation_run_duration": 3.0,
        "sandbox_run_duration": 4.0,
        "accounting_id": "accounting-session",
        "base_generation_allowance_seconds": 300.0,
        "cumulative_time_credit_cap_seconds": 120.0,
        "external_service_overhead_seconds": 45.0,
        "external_service_credit_applied_seconds": 45.0,
        "external_service_credit_revision": 2,
        "generation_elapsed_seconds": 20.0,
    }
    assert error_response.status_code == 200
    assert error_response.json()["error_message"] == "latest failure"
    assert error_response.json()["failure_category"] == "agent"
    assert error_response.json()["evaluation_result"] is None
    assert error_response.json()["task_breakdown"] is None
    assert pending_response.status_code == 200
    assert pending_response.json()["error_message"] is None
    assert pending_response.json()["evaluation_result"] is None
    assert pending_response.json()["task_breakdown"] is None
    assert other_org_response.status_code == 404


@pytest.mark.description(
    (
        "Artifact detail must return useful links without signing a missing output archive.\n"
        "\n"
        "Test cases:\n"
        "- Existing output receives a five-minute presigned URL and CloudWatch link.\n"
        "- Missing output returns no S3 URL and does not call the signer again.\n"
        "- Renamed task streams link to the run instead of guessing the historical encoding."
    )
)
@pytest.mark.parametrize("task_id", ["task-with-output", "task:with-output", "task*with-output", "task%with-output"])
def test_task_artifacts_only_presign_existing_output(
    task_id: str,
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark = example_benchmark_object
    task = make_task(benchmark, task_id)
    database_session.add_all([benchmark, task])
    database_session.commit()

    object_exists = AsyncMock(side_effect=lambda key: key.endswith("/agent_output.tar.gz"))
    create_presigned_url = AsyncMock(return_value="https://example.test/presigned")

    async def no_objects(_store: S3ObjectStore, _prefix: str) -> AsyncIterator[StoredObject]:
        return
        yield

    monkeypatch.setattr(S3ObjectStore, "list_objects", no_objects)
    monkeypatch.setattr(S3ObjectStore, "exists", object_exists)
    monkeypatch.setattr(S3ObjectStore, "temporary_download_url", create_presigned_url)

    found_response = _client.get(
        f"/benchmarks/{benchmark.id}/tasks/{task.task_id}/artifacts",
    )
    object_exists.side_effect = lambda _key: False
    missing_response = _client.get(
        f"/benchmarks/{benchmark.id}/tasks/{task.task_id}/artifacts",
    )

    expected_key = f"benchmarks/{benchmark.id}/{task.task_id}/agent_output.tar.gz"
    assert found_response.status_code == 200
    assert found_response.json()["agent_output_url"] == "https://example.test/presigned"
    assert found_response.json()["agent_output_expires_in"] == 300
    assert found_response.json()["agent_output_zip_url"] is None
    assert found_response.json()["agent_output_zip_expires_in"] is None
    cloudwatch_url = found_response.json()["cloudwatch_url"]
    assert "logsV2:log-groups/log-group/" in cloudwatch_url
    assert str(benchmark.id) in cloudwatch_url
    assert ("/log-events/" in cloudwatch_url) is (task_id == "task-with-output")
    object_exists.assert_any_await(expected_key)
    create_presigned_url.assert_awaited_once_with(
        expected_key,
        expires_in=300,
    )
    assert missing_response.status_code == 200
    assert missing_response.json()["agent_output_url"] is None
    assert missing_response.json()["agent_output_expires_in"] is None
    assert missing_response.json()["agent_output_zip_url"] is None
    assert missing_response.json()["agent_output_zip_expires_in"] is None
    assert create_presigned_url.await_count == 1


@pytest.mark.description(
    (
        "The ZIP link comes from the same folder as the tarball link, and only a task without tarballs links a ZIP alone.\n"
        "\n"
        "Test cases:\n"
        "- Step tarballs are chosen by newest modification time and link the ZIP beside them.\n"
        "- A newer step without a ZIP links no older step's ZIP.\n"
        "- A task with only ZIPs links the newest step ZIP.\n"
        "- A root ZIP is ignored while the tarball comes from a step.\n"
        "- A root tarball and ZIP are linked ahead of any step archive.\n"
        "- A task without archives has no links."
    )
)
@pytest.mark.parametrize(
    ("status", "root_outputs", "step_kinds", "expected_tar", "expected_zip"),
    [
        (TaskStatus.FINISHED, (), ("tar", "zip"), "steps/zeta/agent_output.tar.gz", "steps/zeta/agent_output.zip"),
        (TaskStatus.ERROR, (), ("tar", "zip"), "steps/zeta/agent_output.tar.gz", "steps/zeta/agent_output.zip"),
        (TaskStatus.IN_PROGRESS, (), ("tar", "zip"), "steps/zeta/agent_output.tar.gz", "steps/zeta/agent_output.zip"),
        (TaskStatus.FINISHED, (), ("tar", "older-zips"), "steps/zeta/agent_output.tar.gz", None),
        (TaskStatus.FINISHED, (), ("zip",), None, "steps/omega/agent_output.zip"),
        (
            TaskStatus.FINISHED,
            ("agent_output.zip",),
            ("tar", "zip"),
            "steps/zeta/agent_output.tar.gz",
            "steps/zeta/agent_output.zip",
        ),
        (TaskStatus.FINISHED, ("agent_output.tar.gz",), ("tar",), "agent_output.tar.gz", None),
        (
            TaskStatus.FINISHED,
            ("agent_output.tar.gz", "agent_output.zip"),
            ("tar", "zip"),
            "agent_output.tar.gz",
            "agent_output.zip",
        ),
        (TaskStatus.FINISHED, (), (), None, None),
    ],
)
def test_task_artifacts_link_the_zip_beside_the_tarball(
    status: TaskStatus,
    root_outputs: tuple[str, ...],
    step_kinds: tuple[str, ...],
    expected_tar: str | None,
    expected_zip: str | None,
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark = example_benchmark_object
    task = make_task(benchmark, "stepped-task", status=status)
    database_session.add_all([benchmark, task])
    database_session.commit()
    prefix = f"benchmarks/{benchmark.id}/{task.task_id}/"
    now = datetime.now(ZoneInfo("UTC"))
    step_tars = [
        StoredObject(f"{prefix}steps/beta/agent_output.tar.gz", now - timedelta(minutes=1), size=1),
        StoredObject(f"{prefix}steps/alpha/agent_output.tar.gz", now - timedelta(minutes=3), size=1),
        StoredObject(f"{prefix}steps/epsilon/agent_output.tar.gz", None, size=1),
        StoredObject(f"{prefix}steps/beta/artifacts/agent_output.tar.gz", now, size=1),
        StoredObject(f"{prefix}steps/delta/agent_output.tar.gz.old", now, size=1),
        StoredObject(f"{prefix}steps/gamma/agent_output.tar.gz", now - timedelta(minutes=2), size=1),
        StoredObject(f"{prefix}steps/zeta/agent_output.tar.gz", now - timedelta(seconds=30), size=1),
    ]
    step_zips = [
        StoredObject(f"{prefix}steps/alpha/agent_output.zip", now - timedelta(minutes=3), size=1),
        StoredObject(f"{prefix}steps/beta/artifacts/agent_output.zip", now + timedelta(minutes=1), size=1),
        StoredObject(f"{prefix}steps/zeta/agent_output.zip", now - timedelta(seconds=30), size=1),
        StoredObject(f"{prefix}steps/zeta/agent_output.zip.old", now + timedelta(minutes=1), size=1),
        StoredObject(f"{prefix}steps/omega/agent_output.zip", now, size=1),
    ]
    older_zips = [item for item in step_zips if "/zeta/" not in item.key]
    stored = [
        *(step_tars if "tar" in step_kinds else []),
        *(step_zips if "zip" in step_kinds else []),
        *(older_zips if "older-zips" in step_kinds else []),
    ]

    async def exists(_store: S3ObjectStore, key: str) -> bool:
        return key in {f"{prefix}{name}" for name in root_outputs} or any(item.key == key for item in stored)

    async def stat(_store: S3ObjectStore, key: str) -> StoredObject:
        raise AssertionError(f"artifact links never inspect objects: {key}")

    async def list_objects(_store: S3ObjectStore, listed: str) -> AsyncIterator[StoredObject]:
        assert listed == f"{prefix}steps/"
        for item in stored:
            yield item

    create_presigned_url = AsyncMock(return_value="https://example.test/presigned")
    monkeypatch.setattr(S3ObjectStore, "exists", exists)
    monkeypatch.setattr(S3ObjectStore, "stat", stat)
    monkeypatch.setattr(S3ObjectStore, "list_objects", list_objects)
    monkeypatch.setattr(S3ObjectStore, "temporary_download_url", create_presigned_url)

    response = _client.get(f"/benchmarks/{benchmark.id}/tasks/{task.task_id}/artifacts")

    body = response.json()
    expected_links = [name for name in (expected_tar, expected_zip) if name is not None]
    assert response.status_code == 200
    assert (body["agent_output_url"] is not None) is (expected_tar is not None)
    assert (body["agent_output_expires_in"] == 300) is (expected_tar is not None)
    assert (body["agent_output_zip_url"] is not None) is (expected_zip is not None)
    assert (body["agent_output_zip_expires_in"] == 300) is (expected_zip is not None)
    assert [call.args for call in create_presigned_url.await_args_list] == [
        (f"{prefix}{name}",) for name in expected_links
    ]
    assert all(call.kwargs == {"expires_in": 300} for call in create_presigned_url.await_args_list)


@pytest.mark.description("Run artifacts are scoped to the run, and storage errors map to HTTP statuses.")
@pytest.mark.parametrize("task_id", ["task", "task:one"])
def test_run_artifacts_are_scoped_and_storage_errors_are_mapped(
    task_id: str,
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from botocore.exceptions import ClientError
    from tracker.aws.clients import AWSClientProvider

    benchmark = example_benchmark_object
    other_org = Org(id=uuid4(), name="other-artifacts")
    other = Benchmark(org_id=other_org.id, name="other", arguments=benchmark.arguments)
    database_session.add_all([benchmark, other_org, other])
    database_session.commit()
    root = f"benchmarks/{benchmark.id}/"
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.list_objects_v2.return_value = {
        "Contents": [
            {"Key": root + f"{task_id}/result.json", "Size": 2},
            {"Key": root + f"{task_id}-other/file", "Size": 1},
        ],
        "NextContinuationToken": "next",
    }
    client.head_object.return_value = {"ContentLength": 2}
    client.generate_presigned_url.return_value = "https://download.test/file"
    monkeypatch.setattr(AWSClientProvider, "s3_client", lambda _: client)
    response = _client.get(
        f"/benchmarks/{benchmark.id}/artifacts",
        params={"prefix": task_id, "cursor": "previous", "limit": 2},
    )
    assert response.status_code == 200, response.text
    assert response.json() == {
        "artifacts": [
            {"path": f"{task_id}/result.json", "size": 2, "last_modified": None, "etag": None, "content": None}
        ],
        "next_cursor": "next",
    }
    client.list_objects_v2.assert_awaited_once_with(
        Bucket="test-bucket",
        Prefix=root + task_id,
        MaxKeys=2,
        ExpectedBucketOwner="123456789012",
        ContinuationToken="previous",
    )
    response = _client.get(
        f"/benchmarks/{benchmark.id}/artifacts/download-url",
        params={"path": f"{task_id}/result.json"},
    )
    assert response.status_code == 200
    assert response.json()["download_url"] == "https://download.test/file"
    client.generate_presigned_url.assert_awaited_once_with(
        "get_object",
        Params={
            "Bucket": "test-bucket",
            "Key": root + f"{task_id}/result.json",
            "ResponseContentDisposition": "attachment; filename*=UTF-8''result.json",
        },
        ExpiresIn=300,
    )
    for endpoint, params in (("artifacts", {}), ("artifacts/download-url", {"path": "file"})):
        assert _client.get(f"/benchmarks/{other.id}/{endpoint}", params=params).status_code == 404
    for path in ("../other", "/outside", "task/../file", "a\\b"):
        assert (
            _client.get(f"/benchmarks/{benchmark.id}/artifacts/download-url", params={"path": path}).status_code == 400
        )
    for code, status in (("NoSuchKey", 404), ("AccessDenied", 403), ("InternalError", 502)):
        client.head_object.side_effect = ClientError({"Error": {"Code": code}}, "HeadObject")
        assert (
            _client.get(f"/benchmarks/{benchmark.id}/artifacts/download-url", params={"path": "file"}).status_code
            == status
        )


@pytest.mark.description(
    (
        "Serve local output over HTTP while enforcing organization and path boundaries.\n"
        "\n"
        "Test cases:\n"
        "- Task and run download links return the existing artifact bytes.\n"
        "- The task response links the tarball and the ZIP, and both links download their bytes.\n"
        "- A ZIP alone yields only a ZIP link.\n"
        "- Traversal and symlink escapes fail without exposing files.\n"
        "- Other organizations, unauthenticated requests, and missing files cannot download."
    )
)
def test_local_task_artifacts_use_existing_files(
    database_session: Session, example_benchmark_object: Benchmark, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    benchmark = example_benchmark_object
    benchmark.arguments = LocalBenchmarkArguments.model_validate(
        {
            **benchmark.arguments.model_dump(),
            "environment": "local",
            "properties": LocalResources(data_root=tmp_path),
            "sandbox_provider": "docker",
        }
    )
    task = make_task(benchmark, "local task:one")
    database_session.add_all([benchmark, task])
    database_session.commit()
    root = tmp_path / "orgs" / str(benchmark.org_id)
    output = root / "objects" / "benchmarks" / str(benchmark.id) / task.task_id / "agent_output.tar.gz"
    output.parent.mkdir(parents=True)
    output.write_bytes(b"archive")
    endpoint = f"/benchmarks/{benchmark.id}/tasks/{task.task_id}/artifacts"
    response = _client.get(endpoint)
    assert response.status_code == 200, response.text
    download_url = response.json()["agent_output_url"]
    assert download_url.startswith("http://testserver/")
    assert _client.get(download_url).content == b"archive"
    artifact_endpoint = f"/benchmarks/{benchmark.id}/artifacts/download-url"
    zipped = output.with_name("agent_output.zip")
    zipped.write_bytes(b"zip")
    both = _client.get(endpoint).json()
    assert _client.get(both["agent_output_url"]).content == b"archive"
    assert _client.get(both["agent_output_zip_url"]).content == b"zip"
    assert both["agent_output_zip_expires_in"] == 0
    zip_link = _client.get(artifact_endpoint, params={"path": f"{task.task_id}/agent_output.zip"})
    assert zip_link.status_code == 200, zip_link.text
    assert _client.get(zip_link.json()["download_url"]).content == b"zip"

    path = f"{task.task_id}/agent_output.tar.gz"
    artifact_link = _client.get(artifact_endpoint, params={"path": path})
    assert artifact_link.status_code == 200, artifact_link.text
    assert artifact_link.json()["expires_in"] == 0
    assert _client.get(artifact_link.json()["download_url"]).content == b"archive"

    for invalid in ("../outside", "/outside", "task/../file", "a\\b"):
        assert _client.get(artifact_endpoint, params={"path": invalid, "download": "true"}).status_code == 400
    outside = tmp_path / "outside"
    outside.write_bytes(b"private")
    (output.parent / "escape").symlink_to(outside)
    assert (
        _client.get(artifact_endpoint, params={"path": f"{task.task_id}/escape", "download": "true"}).status_code == 400
    )

    with monkeypatch.context() as scoped:
        scoped.setitem(app.dependency_overrides, get_current_org, lambda: Org(id=uuid4(), name="other"))
        assert _client.get(download_url).status_code == 404
    with monkeypatch.context() as scoped:
        scoped.delitem(app.dependency_overrides, get_current_org)
        scoped.setattr(auth_identity, "AUTH_REQUIRED", True)
        assert _client.get(download_url).status_code == 401
    assert response.json()["agent_output_expires_in"] == 0
    assert response.json()["cloudwatch_url"].startswith("http://testserver/")
    assert _client.get(response.json()["cloudwatch_url"]).status_code == 200
    output.unlink()
    zip_only = _client.get(endpoint).json()
    assert zip_only["agent_output_url"] is None
    assert _client.get(zip_only["agent_output_zip_url"]).content == b"zip"
    assert _client.get(download_url).status_code == 404
    step_output = output.parent / "steps" / "v1.2" / "agent_output.tar.gz"
    step_output.parent.mkdir(parents=True)
    step_output.write_bytes(b"step archive")
    assert _client.get(_client.get(endpoint).json()["agent_output_url"]).content == b"step archive"


@pytest.mark.description(
    (
        "A task's trajectory route returns the newest saved ATIF trajectory.\n"
        "\n"
        "Test cases:\n"
        "- The newest native or converted trajectory under the task wins.\n"
        "- Files outside the trajectory layout are ignored.\n"
        "- A task without a trajectory returns 204.\n"
        "- An oversized trajectory returns 413 without being read.\n"
        "- A trajectory that is not a valid JSON object returns 502."
    )
)
def test_task_trajectory_returns_newest_saved_trajectory(
    database_session: Session,
    example_benchmark_object: Benchmark,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark = example_benchmark_object
    task = make_task(benchmark, "task-with-trace")
    database_session.add_all([benchmark, task])
    database_session.commit()
    prefix = f"benchmarks/{benchmark.id}/{task.task_id}/"
    now = datetime(2026, 1, 1, tzinfo=ZoneInfo("UTC"))
    stored = [
        StoredObject(f"{prefix}atif/trajectory.json", now, size=10),
        StoredObject(
            f"{prefix}steps/agent/atif/converted/attempt-2/trajectory.json", now + timedelta(minutes=2), size=20
        ),
        StoredObject(
            f"{prefix}steps/agent/atif/converted/attempt-2/conversion.json", now + timedelta(minutes=3), size=5
        ),
        StoredObject(f"{prefix}output/trajectory.json", now + timedelta(minutes=4), size=5),
    ]

    async def list_objects(_store: S3ObjectStore, list_prefix: str) -> AsyncIterator[StoredObject]:
        assert list_prefix == prefix
        for item in stored:
            yield item

    get_bytes = AsyncMock(return_value=b'{"agent": {"name": "terminus2", "version": "1"}, "steps": []}')
    monkeypatch.setattr(S3ObjectStore, "list_objects", list_objects)
    monkeypatch.setattr(S3ObjectStore, "get_bytes", get_bytes)
    endpoint = f"/benchmarks/{benchmark.id}/tasks/{task.task_id}/trajectory"

    response = _client.get(endpoint)

    assert response.status_code == 200, response.text
    assert response.json() == {
        "path": f"{task.task_id}/steps/agent/atif/converted/attempt-2/trajectory.json",
        "size_bytes": 20,
        "trajectory": {"agent": {"name": "terminus2", "version": "1"}, "steps": []},
    }
    get_bytes.assert_awaited_once_with(f"{prefix}steps/agent/atif/converted/attempt-2/trajectory.json")

    stored[:] = [StoredObject(f"{prefix}result.json", now, size=2)]
    assert _client.get(endpoint).status_code == 204

    stored[:] = [StoredObject(f"{prefix}atif/trajectory.json", now, size=26 * 1024 * 1024)]
    assert _client.get(endpoint).status_code == 413
    assert get_bytes.await_count == 1

    stored[:] = [StoredObject(f"{prefix}atif/trajectory.json", now, size=9)]
    get_bytes.return_value = b'{"steps":'
    assert _client.get(endpoint).status_code == 502

    get_bytes.return_value = b"[]"
    assert _client.get(endpoint).status_code == 502


@pytest.mark.description(
    (
        "An artifact preview returns the start of a saved file as text and leaves binary files without content.\n"
        "\n"
        "Test cases:\n"
        "- A small text file returns all of its content.\n"
        "- A file over 64 KiB returns its first 64 KiB and is marked truncated.\n"
        "- A binary file returns its size and no content.\n"
        "- A repeat request with the returned ETag gets 304.\n"
        "- An inline list returns only small text files with their content.\n"
        "- Traversal paths fail, and missing files and directories return 404."
    )
)
def test_artifact_preview_returns_text_start(
    database_session: Session, example_benchmark_object: Benchmark, tmp_path: Path
) -> None:
    benchmark = example_benchmark_object
    benchmark.arguments = LocalBenchmarkArguments.model_validate(
        {
            **benchmark.arguments.model_dump(),
            "environment": "local",
            "properties": LocalResources(data_root=tmp_path),
            "sandbox_provider": "docker",
        }
    )
    task = make_task(benchmark, "task-with-files")
    database_session.add_all([benchmark, task])
    database_session.commit()
    folder = tmp_path / "orgs" / str(benchmark.org_id) / "objects" / "benchmarks" / str(benchmark.id) / task.task_id
    folder.mkdir(parents=True)
    (folder / "result.json").write_text('{"reward": 1}')
    (folder / "long.log").write_text("é" * (40 * 1024))
    (folder / "output.bin").write_bytes(b"\x00\x01\x02")
    endpoint = f"/benchmarks/{benchmark.id}/artifacts/preview"

    small = _client.get(endpoint, params={"path": f"{task.task_id}/result.json"})
    assert small.status_code == 200, small.text
    assert small.json() == {
        "path": f"{task.task_id}/result.json",
        "size": 13,
        "content": '{"reward": 1}',
        "truncated": False,
    }

    long = _client.get(endpoint, params={"path": f"{task.task_id}/long.log"}).json()
    assert (long["size"], long["truncated"], long["content"]) == (80 * 1024, True, "é" * (32 * 1024))

    binary = _client.get(endpoint, params={"path": f"{task.task_id}/output.bin"}).json()
    assert (binary["size"], binary["content"], binary["truncated"]) == (3, None, False)

    etag = small.headers["etag"]
    assert small.headers["cache-control"] == "private, no-cache"
    assert small.headers["server-timing"].startswith("storage;dur=")
    repeat = _client.get(endpoint, params={"path": f"{task.task_id}/result.json"}, headers={"If-None-Match": etag})
    assert (repeat.status_code, repeat.content, repeat.headers["etag"]) == (304, b"", etag)

    listing = _client.get(f"/benchmarks/{benchmark.id}/artifacts", params={"prefix": task.task_id, "inline": True})
    assert {entry["path"]: entry["content"] for entry in listing.json()["artifacts"]} == {
        f"{task.task_id}/long.log": None,
        f"{task.task_id}/output.bin": None,
        f"{task.task_id}/result.json": '{"reward": 1}',
    }
    assert listing.headers["server-timing"].startswith("list;dur=")

    assert _client.get(endpoint, params={"path": "../outside"}).status_code == 400
    assert _client.get(endpoint, params={"path": f"{task.task_id}/missing.txt"}).status_code == 404
    assert _client.get(endpoint, params={"path": task.task_id}).status_code == 404
    assert _client.get(endpoint, params={"path": f"{task.task_id}/result.json/child"}).status_code == 404


class _RangeBody:
    def __init__(self, content: bytes) -> None:
        self._content = content

    async def __aenter__(self) -> _RangeBody:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        pass

    async def read(self, amount: int = -1) -> bytes:
        content, self._content = self._content, b""
        return content


@pytest.mark.description(
    (
        "A managed artifact preview makes one ranged read and caches it by ETag.\n"
        "\n"
        "Test cases:\n"
        "- The size and truncation come from `Content-Range` with no metadata request.\n"
        "- A matching `If-None-Match` returns 304 and a missing artifact returns 404.\n"
        "- An inline list reads only small text files."
    )
)
def test_managed_artifact_preview_reads_one_range(
    database_session: Session, example_benchmark_object: Benchmark, monkeypatch: pytest.MonkeyPatch
) -> None:
    from botocore.exceptions import ClientError
    from tracker.aws.clients import AWSClientProvider

    benchmark = example_benchmark_object
    database_session.add(benchmark)
    database_session.commit()
    root = f"benchmarks/{benchmark.id}/"
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.get_object.side_effect = lambda **_: {
        "Body": _RangeBody(b"ab"),
        "ContentRange": "bytes 0-65535/70000",
        "ETag": '"v1"',
    }
    monkeypatch.setattr(AWSClientProvider, "s3_client", lambda _: client)
    endpoint = f"/benchmarks/{benchmark.id}/artifacts/preview"

    preview = _client.get(endpoint, params={"path": "task/log.txt"})
    assert preview.status_code == 200, preview.text
    assert preview.json() == {"path": "task/log.txt", "size": 70000, "content": "ab", "truncated": True}
    assert (preview.headers["etag"], preview.headers["cache-control"]) == ('"v1"', "private, no-cache")
    client.head_object.assert_not_awaited()
    client.get_object.assert_awaited_once_with(
        Bucket="test-bucket", Key=root + "task/log.txt", Range="bytes=0-65535", ExpectedBucketOwner="123456789012"
    )

    client.get_object.side_effect = ClientError({"Error": {"Code": "304"}}, "GetObject")
    cached = _client.get(endpoint, params={"path": "task/log.txt"}, headers={"If-None-Match": 'W/"v1"'})
    assert (cached.status_code, cached.headers["etag"]) == (304, '"v1"')
    assert client.get_object.await_args.kwargs["IfNoneMatch"] == '"v1"'

    client.get_object.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    assert _client.get(endpoint, params={"path": "task/missing.txt"}).status_code == 404

    client.list_objects_v2.return_value = {
        "Contents": [
            {"Key": root + "task/image.png", "Size": 3, "ETag": '"image"'},
            {"Key": root + "task/result.json", "Size": 2, "ETag": '"small"'},
            {"Key": root + "task/trace.json", "Size": 20000, "ETag": '"large"'},
        ]
    }
    client.get_object.reset_mock()
    client.get_object.side_effect = lambda **_: {"Body": _RangeBody(b"{}"), "ContentLength": 2, "ETag": '"small"'}
    listing = _client.get(f"/benchmarks/{benchmark.id}/artifacts", params={"prefix": "task", "inline": True})
    assert [(entry["etag"], entry["content"]) for entry in listing.json()["artifacts"]] == [
        ('"image"', None),
        ('"small"', "{}"),
        ('"large"', None),
    ]
    assert [call.kwargs["Key"] for call in client.get_object.await_args_list] == [root + "task/result.json"]
