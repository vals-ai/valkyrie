import asyncio
from concurrent.futures import ThreadPoolExecutor
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import re
from uuid import UUID, uuid4
from zipfile import ZIP_STORED

import pytest
from botocore.exceptions import ClientError
from botocore.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import Engine, event, text
from sqlalchemy.exc import IntegrityError
from sqlmodel import Session, col, select

from main import app
from tracker.auth.identity import RequestIdentity, get_current_identity, get_current_org, get_current_starter
from tracker.database.models import BenchmarkDefinition, Dataset, DatasetUpload, Org
from tracker.database.session import get_session
from tracker.domain import DatasetUploadStatus
from tracker.exceptions import DatasetUploadConflictError, ResourceArchivedError
from tracker.repositories.access_key_revocation import AccessKeyRevocationRepository
from tracker.repositories.benchmark_definition import BenchmarkDefinitionRepository
from tracker.repositories.dataset import DatasetRepository
from tracker.repositories.dataset_upload import DatasetUploadRepository
from tracker.repositories.dataset_version import DatasetVersionRepository
from tracker.services.access_keys import AccessKeyUsageRecorder
from tracker.services.memberships import MembershipCache
from tracker.types import DatasetUploadResponse, VersionCreateRequest
from tracker.local.storage import FilesystemObjectStore
from tracker.local import config as local_config
from tracker.local.resources import LocalResources
from tracker.clients.dataset_uploads import UploadNotifications
from tracker.runtime.artifacts import dataset_blob_key, dataset_file_key, dataset_upload_key
import tracker.dataset_worker as dataset_worker
import tracker.dataset_lambda as dataset_lambda
from tracker import config
from tracker.aws.clients import AWSClientProvider
from tracker.dataset_worker import clean_uploads, execute_upload, run_claimed_upload, run_worker
import tracker.api.dataset_uploads as upload_routes
import tracker.services.datasets.worker as upload_processing
from tests.unit.datasets.support import TASK, archive_digest_of, zip_bytes

_OWNER = "user:author"
_SHA256 = "a" * 64
_TASK_DIGEST = "sha256:" + "b" * 64
_REQUEST = VersionCreateRequest(tasks={"task-a": _TASK_DIGEST}, tags=["reviewed"])
_STORED_SIZES = {_TASK_DIGEST: 100}


@pytest.fixture
def dataset_id(postgres_session: Session) -> UUID:
    org = Org(name="uploads-org")
    postgres_session.add(org)
    postgres_session.commit()
    benchmark = BenchmarkDefinitionRepository(postgres_session).create(org.id, "bench", "", None)
    return DatasetRepository(postgres_session).create(benchmark.id, "validation", "", None).id


@pytest.fixture
def upload_identity(postgres_session: Session, dataset_id: UUID) -> RequestIdentity:
    dataset = postgres_session.get(Dataset, dataset_id)
    assert dataset is not None
    benchmark = postgres_session.get(BenchmarkDefinition, dataset.benchmark_definition_id)
    assert benchmark is not None
    org = postgres_session.get(Org, benchmark.org_id)
    assert org is not None
    postgres_session.commit()

    return RequestIdentity(org=org, user_id="author")


@pytest.fixture
async def upload_client(
    postgres_engine: Engine,
    upload_identity: RequestIdentity,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[AsyncClient, FilesystemObjectStore]]:
    def request_session() -> Iterator[Session]:
        with Session(postgres_engine, expire_on_commit=False) as session:
            yield session

    monkeypatch.setitem(app.dependency_overrides, get_session, request_session)
    monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: upload_identity)
    monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: upload_identity.org)
    monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: upload_identity)
    monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path))
    monkeypatch.setattr(upload_routes, "notifications", UploadNotifications(postgres_engine))
    root = tmp_path / "orgs" / str(upload_identity.org.id)
    objects = FilesystemObjectStore(root / "objects", root / "staging")
    client = AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost")
    try:
        yield client, objects
    finally:
        await client.aclose()


class MockUploadLambda:
    def __init__(self) -> None:
        self.tasks: list[asyncio.Task[None]] = []
        self.lock = asyncio.Lock()
        self.failures = 0

    async def _deliver(self, event: dict[str, object]) -> None:
        async with self.lock:
            await asyncio.to_thread(dataset_lambda.lambda_handler, event, None)

    async def invoke(self, *, FunctionName: str, InvocationType: str, Payload: str) -> dict[str, int]:
        assert FunctionName == "dataset-uploads-test" and InvocationType == "Event"
        if self.failures:
            self.failures -= 1
            raise ClientError({"Error": {"Code": "ServiceException", "Message": "Unavailable"}}, "Invoke")
        self.tasks.append(asyncio.create_task(self._deliver(json.loads(Payload))))
        return {"StatusCode": 202}


@pytest.fixture(params=["worker", "lambda"])
async def upload_worker(
    postgres_engine: Engine,
    upload_client: tuple[AsyncClient, FilesystemObjectStore],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> AsyncIterator[MockUploadLambda | None]:
    if request.param == "lambda":
        client = MockUploadLambda()

        @asynccontextmanager
        async def lambda_client(
            _provider: AWSClientProvider, _config: Config | None = None
        ) -> AsyncGenerator[MockUploadLambda]:
            yield client

        monkeypatch.setattr(config, "DATASET_UPLOAD_FUNCTION", "dataset-uploads-test")
        monkeypatch.setattr(AWSClientProvider, "lambda_client", lambda_client)
        monkeypatch.setattr(dataset_lambda, "engine", postgres_engine)
        monkeypatch.setattr(dataset_lambda, "_database", None)
        monkeypatch.setattr(dataset_lambda, "_SCRATCH_ROOT", tmp_path / "lambda-scratch")
        monkeypatch.delenv("DATASET_UPLOAD_DATABASE_SECRET", raising=False)
        try:
            yield client
        finally:
            async with asyncio.timeout(30):
                await asyncio.gather(*client.tasks)
        return
    configuration = tmp_path / "worker.json"
    configuration.write_text(json.dumps({"data_root": str(tmp_path)}))
    monkeypatch.setenv("DATABASE_URL", postgres_engine.url.render_as_string(hide_password=False))
    monkeypatch.setattr(dataset_worker, "_RECOVERY_SECONDS", 120)
    worker = asyncio.create_task(run_worker(postgres_engine, configuration))
    try:
        yield
    finally:
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass


async def _wait_status(client: AsyncClient, path: str, status: DatasetUploadStatus) -> None:
    async with asyncio.timeout(60):
        response = await client.get(f"{path}/events")
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "private, no-store"
    updates = [
        DatasetUploadResponse.model_validate_json(line.removeprefix("data: "))
        for line in response.text.splitlines()
        if line.startswith("data: ")
    ]
    assert updates and updates[-1].status == status, response.text


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[datetime]:
    moments = [datetime(2026, 11, 16, tzinfo=UTC)]

    def now() -> datetime:
        return moments[0]

    monkeypatch.setattr("tracker.repositories.dataset_upload._now", now)
    return moments


def _create(repository: DatasetUploadRepository, dataset_id: UUID) -> DatasetUpload:
    return repository.create_upload(dataset_id, uuid4(), _OWNER, _SHA256, 100, "author@example.test")


def _ready(
    repository: DatasetUploadRepository, dataset_id: UUID, request: VersionCreateRequest = _REQUEST
) -> DatasetUpload:
    upload = _create(repository, dataset_id)
    repository.queue_upload(dataset_id, upload.id, _OWNER)
    claimed = repository.claim_upload()
    assert claimed is not None and claimed.lease_id is not None
    return repository.complete_upload(claimed.id, claimed.lease_id, request, {_TASK_DIGEST: 100})


@pytest.mark.description("Upload jobs retain their identity and reviewed version across sessions and worker restarts.")
class TestDatasetUploads:
    @pytest.mark.description("A failed Lambda dispatch leaves the upload queued until scheduled recovery validates it.")
    @pytest.mark.parametrize("upload_worker", ["lambda"], indirect=True)
    async def test_lambda_dispatch_recovery(
        self,
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
        upload_worker: MockUploadLambda | None,
        tmp_path: Path,
    ) -> None:
        assert upload_worker is not None
        upload_worker.failures = 1
        client, objects = upload_client
        content = zip_bytes({f"task-a/{name}": value for name, value in TASK.items()})
        upload_id = uuid4()
        path = f"/v1/benchmarks/bench/datasets/validation/uploads/{upload_id}"
        created = await client.put(
            path, json={"archive_sha256": hashlib.sha256(content).hexdigest(), "archive_size": len(content)}
        )
        assert created.status_code == 200
        await objects.put_bytes(dataset_upload_key(str(dataset_id), str(upload_id)), content)

        response = await client.post(f"{path}/complete")

        assert response.status_code == 200 and response.json()["status"] == "QUEUED"
        assert DatasetUploadRepository(postgres_session).pending_upload_ids() == [upload_id]

        await dataset_lambda.process_event(postgres_engine, dataset_lambda.UploadEvent(maintenance=True), tmp_path)
        await _wait_status(client, path, DatasetUploadStatus.READY)

        postgres_session.expire_all()
        ready = DatasetUploadRepository(postgres_session).get_upload(dataset_id, upload_id, _OWNER)
        assert ready is not None and ready.attempts == 1

    @pytest.mark.description(
        "Lambda events process only their upload, ignore duplicates, and recover an abandoned claim through maintenance."
    )
    @pytest.mark.parametrize("upload_worker", ["lambda"], indirect=True)
    @pytest.mark.usefixtures("upload_worker")
    async def test_lambda_claim_recovery(
        self,
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
        clock: list[datetime],
        tmp_path: Path,
    ) -> None:
        client, objects = upload_client
        repository = DatasetUploadRepository(postgres_session)
        content = zip_bytes({f"task-a/{name}": value for name, value in TASK.items()})
        ids: list[UUID] = []
        for _ in range(2):
            upload = repository.create_upload(
                dataset_id, uuid4(), _OWNER, hashlib.sha256(content).hexdigest(), len(content), None
            )
            ids.append(upload.id)
            await objects.put_bytes(dataset_upload_key(str(dataset_id), str(upload.id)), content)
            repository.queue_upload(dataset_id, upload.id, _OWNER)

        for _ in range(2):
            await asyncio.to_thread(dataset_lambda.lambda_handler, {"upload_id": str(ids[1])}, None)

        postgres_session.expire_all()
        untouched = repository.get_upload(dataset_id, ids[0], _OWNER)
        finished = repository.get_upload(dataset_id, ids[1], _OWNER)
        assert untouched is not None and untouched.status == DatasetUploadStatus.QUEUED
        assert finished is not None and finished.status == DatasetUploadStatus.READY and finished.attempts == 1
        claimed = repository.claim_upload(ids[0])
        assert claimed is not None and claimed.lease_id is not None
        assert repository.pending_upload_ids() == []
        clock[0] += timedelta(minutes=3)
        stale = tmp_path / "lambda-scratch"
        stale.mkdir()
        (stale / "abandoned.zip").write_bytes(b"partial archive")

        await dataset_lambda.process_event(postgres_engine, dataset_lambda.UploadEvent(maintenance=True), tmp_path)
        await _wait_status(
            client,
            f"/v1/benchmarks/bench/datasets/validation/uploads/{ids[0]}",
            DatasetUploadStatus.READY,
        )

        postgres_session.expire_all()
        recovered = repository.get_upload(dataset_id, ids[0], _OWNER)
        assert recovered is not None and recovered.status == DatasetUploadStatus.READY and recovered.attempts == 2
        assert not (stale / "abandoned.zip").exists()
        assert repository.pending_upload_ids() == []

    @pytest.mark.description(
        "Upload notifications isolate subscribers and resume after their database connection closes."
    )
    async def test_upload_notifications(
        self, postgres_engine: Engine, postgres_session: Session, dataset_id: UUID
    ) -> None:
        repository = DatasetUploadRepository(postgres_session)
        upload = _create(repository, dataset_id)
        notifications = UploadNotifications(postgres_engine)
        async with notifications.watch(str(upload.id)) as matching, notifications.watch(str(uuid4())) as other:
            async with notifications.watch() as queued:
                async with asyncio.timeout(10):
                    await asyncio.gather(matching.wait(), other.wait(), queued.wait())
                matching.clear()
                other.clear()
                queued.clear()

                repository.queue_upload(dataset_id, upload.id, _OWNER)

                async with asyncio.timeout(10):
                    await asyncio.gather(matching.wait(), queued.wait())
                assert not other.is_set()

                matching.clear()
                with postgres_engine.connect() as observer:
                    observer.execute(
                        text("SELECT pg_terminate_backend(:pid)"),
                        {
                            "pid": observer.execute(
                                text(
                                    "SELECT pid FROM pg_stat_activity WHERE datname = current_database() "
                                    "AND query = 'LISTEN valkyrie_dataset_uploads'"
                                )
                            ).scalar_one()
                        },
                    )
                    observer.commit()
                async with asyncio.timeout(15):
                    await matching.wait()
                    matching.clear()
                    await matching.wait()
                matching.clear()
                other.clear()
                queued.clear()

                repository.cancel_upload(dataset_id, upload.id, _OWNER)

                async with asyncio.timeout(10):
                    await asyncio.gather(matching.wait(), queued.wait())
                assert not other.is_set()

    @pytest.mark.description(
        "Validation stores task archives concurrently within its limit and cancels pending transfers on storage denial."
    )
    @pytest.mark.parametrize("denied", [False, True])
    async def test_concurrent_archive_storage(
        self,
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        denied: bool,
    ) -> None:
        _, objects = upload_client
        content = zip_bytes(
            {
                f"task-{index}/{name}": f"Task {index}".encode() if name == "instruction.md" else value
                for index in range(4)
                for name, value in TASK.items()
            }
        )
        repository = DatasetUploadRepository(postgres_session)
        upload_id = repository.create_upload(
            dataset_id, uuid4(), _OWNER, hashlib.sha256(content).hexdigest(), len(content), None
        ).id
        await objects.put_bytes(dataset_upload_key(str(dataset_id), str(upload_id)), content)
        repository.queue_upload(dataset_id, upload_id, _OWNER)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        original = FilesystemObjectStore.put_stream
        started = asyncio.Event()
        release = asyncio.Event()
        active = 0
        peak = 0
        first: str | None = None
        monkeypatch.setattr(upload_processing, "STORAGE_CONCURRENCY", 2)

        async def store(
            storage: FilesystemObjectStore,
            key: str,
            chunks: AsyncIterable[bytes],
            *,
            should_continue: Callable[[], bool] | None = None,
            overwrite: bool = True,
        ) -> int:
            nonlocal active, peak, first
            active += 1
            peak = max(peak, active)
            if first is None:
                first = key
            if active == 2:
                started.set()
            try:
                await release.wait()
                if denied:
                    if key == first:
                        raise ClientError({"Error": {"Code": "AccessDenied", "Message": "Denied"}}, "PutObject")
                    await asyncio.Event().wait()

                return await original(storage, key, chunks, should_continue=should_continue, overwrite=overwrite)
            finally:
                active -= 1

        monkeypatch.setattr(FilesystemObjectStore, "put_stream", store)
        processing = asyncio.create_task(execute_upload(postgres_engine, upload_id, claimed.lease_id, tmp_path))
        try:
            async with asyncio.timeout(30):
                await started.wait()
                assert active == 2
                release.set()
                await processing
        finally:
            processing.cancel()
            await asyncio.gather(processing, return_exceptions=True)

        assert peak == 2 and active == 0
        assert not list(tmp_path.glob("dataset-upload-*"))
        postgres_session.expire_all()
        finished = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert finished is not None
        if denied:
            assert finished.status == DatasetUploadStatus.FAILED
            assert finished.error == "Storage access was denied"
        else:
            assert finished.status == DatasetUploadStatus.READY and finished.task_count == 4
            assert finished.review is not None
            request = VersionCreateRequest.model_validate(finished.review["request"])
            for digest in request.tasks.values():
                assert archive_digest_of(await objects.get_bytes(dataset_blob_key(str(dataset_id), digest))) == digest

    @pytest.mark.description(
        "Confirmation publishes reviewed tasks with their current stored sizes. Missing content can be restored before retrying."
    )
    @pytest.mark.parametrize("preexisting", [False, True])
    @pytest.mark.usefixtures("upload_worker")
    async def test_archive_to_published_version(
        self,
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        preexisting: bool,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
    ) -> None:
        repository = DatasetUploadRepository(postgres_session)
        client, objects = upload_client
        base = "/v1/benchmarks/bench/datasets/validation"
        existing = zip_bytes(TASK, compression=ZIP_STORED)
        if preexisting:
            await objects.put_bytes(dataset_blob_key(str(dataset_id), archive_digest_of(existing)), existing)
        content = zip_bytes(
            {f"{task_id}/{name}": value for task_id in ("task-a", "task-b") for name, value in TASK.items()}
        )
        upload_id = uuid4()
        upload_path = f"{base}/uploads/{upload_id}"
        intent = {"archive_sha256": hashlib.sha256(content).hexdigest(), "archive_size": len(content)}
        created = await client.put(upload_path, json=intent)
        assert created.status_code == 200, created.text
        assert (await client.put(upload_path, json=intent)).json() == created.json()
        assert (await client.post(f"{upload_path}/form")).status_code == 501
        assert (await client.post(f"{upload_path}/complete")).status_code == 404
        assert (await client.get(f"{upload_path}/tasks")).status_code == 409
        await objects.put_bytes(dataset_upload_key(str(dataset_id), str(upload_id)), content)
        queued = await client.post(f"{upload_path}/complete")
        assert queued.status_code == 200, queued.text
        assert queued.json()["status"] == "QUEUED"
        await _wait_status(client, upload_path, DatasetUploadStatus.READY)
        postgres_session.expire_all()
        ready = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert ready is not None and ready.review_digest is not None
        assert ready.status == DatasetUploadStatus.READY
        assert DatasetVersionRepository(postgres_session).list_all(dataset_id) == []
        async with asyncio.timeout(10):
            while await objects.exists(dataset_upload_key(str(dataset_id), str(upload_id))):
                await asyncio.sleep(0.05)
        reviewed = await client.get(upload_path)
        assert reviewed.status_code == 200
        assert reviewed.headers["cache-control"] == "private, no-store"
        assert reviewed.json()["task_count"] == 2
        assert reviewed.json()["review_digest"] == ready.review_digest
        task_page = await client.get(f"{upload_path}/tasks", params={"limit": 1})
        assert task_page.status_code == 200
        assert task_page.json()["tasks"][0]["task_id"] == "task-a"
        assert task_page.json()["next_cursor"] == "task-a"
        second_page = (await client.get(f"{upload_path}/tasks", params={"limit": 1, "cursor": "task-a"})).json()
        assert second_page["tasks"][0]["task_id"] == "task-b"
        assert second_page["next_cursor"] is None
        assert (await client.post(f"{upload_path}/form")).status_code == 409
        assert (
            await client.post(f"{upload_path}/publish", json={"review_digest": "sha256:" + "0" * 64})
        ).status_code == 409
        confirmation = {"review_digest": ready.review_digest}
        if preexisting:
            key = dataset_blob_key(str(dataset_id), archive_digest_of(existing))
            assert await objects.get_bytes(key) == existing
            await objects.delete(key)

            assert (await client.post(f"{upload_path}/publish", json=confirmation)).status_code == 200
            await _wait_status(client, upload_path, DatasetUploadStatus.READY)
            recovered = (await client.get(upload_path)).json()
            assert "not stored" in recovered["error"]
            assert recovered["published_version_digest"] is None
            assert DatasetVersionRepository(postgres_session).list_all(dataset_id) == []

            await objects.put_bytes(key, zip_bytes(TASK))

        confirmed = await client.post(f"{upload_path}/publish", json=confirmation)
        assert confirmed.status_code == 200, confirmed.text
        await _wait_status(client, upload_path, DatasetUploadStatus.SUCCEEDED)
        postgres_session.expire_all()
        published = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert published is not None and published.published_version_id is not None
        assert published.status == DatasetUploadStatus.SUCCEEDED
        assert (await client.get(upload_path)).json()["published_version_digest"] == ready.review_digest
        assert (await client.get(f"{base}/versions/{ready.review_digest}")).status_code == 200
        tasks = DatasetVersionRepository(postgres_session).tasks(published.published_version_id)
        assert [(task.task_id, task.digest) for task in tasks] == [
            (task_id, archive_digest_of(zip_bytes(TASK))) for task_id in ("task-a", "task-b")
        ]
        stored = await objects.get_bytes(dataset_blob_key(str(dataset_id), tasks[0].digest))
        assert archive_digest_of(stored) == tasks[0].digest
        assert len(stored) == tasks[0].size_bytes

    @pytest.mark.description(
        "Upload status, history, and archive cleanup read the summary without loading the task map."
    )
    async def test_summary_queries(
        self,
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
    ) -> None:
        client, _ = upload_client
        metric_digest = "sha256:" + "c" * 64
        request = VersionCreateRequest(
            tasks={"one": _TASK_DIGEST, "two": _TASK_DIGEST}, tags=["reviewed"], metric_digest=metric_digest
        )
        repository = DatasetUploadRepository(postgres_session)
        upload_id = _ready(repository, dataset_id, request).id
        base = "/v1/benchmarks/bench/datasets/validation/uploads"
        review_reads: list[str] = []

        def record_query(_conn: object, _cursor: object, statement: str, *_args: object) -> None:
            if re.search(r"\bdataset_upload\.review\b", statement):
                review_reads.append(statement)

        event.listen(postgres_engine, "before_cursor_execute", record_query)
        try:
            status = await client.get(f"{base}/{upload_id}")
            history = await client.get(base)
            assert status.status_code == history.status_code == 200
            assert history.json()["uploads"] == [status.json()]
            assert status.json()["task_count"] == 2
            assert status.json()["total_task_bytes"] == 200
            assert status.json()["metric_digest"] == metric_digest
            assert status.json()["tags"] == ["reviewed"]
            assert [row.id for row in repository.claim_upload_cleanup()] == [upload_id]
            repository.finish_upload_cleanup(upload_id)
            assert review_reads == []

            tasks = await client.get(f"{base}/{upload_id}/tasks")
            assert tasks.status_code == 200
            assert [task["task_id"] for task in tasks.json()["tasks"]] == ["one", "two"]
            assert len(review_reads) == 1
        finally:
            event.remove(postgres_engine, "before_cursor_execute", record_query)

    @pytest.mark.description("Raw and exchanged keys can resume their own earlier uploads, and revocation blocks both.")
    async def test_key_upload_ownership(
        self,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async def roles(user_id: str) -> dict[str, tuple[str, ...]]:
            return {"uploads-org": ()} if user_id == "U-author" else {}

        claims: dict[str, object] = {"sub": "K-upload", "tenants": {"uploads-org": {}}}
        bound = {"user_id": "U-author", "valkyrie_user_key": True}
        sessions: dict[str, dict[str, object]] = {
            "unbound-upload": claims,
            "alias": {**claims, "dsub": "K-other"},
            "bound-upload": {**claims, "email": "author@example.com", "customClaims": bound},
            "flat": {**claims, "email": "author@example.com", **bound},
        }

        class Provider:
            mgmt = object()

            def validate_session(self, token: str, **_kwargs: object) -> dict[str, object]:
                return sessions[token]

            def exchange_access_key(self, key: str) -> dict[str, object]:
                return {**sessions[key], "keyId": "K-upload"}

        client, _ = upload_client
        for dependency in (get_current_identity, get_current_starter, get_current_org):
            monkeypatch.delitem(app.dependency_overrides, dependency)
        monkeypatch.setattr("tracker.auth.identity.AUTH_REQUIRED", True)
        monkeypatch.setattr("tracker.auth.identity.access_key_usage", AccessKeyUsageRecorder())
        monkeypatch.setattr("tracker.auth.descope.DESCOPE_MANAGEMENT_KEY", "test")
        monkeypatch.setattr("tracker.auth.descope._membership_cache", MembershipCache(postgres_engine, roles))
        monkeypatch.setattr("tracker.auth.descope.client", Provider())
        repository = DatasetUploadRepository(postgres_session)
        exchanged = repository.create_upload(dataset_id, uuid4(), "user:K-upload", _SHA256, 100, None)
        direct = repository.create_upload(dataset_id, uuid4(), "key:K-upload", _SHA256, 100, None)
        personal = repository.create_upload(dataset_id, uuid4(), "user:U-author", _SHA256, 100, None)
        bearer = {"Authorization": "Bearer unbound-upload"}
        raw = {"x-api-key": "unbound-upload"}
        base = "/v1/benchmarks/bench/datasets/validation/uploads"

        for headers, own, other in (
            (bearer, exchanged, direct),
            (raw, direct, exchanged),
            ({"Authorization": "Bearer bound-upload"}, personal, exchanged),
            ({"Authorization": "Bearer flat"}, personal, exchanged),
            ({"x-api-key": "bound-upload"}, personal, exchanged),
        ):
            listing = await client.get(base, headers=headers)
            resumed = await client.put(
                f"{base}/{own.id}", headers=headers, json={"archive_sha256": _SHA256, "archive_size": 100}
            )

            assert resumed.status_code == 200, resumed.text
            assert listing.json() == {"uploads": [resumed.json()]}
            assert (await client.get(f"{base}/{other.id}", headers=headers)).status_code == 404

        alias = {"Authorization": "Bearer alias"}
        assert (await client.get(base, headers=alias)).json() == {"uploads": []}
        assert (await client.get(f"{base}/{exchanged.id}", headers=alias)).status_code == 404

        AccessKeyRevocationRepository(postgres_session).revoke(["K-upload"])
        for headers in (bearer, raw):
            assert (await client.get(base, headers=headers)).status_code == 401

    @pytest.mark.description("Upload routes hide another caller's or organization's uploads before storage access.")
    @pytest.mark.parametrize("scope", ["user", "organization"])
    async def test_http_scope(
        self,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
        upload_identity: RequestIdentity,
        monkeypatch: pytest.MonkeyPatch,
        scope: str,
    ) -> None:
        client, _ = upload_client
        base = "/v1/benchmarks/bench/datasets/validation/uploads"
        path = f"{base}/{uuid4()}"
        assert (await client.put(path, json={"archive_sha256": _SHA256, "archive_size": 100})).status_code == 200
        other = replace(upload_identity, user_id="other")
        if scope == "organization":
            other = replace(other, org=Org(id=uuid4(), name="other"))
        monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: other)
        monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: other.org)
        monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: other)

        assert (await client.get(path)).status_code == 404
        assert (await client.get(f"{path}/events")).status_code == 404
        assert (await client.get(f"{path}/tasks")).status_code == 404
        for action in ("form", "complete", "cancel"):
            assert (await client.post(f"{path}/{action}")).status_code == 404
        assert (await client.post(f"{path}/publish", json={"review_digest": _TASK_DIGEST})).status_code == 404
        listing = await client.get(base)
        if scope == "organization":
            assert listing.status_code == 404
        else:
            assert listing.json() == {"uploads": []}

    @pytest.mark.description(
        "A replaced archive or an unsupported metric fails validation before task or metric blobs are stored."
    )
    @pytest.mark.parametrize("rejection", ["checksum", "Custom scoring"])
    async def test_worker_rejects_archive(
        self,
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        rejection: str,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _, objects = upload_client
        configuration = tmp_path / "worker.json"
        configuration.write_text(json.dumps({"data_root": str(tmp_path)}))
        monkeypatch.setenv("DATABASE_URL", postgres_engine.url.render_as_string(hide_password=False))
        repository = DatasetUploadRepository(postgres_session)
        monkeypatch.setenv("METRIC_RUNNER_FUNCTION", "")
        metric = b"def score(rewards):\n    return sum(rewards)\n"
        content = zip_bytes({"metric.py": metric, **{f"task-a/{name}": value for name, value in TASK.items()}})
        checksum = _SHA256 if rejection == "checksum" else hashlib.sha256(content).hexdigest()
        upload_id = repository.create_upload(dataset_id, uuid4(), _OWNER, checksum, len(content), None).id
        key = dataset_upload_key(str(dataset_id), str(upload_id))
        await objects.put_bytes(key, content)
        repository.queue_upload(dataset_id, upload_id, _OWNER)
        claimed = repository.claim_upload()
        assert claimed is not None

        await run_claimed_upload(postgres_engine, claimed, configuration)
        postgres_session.expire_all()
        failed = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert failed is not None and failed.status == DatasetUploadStatus.FAILED
        assert failed.error is not None and rejection in failed.error
        assert not await objects.exists(dataset_blob_key(str(dataset_id), archive_digest_of(zip_bytes(TASK))))
        assert not await objects.exists(
            dataset_file_key(str(dataset_id), "sha256:" + hashlib.sha256(metric).hexdigest())
        )
        assert DatasetVersionRepository(postgres_session).list_all(dataset_id) == []
        await clean_uploads(postgres_engine)
        assert not await objects.exists(key)
        postgres_session.expire_all()
        assert failed.archive_cleanup_at is None
        assert repository.claim_upload() is None

    @pytest.mark.description(
        "A dataset created with its first upload stays hidden until that upload publishes, and an abandoned one frees its name."
    )
    async def test_dataset_created_with_upload(
        self,
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        upload_client: tuple[AsyncClient, FilesystemObjectStore],
        upload_identity: RequestIdentity,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        client, _ = upload_client
        base = "/v1/benchmarks/bench/datasets"
        intent = {"archive_sha256": _SHA256, "archive_size": 100, "create_dataset": True, "description": "Core tasks"}
        replaced_id, upload_id, abandoned_id = uuid4(), uuid4(), uuid4()
        dataset = postgres_session.get(Dataset, dataset_id)
        assert dataset is not None
        benchmark_id = dataset.benchmark_definition_id

        assert (await client.put(f"{base}/core/uploads/{replaced_id}", json=intent)).status_code == 200
        assert (await client.put(f"{base}/core/uploads/{upload_id}", json=intent)).status_code == 200
        assert (await client.put(f"{base}/draft/uploads/{abandoned_id}", json=intent)).status_code == 200
        assert (await client.put(f"{base}/validation/uploads/{uuid4()}", json=intent)).status_code == 409
        assert (
            await client.put(f"{base}/core/uploads/{uuid4()}", json={"archive_sha256": _SHA256, "archive_size": 100})
        ).status_code == 404

        assert (await client.get(f"{base}/core")).status_code == 404
        assert [row["name"] for row in (await client.get(base)).json()["datasets"]] == ["validation"]
        assert (await client.get(f"{base}/core/uploads/{replaced_id}")).json()["status"] == "CANCELLED"
        with Session(postgres_engine) as worker:
            worker.exec(select(DatasetUpload).where(col(DatasetUpload.id) == upload_id).with_for_update()).one()
            assert (await client.put(f"{base}/core/uploads/{uuid4()}", json=intent)).status_code == 409
        assert (await client.post(f"{base}/draft/uploads/{abandoned_id}/cancel")).status_code == 200

        other = replace(upload_identity, user_id="other")
        monkeypatch.setitem(app.dependency_overrides, get_current_identity, lambda: other)
        monkeypatch.setitem(app.dependency_overrides, get_current_starter, lambda: other)
        assert (await client.put(f"{base}/core/uploads/{uuid4()}", json=intent)).status_code == 409
        created = await client.post(base, json={"name": "draft", "description": "Retried"})
        assert created.status_code == 201, created.text
        assert created.json()["description"] == "Retried"

        postgres_session.expire_all()
        pending = DatasetRepository(postgres_session).get(benchmark_id, "core", include_pending=True)
        assert pending is not None and pending.pending
        repository = DatasetUploadRepository(postgres_session)
        repository.queue_upload(pending.id, upload_id, _OWNER)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        ready = repository.complete_upload(claimed.id, claimed.lease_id, _REQUEST, _STORED_SIZES)
        assert ready.review_digest is not None
        repository.request_publication(pending.id, upload_id, _OWNER, ready.review_digest)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        repository.publish_upload(upload_id, claimed.lease_id, _REQUEST, _STORED_SIZES)

        published = await client.get(f"{base}/core")
        assert published.status_code == 200, published.text
        assert published.json()["description"] == "Core tasks"
        assert [row["name"] for row in (await client.get(base)).json()["datasets"]] == ["core", "draft", "validation"]

    @pytest.mark.description("A child that fails during startup retries its upload at most three times.")
    async def test_worker_startup_failure_is_bounded(
        self,
        postgres_engine: Engine,
        postgres_session: Session,
        dataset_id: UUID,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DATABASE_URL", postgres_engine.url.render_as_string(hide_password=False))
        repository = DatasetUploadRepository(postgres_session)
        upload_id = _create(repository, dataset_id).id
        repository.queue_upload(dataset_id, upload_id, _OWNER)
        for attempt in range(1, 4):
            claimed = repository.claim_upload()
            assert claimed is not None and claimed.attempts == attempt
            await run_claimed_upload(postgres_engine, claimed, tmp_path / "missing-config.yaml")
            postgres_session.expire_all()
        failed = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert failed is not None and failed.status == DatasetUploadStatus.FAILED
        assert failed.error == "The archive worker stopped unexpectedly"
        assert repository.claim_upload() is None

    @pytest.mark.description(
        "Cleanup skips active processing and recovers an abandoned cleanup claim after one minute."
    )
    def test_cleanup_claim_recovery(self, postgres_session: Session, dataset_id: UUID, clock: list[datetime]) -> None:
        repository = DatasetUploadRepository(postgres_session)
        upload_id = _create(repository, dataset_id).id
        assert repository.claim_upload_cleanup() == []
        repository.queue_upload(dataset_id, upload_id, _OWNER)
        assert repository.claim_upload_cleanup() == []
        assert repository.claim_upload() is not None
        assert repository.claim_upload_cleanup() == []
        repository.cancel_upload(dataset_id, upload_id, _OWNER)
        assert [row.id for row in repository.claim_upload_cleanup()] == [upload_id]
        assert repository.claim_upload_cleanup() == []
        clock[0] += timedelta(seconds=61)
        assert [row.id for row in repository.claim_upload_cleanup()] == [upload_id]
        repository.finish_upload_cleanup(upload_id)
        clock[0] += timedelta(seconds=61)
        assert repository.claim_upload_cleanup() == []

    @pytest.mark.description(
        "A recovered upload publishes only its reviewed content and repeated confirmation creates no new version."
    )
    def test_recovery_and_publication(self, postgres_engine: Engine, dataset_id: UUID) -> None:
        with Session(postgres_engine) as session:
            repository = DatasetUploadRepository(session)
            upload = _create(repository, dataset_id)
            upload_id = upload.id
            repeated = repository.create_upload(dataset_id, upload_id, _OWNER, _SHA256, 100, "renamed@example.test")
            assert repeated.id == upload_id
            assert repeated.created_by_email == "author@example.test"
            repository.queue_upload(dataset_id, upload_id, _OWNER)

        with Session(postgres_engine) as session:
            repository = DatasetUploadRepository(session)
            recovered = repository.get_upload(dataset_id, upload_id, _OWNER)
            assert recovered is not None and recovered.status == DatasetUploadStatus.QUEUED
            claimed = repository.claim_upload()
            assert claimed is not None and claimed.lease_id is not None
            repository.complete_upload(upload_id, claimed.lease_id, _REQUEST, {_TASK_DIGEST: 100}, ["Review this task"])
            assert repository.claim_upload() is None

        with Session(postgres_engine) as session:
            repository = DatasetUploadRepository(session)
            recovered = repository.get_upload(dataset_id, upload_id, _OWNER)
            assert recovered is not None and recovered.review_digest is not None
            assert recovered.warnings == ["Review this task"]
            with pytest.raises(DatasetUploadConflictError, match="does not match"):
                repository.request_publication(dataset_id, upload_id, _OWNER, "sha256:" + "0" * 64)
            session.rollback()
            digest = recovered.review_digest
            assert digest is not None
            repository.request_publication(dataset_id, upload_id, _OWNER, digest)
            repository.request_publication(dataset_id, upload_id, _OWNER, digest)
            claimed = repository.claim_upload()
            assert claimed is not None and claimed.lease_id is not None
            assert claimed.status == DatasetUploadStatus.PUBLISHING
            version = repository.publish_upload(upload_id, claimed.lease_id, _REQUEST, _STORED_SIZES)
            assert version.digest == digest
            assert version.task_count == 1
            assert version.created_by_email == "author@example.test"
            assert (
                repository.request_publication(dataset_id, upload_id, _OWNER, digest).published_version_id == version.id
            )
            assert repository.claim_upload() is None
            versions = DatasetVersionRepository(session)
            assert len(versions.list_all(dataset_id)) == 1
            assert versions.tags_of([version.id])[version.id] == ["latest", "reviewed"]

            newer, _ = versions.publish(dataset_id, {"task-b": (_TASK_DIGEST, 100)}, [], None)
            repository.request_publication(dataset_id, upload_id, _OWNER, digest)
            assert repository.claim_upload() is None
            assert versions.tags_of([version.id, newer.id]) == {version.id: ["reviewed"], newer.id: ["latest"]}

    @pytest.mark.description("An upload cannot be read, cancelled, or reused by another owner or dataset.")
    def test_scope_and_immutable_intent(self, postgres_session: Session, dataset_id: UUID) -> None:
        repository = DatasetUploadRepository(postgres_session)
        upload_id = _create(repository, dataset_id).id
        assert repository.get_upload(dataset_id, upload_id, "user:other") is None
        assert repository.get_upload(uuid4(), upload_id, _OWNER) is None
        assert repository.list_uploads(dataset_id, "user:other") == []
        with pytest.raises(DatasetUploadConflictError, match="not found"):
            repository.cancel_upload(dataset_id, upload_id, "user:other")
        postgres_session.rollback()
        with pytest.raises(DatasetUploadConflictError, match="another archive"):
            repository.create_upload(dataset_id, upload_id, _OWNER, "c" * 64, 100, None)
        postgres_session.rollback()
        assert repository.list_uploads(dataset_id, _OWNER)[0].archive_sha256 == _SHA256

    @pytest.mark.description(
        "An expired worker cannot finish or renew a claim after another worker recovers the upload."
    )
    def test_stale_worker(self, postgres_engine: Engine, dataset_id: UUID, clock: list[datetime]) -> None:
        with Session(postgres_engine, expire_on_commit=False) as first, Session(postgres_engine) as second:
            original = DatasetUploadRepository(first)
            recovered = DatasetUploadRepository(second)
            upload_id = _create(original, dataset_id).id
            original.queue_upload(dataset_id, upload_id, _OWNER)
            claimed = original.claim_upload()
            assert claimed is not None and claimed.lease_id is not None
            old_lease = claimed.lease_id
            assert recovered.claim_upload() is None
            clock[0] += timedelta(seconds=121)
            new_claim = recovered.claim_upload()
            assert new_claim is not None and new_claim.lease_id is not None
            assert new_claim.lease_id != old_lease
            assert new_claim.attempts == 2
            with pytest.raises(DatasetUploadConflictError, match="no longer owns"):
                original.complete_upload(upload_id, old_lease, _REQUEST, {_TASK_DIGEST: 100})
            first.rollback()
            assert not original.renew_upload(upload_id, old_lease)
            recovered.complete_upload(upload_id, new_claim.lease_id, _REQUEST, {_TASK_DIGEST: 100})
            first.expire_all()
            ready = original.get_upload(dataset_id, upload_id, _OWNER)
            assert ready is not None and ready.status == DatasetUploadStatus.READY

    @pytest.mark.description("Heartbeat renewal retains a claim, but three abandoned claims end processing.")
    def test_heartbeat_and_retry_limit(
        self, postgres_session: Session, dataset_id: UUID, clock: list[datetime]
    ) -> None:
        repository = DatasetUploadRepository(postgres_session)
        upload_id = _create(repository, dataset_id).id
        repository.queue_upload(dataset_id, upload_id, _OWNER)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        lease_id = claimed.lease_id
        clock[0] += timedelta(seconds=100)
        assert repository.renew_upload(upload_id, lease_id)
        clock[0] += timedelta(seconds=30)
        assert repository.claim_upload() is None
        for attempt in (2, 3):
            clock[0] += timedelta(seconds=121)
            claimed = repository.claim_upload()
            assert claimed is not None and claimed.attempts == attempt
        clock[0] += timedelta(seconds=121)
        assert repository.claim_upload() is None
        assert repository.expire_uploads() == 1
        failed = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert failed is not None and failed.status == DatasetUploadStatus.FAILED

    @pytest.mark.description("Regular heartbeats cannot extend archive processing past its total time limit.")
    def test_processing_deadline(self, postgres_session: Session, dataset_id: UUID, clock: list[datetime]) -> None:
        repository = DatasetUploadRepository(postgres_session)
        upload_id = _create(repository, dataset_id).id
        repository.queue_upload(dataset_id, upload_id, _OWNER)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        lease_id = claimed.lease_id
        for _ in range(17):
            clock[0] += timedelta(seconds=100)
            assert repository.renew_upload(upload_id, lease_id)
        clock[0] += timedelta(seconds=100)
        assert not repository.renew_upload(upload_id, lease_id)
        assert repository.expire_uploads() == 1
        assert repository.claim_upload() is None

    @pytest.mark.description("Cancellation and expiry prevent workers from publishing unfinished uploads.")
    def test_cancellation_and_expiry(self, postgres_session: Session, dataset_id: UUID, clock: list[datetime]) -> None:
        repository = DatasetUploadRepository(postgres_session)
        upload_id = _create(repository, dataset_id).id
        repository.queue_upload(dataset_id, upload_id, _OWNER)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        lease_id = claimed.lease_id
        assert repository.cancel_upload(dataset_id, upload_id, _OWNER).status == DatasetUploadStatus.CANCELLED
        assert not repository.renew_upload(upload_id, lease_id)
        ready_id = _ready(repository, dataset_id).id
        clock[0] += timedelta(hours=24, seconds=1)
        assert repository.expire_uploads() == 1
        expired = repository.get_upload(dataset_id, ready_id, _OWNER)
        assert expired is not None and expired.review_digest is not None
        with pytest.raises(DatasetUploadConflictError, match="not ready"):
            repository.request_publication(dataset_id, ready_id, _OWNER, expired.review_digest)
        postgres_session.rollback()
        assert repository.claim_upload() is None

    @pytest.mark.description(
        "A locked publication can outlast its lease, but reaching the processing deadline or upload expiry rolls it back."
    )
    @pytest.mark.parametrize("limit", ["lease", "processing_deadline", "expires_at"])
    def test_publication_time_limits(
        self,
        postgres_session: Session,
        postgres_engine: Engine,
        dataset_id: UUID,
        clock: list[datetime],
        wait_for_database_lock: Callable[[], None],
        limit: str,
    ) -> None:
        repository = DatasetUploadRepository(postgres_session)
        ready = _ready(repository, dataset_id)
        assert ready.review_digest is not None
        upload_id, digest = ready.id, ready.review_digest
        repository.request_publication(dataset_id, upload_id, _OWNER, digest)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        lease_id = claimed.lease_id
        if limit == "expires_at":
            claimed.expires_at = clock[0] + timedelta(minutes=3)
            postgres_session.commit()

        def publish() -> str:
            with Session(postgres_engine) as session:
                return (
                    DatasetUploadRepository(session).publish_upload(upload_id, lease_id, _REQUEST, _STORED_SIZES).digest
                )

        with ThreadPoolExecutor(1) as workers:
            with postgres_session.begin():
                postgres_session.connection().execute(
                    text("SELECT id FROM dataset WHERE id = :id FOR UPDATE"), {"id": dataset_id}
                )
                publication = workers.submit(publish)
                wait_for_database_lock()
                clock[0] += timedelta(minutes=30 if limit == "processing_deadline" else 3)
                with Session(postgres_engine) as other_worker:
                    assert DatasetUploadRepository(other_worker).claim_upload() is None
            if limit == "lease":
                assert publication.result(timeout=10) == digest
            else:
                with pytest.raises(DatasetUploadConflictError, match="deadline"):
                    publication.result(timeout=10)
        postgres_session.expire_all()
        saved = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert saved is not None
        if limit == "lease":
            assert saved.status == DatasetUploadStatus.SUCCEEDED and saved.published_version_id is not None
        else:
            assert saved.status == DatasetUploadStatus.PUBLISHING and saved.published_version_id is None
            assert DatasetVersionRepository(postgres_session).list_all(dataset_id) == []

    @pytest.mark.description("A database failure while recording success rolls back the version and its tags.")
    def test_publication_transaction(self, postgres_session: Session, dataset_id: UUID) -> None:
        repository = DatasetUploadRepository(postgres_session)
        ready = _ready(repository, dataset_id)
        assert ready.review_digest is not None
        upload_id, digest = ready.id, ready.review_digest
        repository.request_publication(dataset_id, upload_id, _OWNER, digest)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        lease_id = claimed.lease_id
        postgres_session.connection().execute(
            text("ALTER TABLE dataset_upload ADD CONSTRAINT reject_success CHECK (status <> 'SUCCEEDED')")
        )
        postgres_session.commit()
        with pytest.raises(IntegrityError):
            repository.publish_upload(upload_id, lease_id, _REQUEST, _STORED_SIZES)
        postgres_session.rollback()
        assert DatasetVersionRepository(postgres_session).list_all(dataset_id) == []
        recovered = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert recovered is not None and recovered.status == DatasetUploadStatus.PUBLISHING
        postgres_session.connection().execute(text("ALTER TABLE dataset_upload DROP CONSTRAINT reject_success"))
        postgres_session.commit()
        version = repository.publish_upload(upload_id, lease_id, _REQUEST, _STORED_SIZES)
        assert version.revision == 1
        assert version.digest == digest

    @pytest.mark.description("Workers claim queued uploads once even when several workers poll together.")
    def test_concurrent_claims(self, postgres_engine: Engine, postgres_session: Session, dataset_id: UUID) -> None:
        repository = DatasetUploadRepository(postgres_session)
        expected: set[UUID] = set()
        for _ in range(3):
            upload_id = _create(repository, dataset_id).id
            repository.queue_upload(dataset_id, upload_id, _OWNER)
            expected.add(upload_id)
        with pytest.raises(DatasetUploadConflictError, match="three active"):
            _create(repository, dataset_id)
        postgres_session.rollback()

        def claim(_number: int) -> UUID | None:
            with Session(postgres_engine) as session:
                upload = DatasetUploadRepository(session).claim_upload()
                return None if upload is None else upload.id

        with ThreadPoolExecutor(4) as workers:
            actual = list(workers.map(claim, range(4)))
        assert actual.count(None) == 1
        assert {upload_id for upload_id in actual if upload_id is not None} == expected

    @pytest.mark.description("Archiving a dataset after review prevents publication and leaves a recoverable review.")
    def test_archive_after_review(self, postgres_session: Session, dataset_id: UUID) -> None:
        repository = DatasetUploadRepository(postgres_session)
        ready = _ready(repository, dataset_id)
        assert ready.review_digest is not None
        upload_id = ready.id
        repository.request_publication(dataset_id, upload_id, _OWNER, ready.review_digest)
        claimed = repository.claim_upload()
        assert claimed is not None and claimed.lease_id is not None
        lease_id = claimed.lease_id
        postgres_session.connection().execute(
            text("UPDATE dataset SET archived_at = NOW() WHERE id = :id"), {"id": dataset_id}
        )
        postgres_session.commit()
        with pytest.raises(ResourceArchivedError):
            repository.publish_upload(upload_id, lease_id, _REQUEST, _STORED_SIZES)
        postgres_session.rollback()
        repository.fail_upload(upload_id, lease_id, "Restore the dataset before publication")
        recovered = repository.get_upload(dataset_id, upload_id, _OWNER)
        assert recovered is not None and recovered.status == DatasetUploadStatus.READY
        assert DatasetVersionRepository(postgres_session).list_all(dataset_id) == []
