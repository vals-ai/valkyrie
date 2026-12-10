from collections.abc import AsyncIterator
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

import pytest
from aiobotocore.response import StreamingBody
from aiohttp import StreamReader, test_utils, web
from botocore.config import Config
from botocore.exceptions import ClientError
from starlette.requests import Request
from starlette.responses import Response

from tracker.aws import s3 as s3_module
from tracker.aws.clients import AWSClientProvider
from tracker.aws.runtime import AWSRuntime
from tracker.aws.s3 import (
    S3ObjectStore,
    copy_s3_object,
    create_presigned_url,
    delete_from_s3,
    list_agents,
    s3_object_exists,
    upload_to_s3,
    upload_stream_to_s3,
)
from tracker.api.run_artifacts import RunArtifactDownloadResponse, get_run_artifact_url, list_run_artifacts
from tracker.exceptions import S3Error
from tracker.runtime.storage import ObjectStart


class MockS3Client:
    def __init__(self, fail_on_part: int | None = None) -> None:
        self.fail_on_part = fail_on_part
        self.parts: list[tuple[int, bytes]] = []
        self.completed_parts: list[dict[str, Any]] | None = None
        self.aborted = False
        self.requests: dict[str, list[dict[str, Any]]] = {
            "create": [],
            "upload": [],
            "complete": [],
            "abort": [],
        }

    async def __aenter__(self) -> "MockS3Client":
        return self

    async def __aexit__(self, *_exc: object) -> None:
        pass

    async def create_multipart_upload(self, **request: Any) -> dict[str, str]:
        self.requests["create"].append(request)
        return {"UploadId": "upload-1"}

    async def upload_part(self, **request: Any) -> dict[str, str]:
        self.requests["upload"].append(request)
        part_number = request["PartNumber"]
        if self.fail_on_part == part_number:
            raise ClientError({"Error": {"Code": "500", "Message": "Error"}}, "UploadPart")
        self.parts.append((part_number, bytes(request["Body"])))
        return {"ETag": f"etag-{part_number}"}

    async def complete_multipart_upload(self, **request: Any) -> None:
        self.requests["complete"].append(request)
        self.completed_parts = request["MultipartUpload"]["Parts"]

    async def abort_multipart_upload(self, **request: Any) -> None:
        self.requests["abort"].append(request)
        self.aborted = True


class DownloadBody:
    def __init__(self, content: bytes) -> None:
        self._content = content
        self._offset = 0
        self.content = self

    async def __aenter__(self) -> "DownloadBody":
        return self

    async def __aexit__(self, *_exc: object) -> None:
        pass

    async def read(self, amount: int = -1) -> bytes:
        end = len(self._content) if amount < 0 else self._offset + amount
        chunk = self._content[self._offset : end]
        self._offset += len(chunk)
        return chunk


class DownloadClient:
    def __init__(self, responses: dict[str, bytes | ClientError]) -> None:
        self._responses = responses
        self.keys: list[str] = []
        self.requests: list[dict[str, str]] = []
        self.entries = 0

    async def __aenter__(self) -> "DownloadClient":
        self.entries += 1
        return self

    async def __aexit__(self, *_exc: object) -> None:
        pass

    async def get_object(self, **request: str) -> dict[str, StreamingBody]:
        self.requests.append(request)
        key = request["Key"]
        self.keys.append(key)
        response = self._responses[key]
        if isinstance(response, ClientError):
            raise response
        return {"Body": StreamingBody(DownloadBody(response), str(len(response)))}


@pytest.mark.description("An S3 range read retains bucket ownership and refuses an oversized response.")
async def test_object_range_is_bounded(monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime) -> None:
    requests: list[tuple[str, str, str]] = []
    read = StreamReader.read

    async def fragmented_read(stream: StreamReader, n: int = -1) -> bytes:
        return await read(stream, min(n, 1))

    async def get_object(request: web.Request) -> web.Response:
        requests.append((request.path, request.headers["Range"], request.headers["x-amz-expected-bucket-owner"]))
        return web.Response(status=206, body=b"234" if request.path.endswith("/task.zip") else b"too much data")

    app = web.Application()
    app.router.add_get("/test-bucket/{key}", get_object)
    monkeypatch.setattr(StreamReader, "read", fragmented_read)
    store = S3ObjectStore(aws_runtime)
    async with test_utils.TestServer(app) as server:
        monkeypatch.setenv("AWS_ENDPOINT_URL_S3", str(server.make_url("/")))

        assert await store.get_range("task.zip", 2, 3) == b"234"
        assert await store.get_range("task.zip", 0, 0) == b""
        assert requests == [("/test-bucket/task.zip", "bytes=2-4", "123456789012")]
        with pytest.raises(S3Error, match="more bytes"):
            await store.get_range("oversized.zip", 2, 3)


@pytest.mark.description(
    (
        "An object start reads one range and takes the size and ETag from the response.\n"
        "\n"
        "Test cases:\n"
        "- The total size comes from `Content-Range` without a separate metadata request.\n"
        "- An empty object returns no bytes and size zero.\n"
        "- A matching `If-None-Match` reports the object as not modified.\n"
        "- A batch read skips a missing object and keeps the others."
    )
)
async def test_object_start_reads_size_from_range(monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime) -> None:
    requests: list[tuple[str, str, str | None]] = []

    async def get_object(request: web.Request) -> web.Response:
        key = request.match_info["key"]
        requests.append((request.method, key, request.headers.get("If-None-Match")))
        if key == "empty.txt":
            body = "<Error><Code>InvalidRange</Code><Message>Invalid</Message></Error>"
            return web.Response(status=416, body=body, content_type="application/xml")
        if key == "missing.txt":
            body = "<Error><Code>NoSuchKey</Code><Message>Missing</Message></Error>"
            return web.Response(status=404, body=body, content_type="application/xml")
        if request.headers.get("If-None-Match") == '"v1"':
            return web.Response(status=304, headers={"ETag": '"v1"'})
        return web.Response(status=206, body=b"abc", headers={"Content-Range": "bytes 0-2/10", "ETag": '"v1"'})

    app = web.Application()
    app.router.add_route("*", "/test-bucket/{key}", get_object)
    store = S3ObjectStore(aws_runtime)
    async with test_utils.TestServer(app) as server:
        monkeypatch.setenv("AWS_ENDPOINT_URL_S3", str(server.make_url("/")))

        assert await store.get_start("notes.txt", 3) == ObjectStart(b"abc", 10, '"v1"')
        assert await store.get_start("empty.txt", 3) == ObjectStart(b"", 0)
        assert (await store.get_start("notes.txt", 3, if_none_match='"v1"')).not_modified
        assert await store.get_starts(["notes.txt", "missing.txt"], 3) == {"notes.txt": ObjectStart(b"abc", 10, '"v1"')}
        with pytest.raises(S3Error):
            await store.get_start("missing.txt", 3)
    assert {method for method, _key, _match in requests} == {"GET"}


@pytest.mark.description("A stored object streams in chunks without being read whole.")
async def test_a_stored_object_streams_in_chunks_without_being_read_whole(
    monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime
) -> None:
    client = DownloadClient({"task.zip": b"x" * 2_500_000})
    monkeypatch.setattr(type(aws_runtime.clients), "s3_client", lambda _provider: client)

    chunks = [chunk async for chunk in S3ObjectStore(aws_runtime).get_stream("task.zip")]

    assert [len(chunk) for chunk in chunks] == [1_048_576, 1_048_576, 402_848]
    assert client.keys == ["task.zip"]


@pytest.mark.description("Streaming a missing object raises the storage error.")
async def test_streaming_a_missing_object_raises_the_storage_error(
    monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime
) -> None:
    missing = ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
    monkeypatch.setattr(type(aws_runtime.clients), "s3_client", lambda _provider: DownloadClient({"gone": missing}))

    with pytest.raises(S3Error, match="Failed to download from S3"):
        _ = [chunk async for chunk in S3ObjectStore(aws_runtime).get_stream("gone")]


@pytest.mark.description("`get_many` opens one S3 client and returns only the keys that downloaded.")
async def test_object_store_get_many_reuses_one_client_and_skips_provider_failures(
    monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime
) -> None:
    missing = ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
    client = DownloadClient({"first": b"one", "missing": missing, "last": b"three"})
    monkeypatch.setattr(type(aws_runtime.clients), "s3_client", lambda _provider: client)

    async def keys() -> AsyncIterator[str]:
        yield "first"
        yield "missing"
        yield "last"

    downloaded = [item async for item in S3ObjectStore(aws_runtime).get_many(keys())]

    assert downloaded == [("first", b"one"), ("last", b"three")]
    assert client.keys == ["first", "missing", "last"]
    assert client.entries == 1


class ObjectListPaginator:
    def __init__(self, pages: list[dict[str, list[dict[str, object]]]]) -> None:
        self._pages = pages
        self.calls: list[dict[str, str]] = []

    async def paginate(self, **kwargs: str) -> AsyncIterator[dict[str, list[dict[str, object]]]]:
        self.calls.append(kwargs)
        for page in self._pages:
            yield page


class ReadClient(DownloadClient):
    def __init__(self, responses: dict[str, bytes | ClientError], paginator: ObjectListPaginator) -> None:
        super().__init__(responses)
        self._paginator = paginator

    def get_paginator(self, name: str) -> ObjectListPaginator:
        assert name == "list_objects_v2"
        return self._paginator


@pytest.mark.description("Object store reads and listings keep object metadata.")
async def test_object_store_read_session_and_listing_preserve_object_metadata(
    monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime
) -> None:
    paginator = ObjectListPaginator(
        [
            {
                "Contents": [
                    {"Key": "agents/alpha.zip", "Size": 5},
                    {"LastModified": "ignored"},
                    {"Key": "agents/beta.zip", "Size": 4},
                ]
            }
        ]
    )
    client = ReadClient({"agents/alpha.zip": b"alpha"}, paginator)
    monkeypatch.setattr(type(aws_runtime.clients), "s3_client", lambda _provider: client)

    async with S3ObjectStore(aws_runtime).read_session() as reader:
        assert await reader.get_bytes("agents/alpha.zip") == b"alpha"
        listed = [stored_object async for stored_object in reader.list_objects("agents/")]

    assert [stored_object.key for stored_object in listed] == ["agents/alpha.zip", "agents/beta.zip"]
    assert paginator.calls == [{"Bucket": "test-bucket", "Prefix": "agents/", "ExpectedBucketOwner": "123456789012"}]
    assert client.entries == 1


@pytest.mark.description("Managed reads and `get_many` apply the bucket owner guard.")
async def test_managed_read_session_and_get_many_apply_owner_guard(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    paginator = ObjectListPaginator([{"Contents": [{"Key": "agents/alpha.zip", "Size": 5}]}])
    client = ReadClient({"agents/alpha.zip": b"alpha"}, paginator)
    runtime = AWSRuntime(
        resources=aws_runtime.resources,
        clients=AWSClientProvider(region=aws_runtime.resources.region),
        expected_bucket_owner="123456789012",
    )

    def s3_client(_provider: AWSClientProvider) -> ReadClient:
        return client

    monkeypatch.setattr(AWSClientProvider, "s3_client", s3_client)

    async with S3ObjectStore(runtime).read_session() as reader:
        assert await reader.get_bytes("agents/alpha.zip") == b"alpha"
        assert [item.key async for item in reader.list_objects("agents/")] == ["agents/alpha.zip"]

    async def keys() -> AsyncIterator[str]:
        yield "agents/alpha.zip"

    assert [item async for item in S3ObjectStore(runtime).get_many(keys())] == [("agents/alpha.zip", b"alpha")]
    assert client.requests == [
        {"Bucket": "test-bucket", "Key": "agents/alpha.zip", "ExpectedBucketOwner": "123456789012"},
        {"Bucket": "test-bucket", "Key": "agents/alpha.zip", "ExpectedBucketOwner": "123456789012"},
    ]
    assert paginator.calls == [{"Bucket": "test-bucket", "Prefix": "agents/", "ExpectedBucketOwner": "123456789012"}]


@pytest.mark.description("Presigned URL lifetime behavior.")
class TestCreatePresignedUrl:
    @pytest.mark.description("The default chain TTL applies to S3 presigned URLs.")
    async def test_default_chain_ttl_is_applied_to_s3(
        self,
        monkeypatch: pytest.MonkeyPatch,
        aws_runtime: AWSRuntime,
    ) -> None:
        client = AsyncMock()
        client.generate_presigned_url.return_value = "https://example.test/presigned"
        client_context = AsyncMock()
        client_context.__aenter__.return_value = client

        def s3_client(_provider: AWSClientProvider) -> AsyncMock:
            return client_context

        monkeypatch.setattr(AWSClientProvider, "s3_client", s3_client)
        runtime = AWSRuntime(
            resources=aws_runtime.resources,
            clients=AWSClientProvider(region=aws_runtime.resources.region),
            expected_bucket_owner="123456789012",
        )

        result = await create_presigned_url("agents/demo.zip", runtime, expiration=86_400)

        assert result == "https://example.test/presigned"
        client.generate_presigned_url.assert_awaited_once_with(
            "get_object",
            Params={"Bucket": "test-bucket", "Key": "agents/demo.zip"},
            ExpiresIn=3_600,
        )


@pytest.mark.description("Managed S3 calls pass `ExpectedBucketOwner` on every request.")
async def test_managed_direct_operations_apply_owner_guard(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.get_object.return_value = {"Body": DownloadBody(b"content")}
    client.copy_object.return_value = {"VersionId": "version-1"}
    paginator = ObjectListPaginator([{"Contents": [{"Key": "benchmarks/run/result.json"}, {"Key": "agents/demo.zip"}]}])
    client.get_paginator = MagicMock(return_value=paginator)
    runtime = AWSRuntime(
        resources=aws_runtime.resources,
        clients=AWSClientProvider(region=aws_runtime.resources.region),
        expected_bucket_owner="123456789012",
    )

    def s3_client(_provider: AWSClientProvider) -> AsyncMock:
        return client

    monkeypatch.setattr(AWSClientProvider, "s3_client", s3_client)

    await upload_to_s3(b"content", "key", runtime)
    async with S3ObjectStore(runtime).read_session() as reader:
        assert await reader.get_bytes("key") == b"content"
    await delete_from_s3("key", runtime, version_id="version-1")
    assert await copy_s3_object("source", "destination", runtime) == "version-1"
    assert await s3_object_exists("key", runtime)
    assert await list_agents(runtime) == [("demo", None)]

    owner = {"ExpectedBucketOwner": "123456789012"}
    client.put_object.assert_awaited_once_with(Bucket="test-bucket", Key="key", Body=b"content", **owner)
    client.get_object.assert_awaited_once_with(Bucket="test-bucket", Key="key", **owner)
    client.delete_object.assert_awaited_once_with(Bucket="test-bucket", Key="key", VersionId="version-1", **owner)
    client.copy_object.assert_awaited_once_with(
        Bucket="test-bucket",
        CopySource={"Bucket": "test-bucket", "Key": "source"},
        Key="destination",
        **owner,
    )
    client.head_object.assert_awaited_once_with(Bucket="test-bucket", Key="key", **owner)
    assert paginator.calls == [{"Bucket": "test-bucket", "Prefix": "agents/", **owner}]


@pytest.mark.description("Managed uploads add the bucket owner guard.")
async def test_managed_upload_adds_owner_guard(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    client = AsyncMock()
    client.__aenter__.return_value = client

    def s3_client(_provider: object) -> AsyncMock:
        return client

    monkeypatch.setattr(type(aws_runtime.clients), "s3_client", s3_client)

    await upload_to_s3(b"content", "key", aws_runtime)

    client.put_object.assert_awaited_once_with(
        Bucket="test-bucket", Key="key", Body=b"content", ExpectedBucketOwner="123456789012"
    )


@pytest.mark.description("A managed upload without an expected bucket owner is rejected.")
async def test_managed_upload_rejects_missing_expected_bucket_owner(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    client = AsyncMock()
    client.__aenter__.return_value = client
    runtime = AWSRuntime(
        resources=aws_runtime.resources,
        clients=AWSClientProvider(region=aws_runtime.resources.region),
    )

    def s3_client(_provider: AWSClientProvider) -> AsyncMock:
        return client

    monkeypatch.setattr(AWSClientProvider, "s3_client", s3_client)

    with pytest.raises(ValueError, match="Managed AWS runtime is missing the expected bucket owner"):
        await upload_to_s3(b"content", "key", runtime)

    client.put_object.assert_not_awaited()


@pytest.mark.description(
    "Managed run artifact reads pass the bucket owner guard and still return the presigned `download_url`."
)
async def test_managed_run_artifact_calls_guard_aws_without_changing_presigned_url_contract(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.list_objects_v2.return_value = {"Contents": []}
    client.head_object.return_value = {"ContentLength": 7}
    client.generate_presigned_url.return_value = "https://download.test/file"
    runtime = AWSRuntime(
        resources=aws_runtime.resources,
        clients=AWSClientProvider(region=aws_runtime.resources.region),
        expected_bucket_owner="123456789012",
    )
    run_context = MagicMock(aws_runtime=runtime, objects=S3ObjectStore(runtime))

    def s3_client(_provider: AWSClientProvider) -> AsyncMock:
        return client

    monkeypatch.setattr(AWSClientProvider, "s3_client", s3_client)
    benchmark_id = uuid4()
    root = f"benchmarks/{benchmark_id}/"

    await list_run_artifacts(benchmark_id, cast(Any, run_context), Response(), prefix="", cursor=None, limit=100)
    response = await get_run_artifact_url(
        benchmark_id, cast(Any, run_context), Request({"type": "http"}), path="result.json"
    )

    owner = {"ExpectedBucketOwner": "123456789012"}
    client.list_objects_v2.assert_awaited_once_with(
        Bucket="test-bucket",
        Prefix=root,
        MaxKeys=100,
        **owner,
    )
    client.head_object.assert_awaited_once_with(
        Bucket="test-bucket",
        Key=root + "result.json",
        **owner,
    )
    client.generate_presigned_url.assert_awaited_once_with(
        "get_object",
        Params={
            "Bucket": "test-bucket",
            "Key": root + "result.json",
            "ResponseContentDisposition": "attachment; filename*=UTF-8''result.json",
        },
        ExpiresIn=300,
    )
    assert isinstance(response, RunArtifactDownloadResponse)
    assert response.download_url == "https://download.test/file"


@pytest.mark.description("A versioned copy can be deleted by its exact version.")
async def test_versioned_copy_can_be_deleted_exactly(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    client = AsyncMock()
    client.copy_object.return_value = {"VersionId": "version-1"}
    client_context = AsyncMock()
    client_context.__aenter__.return_value = client

    def s3_client(_provider: object) -> AsyncMock:
        return client_context

    monkeypatch.setattr(type(aws_runtime.clients), "s3_client", s3_client)

    version_id = await copy_s3_object("agents/demo.zip", "benchmarks/run/demo.zip", aws_runtime)
    await delete_from_s3("benchmarks/run/demo.zip", aws_runtime, version_id=version_id)

    assert version_id == "version-1"
    client.delete_object.assert_awaited_once_with(
        Bucket="test-bucket",
        Key="benchmarks/run/demo.zip",
        VersionId="version-1",
        ExpectedBucketOwner="123456789012",
    )


@pytest.mark.description("S3 delete errors from AWS are translated.")
async def test_delete_from_s3_translates_aws_errors(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    client = AsyncMock()
    client.delete_object.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "denied"}},
        "DeleteObject",
    )
    client_context = AsyncMock()
    client_context.__aenter__.return_value = client

    def s3_client(_provider: object) -> AsyncMock:
        return client_context

    monkeypatch.setattr(type(aws_runtime.clients), "s3_client", s3_client)

    with pytest.raises(S3Error, match="Failed to delete object from S3"):
        await delete_from_s3("benchmarks/run/demo.zip", aws_runtime)


@pytest.fixture
def mock_s3_client(monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime) -> MockS3Client:
    client = MockS3Client()

    def s3_client(_provider: object) -> MockS3Client:
        return client

    monkeypatch.setattr(type(aws_runtime.clients), "s3_client", s3_client)
    monkeypatch.setattr(s3_module, "_MULTIPART_PART_BYTES", 8)
    return client


@pytest.mark.description("Multipart streaming upload behavior.")
class TestUploadStreamToS3:
    @pytest.mark.description(
        (
            "A refused conditional publication reports an existing alias only when one exists.\n"
            "\n"
            "Test cases:\n"
            "- An unconditional success publishes the whole stream.\n"
            "- A 412 precondition failure means the alias already exists.\n"
            "- A 409 conflict means the alias exists when a concurrent publication won.\n"
            "- A 409 conflict with no object left behind is a storage failure."
        )
    )
    @pytest.mark.parametrize(
        ("status", "concurrent_winner", "expected_error"),
        [
            (None, False, None),
            (412, False, FileExistsError),
            (409, True, FileExistsError),
            (409, False, S3Error),
        ],
    )
    async def test_conditional_publication(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mock_s3_client: MockS3Client,
        aws_runtime: AWSRuntime,
        status: int | None,
        concurrent_winner: bool,
        expected_error: type[Exception] | None,
    ) -> None:
        complete = AsyncMock(
            side_effect=ClientError(
                {
                    "Error": {"Code": "PreconditionFailed"},
                    "ResponseMetadata": {
                        "HTTPStatusCode": status,
                        "RequestId": "request",
                        "HostId": "host",
                        "HTTPHeaders": {},
                        "RetryAttempts": 0,
                    },
                },
                "CompleteMultipartUpload",
            )
            if status
            else None
        )
        head_object = AsyncMock(
            side_effect=None if concurrent_winner else ClientError({"Error": {"Code": "404"}}, "HeadObject")
        )
        monkeypatch.setattr(mock_s3_client, "complete_multipart_upload", complete)
        monkeypatch.setattr(mock_s3_client, "head_object", head_object, raising=False)

        async def chunks() -> AsyncIterator[bytes]:
            yield b"agent"

        if expected_error is not None:
            with pytest.raises(expected_error):
                await S3ObjectStore(aws_runtime).put_stream("agents/demo.zip", chunks(), overwrite=False)
            assert mock_s3_client.aborted
        else:
            assert await S3ObjectStore(aws_runtime).put_stream("agents/demo.zip", chunks(), overwrite=False) == 5
        assert complete.call_args.kwargs["IfNoneMatch"] == "*"

    @pytest.mark.description(
        (
            "A streamed upload is split into numbered parts and then completed.\n"
            "\n"
            "Test cases:\n"
            "- Chunks accumulate until the part-size threshold, then flush as numbered parts.\n"
            "- The trailing partial buffer becomes the final part and the upload is completed."
        )
    )
    async def test_splits_stream_into_parts_and_completes(
        self, mock_s3_client: MockS3Client, aws_runtime: AWSRuntime
    ) -> None:

        async def chunks() -> AsyncIterator[bytes]:
            yield b"aaaa"
            yield b"bbbb"
            yield b"cc"

        total = await upload_stream_to_s3(chunks(), "key", aws_runtime)

        assert total == 10
        assert mock_s3_client.parts == [(1, b"aaaabbbb"), (2, b"cc")]
        assert mock_s3_client.completed_parts == [
            {"ETag": "etag-1", "PartNumber": 1},
            {"ETag": "etag-2", "PartNumber": 2},
        ]
        assert not mock_s3_client.aborted

    @pytest.mark.description("The object store keeps the multipart upload behavior.")
    async def test_object_store_preserves_multipart_behavior(
        self, mock_s3_client: MockS3Client, aws_runtime: AWSRuntime
    ) -> None:
        async def chunks() -> AsyncIterator[bytes]:
            yield b"aaaa"
            yield b"bbbb"
            yield b"cc"

        total = await S3ObjectStore(aws_runtime).put_stream("key", chunks())

        assert total == 10
        assert mock_s3_client.parts == [(1, b"aaaabbbb"), (2, b"cc")]
        assert mock_s3_client.completed_parts == [
            {"ETag": "etag-1", "PartNumber": 1},
            {"ETag": "etag-2", "PartNumber": 2},
        ]

    @pytest.mark.description(
        "A managed stream upload passes `ExpectedBucketOwner` on create, part, and complete calls."
    )
    async def test_managed_upload_guards_every_multipart_operation(
        self,
        monkeypatch: pytest.MonkeyPatch,
        aws_runtime: AWSRuntime,
    ) -> None:
        client = MockS3Client()
        runtime = AWSRuntime(
            resources=aws_runtime.resources,
            clients=AWSClientProvider(region=aws_runtime.resources.region),
            expected_bucket_owner="123456789012",
        )

        def s3_client(_provider: AWSClientProvider) -> MockS3Client:
            return client

        monkeypatch.setattr(AWSClientProvider, "s3_client", s3_client)

        async def chunks() -> AsyncIterator[bytes]:
            yield b"content"

        await upload_stream_to_s3(chunks(), "key", runtime)

        owner = {"ExpectedBucketOwner": "123456789012"}
        assert client.requests["create"] == [{"Bucket": "test-bucket", "Key": "key", **owner}]
        assert client.requests["upload"] == [
            {
                "Bucket": "test-bucket",
                "Key": "key",
                "PartNumber": 1,
                "UploadId": "upload-1",
                "Body": b"content",
                **owner,
            }
        ]
        assert client.requests["complete"] == [
            {
                "Bucket": "test-bucket",
                "Key": "key",
                "UploadId": "upload-1",
                "MultipartUpload": {"Parts": [{"ETag": "etag-1", "PartNumber": 1}]},
                **owner,
            }
        ]

    @pytest.mark.description("An object-store upload failure aborts the multipart upload and raises S3Error.")
    async def test_object_store_translates_and_aborts_multipart_upload_on_failure(
        self, monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime
    ) -> None:
        client = MockS3Client(fail_on_part=1)

        def s3_client(_provider: object) -> MockS3Client:
            return client

        monkeypatch.setattr(type(aws_runtime.clients), "s3_client", s3_client)
        monkeypatch.setattr(s3_module, "_MULTIPART_PART_BYTES", 8)

        async def chunks() -> AsyncIterator[bytes]:
            yield b"aaaabbbb"

        with pytest.raises(S3Error, match="Failed to upload stream to S3"):
            await S3ObjectStore(aws_runtime).put_stream("key", chunks())

        assert client.aborted
        assert client.completed_parts is None

    @pytest.mark.description("Aborting a managed multipart upload applies the owner guard.")
    async def test_managed_multipart_abort_applies_owner_guard(
        self,
        monkeypatch: pytest.MonkeyPatch,
        aws_runtime: AWSRuntime,
    ) -> None:
        client = MockS3Client(fail_on_part=1)
        runtime = AWSRuntime(
            resources=aws_runtime.resources,
            clients=AWSClientProvider(region=aws_runtime.resources.region),
            expected_bucket_owner="123456789012",
        )

        def s3_client(_provider: AWSClientProvider) -> MockS3Client:
            return client

        monkeypatch.setattr(AWSClientProvider, "s3_client", s3_client)

        async def chunks() -> AsyncIterator[bytes]:
            yield b"content"

        with pytest.raises(S3Error):
            await upload_stream_to_s3(chunks(), "key", runtime)

        assert client.requests["abort"] == [
            {
                "Bucket": "test-bucket",
                "Key": "key",
                "UploadId": "upload-1",
                "ExpectedBucketOwner": "123456789012",
            }
        ]

    @pytest.mark.description("Revoked upload authority aborts the multipart upload before completion.")
    async def test_aborts_before_completion_when_authority_is_revoked(
        self,
        mock_s3_client: MockS3Client,
        aws_runtime: AWSRuntime,
    ) -> None:
        authority_checks = iter([True, False])

        async def chunks() -> AsyncIterator[bytes]:
            yield b"final"

        with pytest.raises(S3Error, match="authority was revoked"):
            await upload_stream_to_s3(
                chunks(),
                "key",
                aws_runtime,
                should_continue=lambda: next(authority_checks),
            )

        assert mock_s3_client.parts == [(1, b"final")]
        assert mock_s3_client.completed_parts is None
        assert mock_s3_client.aborted


@pytest.mark.description("Sign locally with real botocore. URL-only clients must need no owner header.")
async def test_managed_presigned_get_requires_only_the_host_header(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setattr("tracker.aws.clients._S3_CLIENT_CONFIG", Config(signature_version="s3v4"))
    runtime = AWSRuntime(
        resources=aws_runtime.resources,
        clients=AWSClientProvider(region="us-east-1"),
        expected_bucket_owner="123456789012",
    )
    url = await create_presigned_url("benchmarks/run/output.txt", runtime)
    query = parse_qs(urlparse(url).query)

    assert query["X-Amz-SignedHeaders"] == ["host"]
    assert "x-amz-expected-bucket-owner" not in query


@pytest.mark.description(
    "An object over the single-request copy limit is copied in byte-range parts, and a failed part aborts the upload."
)
async def test_copy_over_limit_uses_part_copies(monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime) -> None:
    size = 5 * 1024**3 + 1
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.copy_object.side_effect = ClientError(
        {"Error": {"Code": "InvalidRequest", "Message": "The specified copy source is larger than 5368709120"}},
        "CopyObject",
    )
    client.head_object.return_value = {"ContentLength": size}
    client.create_multipart_upload.return_value = {"UploadId": "upload-1"}

    async def upload_part_copy(**arguments: Any) -> dict[str, Any]:
        return {"CopyPartResult": {"ETag": f"etag-{arguments['PartNumber']}"}}

    client.upload_part_copy.side_effect = upload_part_copy
    client.complete_multipart_upload.return_value = {"VersionId": "version-2"}
    runtime = AWSRuntime(
        resources=aws_runtime.resources,
        clients=AWSClientProvider(region=aws_runtime.resources.region),
        expected_bucket_owner="123456789012",
    )
    monkeypatch.setattr(AWSClientProvider, "s3_client", lambda _provider: client)
    owner = {"ExpectedBucketOwner": "123456789012"}

    assert await copy_s3_object("source", "destination", runtime) == "version-2"

    ranges = [call.kwargs["CopySourceRange"] for call in client.upload_part_copy.await_args_list]
    assert ranges[0] == f"bytes=0-{512 * 1024**2 - 1}"
    assert ranges[-1] == f"bytes={5 * 1024**3}-{size - 1}"
    assert len(ranges) == 11
    assert all(call.kwargs["ExpectedBucketOwner"] == "123456789012" for call in client.upload_part_copy.await_args_list)
    client.complete_multipart_upload.assert_awaited_once_with(
        Bucket="test-bucket",
        Key="destination",
        UploadId="upload-1",
        MultipartUpload={"Parts": [{"ETag": f"etag-{number}", "PartNumber": number} for number in range(1, 12)]},
        **owner,
    )
    client.abort_multipart_upload.assert_not_awaited()

    client.upload_part_copy.side_effect = ClientError({"Error": {"Code": "InternalError"}}, "UploadPartCopy")
    with pytest.raises(S3Error):
        await copy_s3_object("source", "destination", runtime)
    client.abort_multipart_upload.assert_awaited_once_with(
        Bucket="test-bucket", Key="destination", UploadId="upload-1", **owner
    )


@pytest.mark.description("A copy rejected for a reason other than size fails without starting a part upload.")
async def test_small_copy_rejection_is_not_retried_in_parts(
    monkeypatch: pytest.MonkeyPatch, aws_runtime: AWSRuntime
) -> None:
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.copy_object.side_effect = ClientError({"Error": {"Code": "InvalidRequest"}}, "CopyObject")
    client.head_object.return_value = {"ContentLength": 10}
    monkeypatch.setattr(AWSClientProvider, "s3_client", lambda _provider: client)

    with pytest.raises(S3Error):
        await copy_s3_object("source", "destination", aws_runtime)
    client.create_multipart_upload.assert_not_awaited()


@pytest.mark.description("A presigned URL with a filename makes S3 serve the object as an attachment with that name.")
async def test_presigned_get_with_filename_forces_attachment(
    monkeypatch: pytest.MonkeyPatch,
    aws_runtime: AWSRuntime,
) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setattr("tracker.aws.clients._S3_CLIENT_CONFIG", Config(signature_version="s3v4"))
    runtime = AWSRuntime(resources=aws_runtime.resources, clients=AWSClientProvider(region="us-east-1"))
    url = await create_presigned_url("benchmarks/run/task/trajectory.json", runtime, filename="trajectory.json")

    assert parse_qs(urlparse(url).query)["response-content-disposition"] == [
        "attachment; filename*=UTF-8''trajectory.json"
    ]
