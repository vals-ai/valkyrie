import io
import threading
import zipfile
from collections.abc import Callable
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from botocore.exceptions import ClientError
from sqlalchemy.engine import Engine
from sqlmodel import Session, col, select

from tracker import config
from tracker.aws import tenant_storage
from tracker.aws.tenant_storage import ensure_org_bucket, tenant_bucket_name
from tracker.database.models import Org
from tracker.repositories.agent_library import AgentLibraryRepository
from tracker.repositories.benchmark_definition import BenchmarkDefinitionRepository
from tracker.services.datasets.starter import STARTER_BENCHMARK_NAME

WAIT_SECONDS = 10.0


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    client = MagicMock()
    client.get_bucket_policy.side_effect = ClientError({"Error": {"Code": "NoSuchBucketPolicy"}}, "GetBucketPolicy")
    client.list_objects_v2.return_value = {"KeyCount": 0}
    client.get_paginator.return_value.paginate.return_value = [{"Contents": [{"Key": "agents/codex.zip"}]}]
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr(
            "codex/contract.yaml", "name: codex\ninstall_cmd: 'true'\nrun_cmd: 'echo {problem_statement_path}'\n"
        )
    stored = stream.getvalue()

    def get_object(**request: str) -> dict[str, io.BytesIO]:
        start, end = (int(offset) for offset in request["Range"].removeprefix("bytes=").split("-"))
        return {"Body": io.BytesIO(stored[start : end + 1])}

    client.copy_object.return_value = {"CopyObjectResult": {"ETag": '"copied"'}}
    client.head_object.return_value = {"ContentLength": len(stored)}
    client.get_object.side_effect = get_object
    monkeypatch.setattr(tenant_storage.boto3, "client", MagicMock(return_value=client))
    monkeypatch.setattr(config, "AWS_TENANT_BUCKET_PREFIX", "valkyrie-123456789012-dev")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_REGION", "us-east-1")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
    return client


@pytest.fixture
def org_id(postgres_engine: Engine, s3: MagicMock) -> UUID:
    with Session(postgres_engine) as session:
        org = Org(name="acme.example")
        session.add_all([Org(name=config.DEFAULT_AGENTS_ORG, storage_key="valkyrie-defaults-bucket"), org])
        session.commit()
        s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(org.id)}]}
        return org.id


def _in_threads(count: int, work: Callable[[], str]) -> list[str]:
    results: list[str] = []
    errors: list[BaseException] = []

    def run() -> None:
        try:
            results.append(work())
        except BaseException as error:
            errors.append(error)

    threads = [threading.Thread(target=run) for _ in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(WAIT_SECONDS)

    assert not any(thread.is_alive() for thread in threads)
    assert errors == []
    return results


@pytest.mark.description(
    (
        "Two first requests for one org set up its bucket once on PostgreSQL.\n"
        "\n"
        "Test cases:\n"
        "- Both requests load the org before either records a bucket.\n"
        "- The second request waits on the org row while the first creates the bucket.\n"
        "- The bucket is created once and the default agents are copied once.\n"
        "- Both requests return the same bucket, and the library holds one row for each default."
    )
)
def test_concurrent_first_requests_set_up_one_bucket(
    postgres_engine: Engine, s3: MagicMock, org_id: UUID, wait_for_database_lock: Callable[[], None]
) -> None:
    loaded = threading.Barrier(2)
    s3.create_bucket.side_effect = lambda **_: wait_for_database_lock()

    def first_request() -> str:
        with Session(postgres_engine) as session:
            org = session.get(Org, org_id)
            assert org is not None and org.storage_key is None
            loaded.wait(WAIT_SECONDS)
            return ensure_org_bucket(session, org)

    buckets = _in_threads(2, first_request)

    assert buckets == [tenant_bucket_name("acme.example")] * 2
    assert s3.create_bucket.call_count == 1
    assert s3.copy_object.call_count == 1
    assert s3.put_object.call_count == 10

    with Session(postgres_engine) as session:
        assert [entry.name for entry in AgentLibraryRepository(session).list_all(org_id)] == ["codex"]
        assert [benchmark.name for benchmark in BenchmarkDefinitionRepository(session).list_all(org_id)] == [
            STARTER_BENCHMARK_NAME
        ]


@pytest.mark.description(
    "A request that finds the bucket already recorded releases its lock on the org before it carries on."
)
def test_request_that_lost_the_race_holds_no_org_lock(postgres_engine: Engine, s3: MagicMock, org_id: UUID) -> None:
    with Session(postgres_engine) as late, Session(postgres_engine) as winner, Session(postgres_engine) as other:
        stale = late.get(Org, org_id)
        assert stale is not None and stale.storage_key is None
        won = winner.get(Org, org_id)
        assert won is not None
        ensure_org_bucket(winner, won)

        bucket = ensure_org_bucket(late, stale)

        assert bucket == tenant_bucket_name("acme.example")
        assert s3.create_bucket.call_count == 1
        locked = other.exec(select(Org).where(col(Org.id) == org_id).with_for_update(nowait=True)).one()
        assert locked.storage_key == bucket
