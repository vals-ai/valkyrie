import io
import json
import threading
import zipfile
from collections.abc import Callable
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from botocore.exceptions import ClientError
from sqlalchemy.engine import Engine
from sqlmodel import Session, col, select

from tracker import backfill_defaults, config
from tracker.aws import tenant_storage
from tracker.aws.tenant_storage import ensure_org_bucket, tenant_bucket_name
from tracker.database.models import AgentLibraryEntry, Org
from tracker.repositories.agent_library import AgentLibraryRepository
from tracker.repositories.benchmark_definition import BenchmarkDefinitionRepository
from tracker.repositories.organization import OrganizationRepository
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
        if "Range" not in request:
            return {"Body": io.BytesIO(stored)}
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


@pytest.mark.description(
    "A backfill reports a busy organization for retry without waiting for its row lock or writing storage."
)
@pytest.mark.timeout(10)
def test_backfill_does_not_wait_for_busy_org(
    postgres_engine: Engine,
    s3: MagicMock,
    org_id: UUID,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(backfill_defaults, "engine", postgres_engine)
    s3.get_caller_identity.return_value = {"Account": "123456789012"}
    with Session(postgres_engine) as owner:
        org = owner.get(Org, org_id)
        assert org is not None
        OrganizationRepository(owner).lock(org)

        with pytest.raises(SystemExit) as stopped:
            backfill_defaults.main(["--org", org.name, "--apply"])

        assert stopped.value.code == 1
        report = json.loads(capsys.readouterr().out)
        assert report["org"] == org.name
        assert "could not obtain lock" in report["error"]
        s3.create_bucket.assert_not_called()
        s3.copy_object.assert_not_called()
        s3.put_object.assert_not_called()


@pytest.mark.description(
    "Backfilling reads agent ownership after locking and preserves a user replacement committed just before the lock."
)
def test_backfill_preserves_agent_replaced_before_lock(
    postgres_engine: Engine, s3: MagicMock, org_id: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    with Session(postgres_engine) as session:
        org = session.get(Org, org_id)
        assert org is not None
        org.storage_key = tenant_bucket_name(org.name)
        name = org.name
        session.add(
            AgentLibraryEntry(org_id=org_id, name="codex", secret_names=[], uploaded_by_email=config.DEFAULT_AGENTS_ORG)
        )
        session.commit()
    s3.get_caller_identity.return_value = {"Account": config.AWS_DEPLOYMENT_ACCOUNT_ID}
    monkeypatch.setattr(backfill_defaults, "engine", postgres_engine)
    original_lock = OrganizationRepository.lock

    def replace_then_lock(repository: OrganizationRepository, org: Org, *, nowait: bool = False) -> None:
        with Session(postgres_engine) as writer:
            agent = AgentLibraryRepository(writer).get(org.id, "codex")
            assert agent is not None
            agent.uploaded_by_email = "user@example.com"
            writer.commit()
        original_lock(repository, org, nowait=nowait)

    monkeypatch.setattr(OrganizationRepository, "lock", replace_then_lock)
    backfill_defaults.main(["--org", name, "--apply"])

    with Session(postgres_engine) as session:
        agents = AgentLibraryRepository(session).list_all(org_id)
        user_agent = next(agent for agent in agents if agent.name == "codex")
        assert user_agent.uploaded_by_email == "user@example.com"
        assert user_agent.builtin_key is None
        builtin = next(agent for agent in agents if agent.builtin_key == "codex")
        assert builtin.name != user_agent.name
    writes = s3.copy_object.call_args_list + s3.put_object.call_args_list
    assert writes
    assert all(call.kwargs["Key"] != "agents/codex.zip" for call in writes)
