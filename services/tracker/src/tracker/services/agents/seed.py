from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from time import monotonic
from typing import TYPE_CHECKING

import boto3
from botocore.config import Config
from sqlmodel import Session

from tracker import config
from tracker.clients.archive import RangeReader
from tracker.database.models import AgentLibraryEntry, Org
from tracker.local import config as local_config
from tracker.logging import get_logger
from tracker.repositories.agent_library import AgentLibraryRepository
from tracker.repositories.organization import OrganizationRepository
from tracker.runtime.artifacts import AGENTS_PREFIX, agent_bundle_key
from tracker.services.agents import contract_secret_names

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


logger = get_logger(__name__)
_AGENTS_FOLDER = f"{AGENTS_PREFIX}/"
_SEED_SECONDS = 10.0
_S3_CONFIG = Config(connect_timeout=2, read_timeout=3, retries={"total_max_attempts": 1})
_SEED_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="default-agents")


def seed_default_agents(session: Session, org: Org, bucket: str) -> None:
    try:
        with session.begin_nested():
            AgentLibraryRepository(session).add_missing(_copy_default_agents(session, org, bucket))
    except Exception:
        logger.exception("Failed to seed default agents for org %s", org.id)


def _copy_default_agents(session: Session, org: Org, bucket: str) -> list[AgentLibraryEntry]:
    account_id = config.AWS_DEPLOYMENT_ACCOUNT_ID
    if not account_id or config.SAAS_MULTI_ORG or local_config.resources is not None:
        return []

    source = OrganizationRepository(session).get_by_name(config.DEFAULT_AGENTS_ORG)
    if source is None or not source.storage_key or source.id == org.id:
        return []
    if AgentLibraryRepository(session).list_all(org.id):
        return []

    deadline = monotonic() + _SEED_SECONDS
    copies = _copy_bundles(source.storage_key, bucket, account_id, deadline)
    seeded: list[AgentLibraryEntry] = []
    while monotonic() < deadline:
        pending = _SEED_EXECUTOR.submit(next, copies, None)
        try:
            copied = pending.result(timeout=deadline - monotonic())
        except TimeoutError:
            pending.cancel()
            break
        if copied is None:
            return seeded
        name, secret_names = copied
        seeded.append(
            AgentLibraryEntry(org_id=org.id, name=name, secret_names=secret_names, uploaded_by_email=source.name)
        )
    logger.warning("Default agent seeding timed out for org %s after %d copies", org.id, len(seeded))
    return seeded


def _copy_bundles(source: str, bucket: str, account_id: str, deadline: float) -> Iterator[tuple[str, list[str]]]:
    def check_deadline(**_: object) -> None:
        if monotonic() >= deadline:
            raise TimeoutError("Default agent seeding timed out")

    s3 = boto3.client("s3", region_name=config.AWS_DEPLOYMENT_REGION, config=_S3_CONFIG)  # pyright: ignore[reportUnknownMemberType]
    with closing(s3):
        s3.meta.events.register_last("before-send.s3", check_deadline)
        if s3.list_objects_v2(Bucket=bucket, Prefix=_AGENTS_FOLDER, MaxKeys=1, ExpectedBucketOwner=account_id).get(
            "KeyCount"
        ):
            return
        for name in _default_agent_names(s3, source, account_id):
            check_deadline()
            key = agent_bundle_key(name)
            try:
                copied = s3.copy_object(
                    Bucket=bucket,
                    Key=key,
                    CopySource={"Bucket": source, "Key": key},
                    ExpectedBucketOwner=account_id,
                    ExpectedSourceBucketOwner=account_id,
                    IfNoneMatch="*",
                )
                check_deadline()
                etag = copied["CopyObjectResult"].get("ETag")
                if not etag:
                    raise ValueError("No ETag for copied agent")
                secret_names = _copied_secret_names(s3, bucket, name, etag, account_id)
            except Exception:
                check_deadline()
                logger.exception("Failed to seed default agent %s in %s", name, bucket)
                continue
            if secret_names is not None:
                yield name, secret_names


def _copied_secret_names(s3: "S3Client", bucket: str, name: str, etag: str, account_id: str) -> list[str] | None:
    key = agent_bundle_key(name)
    copy = s3.head_object(Bucket=bucket, Key=key, IfMatch=etag, ExpectedBucketOwner=account_id)

    def fetch(start: int, length: int) -> bytes:
        response = s3.get_object(
            Bucket=bucket,
            Key=key,
            Range=f"bytes={start}-{start + length - 1}",
            IfMatch=etag,
            ExpectedBucketOwner=account_id,
        )
        with closing(response["Body"]) as body:
            return body.read()

    return contract_secret_names(RangeReader(fetch, copy["ContentLength"]), name)


def _default_agent_names(s3: "S3Client", bucket: str, account_id: str) -> list[str]:
    names: list[str] = []
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=_AGENTS_FOLDER, ExpectedBucketOwner=account_id
    )
    for page in pages:
        for stored in page.get("Contents", []):
            key = stored.get("Key", "")
            name = key.removeprefix(_AGENTS_FOLDER).removesuffix(".zip")
            try:
                if agent_bundle_key(name) == key:
                    names.append(name)
            except ValueError:
                continue
    return sorted(names)
