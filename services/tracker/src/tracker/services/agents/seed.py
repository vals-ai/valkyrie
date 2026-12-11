import io
import zipfile
from copy import copy
from uuid import uuid4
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
from tracker.agent.archive import validate_agent_archive
from tracker.database.models import AgentLibraryEntry, Org
from tracker.local import config as local_config
from tracker.logging import get_logger
from tracker.repositories.agent_library import AgentLibraryRepository
from tracker.runtime.artifacts import AGENTS_PREFIX, DEFAULT_AGENTS_PREFIX, agent_bundle_key
from tracker.services.agents import contract_secret_names

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_s3.type_defs import PutObjectRequestTypeDef


logger = get_logger(__name__)
_AGENTS_FOLDER = f"{AGENTS_PREFIX}/"
_DEFAULTS_FOLDER = f"{DEFAULT_AGENTS_PREFIX}/{_AGENTS_FOLDER}"
_SEED_SECONDS = 10.0
_S3_CONFIG = Config(connect_timeout=2, read_timeout=3, retries={"total_max_attempts": 1})
_SEED_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="default-agents")


def seed_default_agents(session: Session, org: Org, bucket: str) -> None:
    try:
        with session.begin_nested():
            AgentLibraryRepository(session).record_defaults(_copy_default_agents(session, org, bucket))
    except Exception:
        logger.exception("Failed to seed default agents for org %s", org.id)


def _copy_default_agents(session: Session, org: Org, bucket: str) -> list[AgentLibraryEntry]:
    account_id = config.AWS_DEPLOYMENT_ACCOUNT_ID
    if not account_id or config.SAAS_MULTI_ORG or local_config.resources is not None:
        return []

    existing = AgentLibraryRepository(session).list_all(org.id)

    deadline = monotonic() + _SEED_SECONDS
    copies = _copy_bundles(config.AWS_S3_BUCKET, bucket, account_id, deadline, existing)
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
        source_name, name, secret_names = copied
        seeded.append(
            AgentLibraryEntry(
                org_id=org.id,
                name=name,
                secret_names=secret_names,
                uploaded_by_email=config.DEFAULT_AGENTS_ORG,
                builtin_key=source_name,
            )
        )
    logger.warning("Default agent seeding timed out for org %s after %d copies", org.id, len(seeded))
    return seeded


def _copy_bundles(
    source: str, bucket: str, account_id: str, deadline: float, existing: list[AgentLibraryEntry]
) -> Iterator[tuple[str, str, list[str]]]:
    def check_deadline(**_: object) -> None:
        if monotonic() >= deadline:
            raise TimeoutError("Default agent seeding timed out")

    s3 = boto3.client("s3", region_name=config.AWS_DEPLOYMENT_REGION, config=_S3_CONFIG)  # pyright: ignore[reportUnknownMemberType]
    with closing(s3):
        s3.meta.events.register_last("before-send.s3", check_deadline)
        used = {entry.name for entry in existing}
        installed = {entry.builtin_key for entry in existing if entry.builtin_key is not None}
        legacy = {legacy_default_key(entry): entry.name for entry in existing if legacy_default_key(entry) is not None}
        listing = s3.list_objects_v2(Bucket=bucket, Prefix=_AGENTS_FOLDER, ExpectedBucketOwner=account_id)
        while True:
            used.update(
                item.get("Key", "").removeprefix(_AGENTS_FOLDER).removesuffix(".zip")
                for item in listing.get("Contents", [])
            )
            if listing.get("IsTruncated") is not True:
                break
            listing = s3.list_objects_v2(
                Bucket=bucket,
                Prefix=_AGENTS_FOLDER,
                ExpectedBucketOwner=account_id,
                ContinuationToken=listing["NextContinuationToken"],
            )
        for source_name in list_default_agent_names(s3, source, account_id):
            if source_name in installed:
                continue
            name = legacy.get(source_name, source_name)
            replacing = source_name in legacy
            while name in used and not replacing:
                name = f"{source_name[:45]}-{uuid4().hex[:12]}"
            used.add(name)
            check_deadline()
            key = agent_bundle_key(name)
            try:
                if name == source_name and not replacing:
                    copied = s3.copy_object(
                        Bucket=bucket,
                        Key=key,
                        CopySource={"Bucket": source, "Key": f"{DEFAULT_AGENTS_PREFIX}/{key}"},
                        ExpectedBucketOwner=account_id,
                        ExpectedSourceBucketOwner=account_id,
                        IfNoneMatch="*",
                    )
                    check_deadline()
                    etag = copied["CopyObjectResult"].get("ETag")
                    if not etag:
                        raise ValueError("No ETag for copied agent")
                    secret_names = _copied_secret_names(s3, bucket, name, etag, account_id)
                else:
                    secret_names = _copy_renamed(s3, source, bucket, source_name, name, account_id, replacing)
            except Exception:
                check_deadline()
                logger.exception("Failed to seed default agent %s in %s", name, bucket)
                continue
            if secret_names is not None:
                yield source_name, name, secret_names


def _copy_renamed(
    s3: "S3Client", source: str, bucket: str, source_name: str, name: str, account_id: str, replacing: bool
) -> list[str]:
    response = s3.get_object(
        Bucket=source, Key=f"{DEFAULT_AGENTS_PREFIX}/{agent_bundle_key(source_name)}", ExpectedBucketOwner=account_id
    )
    with closing(response["Body"]) as body:
        content = body.read(config.AGENT_UPLOAD_MAX_BYTES + 1)
    if len(content) > config.AGENT_UPLOAD_MAX_BYTES:
        raise ValueError("Default agent exceeds AGENT_UPLOAD_MAX_BYTES")
    original = io.BytesIO(content)
    validate_agent_archive(original, source_name)
    renamed = io.BytesIO()
    with zipfile.ZipFile(original) as archive, zipfile.ZipFile(renamed, "w") as target:
        for member in archive.infolist():
            destination = copy(member)
            destination.filename = name + member.filename[len(source_name) :]
            data = archive.read(member)
            if member.filename == f"{source_name}/contract.yaml":
                data = data.replace(f"/bundle/{source_name}/".encode(), f"/bundle/{name}/".encode())
            target.writestr(destination, data)
    renamed.seek(0)
    secret_names = sorted(validate_agent_archive(renamed, name).secrets)
    request: "PutObjectRequestTypeDef" = {
        "Bucket": bucket,
        "Key": agent_bundle_key(name),
        "Body": renamed.getvalue(),
        "ContentType": "application/zip",
        "ExpectedBucketOwner": account_id,
    }
    if not replacing:
        request["IfNoneMatch"] = "*"
    s3.put_object(**request)
    return secret_names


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


def list_default_agent_names(s3: "S3Client", bucket: str, account_id: str) -> list[str]:
    names: list[str] = []
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=_DEFAULTS_FOLDER, ExpectedBucketOwner=account_id
    )
    for page in pages:
        for stored in page.get("Contents", []):
            key = stored.get("Key", "").removeprefix(f"{DEFAULT_AGENTS_PREFIX}/")
            name = key.removeprefix(_AGENTS_FOLDER).removesuffix(".zip")
            try:
                if agent_bundle_key(name) == key:
                    names.append(name)
            except ValueError:
                continue
    return sorted(names)


def legacy_default_key(entry: AgentLibraryEntry) -> str | None:
    if entry.builtin_key is not None or entry.uploaded_by_email != config.DEFAULT_AGENTS_ORG or entry.source_url:
        return None
    return {"claude_code-v1.0.0": "claude_code"}.get(entry.name, entry.name)
