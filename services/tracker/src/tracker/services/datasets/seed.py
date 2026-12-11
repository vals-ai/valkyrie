from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from time import monotonic
from uuid import UUID, uuid4

import boto3
from botocore.config import Config
from sqlmodel import Session

from tracker import config
from tracker.database.models import Org
from tracker.local import config as local_config
from tracker.logging import get_logger
from tracker.repositories.benchmark_definition import BenchmarkDefinitionRepository
from tracker.repositories.dataset import DatasetRepository
from tracker.repositories.dataset_version import DatasetVersionRepository
from tracker.runtime.artifacts import dataset_blob_key
from tracker.services.datasets.starter import (
    STARTER_BENCHMARK_DESCRIPTION,
    STARTER_BENCHMARK_NAME,
    STARTER_DATASET_DESCRIPTION,
    STARTER_DATASET_NAME,
    STARTER_DATASET_TAG,
    StarterTaskArchive,
    starter_task_archives,
)

logger = get_logger(__name__)
_SEED_SECONDS = 10.0
_S3_CONFIG = Config(connect_timeout=2, read_timeout=3, retries={"total_max_attempts": 1})
_SEED_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="starter-benchmark")


def seed_starter_benchmark(session: Session, org: Org, bucket: str) -> None:
    try:
        _seed_starter_benchmark(session, org, bucket)
    except Exception:
        logger.exception("Failed to seed starter benchmark for org %s", org.id)


def _seed_starter_benchmark(session: Session, org: Org, bucket: str) -> None:
    account_id = config.AWS_DEPLOYMENT_ACCOUNT_ID
    if (
        not account_id
        or config.SAAS_MULTI_ORG
        or local_config.resources is not None
        or org.name == config.DEFAULT_AGENTS_ORG
    ):
        return
    benchmarks = BenchmarkDefinitionRepository(session).list_all(org.id, include_archived=True)
    if any(row.builtin_key == "starter" for row in benchmarks):
        return
    name = STARTER_BENCHMARK_NAME
    used = {row.name for row in benchmarks}
    while name in used:
        name = f"{STARTER_BENCHMARK_NAME}-{uuid4().hex[:12]}"

    dataset_id = uuid4()
    archives = starter_task_archives()
    deadline = monotonic() + _SEED_SECONDS
    pending = _SEED_EXECUTOR.submit(_upload_starter_archives, bucket, dataset_id, archives, account_id, deadline)
    try:
        uploaded = pending.result(timeout=max(0.0, deadline - monotonic()))
    except TimeoutError:
        pending.cancel()
        logger.warning("Starter benchmark seeding timed out for org %s", org.id)
        return
    if not uploaded:
        return

    with session.begin_nested():
        benchmark = BenchmarkDefinitionRepository(session).create(
            org.id,
            name,
            STARTER_BENCHMARK_DESCRIPTION,
            created_by_email=config.DEFAULT_AGENTS_ORG,
            builtin_key="starter",
            commit=False,
        )
        dataset = DatasetRepository(session).create(
            benchmark.id,
            STARTER_DATASET_NAME,
            STARTER_DATASET_DESCRIPTION,
            created_by_email=config.DEFAULT_AGENTS_ORG,
            dataset_id=dataset_id,
            builtin_key="starter",
            commit=False,
        )
        DatasetVersionRepository(session).publish(
            dataset.id,
            {task.task_id: (task.digest, task.size_bytes) for task in archives},
            [STARTER_DATASET_TAG],
            created_by_email=config.DEFAULT_AGENTS_ORG,
            commit=False,
        )


def _upload_starter_archives(
    bucket: str,
    dataset_id: UUID,
    archives: tuple[StarterTaskArchive, ...],
    account_id: str,
    deadline: float,
) -> bool:
    def check_deadline(**_: object) -> None:
        if monotonic() >= deadline:
            raise TimeoutError("Starter benchmark seeding timed out")

    s3 = boto3.client("s3", region_name=config.AWS_DEPLOYMENT_REGION, config=_S3_CONFIG)  # pyright: ignore[reportUnknownMemberType]
    with closing(s3):
        s3.meta.events.register_last("before-send.s3", check_deadline)
        for task in archives:
            check_deadline()
            s3.put_object(
                Bucket=bucket,
                Key=dataset_blob_key(str(dataset_id), task.digest),
                Body=task.archive,
                ContentType="application/zip",
                ExpectedBucketOwner=account_id,
                IfNoneMatch="*",
            )
        return True
