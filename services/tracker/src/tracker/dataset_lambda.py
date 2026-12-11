import asyncio
import os
import shutil
import tempfile
from pathlib import Path
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import Engine, URL
from sqlalchemy.pool import NullPool
from sqlmodel import create_engine

from tracker import config
from tracker.aws.clients import AWSClientProvider
from tracker.clients.dataset_uploads import dispatch_upload
from tracker.database.session import engine
from tracker.dataset_worker import clean_uploads, execute_upload
from tracker.services.datasets.worker import with_upload_repository

_database: Engine | None = None
_SCRATCH_ROOT = Path(tempfile.gettempdir()) / "valkyrie-dataset-uploads"


class UploadEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    upload_id: UUID | None = None
    maintenance: bool = False


class DatabaseCredentials(BaseModel):
    username: str
    password: str


async def _database_engine() -> Engine:
    global _database
    if _database is None:
        secret = os.environ.get("DATASET_UPLOAD_DATABASE_SECRET")
        if secret is None:
            return engine
        async with AWSClientProvider(
            config.AWS_DEPLOYMENT_REGION or "us-east-1"
        ).secretsmanager_async_client() as client:
            response = await client.get_secret_value(SecretId=secret)
        credentials = DatabaseCredentials.model_validate_json(response["SecretString"])
        _database = create_engine(
            URL.create(
                "postgresql",
                username=credentials.username,
                password=credentials.password,
                host=os.environ["DB_HOST"],
                port=int(os.environ.get("DB_PORT", "5432")),
                database=os.environ["DB_NAME"],
            ),
            poolclass=NullPool,
        )
    return _database


async def process_event(database: Engine, event: UploadEvent, scratch_root: Path) -> None:
    if (event.upload_id is None) == (not event.maintenance):
        raise ValueError("Specify an upload ID or maintenance, but not both")
    await with_upload_repository(database, lambda repository: repository.expire_uploads())
    if event.maintenance:
        for upload_id in await with_upload_repository(database, lambda repository: repository.pending_upload_ids()):
            await dispatch_upload(upload_id)
        await clean_uploads(database)
        return
    upload = await with_upload_repository(database, lambda repository: repository.claim_upload(event.upload_id))
    if upload is None:
        return
    assert upload.lease_id is not None
    try:
        await execute_upload(database, upload.id, upload.lease_id, scratch_root, raise_retryable=True)
    finally:
        await clean_uploads(database)


async def _run(event: UploadEvent) -> None:
    scratch = _SCRATCH_ROOT
    if scratch.exists():
        await asyncio.to_thread(shutil.rmtree, scratch)
    scratch.mkdir()
    try:
        await process_event(await _database_engine(), event, scratch)
    finally:
        await asyncio.to_thread(shutil.rmtree, scratch)


def lambda_handler(event: dict[str, object], _context: object) -> None:
    asyncio.run(_run(UploadEvent.model_validate(event)))
