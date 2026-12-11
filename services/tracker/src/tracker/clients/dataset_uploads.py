import asyncio
import select
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from uuid import UUID

from botocore.config import Config
from botocore.exceptions import BotoCoreError
from sqlalchemy import Engine

from tracker import config
from tracker._lambda import send_lambda_event
from tracker.aws.clients import AWSClientProvider
from tracker.exceptions import LambdaError
from tracker.logging import get_logger
from tracker.repositories.dataset_upload import listen_uploads
from tracker.runtime.lifecycle import finish_cleanup

logger = get_logger(__name__)
_INVOKE_CONFIG = Config(connect_timeout=3, read_timeout=5, retries={"total_max_attempts": 1})


async def dispatch_upload(upload_id: UUID) -> None:
    if not config.DATASET_UPLOAD_FUNCTION:
        return
    try:
        await send_lambda_event(
            AWSClientProvider(config.AWS_DEPLOYMENT_REGION or "us-east-1"),
            config.DATASET_UPLOAD_FUNCTION,
            {"upload_id": str(upload_id)},
            _INVOKE_CONFIG,
        )
    except (LambdaError, BotoCoreError):
        logger.exception("Upload %s remains queued for scheduled recovery after Lambda dispatch failed", upload_id)


class UploadNotifications:
    def __init__(self, database: Engine) -> None:
        self._dsn = database.url.set(drivername="postgresql").render_as_string(hide_password=False)
        self._listeners: dict[str | None, set[asyncio.Event]] = {}
        self._task: asyncio.Task[None] | None = None
        self._stop = threading.Event()

    def _wake(self, upload_id: str | None) -> None:
        for watched, listeners in self._listeners.items():
            if upload_id is None or watched is None or watched == upload_id:
                for changed in listeners:
                    changed.set()

    def _listen(self, loop: asyncio.AbstractEventLoop, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                with listen_uploads(self._dsn) as client:
                    loop.call_soon_threadsafe(self._wake, None)
                    while not stop.is_set():
                        readable, _, _ = select.select([client], [], [], 1)
                        if not readable:
                            continue
                        client.poll()
                        for notification in client.notifies:
                            loop.call_soon_threadsafe(self._wake, notification.payload)
                        client.notifies.clear()
            except Exception:
                logger.exception("Dataset upload notification connection failed")
                loop.call_soon_threadsafe(self._wake, None)
                stop.wait(5)

    @asynccontextmanager
    async def watch(self, upload_id: str | None = None) -> AsyncGenerator[asyncio.Event]:
        changed = asyncio.Event()
        self._listeners.setdefault(upload_id, set()).add(changed)
        if self._task is None:
            self._stop = threading.Event()
            self._task = asyncio.create_task(asyncio.to_thread(self._listen, asyncio.get_running_loop(), self._stop))
        try:
            yield changed
        finally:
            self._listeners[upload_id].remove(changed)
            if not self._listeners[upload_id]:
                del self._listeners[upload_id]
            if not self._listeners:
                task = self._task
                self._task = None
                self._stop.set()
                await finish_cleanup(task)
