import re
from typing import TYPE_CHECKING

from fastapi import HTTPException
from starlette.responses import JSONResponse

if TYPE_CHECKING:
    from starlette.types import ASGIApp, Message, Receive, Scope, Send

MAX_REQUEST_BYTES = 1024 * 1024
MAX_BATCH_BYTES = 64 * 1024 * 1024
_DATASET = r"/v1/benchmarks/[^/]+/datasets/[^/]+"
_STREAMING_UPLOAD = re.compile(rf"/agents/[^/]+|{_DATASET}/blobs/[^/]+")
_BATCH_PATH = re.compile(rf"{_DATASET}/(versions|blobs/missing)|/stop-benchmark/[^/]+")


def is_streaming_upload(scope: "Scope") -> bool:
    path = scope["path"].removeprefix(scope.get("root_path", ""))
    return scope["method"] == "PUT" and _STREAMING_UPLOAD.fullmatch(path) is not None


class RequestSizeLimitMiddleware:
    def __init__(self, app: "ASGIApp", *, limit: int = MAX_REQUEST_BYTES):
        self.app = app
        self.limit = limit

    async def __call__(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        if is_streaming_upload(scope):
            await self.app(scope, receive, send)
            return

        path = scope["path"].removeprefix(scope.get("root_path", ""))

        batch = scope["method"] == "POST" and _BATCH_PATH.fullmatch(path)
        limit = MAX_BATCH_BYTES if batch else self.limit
        detail = f"Request body exceeds {limit} bytes"
        declared_length = dict(scope["headers"]).get(b"content-length")
        if declared_length is not None and int(declared_length) > limit:
            await JSONResponse({"detail": detail}, status_code=413)(scope, receive, send)
            return

        received = 0

        async def limited_receive() -> "Message":
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    raise HTTPException(status_code=413, detail=detail)
            return message

        await self.app(scope, limited_receive, send)
