import json
import re
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote_to_bytes

from fastapi import HTTPException
from starlette.responses import JSONResponse

from tracker.middleware.request_size import is_streaming_upload

if TYPE_CHECKING:
    from starlette.types import ASGIApp, Message, Receive, Scope, Send

MAX_JSON_DEPTH = 128
_SUSPICIOUS_JSON_BYTES = re.compile(rb"\x00|\\[uU]0000|\\[uU][dD][89a-fA-F][0-9a-fA-F]{2}")
_JSON_STRING_BYTES = re.compile(rb'"[^"\\]*(?:\\.[^"\\]*)*(?:"|\\|$)', re.DOTALL)
_NON_BRACKET_BYTES = bytes(byte for byte in range(256) if byte not in b"{}[]")


def _exceeds_json_depth(body: bytes, *, max_depth: int = MAX_JSON_DEPTH) -> bool:
    if body.count(b"{") + body.count(b"[") <= max_depth:
        return False
    depth = 0
    for byte in _JSON_STRING_BYTES.sub(b"", body).translate(None, _NON_BRACKET_BYTES):
        if byte in (123, 91):
            depth += 1
            if depth > max_depth:
                return True
        elif depth > 0:
            depth -= 1
    return False


def _contains_surrogate(value: str) -> bool:
    return any(0xD800 <= ord(character) <= 0xDFFF for character in value)


def _is_json_content_type(scope: "Scope") -> bool:
    for header_name, header_value in scope.get("headers", ()):
        if header_name.lower() == b"content-type":
            media_type = header_value.decode("latin-1").split(";", 1)[0].strip().lower()
            return media_type == "application/json" or media_type.endswith("+json")
    return False


def _invalid_json_string_detail(payload: Any, *, check_surrogates: bool) -> str | None:
    stack: list[Any] = [payload]
    while stack:
        current = stack.pop()
        if isinstance(current, str):
            if "\x00" in current:
                return "Request JSON strings cannot contain NUL characters"
            if check_surrogates and _contains_surrogate(current):
                return "Request JSON strings cannot contain lone UTF-16 surrogate characters"
        elif isinstance(current, dict):
            stack.extend(current.keys())
            stack.extend(current.values())
        elif isinstance(current, list):
            stack.extend(current)
    return None


class RequestInputValidationMiddleware:
    def __init__(self, app: "ASGIApp"):
        self.app = app

    async def __call__(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        if "\x00" in path or b"\x00" in unquote_to_bytes(scope.get("query_string", b"")):
            await JSONResponse({"detail": "Request parameters cannot contain NUL characters"}, status_code=400)(
                scope, receive, send
            )
            return
        if _contains_surrogate(path):
            await JSONResponse(
                {"detail": "Request parameters cannot contain lone UTF-16 surrogate characters"}, status_code=400
            )(scope, receive, send)
            return

        if is_streaming_upload(scope) or not _is_json_content_type(scope):
            await self.app(scope, receive, send)
            return

        chunks: list[bytes] = []
        try:
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return
                if message["type"] == "http.request":
                    chunk = message.get("body", b"")
                    if chunk:
                        chunks.append(chunk)
                    if not message.get("more_body", False):
                        break
        except HTTPException as exc:
            await JSONResponse({"detail": exc.detail}, status_code=exc.status_code)(scope, receive, send)
            return

        body = b"".join(chunks)
        if _exceeds_json_depth(body):
            await JSONResponse(
                {"detail": f"Request JSON nesting exceeds maximum depth of {MAX_JSON_DEPTH}"},
                status_code=400,
            )(scope, receive, send)
            return
        if _SUSPICIOUS_JSON_BYTES.search(body):
            try:
                parsed = json.loads(body)
            except (UnicodeDecodeError, ValueError):
                parsed = None
            detail = _invalid_json_string_detail(parsed, check_surrogates=not path.startswith("/secrets/"))
            if detail is not None:
                await JSONResponse({"detail": detail}, status_code=400)(scope, receive, send)
                return

        sent_body = False

        async def replay_receive() -> "Message":
            nonlocal sent_body
            if not sent_body:
                sent_body = True
                return {"type": "http.request", "body": body, "more_body": False}
            return await receive()

        await self.app(scope, replay_receive, send)
