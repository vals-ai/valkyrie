import hmac
import json
import os
from collections.abc import Iterator
from typing import Any, cast

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

PROBE_CALL_ID = "call_probe_1"
PROBE_ARGUMENTS = '{"value":"ping"}'
TOOL_ARGUMENTS = {"bash": '{"command":"printf ping"}', "read": '{"path":"/etc/hostname"}'}


def _tool_entries(items: object) -> list[dict[str, object]]:
    values = cast(list[object], items) if isinstance(items, list) else []
    return [cast(dict[str, object], item) for item in values if isinstance(item, dict)]


def _tool_output(items: object) -> str | None:
    if not isinstance(items, list):
        return None
    outputs = [
        str(entry.get("output"))
        for entry in (cast(dict[str, object], item) for item in cast(list[object], items) if isinstance(item, dict))
        if entry.get("type") == "function_call_output"
    ]
    return outputs[-1] if outputs else None


def _output(body: dict[str, Any]) -> list[dict[str, Any]]:
    result = _tool_output(body.get("input"))
    tools = body.get("tools")
    names = [str(entry["name"]) for entry in _tool_entries(tools) if entry.get("name")]
    if result is None and names:
        name = "bash" if "bash" in names else names[0]
        return [
            {
                "type": "function_call",
                "id": "fc_probe_1",
                "call_id": PROBE_CALL_ID,
                "name": name,
                "arguments": TOOL_ARGUMENTS.get(name, PROBE_ARGUMENTS),
                "status": "completed",
            }
        ]
    text = "pong" if result is None else f"tool said {result}"
    return [
        {
            "type": "message",
            "id": "msg_probe_1",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}],
        }
    ]


def _event(name: str, payload: dict[str, Any]) -> bytes:
    return f"event: {name}\ndata: {json.dumps({'type': name, **payload})}\n\n".encode()


def _stream(response: dict[str, Any]) -> Iterator[bytes]:
    yield _event("response.created", {"response": {**response, "status": "in_progress", "output": []}})
    for index, item in enumerate(response["output"]):
        if item["type"] == "message":
            part = item["content"][0]
            text = part["text"]
            where = {"output_index": index, "item_id": item["id"], "content_index": 0}
            added = {**item, "status": "in_progress", "content": []}
            yield _event("response.output_item.added", {"output_index": index, "item": added})
            yield _event("response.content_part.added", {**where, "part": {**part, "text": ""}})
            yield _event("response.output_text.delta", {**where, "delta": text})
            yield _event("response.output_text.done", {**where, "text": text})
            yield _event("response.content_part.done", {**where, "part": part})
        else:
            arguments = item["arguments"]
            where = {"output_index": index, "item_id": item["id"]}
            added = {**item, "status": "in_progress", "arguments": ""}
            yield _event("response.output_item.added", {"output_index": index, "item": added})
            yield _event("response.function_call_arguments.delta", {**where, "delta": arguments})
            yield _event("response.function_call_arguments.done", {**where, "arguments": arguments})
        yield _event("response.output_item.done", {"output_index": index, "item": item})
    yield _event("response.completed", {"response": response})


def create_mock_app(api_key: str, models: set[str]) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.state.requests = []

    async def responses(request: Request) -> Response:
        authorization = request.headers.get("Authorization", "")
        if not hmac.compare_digest(authorization, f"Bearer {api_key}"):
            return JSONResponse(
                status_code=401, content={"error": {"type": "invalid_request_error", "message": "Invalid API key"}}
            )
        body = await request.json()
        app.state.requests.append(body)
        if body.get("model") not in models:
            return JSONResponse(
                status_code=404, content={"error": {"type": "invalid_request_error", "message": "Unknown model"}}
            )
        output = _output(body)
        response = {
            "id": f"resp_probe_{len(app.state.requests)}",
            "object": "response",
            "created_at": 0,
            "status": "completed",
            "model": body["model"],
            "output": output,
            "usage": {"input_tokens": 10, "output_tokens": 5, "total_tokens": 15},
        }
        if body.get("stream") is True:
            return StreamingResponse(_stream(response), media_type="text/event-stream")
        return JSONResponse(response)

    app.add_api_route(
        "/v1/responses",
        responses,
        methods=["POST"],
        description="Return a fixed Responses API reply that calls `bash` or the first tool once and then answers.",
    )
    return app


def main() -> None:
    uvicorn.run(
        create_mock_app(os.environ["MOCK_API_KEY"], set(os.environ["MOCK_MODELS"].split(","))),
        host="0.0.0.0",
        port=int(os.environ.get("MOCK_PORT", "8443")),
        access_log=False,
    )


if __name__ == "__main__":
    main()
