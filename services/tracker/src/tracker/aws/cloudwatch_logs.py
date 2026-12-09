from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections import deque
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from datetime import datetime, timezone
from functools import wraps
from math import floor
from typing import Any, ParamSpec, TypeVar, cast
from urllib.parse import quote

import logfire
from botocore.exceptions import BotoCoreError, ClientError

from tracker.aws.clients import AWSClientProvider
from tracker.aws.runtime import AWSResources
from tracker.exceptions import CloudWatchError
from tracker.runtime.logs import (
    TASK_LOG_LINE_FIELDS,
    BenchmarkLogLocations,
    BenchmarkLogSink,
    LogEvent,
    LogPage,
    LogProvider,
    LogProviderError,
    RunLogReference,
    TaskLogLine,
    TaskLogReference,
    task_log_stream_name,
)

_created_streams: set[str] = set()
_FOLLOW_DEDUPLICATION_WINDOW = 10_000
_MAX_BATCH_EVENTS = 10_000
_MAX_BATCH_BYTES = 1_000_000
_EVENT_OVERHEAD_BYTES = 26
_P = ParamSpec("_P")
_R = TypeVar("_R")


_MAX_FILTER_REQUESTS_PER_PAGE = 10
_LITERAL_FILTER_TERM = re.compile(r'[^"\\\x00-\x1f]{1,1022}')


def benchmark_log_group_name(log_group: str, benchmark_id: str) -> str:
    return f"{log_group}/{benchmark_id}"


def _legacy_task_log_stream_name(task_id: str, started_at: datetime) -> str:
    if started_at.utcoffset() is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    return f"{re.sub(r'[:*]', '_', task_id)}_{int(started_at.timestamp() * 1_000_000):x}"


def _stream_names(task_id: str, started_at: datetime) -> tuple[str, str]:
    return task_log_stream_name(task_id, started_at), _legacy_task_log_stream_name(task_id, started_at)


def _task_log_stream_names(reference: TaskLogReference) -> list[str]:
    if reference.strict_attempt:
        return [task_log_stream_name(reference.task_id, reference.started_at)]
    names = list(dict.fromkeys(_stream_names(reference.task_id, reference.started_at)))
    if reference.siblings is None:
        return names[:1]

    sibling_names = {
        name for sibling in reference.siblings for name in _stream_names(sibling.task_id, sibling.started_at)
    }
    names = [name for name in names if name not in sibling_names]
    if not names:
        raise LogProviderError("Task log stream is ambiguous")
    return names


def handle_cloudwatch_error(message: str) -> Callable[[Callable[_P, _R]], Callable[_P, _R]]:
    def decorator(func: Callable[_P, _R]) -> Callable[_P, _R]:
        @wraps(func)
        def wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            try:
                return func(*args, **kwargs)
            except (ClientError, BotoCoreError) as error:
                raise CloudWatchError(f"{message}: {error}") from error

        return wrapper

    return decorator


class CloudWatchBenchmarkLogLocations(BenchmarkLogLocations):
    def __init__(self, resources: AWSResources) -> None:
        self._resources = resources

    def benchmark_location(self, benchmark_id: str) -> str:
        return self._location(benchmark_id)

    def task_location(self, benchmark_id: str, task_stream_id: str) -> str:
        return self._location(benchmark_id, task_stream_id)

    def _location(self, benchmark_id: str, task_stream_id: str | None = None) -> str:
        safe_region = quote(self._resources.region, safe="-")
        safe_log_group = quote(self._resources.log_group, safe="-_")
        safe_benchmark_id = quote(benchmark_id, safe="-_")
        base = f"https://{safe_region}.console.aws.amazon.com/cloudwatch/home?region={safe_region}"
        encoded_log_group = f"{safe_log_group}$252F{safe_benchmark_id}"
        if task_stream_id:
            safe_task_id = quote(task_stream_id, safe="-_.")
            return f"{base}#logsV2:log-groups/log-group/{encoded_log_group}/log-events/{safe_task_id}"
        return f"{base}#logsV2:log-groups/log-group/{encoded_log_group}"


class CloudWatchBenchmarkLogSink(BenchmarkLogSink):
    def __init__(self, clients: AWSClientProvider, log_group: str) -> None:
        self._clients = clients
        self._log_group = log_group

    @logfire.instrument("create_log_group", extract_args=("benchmark_id",))
    async def create_benchmark(self, benchmark_id: str, *, retention_days: int) -> None:
        log_group_name = benchmark_log_group_name(self._log_group, benchmark_id)
        try:
            async with self._clients.cloudwatch_logs_async_client() as client:
                try:
                    await client.create_log_group(logGroupName=log_group_name)
                except ClientError as error:
                    if error.response.get("Error", {}).get("Code") != "ResourceAlreadyExistsException":
                        raise
                await client.put_retention_policy(logGroupName=log_group_name, retentionInDays=retention_days)
        except (ClientError, BotoCoreError) as error:
            raise CloudWatchError(f"Failed to create log group: {error}") from error

    @handle_cloudwatch_error(message="Failed to create cloudwatch stream")
    def write(self, stream_key: str, lines: Sequence[TaskLogLine]) -> None:
        if not lines:
            return

        benchmark_id, stream_name = stream_key.split(":", 1)
        if not benchmark_id or not stream_name:
            raise CloudWatchError(f"Invalid stream key '{stream_key}', expected format 'benchmark_id:stream_name'")

        client = self._clients.cloudwatch_logs_client()
        log_group_name = benchmark_log_group_name(self._log_group, benchmark_id)

        if stream_key not in _created_streams:
            try:
                client.create_log_stream(logGroupName=log_group_name, logStreamName=stream_name)  # pyright: ignore[reportUnknownMemberType]
            except ClientError as error:
                if error.response.get("Error", {}).get("Code") != "ResourceAlreadyExistsException":
                    raise
            except BotoCoreError as error:
                raise CloudWatchError(f"Failed to create log stream '{stream_name}': {error}") from error
            _created_streams.add(stream_key)

        for batch in _log_event_batches(lines):
            try:
                client.put_log_events(  # pyright: ignore[reportUnknownMemberType]
                    logGroupName=log_group_name,
                    logStreamName=stream_name,
                    logEvents=batch,
                )
            except (ClientError, BotoCoreError) as error:
                raise CloudWatchError(f"Failed to put log event: {error}") from error


def _log_event_batches(lines: Sequence[TaskLogLine]) -> list[list[dict[str, Any]]]:
    batches: list[list[dict[str, Any]]] = [[]]
    batch_bytes = 0
    for line in lines:
        message = json.dumps({"message": line.message, **line.fields}, ensure_ascii=False)
        event_bytes = len(message.encode()) + _EVENT_OVERHEAD_BYTES
        if batches[-1] and (len(batches[-1]) == _MAX_BATCH_EVENTS or batch_bytes + event_bytes > _MAX_BATCH_BYTES):
            batches.append([])
            batch_bytes = 0
        batches[-1].append({"timestamp": int(line.received_at * 1000), "message": message})
        batch_bytes += event_bytes
    return batches


def _event_message(raw_message: str) -> str:
    if not raw_message.startswith("{"):
        return raw_message
    try:
        payload: object = json.loads(raw_message)
    except ValueError:
        return raw_message
    if not isinstance(payload, dict):
        return raw_message
    fields = cast(dict[str, object], payload)
    message = fields.get("message")
    if isinstance(message, str) and set(fields) - {"message"} <= set(TASK_LOG_LINE_FIELDS):
        return message
    return raw_message


class CloudWatchLogProvider(LogProvider):
    def __init__(self, clients: AWSClientProvider, log_group: str) -> None:
        self._clients = clients
        self._log_group = log_group

    async def fetch(
        self,
        reference: RunLogReference | TaskLogReference,
        *,
        query: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        cursor: str | None = None,
        limit: int = 1_000,
    ) -> LogPage:
        task_id = reference.task_id if isinstance(reference, TaskLogReference) else None
        stream_names = _task_log_stream_names(reference) if isinstance(reference, TaskLogReference) else None
        request: dict[str, Any] = {
            "logGroupName": benchmark_log_group_name(self._log_group, str(reference.run_id)),
            "limit": limit,
        }
        if stream_names:
            request["logStreamNames"] = stream_names
        if start_time is not None:
            request["startTime"] = _epoch_milliseconds(start_time)
        if end_time is not None:
            request["endTime"] = _epoch_milliseconds(end_time)
        if cursor is not None:
            request["nextToken"] = cursor
        if query is not None and _LITERAL_FILTER_TERM.fullmatch(query):
            request["filterPattern"] = f'"{query}"'

        response = await self._request("filter_log_events", request)
        if response is None and stream_names and len(stream_names) > 1:
            for stream_name in stream_names:
                response = await self._request("filter_log_events", {**request, "logStreamNames": [stream_name]})
                if response is not None:
                    request = {**request, "logStreamNames": [stream_name]}
                    break
        if response is None:
            return LogPage(events=[], available=False)

        stream_task_ids = None if isinstance(reference, TaskLogReference) else _stream_task_ids(reference)
        requests = 1
        while True:
            events = _parse_events(response.get("events", []), task_id=task_id, stream_task_ids=stream_task_ids)
            if query is not None:
                events = [event for event in events if query in event.message]
            next_cursor = response.get("nextToken")
            if not isinstance(next_cursor, str) or next_cursor == request.get("nextToken"):
                next_cursor = None
            if events or next_cursor is None or requests == _MAX_FILTER_REQUESTS_PER_PAGE:
                break
            request = {**request, "nextToken": next_cursor}
            next_response = await self._request("filter_log_events", request)
            if next_response is None:
                break
            response = next_response
            requests += 1
        events.sort(key=_event_sort_key)
        return LogPage(events=events, next_cursor=next_cursor)

    async def tail_task(self, reference: TaskLogReference, *, limit: int) -> LogPage:
        log_group_name = benchmark_log_group_name(self._log_group, str(reference.run_id))
        for stream_name in _task_log_stream_names(reference):
            request: dict[str, Any] = {
                "logGroupName": log_group_name,
                "logStreamName": stream_name,
                "startFromHead": False,
                "limit": limit,
            }
            response = await self._request("get_log_events", request)
            if response is None:
                continue
            events: list[LogEvent] = []
            while True:
                raw_events = response.get("events", [])
                page = _parse_events(
                    raw_events, task_id=reference.task_id, identity_namespace=response.get("nextForwardToken")
                )
                events = [*page, *events]
                token = response.get("nextBackwardToken")
                if len(events) >= limit or not raw_events or not isinstance(token, str):
                    break
                if token == request.get("nextToken"):
                    break
                request = {**request, "nextToken": token, "limit": limit - len(events)}
                next_response = await self._request("get_log_events", request)
                if next_response is None:
                    break
                response = next_response
            return LogPage(events=sorted(events, key=_event_sort_key)[-limit:])
        return LogPage(events=[], available=False)

    async def stream_task(
        self,
        reference: TaskLogReference,
        *,
        query: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        poll_interval: float = 1.0,
    ) -> AsyncIterator[LogEvent]:
        log_group_name = benchmark_log_group_name(self._log_group, str(reference.run_id))
        stream_names = _task_log_stream_names(reference)
        stream_name = stream_names[0]
        legacy_stream_name = stream_names[1] if len(stream_names) > 1 else None
        cursor: str | None = None
        recent_event_ids: deque[str] = deque()
        seen_event_ids: set[str] = set()

        while True:
            request: dict[str, Any] = {
                "logGroupName": log_group_name,
                "logStreamName": stream_name,
                "startFromHead": True,
                "limit": 10_000,
            }
            if cursor is not None:
                request["nextToken"] = cursor
            elif start_time is not None:
                request["startTime"] = _epoch_milliseconds(start_time)
            if end_time is not None:
                request["endTime"] = _epoch_milliseconds(end_time) + 1

            response = await self._request("get_log_events", request)
            if response is None:
                if reference.strict_attempt:
                    raise LogProviderError("Task log source is unavailable")
                if legacy_stream_name is not None and stream_name != legacy_stream_name:
                    stream_name = legacy_stream_name
                    cursor = None
                    continue
                if end_time is not None and datetime.now(timezone.utc) > end_time:
                    return
                stream_name = stream_names[0]
                cursor = None
                await asyncio.sleep(poll_interval)
                continue

            next_cursor = response.get("nextForwardToken")
            event_namespace = next_cursor if isinstance(next_cursor, str) else cursor
            events = _parse_events(
                response.get("events", []),
                task_id=reference.task_id,
                identity_namespace=event_namespace,
            )
            page_has_events = bool(events)
            if query is not None:
                events = [event for event in events if query in event.message]
            for event in sorted(events, key=_event_sort_key):
                event_id = event.event_id
                if event_id is not None and event_id in seen_event_ids:
                    continue
                if event_id is not None:
                    if len(recent_event_ids) == _FOLLOW_DEDUPLICATION_WINDOW:
                        seen_event_ids.discard(recent_event_ids.popleft())
                    recent_event_ids.append(event_id)
                    seen_event_ids.add(event_id)
                yield event

            stable_cursor = not isinstance(next_cursor, str) or next_cursor == cursor
            if isinstance(next_cursor, str):
                cursor = next_cursor

            if end_time is not None and stable_cursor and datetime.now(timezone.utc) > end_time:
                return
            if stable_cursor or not page_has_events:
                await asyncio.sleep(poll_interval)

    async def _request(self, operation: str, request: dict[str, Any]) -> dict[str, Any] | None:
        try:
            client = await asyncio.to_thread(self._clients.cloudwatch_logs_client)
            return cast(dict[str, Any], await asyncio.to_thread(getattr(client, operation), **request))
        except ClientError as error:
            code = error.response.get("Error", {}).get("Code")
            if code == "ResourceNotFoundException":
                return None
            raise LogProviderError(f"CloudWatch log request failed: {code or 'unknown error'}") from error
        except BotoCoreError as error:
            raise LogProviderError("CloudWatch log request failed") from error


def _epoch_milliseconds(value: datetime) -> int:
    return floor(value.timestamp() * 1_000)


def _parse_events(
    raw_events: object,
    *,
    task_id: str | None = None,
    stream_task_ids: Mapping[str, str | None] | None = None,
    identity_namespace: str | None = None,
) -> list[LogEvent]:
    if not isinstance(raw_events, list):
        raise LogProviderError("CloudWatch returned an invalid events payload")

    events: list[LogEvent] = []
    for index, raw_event in enumerate(cast(list[object], raw_events)):
        if not isinstance(raw_event, Mapping):
            raise LogProviderError("CloudWatch returned an invalid log event")
        event = cast(Mapping[str, object], raw_event)
        timestamp = event.get("timestamp")
        message = event.get("message")
        if not isinstance(timestamp, int) or not isinstance(message, str):
            raise LogProviderError("CloudWatch returned an invalid log event")

        ingestion_timestamp = event.get("ingestionTime")
        ingestion_time = (
            datetime.fromtimestamp(ingestion_timestamp / 1_000, timezone.utc)
            if isinstance(ingestion_timestamp, int)
            else None
        )
        stream_name = event.get("logStreamName")
        resolved_task_id = task_id
        if resolved_task_id is None and isinstance(stream_name, str) and stream_task_ids is not None:
            resolved_task_id = stream_task_ids.get(stream_name)

        event_id = event.get("eventId")
        if not isinstance(event_id, str):
            identity = f"{identity_namespace}:{stream_name}:{timestamp}:{ingestion_timestamp}:{index}:{message}"
            event_id = hashlib.sha256(identity.encode()).hexdigest()

        events.append(
            LogEvent(
                timestamp=datetime.fromtimestamp(timestamp / 1_000, timezone.utc),
                message=_event_message(message),
                task_id=resolved_task_id,
                ingestion_time=ingestion_time,
                event_id=event_id,
            )
        )
    return events


def _stream_task_ids(reference: RunLogReference) -> dict[str, str | None]:
    stream_task_ids: dict[str, str | None] = {}
    for task in reference.tasks:
        for stream_name in _stream_names(task.task_id, task.started_at):
            if stream_name in stream_task_ids and stream_task_ids[stream_name] != task.task_id:
                stream_task_ids[stream_name] = None
            else:
                stream_task_ids[stream_name] = task.task_id
    return stream_task_ids


def _event_sort_key(event: LogEvent) -> tuple[datetime, datetime]:
    return (event.timestamp, event.ingestion_time or event.timestamp)
