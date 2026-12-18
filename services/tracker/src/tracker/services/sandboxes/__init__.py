import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Mapping
from typing import cast
from uuid import UUID

import sentry_sdk
from benchmark_service import (
    Sandbox,
    SandboxNotFoundError,
    SandboxProvider,
    SandboxQuery,
)
from benchmark_service.sandbox.daytona import DaytonaSandboxProvider
from benchmark_service.sandbox.daytona_v2 import DaytonaV2SandboxProvider
from daytona.v0 import SandboxState as DaytonaSandboxState
from sqlmodel import Session

from tracker.database.models import (
    Benchmark,
    Org,
)
from tracker.database.session import database_call, engine
from tracker.logging import get_logger
from tracker.repositories.cost import CostRepository
from tracker.runtime.services import RuntimeServices
from tracker.sandbox import MODAL_ATTEMPT_TAG, delete_sandbox, terminate_daytona_v2_sandbox

logger = get_logger(__name__)


class ForceStopError(Exception):
    pass


class SandboxNotObserved(ForceStopError):
    pass


FORCE_STOP_DELETE_ATTEMPTS = 3


FORCE_STOP_RETRY_DELAY_S = 1.0


async def stop_sandbox(sandbox: Sandbox, provider: SandboxProvider, org: Org, *, strict: bool = False) -> None:
    await _stop_sandbox(
        sandbox.id,
        sandbox.name,
        sandbox.labels or {},
        org,
        lambda: delete_sandbox(sandbox, provider, initiated_by="force_stop", org_id=str(org.id)),
        strict=strict,
    )


async def _stop_sandbox(
    sandbox_id: str,
    sandbox_name: str,
    labels: Mapping[str, str],
    org: Org,
    delete: Callable[[], Awaitable[bool]],
    *,
    strict: bool,
) -> None:
    error: Exception | None = None
    for attempt in range(FORCE_STOP_DELETE_ATTEMPTS):
        if attempt:
            await asyncio.sleep(FORCE_STOP_RETRY_DELAY_S * 2 ** (attempt - 1))
        try:
            if await delete():
                return
            error = None
        except Exception as exc:
            error = exc
    logger.error(
        "Force stop could not delete sandbox %s after %d attempts",
        sandbox_name,
        FORCE_STOP_DELETE_ATTEMPTS,
        exc_info=error,
    )
    with sentry_sdk.new_scope() as scope:
        scope.fingerprint = ["force-stop-sandbox-delete-failed"]
        scope.set_tag("sandbox_id", sandbox_id)
        scope.set_tag("benchmark_id", labels.get("Id"))
        scope.set_tag("task_id", labels.get("Task"))
        scope.set_tag("org_id", str(org.id))
        sentry_sdk.capture_message(f"Force stop could not delete sandbox {sandbox_id}", level="error")
    if strict:
        raise ForceStopError("Unable to send force-stop signal")


def stop_labels(
    benchmark_row: Benchmark, task_ids: list[str] | None, attempts: Mapping[str, str] | None = None
) -> list[dict[str, str]]:
    labels = {"Benchmark": benchmark_row.name, "Id": str(benchmark_row.id)}
    if attempts is not None:
        return [{**labels, "Task": task_id, MODAL_ATTEMPT_TAG: attempt_id} for task_id, attempt_id in attempts.items()]
    return [{**labels, "Task": task_id} for task_id in task_ids] if task_ids else [labels]


async def sandbox_generator(
    benchmark_row: Benchmark,
    provider: SandboxProvider,
    task_ids: list[str] | None = None,
    *,
    attempts: Mapping[str, str] | None = None,
) -> AsyncGenerator[Sandbox, None]:
    seen_sandbox_ids: set[str] = set()
    for labels in stop_labels(benchmark_row, task_ids, attempts):
        async for sandbox in provider.list_sandboxes(SandboxQuery(labels=labels)):
            if sandbox.id in seen_sandbox_ids:
                continue
            seen_sandbox_ids.add(sandbox.id)
            yield sandbox


async def capture_stop_sandboxes(
    benchmark_row: Benchmark,
    runtime: RuntimeServices,
    task_ids: list[str],
    *,
    strict: bool = False,
) -> list[Sandbox]:

    async def capture() -> list[Sandbox]:
        async with (await runtime.get_sandbox_provider_config()).create_provider() as provider:
            return [sandbox async for sandbox in sandbox_generator(benchmark_row, provider, task_ids=task_ids)]

    try:
        return await asyncio.wait_for(capture(), timeout=15)
    except Exception:
        logger.exception("Unable to capture force-stop targets for benchmark %s", benchmark_row.id)
        if strict:
            raise ForceStopError("Unable to capture force-stop targets") from None
        return []


RECORDED_SANDBOX_LOOKUPS = 16


def recorded_sandbox_ids(
    benchmark_id: UUID, provider_type: str, attempt_ids: Collection[str] | None = None
) -> list[str]:
    with Session(engine) as session:
        return CostRepository(session).sandbox_ids(benchmark_id, provider_type, attempt_ids=attempt_ids)


async def cleanup_stopped_attempts(
    benchmark_row: Benchmark,
    runtime: RuntimeServices,
    org: Org,
    sandbox_ids: set[str],
    attempt_ids: set[str],
) -> None:
    config = await runtime.get_sandbox_provider_config()
    async with config.create_provider() as provider:
        sandboxes = [
            sandbox
            async for sandbox in sandbox_generator(benchmark_row, provider)
            if sandbox.id in sandbox_ids or (sandbox.labels or {}).get(MODAL_ATTEMPT_TAG) in attempt_ids
        ]
        sandbox_ids = sandbox_ids | set(
            await database_call(lambda: recorded_sandbox_ids(benchmark_row.id, config.type, attempt_ids))
        )
        sandboxes += await lookup_sandboxes(
            benchmark_row.id, provider, sandbox_ids - {sandbox.id for sandbox in sandboxes}, strict=True
        )
    await force_stop_sandboxes(
        benchmark_row,
        runtime,
        org,
        sandboxes=sandboxes,
        strict=True,
    )


async def lookup_sandboxes(
    benchmark_id: UUID,
    provider: SandboxProvider,
    ids: set[str],
    *,
    strict: bool = False,
) -> list[Sandbox]:
    lookups = asyncio.Semaphore(RECORDED_SANDBOX_LOOKUPS)

    async def lookup(sandbox_id: str) -> Sandbox | None:
        async with lookups:
            try:
                return await provider.get_sandbox(sandbox_id)
            except SandboxNotFoundError:
                return None
            except Exception:
                if strict:
                    raise
                logger.exception("Force stop could not look up recorded sandbox %s", sandbox_id)
                with sentry_sdk.new_scope() as scope:
                    scope.fingerprint = ["force-stop-sandbox-lookup-failed"]
                    scope.set_tag("sandbox_id", sandbox_id)
                    scope.set_tag("benchmark_id", str(benchmark_id))
                    sentry_sdk.capture_message(f"Force stop could not look up sandbox {sandbox_id}", level="error")
                return None

    found = await asyncio.gather(*(lookup(i) for i in ids))
    return [sandbox for sandbox in found if sandbox is not None]


async def confirm_sandbox_stopped(sandbox: Sandbox, provider: SandboxProvider, provider_type: str) -> None:
    for attempt in range(FORCE_STOP_DELETE_ATTEMPTS):
        if attempt:
            await asyncio.sleep(FORCE_STOP_RETRY_DELAY_S * 2 ** (attempt - 1))
        try:
            current = await provider.get_sandbox(sandbox.id)
        except SandboxNotFoundError:
            return
        if provider_type == "daytona":
            stopped = current.state in (
                DaytonaSandboxState.STOPPED.value,
                DaytonaSandboxState.DESTROYED.value,
                str(DaytonaSandboxState.STOPPED),
                str(DaytonaSandboxState.DESTROYED),
            )
        else:
            stopped = current.has_ended
        if stopped:
            return
    raise ForceStopError("Sandbox is still live")


async def confirm_task_sandboxes_stopped(benchmark_row: Benchmark, runtime: RuntimeServices, task_id: str) -> None:
    try:
        config = await runtime.get_sandbox_provider_config()
        async with config.create_provider() as provider:
            query = SandboxQuery(labels={"Id": str(benchmark_row.id), "Task": task_id})
            if isinstance(provider, DaytonaSandboxProvider | DaytonaV2SandboxProvider):
                if await provider.has_unfinished_sandboxes(query):
                    raise ForceStopError("Task sandbox teardown is not confirmed")
                return
            async for sandbox in provider.list_sandboxes(query):
                await confirm_sandbox_stopped(sandbox, provider, config.type)
    except ForceStopError:
        raise
    except Exception:
        logger.exception("Unable to confirm sandboxes stopped for benchmark %s task %s", benchmark_row.id, task_id)
        raise ForceStopError("Unable to confirm task sandboxes stopped") from None


async def recorded_sandboxes(
    benchmark_id: UUID,
    provider_type: str,
    provider: SandboxProvider,
    seen: set[str],
    *,
    attempt_ids: Collection[str] | None,
) -> list[Sandbox]:
    ids = set(await database_call(lambda: recorded_sandbox_ids(benchmark_id, provider_type, attempt_ids)))
    if attempt_ids is not None and not ids and not seen:
        raise SandboxNotObserved("Sandbox creation or termination is not confirmed")
    return await lookup_sandboxes(
        benchmark_id,
        provider,
        ids - seen,
        strict=attempt_ids is not None,
    )


async def _terminate_daytona_v2_sandboxes(
    benchmark_row: Benchmark,
    provider: DaytonaV2SandboxProvider,
    org: Org,
    attempts: Mapping[str, str],
    sandboxes: list[Sandbox] | None,
) -> None:
    recorded = set()
    if sandboxes is None:
        sandboxes = [sandbox async for sandbox in sandbox_generator(benchmark_row, provider, attempts=attempts)]
        recorded = set(
            await database_call(lambda: recorded_sandbox_ids(benchmark_row.id, "daytona_v2", list(attempts.values())))
        )
        if not recorded and not sandboxes:
            raise SandboxNotObserved("Sandbox creation or termination is not confirmed")

    listed = {sandbox.id: sandbox for sandbox in sandboxes}
    attempt_labels = {"Benchmark": benchmark_row.name, "Id": str(benchmark_row.id)}
    if len(attempts) == 1:
        attempt_labels["Task"] = next(iter(attempts))
    lookups = asyncio.Semaphore(RECORDED_SANDBOX_LOOKUPS)

    async def terminate(sandbox_id: str) -> None:
        sandbox = listed.get(sandbox_id)
        name = sandbox.name if sandbox is not None else sandbox_id
        labels = (sandbox.labels or {}) if sandbox is not None else attempt_labels
        async with lookups:
            await _stop_sandbox(
                sandbox_id,
                name,
                labels,
                org,
                lambda: terminate_daytona_v2_sandbox(provider, sandbox_id, name, labels, str(org.id)),
                strict=True,
            )

    results = await asyncio.gather(
        *(terminate(sandbox_id) for sandbox_id in recorded | listed.keys()),
        return_exceptions=True,
    )
    if any(isinstance(result, BaseException) for result in results):
        raise ForceStopError("Unable to send force-stop signals")


async def force_stop_sandboxes(
    benchmark_row: Benchmark,
    runtime: RuntimeServices,
    org: Org,
    task_ids: list[str] | None = None,
    *,
    sandboxes: list[Sandbox] | None = None,
    strict: bool = False,
    attempts: Mapping[str, str] | None = None,
    legacy_inventory: tuple[set[str], set[str]] | None = None,
) -> None:
    try:
        config = await runtime.get_sandbox_provider_config()
        async with config.create_provider() as provider:
            if strict and attempts is not None and config.type == "daytona_v2":
                await _terminate_daytona_v2_sandboxes(
                    benchmark_row, cast(DaytonaV2SandboxProvider, provider), org, attempts, sandboxes
                )
                return
            if sandboxes is None:
                if attempts is None and legacy_inventory is None:
                    for labels in stop_labels(benchmark_row, task_ids):
                        try:
                            await provider.delete_sandboxes(labels)
                        except Exception:
                            logger.exception("Force stop label delete failed for benchmark %s", benchmark_row.id)
                sandboxes = []
                try:
                    async for sandbox in sandbox_generator(
                        benchmark_row, provider, task_ids=task_ids, attempts=attempts
                    ):
                        sandboxes.append(sandbox)
                except Exception:
                    if task_ids or attempts is not None:
                        raise
                    logger.exception("Force stop could not list sandboxes for benchmark %s", benchmark_row.id)
                    with sentry_sdk.new_scope() as scope:
                        scope.fingerprint = ["force-stop-sandbox-list-failed"]
                        scope.set_tag("benchmark_id", str(benchmark_row.id))
                        scope.set_tag("provider", config.type)
                        sentry_sdk.capture_message(
                            f"Force stop could not list sandboxes for benchmark {benchmark_row.id}", level="error"
                        )
                if legacy_inventory is not None:
                    ids, attempt_ids = legacy_inventory
                    sandboxes = [
                        sandbox
                        for sandbox in sandboxes
                        if sandbox.id in ids or (sandbox.labels or {}).get(MODAL_ATTEMPT_TAG) in attempt_ids
                    ]
                    sandboxes += await lookup_sandboxes(benchmark_row.id, provider, ids - {s.id for s in sandboxes})
                elif not task_ids or attempts is not None:
                    sandboxes += await recorded_sandboxes(
                        benchmark_row.id,
                        config.type,
                        provider,
                        {s.id for s in sandboxes},
                        attempt_ids=list(attempts.values()) if attempts is not None else None,
                    )
            if strict:
                results = await asyncio.gather(
                    *(stop_sandbox(sandbox, provider, org, strict=True) for sandbox in sandboxes),
                    return_exceptions=True,
                )
                if any(isinstance(result, BaseException) for result in results):
                    raise ForceStopError("Unable to send force-stop signals")
                if attempts is not None:
                    await asyncio.gather(
                        *(confirm_sandbox_stopped(sandbox, provider, config.type) for sandbox in sandboxes)
                    )
            else:
                await asyncio.gather(*(stop_sandbox(sandbox, provider, org) for sandbox in sandboxes))
    except SandboxNotObserved:
        raise
    except Exception:
        logger.exception("Unable to send force-stop signals for benchmark %s", benchmark_row.id)
        if strict:
            raise ForceStopError("Unable to send force-stop signals") from None
