import logging
from datetime import datetime

from tracker.exceptions import LambdaError
from tracker.runtime.artifacts import benchmark_prefix
from tracker.runtime.services import RuntimeServices
from tracker.types import FinalViewResponse

logger = logging.getLogger(__name__)

EXPORT_ARTIFACTS = {"vals-format-lambda": "vals_format/vals_format.json"}


async def _written_at(runtime: RuntimeServices, key: str) -> datetime | None:
    if not await runtime.objects.exists(key):
        return None
    return (await runtime.objects.stat(key)).last_modified


async def publish_completion(final_view: FinalViewResponse, runtime: RuntimeServices) -> None:
    lambda_function = final_view.benchmark_arguments.lambda_function
    artifact = EXPORT_ARTIFACTS.get(lambda_function) if lambda_function else None
    if artifact is None:
        await runtime.run_completion_callback(final_view)
        return
    key = f"{benchmark_prefix(str(final_view.benchmark_id))}{artifact}"
    try:
        previous = await _written_at(runtime, key)
    except Exception:
        logger.warning(
            "Run %s could not read its earlier export artifact: %s", final_view.benchmark_id, key, exc_info=True
        )
        previous = None

    async def written_now() -> bool:
        current = await _written_at(runtime, key)
        return current is not None and (previous is None or current != previous)

    try:
        await runtime.run_completion_callback(final_view)
    except LambdaError:
        logger.warning("Run %s export callback failed; rerunning it once", final_view.benchmark_id, exc_info=True)
    else:
        if await written_now():
            return
    await runtime.run_completion_callback(final_view)
    if not await written_now():
        logger.error("Run %s export artifact not written after one rerun: %s", final_view.benchmark_id, key)
