import asyncio
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol, cast

import boto3
import metric_process
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from tracker import config
from tracker.services.datasets.rewards import RewardMap

INVOKE_CONFIG = Config(connect_timeout=5, read_timeout=900, retries={"max_attempts": 0})
THROTTLE_MAX_ATTEMPTS = 5
THROTTLE_BASE_DELAY_SECONDS = 0.5


@dataclass(frozen=True)
class MetricResult:
    metrics: dict[str, float]
    duration: float
    final_score: metric_process.FinalScore | None = None


class MetricRunnerError(Exception):
    pass


METRIC_DETAIL_KEYS = ("status", "scores")


def _context(record: object) -> object:
    if not isinstance(record, dict) or not isinstance(record.get("details"), dict):
        return record
    fields = cast(dict[str, object], record)
    details = cast(dict[str, object], fields["details"])
    context = details.get("metric_context")
    if isinstance(context, dict):
        return {**fields, "details": cast(dict[str, object], context)}
    return {**fields, "details": {key: details[key] for key in METRIC_DETAIL_KEYS if key in details}}


def _metric_result(result: object) -> object:
    if not isinstance(result, dict):
        return result
    projected = cast(dict[str, object], result)
    if "verifier_result" in projected:
        projected = {**projected, "verifier_result": _context(projected["verifier_result"])}
    metadata = projected.get("metadata")
    steps = cast(dict[str, object], metadata).get("steps") if isinstance(metadata, dict) else None
    if isinstance(steps, list):
        projected = {
            **projected,
            "metadata": {
                **cast(dict[str, object], metadata),
                "steps": [_context(step) for step in cast(list[object], steps)],
            },
        }
    return projected


def _event(
    script: str, rewards: Sequence[RewardMap | None], task_results: Mapping[str, object] | None
) -> dict[str, object]:
    try:
        if metric_process.metric_input_format(script) == metric_process.TASK_RESULTS_INPUT:
            if task_results is None:
                raise MetricRunnerError("The metric script requires task results")
            event: dict[str, object] = {
                "contract": metric_process.TASK_RESULTS_CONTRACT,
                "script": script,
                "tasks": [
                    {"task_id": task_id, "result": _metric_result(task_results[task_id])}
                    for task_id in sorted(task_results)
                ],
            }
        else:
            event = {"contract": metric_process.CONTRACT, "script": script, "rewards": list(rewards)}
        if metric_process.metric_output_format(script) == metric_process.FINAL_SCORE_OUTPUT:
            event["contract"] = metric_process.FINAL_SCORE_CONTRACT
        metric_process.input_lines(event)
        if (
            event["contract"] != metric_process.CONTRACT
            and len(json.dumps(event).encode()) > metric_process.MAX_REWARDS_BYTES
        ):
            raise MetricRunnerError(f"The metric request is larger than {metric_process.MAX_REWARDS_BYTES} bytes")
    except metric_process.MetricError as error:
        raise MetricRunnerError(str(error)) from error
    return event


def _result(body: object, script: str) -> MetricResult:
    if not isinstance(body, dict):
        raise MetricRunnerError("The metric runner returned no result object")
    response = cast(dict[str, object], body)
    duration = response.get("duration")
    if type(duration) not in (int, float) or not math.isfinite(cast(float, duration)) or cast(float, duration) < 0:
        raise MetricRunnerError("The metric runner returned an invalid duration")
    try:
        if metric_process.metric_output_format(script) == metric_process.FINAL_SCORE_OUTPUT:
            if set(response) != {"final_score", "duration"}:
                raise MetricRunnerError("The metric runner did not return the declared final score format")
            final_score = metric_process.validate_final_score(response["final_score"])
            return MetricResult(metrics={}, duration=float(cast(float, duration)), final_score=final_score)
        if set(response) != {"metrics", "duration"} or not isinstance(response["metrics"], dict):
            raise MetricRunnerError("The metric runner did not return the declared metrics format")
        metrics = cast(dict[str, float], response["metrics"])
        if not metrics or any(
            type(value) not in (int, float) or not math.isfinite(value) for value in metrics.values()
        ):
            raise MetricRunnerError("The metric runner returned no finite metrics")
        return MetricResult(metrics=metrics, duration=float(cast(float, duration)))
    except metric_process.MetricError as error:
        raise MetricRunnerError(str(error)) from error


class MetricInvoker(Protocol):
    async def invoke(
        self,
        tenant_id: str,
        script: str,
        rewards: Sequence[RewardMap | None],
        *,
        task_results: Mapping[str, object] | None = None,
    ) -> MetricResult: ...


class LambdaMetricInvoker:
    def __init__(self, function_name: str) -> None:
        self._function_name = function_name
        self._client = boto3.client("lambda", region_name=config.AWS_DEPLOYMENT_REGION, config=INVOKE_CONFIG)

    async def invoke(
        self,
        tenant_id: str,
        script: str,
        rewards: Sequence[RewardMap | None],
        *,
        task_results: Mapping[str, object] | None = None,
    ) -> MetricResult:
        payload = json.dumps(_event(script, rewards, task_results)).encode()
        response: dict[str, object] | None = None
        for attempt in range(THROTTLE_MAX_ATTEMPTS):
            try:
                response = await asyncio.to_thread(
                    self._client.invoke, FunctionName=self._function_name, TenantId=tenant_id, Payload=payload
                )
                break
            except ClientError as error:
                error_code = error.response.get("Error", {}).get("Code")
                if error_code == "TooManyRequestsException" and attempt + 1 < THROTTLE_MAX_ATTEMPTS:
                    await asyncio.sleep(THROTTLE_BASE_DELAY_SECONDS * (2**attempt))
                    continue
                raise MetricRunnerError(f"The metric runner could not be invoked: {error}") from error
            except BotoCoreError as error:
                raise MetricRunnerError(f"The metric runner could not be invoked: {error}") from error
        assert response is not None
        try:
            body = cast(object, json.loads(cast(object, response["Payload"]).read()))  # type: ignore[union-attr]
        except (BotoCoreError, ValueError) as error:
            raise MetricRunnerError(f"The metric runner could not be invoked: {error}") from error
        if isinstance(body, dict) and ("FunctionError" in response or "error" in body):
            error_body = cast(dict[str, object], body)
            raise MetricRunnerError(
                str(error_body.get("error") or error_body.get("errorMessage") or "The metric runner failed")
            )
        if "FunctionError" in response:
            raise MetricRunnerError("The metric runner failed")
        return _result(cast(object, body), script)


class LocalMetricInvoker:
    async def invoke(
        self,
        tenant_id: str,
        script: str,
        rewards: Sequence[RewardMap | None],
        *,
        task_results: Mapping[str, object] | None = None,
    ) -> MetricResult:
        event = _event(script, rewards, task_results)
        try:
            result = await asyncio.to_thread(metric_process.run, event)
        except metric_process.MetricError as error:
            raise MetricRunnerError(str(error)) from error
        duration = cast(float, result["duration"])
        if "final_score" in result:
            return MetricResult({}, duration, cast(metric_process.FinalScore, result["final_score"]))
        return MetricResult(cast(dict[str, float], result["metrics"]), duration)
