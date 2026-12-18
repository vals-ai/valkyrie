"""Run groups: launch runs together, read their rollups, and act on all of their runs."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from valkyrie.sdk.models import (
    BenchmarkStatus,
    LaunchBenchmark,
    LongRunningTasksResponse,
    NewRunGroupRequest,
    RunGroupActionResponse,
    RunGroupDetailResponse,
    RunGroupErrorsResponse,
    RunGroupLaunchRequest,
    RunGroupLaunchResponse,
    RunGroupResponse,
    RunGroupsResponse,
    StartBenchmarkRequest,
)
from valkyrie.sdk.resources.runs import start_exclude

if TYPE_CHECKING:
    from valkyrie.sdk.client import ValkyrieClient


def _launch(
    run: StartBenchmarkRequest,
    models: Sequence[str],
    benchmarks: Sequence[LaunchBenchmark],
    repeats: int,
    launch_id: UUID | None,
) -> dict[str, Any]:
    return {
        "launch_id": launch_id or uuid4(),
        "run": run.model_copy(update={"admission_id": None}),
        "models": list(models),
        "benchmarks": list(benchmarks),
        "repeats": repeats,
    }


def _body(request: RunGroupLaunchRequest) -> dict[str, Any]:
    return request.model_dump(mode="json", exclude={"run": start_exclude(request.run)}, exclude_none=True)


class GroupsResource:
    """Async operations for run groups."""

    def __init__(self, client: ValkyrieClient) -> None:
        self._sdk = client

    async def create(
        self,
        name: str,
        run: StartBenchmarkRequest,
        *,
        models: Sequence[str] = (),
        benchmarks: Sequence[LaunchBenchmark] = (),
        repeats: int = 1,
        launch_id: UUID | None = None,
    ) -> RunGroupLaunchResponse:
        """Create a run group named ``name`` and start ``run`` ``repeats`` times for each benchmark and model.

        Each run reports whether it started, already existed, or failed. Sending the same ``launch_id`` again
        starts only the runs that are still missing.
        """
        request = NewRunGroupRequest(name=name, **_launch(run, models, benchmarks, repeats, launch_id))
        return await self._sdk.request_model("POST", "/run-groups", RunGroupLaunchResponse, json=_body(request))

    async def add(
        self,
        group_id: UUID,
        run: StartBenchmarkRequest,
        *,
        models: Sequence[str] = (),
        benchmarks: Sequence[LaunchBenchmark] = (),
        repeats: int = 1,
        launch_id: UUID | None = None,
    ) -> RunGroupLaunchResponse:
        """Start another launch of runs in an existing group, with the same outcomes and replay as `create()`."""
        request = RunGroupLaunchRequest(**_launch(run, models, benchmarks, repeats, launch_id))
        return await self._sdk.request_model(
            "POST", f"/run-groups/{group_id}/runs", RunGroupLaunchResponse, json=_body(request)
        )

    async def list(
        self,
        *,
        project: str | None = None,
        name: str | None = None,
        created_by: str | None = None,
        status: Sequence[BenchmarkStatus] = (),
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        include_archived: bool = False,
        archived: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> RunGroupsResponse:
        """List run groups newest first with run counts by status. ``name`` matches part of a group name."""
        params = {
            "project": project,
            "name": name,
            "created_by": created_by,
            "status": [item.value for item in status] or None,
            "created_after": created_after.isoformat() if created_after else None,
            "created_before": created_before.isoformat() if created_before else None,
            "include_archived": include_archived or None,
            "archived": archived or None,
            "limit": limit,
            "offset": offset,
        }
        return await self._sdk.request_model(
            "GET",
            "/run-groups",
            RunGroupsResponse,
            params={key: value for key, value in params.items() if value is not None},
        )

    async def fetch(self, group_id: UUID) -> RunGroupDetailResponse:
        """Fetch a run group with each variant's trials, score mean and standard error, and cost."""
        return await self._sdk.request_model("GET", f"/run-groups/{group_id}", RunGroupDetailResponse)

    async def errors(self, group_id: UUID, *, limit: int = 50) -> RunGroupErrorsResponse:
        """List a group's task errors grouped by signature, most frequent first."""
        return await self._sdk.request_model(
            "GET", f"/run-groups/{group_id}/errors", RunGroupErrorsResponse, params={"limit": limit}
        )

    async def long_running(self, group_id: UUID, *, limit: int = 50) -> LongRunningTasksResponse:
        """List a group's active tasks whose current phase is past its benchmark's usual p90 duration."""
        return await self._sdk.request_model(
            "GET", f"/run-groups/{group_id}/long-running", LongRunningTasksResponse, params={"limit": limit}
        )

    async def stop(self, group_id: UUID, *, force: bool = False) -> RunGroupActionResponse:
        """Stop every in-progress run in a group and return each run's result."""
        return await self._sdk.request_model(
            "POST", f"/run-groups/{group_id}/stop", RunGroupActionResponse, params={"force": force}
        )

    async def retry(self, group_id: UUID) -> RunGroupActionResponse:
        """Retry the errored tasks of every errored or finished run in a group and return each run's result."""
        return await self._sdk.request_model("POST", f"/run-groups/{group_id}/retry", RunGroupActionResponse)

    async def resume(self, group_id: UUID) -> RunGroupActionResponse:
        """Resume every stopped run in a group and return each run's result."""
        return await self._sdk.request_model("POST", f"/run-groups/{group_id}/resume", RunGroupActionResponse)

    async def archive(self, group_id: UUID) -> RunGroupResponse:
        """Archive a group so it is hidden from lists and takes no new launches."""
        return await self._sdk.request_model("POST", f"/run-groups/{group_id}/archive", RunGroupResponse)

    async def restore(self, group_id: UUID) -> RunGroupResponse:
        """Restore an archived group so it shows in lists and takes new launches again."""
        return await self._sdk.request_model("POST", f"/run-groups/{group_id}/restore", RunGroupResponse)
