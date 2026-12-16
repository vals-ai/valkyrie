from datetime import UTC, datetime
from math import sqrt
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query

from tracker.audit import audited
from tracker.auth.identity import get_current_org
from tracker.database.session import database_call
from tracker.database.models import Org, RunGroup
from tracker.domain import BenchmarkStatus
from tracker.repositories.project import ProjectRepositoryDependency
from tracker.repositories.run_group import (
    GroupFilters,
    GroupRollup,
    RunGroupRepository,
    RunGroupRepositoryDependency,
    VariantRollup,
    group_status,
)
from tracker.services.costs import model_spend_by_run
from tracker.services.run_groups import long_running_tasks
from tracker.types import (
    ErrorMessage,
    LongRunningTasksResponse,
    Order,
    RunGroupDetailResponse,
    RunGroupError,
    RunGroupErrorsResponse,
    RunGroupResponse,
    RunGroupsResponse,
    RunVariantResponse,
    RunVariantRun,
)

router = APIRouter(prefix="/run-groups")

RUN_GROUP_NOT_FOUND: dict[int | str, dict[str, Any]] = {
    404: {"model": ErrorMessage, "description": "The organization has no run group with this ID."}
}


def find_group(groups: RunGroupRepository, org_id: UUID, group_id: UUID) -> RunGroup:
    group = groups.get(org_id, group_id)
    if group is None:
        raise HTTPException(status_code=404, detail=f"Run group {group_id} was not found")
    return group


def model_cost(run_ids: list[UUID], model_spend: dict[UUID, float] | None) -> float:
    return sum(model_spend.get(run_id, 0.0) for run_id in run_ids) if model_spend else 0.0


async def run_model_spend(groups: RunGroupRepository, run_ids: list[UUID]) -> dict[UUID, float] | None:
    await database_call(groups.end_transaction)
    return await model_spend_by_run(run_ids)


def group_response(group: RunGroup, rollup: GroupRollup, model_spend: dict[UUID, float] | None) -> RunGroupResponse:
    return RunGroupResponse(
        id=group.id,
        name=group.name,
        project_id=group.project_id,
        created_by_email=group.created_by_email,
        created_at=group.created_at,
        archived_at=group.archived_at,
        status=group_status(rollup.status_counts),
        run_count=sum(rollup.status_counts.values()),
        variant_count=rollup.variant_count,
        status_counts=rollup.status_counts,
        cost_usd=rollup.cost_usd + model_cost(rollup.run_ids, model_spend),
        model_spend_available=model_spend is not None,
        benchmarks=rollup.benchmarks,
        models=rollup.models,
    )


async def summarize_group(
    groups: RunGroupRepository, group: RunGroup, *, include_model_spend: bool = True
) -> RunGroupResponse:
    rollup = await database_call(lambda: groups.rollups([group.id])[group.id])
    model_spend = await run_model_spend(groups, rollup.run_ids) if include_model_spend else None
    return group_response(group, rollup, model_spend)


def _stderr(rollup: VariantRollup) -> float | None:
    count = rollup.scored_trials
    if count < 2:
        return None
    variance = (rollup.score_square_sum - rollup.score_sum**2 / count) / (count - 1)
    return sqrt(max(variance, 0.0) / count)


@router.get(
    "",
    description="List the organization's run groups by creation time, newest first by default, with run counts by status.",
)
async def list_run_groups(
    groups: RunGroupRepositoryDependency,
    projects: ProjectRepositoryDependency,
    project: str | None = Query(default=None),
    name: str | None = Query(default=None),
    created_by: str | None = Query(default=None),
    status: list[BenchmarkStatus] | None = Query(default=None),
    created_after: datetime | None = Query(default=None),
    created_before: datetime | None = Query(default=None),
    include_archived: bool = Query(default=False),
    archived: bool = Query(default=False, description="List only archived groups."),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0, le=2**63 - 1),
    order_by: Order = Query(default=Order.DESC, description="Sort direction by creation time."),
    include_model_spend: bool = Query(
        default=True,
        description="Whether `cost_usd` includes model spend. False skips that lookup and returns resource costs only.",
    ),
    org: Org = Depends(get_current_org),
) -> RunGroupsResponse:
    project_id = await database_call(lambda: projects.resolve(org.id, project).id) if project is not None else None
    filters = GroupFilters(
        project_id=project_id,
        name=name,
        created_by=created_by,
        statuses=status or (),
        created_after=created_after,
        created_before=created_before,
        include_archived=include_archived,
        archived=archived,
        order=order_by,
    )
    rows, total = await database_call(lambda: groups.page(org.id, filters, limit=limit, offset=offset))
    rollups = await database_call(lambda: groups.rollups([group.id for group in rows]))
    run_ids = [run_id for rollup in rollups.values() for run_id in rollup.run_ids]
    model_spend = await run_model_spend(groups, run_ids) if include_model_spend else None
    return RunGroupsResponse(
        groups=[group_response(group, rollups[group.id], model_spend) for group in rows], total_count=total
    )


@router.get(
    "/{group_id}",
    description="Return a run group with each variant's trials, score mean and standard error, status counts and cost.",
    responses=RUN_GROUP_NOT_FOUND,
)
async def fetch_run_group(
    group_id: UUID,
    groups: RunGroupRepositoryDependency,
    include_model_spend: bool = Query(
        default=True,
        description="Whether `cost_usd` includes model spend. False skips that lookup and returns resource costs only.",
    ),
    org: Org = Depends(get_current_org),
) -> RunGroupDetailResponse:
    group = await database_call(lambda: find_group(groups, org.id, group_id))
    rollup, variant_rollups, error_count, long_running_count = await database_call(
        lambda: (
            groups.rollups([group_id])[group_id],
            groups.variants(group_id),
            groups.error_count(org.id, group_id),
            groups.long_running_count(org.id, group_id, now=datetime.now(UTC)),
        )
    )
    model_spend = await run_model_spend(groups, rollup.run_ids) if include_model_spend else None
    variants = [
        RunVariantResponse(
            id=variant.id,
            benchmark_name=variant.benchmark_name,
            dataset=variant.dataset,
            dataset_version=variant.dataset_version,
            agent_name=variant.agent_name,
            agent_release_id=variant.agent_release_id,
            model=variant.model,
            settings=variant.settings,
            runs=[RunVariantRun(**run._asdict()) for run in variant_rollup.runs],
            status_counts=variant_rollup.status_counts,
            scored_trials=variant_rollup.scored_trials,
            score_mean=variant_rollup.score_sum / variant_rollup.scored_trials
            if variant_rollup.scored_trials
            else None,
            score_stderr=_stderr(variant_rollup),
            cost_usd=variant_rollup.cost_usd + model_cost([run.id for run in variant_rollup.runs], model_spend),
        )
        for variant, variant_rollup in variant_rollups
    ]
    return RunGroupDetailResponse(
        **group_response(group, rollup, model_spend).model_dump(),
        variants=variants,
        error_count=error_count,
        long_running_count=long_running_count,
    )


@router.get(
    "/{group_id}/errors",
    description="List a run group's task errors grouped by signature, most frequent first.",
    responses=RUN_GROUP_NOT_FOUND,
)
def list_run_group_errors(
    group_id: UUID,
    groups: RunGroupRepositoryDependency,
    limit: int = Query(default=50, ge=1, le=200),
    org: Org = Depends(get_current_org),
) -> RunGroupErrorsResponse:
    find_group(groups, org.id, group_id)
    return RunGroupErrorsResponse(
        errors=[RunGroupError(**row._asdict()) for row in groups.error_signatures(group_id, limit=limit)]
    )


@router.get(
    "/{group_id}/long-running",
    description="List a run group's active tasks whose current phase has run past its benchmark's usual p90 duration.",
    responses=RUN_GROUP_NOT_FOUND,
)
def list_long_running_tasks(
    group_id: UUID,
    groups: RunGroupRepositoryDependency,
    limit: int = Query(default=50, ge=1, le=200),
    org: Org = Depends(get_current_org),
) -> LongRunningTasksResponse:
    find_group(groups, org.id, group_id)
    return LongRunningTasksResponse(tasks=long_running_tasks(groups, org.id, group_id, limit=limit))


@router.post(
    "/{group_id}/archive",
    description="Archive a run group by its ID. An archived group is hidden from lists and takes no new launches.",
    responses=RUN_GROUP_NOT_FOUND,
    dependencies=[audited("run_group.archive")],
)
async def archive_run_group(
    group_id: UUID, groups: RunGroupRepositoryDependency, org: Org = Depends(get_current_org)
) -> RunGroupResponse:
    return await summarize_group(
        groups, await database_call(lambda: groups.archive(find_group(groups, org.id, group_id)))
    )


@router.post(
    "/{group_id}/restore",
    description="Restore an archived run group by its ID. It shows in lists again and takes new launches.",
    responses=RUN_GROUP_NOT_FOUND,
    dependencies=[audited("run_group.restore")],
)
async def restore_run_group(
    group_id: UUID, groups: RunGroupRepositoryDependency, org: Org = Depends(get_current_org)
) -> RunGroupResponse:
    return await summarize_group(
        groups, await database_call(lambda: groups.restore(find_group(groups, org.id, group_id)))
    )
