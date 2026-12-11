from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Request

from tracker.api.builtin import require_mutable
from tracker.auth.identity import RequestIdentity, get_current_org, get_current_starter
from tracker.database.models import BenchmarkDefinition, Org
from tracker.exceptions import BenchmarkNameTakenError, ResourceArchivedError
from tracker.repositories.benchmark_definition import (
    BenchmarkDefinitionRepository,
    BenchmarkDefinitionRepositoryDependency,
)
from tracker.types import (
    ErrorMessage,
    BenchmarkDefinitionResponse,
    BenchmarkDefinitionsResponse,
    ResourceCreateRequest,
    ResourceName,
    ResourceUpdateRequest,
)

router = APIRouter(prefix="/benchmarks")


NOT_FOUND: dict[int | str, dict[str, Any]] = {404: {"description": "The organization has no benchmark with this name"}}
ARCHIVED: dict[int | str, dict[str, Any]] = {
    409: {"model": ErrorMessage, "description": "The benchmark is archived or built-in and read-only."}
}


def _response(repository: BenchmarkDefinitionRepository, row: BenchmarkDefinition) -> BenchmarkDefinitionResponse:
    return BenchmarkDefinitionResponse.from_row(row, repository.active_dataset_counts([row.id]).get(row.id, 0))


def _not_found(name: str) -> HTTPException:
    return HTTPException(status_code=404, detail=f"Benchmark '{name}' not found")


def get_benchmark_definition(
    benchmark: ResourceName,
    repository: BenchmarkDefinitionRepositoryDependency,
    request: Request,
    org: Org = Depends(get_current_org),
) -> BenchmarkDefinition:
    row = repository.get(org.id, benchmark, "share")
    if row is None:
        if getattr(request.state, "install_acceptance", None) is not None:
            raise HTTPException(status_code=403, detail="The acceptance client cannot access this dataset")
        raise _not_found(benchmark)
    return row


BenchmarkDefinitionDependency = Annotated[BenchmarkDefinition, Depends(get_benchmark_definition)]


def get_active_benchmark_definition(benchmark: BenchmarkDefinitionDependency) -> BenchmarkDefinition:
    require_mutable(benchmark)
    if benchmark.archived_at is not None:
        raise HTTPException(status_code=409, detail=str(ResourceArchivedError("Benchmark", benchmark.name)))
    return benchmark


ActiveBenchmarkDefinitionDependency = Annotated[BenchmarkDefinition, Depends(get_active_benchmark_definition)]


@router.post(
    "",
    response_model=BenchmarkDefinitionResponse,
    status_code=201,
    description="Create a benchmark. Its name is unique among the organization's benchmarks, archived ones included.",
    responses={409: {"description": "The organization already has a benchmark with this name"}},
)
def create_benchmark_definition(
    request: ResourceCreateRequest,
    repository: BenchmarkDefinitionRepositoryDependency,
    identity: RequestIdentity = Depends(get_current_starter),
) -> BenchmarkDefinitionResponse:
    try:
        benchmark = repository.create(identity.org.id, request.name, request.description, identity.email)
    except BenchmarkNameTakenError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    return BenchmarkDefinitionResponse.from_row(benchmark, 0)


@router.get(
    "",
    response_model=BenchmarkDefinitionsResponse,
    description="List the organization's benchmarks by name with their active dataset counts, with optional archive and fuzzy search filters.",
)
def list_benchmark_definitions(
    repository: BenchmarkDefinitionRepositoryDependency,
    org: Org = Depends(get_current_org),
    include_archived: bool = False,
    archived: bool | None = None,
    q: str | None = None,
) -> BenchmarkDefinitionsResponse:
    rows = repository.list_all(org.id, include_archived, archived=archived, q=q)
    counts = repository.active_dataset_counts([row.id for row in rows])
    return BenchmarkDefinitionsResponse(
        benchmarks=[BenchmarkDefinitionResponse.from_row(row, counts.get(row.id, 0)) for row in rows]
    )


@router.get(
    "/{benchmark}",
    response_model=BenchmarkDefinitionResponse,
    description="Return one of the organization's benchmarks, archived or not.",
    responses=NOT_FOUND,
)
def get_benchmark_definition_by_name(
    benchmark: BenchmarkDefinitionDependency, repository: BenchmarkDefinitionRepositoryDependency
) -> BenchmarkDefinitionResponse:
    return _response(repository, benchmark)


@router.patch(
    "/{benchmark}",
    response_model=BenchmarkDefinitionResponse,
    description="Change a benchmark's description.",
    responses={**NOT_FOUND, **ARCHIVED},
)
def update_benchmark_definition(
    benchmark: ResourceName,
    request: ResourceUpdateRequest,
    repository: BenchmarkDefinitionRepositoryDependency,
    org: Org = Depends(get_current_org),
) -> BenchmarkDefinitionResponse:
    require_mutable(repository.get(org.id, benchmark, "update"))
    try:
        row = repository.update_description(org.id, benchmark, request.description)
    except ResourceArchivedError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    if row is None:
        raise _not_found(benchmark)
    return _response(repository, row)


@router.delete(
    "/{benchmark}",
    response_model=BenchmarkDefinitionResponse,
    description="Archive a benchmark and all its datasets, and return the benchmark. Their names, versions, and past runs stay readable, and each resource can be restored.",
    responses={**NOT_FOUND, 409: {"model": ErrorMessage, "description": "The benchmark is built-in and read-only."}},
)
def archive_benchmark_definition(
    benchmark: ResourceName,
    repository: BenchmarkDefinitionRepositoryDependency,
    org: Org = Depends(get_current_org),
) -> BenchmarkDefinitionResponse:
    require_mutable(repository.get(org.id, benchmark, "update"))
    row = repository.archive(org.id, benchmark)
    if row is None:
        raise _not_found(benchmark)
    return _response(repository, row)


@router.post(
    "/{benchmark}/restore",
    response_model=BenchmarkDefinitionResponse,
    description="Restore an archived benchmark and return it. A benchmark that is not archived is returned as it is.",
    responses={**NOT_FOUND, 409: {"model": ErrorMessage, "description": "The benchmark is built-in and read-only."}},
)
def restore_benchmark_definition(
    benchmark: ResourceName,
    repository: BenchmarkDefinitionRepositoryDependency,
    org: Org = Depends(get_current_org),
) -> BenchmarkDefinitionResponse:
    require_mutable(repository.get(org.id, benchmark, "update"))
    row = repository.restore(org.id, benchmark)
    if row is None:
        raise _not_found(benchmark)
    return _response(repository, row)
