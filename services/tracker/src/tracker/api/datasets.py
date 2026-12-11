from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from tracker.api.benchmark_definitions import ActiveBenchmarkDefinitionDependency, BenchmarkDefinitionDependency
from tracker.api.builtin import require_mutable
from tracker.auth.identity import RequestIdentity, get_current_starter
from tracker.exceptions import DatasetNameTakenError, ResourceArchivedError
from tracker.database.models import Dataset
from tracker.repositories.dataset import DatasetRepositoryDependency
from tracker.repositories.dataset_version import DatasetVersionRepository, DatasetVersionRepositoryDependency
from tracker.types import (
    ErrorMessage,
    DatasetResponse,
    DatasetsResponse,
    DatasetVersionResponse,
    ResourceCreateRequest,
    ResourceName,
    ResourceUpdateRequest,
)

router = APIRouter(prefix="/benchmarks/{benchmark}/datasets")


NOT_FOUND: dict[int | str, dict[str, Any]] = {
    404: {"description": "The organization has no benchmark with this name, or it has no dataset with this name"}
}
ARCHIVED: dict[int | str, dict[str, Any]] = {
    409: {"model": ErrorMessage, "description": "The dataset is archived or built-in and read-only."}
}


def _not_found(name: str) -> HTTPException:
    return HTTPException(status_code=404, detail=f"Dataset '{name}' not found")


def _with_newest_versions(
    benchmark: str, rows: list[Dataset], versions: DatasetVersionRepository
) -> list[DatasetResponse]:
    latest = versions.newest_of([row.id for row in rows])
    tags = versions.tags_of([version.id for version in latest.values()])
    return [
        DatasetResponse.from_row(
            row,
            benchmark,
            None
            if (version := latest.get(row.id)) is None
            else DatasetVersionResponse.from_row(benchmark, row.name, version, tags[version.id]),
        )
        for row in rows
    ]


@router.post(
    "",
    response_model=DatasetResponse,
    status_code=201,
    description="Create a dataset. Its name is unique among the benchmark's datasets, archived ones included.",
    responses={
        404: NOT_FOUND[404],
        409: {
            "model": ErrorMessage,
            "description": "The benchmark is archived or built-in, or the dataset name is taken.",
        },
    },
)
def create_dataset(
    benchmark: ActiveBenchmarkDefinitionDependency,
    request: ResourceCreateRequest,
    repository: DatasetRepositoryDependency,
    identity: RequestIdentity = Depends(get_current_starter),
) -> DatasetResponse:
    try:
        dataset = repository.create(benchmark.id, request.name, request.description, identity.email)
    except DatasetNameTakenError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    return DatasetResponse.from_row(dataset, benchmark.name)


@router.get(
    "",
    response_model=DatasetsResponse,
    description="List the benchmark's datasets by name with each one's newest version, with optional archive and fuzzy search filters.",
    responses={404: NOT_FOUND[404]},
)
def list_datasets(
    benchmark: BenchmarkDefinitionDependency,
    repository: DatasetRepositoryDependency,
    versions: DatasetVersionRepositoryDependency,
    include_archived: bool = False,
    archived: bool | None = None,
    q: str | None = None,
) -> DatasetsResponse:
    return DatasetsResponse(
        datasets=_with_newest_versions(
            benchmark.name, repository.list_all(benchmark.id, include_archived, archived=archived, q=q), versions
        )
    )


@router.get(
    "/{name}",
    response_model=DatasetResponse,
    description="Return one of the benchmark's datasets, archived or not.",
    responses=NOT_FOUND,
)
def get_dataset(
    benchmark: BenchmarkDefinitionDependency,
    name: ResourceName,
    repository: DatasetRepositoryDependency,
    request: Request,
) -> DatasetResponse:
    dataset = repository.get(benchmark.id, name)
    if (acceptance := getattr(request.state, "install_acceptance", None)) is not None and (
        dataset is None or dataset.id != acceptance.acceptance_dataset_id
    ):
        raise HTTPException(status_code=403, detail="The acceptance client cannot access this dataset")
    if dataset is None:
        raise _not_found(name)
    return DatasetResponse.from_row(dataset, benchmark.name)


@router.patch(
    "/{name}",
    response_model=DatasetResponse,
    description="Change a dataset's description.",
    responses={**NOT_FOUND, **ARCHIVED},
)
def update_dataset(
    benchmark: BenchmarkDefinitionDependency,
    name: ResourceName,
    request: ResourceUpdateRequest,
    repository: DatasetRepositoryDependency,
    http_request: Request,
) -> DatasetResponse:
    require_mutable(benchmark)
    acceptance = getattr(http_request.state, "install_acceptance", None)
    try:
        dataset = repository.update_description(
            benchmark.id, name, request.description, allowed_id=getattr(acceptance, "acceptance_dataset_id", None)
        )
    except ResourceArchivedError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    if dataset is None:
        if acceptance is not None:
            raise HTTPException(status_code=403, detail="The acceptance client cannot access this dataset")
        raise _not_found(name)
    return DatasetResponse.from_row(dataset, benchmark.name)


@router.delete(
    "/{name}",
    response_model=DatasetResponse,
    description="Archive a dataset and return it. It stays readable and keeps its name, and restore brings it back.",
    responses={**NOT_FOUND, 409: {"model": ErrorMessage, "description": "The dataset is built-in and read-only."}},
)
def archive_dataset(
    benchmark: BenchmarkDefinitionDependency, name: ResourceName, repository: DatasetRepositoryDependency
) -> DatasetResponse:
    require_mutable(benchmark)
    dataset = repository.archive(benchmark.id, name)
    if dataset is None:
        raise _not_found(name)
    return DatasetResponse.from_row(dataset, benchmark.name)


@router.post(
    "/{name}/restore",
    response_model=DatasetResponse,
    description="Restore an archived dataset and return it. A dataset that is not archived is returned as it is.",
    responses={
        **NOT_FOUND,
        409: {"model": ErrorMessage, "description": "The benchmark is archived or built-in and read-only."},
    },
)
def restore_dataset(
    benchmark: ActiveBenchmarkDefinitionDependency, name: ResourceName, repository: DatasetRepositoryDependency
) -> DatasetResponse:
    require_mutable(benchmark)
    dataset = repository.restore(benchmark.id, name)
    if dataset is None:
        raise _not_found(name)
    return DatasetResponse.from_row(dataset, benchmark.name)
