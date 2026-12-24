from collections.abc import Iterator
from itertools import count
from typing import Annotated, Any
from uuid import UUID

import httpx
from fastapi import Depends
from sqlalchemy import text
from sqlmodel import Session, col, select

from tracker.clients.projects import ProjectServiceUnavailableError, RequestKind, project_service
from tracker.database.session import get_session
from tracker.database.models import Benchmark, Project, RunProject, SpendType
from tracker.logging import get_logger
from tracker.exceptions import (
    KeyConflictError,
    PersonalKeyForbiddenError,
    ProjectHandleTakenError,
    ProjectLimitRequestDecidedError,
    ProjectLimitRequestNotFoundError,
    ProjectNameTakenError,
    ProjectNotFoundError,
    ProjectServiceNotFoundError,
    TrackerServiceError,
)
from tracker.repositories.advisory_lock import advisory_lock_key
from tracker.types import (
    PersonalKeyOwner,
    ProjectBudget,
    ProjectBudgetSpend,
    ProjectDirectoryResponse,
    ProjectKeyCapInput,
    ProjectKeyCapRecord,
    ProjectLimit,
)


DEFAULT_PROJECT_HANDLE = "default"
DEFAULT_PROJECT_NAME = "Default"
logger = get_logger(__name__)


def _default_names() -> Iterator[str]:
    yield DEFAULT_PROJECT_NAME
    yield f"{DEFAULT_PROJECT_NAME} ({DEFAULT_PROJECT_HANDLE})"
    for number in count(2):
        yield f"{DEFAULT_PROJECT_NAME} ({DEFAULT_PROJECT_HANDLE} {number})"


class ProjectRepository:
    def __init__(self, session: Session = Depends(get_session)) -> None:
        self._session = session
        self._service = project_service()

    def create(self, project: Project) -> Project:
        self._reject_taken_name(project.org_id, project.name, project.id)
        created = self._service.create(project)
        if created is None:
            self._reject_taken_name(project.org_id, project.name, project.id)
            raise ProjectHandleTakenError(project.handle)
        return created

    def get_or_create(self, project: Project) -> Project:
        existing = self.get(project.org_id, project.handle)
        if existing is not None:
            return existing
        existing = self._service.create(project) or self.get(project.org_id, project.handle)
        if existing is None:
            self._reject_taken_name(project.org_id, project.name, project.id)
            raise ProjectHandleTakenError(project.handle)
        return existing

    def get_or_create_default(self, org_id: UUID, created_by_email: str | None) -> Project:
        existing = self.find(org_id, DEFAULT_PROJECT_HANDLE)
        if existing is not None:
            return existing
        name = next(name for name in _default_names() if self.get_by_name(org_id, name) is None)
        created = self.get_or_create(
            Project(
                org_id=org_id,
                handle=DEFAULT_PROJECT_HANDLE,
                name=name,
                spend_type=SpendType.DEVELOPMENT,
                subcategory="new_benchmark_generation",
                created_by_email=created_by_email,
            )
        )
        if created.gateway_request_id is None and created.gateway_key_id is None:
            return self.get_by_id(org_id, created.id) or created
        return created

    def update(self, project: Project) -> Project:
        self._reject_taken_name(project.org_id, project.name, project.id)
        try:
            self._service.save(project)
        except httpx.HTTPStatusError as error:
            if error.response.status_code == 409:
                self._reject_taken_name(project.org_id, project.name, project.id)
            raise
        return project

    def _reject_taken_name(self, org_id: UUID, name: str, project_id: UUID) -> None:
        holder = self.get_by_name(org_id, name)
        if holder is not None and holder.id != project_id:
            raise ProjectNameTakenError(holder.name, holder.handle)

    def get_by_name(self, org_id: UUID, name: str) -> Project | None:
        wanted = name.strip().lower()
        rows = self._service.list_rows(org_id, include_archived=True)
        return next((row for row in rows if row.name.strip().lower() == wanted), None)

    def save(self, project: Project) -> Project:
        self._service.set_archived(project, project.archived_at)
        return project

    def delete(self, project: Project) -> bool:
        self._lock_links(project.id, shared=False)
        if self._session.exec(select(RunProject).where(col(RunProject.project_id) == project.id).limit(1)).first():
            return False
        self._service.delete(project)
        return True

    def get(self, org_id: UUID, handle: str) -> Project | None:
        rows = self._service.list_rows(org_id, include_archived=True)
        return next((row for row in rows if row.handle == handle), None)

    def resolve(self, org_id: UUID, handle: str) -> Project:
        project = self.get(org_id, handle)
        if project is None:
            raise ProjectNotFoundError(handle)
        return project

    def get_by_id(self, org_id: UUID, project_id: UUID) -> Project | None:
        return self._service.get(org_id, project_id)

    def _lock_links(self, project_id: UUID, *, shared: bool) -> None:
        if self._session.get_bind().dialect.name == "postgresql":
            lock = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
            self._session.connection().execute(
                text(f"SELECT {lock}(:key)"), {"key": advisory_lock_key(f"project-links:{project_id}")}
            )

    def lock_gateway_key(self, project_id: UUID) -> None:
        if self._session.get_bind().dialect.name == "postgresql":
            self._session.connection().execute(
                text("SELECT pg_advisory_xact_lock(:key)"),
                {"key": advisory_lock_key(f"project-gateway-key:{project_id}")},
            )

    def set_gateway_request(self, project: Project, request_id: UUID) -> None:
        try:
            project.gateway_request_id = self._service.set_gateway_request(project.org_id, project.id, request_id)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def set_limit(self, project: Project, limit: ProjectLimit) -> None:
        try:
            self._service.set_limit(project.org_id, project.id, limit)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def budget(self, org_id: UUID, handle: str, environment: str) -> ProjectBudget:
        try:
            project = self.resolve(org_id, handle)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error
        return self.budget_by_id(org_id, project.id, environment)

    def budget_by_id(self, org_id: UUID, project_id: UUID, environment: str) -> ProjectBudget:
        try:
            return self._service.budget(org_id, project_id, environment)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def grouped_budget_spend(self, project: Project) -> ProjectBudgetSpend:
        try:
            return self._service.grouped_budget_spend(project.org_id, project.id)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def key_caps(self, project: Project) -> list[ProjectKeyCapRecord]:
        try:
            return self._service.key_caps(project.org_id, project.id)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def set_key_cap(self, project: Project, key_id: UUID, cap: ProjectKeyCapInput) -> ProjectKeyCapRecord:
        try:
            return self._service.set_key_cap(project.org_id, project.id, key_id, cap)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def clear_key_cap(self, project: Project, key_id: UUID, expected_revision: int) -> None:
        try:
            self._service.clear_key_cap(project.org_id, project.id, key_id, expected_revision)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def limits(self, org_id: UUID, include_spend: bool) -> list[dict[str, Any]]:
        try:
            return self._service.limits(org_id, include_spend)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def limit(self, project: Project) -> dict[str, Any]:
        try:
            return self._service.limit(project.org_id, project.id)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def raw_key_links(
        self, org_id: UUID, method: str = "GET", body: object = None, params: dict[str, str] | None = None
    ) -> Any:
        try:
            response = self._service.raw_key_links(org_id, method, body, params)
            if response.status_code == 404:
                raise ProjectServiceNotFoundError(response.json()["detail"])
            response = response.raise_for_status()
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error
        return None if response.status_code == 204 else response.json()

    def project_key_directory(self, org_id: UUID) -> ProjectDirectoryResponse:
        try:
            return self._service.project_key_directory(org_id)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def project_keys(self, org_id: UUID, project_id: UUID, method: str = "GET", path: str = "") -> Any:
        try:
            response = self._service.project_keys(org_id, project_id, method, path)
            if response.status_code == 404:
                raise ProjectServiceNotFoundError(response.json()["detail"])
            response = response.raise_for_status()
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error
        return None if response.status_code == 204 else response.json()

    def personal_keys(
        self, org_id: UUID, project_id: UUID, owner_subject: str, path: str = "", body: dict[str, Any] | None = None
    ) -> Any:
        try:
            response = self._service.personal_keys(
                org_id, project_id, path, (body or {}) | {"owner_subject": owner_subject}
            )
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error
        if response.status_code == 403:
            raise PersonalKeyForbiddenError(response.json()["detail"])
        return _json_or_raise(response, KeyConflictError)

    def personal_key_owners(self) -> list[PersonalKeyOwner]:
        try:
            rows = self._service.personal_key_owners().raise_for_status().json()
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error
        return [PersonalKeyOwner.model_validate(row) for row in rows]

    def record_owner_eligibility(self, owner: PersonalKeyOwner, eligible: bool) -> None:
        self._owner_write(
            "/verified" if eligible else "/suspend",
            {
                "owner_issuer": owner.owner_issuer,
                "owner_subject": owner.owner_subject,
                "org_id": str(owner.org_id) if eligible else None,
                "observed_at": owner.observed_at.isoformat(),
            },
        )

    def _owner_write(self, path: str, body: dict[str, str | None]) -> None:
        try:
            _ = self._service.personal_key_owners("POST", path, body).raise_for_status()
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def services(self, method: str = "GET", path: str = "", body: dict[str, str] | None = None) -> Any:
        try:
            response = self._service.services(method, path, body)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error
        return _json_or_raise(response, conflict=None)

    def service_keys(self, org_id: UUID, project_id: UUID, path: str, body: dict[str, Any]) -> Any:
        try:
            response = self._service.service_keys(org_id, project_id, path, body)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error
        return _json_or_raise(response, KeyConflictError)

    def limit_requests(
        self, project: Project, method: str, path: str = "", body: object = None, kind: RequestKind = "limit"
    ) -> Any:
        try:
            response = self._service.limit_requests(project, method, path, body, kind)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error
        return _json_or_raise(response, ProjectLimitRequestDecidedError, not_found=ProjectLimitRequestNotFoundError)

    def limit_request_queue(self, status: str | None, kind: RequestKind = "limit") -> Any:
        try:
            return self._service.limit_request_queue(status, kind).raise_for_status().json()
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def catalog(self, include_spend: bool) -> list[dict[str, Any]]:
        try:
            return self._service.catalog(include_spend)
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError() from error

    def find(self, org_id: UUID, handle: str) -> Project | None:
        rows = self._service.list_rows(org_id, include_archived=True)
        return next((self._service.get(org_id, row.id) for row in rows if row.handle == handle), None)

    def get_for_run(self, benchmark_id: UUID, *, strict: bool = False) -> Project | None:
        link = self._session.exec(
            select(Benchmark.org_id, RunProject.project_id)
            .join(Benchmark, col(Benchmark.id) == col(RunProject.benchmark_id))
            .where(col(RunProject.benchmark_id) == benchmark_id)
            .order_by(col(RunProject.id).desc())
            .limit(1)
        ).first()
        if link is None:
            return None
        project = self._service.get(*link)
        if project is None and strict:
            raise LookupError(f"Project {link[1]} is not in the project service")
        return project

    def get_for_link(self, org_id: UUID, project_id: UUID) -> Project:
        self._lock_links(project_id, shared=True)
        project = self._service.get(org_id, project_id)
        if project is None:
            raise LookupError(f"Project {project_id} is not in the project service")
        return project

    def list_all(
        self,
        org_id: UUID,
        include_archived: bool = False,
        include_deleted: bool = False,
        *,
        timeout: httpx.Timeout | None = None,
    ) -> list[Project]:
        return self._service.list_rows(org_id, include_archived, include_deleted, timeout)


ProjectRepositoryDependency = Annotated[ProjectRepository, Depends(ProjectRepository)]


def _json_or_raise(
    response: httpx.Response,
    conflict: type[TrackerServiceError] | None,
    not_found: type[TrackerServiceError] = ProjectServiceNotFoundError,
) -> Any:
    if response.status_code == 404:
        raise not_found(response.json()["detail"])
    if response.status_code == 409 and conflict is not None:
        raise conflict(response.json()["detail"])
    try:
        return response.raise_for_status().json()
    except httpx.HTTPError as error:
        raise ProjectServiceUnavailableError() from error
