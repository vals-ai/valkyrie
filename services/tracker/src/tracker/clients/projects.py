from datetime import datetime
from functools import cache
from typing import Any, Literal
from uuid import UUID

import httpx
from pydantic import TypeAdapter

from tracker.config import project_service_configuration
from tracker.database.models import Project
from tracker.exceptions import ProjectCapConflictError, ProjectServiceNotFoundError
from tracker.types import (
    ProjectBudget,
    ProjectBudgetSpend,
    ProjectDirectoryResponse,
    ProjectKeyCapInput,
    ProjectKeyCapRecord,
    ProjectLimit,
)

RequestKind = Literal["limit", "key"]

UNAVAILABLE_STATUSES = {502, 503, 504}
PROJECT_SERVICE_TIMEOUT = httpx.Timeout(30, connect=2)


class ProjectServiceUnavailableError(Exception):
    pass


class GatewayKeyConflictError(Exception):
    pass


class UnavailableAwareTransport(httpx.BaseTransport):
    def __init__(self, inner: httpx.BaseTransport) -> None:
        self._inner = inner

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        try:
            response = self._inner.handle_request(request)
            _ = response.read()
        except httpx.TransportError as error:
            raise ProjectServiceUnavailableError(f"{request.method} {request.url.path}: {error!r}") from error
        if response.status_code in UNAVAILABLE_STATUSES:
            response.close()
            raise ProjectServiceUnavailableError(f"{request.method} {request.url.path}: {response.status_code}")
        return response

    def close(self) -> None:
        self._inner.close()


class ProjectServiceClient:
    def __init__(self, client: httpx.Client) -> None:
        self._client = client

    @classmethod
    def from_environment(cls) -> "ProjectServiceClient":
        url, token = project_service_configuration()
        transport = UnavailableAwareTransport(httpx.HTTPTransport(retries=1))
        return cls(
            httpx.Client(
                base_url=url,
                headers={"Authorization": f"Bearer {token}"},
                timeout=PROJECT_SERVICE_TIMEOUT,
                transport=transport,
            )
        )

    def record(self, org_id: UUID, project_id: UUID) -> Project:
        response = self._client.get(f"/orgs/{org_id}/projects/{project_id}")
        _ = response.raise_for_status()
        return Project.model_validate(response.json() | {"org_id": org_id})

    def set_gateway_key(self, org_id: UUID, project_id: UUID, key_id: UUID) -> UUID:
        response = self._client.post(
            f"/orgs/{org_id}/projects/{project_id}/gateway-key-id", json={"gateway_key_id": str(key_id)}
        )
        if response.status_code == 409:
            raise GatewayKeyConflictError(response.json()["detail"])
        _ = response.raise_for_status()
        return UUID(response.json()["gateway_key_id"])

    def mint_gateway_key(self, org_id: UUID, project_id: UUID) -> UUID:
        response = self._client.post(f"/orgs/{org_id}/projects/{project_id}/gateway-key")
        if response.status_code == 409:
            raise GatewayKeyConflictError(response.json()["detail"])
        _ = response.raise_for_status()
        return UUID(response.json()["gateway_key_id"])

    def hand_over_gateway_key(self, org_id: UUID, project_id: UUID, key_id: UUID, secret: str) -> None:
        response = self._client.put(
            f"/orgs/{org_id}/projects/{project_id}/gateway-key/secret",
            json={"gateway_key_id": str(key_id), "secret": secret},
        )
        if response.status_code == 409:
            raise GatewayKeyConflictError(response.json()["detail"])
        _ = response.raise_for_status()

    def set_gateway_request(self, org_id: UUID, project_id: UUID, request_id: UUID) -> UUID:
        response = self._client.post(
            f"/orgs/{org_id}/projects/{project_id}/gateway-request", json={"gateway_request_id": str(request_id)}
        )
        _ = response.raise_for_status()
        return UUID(response.json()["gateway_request_id"])

    def set_limit(self, org_id: UUID, project_id: UUID, limit: ProjectLimit) -> None:
        path = f"/orgs/{org_id}/projects/{project_id}/limit"
        response = self._client.put(path, json=limit.model_dump(mode="json"))
        self._raise_cap_conflict(response)
        _ = response.raise_for_status()

    def budget(self, org_id: UUID, project_id: UUID, environment: str) -> ProjectBudget:
        response = self._client.get(f"/orgs/{org_id}/projects/{project_id}/budget", params={"environment": environment})
        if response.status_code == 404:
            raise ProjectServiceNotFoundError(response.json()["detail"])
        return ProjectBudget.model_validate_json(response.raise_for_status().content)

    def grouped_budget_spend(self, org_id: UUID, project_id: UUID) -> ProjectBudgetSpend:
        response = self._client.get(f"/orgs/{org_id}/projects/{project_id}/budget-spend")
        return ProjectBudgetSpend.model_validate_json(response.raise_for_status().content)

    def key_caps(self, org_id: UUID, project_id: UUID) -> list[ProjectKeyCapRecord]:
        response = self._client.get(f"/orgs/{org_id}/projects/{project_id}/key-limits")
        return TypeAdapter(list[ProjectKeyCapRecord]).validate_json(response.raise_for_status().content)

    def set_key_cap(self, org_id: UUID, project_id: UUID, key_id: UUID, cap: ProjectKeyCapInput) -> ProjectKeyCapRecord:
        response = self._client.put(
            f"/orgs/{org_id}/projects/{project_id}/key-limits/{key_id}", json=cap.model_dump(mode="json")
        )
        self._raise_key_cap_write_error(response)
        return ProjectKeyCapRecord.model_validate_json(response.raise_for_status().content)

    def clear_key_cap(self, org_id: UUID, project_id: UUID, key_id: UUID, expected_revision: int) -> None:
        response = self._client.delete(
            f"/orgs/{org_id}/projects/{project_id}/key-limits/{key_id}", params={"expected_revision": expected_revision}
        )
        self._raise_key_cap_write_error(response)
        _ = response.raise_for_status()

    def _raise_key_cap_write_error(self, response: httpx.Response) -> None:
        if response.status_code == 404:
            raise ProjectServiceNotFoundError(response.json()["detail"])
        self._raise_cap_conflict(response)

    @staticmethod
    def _raise_cap_conflict(response: httpx.Response) -> None:
        if response.status_code == 409:
            raise ProjectCapConflictError(response.json()["detail"])

    def limits(self, org_id: UUID, include_spend: bool) -> list[dict[str, Any]]:
        return (
            self._client.get(f"/orgs/{org_id}/limits", params={"include_spend": include_spend})
            .raise_for_status()
            .json()["limits"]
        )

    def limit(self, org_id: UUID, project_id: UUID) -> dict[str, Any]:
        response = self._client.get(f"/orgs/{org_id}/projects/{project_id}/limit")
        return response.raise_for_status().json()

    def raw_key_links(
        self, org_id: UUID, method: str, body: object = None, params: dict[str, str] | None = None
    ) -> httpx.Response:
        return self._client.request(method, f"/orgs/{org_id}/raw-key-links", json=body, params=params)

    def project_key_directory(self, org_id: UUID) -> ProjectDirectoryResponse:
        response = self._client.get(f"/orgs/{org_id}/key-directory")
        return ProjectDirectoryResponse.model_validate_json(response.raise_for_status().content)

    def project_keys(self, org_id: UUID, project_id: UUID, method: str = "GET", path: str = "") -> httpx.Response:
        return self._client.request(method, f"/orgs/{org_id}/projects/{project_id}/keys{path}")

    def personal_keys(self, org_id: UUID, project_id: UUID, path: str = "", body: object = None) -> httpx.Response:
        return self._client.post(f"/orgs/{org_id}/projects/{project_id}/personal-keys{path}", json=body)

    def personal_key_owners(self, method: str = "GET", path: str = "", body: object = None) -> httpx.Response:
        return self._client.request(method, f"/personal-key-owners{path}", json=body)

    def services(self, method: str = "GET", path: str = "", body: object = None) -> httpx.Response:
        return self._client.request(method, f"/services{path}", json=body)

    def service_keys(self, org_id: UUID, project_id: UUID, path: str, body: object) -> httpx.Response:
        return self._client.post(f"/orgs/{org_id}/projects/{project_id}/service-keys{path}", json=body)

    def limit_requests(
        self, project: Project, method: str, path: str = "", body: object = None, kind: RequestKind = "limit"
    ) -> httpx.Response:
        return self._client.request(
            method, f"/orgs/{project.org_id}/projects/{project.id}/{kind}-requests{path}", json=body
        )

    def limit_request_queue(self, status: str | None, kind: RequestKind = "limit") -> httpx.Response:
        return self._client.get(f"/{kind}-requests", params={"status": status} if status else {})

    def create(self, project: Project) -> Project | None:
        response = self._client.post(
            f"/orgs/{project.org_id}/projects", json=project.model_dump(mode="json", exclude={"org_id"})
        )
        if response.status_code == 409:
            return None
        _ = response.raise_for_status()
        return Project.model_validate(response.json() | {"org_id": project.org_id})

    def save(self, project: Project) -> None:
        fields = {"name", "spend_type", "subcategory", "customer", "extra_tags"}
        path = f"/orgs/{project.org_id}/projects/{project.id}"
        _ = self._client.put(path, json=project.model_dump(mode="json", include=fields)).raise_for_status()

    def set_archived(self, project: Project, archived_at: datetime | None) -> None:
        path = f"/orgs/{project.org_id}/projects/{project.id}"
        if archived_at is None:
            _ = self._client.post(f"{path}/unarchive").raise_for_status()
        else:
            _ = self._client.post(f"{path}/archive", json={"archived_at": archived_at.isoformat()}).raise_for_status()

    def delete(self, project: Project) -> None:
        response = self._client.post(f"/orgs/{project.org_id}/projects/{project.id}/delete")
        if response.status_code != 404:
            _ = response.raise_for_status()

    def list_rows(
        self, org_id: UUID, include_archived: bool, include_deleted: bool = False, timeout: httpx.Timeout | None = None
    ) -> list[Project]:
        params = {"include_archived": include_archived, "include_deleted": include_deleted}
        response = self._client.get(
            f"/orgs/{org_id}/projects",
            params=params,
            timeout=httpx.USE_CLIENT_DEFAULT if timeout is None else timeout,
        )
        _ = response.raise_for_status()
        try:
            rows = response.json()["projects"]
            if not isinstance(rows, list):
                raise ValueError("Expected a project list")
            return [Project.model_validate(row | {"org_id": org_id}) for row in rows]
        except (KeyError, TypeError, ValueError) as error:
            raise ProjectServiceUnavailableError("Project service returned an invalid project list") from error

    def catalog(self, include_spend: bool) -> list[dict[str, Any]]:
        return (
            self._client.get("/projects", params={"include_spend": True} if include_spend else None)
            .raise_for_status()
            .json()["projects"]
        )

    def models(self, *, include_internal: bool = False) -> tuple[list[str], dict[str, str]]:
        try:
            response = self._client.get("/models", params={"include_internal": include_internal})
        except httpx.HTTPError as error:
            raise ProjectServiceUnavailableError(f"Project service is unreachable: {error!r}") from error
        if response.status_code >= 500:
            raise ProjectServiceUnavailableError(f"Project service rejected GET /models with {response.status_code}")
        _ = response.raise_for_status()
        try:
            body = response.json()
            models = body["models"]
            labels = body.get("labels", {})
            if not isinstance(models, list) or not all(isinstance(item, str) for item in models):
                raise ValueError("Expected a list of model IDs")
            if not isinstance(labels, dict) or not all(
                isinstance(key, str) and isinstance(value, str) for key, value in labels.items()
            ):
                raise ValueError("Expected a map of model labels")
            return list(models), dict(labels)
        except (KeyError, TypeError, ValueError) as error:
            raise ProjectServiceUnavailableError("Project service returned an invalid model catalog") from error

    def get(self, org_id: UUID, project_id: UUID) -> Project | None:
        response = self._client.get(f"/orgs/{org_id}/projects/{project_id}")
        if response.status_code == 404:
            return None
        _ = response.raise_for_status()
        return Project.model_validate(response.json() | {"org_id": org_id})


@cache
def project_service() -> ProjectServiceClient:
    return ProjectServiceClient.from_environment()
