import json
from typing import Any
from uuid import UUID

import httpx

from tracker.database.models import Project


class MockProjectRoutes:
    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.orgs: dict[str, str] = {}
        self.limits: dict[str, dict[str, Any]] = {}
        self.budgets: dict[tuple[str, str], httpx.Response] = {}
        self.requests: list[str] = []
        self.catalog_spend: dict[str, str] = {}
        self.catalog_status = 200
        self.limit_status = 200

    def seed(self, *projects: Project) -> None:
        for project in projects:
            self.rows[str(project.id)] = project.model_dump(mode="json", exclude={"org_id"})
            self.orgs[str(project.id)] = str(project.org_id)

    def projects(self) -> list[Project]:
        return [
            Project.model_validate(row | {"org_id": self.orgs[row["id"]]})
            for row in self.rows.values()
            if row.get("deleted_at") is None
        ]

    def project(self, project_id: UUID) -> Project | None:
        return next((project for project in self.projects() if project.id == project_id), None)

    def _taken(self, org: str, row: dict[str, Any], field: str) -> bool:
        value = row[field].strip().lower()
        live = [other for other in self._org_rows(org) if other.get("deleted_at") is None]
        return any(other[field].strip().lower() == value for other in live if other["id"] != row["id"])

    def _org_rows(self, org: str) -> list[dict[str, Any]]:
        return [row for row in self.rows.values() if self.orgs[row["id"]] == org]

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request.url.path)
        parts = request.url.path.split("/")
        body: dict[str, Any] = json.loads(request.content) if request.content else {}
        if request.url.path == "/projects":
            include_spend = request.url.params.get("include_spend") == "true"
            if include_spend and self.catalog_status != 200:
                return httpx.Response(self.catalog_status)
            catalog = [row | {"org_id": self.orgs[row["id"]]} for row in self.rows.values()]
            if include_spend:
                for row in catalog:
                    if row["id"] in self.catalog_spend:
                        row["spend_usd"] = self.catalog_spend[row["id"]]
            return httpx.Response(200, json={"projects": [{"deleted_at": None} | row for row in catalog]})
        if parts[-1] == "limits":
            limited = [
                {"handle": row["handle"], "since": row["created_at"]} | self.limits[row["id"]]
                for row in self._org_rows(parts[2])
                if row["id"] in self.limits and row.get("deleted_at") is None
            ]
            return httpx.Response(200, json={"limits": sorted(limited, key=lambda limit: limit["handle"])})
        if len(parts) == 4 and request.method == "GET":
            archived = request.url.params["include_archived"] == "true"
            deleted = request.url.params.get("include_deleted") == "true"
            listed = [
                row
                for row in self._org_rows(parts[2])
                if (archived or row["archived_at"] is None) and (deleted or row.get("deleted_at") is None)
            ]
            return httpx.Response(200, json={"projects": sorted(listed, key=lambda row: row["handle"])})
        if len(parts) == 4 and request.method != "POST":
            return httpx.Response(405, request=request)
        if len(parts) == 4:
            if self._taken(parts[2], body, "handle") or self._taken(parts[2], body, "name"):
                return httpx.Response(409, request=request)
            self.orgs[body["id"]] = parts[2]
            self.rows[body["id"]] = body
            return httpx.Response(201, json=self.rows[body["id"]])
        row = self.rows.get(parts[4])
        if row is None or self.orgs[parts[4]] != parts[2] or row.get("deleted_at") is not None:
            return httpx.Response(404, request=request)
        if parts[-1] == "budget" and request.method == "GET":
            return self.budgets[parts[4], request.url.params["environment"]]
        if parts[-1] == "limit" and request.method == "GET":
            unset = {"limit_dollars": None, "reason": None, "applied": False, "updated_at": None}
            return httpx.Response(200, json=self.limits.get(parts[4], unset))
        if parts[-1] == "limit" and request.method == "PUT":
            if self.limit_status != 200:
                return httpx.Response(self.limit_status)
            self.limits[parts[4]] = body | {"applied": False, "updated_at": None}
            return httpx.Response(200, json=body)
        if parts[-1] == "delete":
            row["deleted_at"] = "2026-11-03T12:00:00Z"
            return httpx.Response(204)
        if request.method == "PUT":
            if self._taken(parts[2], row | body, "name"):
                return httpx.Response(409, request=request)
            row.update(body)
        elif parts[-1] == "archive":
            row["archived_at"] = row["archived_at"] or body["archived_at"]
        elif parts[-1] == "unarchive":
            row["archived_at"] = None
        elif parts[-1] in {"gateway-key-id", "gateway-request"}:
            (field,) = body
            row[field] = row[field] or body[field]
        return httpx.Response(200, json=row)
