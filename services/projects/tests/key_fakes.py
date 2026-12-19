from decimal import Decimal
from typing import Literal
from uuid import UUID

from projects.models import Project, ProjectLimit


class FakeStore:
    def __init__(self) -> None:
        self.secrets: dict[str, str] = {}
        self.orgs: dict[str, UUID] = {}

    def keep_first(self, name: str, org_id: UUID, secret: str) -> str:
        _ = self.orgs.setdefault(name, org_id)
        return self.secrets.setdefault(name, secret)

    def get(self, name: str) -> str | None:
        return self.secrets.get(name)


class FakeGateway:
    def __init__(self) -> None:
        self.pushes: list[tuple[UUID, Decimal]] = []
        self.activations: list[tuple[UUID, UUID, str, UUID, str]] = []
        self.deactivations: list[tuple[UUID, UUID]] = []

    def put_project_budget(self, project: Project, limit: ProjectLimit) -> None:
        self.pushes.append((project.id, limit.limit_dollars))

    def activate_key(
        self,
        project: Project,
        environment: str,
        key_id: UUID,
        verifier_hash: str,
        changed_at_us: int,
        *,
        owner: dict[str, object] | None = None,
        previous: str | None = None,
    ) -> None:
        self.activations.append((project.id, key_id, verifier_hash, project.org_id, environment))

    def deactivate_key(
        self, project_id: UUID, key_id: UUID, changed_at_us: int, mode: Literal["archive", "revoke"]
    ) -> None:
        self.deactivations.append((project_id, key_id))

    def key_state(self, key_id: UUID) -> tuple[str, int]:
        raise AssertionError(f"Gateway key_state must not be called for project-owned key {key_id}")
