import argparse
import json
import os
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

import httpx
from pydantic import AliasPath, AwareDatetime, BaseModel, Field, TypeAdapter
from sqlalchemy import Engine
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.orm import Session

from projects.database import engine
from projects.models import ManagedKeyLimit, Project, ProjectKey, ProjectLimit


class ProjectRef(BaseModel):
    project_id: UUID
    organization: UUID | str
    environment: str


class ProjectCap(BaseModel):
    project: ProjectRef = Field(validation_alias=AliasPath("policy", "project"))
    budget_reason: str | None = Field(validation_alias=AliasPath("policy", "budget_reason"))
    total_limit_usd: Decimal = Field(validation_alias=AliasPath("current_total", "total_limit_usd"))
    started_at: AwareDatetime = Field(validation_alias=AliasPath("current_total", "started_at"))


class KeyCap(BaseModel):
    period: Literal["daily", "weekly", "monthly"]
    limit_usd: Decimal


class GatewayKey(BaseModel):
    id: UUID
    project: ProjectRef
    status: str
    key_limit: KeyCap | None


def backfill(bound: Engine, caps: list[ProjectCap], keys: list[GatewayKey], *, apply: bool = False) -> dict[str, int]:
    counts: Counter[str] = Counter()
    insert = postgresql.insert if bound.dialect.name == "postgresql" else sqlite.insert
    with Session(bound) as session:
        for cap in caps:
            limit = cap.total_limit_usd
            if limit <= 0:
                continue
            ref = cap.project
            project = session.get(Project, ref.project_id)
            if project is None or str(project.org_id) != str(ref.organization) or project.deleted_at is not None:
                counts["project_not_found"] += 1
                continue
            existing = session.get(ProjectLimit, project.id)
            if existing is not None:
                start = existing.gateway_started_at
                if existing.limit_dollars != limit:
                    counts["project_conflict"] += 1
                elif start is None:
                    counts["project_start_to_copy"] += 1
                    if apply:
                        existing.gateway_started_at = cap.started_at
                elif start.replace(tzinfo=start.tzinfo or UTC) == cap.started_at:
                    counts["project_matched"] += 1
                else:
                    counts["project_conflict"] += 1
                continue
            counts["project_to_copy"] += 1
            if apply:
                _ = session.execute(
                    insert(ProjectLimit)
                    .values(
                        project_id=project.id,
                        limit_dollars=limit,
                        gateway_confirmed_limit=limit,
                        gateway_started_at=cap.started_at,
                        version=1,
                        reason=cap.budget_reason,
                        updated_at=datetime.now(UTC),
                    )
                    .on_conflict_do_nothing(index_elements=[ProjectLimit.project_id])
                )
        for key in keys:
            existing = session.get(ManagedKeyLimit, key.id)
            if key.key_limit is None:
                if key.status != "revoked" and existing is not None and existing.limit_dollars is not None:
                    counts["key_conflict"] += 1
                continue
            if key.status == "revoked":
                if (
                    existing is not None
                    and existing.limit_dollars is not None
                    and session.get(ProjectKey, key.id) is None
                ):
                    counts["key_conflict"] += 1
                continue
            ref = key.project
            project = session.get(Project, ref.project_id)
            if project is None or str(project.org_id) != str(ref.organization) or project.deleted_at is not None:
                counts["key_project_not_found"] += 1
                continue
            if existing is not None:
                same = (
                    existing.project_id == project.id
                    and existing.limit_dollars == key.key_limit.limit_usd
                    and existing.period == key.key_limit.period
                )
                counts["key_matched" if same else "key_conflict"] += 1
                continue
            counts["key_to_copy"] += 1
            if apply:
                _ = session.execute(
                    insert(ManagedKeyLimit)
                    .values(
                        key_id=key.id,
                        project_id=project.id,
                        limit_dollars=key.key_limit.limit_usd,
                        period=key.key_limit.period,
                    )
                    .on_conflict_do_nothing(index_elements=[ManagedKeyLimit.key_id])
                )
        if apply:
            session.commit()
    return dict(counts)


def read_gateway_caps(client: httpx.Client, environment: str) -> tuple[list[ProjectCap], list[GatewayKey]]:
    prefix = "/admin/managed-auth"
    policies = TypeAdapter(list[ProjectCap]).validate_json(
        client.get(f"{prefix}/projects/allowances").raise_for_status().content
    )
    keys = TypeAdapter(list[GatewayKey]).validate_json(client.get(f"{prefix}/keys").raise_for_status().content)

    return (
        [cap for cap in policies if cap.project.environment == environment],
        [key for key in keys if key.project.environment == environment],
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare Gateway caps to Projects and optionally copy missing caps.")
    _ = parser.add_argument("--environment", required=True, choices=("dev", "bench", "prod"))
    _ = parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if args.environment != os.environ["VALKYRIE_STAGE"]:
        parser.error("The source environment must match the target VALKYRIE_STAGE.")
    with httpx.Client(
        base_url=os.environ["MODEL_GATEWAY_URL"],
        headers={"Authorization": f"Bearer {os.environ['MODEL_GATEWAY_ADMIN_TOKEN']}"},
        timeout=30,
    ) as client:
        caps, keys = read_gateway_caps(client, args.environment)
    print(json.dumps({"dry_run": not args.apply, **backfill(engine(), caps, keys, apply=args.apply)}, sort_keys=True))


if __name__ == "__main__":
    main()
