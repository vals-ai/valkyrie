import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from decimal import Decimal
from threading import Barrier
from uuid import UUID, uuid4

import pytest
from fastapi import BackgroundTasks, HTTPException
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session
from sqlalchemy.schema import CreateSchema, DropSchema

from projects.main import file_limit_request
from projects.models import Base, Project, ProjectLimitRequest
from projects.schemas import LimitRequestInput


@pytest.mark.description("Concurrent requests across projects cannot exceed the organization's quota on PostgreSQL.")
def test_simultaneous_submissions(monkeypatch: pytest.MonkeyPatch) -> None:
    url = os.getenv("PROJECTS_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("Set PROJECTS_TEST_POSTGRES_URL to a disposable PostgreSQL database")
    monkeypatch.setattr("projects.main.MAX_LIMIT_REQUESTS_PER_ORG", 2)
    schema = f"quota_{uuid4().hex}"
    engine = create_engine(url)
    bound = engine.execution_options(schema_translate_map={None: schema})
    org = uuid4()
    projects = [uuid4() for _ in range(6)]
    ready = Barrier(len(projects), timeout=10)

    def submit(key: UUID) -> int:
        ready.wait()
        try:
            _ = file_limit_request(
                org, key, LimitRequestInput(limit_dollars=Decimal(10), reason="run"), bound, BackgroundTasks()
            )
        except HTTPException as exc:
            return exc.status_code
        return 201

    try:
        with bound.begin() as connection:
            _ = connection.execute(CreateSchema(schema))
            Base.metadata.create_all(connection)
        with Session(bound) as session:
            session.add_all(
                Project(
                    id=key,
                    org_id=org,
                    handle=str(key),
                    name=str(key),
                    spend_type="customer",
                    extra_tags={},
                    created_at=datetime.now(UTC),
                )
                for key in projects
            )
            session.commit()
        with ThreadPoolExecutor(len(projects)) as pool:
            assert sorted(pool.map(submit, projects)) == [201, 201, 409, 409, 409, 409]
        with Session(bound) as session:
            assert session.scalar(select(func.count()).select_from(ProjectLimitRequest)) == 2
    finally:
        with bound.begin() as connection:
            _ = connection.execute(DropSchema(schema, cascade=True, if_exists=True))
        engine.dispose()
