"""Index task timestamps and unsettled statuses for fleet reads.

Revision ID: a9e3c5b7d1f2
Revises: b7d3e9f1a2c4
Create Date: 2026-12-09 00:00:00.000000
"""

from typing import Any, Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "a9e3c5b7d1f2"
down_revision: Union[str, Sequence[str], None] = "b7d3e9f1a2c4"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


_INDEXES: tuple[tuple[str, list[str], dict[str, Any]], ...] = (
    ("ix_task_finished_at", ["finished_at"], {"postgresql_include": ["status", "started_at", "org_id"]}),
    ("ix_task_started_at", ["started_at"], {}),
    (
        "ix_task_unsettled_status",
        ["status", "started_at"],
        {"postgresql_where": sa.text("status IN ('PENDING', 'BUILDING', 'IN_PROGRESS', 'EVALUATING')")},
    ),
)


def upgrade() -> None:
    with op.get_context().autocommit_block():
        for name, columns, options in _INDEXES:
            op.execute(sa.text(f'DROP INDEX CONCURRENTLY IF EXISTS "{name}"'))
            op.create_index(name, "task", columns, postgresql_concurrently=True, **options)


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(sa.text('DROP INDEX CONCURRENTLY IF EXISTS "ix_task_unsettled_status"'))
        op.execute(sa.text('DROP INDEX CONCURRENTLY IF EXISTS "ix_task_started_at"'))
        op.execute(sa.text('DROP INDEX CONCURRENTLY IF EXISTS "ix_task_finished_at"'))
