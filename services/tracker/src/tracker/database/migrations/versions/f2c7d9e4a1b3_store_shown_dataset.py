"""Store the dataset a run shows in filters and search as a generated column.

Revision ID: f2c7d9e4a1b3
Revises: d8e4b1c6f2a9
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "f2c7d9e4a1b3"
down_revision: str | Sequence[str] | None = "d8e4b1c6f2a9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_EXPRESSION = (
    "COALESCE(NULLIF(CASE WHEN (arguments -> 'dataset_ref') ->> 'revision' IS NOT NULL "
    "THEN (arguments -> 'dataset_ref') ->> 'dataset' ELSE arguments ->> 'dataset' END, ''), 'default')"
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.execute(
        sa.text(
            f"ALTER TABLE benchmark ADD COLUMN IF NOT EXISTS shown_dataset VARCHAR GENERATED ALWAYS AS ({_EXPRESSION}) STORED"
        )
    )


def downgrade() -> None:
    op.execute(sa.text("SET LOCAL lock_timeout = '1s'"))
    op.execute(sa.text("ALTER TABLE benchmark DROP COLUMN IF EXISTS shown_dataset"))
