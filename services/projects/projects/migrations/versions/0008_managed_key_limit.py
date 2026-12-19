from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0008"
down_revision: str | Sequence[str] | None = "merge_0005_0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("project_limit", sa.Column("gateway_started_at", sa.DateTime(timezone=True)))
    op.create_table(
        "managed_key_limit",
        sa.Column("key_id", sa.Uuid(), primary_key=True),
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.Column("limit_dollars", sa.Numeric(), nullable=True),
        sa.Column("period", sa.String(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False, server_default="1"),
    )
    op.create_index("ix_managed_key_limit_project_id", "managed_key_limit", ["project_id"])


def downgrade() -> None:
    op.drop_index("ix_managed_key_limit_project_id", table_name="managed_key_limit")
    op.drop_table("managed_key_limit")
    op.drop_column("project_limit", "gateway_started_at")
