from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0010"
down_revision: str | Sequence[str] | None = "0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "project_key_request",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.Column("limit_dollars", sa.Numeric(), nullable=False),
        sa.Column("reason", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("requested_by_email", sa.String(), nullable=True),
        sa.Column("decided_by_email", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    open_request = sa.text("status = 'pending'")
    op.create_index(
        "one_open_key_request_per_project",
        "project_key_request",
        ["project_id"],
        unique=True,
        postgresql_where=open_request,
        sqlite_where=open_request,
    )
    op.create_table(
        "project_key",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.Column("verifier_hash", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("gateway_sync_pending", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("gateway_changed_at_us", sa.BigInteger(), nullable=True),
        sa.Column("gateway_operation", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("verifier_hash"),
    )
    op.create_index("ix_project_key_project_id", "project_key", ["project_id"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_project_key_project_id", table_name="project_key")
    op.drop_table("project_key")
    op.drop_table("project_key_request")
