from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c4d8e2f6a1b9"
down_revision: str | Sequence[str] | None = "b37f3cf62988"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "org_run_hold",
        sa.Column("org_id", sa.Uuid(), sa.ForeignKey("org.id"), primary_key=True),
        sa.Column("reason", sa.String(), nullable=False),
        sa.Column("held_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("org_run_hold")
