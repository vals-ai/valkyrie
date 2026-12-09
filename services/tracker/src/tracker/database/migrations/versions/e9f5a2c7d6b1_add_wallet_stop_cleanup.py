from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "e9f5a2c7d6b1"
down_revision: str | Sequence[str] | None = "9c7e4b2a6d10"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "wallet_stop_cleanup",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("benchmark.id", ondelete="CASCADE"), nullable=False),
        sa.Column("sandbox_ids", sa.JSON(), nullable=False),
        sa.Column("attempt_ids", sa.JSON(), nullable=False),
        sa.Column("attempted_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_wallet_stop_cleanup_run_id", "wallet_stop_cleanup", ["run_id"])
    op.create_index("ix_wallet_stop_cleanup_attempted_at_id", "wallet_stop_cleanup", ["attempted_at", "id"])


def downgrade() -> None:
    op.drop_table("wallet_stop_cleanup")
