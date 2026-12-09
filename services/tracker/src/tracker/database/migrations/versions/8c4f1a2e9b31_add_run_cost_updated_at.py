from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "8c4f1a2e9b31"
down_revision: str | Sequence[str] | None = "3b9e7c41d2a8"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "run_cost",
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.create_index("ix_run_cost_updated_at_benchmark_id", "run_cost", ["updated_at", "benchmark_id"])
    op.add_column(
        "sandbox_unmatched_usage",
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.create_index(
        "ix_sandbox_unmatched_usage_updated_at",
        "sandbox_unmatched_usage",
        ["updated_at", "org_id", "secret_name", "hour"],
    )


def downgrade() -> None:
    op.drop_index("ix_sandbox_unmatched_usage_updated_at", table_name="sandbox_unmatched_usage")
    op.drop_column("sandbox_unmatched_usage", "updated_at")
    op.drop_index("ix_run_cost_updated_at_benchmark_id", table_name="run_cost")
    op.drop_column("run_cost", "updated_at")
