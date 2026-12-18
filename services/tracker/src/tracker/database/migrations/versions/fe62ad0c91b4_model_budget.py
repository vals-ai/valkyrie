import sqlalchemy as sa
from alembic import op

revision: str = "fe62ad0c91b4"
down_revision: str = "d47b6c8e012f"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.create_table(
        "model_budget_policy_state",
        sa.Column("model_key", sa.String(), primary_key=True),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("policy_revision", sa.BigInteger(), nullable=True),
        sa.Column("quota_key", sa.String(), nullable=True),
        sa.Column("pause_reason", sa.String(), nullable=True),
    )
    op.create_table(
        "model_budget_attempt_outcome",
        sa.Column("task_row_id", sa.Uuid(), sa.ForeignKey("task.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("attempt_id", sa.String(), primary_key=True),
        sa.Column("model_key", sa.String(), nullable=False),
        sa.Column("workload_key", sa.String(), nullable=False),
        sa.Column("adopted", sa.Boolean(), nullable=False),
    )
    op.create_table(
        "model_budget_attempt_finish",
        sa.Column("task_row_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_id", sa.String(), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("startup_history", sa.JSON(), nullable=True),
        sa.ForeignKeyConstraint(["task_row_id"], ["task.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("task_row_id", "attempt_id"),
    )
    op.add_column("benchmark", sa.Column("model_budget_binding", sa.JSON(), nullable=True))
    op.add_column("executordispatch", sa.Column("model_budget_scope", sa.JSON(), nullable=True))
    op.add_column("task", sa.Column("model_budget_grant_generation", sa.Integer(), nullable=True))
    op.add_column("task", sa.Column("model_budget_grant_binding", sa.JSON(), nullable=True))
    op.add_column("task", sa.Column("model_budget_direct_grant_token", sa.Uuid(), nullable=True))
    op.add_column("task", sa.Column("model_budget_dispatch_id", sa.Uuid(), nullable=True))
    op.add_column("task", sa.Column("daytona_create_marker", sa.JSON(), nullable=True))
    op.add_column("task", sa.Column("admission_wait_reason", sa.String(), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.drop_column("benchmark", "model_budget_binding")
    op.drop_column("executordispatch", "model_budget_scope")
    op.drop_column("task", "admission_wait_reason")
    op.drop_column("task", "daytona_create_marker")
    op.drop_column("task", "model_budget_dispatch_id")
    op.drop_column("task", "model_budget_direct_grant_token")
    op.drop_column("task", "model_budget_grant_binding")
    op.drop_column("task", "model_budget_grant_generation")
    op.drop_table("model_budget_attempt_finish")
    op.drop_table("model_budget_attempt_outcome")
    op.drop_table("model_budget_policy_state")
