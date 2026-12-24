from alembic import op
import sqlalchemy as sa

revision = "c194a7e2d610"
down_revision = "a6b1f4d8c3e7"
depends_on = None


def upgrade() -> None:
    op.add_column("model_budget_policy_state", sa.Column("pause_observed_at", sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.drop_column("model_budget_policy_state", "pause_observed_at")
