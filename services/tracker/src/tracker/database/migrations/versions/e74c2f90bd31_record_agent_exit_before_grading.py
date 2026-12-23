import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "e74c2f90bd31"
down_revision: str = "c7d2e9f4a1b8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.add_column(
        "taskbreakdown",
        sa.Column("agent_caused_exit_reason", postgresql.ENUM(name="agentcausedexitreason", create_type=False)),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.drop_column("taskbreakdown", "agent_caused_exit_reason")
