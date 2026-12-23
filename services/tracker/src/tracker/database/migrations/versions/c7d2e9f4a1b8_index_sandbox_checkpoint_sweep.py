import sqlalchemy as sa
from alembic import op

revision: str = "c7d2e9f4a1b8"
down_revision: str = "b3c1d2e4f5a6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.create_index("ix_sandbox_checkpoint_created_at", "sandbox_checkpoint", ["created_at"])
    op.create_index(
        "ix_sandbox_checkpoint_expiry",
        "sandbox_checkpoint",
        ["expires_at"],
        postgresql_where=sa.text("deleted_at IS NULL"),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.drop_index("ix_sandbox_checkpoint_expiry", table_name="sandbox_checkpoint")
    op.drop_index("ix_sandbox_checkpoint_created_at", table_name="sandbox_checkpoint")
