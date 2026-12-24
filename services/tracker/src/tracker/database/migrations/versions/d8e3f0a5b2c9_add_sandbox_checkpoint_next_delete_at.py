import sqlalchemy as sa
from alembic import op

revision: str = "d8e3f0a5b2c9"
down_revision: str = "c7d2e9f4a1b8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.add_column("sandbox_checkpoint", sa.Column("next_delete_at", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.drop_column("sandbox_checkpoint", "next_delete_at")
