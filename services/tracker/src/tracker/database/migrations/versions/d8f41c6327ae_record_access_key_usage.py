from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d8f41c6327ae"
down_revision: str | Sequence[str] | None = "c4d8e2f6a1b9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "access_key_usage",
        sa.Column("organization", sa.String(), nullable=False),
        sa.Column("key_id", sa.String(), nullable=False),
        sa.Column("last_used_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("organization", "key_id"),
    )


def downgrade() -> None:
    op.drop_table("access_key_usage")
