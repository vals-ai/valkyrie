from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "e3a7c1f9b5d2"
down_revision: str | Sequence[str] | None = "b8d4f2a6c9e3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "access_key_listing",
        sa.Column("organization", sa.String(), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("keys", sa.JSON(none_as_null=True), nullable=True),
        sa.Column("refreshed_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("organization"),
    )


def downgrade() -> None:
    op.drop_table("access_key_listing")
