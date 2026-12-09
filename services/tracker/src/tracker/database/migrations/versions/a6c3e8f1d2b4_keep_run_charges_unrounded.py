from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "a6c3e8f1d2b4"
down_revision: str | Sequence[str] | None = "e7a2c9d4f1b6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column(
        "run_charge",
        "billed_usd",
        existing_type=sa.Numeric(14, 2),
        type_=sa.Numeric(20, 10),
        existing_nullable=False,
    )


def downgrade() -> None:
    op.alter_column(
        "run_charge",
        "billed_usd",
        existing_type=sa.Numeric(20, 10),
        type_=sa.Numeric(14, 2),
        existing_nullable=False,
    )
