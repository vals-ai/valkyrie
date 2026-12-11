"""Track whether an organization has a saved payment method.

Revision ID: c3a1f7b8e2d4
Revises: f6a1d9c3e8b2
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c3a1f7b8e2d4"
down_revision: str | Sequence[str] | None = "f6a1d9c3e8b2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "org_billing_contact",
        sa.Column("has_payment_method", sa.Boolean(), nullable=False, server_default=sa.true()),
    )


def downgrade() -> None:
    op.drop_column("org_billing_contact", "has_payment_method")
