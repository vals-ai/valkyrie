from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b37f3cf62988"
down_revision: str | Sequence[str] | None = "e9f5a2c7d6b1"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_table("wallet_settings")
    op.drop_index("ix_wallet_credit_org_id", table_name="wallet_credit")
    op.drop_table("wallet_credit")


def downgrade() -> None:
    op.create_table(
        "wallet_credit",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("org_id", sa.Uuid(), sa.ForeignKey("org.id"), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("amount_usd", sa.Numeric(14, 2), nullable=False),
        sa.Column("stripe_payment_intent_id", sa.String(), nullable=True, unique=True),
        sa.Column("detail", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_wallet_credit_org_id", "wallet_credit", ["org_id"])
    op.create_table(
        "wallet_settings",
        sa.Column("org_id", sa.Uuid(), sa.ForeignKey("org.id"), primary_key=True),
        sa.Column("auto_top_up_below_usd", sa.Numeric(14, 2), nullable=False),
        sa.Column("auto_top_up_to_usd", sa.Numeric(14, 2), nullable=False),
        sa.Column("auto_top_up_failed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("auto_top_up_failure", sa.String(), nullable=True),
    )
