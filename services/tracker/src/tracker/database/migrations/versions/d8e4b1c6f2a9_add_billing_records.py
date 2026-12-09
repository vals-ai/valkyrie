"""Record error result attempts, self-serve orgs' billing contacts, and their prepaid wallets.

Revision ID: d8e4b1c6f2a9
Revises: 2b7e5c1a9d04
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d8e4b1c6f2a9"
down_revision: str | Sequence[str] | None = "2b7e5c1a9d04"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add the error result attempt column and the billing contact, run charge and wallet tables."""
    op.add_column("errorresult", sa.Column("attempt_id", sa.String(), nullable=True))
    op.create_table(
        "org_billing_contact",
        sa.Column("org_id", sa.Uuid(), sa.ForeignKey("org.id"), primary_key=True),
        sa.Column("email", sa.String(), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_table(
        "run_charge",
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("benchmark.id"), primary_key=True),
        sa.Column("part", sa.String(), primary_key=True),
        sa.Column("org_id", sa.Uuid(), sa.ForeignKey("org.id"), nullable=False),
        sa.Column("cost_usd", sa.Numeric(20, 10), nullable=False),
        sa.Column("billed_usd", sa.Numeric(14, 2), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_run_charge_org_id", "run_charge", ["org_id"])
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


def downgrade() -> None:
    """Drop the wallet, run charge and billing contact tables and the error result attempt column."""
    op.drop_table("wallet_settings")
    op.drop_index("ix_wallet_credit_org_id", table_name="wallet_credit")
    op.drop_table("wallet_credit")
    op.drop_index("ix_run_charge_org_id", table_name="run_charge")
    op.drop_table("run_charge")
    op.drop_column("errorresult", "attempt_id")
    op.drop_table("org_billing_contact")
