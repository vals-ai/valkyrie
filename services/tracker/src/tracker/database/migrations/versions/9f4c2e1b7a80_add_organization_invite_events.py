"""Record organization invitation sends for durable rate limiting.

Revision ID: 9f4c2e1b7a80
Revises: a9e3c5b7d1f2
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "9f4c2e1b7a80"
down_revision: str | Sequence[str] | None = "a9e3c5b7d1f2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "organization_invite_event",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("organization", sa.String(), nullable=False),
        sa.Column("invited_by", sa.String(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_organization_invite_event_organization", "organization_invite_event", ["organization"])
    op.create_index("ix_organization_invite_event_invited_by", "organization_invite_event", ["invited_by"])
    op.create_index("ix_organization_invite_event_created_at", "organization_invite_event", ["created_at"])


def downgrade() -> None:
    op.drop_index("ix_organization_invite_event_created_at", table_name="organization_invite_event")
    op.drop_index("ix_organization_invite_event_invited_by", table_name="organization_invite_event")
    op.drop_index("ix_organization_invite_event_organization", table_name="organization_invite_event")
    op.drop_table("organization_invite_event")
