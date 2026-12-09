"""Add the hosts a strict egress proxy policy holds to GET and HEAD.

Revision ID: b7c1d2e3f4a5
Revises: d8e4b1c6f2a9
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b7c1d2e3f4a5"
down_revision: str | Sequence[str] | None = "d8e4b1c6f2a9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "egress_proxy_policy",
        sa.Column("held_domains", sa.JSON(), server_default=sa.text("'[]'"), nullable=False),
    )


def downgrade() -> None:
    op.drop_column("egress_proxy_policy", "held_domains")
