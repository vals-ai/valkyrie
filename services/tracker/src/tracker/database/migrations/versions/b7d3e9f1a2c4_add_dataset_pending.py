"""Hide datasets until their first upload publishes.

Revision ID: b7d3e9f1a2c4
Revises: 23a862624639
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "b7d3e9f1a2c4"
down_revision: Union[str, Sequence[str], None] = "23a862624639"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column("dataset", sa.Column("pending", sa.Boolean(), nullable=False, server_default=sa.text("false")))


def downgrade() -> None:
    op.drop_column("dataset", "pending")
