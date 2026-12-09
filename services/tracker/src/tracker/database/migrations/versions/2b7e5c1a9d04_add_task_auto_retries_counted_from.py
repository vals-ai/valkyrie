"""Add the time a task's automatic retry budget starts.

Revision ID: 2b7e5c1a9d04
Revises: 8c4f1a2e9b31
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "2b7e5c1a9d04"
down_revision: Union[str, Sequence[str], None] = "8c4f1a2e9b31"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.add_column("task", sa.Column("auto_retries_counted_from", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.drop_column("task", "auto_retries_counted_from")
