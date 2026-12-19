from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0018"
down_revision: str | Sequence[str] | None = "0017"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("project_key", sa.Column("root_service_id", sa.Uuid(), nullable=True))


def downgrade() -> None:
    if op.get_bind().scalar(sa.text("SELECT 1 FROM project_key WHERE root_service_id IS NOT NULL LIMIT 1")):
        raise RuntimeError("Downgrade would erase original Gateway owners.")
    op.drop_column("project_key", "root_service_id")
