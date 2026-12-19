from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0015a"
down_revision: str | Sequence[str] | None = "0015"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("project_key", sa.Column("owner_issuer", sa.String(), nullable=True))


def downgrade() -> None:
    if op.get_bind().scalar(sa.text("SELECT 1 FROM project_key WHERE owner_issuer IS NOT NULL LIMIT 1")):
        raise RuntimeError("Downgrade would erase key owner identities.")
    op.drop_column("project_key", "owner_issuer")
