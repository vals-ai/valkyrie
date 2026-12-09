import sqlalchemy as sa
from alembic import op

revision: str = "c4e9a1f7b2d5"
down_revision: str = "a3f8c2d6e1b9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("agent_library_entry", sa.Column("source_url", sa.String(), nullable=True))


def downgrade() -> None:
    op.drop_column("agent_library_entry", "source_url")
