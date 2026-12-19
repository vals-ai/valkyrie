import sqlalchemy as sa
from alembic import op

revision = "0019"
down_revision = "0018"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("project_key", sa.Column("issued_in_projects", sa.Boolean(), nullable=True))


def downgrade() -> None:
    if op.get_bind().scalar(sa.text("SELECT 1 FROM project_key WHERE issued_in_projects IS NOT NULL LIMIT 1")):
        raise RuntimeError("Downgrade would erase key origins.")
    op.drop_column("project_key", "issued_in_projects")
