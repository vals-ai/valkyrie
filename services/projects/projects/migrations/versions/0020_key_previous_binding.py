import sqlalchemy as sa
from alembic import op

revision = "0020"
down_revision = "0019"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("project_key", sa.Column("gateway_previous_binding", sa.String(), nullable=True))


def downgrade() -> None:
    if op.get_bind().scalar(sa.text("SELECT 1 FROM project_key WHERE gateway_previous_binding IS NOT NULL LIMIT 1")):
        raise RuntimeError("Downgrade would erase pending key rotations.")
    op.drop_column("project_key", "gateway_previous_binding")
