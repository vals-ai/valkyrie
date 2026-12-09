import sqlalchemy as sa
from alembic import op

revision: str = "a3f8c2d6e1b9"
down_revision: str = "d8f41c6327ae"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "agent_library_entry",
        sa.Column("org_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("secret_names", sa.JSON(), nullable=False),
        sa.Column("uploaded_by_email", sa.String(), nullable=False),
        sa.ForeignKeyConstraint(["org_id"], ["org.id"]),
        sa.PrimaryKeyConstraint("org_id", "name"),
    )


def downgrade() -> None:
    op.drop_table("agent_library_entry")
