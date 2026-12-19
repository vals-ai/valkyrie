from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0013"
down_revision: str | Sequence[str] | None = "0010"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.batch_alter_table("project_key") as batch:
        batch.alter_column("verifier_hash", existing_type=sa.String(), nullable=True)
        batch.add_column(sa.Column("kind", sa.String(), nullable=False, server_default="project"))
        batch.add_column(sa.Column("owner_subject", sa.String(), nullable=True))
        batch.add_column(sa.Column("revision", sa.Integer(), nullable=False, server_default="1"))
        batch.add_column(sa.Column("display_name", sa.String(), nullable=True))
        batch.add_column(sa.Column("description", sa.String(), nullable=True))


def downgrade() -> None:
    personal = op.get_bind().scalar(sa.text("SELECT COUNT(*) FROM project_key WHERE kind = 'personal'"))
    if personal:
        raise RuntimeError(
            f"{personal} personal keys exist and may be live at the Gateway. Revoke them and remove their rows first."
        )
    with op.batch_alter_table("project_key") as batch:
        batch.drop_column("description")
        batch.drop_column("display_name")
        batch.drop_column("revision")
        batch.drop_column("owner_subject")
        batch.drop_column("kind")
        batch.alter_column("verifier_hash", existing_type=sa.String(), nullable=False)
