from collections.abc import Sequence
from datetime import UTC, datetime

import sqlalchemy as sa
from alembic import op

revision: str = "0015"
down_revision: str | Sequence[str] | None = "0013"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table("personal_key_owner_lock", sa.Column("subject", sa.String(), primary_key=True))
    with op.batch_alter_table("project_key") as batch:
        batch.add_column(sa.Column("owner_verified_at", sa.DateTime(timezone=True), nullable=True))
        batch.add_column(sa.Column("suspended_at", sa.DateTime(timezone=True), nullable=True))
    op.create_index("ix_project_key_owner_subject", "project_key", ["owner_subject"], unique=False)
    op.execute(
        sa.text("UPDATE project_key SET owner_verified_at = :now WHERE kind = 'personal' AND owner_verified_at IS NULL")
        .bindparams(sa.bindparam("now", type_=sa.DateTime(timezone=True)))
        .params(now=datetime.now(UTC))
    )


def downgrade() -> None:
    suspended = op.get_bind().scalar(
        sa.text("SELECT COUNT(*) FROM project_key WHERE suspended_at IS NOT NULL AND status <> 'revoked'")
    )
    if suspended:
        raise RuntimeError(
            f"{suspended} personal keys are suspended, and older code would turn them back on. Revoke them first."
        )
    op.drop_index("ix_project_key_owner_subject", table_name="project_key")
    with op.batch_alter_table("project_key") as batch:
        batch.drop_column("suspended_at")
        batch.drop_column("owner_verified_at")
    op.drop_table("personal_key_owner_lock")
