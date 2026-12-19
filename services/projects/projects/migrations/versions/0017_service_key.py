from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0017"
down_revision: str | Sequence[str] | None = "0016a"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.batch_alter_table("project_key") as batch:
        batch.add_column(sa.Column("service_id", sa.Uuid(), nullable=True))
        batch.create_foreign_key("project_key_service_id_fkey", "service", ["service_id"], ["id"])


def downgrade() -> None:
    service_keys = op.get_bind().scalar(sa.text("SELECT COUNT(*) FROM project_key WHERE kind = 'service'"))
    if service_keys:
        raise RuntimeError(
            f"{service_keys} service keys exist and may be live at the Gateway. Revoke them and remove their rows first."
        )
    with op.batch_alter_table("project_key") as batch:
        batch.drop_constraint("project_key_service_id_fkey", type_="foreignkey")
        batch.drop_column("service_id")
