from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d47b6c8e012f"
down_revision: str | Sequence[str] | None = "c3a1f7b8e2d4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table("accesskeyrevocation", sa.Column("key_id", sa.String(), primary_key=True))


def downgrade() -> None:
    op.execute("LOCK TABLE accesskeyrevocation IN ACCESS EXCLUSIVE MODE NOWAIT")
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM accesskeyrevocation) THEN
                RAISE EXCEPTION 'Refusing to discard access key revocations. Retain the schema and roll forward.';
            END IF;
        END $$
        """
    )
    op.drop_table("accesskeyrevocation")
