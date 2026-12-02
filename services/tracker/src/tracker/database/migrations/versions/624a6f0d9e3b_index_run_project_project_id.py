from collections.abc import Sequence

from alembic import op

revision: str = "624a6f0d9e3b"
down_revision: str | Sequence[str] | None = "8158c0d1e46f"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_INDEX_NAME = "ix_run_project_project_id"


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index(op.f(_INDEX_NAME), table_name="run_project", postgresql_concurrently=True, if_exists=True)
        op.create_index(op.f(_INDEX_NAME), "run_project", ["project_id"], postgresql_concurrently=True)


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index(op.f(_INDEX_NAME), table_name="run_project", postgresql_concurrently=True)
