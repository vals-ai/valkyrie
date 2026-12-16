from collections.abc import Sequence

from alembic import op

revision: str = "0005"
down_revision: str | Sequence[str] | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index("ix_project_org_id", "project", ["org_id", "id"])
    op.create_index("ix_limit_request_project_created", "project_limit_request", ["project_id", "created_at"])
    op.create_index("ix_limit_request_project_status", "project_limit_request", ["project_id", "status"])


def downgrade() -> None:
    op.drop_index("ix_limit_request_project_status", table_name="project_limit_request")
    op.drop_index("ix_limit_request_project_created", table_name="project_limit_request")
    op.drop_index("ix_project_org_id", table_name="project")
