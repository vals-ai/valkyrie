from alembic import op
import sqlalchemy as sa

revision = "f6a1d9c3e8b2"
down_revision = "9f4c2e1b7a80"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    for table in ("agent_library_entry", "benchmark_definition", "dataset"):
        op.add_column(table, sa.Column("builtin_key", sa.String(), nullable=True))
    op.create_index("uq_agent_library_builtin", "agent_library_entry", ["org_id", "builtin_key"], unique=True)
    op.create_index("uq_benchmark_definition_builtin", "benchmark_definition", ["org_id", "builtin_key"], unique=True)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '1s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    op.drop_index("uq_benchmark_definition_builtin", table_name="benchmark_definition")
    op.drop_index("uq_agent_library_builtin", table_name="agent_library_entry")
    for table in ("dataset", "benchmark_definition", "agent_library_entry"):
        op.drop_column(table, "builtin_key")
