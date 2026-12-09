from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "3b9e7c41d2a8"
down_revision: str | Sequence[str] | None = "b7e2c4a91f30"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "run_group",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("org_id", sa.Uuid(), nullable=False),
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("created_by_email", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("archived_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["org_id"], ["org.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_run_group_org_created_at_id", "run_group", ["org_id", sa.text("created_at DESC"), "id"])
    op.create_index(op.f("ix_run_group_project_id"), "run_group", ["project_id"])
    op.create_table(
        "run_variant",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("group_id", sa.Uuid(), nullable=False),
        sa.Column("identity", sa.String(), nullable=False),
        sa.Column("benchmark_name", sa.String(), nullable=False),
        sa.Column("dataset", sa.String(), nullable=True),
        sa.Column("dataset_version", sa.String(), nullable=True),
        sa.Column("agent_name", sa.String(), nullable=False),
        sa.Column("agent_release_id", sa.String(), nullable=True),
        sa.Column("model", sa.String(), nullable=True),
        sa.Column("settings", sa.JSON(), nullable=False),
        sa.ForeignKeyConstraint(["group_id"], ["run_group.id"]),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("group_id", "identity", name="uq_run_variant_group_identity"),
    )
    op.create_table(
        "run_launch",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("org_id", sa.Uuid(), nullable=False),
        sa.Column("group_id", sa.Uuid(), nullable=False),
        sa.Column("request_digest", sa.String(), nullable=False),
        sa.Column("created_by_email", sa.String(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["group_id"], ["run_group.id"]),
        sa.ForeignKeyConstraint(["org_id"], ["org.id"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(op.f("ix_run_launch_group_id"), "run_launch", ["group_id"])
    op.create_table(
        "phase_duration",
        sa.Column("org_id", sa.Uuid(), nullable=False),
        sa.Column("benchmark_name", sa.String(), nullable=False),
        sa.Column("phase", postgresql.ENUM(name="failurephase", create_type=False), nullable=False),
        sa.Column("p50_seconds", sa.Float(), nullable=False),
        sa.Column("p90_seconds", sa.Float(), nullable=False),
        sa.Column("samples", sa.Integer(), nullable=False),
        sa.Column("computed_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("org_id", "benchmark_name", "phase"),
    )
    op.add_column("task", sa.Column("phase_started_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("benchmark", sa.Column("group_id", sa.Uuid(), sa.ForeignKey("run_group.id"), nullable=True))
    op.add_column("benchmark", sa.Column("variant_id", sa.Uuid(), sa.ForeignKey("run_variant.id"), nullable=True))
    with op.get_context().autocommit_block():
        op.create_index(op.f("ix_benchmark_group_id"), "benchmark", ["group_id"], postgresql_concurrently=True)
        op.create_index(op.f("ix_benchmark_variant_id"), "benchmark", ["variant_id"], postgresql_concurrently=True)


def downgrade() -> None:
    op.drop_index(op.f("ix_benchmark_variant_id"), table_name="benchmark")
    op.drop_index(op.f("ix_benchmark_group_id"), table_name="benchmark")
    op.drop_column("benchmark", "variant_id")
    op.drop_column("benchmark", "group_id")
    op.drop_column("task", "phase_started_at")
    op.drop_table("phase_duration")
    op.drop_index(op.f("ix_run_launch_group_id"), table_name="run_launch")
    op.drop_table("run_launch")
    op.drop_table("run_variant")
    op.drop_index(op.f("ix_run_group_project_id"), table_name="run_group")
    op.drop_index("ix_run_group_org_created_at_id", table_name="run_group")
    op.drop_table("run_group")
