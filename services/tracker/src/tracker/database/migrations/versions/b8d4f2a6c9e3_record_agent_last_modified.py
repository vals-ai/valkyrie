import asyncio
import os
from pathlib import Path

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from tracker.database.models import Org
from tracker.local import config as local_config
from tracker.services.agents import missing_agents, stored_agent_entries, stored_agent_times

revision: str = "b8d4f2a6c9e3"
down_revision: str = "a6c3e8f1d2b4"
branch_labels = None
depends_on = None

_agent_library_entry = sa.table(
    "agent_library_entry",
    sa.column("org_id", sa.Uuid()),
    sa.column("name", sa.String()),
    sa.column("secret_names", sa.JSON()),
    sa.column("uploaded_by_email", sa.String()),
    sa.column("last_modified", sa.DateTime(timezone=True)),
)

_UPLOADER = sa.text(
    "SELECT email FROM ("
    "SELECT email, 0 AS rank, started_at AS at FROM org_billing_contact WHERE org_id = :org_id "
    "UNION ALL SELECT started_by_email, 1, started_at FROM benchmark "
    "WHERE org_id = :org_id AND started_by_email IS NOT NULL"
    ") members ORDER BY rank, at, email LIMIT 1"
)


def upgrade() -> None:
    if local_path := os.environ.get("TRACKER_LOCAL_CONFIG"):
        local_config.configure(Path(local_path))
    connection = op.get_bind()
    orgs = [
        Org(id=org_id, name=name, storage_key=storage_key)
        for org_id, name, storage_key in connection.execute(
            sa.text("SELECT id, name, storage_key FROM org ORDER BY id")
        )
    ]
    known = {tuple(row) for row in connection.execute(sa.text("SELECT org_id, name FROM agent_library_entry"))}
    stored = asyncio.run(stored_agent_times(orgs))
    unrecorded = {org_id for org_id, agents in stored.items() if any((org_id, name) not in known for name in agents)}
    entries = asyncio.run(
        stored_agent_entries(
            [
                (org, connection.execute(_UPLOADER, {"org_id": org.id}).scalar() or org.name)
                for org in orgs
                if org.id in unrecorded
            ],
            known,
        )
    )

    op.add_column("agent_library_entry", sa.Column("last_modified", sa.DateTime(timezone=True), nullable=True))
    updates = [
        {"org_id": org_id, "name": name, "last_modified": last_modified}
        for org_id, agents in stored.items()
        for name, last_modified in agents.items()
        if (org_id, name) in known and last_modified is not None
    ]
    if updates:
        connection.execute(
            sa.text(
                "UPDATE agent_library_entry SET last_modified = :last_modified WHERE org_id = :org_id AND name = :name"
            ),
            updates,
        )
    unlisted = [(org_id, name) for org_id, name in known if org_id in stored and name not in stored[org_id]]
    if gone := asyncio.run(missing_agents(orgs, unlisted)):
        connection.execute(
            sa.text("DELETE FROM agent_library_entry WHERE org_id = :org_id AND name = :name"),
            [{"org_id": org_id, "name": name} for org_id, name in gone],
        )
    if entries:
        connection.execute(
            postgresql.insert(_agent_library_entry)
            .values(
                [
                    {
                        "org_id": entry.org_id,
                        "name": entry.name,
                        "secret_names": entry.secret_names,
                        "uploaded_by_email": entry.uploaded_by_email,
                        "last_modified": entry.last_modified,
                    }
                    for entry in entries
                ]
            )
            .on_conflict_do_nothing()
        )


def downgrade() -> None:
    op.drop_column("agent_library_entry", "last_modified")
