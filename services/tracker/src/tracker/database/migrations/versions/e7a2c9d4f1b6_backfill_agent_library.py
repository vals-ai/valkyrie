import asyncio
import os
from pathlib import Path
from uuid import UUID

import sqlalchemy as sa
from alembic import op

from tracker.database.models import Org
from tracker.local import config as local_config
from tracker.services.agents import stored_agent_entries

revision: str = "e7a2c9d4f1b6"
down_revision: str = "c4e9a1f7b2d5"
branch_labels = None
depends_on = None

_agent_library_entry = sa.table(
    "agent_library_entry",
    sa.column("org_id", sa.Uuid()),
    sa.column("name", sa.String()),
    sa.column("secret_names", sa.JSON()),
    sa.column("uploaded_by_email", sa.String()),
)


_UPLOADER = sa.text(
    "SELECT email FROM ("
    "SELECT email, 0 AS rank, started_at AS at FROM org_billing_contact WHERE org_id = :org_id "
    "UNION ALL SELECT started_by_email, 1, started_at FROM benchmark "
    "WHERE org_id = :org_id AND started_by_email IS NOT NULL"
    ") members ORDER BY rank, at, email LIMIT 1"
)


def default_uploader(connection: sa.Connection, org_id: UUID, name: str) -> str:
    return connection.execute(_UPLOADER, {"org_id": org_id, "name": name}).scalar() or name


def upgrade() -> None:
    if local_path := os.environ.get("TRACKER_LOCAL_CONFIG"):
        local_config.configure(Path(local_path))
    connection = op.get_bind()
    orgs = connection.execute(sa.text("SELECT id, name, storage_key FROM org ORDER BY id")).all()
    known = {tuple(row) for row in connection.execute(sa.text("SELECT org_id, name FROM agent_library_entry"))}
    entries = asyncio.run(
        stored_agent_entries(
            [
                (Org(id=org_id, name=name, storage_key=storage_key), default_uploader(connection, org_id, name))
                for org_id, name, storage_key in orgs
            ]
        )
    )
    rows = [
        {
            "org_id": entry.org_id,
            "name": entry.name,
            "secret_names": entry.secret_names,
            "uploaded_by_email": entry.uploaded_by_email,
        }
        for entry in entries
        if (entry.org_id, entry.name) not in known
    ]
    if rows:
        op.bulk_insert(_agent_library_entry, rows)


def downgrade() -> None:
    pass
