from collections.abc import Sequence
from datetime import UTC, datetime

import sqlalchemy as sa
from alembic import op

from tracker.secret_access import is_valsmith_org, may_use_shared_secrets

revision: str = "23a862624639"
down_revision: str | Sequence[str] | None = "f4c8a2d6e1b9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_org_billing_contact = sa.table(
    "org_billing_contact",
    sa.column("org_id", sa.Uuid()),
    sa.column("email", sa.String()),
    sa.column("started_at", sa.DateTime(timezone=True)),
)

_FIRST_STARTERS = sa.text(
    "SELECT DISTINCT ON (benchmark.org_id) benchmark.org_id, org.name, benchmark.started_by_email "
    "FROM benchmark JOIN org ON org.id = benchmark.org_id "
    "WHERE lower(benchmark.started_by_email) LIKE '%@vals.ai' "
    "AND NOT EXISTS (SELECT 1 FROM org_billing_contact WHERE org_billing_contact.org_id = benchmark.org_id) "
    "ORDER BY benchmark.org_id, benchmark.started_at, benchmark.started_by_email"
)


def upgrade() -> None:
    connection = op.get_bind()
    started_at = datetime.now(UTC)
    contacts = [
        {"org_id": org_id, "email": email, "started_at": started_at}
        for org_id, name, email in connection.execute(_FIRST_STARTERS)
        if may_use_shared_secrets(name) and not is_valsmith_org(name)
    ]
    if contacts:
        op.bulk_insert(_org_billing_contact, contacts)


def downgrade() -> None:
    pass
