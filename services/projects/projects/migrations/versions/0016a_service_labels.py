from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0016a"
down_revision: str | Sequence[str] | None = "0016"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.batch_alter_table("service", naming_convention={"uq": "%(table_name)s_%(column_0_name)s_key"}) as batch:
        batch.drop_constraint("service_name_key", type_="unique")


def downgrade() -> None:
    if op.get_bind().scalar(sa.text("SELECT 1 FROM service GROUP BY name HAVING count(*) > 1 LIMIT 1")):
        raise RuntimeError("Distinct services share a name. Cannot restore unique names.")
    with op.batch_alter_table("service") as batch:
        batch.create_unique_constraint("service_name_key", ["name"])
