from datetime import UTC, datetime

from sqlalchemy import Connection, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from projects.gateway import LegacyGatewayService
from projects.models import Service


def import_services(connection: Connection, services: list[LegacyGatewayService]) -> int:
    if len({item.id for item in services}) != len(services):
        raise SystemExit("Gateway returned duplicate service IDs. Nothing was written.")

    inserted = 0
    now = datetime.now(UTC)
    insert = pg_insert if connection.dialect.name == "postgresql" else sqlite_insert
    for item in sorted(services, key=lambda service: service.id):
        row = insert(Service).values(
            id=item.id, name=item.name, created_by_subject="legacy-gateway-import", created_at=now
        )
        inserted_id = connection.scalar(row.on_conflict_do_nothing().returning(Service.id))
        if inserted_id is not None:
            inserted += 1
        elif connection.scalar(select(Service.name).where(Service.id == item.id)) != item.name:
            raise SystemExit(f"Gateway service {item.id} conflicts with the Projects registry. Nothing was written.")

    return inserted


if __name__ == "__main__":
    raise SystemExit("Run python -m projects.migrate_gateway_keys to import services and keys together.")
