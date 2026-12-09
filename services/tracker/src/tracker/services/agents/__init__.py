import asyncio
import itertools
import zipfile
import zlib
from collections.abc import Collection
from datetime import datetime
from typing import Any, BinaryIO, cast
from uuid import UUID

import yaml
from botocore.exceptions import ClientError

from tracker.agent.archive import read_agent_contract
from tracker.agent.schemas import validate_agent_name
from tracker.api.dependencies import get_agent_library_runtime
from tracker.clients.archive import ArchiveReadLimitError, ObjectRangeReader, RangeReader
from tracker.auth.descope import descope_management, user_tenant_roles
from tracker import config
from tracker.config import DESCOPE_ORG_ADMIN_ROLE
from tracker.database.models import AgentLibraryEntry, Org
from tracker.exceptions import S3Error
from tracker.local import config as local_config
from tracker.logging import get_logger
from tracker.runtime.artifacts import agent_bundle_key, list_agents
from tracker.runtime.storage import ObjectStore

logger = get_logger(__name__)
_USERS_PAGE_SIZE = 100


async def _tenant_users(org: Org) -> list[dict[str, Any]]:
    management: Any = descope_management()
    if management is None:
        return []
    users: list[dict[str, Any]] = []
    for page in itertools.count():
        response = await asyncio.to_thread(
            management.user.search_all, tenant_ids=[org.name], limit=_USERS_PAGE_SIZE, page=page
        )
        batch: list[dict[str, Any]] = response.get("users") or []
        users.extend(batch)
        if len(batch) < _USERS_PAGE_SIZE:
            return users
    return users


async def default_uploader(org: Org, billing_contact: str | None) -> str:
    members = sorted(
        (user for user in await _tenant_users(org) if user.get("email")),
        key=lambda user: (user.get("createdTime") or 0, user["email"]),
    )
    admins = [user for user in members if DESCOPE_ORG_ADMIN_ROLE in user_tenant_roles(user).get(org.name, ())]
    if admins:
        return admins[0]["email"]
    if billing_contact:
        return billing_contact
    return members[0]["email"] if members else org.name


def contract_secret_names(reader: RangeReader, name: str) -> list[str] | None:
    try:
        with reader:
            return sorted(read_agent_contract(cast(BinaryIO, reader), name).secrets)
    except (ValueError, zipfile.BadZipFile, RuntimeError, yaml.YAMLError, zlib.error, ArchiveReadLimitError):
        logger.warning("Agent %s has an unreadable contract", name, exc_info=True)
        return None


async def _read_secret_names(objects: ObjectStore, name: str) -> list[str]:
    key = agent_bundle_key(name)
    return (
        await asyncio.to_thread(
            contract_secret_names,
            ObjectRangeReader(objects, key, (await objects.stat(key)).size, asyncio.get_running_loop()),
            name,
        )
        or []
    )


def _shared_bucket_unavailable() -> bool:
    return config.AUTH_REQUIRED or bool(config.AWS_TENANT_ACCESS_ROLE_ARN) or not config.AWS_DEPLOYMENT_S3_BUCKET


def _is_agent_name(name: str) -> bool:
    try:
        validate_agent_name(name)
    except ValueError:
        return False
    return True


def _bucket_missing(error: S3Error) -> bool:
    cause = error.__cause__
    return isinstance(cause, ClientError) and cause.response.get("Error", {}).get("Code") == "NoSuchBucket"


async def _stored_agents(org: Org) -> tuple[ObjectStore, list[tuple[str, datetime | None]]] | None:
    if local_config.resources is None and not org.storage_key and _shared_bucket_unavailable():
        return None
    objects = get_agent_library_runtime(org).objects
    try:
        agents = await list_agents(objects)
    except S3Error as error:
        if not _bucket_missing(error):
            raise
        logger.warning("Agent library backfill skipped org %s because its bucket no longer exists", org.id)
        return None
    return objects, [(name, last_modified) for name, last_modified in agents if _is_agent_name(name)]


async def stored_agent_times(orgs: list[Org]) -> dict[UUID, dict[str, datetime | None]]:
    times: dict[UUID, dict[str, datetime | None]] = {}
    for org in orgs:
        if stored := await _stored_agents(org):
            times[org.id] = dict(stored[1])
    return times


async def missing_agents(orgs: list[Org], names: Collection[tuple[UUID, str]]) -> list[tuple[UUID, str]]:
    by_id = {org.id: org for org in orgs}
    return [
        (org_id, name)
        for org_id, name in names
        if _is_agent_name(name)
        and not await get_agent_library_runtime(by_id[org_id]).objects.exists(agent_bundle_key(name))
    ]


async def stored_agent_entries(
    orgs: list[tuple[Org, str]], known: Collection[tuple[UUID, str]] = ()
) -> list[AgentLibraryEntry]:
    entries: list[AgentLibraryEntry] = []
    for org, uploaded_by in orgs:
        if not (stored := await _stored_agents(org)):
            continue
        objects, agents = stored
        missing = [(name, last_modified) for name, last_modified in agents if (org.id, name) not in known]
        for name, last_modified in missing:
            entries.append(
                AgentLibraryEntry(
                    org_id=org.id,
                    name=name,
                    secret_names=await _read_secret_names(objects, name),
                    uploaded_by_email=uploaded_by,
                    last_modified=last_modified,
                )
            )
        if missing:
            logger.info("Agent library backfill found %d agents in org %s", len(missing), org.id)
    return entries
