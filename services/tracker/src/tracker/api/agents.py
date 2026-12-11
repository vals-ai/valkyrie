from __future__ import annotations

import asyncio
import logging
import tempfile
import zipfile
import zlib
from collections.abc import AsyncIterator, Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Annotated, BinaryIO

import yaml
from botocore.exceptions import ClientError
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse

from tracker.api.builtin import require_mutable
from tracker import config
from tracker.agent.archive import ArchiveLimitError, read_agent_contract, validate_agent_archive
from tracker.agent.schemas import AgentContractSummary, validate_agent_name
from tracker.services.datasets.oracle import ORACLE_AGENT
from tracker.api.dependencies import AgentLibraryRuntimeDependency
from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.auth.identity import RequestIdentity, get_current_org, get_current_starter
from tracker.database.models import AgentLibraryEntry, Org
from tracker.database.session import database_call
from tracker.api.download import local_file_response, resolve_download_url
from tracker.exceptions import S3Error
from tracker.repositories.agent_library import AgentLibraryRepositoryDependency
from tracker.repositories.organization import OrganizationRepository, OrganizationRepositoryDependency
from tracker.runtime.artifacts import agent_bundle_key
from tracker.services.agents import default_uploader
from tracker.services.gateway.keys import selects_project_gateway_key
from tracker.types import AgentDownloadURLResponse, AgentEntry, AgentsResponse, ErrorMessage

PRESIGNED_URL_EXPIRES_SECONDS = 300
logger = logging.getLogger(__name__)
router = APIRouter(prefix="/agents")


async def _default_uploader(organizations: OrganizationRepository, org: Org) -> str:
    contact = await database_call(lambda: organizations.billing_contact(org.id))
    try:
        return await default_uploader(org, contact.email if contact else None)
    except Exception:
        logger.warning("Could not load the members of org %s", org.name, exc_info=True)
        return contact.email if contact else org.name


def _agent_key(name: str) -> str:
    try:
        validate_agent_name(name)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error

    return agent_bundle_key(name)


@contextmanager
def _storage_errors() -> Generator[None, None, None]:
    try:
        yield
    except FileExistsError as error:
        raise HTTPException(status_code=409, detail="Agent already exists") from error
    except FileNotFoundError as error:
        raise HTTPException(status_code=404, detail="Agent not found") from error
    except PermissionError as error:
        raise HTTPException(status_code=403, detail="Agent storage permission denied") from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except S3Error as error:
        cause = error.__cause__
        if isinstance(cause, ClientError) and (
            cause.response.get("Error", {}).get("Code") in {"AccessDenied", "Forbidden", "403"}
            or cause.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 403
        ):
            raise HTTPException(
                status_code=403,
                detail="Agent library storage permission denied; check the deployment's S3 permissions",
            ) from error
        logger.exception("Agent library storage operation failed")
        raise HTTPException(status_code=502, detail="Agent library storage operation failed") from error


async def _file_chunks(stream: BinaryIO) -> AsyncIterator[bytes]:
    while chunk := await asyncio.to_thread(stream.read, 1024 * 1024):
        yield chunk


@router.get(
    "",
    response_model=AgentsResponse,
    description="List the agents in the organization's agent library with each agent's secret names and uploader, with optional fuzzy search.",
)
async def list_agents_endpoint(
    repository: AgentLibraryRepositoryDependency,
    org: Org = Depends(get_current_org),
    q: str | None = None,
) -> AgentsResponse:
    entries = await database_call(lambda: repository.list_all(org.id, q=q))

    return AgentsResponse(
        agents=[
            AgentEntry(
                name=entry.name,
                last_modified=str(entry.last_modified) if entry.last_modified else None,
                secret_names=entry.secret_names,
                uploaded_by=entry.uploaded_by_email,
                source_url=entry.source_url,
                builtin_key=entry.builtin_key,
            )
            for entry in entries
        ]
    )


@router.get(
    "/{name}/download-url",
    response_model=AgentDownloadURLResponse,
    description="Return a download URL for the authorized agent.",
)
async def get_agent_download_url(
    name: str,
    runtime: AgentLibraryRuntimeDependency,
    request: Request,
    download: bool = False,
) -> AgentDownloadURLResponse | FileResponse:
    key = _agent_key(name)
    with _storage_errors():
        if not await runtime.objects.exists(key):
            raise HTTPException(status_code=404, detail=f"Agent '{name}' not found in S3")
        if download:
            response = local_file_response(runtime.objects, key, filename=f"{name}.zip", media_type="application/zip")
            if response is not None:
                return response
        url, expires_in = await resolve_download_url(
            runtime.objects,
            key,
            request=request,
            route_name="get_agent_download_url",
            route_params={"name": name},
            expires_in=PRESIGNED_URL_EXPIRES_SECONDS,
        )

    return AgentDownloadURLResponse(name=name, download_url=url, expires_in=expires_in)


@router.get(
    "/{name}/contract",
    response_model=AgentContractSummary,
    responses={
        403: {"description": "Storage permission denied"},
        404: {"description": "Agent not found"},
        422: {"description": "Stored agent archive has no readable contract"},
    },
    description="Return the parameters and secrets declared by an agent's stored contract.",
)
async def get_agent_contract(
    name: str,
    runtime: AgentLibraryRuntimeDependency,
    org: Org = Depends(get_current_org),
) -> AgentContractSummary:
    key = _agent_key(name)
    with tempfile.TemporaryFile() as stream:
        with _storage_errors():
            if not await runtime.objects.exists(key):
                raise HTTPException(status_code=404, detail=f"Agent '{name}' not found")
            async for chunk in runtime.objects.get_stream(key):
                await asyncio.to_thread(stream.write, chunk)
        await asyncio.to_thread(stream.seek, 0)
        try:
            summary = await asyncio.to_thread(read_agent_contract, stream, name)
        except (ValueError, zipfile.BadZipFile, yaml.YAMLError, zlib.error) as error:
            raise HTTPException(status_code=422, detail=f"Agent '{name}' has no readable contract") from error
    if await asyncio.to_thread(selects_project_gateway_key, org):
        return summary.model_copy(update={"project_gateway_secrets": [MODEL_GATEWAY_URL, MODEL_GATEWAY_API_KEY]})
    return summary


@router.put(
    "/{name}",
    response_model=AgentEntry,
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/zip": {
                    "schema": {"type": "string", "format": "binary"},
                }
            },
        }
    },
    responses={
        400: {"description": "Invalid agent archive, or a name reserved for a built-in agent"},
        403: {"description": "Storage permission denied"},
        409: {"model": ErrorMessage, "description": "The agent already exists, or it is built-in and read-only."},
        413: {"description": "Configured archive limit exceeded"},
    },
    description=(
        "Validate and publish an agent ZIP, optionally refusing to replace an existing alias. "
        "Record the contract's secret names, the uploader's email and the GitHub URL it was installed from."
    ),
)
async def push_agent_endpoint(
    name: str,
    request: Request,
    runtime: AgentLibraryRuntimeDependency,
    repository: AgentLibraryRepositoryDependency,
    organizations: OrganizationRepositoryDependency,
    source_url: Annotated[
        str | None,
        Query(pattern=r"^https://github\.com/\S+$", description="GitHub URL the agent was installed from."),
    ] = None,
    overwrite: bool = True,
    identity: RequestIdentity = Depends(get_current_starter),
) -> AgentEntry:
    require_mutable(await database_call(lambda: repository.get(identity.org.id, name)))
    key = _agent_key(name)
    if name == ORACLE_AGENT:
        raise HTTPException(
            status_code=400, detail=f"The name {ORACLE_AGENT!r} is reserved for the built-in oracle agent"
        )
    if request.headers.get("content-type", "").split(";", 1)[0].lower() != "application/zip":
        raise HTTPException(status_code=415, detail="Expected application/zip")
    if (content_length := request.headers.get("content-length")) is not None:
        try:
            declared_bytes = int(content_length)
        except ValueError as error:
            raise HTTPException(status_code=400, detail="Invalid Content-Length") from error
        if declared_bytes < 0:
            raise HTTPException(status_code=400, detail="Invalid Content-Length")
        if declared_bytes > config.AGENT_UPLOAD_MAX_BYTES:
            raise HTTPException(status_code=413, detail="Agent upload exceeds AGENT_UPLOAD_MAX_BYTES")

    with tempfile.TemporaryFile() as stream:
        uploaded_bytes = 0
        async for chunk in request.stream():
            uploaded_bytes += len(chunk)
            if uploaded_bytes > config.AGENT_UPLOAD_MAX_BYTES:
                raise HTTPException(status_code=413, detail="Agent upload exceeds AGENT_UPLOAD_MAX_BYTES")
            await asyncio.to_thread(stream.write, chunk)
        await asyncio.to_thread(stream.seek, 0)
        try:
            contract = await asyncio.to_thread(validate_agent_archive, stream, name)
        except ArchiveLimitError as error:
            raise HTTPException(status_code=413, detail=str(error)) from error
        except (
            ValueError,
            zipfile.BadZipFile,
            RuntimeError,
            yaml.YAMLError,
            zlib.error,
        ) as error:
            raise HTTPException(status_code=400, detail="Invalid agent archive or contract") from error
        await database_call(lambda: organizations.lock_by_id(identity.org.id))
        require_mutable(await database_call(lambda: repository.get(identity.org.id, name)))
        with _storage_errors():
            await runtime.objects.put_stream(key, _file_chunks(stream), overwrite=overwrite)
    secret_names = sorted(contract.secrets)
    uploaded_by = identity.email or await _default_uploader(organizations, identity.org)
    last_modified = datetime.now(UTC)
    await database_call(
        lambda: repository.save(
            AgentLibraryEntry(
                org_id=identity.org.id,
                name=name,
                secret_names=secret_names,
                uploaded_by_email=uploaded_by,
                source_url=source_url,
                last_modified=last_modified,
            )
        )
    )

    return AgentEntry(
        name=name,
        last_modified=str(last_modified),
        secret_names=secret_names,
        uploaded_by=uploaded_by,
        source_url=source_url,
    )


@router.delete(
    "/{name}",
    response_model=AgentEntry,
    responses={
        403: {"description": "Storage permission denied"},
        404: {"description": "Agent not found"},
        409: {"model": ErrorMessage, "description": "The agent is built-in and read-only."},
    },
    description="Remove an agent and its ZIP from the organization's agent library.",
)
async def remove_agent_endpoint(
    name: str,
    runtime: AgentLibraryRuntimeDependency,
    repository: AgentLibraryRepositoryDependency,
    organizations: OrganizationRepositoryDependency,
    org: Org = Depends(get_current_org),
) -> AgentEntry:
    await database_call(lambda: organizations.lock_by_id(org.id))
    key = _agent_key(name)
    entry = await database_call(lambda: repository.get(org.id, name))
    require_mutable(entry)
    with _storage_errors():
        stored = await runtime.objects.exists(key)
        if not stored and entry is None:
            raise HTTPException(status_code=404, detail=f"Agent '{name}' not found in S3")
        if stored:
            await runtime.objects.delete(key)
    await database_call(lambda: repository.delete(org.id, name))
    if entry is None:
        return AgentEntry(name=name, secret_names=[], uploaded_by=await _default_uploader(organizations, org))

    return AgentEntry(
        name=name, secret_names=entry.secret_names, uploaded_by=entry.uploaded_by_email, source_url=entry.source_url
    )
