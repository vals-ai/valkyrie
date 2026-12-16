from uuid import uuid4

import httpx
from fastapi import HTTPException
from sqlmodel import Session

from tracker.api.secrets import secret_store
from tracker.auth.identity import RequestIdentity
from tracker.aws.secrets import SecretsManagerStore
from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.clients.model_gateway.tenant import gateway_registry, mint_gateway_lease
from tracker.config import PASSKEY_ORGS
from tracker.database.session import database_call
from tracker.exceptions import ModelGatewayConfigurationError
from tracker.repositories.project import ProjectRepository
from tracker.repositories.run_hold import RunHoldRepository
from tracker.runtime.secrets import resolve_secrets
from tracker.services.gateway.keys import prepare_project_gateway_key, selects_project_gateway_key
from tracker.services.gateway.tokens import validate_gateway_destination
from tracker.types import GatewaySessionResponse


GATEWAY_SESSION_TTL_SECONDS = 12 * 60 * 60


def _prepare_secret_refs(
    handle: str, identity: RequestIdentity, session: Session, store: SecretsManagerStore
) -> dict[str, str]:
    try:
        project = ProjectRepository(session).get(identity.org.id, handle)
        if project is None:
            raise HTTPException(status_code=404, detail=f"Project '{handle}' not found")
        if project.archived_at is not None:
            raise HTTPException(
                status_code=409,
                detail=f"Project '{project.handle}' is archived, so new runs can't use it; unarchive it first",
            )
        if (hold := RunHoldRepository(session).get(identity.org.id)) is not None:
            raise HTTPException(status_code=409, detail=f"Org runs are on hold: {hold.reason}")
        if not selects_project_gateway_key(identity.org):
            raise HTTPException(
                status_code=409, detail=f"Org {identity.org.name} has no automatic project Gateway keys"
            )
        return prepare_project_gateway_key(session.get_bind(), project, identity.org, store)
    finally:
        session.close()


async def create_gateway_session(
    handle: str, models: list[str], identity: RequestIdentity, session: Session
) -> GatewaySessionResponse:
    if (
        identity.org.name not in PASSKEY_ORGS
        or identity.email is None
        or identity.access_key_id is not None
        or not identity.passkey
    ):
        raise HTTPException(
            status_code=403, detail="Gateway sessions require a passkey login in an enabled organization"
        )
    store = secret_store(identity.org)
    secrets = await resolve_secrets(
        await database_call(lambda: _prepare_secret_refs(handle, identity, session, store)), store
    )
    url = validate_gateway_destination(secrets[MODEL_GATEWAY_URL], org_name=identity.org.name)
    api_key = secrets[MODEL_GATEWAY_API_KEY]
    try:
        lease = await mint_gateway_lease(
            url,
            api_key,
            run_id=f"session:{uuid4()}",
            task_id="interactive",
            attempt_id=str(uuid4()),
            allowed_models=models,
            identity={"email": identity.email, "agent_name": "interactive"},
            egress="*",
            operations=["passthrough"],
            ttl_seconds=GATEWAY_SESSION_TTL_SECONDS,
            allow_provider_tools=False,
        )
    except ModelGatewayConfigurationError as error:
        raise HTTPException(status_code=403 if error.status_code == 403 else 400, detail=str(error)) from error
    except httpx.HTTPError as error:
        raise HTTPException(status_code=503, detail="Model Gateway unavailable, try again") from error
    registry = await gateway_registry(url, api_key)
    return GatewaySessionResponse(
        gateway_url=url,
        token=lease.token,
        lease_id=lease.lease_id,
        expires_at=lease.expires_at,
        provider_models={
            model: resolved
            for model in models
            if registry is not None and (resolved := registry.provider_model(model)) is not None
        },
    )
