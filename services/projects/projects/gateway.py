import hashlib
import json
import logging
import os
import secrets
from datetime import datetime
from enum import StrEnum
from functools import cache
from typing import TYPE_CHECKING, Literal
from uuid import UUID

import httpx
from pydantic import BaseModel, Field, StrictBool, TypeAdapter
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from projects.models import Project, ProjectLimit
from projects.schemas import ActiveGatewayKey, ActiveGatewayKeys
from projects.spend_upstreams import read_response

if TYPE_CHECKING:
    from mypy_boto3_secretsmanager import SecretsManagerClient
    from mypy_boto3_secretsmanager.type_defs import TagTypeDef

MACHINE_PATH = "/admin/managed-auth/machine"
LIMIT_EXCEEDED_PATH = MACHINE_PATH + "/projects/{}/limit-exceeded"
KEY_LIMIT_EXCEEDED_PATH = MACHINE_PATH + "/keys/{}/limit-exceeded"
LONG_TIMEOUT = httpx.Timeout(20.0, connect=2.0)
ORG_ID_TAG = "valkyrie:org-id"
TENANT_SECRET_ROOT = os.environ.get("TENANT_SECRET_ROOT", "valkyrie/tenants/")
TENANT_DATA_KMS_KEY_ID = os.environ.get("TENANT_DATA_KMS_KEY_ID") or None
TENANT_DATA_PRINCIPALS = tuple(
    principal.strip() for principal in os.environ.get("TENANT_DATA_PRINCIPALS", "").split(",") if principal.strip()
)
AWS_DEPLOYMENT_ACCOUNT_ID = os.environ.get("AWS_DEPLOYMENT_ACCOUNT_ID")
PRINCIPAL_GUARD_SID = "DenyOtherStagePrincipals"
POLICY_GUARD_SID = "DenyOtherStagePolicyChanges"
SECRET_POLICY_ACTIONS = ["secretsmanager:PutResourcePolicy", "secretsmanager:DeleteResourcePolicy"]
TIMEOUT_SECONDS = 5.0
BUDGET_TIMEOUT_SECONDS = 10.0
ANOTHER_VERIFIER = "Key is active with another verifier"
PROJECTS_GATEWAY_SERVICE_ID = UUID("32584911-eabe-4a55-b054-6300ab03e2e3")
NON_QUERYABLE_CATALOG_PROVIDERS = frozenset({"cursor", "decision", "devin", "factory", "tinker_decision"})

logger = logging.getLogger(__name__)


class KeyRequestStatus(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    DENIED = "denied"


class KeyStatus(StrEnum):
    PENDING_COLLECTION = "pending_collection"
    ACTIVE = "active"
    REVOKED = "revoked"


class VerifierOutcome(StrEnum):
    SET = "set"
    ANOTHER = "another"
    CHANGED = "changed"


def secret_name(org_id: UUID, key_id: UUID) -> str:
    return f"{TENANT_SECRET_ROOT}{org_id}/projects/gateway-keys/{key_id}"


def tracker_copy_name(org_id: UUID, key_id: UUID) -> str:
    return f"{TENANT_SECRET_ROOT}{org_id}/model-gateway-{key_id}"


def new_secret() -> str:
    return f"mgwk_{secrets.token_urlsafe(32)}"


def verifier(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


class RegistryMetadata(BaseModel):
    ignored_for_cost: StrictBool


class RegistryModel(BaseModel):
    metadata: RegistryMetadata


class Registry(BaseModel):
    models: dict[str, RegistryModel] = Field(min_length=1)


class CatalogMetadata(BaseModel):
    deprecated: bool = False
    internal_only: bool = False
    approved_identities_only: bool = False
    realtime: bool = False
    router: bool = False


class CatalogModel(BaseModel):
    label: str | None = None
    provider_name: str | None = None
    metadata: CatalogMetadata = Field(default_factory=CatalogMetadata)


class CatalogRegistry(BaseModel):
    models: dict[str, CatalogModel]


class RunTokenProject(BaseModel):
    org_id: UUID
    project_id: UUID


class LegacyGatewayService(BaseModel):
    id: UUID
    name: str


class GatewayClient:
    def __init__(self, url: str, machine_key: str) -> None:
        self._client = httpx.Client(
            base_url=url,
            headers={"Authorization": f"Bearer {machine_key}"},
            timeout=httpx.Timeout(TIMEOUT_SECONDS, connect=2.0),
        )

    def introspect_run_token(self, token: str) -> RunTokenProject | None:
        response = self._client.post(f"{MACHINE_PATH}/run-tokens/introspect", json={"run_token": token})
        if response.status_code == 401:
            return None

        return RunTokenProject.model_validate_json(response.raise_for_status().content)

    def managed_key_project(self, key_id: UUID) -> RunTokenProject | None:
        response = self._get(f"{MACHINE_PATH}/keys/{key_id}/project")
        if response.status_code == 404:
            return None
        return RunTokenProject.model_validate_json(response.raise_for_status().content)

    def active_keys(self, environment: str) -> list[ActiveGatewayKey]:
        response = self._client.get(
            f"{MACHINE_PATH}/keys", params={"project_environment": environment}, timeout=LONG_TIMEOUT
        )
        return ActiveGatewayKeys.validate_json(response.raise_for_status().content)

    def revoked_keys(self, environment: str) -> dict[UUID, UUID]:
        response = self._client.get(
            f"{MACHINE_PATH}/keys/revoked", params={"project_environment": environment}, timeout=LONG_TIMEOUT
        )
        return TypeAdapter(dict[UUID, UUID]).validate_json(response.raise_for_status().content)

    def services(self) -> list[LegacyGatewayService]:
        response = self._client.get(f"{MACHINE_PATH}/services")
        return TypeAdapter(list[LegacyGatewayService]).validate_json(response.raise_for_status().content)

    def put_limit_exceeded(
        self, project_id: UUID, evaluated_at: datetime, *, key: bool = False, expires_at: datetime | None = None
    ) -> None:
        body = {"evaluated_at": evaluated_at.isoformat()}
        if expires_at is not None:
            body["expires_at"] = expires_at.isoformat()
        _ = self._client.put(
            (KEY_LIMIT_EXCEEDED_PATH if key else LIMIT_EXCEEDED_PATH).format(project_id),
            json=body,
            timeout=LONG_TIMEOUT,
        ).raise_for_status()

    def delete_limit_exceeded(self, project_id: UUID, evaluated_at: datetime, *, key: bool = False) -> None:
        _ = self._client.delete(
            (KEY_LIMIT_EXCEEDED_PATH if key else LIMIT_EXCEEDED_PATH).format(project_id),
            params={"evaluated_at": evaluated_at.isoformat()},
            timeout=LONG_TIMEOUT,
        ).raise_for_status()

    def _get(self, path: str) -> httpx.Response:
        try:
            return self._client.get(path)
        except (httpx.ConnectError, httpx.TimeoutException):
            return self._client.get(path)

    def request_status(self, request_id: UUID) -> tuple[KeyRequestStatus, UUID | None]:
        response = self._get(f"{MACHINE_PATH}/requests/{request_id}")
        _ = response.raise_for_status()
        body = response.json()
        key_id = body.get("key_id")
        return KeyRequestStatus(body["status"]), UUID(key_id) if key_id else None

    def ignored_cost_models(self) -> tuple[str, ...]:
        response = self._get("/registry?include_deprecated=true")
        registry = read_response(response, Registry)
        return tuple(sorted(key for key, model in registry.models.items() if model.metadata.ignored_for_cost))

    def available_models(self, *, include_internal: bool = False) -> tuple[tuple[str, str | None], ...]:
        registry = read_response(self._get("/registry?include_alt_keys=false"), CatalogRegistry)
        return tuple(
            (key, model.label.strip() if model.label and model.label.strip() else None)
            for key, model in sorted(registry.models.items())
            if (model.provider_name or key.partition("/")[0]) not in NON_QUERYABLE_CATALOG_PROVIDERS
            and not model.metadata.deprecated
            and not model.metadata.realtime
            and not model.metadata.router
            and (include_internal or (not model.metadata.internal_only and not model.metadata.approved_identities_only))
        )

    def key_state(self, key_id: UUID) -> tuple[KeyStatus, int]:
        response = self._get(f"{MACHINE_PATH}/keys/{key_id}")
        _ = response.raise_for_status()
        body = response.json()
        return KeyStatus(body["status"]), int(body["revision"])

    def set_verifier(self, key_id: UUID, revision: int, verifier_hash: str) -> VerifierOutcome:
        response = self._client.post(
            f"{MACHINE_PATH}/keys/{key_id}/verifier",
            json={"expected_revision": revision, "verifier_hash": verifier_hash},
        )
        if response.status_code == 409:
            return (
                VerifierOutcome.ANOTHER
                if response.json().get("detail") == ANOTHER_VERIFIER
                else VerifierOutcome.CHANGED
            )
        _ = response.raise_for_status()
        return VerifierOutcome.SET

    def put_project_budget(self, project: Project, environment: str, limit: ProjectLimit) -> None:
        body = {
            "project_organization_id": str(project.org_id),
            "project_environment": environment,
            "limit_usd": str(limit.limit_dollars),
            "version": limit.version,
            "reason": limit.reason,
        }
        response = self._client.put(
            f"{MACHINE_PATH}/projects/{project.id}/budget", json=body, timeout=BUDGET_TIMEOUT_SECONDS
        )
        _ = response.raise_for_status()

    def activate_key(
        self,
        project: Project,
        environment: str,
        key_id: UUID,
        verifier_hash: str,
        changed_at_us: int,
        *,
        owner: dict[str, object] | None = None,
        previous: str | None = None,
    ) -> None:
        response = self._client.put(
            f"{MACHINE_PATH}/projects/{project.id}/keys/{key_id}",
            json={
                "verifier_hash": verifier_hash,
                "project_organization_id": str(project.org_id),
                "project_environment": environment,
                "changed_at_us": changed_at_us,
                **({"replace_verifier": True, "previous": previous} if previous is not None else {}),
                **({"owner": owner} if owner is not None else {}),
            },
        )
        _ = response.raise_for_status()

    def set_project_archived(self, project_id: UUID, archived: bool) -> None:
        action = "archive" if archived else "unarchive"
        response = self._client.post(f"{MACHINE_PATH}/projects/{project_id}/{action}")
        _ = response.raise_for_status()

    def deactivate_key(
        self, project_id: UUID, key_id: UUID, changed_at_us: int, mode: Literal["archive", "revoke"]
    ) -> None:
        response = self._client.delete(
            f"{MACHINE_PATH}/projects/{project_id}/keys/{key_id}",
            params={"changed_at_us": changed_at_us, "mode": mode},
        ).raise_for_status()
        if mode == "revoke" and response.status_code != 204:
            raise httpx.HTTPStatusError(
                "Gateway did not acknowledge revoke", request=response.request, response=response
            )


def _deny_others(sid: str, actions: list[str], principals: tuple[str, ...]) -> dict[str, object]:
    return {
        "Sid": sid,
        "Effect": "Deny",
        "Principal": "*",
        "Action": actions,
        "Resource": ["*"],
        "Condition": {
            "ArnNotLike": {"aws:PrincipalArn": list(principals)},
            "BoolIfExists": {"aws:PrincipalIsAWSService": "false"},
        },
    }


class SecretStore:
    def __init__(self, client: "SecretsManagerClient", gateway_url: str) -> None:
        self._client = client
        self._gateway_url = gateway_url

    def keep_first(self, name: str, org_id: UUID, secret: str) -> str:
        tags: list[TagTypeDef] = [{"Key": ORG_ID_TAG, "Value": str(org_id)}]
        try:
            if TENANT_DATA_KMS_KEY_ID:
                _ = self._client.create_secret(
                    Name=name, SecretString=self._value(secret), Tags=tags, KmsKeyId=TENANT_DATA_KMS_KEY_ID
                )
            else:
                _ = self._client.create_secret(Name=name, SecretString=self._value(secret), Tags=tags)
        except self._client.exceptions.ResourceExistsException:
            secret = self._read(name)
        self._guard(name)
        return secret

    def _guard(self, name: str) -> None:
        if not TENANT_DATA_PRINCIPALS:
            return

        root = (f"arn:aws:iam::{AWS_DEPLOYMENT_ACCOUNT_ID}:root",) if AWS_DEPLOYMENT_ACCOUNT_ID else ()
        statements = [
            _deny_others(PRINCIPAL_GUARD_SID, ["secretsmanager:GetSecretValue"], TENANT_DATA_PRINCIPALS),
            _deny_others(POLICY_GUARD_SID, SECRET_POLICY_ACTIONS, (*TENANT_DATA_PRINCIPALS, *root)),
        ]
        _ = self._client.put_resource_policy(
            SecretId=name, ResourcePolicy=json.dumps({"Version": "2012-10-17", "Statement": statements})
        )

    def get(self, name: str) -> str | None:
        try:
            return self._read(name)
        except self._client.exceptions.ResourceNotFoundException:
            return None

    def replace(self, name: str, secret: str) -> None:
        _ = self._client.put_secret_value(SecretId=name, SecretString=self._value(secret))

    def _value(self, secret: str) -> str:
        return json.dumps({"MODEL_GATEWAY_URL": self._gateway_url, "MODEL_GATEWAY_API_KEY": secret})

    def _read(self, name: str) -> str:
        value = self._client.get_secret_value(SecretId=name)["SecretString"]
        return str(json.loads(value)["MODEL_GATEWAY_API_KEY"])


@cache
def gateway() -> GatewayClient:
    return GatewayClient(os.environ["MODEL_GATEWAY_URL"], os.environ["MODEL_GATEWAY_MACHINE_API_KEY"])


def projects_own_keys() -> bool:
    return os.environ.get("MODEL_GATEWAY_LEGACY_RETIRED") == "true"


def gateway_serves_project_environment(gateway_stage: str | None, environment: str) -> bool:
    return gateway_stage == environment or (gateway_stage, environment) == ("dev", "bench")


SHARED_GATEWAY_PROJECT_ENVIRONMENTS = {"smith": "prod"}


def gateway_project_environment() -> str:
    stage = os.environ["VALKYRIE_STAGE"]

    return SHARED_GATEWAY_PROJECT_ENVIRONMENTS.get(stage, stage)


@cache
def registry_gateway() -> GatewayClient:
    return GatewayClient(os.environ["MODEL_GATEWAY_URL"], os.environ["MODEL_GATEWAY_PROJECT_AUTH_KEY"])


def get_active_gateway_keys() -> list[ActiveGatewayKey]:
    return registry_gateway().active_keys(gateway_project_environment())


def put_project_budget(project: Project, limit: ProjectLimit) -> None:
    gateway().put_project_budget(project, gateway_project_environment(), limit)


def set_project_archived(project_id: UUID, archived: bool) -> None:
    gateway().set_project_archived(project_id, archived)


def push_budgets(bound: Engine, project_id: UUID | None = None) -> None:
    unconfirmed = ProjectLimit.gateway_confirmed_limit.is_(None)
    if project_id is not None:
        unconfirmed = unconfirmed & (ProjectLimit.project_id == project_id)
    with Session(bound) as session:
        pending_ids = select(ProjectLimit.project_id).where(unconfirmed).order_by(ProjectLimit.updated_at)
        ids = session.scalars(pending_ids).all()
        session.commit()
        for pending in ids:
            locked = select(ProjectLimit).where(unconfirmed, ProjectLimit.project_id == pending)
            item = session.scalars(locked.with_for_update(skip_locked=True)).first()
            if item is not None:
                _push_locked(session, item)
            session.commit()


def _push_locked(session: Session, item: ProjectLimit) -> None:
    sent = item.limit_dollars
    try:
        put_project_budget(session.get_one(Project, item.project_id), item)
        item.gateway_confirmed_limit = sent
    except Exception:
        logger.warning("Gateway budget push failed for project %s", item.project_id, exc_info=True)
