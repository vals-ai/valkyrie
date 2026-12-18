import asyncio
import shlex
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from functools import partial
from typing import Literal
from urllib.parse import urlsplit

import httpx
from benchmark_service import Sandbox

from tracker import config
from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.clients.model_gateway.tenant import (
    GatewayLease,
    gateway_registry,
    mint_gateway_lease,
    revoke_gateway_lease,
)
from tracker.config import AUTH_REQUIRED, PASSKEY_ORGS, is_self_hosted_model_gateway
from tracker.egress import EgressPolicy
from tracker.exceptions import GatewayUnavailableError, InvalidSandboxConfigurationError, ModelGatewayConfigurationError
from tracker.logging import get_logger
from tracker.outbound_security import (
    DestinationNotAllowedError,
    should_restrict_custom_destination,
    validate_custom_service_destination,
    validate_service_url_syntax,
)
from tracker.runtime.run_egress import ScopedGateway


logger = get_logger(__name__)

GATEWAY_TOKEN_TTL_SECONDS = 7 * 24 * 60 * 60
GATEWAY_TOKEN_FILE = "/run/valkyrie/gateway_token"
GATEWAY_TOKEN_REFRESH_MARGIN_SECONDS = 2 * 60 * 60
_ROTATION_RETRY_SECONDS = 60
_MANAGED_GATEWAY_KEY_PREFIX = "mgwk_"


def requires_scoped_gateway(org_name: str) -> bool:
    return config.SAAS_MULTI_ORG or org_name in PASSKEY_ORGS


def _has_managed_gateway_key(env_vars: dict[str, str]) -> bool:
    return env_vars.get(MODEL_GATEWAY_API_KEY, "").startswith(_MANAGED_GATEWAY_KEY_PREFIX)


async def validate_gateway_models(
    env_vars: dict[str, str],
    *,
    attested_model: str | None,
    companion_models: str | None,
    model_defaults: dict[str, str] | None = None,
    org_name: str,
    budget_gateway_url: str | None,
    require_registry_for_url: str | None = None,
) -> str | None:
    url = scoped_gateway_url(env_vars, attested_model=attested_model, org_name=org_name)
    if budget_gateway_url is not None and url != budget_gateway_url:
        raise ModelGatewayConfigurationError("Use the Tracker's configured Model Gateway for Model Budget admission.")
    if url is None or attested_model is None:
        return
    registry = await gateway_registry(url, env_vars[MODEL_GATEWAY_API_KEY], fresh=budget_gateway_url is not None)
    if registry is None:
        if budget_gateway_url is not None or url == require_registry_for_url:
            raise GatewayUnavailableError(
                "Model Gateway registry unavailable for Model Budget admission; repeat the same operation later."
            )
        return
    if not registry.serves(attested_model):
        if budget_gateway_url is not None:
            raise ModelGatewayConfigurationError(
                f"Model '{attested_model}' isn't served by the configured Model Gateway. "
                "Pick a Gateway model with --model."
            )
        if requires_scoped_gateway(org_name):
            raise ModelGatewayConfigurationError(
                f"Model '{attested_model}' isn't served by the Model Gateway, and Valkyrie runs in org {org_name} "
                "must use it. Pick a Gateway model with --model, or run in an org that allows direct provider keys."
            )
        return
    for companion in companion_models.split(",") if companion_models else []:
        if not registry.serves(companion):
            raise ModelGatewayConfigurationError(
                f"Companion model '{companion}' isn't served by the Model Gateway. "
                "For this Valkyrie run, remove it from --kwarg companion_models or replace it with a Gateway model."
            )
    for name, value in (model_defaults or {}).items():
        default = registry.default_parameter(attested_model, name)
        if default is not None and str(default) != value:
            raise ModelGatewayConfigurationError(
                f"Model '{attested_model}' runs at {name} '{default}' on the Model Gateway, so this Valkyrie run "
                f"can't use {name} '{value}'. Set {name} to '{default}' and start the run again."
            )
    if attested_model in registry.models and not attested_model.endswith("/*"):
        return url
    if budget_gateway_url is not None:
        raise ModelGatewayConfigurationError("Pick an exact Model Gateway registry key with --model, not a wildcard.")
    return None


def scoped_gateway_url(env_vars: dict[str, str], *, attested_model: str | None, org_name: str) -> str | None:
    if not env_vars.get(MODEL_GATEWAY_URL) or not env_vars.get(MODEL_GATEWAY_API_KEY) or not attested_model:
        return None
    return validate_gateway_destination(env_vars[MODEL_GATEWAY_URL], org_name=org_name)


def validate_gateway_destination(value: str, *, org_name: str) -> str:
    url = validate_service_url_syntax(value)
    if not is_self_hosted_model_gateway(url) and should_restrict_custom_destination(
        org_name, auth_required=AUTH_REQUIRED
    ):
        if urlsplit(url).scheme != "https":
            raise DestinationNotAllowedError("Model Gateway URL must use https")
        validate_custom_service_destination(
            url, org_name=org_name, auth_required=AUTH_REQUIRED, restrict_vals_hosts=False
        )
    return url


def _lease_identity(identity: dict[str, str], role: Literal["target", "judge"] | None = None) -> dict[str, str]:
    if role is None:
        return {name: value for name, value in identity.items() if name != "model_role"}
    return {**identity, "model_role": role}


@asynccontextmanager
async def task_scoped_gateway_key(
    env_vars: dict[str, str],
    *,
    run_id: str,
    task_id: str,
    attempt_id: str,
    requested_model: str | None,
    attested_model: str | None,
    companion_models: str | None,
    identity: dict[str, str],
    org_name: str,
    egress: EgressPolicy,
    allow_provider_tools: bool = False,
    rotation: "GatewayTokenRotation | None" = None,
    is_oracle: bool = False,
) -> AsyncGenerator[dict[str, str]]:
    validate_gateway_model(
        requested_model=requested_model, attested_model=attested_model, org_name=org_name, is_oracle=is_oracle
    )
    requires_scoped = requires_scoped_gateway(org_name) or _has_managed_gateway_key(env_vars)
    if is_oracle or (requires_scoped and not requested_model):
        yield {name: value for name, value in env_vars.items() if not name.startswith("MODEL_GATEWAY_")}
        return
    url = scoped_gateway_url(env_vars, attested_model=attested_model, org_name=org_name)
    if url is None or attested_model is None:
        if requires_scoped:
            raise InvalidSandboxConfigurationError(
                f"Runs in {org_name} need a Gateway ({MODEL_GATEWAY_URL} and {MODEL_GATEWAY_API_KEY}) "
                "and a tracker-resolved model; the sandbox gets only a task-scoped token"
            )
        yield env_vars
        return
    api_key = env_vars[MODEL_GATEWAY_API_KEY]
    registry = await gateway_registry(url, api_key)
    if registry is not None and not registry.serves(attested_model):
        if requires_scoped_gateway(org_name):
            raise ModelGatewayConfigurationError(
                f"Valkyrie runs in org {org_name} must use the Model Gateway. "
                f"Pick a Gateway model with --model instead of '{attested_model}'."
            )
        yield {
            key: value
            for key, value in env_vars.items()
            if key not in {MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL, "MODEL_GATEWAY_API_KEY_FILE"}
        }
        return
    allowed_models = [attested_model, *(companion_models.split(",") if companion_models else [])]
    mint = partial(
        mint_gateway_lease,
        url,
        api_key,
        run_id=run_id,
        task_id=task_id,
        attempt_id=attempt_id,
        allowed_models=allowed_models,
        identity=_lease_identity(
            identity, "target" if len(allowed_models) == 1 and "*" not in attested_model else None
        ),
        egress=egress,
        operations=None,
        ttl_seconds=GATEWAY_TOKEN_TTL_SECONDS,
        allow_provider_tools=allow_provider_tools,
    )
    lease = await mint()
    revoke = partial(_revoke_lease, url, api_key)
    try:
        scoped = {**env_vars, MODEL_GATEWAY_API_KEY: lease.token}
        if config.SAAS_MULTI_ORG:
            scoped.pop("MODEL_GATEWAY_API_KEY_FILE", None)
        if (
            rotation is not None
            and lease.expires_at < time.time() + GATEWAY_TOKEN_TTL_SECONDS - GATEWAY_TOKEN_REFRESH_MARGIN_SECONDS
        ):
            rotation.arm(lease, mint, revoke)
            scoped["MODEL_GATEWAY_API_KEY_FILE"] = GATEWAY_TOKEN_FILE
        yield scoped
    finally:
        await revoke(rotation.lease if rotation is not None and rotation.lease is not None else lease)


def validate_gateway_model(
    *, requested_model: str | None, attested_model: str | None, org_name: str, is_oracle: bool = False
) -> None:
    if requires_scoped_gateway(org_name) and requested_model and not is_oracle and not attested_model:
        raise InvalidSandboxConfigurationError(
            f"Runs in {org_name} that request a model need tracker-attested inference settings"
        )


@asynccontextmanager
async def grading_gateway_token(
    env_vars: dict[str, str],
    *,
    models: list[str],
    run_id: str,
    task_id: str,
    attempt_id: str,
    identity: dict[str, str],
    org_name: str,
    passthrough: bool,
) -> AsyncGenerator[ScopedGateway]:
    url = validate_gateway_destination(env_vars[MODEL_GATEWAY_URL], org_name=org_name)
    async with _gateway_lease(
        url,
        env_vars[MODEL_GATEWAY_API_KEY],
        run_id=run_id,
        task_id=task_id,
        attempt_id=attempt_id,
        allowed_models=models,
        identity=_lease_identity(identity, "judge"),
        egress="*",
        operations=["query", "tokens_count", *(["passthrough"] if passthrough else [])],
    ) as token:
        yield ScopedGateway(url, token)


@asynccontextmanager
async def child_gateway_token(
    env_vars: dict[str, str],
    *,
    profile: str,
    models: list[str],
    egress: EgressPolicy,
    run_id: str,
    task_id: str,
    attempt_id: str,
    identity: dict[str, str],
    org_name: str,
) -> AsyncGenerator[ScopedGateway | None]:
    if not models:
        yield None
        return
    if not env_vars.get(MODEL_GATEWAY_URL) or not env_vars.get(MODEL_GATEWAY_API_KEY):
        raise InvalidSandboxConfigurationError(
            f"Child profile {profile!r} names models but the run has no Model Gateway"
        )
    url = validate_gateway_destination(env_vars[MODEL_GATEWAY_URL], org_name=org_name)
    async with _gateway_lease(
        url,
        env_vars[MODEL_GATEWAY_API_KEY],
        run_id=run_id,
        task_id=task_id,
        attempt_id=attempt_id,
        allowed_models=models,
        identity=_lease_identity(identity),
        egress=egress,
        operations=None,
    ) as token:
        yield ScopedGateway(url, token)


def _refresh_delay(lifetime: float) -> float:
    return max(0.0, lifetime - min(lifetime / 2, GATEWAY_TOKEN_REFRESH_MARGIN_SECONDS))


@dataclass
class GatewayTokenRotation:
    lease: GatewayLease | None = None
    _mint: Callable[[], Awaitable[GatewayLease]] | None = None
    _revoke: Callable[[GatewayLease], Awaitable[None]] | None = None
    _refresh_at: float = 0.0

    def arm(
        self,
        lease: GatewayLease,
        mint: Callable[[], Awaitable[GatewayLease]],
        revoke: Callable[[GatewayLease], Awaitable[None]],
    ) -> None:
        self.lease, self._mint, self._revoke = lease, mint, revoke
        self._schedule_refresh(lease)

    def _schedule_refresh(self, lease: GatewayLease) -> None:
        now = time.time()
        self._refresh_at = now + _refresh_delay(lease.expires_at - now)

    @asynccontextmanager
    async def into(self, sandbox: Sandbox) -> AsyncGenerator[None]:
        if self.lease is None:
            yield
            return
        await _write_token(sandbox, self.lease.token, first=True)
        rotating = asyncio.create_task(self._rotate(sandbox))
        try:
            yield
        finally:
            rotating.cancel()
            with suppress(asyncio.CancelledError):
                await rotating

    async def _rotate(self, sandbox: Sandbox) -> None:
        assert self.lease is not None and self._mint is not None and self._revoke is not None
        while True:
            await asyncio.sleep(max(0.0, self._refresh_at - time.time()))
            try:
                fresh = await self._mint()
            except Exception as exc:
                logger.warning("Could not mint a replacement gateway token: %s: %s", type(exc).__name__, exc)
                await asyncio.sleep(_ROTATION_RETRY_SECONDS)
                continue
            minted_at = time.time()
            try:
                await _write_token(sandbox, fresh.token, first=False)
            except BaseException as exc:
                await self._revoke(fresh)
                if not isinstance(exc, Exception):
                    raise
                logger.warning("Could not rotate the gateway token: %s: %s", type(exc).__name__, exc)
                await asyncio.sleep(_ROTATION_RETRY_SECONDS)
                continue
            previous, self.lease = self.lease, fresh
            self._refresh_at = minted_at + _refresh_delay(fresh.expires_at - minted_at)
            try:
                await self._revoke(previous)
            except asyncio.CancelledError:
                await self._revoke(previous)
                raise


async def _write_token(sandbox: Sandbox, token: str, *, first: bool) -> None:
    live = shlex.quote(GATEWAY_TOKEN_FILE)
    staged = shlex.quote(f"{GATEWAY_TOKEN_FILE}.next")
    if first:
        await _sandbox_command(sandbox, f"install -d -m 0700 {shlex.quote(GATEWAY_TOKEN_FILE.rsplit('/', 1)[0])}")
    await sandbox.upload_file(f"{GATEWAY_TOKEN_FILE}.next", token.encode())
    permissions = (
        f"chmod 0600 {staged}" if first else f"chown --reference={live} {staged} && chmod --reference={live} {staged}"
    )
    await _sandbox_command(sandbox, f"{permissions} && mv -f {staged} {live}")


async def _sandbox_command(sandbox: Sandbox, command: str) -> None:
    result = await sandbox.exec(command, timeout=30)
    if result.exit_code != 0:
        raise RuntimeError(f"Writing the gateway token failed ({result.exit_code}): {result.output[-500:]}")


async def _revoke_lease(url: str, api_key: str, lease: GatewayLease) -> None:
    try:
        await revoke_gateway_lease(url, api_key, lease.lease_id)
    except httpx.HTTPError as exc:
        logger.warning("Could not revoke gateway lease %s: %s: %s", lease.lease_id, type(exc).__name__, exc)


@asynccontextmanager
async def _gateway_lease(
    url: str,
    api_key: str,
    *,
    run_id: str,
    task_id: str,
    attempt_id: str,
    allowed_models: list[str],
    identity: dict[str, str],
    egress: EgressPolicy,
    operations: list[str] | None,
) -> AsyncGenerator[str]:
    lease = await mint_gateway_lease(
        url,
        api_key,
        run_id=run_id,
        task_id=task_id,
        attempt_id=attempt_id,
        allowed_models=allowed_models,
        identity=identity,
        egress=egress,
        operations=operations,
        ttl_seconds=GATEWAY_TOKEN_TTL_SECONDS,
    )
    try:
        yield lease.token
    finally:
        await _revoke_lease(url, api_key, lease)
