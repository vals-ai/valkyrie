import json
from threading import Event
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from descope.exceptions import AuthException
from fastapi import HTTPException
from pytest import MonkeyPatch
from sqlmodel import Session

import tracker.auth.descope as auth_descope
import tracker.repositories.project as project_repository
from tests.utils import TEST_ORG_ID
from tracker.clients.projects import ProjectServiceClient
from tracker.database.models import DEFAULT_ORG_NAME
from tracker.repositories.advisory_lock import PostgresAdvisoryLock
from tracker.services.gateway import personal_key_sweep
from tracker.services.gateway.personal_key_sweep import sweep_personal_key_owners

ALICE = "U-alice"
BOB = "U-bob"
ISSUER = "company-login"
MEMBER = {"userId": ALICE, "status": "enabled", "userTenants": [{"tenantId": "company"}]}
OBSERVED_AT = "2026-12-18T01:23:45+00:00"


def _owner_writes(monkeypatch: MonkeyPatch, owners: tuple[str, ...] = (ALICE,)) -> list[tuple[str, dict[str, Any]]]:
    monkeypatch.setenv("DESCOPE_ORGANIZATION_ID", "company")
    monkeypatch.setenv("DESCOPE_EXPECTED_ISSUER", ISSUER)
    writes: list[tuple[str, dict[str, Any]]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(
                200,
                json=[
                    {
                        "org_id": str(TEST_ORG_ID),
                        "owner_issuer": ISSUER,
                        "owner_subject": owner,
                        "observed_at": OBSERVED_AT,
                    }
                    for owner in owners
                ],
            )
        writes.append((request.url.path, json.loads(request.content)))
        return httpx.Response(204)

    service = ProjectServiceClient(httpx.Client(base_url="http://projects", transport=httpx.MockTransport(handle)))
    monkeypatch.setattr(project_repository, "project_service", lambda: service)
    return writes


SUSPEND_EVERYWHERE = (
    "/personal-key-owners/suspend",
    {"owner_issuer": ISSUER, "owner_subject": ALICE, "org_id": None, "observed_at": OBSERVED_AT},
)
VERIFIED = (
    "/personal-key-owners/verified",
    {"owner_issuer": ISSUER, "owner_subject": ALICE, "org_id": str(TEST_ORG_ID), "observed_at": OBSERVED_AT},
)


class TestPersonalKeySweep:
    @pytest.mark.description("The sweep suspends inactive or non-company users and verifies returning company members.")
    @pytest.mark.parametrize(
        ("user", "write"),
        [
            pytest.param(MEMBER | {"status": "invited"}, SUSPEND_EVERYWHERE, id="inactive"),
            pytest.param(
                MEMBER | {"userTenants": [{"tenantId": DEFAULT_ORG_NAME}], "permissions": ["platform-admin"]},
                SUSPEND_EVERYWHERE,
                id="project-only-admin",
            ),
            pytest.param(MEMBER, VERIFIED, id="still-a-member"),
        ],
    )
    async def test_parity_departed_person_loses_keys_until_they_return(
        self,
        database_session: Session,
        monkeypatch: MonkeyPatch,
        user: dict[str, Any],
        write: tuple[str, dict[str, Any]],
    ) -> None:
        writes = _owner_writes(monkeypatch)
        monkeypatch.setattr(auth_descope, "live_user", AsyncMock(return_value=user))

        await sweep_personal_key_owners(database_session)

        assert writes == [write]

    @pytest.mark.description(
        "A failed lookup keeps the owner's verdict and counts the failure without blocking other owners "
        "or holding a transaction."
    )
    async def test_one_failed_owner_does_not_stop_the_sweep(
        self, database_session: Session, monkeypatch: MonkeyPatch
    ) -> None:
        writes = _owner_writes(monkeypatch, owners=(ALICE, BOB))
        counter = MagicMock()
        monkeypatch.setattr(personal_key_sweep, "incr", counter)
        in_transaction: list[bool] = []

        async def live_user(user_id: str, **_: Any) -> dict[str, Any]:
            in_transaction.append(database_session.in_transaction())
            if user_id == ALICE:
                raise HTTPException(status_code=503, detail="Auth service unavailable")
            return MEMBER | {"userId": user_id}

        monkeypatch.setattr(auth_descope, "live_user", live_user)
        _ = database_session.connection()

        await sweep_personal_key_owners(database_session)

        assert writes == [
            (
                "/personal-key-owners/verified",
                {"owner_issuer": ISSUER, "owner_subject": BOB, "org_id": str(TEST_ORG_ID), "observed_at": OBSERVED_AT},
            )
        ]
        assert in_transaction == [False, False]
        counter.assert_called_once_with(personal_key_sweep.CHECK_FAILED_METRIC, tags={"suspended": False})


class TestPersonalKeySweepLeader:
    @pytest.mark.description(
        "Only the Tracker worker holding the sweep lock runs the sweep each interval, so each person is checked "
        "once per interval, not once per worker."
    )
    @pytest.mark.parametrize("free", [True, False])
    async def test_only_the_lock_holder_sweeps(
        self, database_session: Session, monkeypatch: MonkeyPatch, free: bool
    ) -> None:
        writes = _owner_writes(monkeypatch)
        monkeypatch.setattr(auth_descope, "live_user", AsyncMock(return_value=None))
        leader = MagicMock(spec=PostgresAdvisoryLock)
        leader.still_held.return_value = False
        leader.acquire.return_value = free

        swept = await personal_key_sweep.sweep_personal_key_owners_as_leader(leader, database_session)

        assert (swept, writes) == (free, [SUSPEND_EVERYWHERE] if free else [])

    @pytest.mark.description("The sweep loop retries with the same lock after a failed pass and releases it on stop.")
    @pytest.mark.timeout(10)
    def test_sweep_loop_retries_and_releases_its_lock(self, monkeypatch: MonkeyPatch) -> None:
        lock, stop, counter, ticks = MagicMock(), Event(), MagicMock(), []
        lock.release = AsyncMock()
        monkeypatch.setattr(personal_key_sweep, "personal_key_sweep_lock", lambda _engine: lock)
        monkeypatch.setattr(personal_key_sweep, "incr", counter)

        async def tick(leader: object, _session: Session) -> bool:
            ticks.append(leader)
            if len(ticks) == 1:
                raise RuntimeError("database unreachable")
            stop.set()
            return True

        monkeypatch.setattr(personal_key_sweep, "sweep_personal_key_owners_as_leader", tick)

        personal_key_sweep.run_personal_key_sweep_loop(stop, interval_seconds=0)

        assert ticks == [lock, lock]
        counter.assert_called_once_with(personal_key_sweep.PASS_FAILED_METRIC)
        lock.release.assert_awaited_once()


class TestPersonalKeySweepHandoff:
    @pytest.mark.description("Tracker leaves owner suspension to Gateway until Gateway retirement.")
    def test_gateway_keeps_owner_checks_until_retirement(self, monkeypatch: MonkeyPatch) -> None:
        monkeypatch.delenv("MODEL_GATEWAY_LEGACY_RETIRED", raising=False)
        checked = Event()
        monkeypatch.setattr(personal_key_sweep, "run_personal_key_sweep_loop", lambda *_, **__: checked.set())
        sweep = personal_key_sweep.AutomaticPersonalKeySweep()
        sweep.start()
        sweep.stop()
        assert not checked.is_set()

    @pytest.mark.description("After Gateway retirement the sweep starts unless `PERSONAL_KEY_OWNER_SWEEP` is `false`.")
    @pytest.mark.parametrize(("setting", "starts"), [(None, True), ("true", True), ("false", False)])
    def test_the_sweep_setting_turns_it_off(self, monkeypatch: MonkeyPatch, setting: str | None, starts: bool) -> None:
        monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
        if setting is None:
            monkeypatch.delenv("PERSONAL_KEY_OWNER_SWEEP", raising=False)
        else:
            monkeypatch.setenv("PERSONAL_KEY_OWNER_SWEEP", setting)
        started = Event()
        monkeypatch.setattr(personal_key_sweep, "run_personal_key_sweep_loop", lambda *_, **__: started.set())
        sweep = personal_key_sweep.AutomaticPersonalKeySweep()

        sweep.start()

        assert started.wait(5 if starts else 0.2) is starts
        sweep.stop()

    @pytest.mark.description("Without login lookup credentials the sweep still starts and logs an error.")
    def test_the_sweep_starts_and_logs_an_error(self, monkeypatch: MonkeyPatch) -> None:
        monkeypatch.setenv("MODEL_GATEWAY_LEGACY_RETIRED", "true")
        started, logger = Event(), MagicMock()
        monkeypatch.setattr(personal_key_sweep, "_logger", logger)
        monkeypatch.setattr(auth_descope, "descope_management", lambda: None)
        monkeypatch.setattr(personal_key_sweep, "run_personal_key_sweep_loop", lambda *_, **__: started.set())
        sweep = personal_key_sweep.AutomaticPersonalKeySweep()

        sweep.start()

        assert started.wait(5)
        assert logger.error.call_args.args == (personal_key_sweep.UNCONFIGURED_EVENT,)
        sweep.stop()


class TestPersonalKeySweepIdentity:
    @pytest.mark.description("An unconfirmed identity never changes an owner’s previous verdict.")
    @pytest.mark.parametrize("reason", ["issuer", "subject", "tenant-unset", "malformed"])
    async def test_unconfirmed_owner(self, database_session: Session, monkeypatch: MonkeyPatch, reason: str) -> None:
        writes = _owner_writes(monkeypatch)
        if reason == "issuer":
            monkeypatch.setenv("DESCOPE_EXPECTED_ISSUER", "another-login")
        if reason == "tenant-unset":
            monkeypatch.delenv("DESCOPE_ORGANIZATION_ID")
        user = MEMBER | {"userId": BOB} if reason == "subject" else MEMBER
        monkeypatch.setattr(auth_descope, "live_user", AsyncMock(return_value={} if reason == "malformed" else user))

        await sweep_personal_key_owners(database_session)

        assert writes == []

    @pytest.mark.description("Only a confirmed Descope 404 suspends the owner when the lookup cannot return a user.")
    @pytest.mark.parametrize("status", [None, 400, 404], ids=["no-credentials", "bad-request", "not-found"])
    async def test_only_confirmed_absence_suspends_owner(
        self, database_session: Session, monkeypatch: MonkeyPatch, status: int | None
    ) -> None:
        writes = _owner_writes(monkeypatch)
        client = None
        if status is not None:
            client = MagicMock()
            client.mgmt.user.load_by_user_id.side_effect = AuthException(status)
        monkeypatch.setattr(auth_descope, "user_client", client)

        await sweep_personal_key_owners(database_session)

        assert writes == ([SUSPEND_EVERYWHERE] if status == 404 else [])
