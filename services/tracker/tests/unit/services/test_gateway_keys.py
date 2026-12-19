from pathlib import Path
from typing import cast
from unittest.mock import MagicMock
from uuid import UUID, uuid4

from fastapi import HTTPException
import httpx
import pytest

from tests.utils import TEST_ORG_ID
from tracker.aws.secrets import SecretsManagerStore
from tracker.clients.projects import GatewayKeyConflictError, ProjectServiceClient
from tracker.database.models import Org, Project, SpendType
from tracker.exceptions import SecretAccessDeniedError, SecretDecryptionError, SecretNotFoundError, SecretsError
from tracker.local.resources import LocalResources
from tracker.secret_access import (
    GATEWAY_SECRET_NAME_PREFIX,
    PROJECT_SERVICE_GATEWAY_SECRET_PREFIX,
    tenant_secret_prefix,
)
from tracker.services.gateway import keys

TENANT = f"valkyrie/tenants/{TEST_ORG_ID}/"


@pytest.mark.description("A rejected legacy binding returns a conflict without handing over the retained copy.")
async def test_retired_key_refuses_handover(monkeypatch: pytest.MonkeyPatch) -> None:
    org = Org(id=TEST_ORG_ID, name="vals.ai")
    project = _project("retired", None)
    key_id = uuid4()
    calls: list[str] = []

    async def approved(_: Project) -> UUID:
        return key_id

    def refuse(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path.rsplit("/", 1)[-1])
        return httpx.Response(409, json={"detail": "The legacy Gateway key is managed by Projects"})

    store = MagicMock(spec=SecretsManagerStore)
    store.get.return_value = {"MODEL_GATEWAY_API_KEY": "held-secret"}
    monkeypatch.setattr(keys, "requested_key_id", approved)
    with httpx.Client(base_url="http://projects", transport=httpx.MockTransport(refuse)) as client:
        monkeypatch.setattr(keys, "project_service", lambda: ProjectServiceClient(client))
        with pytest.raises(HTTPException) as rejected:
            await keys._project_service_gateway_key(project, org, store)
    assert rejected.value.status_code == 409
    assert calls == ["gateway-key", "gateway-key-id"]


@pytest.mark.description(
    "Gateway handover treats missing and denied held keys as absent but propagates decryption faults."
)
@pytest.mark.parametrize(
    "error", [None, SecretNotFoundError("missing"), SecretAccessDeniedError("denied"), SecretDecryptionError("decrypt")]
)
async def test_gateway_secret_probe_errors(monkeypatch: pytest.MonkeyPatch, error: SecretsError | None) -> None:
    org = Org(id=uuid4(), name="vals.ai")
    key_id = uuid4()
    project = Project(
        org_id=org.id, handle="held-key", name="Held Key", spend_type=SpendType.DEVELOPMENT, gateway_key_id=key_id
    )
    projects = MagicMock()
    projects.mint_gateway_key.side_effect = GatewayKeyConflictError("Key already exists")
    monkeypatch.setattr(keys, "project_service", lambda: projects)
    store = MagicMock(spec=SecretsManagerStore)
    store.get.side_effect = error
    store.get.return_value = {"MODEL_GATEWAY_API_KEY": "held-secret"}
    if isinstance(error, SecretDecryptionError):
        with pytest.raises(SecretDecryptionError) as captured:
            await keys._project_service_gateway_key(project, org, store)
        assert captured.value is error
    elif error is not None:
        with pytest.raises(HTTPException) as missing:
            await keys._project_service_gateway_key(project, org, store)
        assert missing.value.status_code == 409
        assert "held-key" in missing.value.detail
    else:
        assert await keys._project_service_gateway_key(project, org, store) == key_id
        projects.hand_over_gateway_key.assert_called_once_with(org.id, project.id, key_id, "held-secret")
    if error is not None:
        projects.hand_over_gateway_key.assert_not_called()
    store.get.assert_awaited_once_with(f"{tenant_secret_prefix(org.id)}{GATEWAY_SECRET_NAME_PREFIX}{key_id}")


@pytest.mark.description(
    "Every org gets project Gateway keys by mode when using managed secrets, and never with a local secrets file."
)
@pytest.mark.parametrize("org_name", ["vals.ai", "new-signup-org"])
@pytest.mark.parametrize(
    ("mode", "uses_secrets_file", "requests", "selects"),
    [
        ("manual", False, False, False),
        ("provision", False, True, False),
        ("automatic", False, True, True),
        ("provision", True, False, False),
        ("automatic", True, False, False),
    ],
    ids=["manual", "provision", "automatic", "provision-local-file", "automatic-local-file"],
)
def test_project_gateway_eligibility(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    org_name: str,
    mode: str,
    uses_secrets_file: bool,
    requests: bool,
    selects: bool,
) -> None:
    resources = (
        LocalResources(data_root=tmp_path / "data", secrets_file=tmp_path / "secrets.env")
        if uses_secrets_file
        else None
    )
    monkeypatch.setattr(keys.local_config, "resources", resources)
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", mode)
    org = Org(name=org_name)

    assert keys.automatic_project_gateway(org) is (not uses_secrets_file)
    assert keys.requests_project_gateway_key(org) is requests
    assert keys.selects_project_gateway_key(org) is selects


@pytest.mark.description(
    "An existing project Gateway key the project service confirms needs no database lock or Projects write."
)
@pytest.mark.parametrize("same_org", [True, False])
def test_existing_gateway_key(monkeypatch: pytest.MonkeyPatch, same_org: bool) -> None:
    org = Org(id=uuid4(), name="vals.ai")
    key_id = uuid4()
    project = Project(
        org_id=org.id if same_org else uuid4(),
        handle="existing-key",
        name="Existing Key",
        spend_type=SpendType.DEVELOPMENT,
        gateway_key_id=key_id,
    )
    session = MagicMock(side_effect=AssertionError("Unexpected database access"))
    repository = MagicMock(side_effect=AssertionError("Unexpected Projects access"))
    monkeypatch.setattr(keys, "Session", session)
    monkeypatch.setattr(keys, "ProjectRepository", repository)
    confirmed = MagicMock(return_value=key_id)
    monkeypatch.setattr(keys, "_gateway_key", confirmed)
    if same_org:
        references = keys.prepare_project_gateway_key(MagicMock(), project, org, MagicMock())
        reference = f"{tenant_secret_prefix(org.id)}{PROJECT_SERVICE_GATEWAY_SECRET_PREFIX}{key_id}"
        assert references == {
            "MODEL_GATEWAY_URL": reference,
            "MODEL_GATEWAY_API_KEY": reference,
        }
    else:
        with pytest.raises(HTTPException) as error:
            keys.prepare_project_gateway_key(MagicMock(), project, org, MagicMock())
        assert error.value.status_code == 404
        confirmed.assert_not_called()
    session.assert_not_called()
    repository.assert_not_called()


class FakeStore:
    def __init__(self) -> None:
        self.secrets: dict[str, str] = {}
        self.reads: list[str] = []

    async def list_names(self, prefix: str) -> list[str]:
        return sorted(name for name in self.secrets if name.startswith(prefix))

    async def get(self, name: str) -> dict[str, str]:
        self.reads.append(name)
        return {"MODEL_GATEWAY_URL": "https://gw", "MODEL_GATEWAY_API_KEY": self.secrets[name]}


class FakeProjectService:
    def __init__(self, store: FakeStore) -> None:
        self.store = store
        self.records: dict[UUID, Project] = {}
        self.hand_overs: list[UUID] = []

    def list_rows(self, org_id: UUID, include_archived: bool) -> list[Project]:
        return [record.model_copy(update={"gateway_key_id": None}) for record in self.records.values()]

    def get(self, org_id: UUID, project_id: UUID) -> Project | None:
        return self.records.get(project_id)

    def mint_gateway_key(self, org_id: UUID, project_id: UUID) -> UUID:
        raise GatewayKeyConflictError("Gateway key was collected elsewhere")

    def set_gateway_key(self, org_id: UUID, project_id: UUID, key_id: UUID) -> UUID:
        self.records[project_id] = self.records[project_id].model_copy(update={"gateway_key_id": key_id})
        return key_id

    def hand_over_gateway_key(self, org_id: UUID, project_id: UUID, key_id: UUID, secret: str) -> None:
        self.hand_overs.append(project_id)
        self.store.secrets[f"{TENANT}projects/gateway-keys/{key_id}"] = secret


def _project(handle: str, key_id: UUID | None) -> Project:
    return Project(
        org_id=TEST_ORG_ID, handle=handle, name=handle, spend_type=SpendType.DEVELOPMENT, gateway_key_id=key_id
    )


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> FakeProjectService:
    service = FakeProjectService(FakeStore())
    monkeypatch.setattr(keys, "project_service", lambda: service)
    return service


def _projects(service: FakeProjectService) -> list[Project]:
    held, moving, lost = uuid4(), uuid4(), uuid4()
    service.store.secrets[f"{TENANT}projects/gateway-keys/{held}"] = "mgwk_held"
    service.store.secrets[f"{TENANT}model-gateway-{held}"] = "mgwk_held"
    service.store.secrets[f"{TENANT}model-gateway-{moving}"] = "mgwk_moving"
    projects = [_project("held", held), _project("moving", moving), _project("lost", lost), _project("unkeyed", None)]
    service.records = {project.id: project for project in projects}
    return projects


async def _run(service: FakeProjectService, apply: bool) -> dict[str, object]:
    org = Org(id=TEST_ORG_ID, name="vals.ai")
    response = await keys.hand_over_gateway_keys(org, cast(SecretsManagerStore, cast(object, service.store)), apply)
    return response.model_dump()


@pytest.mark.description("A dry run counts keyed projects by secret name and reads no secret.")
async def test_dry_run_counts_by_name(service: FakeProjectService) -> None:
    _ = _projects(service)

    assert await _run(service, apply=False) == {
        "applied": False,
        "projects_with_key": 3,
        "held": 1,
        "to_hand_over": 1,
        "without_tracker_copy": ["lost"],
    }
    assert service.store.reads == []


@pytest.mark.description("Applying hands each missing secret over once, and a rerun finds every movable one held.")
async def test_apply_hands_over_once(service: FakeProjectService) -> None:
    projects = _projects(service)

    first = await _run(service, apply=True)
    second = await _run(service, apply=False)

    assert (first["held"], first["to_hand_over"]) == (1, 1)
    assert service.store.secrets[f"{TENANT}projects/gateway-keys/{projects[1].gateway_key_id}"] == "mgwk_moving"
    assert (second["held"], second["to_hand_over"], second["without_tracker_copy"]) == (2, 0, ["lost"])


@pytest.mark.description(
    "Applying also hands over a key the project service holds by name, since only a hand-over confirms that secret."
)
async def test_apply_confirms_a_secret_held_by_name(service: FakeProjectService) -> None:
    projects = _projects(service)

    _ = await _run(service, apply=True)

    assert service.hand_overs == [projects[0].id, projects[1].id]


@pytest.mark.description(
    "A project whose approved request holds the key, with no key ID saved, is counted and handed over like the run path."
)
async def test_a_requested_key_without_a_saved_id_is_handed_over(
    service: FakeProjectService, monkeypatch: pytest.MonkeyPatch
) -> None:
    key_id = uuid4()
    project = _project("requested", None).model_copy(update={"gateway_request_id": uuid4()})
    service.records = {project.id: project}
    service.store.secrets[f"{TENANT}model-gateway-{key_id}"] = "mgwk_requested"

    async def requested_key_id(requested: Project) -> UUID | None:
        return key_id if requested.gateway_request_id == project.gateway_request_id else None

    monkeypatch.setattr(keys, "requested_key_id", requested_key_id)

    dry = await _run(service, apply=False)
    _ = await _run(service, apply=True)

    assert (dry["projects_with_key"], dry["to_hand_over"]) == (1, 1)
    assert service.store.secrets[f"{TENANT}projects/gateway-keys/{key_id}"] == "mgwk_requested"
    assert service.records[project.id].gateway_key_id == key_id


@pytest.mark.description(
    "An approved request whose key Tracker never collected is left out, because its next run mints the key."
)
async def test_an_uncollected_requested_key_is_not_counted(
    service: FakeProjectService, monkeypatch: pytest.MonkeyPatch
) -> None:
    key_id = uuid4()
    project = _project("uncollected", None).model_copy(update={"gateway_request_id": uuid4()})
    service.records = {project.id: project}

    async def requested_key_id(requested: Project) -> UUID | None:
        return key_id

    monkeypatch.setattr(keys, "requested_key_id", requested_key_id)

    assert await _run(service, apply=False) == {
        "applied": False,
        "projects_with_key": 0,
        "held": 0,
        "to_hand_over": 0,
        "without_tracker_copy": [],
    }


@pytest.mark.description(
    "Syncing the default project caps its initial Gateway request at $500 for auto-approval and sets the full wallet limit."
)
def test_sync_default_project_budget_caps_initial_request_and_sets_full_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from decimal import Decimal
    from tracker.repositories.project import ProjectLimit, ProjectRepository

    monkeypatch.delenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", raising=False)
    default_project = _project("default", None)
    requested: list[tuple[UUID, Decimal, str]] = []
    limits: list[tuple[UUID, Decimal]] = []
    request_id = uuid4()

    class FakeProjects:
        def __init__(self) -> None:
            self.project = default_project
            self.current_limit: Decimal | None = None

        def get_or_create_default(self, org_id: UUID, created_by_email: str | None) -> Project:
            return self.project

        def set_gateway_request(self, project: Project, gateway_request_id: UUID) -> Project:
            self.project = self.project.model_copy(update={"gateway_request_id": gateway_request_id})
            return self.project

        def limit(self, project: Project) -> dict[str, object]:
            return {"limit_dollars": str(self.current_limit)} if self.current_limit is not None else {}

        def set_limit(self, project: Project, project_limit: ProjectLimit) -> dict[str, object]:
            assert project_limit.limit_dollars is not None
            self.current_limit = project_limit.limit_dollars
            limits.append((project.id, project_limit.limit_dollars))
            return {"limit_dollars": str(project_limit.limit_dollars)}

    async def fake_request(project: Project, budget: Decimal, reason: str) -> UUID:
        requested.append((project.id, budget, reason))
        return request_id

    monkeypatch.setattr(keys, "requests_project_gateway_key", lambda _org: True)
    monkeypatch.setattr(keys, "request_project_gateway_key", fake_request)
    projects = FakeProjects()
    org = Org(id=TEST_ORG_ID, name="acme")

    assert keys.sync_default_project_budget(
        org, Decimal("750.00"), cast(ProjectRepository, cast(object, projects)), "owner@acme.example"
    )
    assert requested == [(default_project.id, Decimal("500"), "Organization wallet balance")]
    assert projects.project.gateway_request_id == request_id
    assert limits == [(default_project.id, Decimal("750.00"))]

    assert keys.sync_default_project_budget(
        org, Decimal("750.00"), cast(ProjectRepository, cast(object, projects)), "owner@acme.example"
    )
    assert len(requested) == 1
    assert len(limits) == 1

    assert keys.sync_default_project_budget(
        org, Decimal("1250.00"), cast(ProjectRepository, cast(object, projects)), "owner@acme.example"
    )
    assert len(requested) == 1
    assert limits == [(default_project.id, Decimal("750.00")), (default_project.id, Decimal("1250.00"))]

    assert keys.sync_default_project_budget(
        org, Decimal("1000.00"), cast(ProjectRepository, cast(object, projects)), "owner@acme.example"
    )
    assert limits == [(default_project.id, Decimal("750.00")), (default_project.id, Decimal("1250.00"))]


@pytest.mark.description("Syncing the default project skips shared-secret, ValSmith, and non-Gateway organizations.")
def test_sync_default_project_budget_skips_ineligible_orgs(monkeypatch: pytest.MonkeyPatch) -> None:
    from decimal import Decimal
    from tracker.repositories.project import ProjectRepository

    called = False

    class NeverProjects:
        def get_or_create_default(self, org_id: UUID, created_by_email: str | None) -> Project:
            nonlocal called
            called = True
            return _project("default", None)

    monkeypatch.setattr(keys, "requests_project_gateway_key", lambda _org: True)
    monkeypatch.setattr(keys, "may_use_shared_secrets", lambda name: name == "vals.ai")
    monkeypatch.setattr(keys, "is_valsmith_org", lambda name: name == "valsmith")
    projects = cast(ProjectRepository, cast(object, NeverProjects()))
    assert not keys.sync_default_project_budget(Org(id=TEST_ORG_ID, name="vals.ai"), Decimal("25"), projects, None)
    assert not keys.sync_default_project_budget(Org(id=TEST_ORG_ID, name="valsmith"), Decimal("25"), projects, None)
    monkeypatch.setattr(keys, "requests_project_gateway_key", lambda _org: False)
    assert not keys.sync_default_project_budget(Org(id=TEST_ORG_ID, name="acme"), Decimal("25"), projects, None)
    assert not called


@pytest.mark.description(
    "Resolving the default project hydrates Gateway IDs even when project listing returns summaries without them."
)
def test_get_or_create_default_hydrates_gateway_ids(
    service: FakeProjectService, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlmodel import Session
    import tracker.repositories.project as project_repo

    key_id = uuid4()
    default_project = _project("default", key_id)
    service.records = {default_project.id: default_project}
    monkeypatch.setattr(project_repo, "project_service", lambda: service)

    loaded = project_repo.ProjectRepository(cast(Session, cast(object, None))).get_or_create_default(TEST_ORG_ID, None)

    assert loaded.id == default_project.id
    assert loaded.gateway_key_id == key_id


@pytest.mark.description(
    "Wallet funding caps the initial Projects request at $500 and preserves higher limits and existing bindings."
)
@pytest.mark.parametrize(
    "amount,binding", [("25", None), ("750", None), ("25", "gateway_key_id"), ("25", "gateway_request_id")]
)
def test_projects_wallet_request(monkeypatch: pytest.MonkeyPatch, amount: str, binding: str | None) -> None:
    from decimal import Decimal
    from tracker.repositories.project import ProjectRepository

    monkeypatch.setenv("MODEL_GATEWAY_KEY_REQUESTS_OWNER", "projects")
    monkeypatch.setattr(keys, "requests_project_gateway_key", lambda _org: True)
    legacy = MagicMock(side_effect=AssertionError("Unexpected Gateway filing"))
    monkeypatch.setattr(keys, "request_project_gateway_key", legacy)
    project = _project("default", None)
    if binding:
        setattr(project, binding, uuid4())
    projects = MagicMock(spec=ProjectRepository)
    projects.get_or_create_default.return_value = project
    projects.limit.return_value = {"limit_dollars": "1000"}
    assert keys.sync_default_project_budget(Org(id=TEST_ORG_ID, name="acme"), Decimal(amount), projects, None)
    legacy.assert_not_called()
    projects.set_limit.assert_not_called()
    projects.set_gateway_request.assert_not_called()
    if binding:
        projects.limit_requests.assert_not_called()
    else:
        projects.limit_requests.assert_called_once_with(
            project,
            "POST",
            path="?initial_only=true",
            body={
                "limit_dollars": "500" if amount == "750" else amount,
                "reason": "Organization wallet balance",
                "requested_by_email": None,
            },
            kind="key",
        )
