import io
import zipfile
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError

from tests.utils import TEST_ORG_ID
from tracker.agent.archive import validate_agent_archive
from tracker.config import DESCOPE_ORG_ADMIN_ROLE
from tracker.exceptions import S3Error
from tracker.database.models import Org
from tracker.local import config as local_config
from tracker.local.resources import LocalResources
from tracker.services import agents as agents_service
from tracker.services.agents import default_uploader, missing_agents, stored_agent_entries, stored_agent_times


def _archive(name: str, contract: str) -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr(f"{name}/contract.yaml", contract)
    return stream.getvalue()


@pytest.mark.description(
    (
        "Stored agents are read with their secret names and timestamps and credited to the given uploader.\n"
        "\n"
        "Test cases:\n"
        "- An unreadable ZIP is recorded with no keys.\n"
        "- An agent already recorded is skipped.\n"
        "- Every stored agent's timestamp is returned by org and name.\n"
        "- Only names with no stored ZIP are reported missing."
    )
)
async def test_stored_agent_entries_read_contracts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path))
    agents = tmp_path / "orgs" / str(TEST_ORG_ID) / "objects/agents"
    agents.mkdir(parents=True)
    contract = "name: fresh\ninstall_cmd: 'true'\nrun_cmd: 'echo {problem_statement_path}'\nsecrets:\n  API_KEY: key\n"
    (agents / "fresh.zip").write_bytes(_archive("fresh", contract))
    (agents / "broken.zip").write_bytes(b"not a zip")
    org = Org(id=TEST_ORG_ID, name="default")

    entries = await stored_agent_entries([(org, "billing@example.com")])

    assert sorted((entry.name, entry.secret_names, entry.uploaded_by_email) for entry in entries) == [
        ("broken", [], "billing@example.com"),
        ("fresh", ["API_KEY"], "billing@example.com"),
    ]
    times = (await stored_agent_times([org]))[org.id]
    assert {entry.name: entry.last_modified for entry in entries} == times
    assert all(times.values())
    unrecorded = await stored_agent_entries([(org, "billing@example.com")], {(org.id, "fresh")})
    assert [entry.name for entry in unrecorded] == ["broken"]
    assert await missing_agents([org], [(org.id, "fresh"), (org.id, "gone")]) == [(org.id, "gone")]


@pytest.mark.description(
    (
        "An org without a storage bucket is skipped, and one whose storage can't be read fails the backfill.\n"
        "\n"
        "Test cases:\n"
        "- An org without a bucket on a single-tenant install reads the shared deployment bucket.\n"
        "- An org whose bucket was deleted is skipped.\n"
        "- A nested zip that is not a valid agent name is skipped."
    )
)
async def test_stored_agent_entries_fail_on_unreadable_storage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(local_config, "resources", None)
    monkeypatch.setattr(agents_service, "get_agent_library_runtime", MagicMock(side_effect=RuntimeError("denied")))
    monkeypatch.setattr(agents_service.config, "AUTH_REQUIRED", True)

    assert await stored_agent_entries([(Org(id=uuid4(), name="empty"), "a@example.com")]) == []
    with pytest.raises(RuntimeError, match="denied"):
        await stored_agent_entries([(Org(id=uuid4(), name="acme", storage_key="bucket"), "a@example.com")])
    monkeypatch.setattr(agents_service.config, "AWS_DEPLOYMENT_S3_BUCKET", "shared")
    monkeypatch.setattr(agents_service.config, "AWS_TENANT_ACCESS_ROLE_ARN", None)
    monkeypatch.setattr(agents_service.config, "AUTH_REQUIRED", False)
    with pytest.raises(RuntimeError, match="denied"):
        await stored_agent_entries([(Org(id=uuid4(), name="default"), "a@example.com")])

    async def list_raising(code: str) -> None:
        raise S3Error("Failed to list objects from S3") from ClientError({"Error": {"Code": code}}, "ListObjectsV2")

    monkeypatch.setattr(agents_service, "get_agent_library_runtime", MagicMock())
    monkeypatch.setattr(agents_service, "list_agents", lambda _objects: list_raising("NoSuchBucket"))
    assert await stored_agent_entries([(Org(id=uuid4(), name="gone", storage_key="bucket"), "a@example.com")]) == []
    monkeypatch.setattr(agents_service, "list_agents", lambda _objects: list_raising("AccessDenied"))
    with pytest.raises(S3Error):
        await stored_agent_entries([(Org(id=uuid4(), name="acme", storage_key="bucket"), "a@example.com")])

    async def listed(_objects: object) -> list[tuple[str, None]]:
        return [("demo", None), ("retries/run/agent", None)]

    async def secret_names(_objects: object, _name: str) -> list[str]:
        return []

    monkeypatch.setattr(agents_service, "list_agents", listed)
    monkeypatch.setattr(agents_service, "_read_secret_names", secret_names)
    entries = await stored_agent_entries([(Org(id=uuid4(), name="acme", storage_key="bucket"), "a@example.com")])
    assert [entry.name for entry in entries] == ["demo"]


def _user(email: str, created: int, admin: bool = False) -> dict[str, object]:
    roles = [DESCOPE_ORG_ADMIN_ROLE] if admin else []
    return {"email": email, "createdTime": created, "userTenants": [{"tenantId": "acme", "roleNames": roles}]}


@pytest.mark.description(
    (
        "The default uploader is the org's earliest admin, then its billing contact, then its earliest member.\n"
        "\n"
        "Test cases:\n"
        "- An org with no members falls back to its name."
    )
)
async def test_default_uploader_prefers_admins(monkeypatch: pytest.MonkeyPatch) -> None:
    management = MagicMock()
    monkeypatch.setattr(agents_service, "descope_management", lambda: management)
    org = Org(id=uuid4(), name="acme")
    members = [
        _user("late@example.com", 3, admin=True),
        _user("first@example.com", 1),
        _user("admin@example.com", 2, True),
    ]
    management.user.search_all.return_value = {"users": members}
    uploaders = [await default_uploader(org, "billing@example.com")]
    management.user.search_all.return_value = {"users": members[:2]}
    members[0]["userTenants"] = []
    uploaders.append(await default_uploader(org, "billing@example.com"))
    uploaders.append(await default_uploader(org, None))
    management.user.search_all.return_value = {"users": []}
    uploaders.append(await default_uploader(org, None))

    assert uploaders == ["admin@example.com", "billing@example.com", "first@example.com", "acme"]


@pytest.mark.description("An archive with both contract files is read from `contract.yaml`, whatever their order.")
def test_archive_prefers_contract_yaml() -> None:
    stream = io.BytesIO()
    base = "install_cmd: 'true'\nrun_cmd: 'echo {problem_statement_path}'\n"
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr("demo/contract.yaml", f"name: demo\n{base}secrets:\n  YAML_KEY: a\n")
        archive.writestr("demo/contract.yml", f"name: demo\n{base}secrets:\n  YML_KEY: b\n")
    stream.seek(0)

    assert list(validate_agent_archive(stream, "demo").secrets) == ["YAML_KEY"]
