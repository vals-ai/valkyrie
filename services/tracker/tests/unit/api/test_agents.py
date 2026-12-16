import io
import stat
import struct
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from unittest.mock import AsyncMock, MagicMock
from typing import cast

import pytest
from fastapi.testclient import TestClient
from httpx import Client
from botocore.exceptions import ClientError
from tracker import config
import tracker.auth.identity as auth_identity
from tracker.auth.identity import RequestIdentity, get_current_org, get_current_starter
from sqlmodel import Session

from tracker.database.models import AgentLibraryEntry, Org
from tracker.local import config as local_config
from tracker.local.resources import LocalResources
from tracker.exceptions import S3Error

import tracker.api.agents as agents_api
from main import app
from tracker.aws import s3 as aws_s3
from tracker.aws.s3 import S3ObjectStore

_client = TestClient(app)


def _agent_archive(
    member: str = "demo/run.py",
    contract: str | None = None,
    *,
    symlink: bool = False,
    unsupported_compression: bool = False,
) -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr(
            "demo/contract.yaml",
            contract
            if contract is not None
            else "name: demo\ninstall_cmd: 'true'\nrun_cmd: 'echo {problem_statement_path}'\n",
        )
        info = zipfile.ZipInfo(member)
        if symlink:
            info.external_attr = (stat.S_IFLNK | 0o777) << 16
        archive.writestr(info, "agent content")

    body = bytearray(stream.getvalue())
    if unsupported_compression:
        struct.pack_into("<H", body, 8, 99)
        struct.pack_into("<H", body, body.index(b"PK\x01\x02") + 10, 99)

    return bytes(body)


@pytest.mark.description("Write validation and clean storage permission failures.")
class TestAgentWrites:
    @pytest.mark.description("A conditional agent upload that loses the race returns 409.")
    def test_conditional_upload_returns_conflict(self, monkeypatch: pytest.MonkeyPatch) -> None:
        upload = AsyncMock(side_effect=FileExistsError("agents/demo.zip"))
        monkeypatch.setattr(aws_s3, "upload_stream_to_s3", upload)
        response = _client.put(
            "/agents/demo?overwrite=false",
            headers={"Content-Type": "application/zip"},
            content=_agent_archive(),
        )
        assert response.status_code == 409
        assert upload.call_args.kwargs["overwrite"] is False

    @pytest.mark.description("An agent upload with unsafe archive members is rejected.")
    @pytest.mark.parametrize(
        "member", ["../escape", "/escape", "demo/../escape", "other/file", "demo\\file", "demo/C:file"]
    )
    def test_upload_rejects_unsafe_members(self, member: str) -> None:
        response = _client.put(
            "/agents/demo",
            headers={"Content-Type": "application/zip"},
            content=_agent_archive(member),
        )

        assert response.status_code == 400

    @pytest.mark.description("An agent upload with an invalid contract, a symlink, or a bad CRC is rejected.")
    @pytest.mark.parametrize(
        "body",
        [
            b"not a zip",
            _agent_archive(contract="name: demo"),
            _agent_archive(symlink=True),
            _agent_archive(unsupported_compression=True),
            _agent_archive().replace(b"agent content", b"wrong content"),
        ],
        ids=["not-zip", "invalid-contract", "symlink", "unsupported-compression", "bad-crc"],
    )
    def test_upload_rejects_invalid_contract_symlink_and_crc(self, body: bytes) -> None:
        response = _client.put("/agents/demo", headers={"Content-Type": "application/zip"}, content=body)

        assert response.status_code == 400

    @pytest.mark.description("An agent upload over the size limits returns 413.")
    @pytest.mark.parametrize(
        "setting", ["AGENT_UPLOAD_MAX_BYTES", "AGENT_ARCHIVE_MAX_EXPANDED_BYTES", "AGENT_ARCHIVE_MAX_ENTRIES"]
    )
    def test_upload_limits_return_413(self, monkeypatch: pytest.MonkeyPatch, setting: str) -> None:
        monkeypatch.setattr(config, setting, 1)
        response = _client.put("/agents/demo", headers={"Content-Type": "application/zip"}, content=_agent_archive())

        assert response.status_code == 413
        assert setting in response.json()["detail"]

    @pytest.mark.description("An agent ZIP with an oversized directory returns 413.")
    def test_upload_directory_limit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("tracker.archives._DIRECTORY_READ_BYTES", 512)
        body = _agent_archive("demo/" + "deep/" * 100 + "file")

        response = cast(Client, _client).put("/agents/demo", headers={"Content-Type": "application/zip"}, content=body)

        assert response.status_code == 413

    @pytest.mark.description("The bytes actually uploaded are bounded, whatever the headers say.")
    def test_actual_upload_bytes_are_bounded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(config, "AGENT_UPLOAD_MAX_BYTES", 3)
        response = _client.put(
            "/agents/demo",
            headers={"Content-Type": "application/zip", "Content-Length": "1"},
            content=b"oversized body",
        )

        assert response.status_code == 413

    @pytest.mark.description("Archive metadata limits are checked before decompression.")
    def test_metadata_limits_precede_decompression(self, monkeypatch: pytest.MonkeyPatch) -> None:
        body = _agent_archive()
        monkeypatch.setattr(config, "AGENT_ARCHIVE_MAX_EXPANDED_BYTES", 1)
        monkeypatch.setattr(zipfile.ZipFile, "open", MagicMock(side_effect=AssertionError("archive was decompressed")))

        response = _client.put("/agents/demo", headers={"Content-Type": "application/zip"}, content=body)

        assert response.status_code == 413

    @pytest.mark.description("The bytes actually decompressed are bounded.")
    def test_actual_decompressed_bytes_are_bounded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        body = _agent_archive()
        monkeypatch.setattr(config, "AGENT_ARCHIVE_MAX_EXPANDED_BYTES", 1000)
        monkeypatch.setattr(zipfile.ZipExtFile, "read", MagicMock(return_value=b"x" * 1001))

        response = _client.put("/agents/demo", headers={"Content-Type": "application/zip"}, content=body)

        assert response.status_code == 413

    @pytest.mark.description("A storage permission denial returns an actionable error.")
    @pytest.mark.parametrize("operation", ["put", "delete"])
    @pytest.mark.parametrize(
        "code, status, detail",
        [("AccessDenied", 403, "permission denied"), ("InternalError", 502, "storage operation failed")],
    )
    def test_storage_denial_is_actionable(
        self,
        monkeypatch: pytest.MonkeyPatch,
        operation: str,
        code: str,
        status: int,
        detail: str,
    ) -> None:
        error = S3Error("storage failed")
        error.__cause__ = ClientError({"Error": {"Code": code}}, "PutObject")
        monkeypatch.setattr(aws_s3, "s3_object_exists", AsyncMock(return_value=True))
        monkeypatch.setattr(aws_s3, "upload_stream_to_s3", AsyncMock(side_effect=error))
        monkeypatch.setattr(aws_s3, "delete_from_s3", AsyncMock(side_effect=error))

        response = _client.request(
            operation,
            "/agents/demo",
            headers={"Content-Type": "application/zip"},
            content=_agent_archive(),
        )

        assert response.status_code == status
        assert detail in response.json()["detail"]

    @pytest.mark.description("An agent upload with invalid headers is rejected.")
    @pytest.mark.parametrize(
        "name, headers, status",
        [
            ("invalid name", {"Content-Type": "application/zip"}, 400),
            ("oracle", {"Content-Type": "application/zip"}, 400),
            ("demo", {"Content-Type": "application/json"}, 415),
            ("demo", {"Content-Type": "application/zip", "Content-Length": "invalid"}, 400),
            ("demo", {"Content-Type": "application/zip", "Content-Length": "-1"}, 400),
            ("demo", {"Content-Type": "application/zip", "Content-Length": "0" * 5000 + "1"}, 400),
        ],
    )
    def test_upload_rejects_invalid_headers(self, name: str, headers: dict[str, str], status: int) -> None:
        response = _client.put(f"/agents/{name}", headers=headers, content=b"archive")

        assert response.status_code == status

    @pytest.mark.description("A zero or negative `AGENT_UPLOAD_MAX_BYTES` raises `ValueError`.")
    @pytest.mark.parametrize("value", ["0", "-1", "invalid"])
    def test_operator_limits_must_be_positive(self, monkeypatch: pytest.MonkeyPatch, value: str) -> None:
        monkeypatch.setenv("AGENT_UPLOAD_MAX_BYTES", value)

        with pytest.raises(ValueError):
            getattr(config, "_positive_int_setting")("AGENT_UPLOAD_MAX_BYTES", 1073741824)


@pytest.mark.description("Agent catalog and download route behavior.")
class TestAgentRoutes:
    @pytest.mark.description("A denied HEAD on an agent returns a permission error.")
    @pytest.mark.parametrize("method, path", [("DELETE", "/agents/demo"), ("GET", "/agents/demo/download-url")])
    def test_denied_head_returns_permission_error(
        self, monkeypatch: pytest.MonkeyPatch, method: str, path: str
    ) -> None:
        error = S3Error("storage failed")
        error.__cause__ = ClientError({"Error": {"Code": "AccessDenied"}}, "HeadObject")
        operation = "delete" if method == "DELETE" else "exists"
        monkeypatch.setattr(S3ObjectStore, operation, AsyncMock(side_effect=error))

        response = _client.request(method, path)

        assert response.status_code == 403
        assert "permission denied" in response.json()["detail"]

    @pytest.mark.description(
        (
            "Agent listing returns the org's recorded agents from the database without listing storage.\n"
            "\n"
            "Test cases:\n"
            "- Agents are sorted by name with their timestamp, secret names, uploader and source.\n"
            "- Another org's agents are not listed."
        )
    )
    def test_list_agents_reads_recorded_agents(
        self,
        monkeypatch: pytest.MonkeyPatch,
        database_session: Session,
    ) -> None:
        org = app.dependency_overrides[get_current_org]()
        other = Org(id=uuid4(), name="other")
        database_session.add(other)
        database_session.add_all(
            [
                AgentLibraryEntry(
                    org_id=org.id,
                    name="agent-b",
                    secret_names=["API_KEY"],
                    uploaded_by_email="dev@example.com",
                    source_url="https://github.com/example/agents",
                    last_modified=datetime(2026, 1, 2, tzinfo=timezone.utc),
                ),
                AgentLibraryEntry(org_id=org.id, name="agent-a", secret_names=[], uploaded_by_email="default"),
                AgentLibraryEntry(org_id=other.id, name="agent-c", secret_names=[], uploaded_by_email="other"),
            ]
        )
        database_session.commit()
        list_objects = MagicMock()
        monkeypatch.setattr(S3ObjectStore, "list_objects", list_objects)

        response = _client.get("/agents")

        assert response.status_code == 200
        agents = response.json()["agents"]
        assert agents[1].pop("last_modified").startswith("2026-01-02 00:00:00")
        assert agents == [
            {
                "builtin_key": None,
                "name": "agent-a",
                "last_modified": None,
                "secret_names": [],
                "uploaded_by": "default",
                "source_url": None,
            },
            {
                "builtin_key": None,
                "name": "agent-b",
                "secret_names": ["API_KEY"],
                "uploaded_by": "dev@example.com",
                "source_url": "https://github.com/example/agents",
            },
        ]
        list_objects.assert_not_called()

    @pytest.mark.description(
        (
            "Download links must use the route's configured expiration in both the signer and response.\n"
            "\n"
            "Test cases:\n"
            "- An existing agent receives a URL signed with the configured TTL."
        )
    )
    def test_agent_download_url_uses_route_expiration(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        exists = AsyncMock(return_value=True)
        presigned_url = AsyncMock(return_value="https://example.test/agent-a.zip")
        monkeypatch.setattr(S3ObjectStore, "exists", exists)
        monkeypatch.setattr(S3ObjectStore, "temporary_download_url", presigned_url)

        response = _client.get("/agents/agent-a/download-url")

        assert response.status_code == 200
        assert response.json() == {
            "name": "agent-a",
            "download_url": "https://example.test/agent-a.zip",
            "expires_in": agents_api.PRESIGNED_URL_EXPIRES_SECONDS,
        }
        exists.assert_awaited_once_with("agents/agent-a.zip")
        presigned_url.assert_awaited_once_with(
            "agents/agent-a.zip",
            expires_in=agents_api.PRESIGNED_URL_EXPIRES_SECONDS,
        )

    @pytest.mark.description(
        (
            "The contract route returns the stored agent's parameters and secrets for the New Run form.\n"
            "\n"
            "Test cases:\n"
            "- Defaults and kwargs merge into `parameters` with their required flags and defaults.\n"
            "- An org whose runs use project Gateway keys gets both Model Gateway env vars marked.\n"
            "- An archive without a readable contract returns 422.\n"
            "- A missing agent returns 404."
        )
    )
    def test_agent_contract_returns_parameters_and_secrets(self, monkeypatch: pytest.MonkeyPatch) -> None:
        contract = (
            "name: demo\ninstall_cmd: 'true'\nrun_cmd: 'echo {problem_statement_path}'\n"
            "secrets:\n  OPENAI_API_KEY: openai-key\n"
            "defaults:\n  max_turns:\n    type: int\n    required: false\n    default: 30\n"
            "kwargs:\n  temperature:\n    type: float\n    required: true\n"
            "  reasoning_effort:\n    type: str\n    required: false\n    choices: [low, high]\n"
        )
        exists = AsyncMock(return_value=True)
        stored = {"agents/demo.zip": _agent_archive(contract=contract)}

        async def get_stream(_store: S3ObjectStore, key: str):
            content = stored[key]
            for start in range(0, len(content), 64):
                yield content[start : start + 64]

        monkeypatch.setattr(S3ObjectStore, "exists", exists)
        monkeypatch.setattr(S3ObjectStore, "get_stream", get_stream)

        response = _client.get("/agents/demo/contract")

        assert response.status_code == 200
        assert response.json() == {
            "name": "demo",
            "parameters": {
                "max_turns": {
                    "type": "int",
                    "required": False,
                    "default": 30,
                    "choices": None,
                    "description": None,
                    "matches_model_default": False,
                },
                "temperature": {
                    "type": "float",
                    "required": True,
                    "default": None,
                    "choices": None,
                    "description": None,
                    "matches_model_default": False,
                },
                "reasoning_effort": {
                    "type": "str",
                    "required": False,
                    "default": None,
                    "choices": ["low", "high"],
                    "description": None,
                    "matches_model_default": False,
                },
            },
            "secrets": {"OPENAI_API_KEY": "openai-key"},
            "project_gateway_secrets": [],
        }
        exists.assert_awaited_once_with("agents/demo.zip")

        monkeypatch.setattr(agents_api, "selects_project_gateway_key", lambda _org: True)
        assert _client.get("/agents/demo/contract").json()["project_gateway_secrets"] == [
            "MODEL_GATEWAY_URL",
            "MODEL_GATEWAY_API_KEY",
        ]

        stored["agents/demo.zip"] = b"not a zip"
        assert _client.get("/agents/demo/contract").status_code == 422

        exists.return_value = False
        assert _client.get("/agents/demo/contract").status_code == 404

    @pytest.mark.description(
        (
            "Missing agent artifacts must return not found instead of a useless signed URL.\n"
            "\n"
            "Test cases:\n"
            "- A missing storage object receives a stable 404 response."
        )
    )
    def test_agent_download_url_returns_not_found_for_missing_agent(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:

        exists = AsyncMock(return_value=False)
        monkeypatch.setattr(S3ObjectStore, "exists", exists)

        response = _client.get("/agents/missing/download-url")

        assert response.status_code == 404
        assert response.json()["detail"] == "Agent 'missing' not found in S3"
        exists.assert_awaited_once_with("agents/missing.zip")

    @pytest.mark.description(
        (
            "Download local bundles through the authenticated organization-scoped route.\n"
            "\n"
            "Test cases:\n"
            "- Download links return agent bytes without requiring a shared filesystem.\n"
            "- Other organizations and missing credentials cannot download the bundle.\n"
            "- Invalid agent names and missing files cannot download."
        )
    )
    def test_local_agent_download_is_scoped_and_requires_authentication(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        org = app.dependency_overrides[get_current_org]()
        monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path))
        local_client = TestClient(app, base_url="http://localhost")
        archive = tmp_path / "orgs" / str(org.id) / "objects/agents/demo.zip"
        archive.parent.mkdir(parents=True)
        archive.write_bytes(b"agent bundle")

        response = local_client.get("/agents/demo/download-url")

        assert response.status_code == 200, response.text
        assert response.json()["expires_in"] == 0
        download_url = response.json()["download_url"]
        assert download_url.startswith("http://localhost/agents/demo/download-url?")
        download = local_client.get(download_url)
        assert download.status_code == 200
        assert download.content == b"agent bundle"
        assert local_client.get("/agents/invalid%3Aname/download-url", params={"download": "true"}).status_code == 400

        with monkeypatch.context() as scoped:
            scoped.setitem(app.dependency_overrides, get_current_org, lambda: Org(id=uuid4(), name="other"))
            assert local_client.get(download_url).status_code == 404
        with monkeypatch.context() as scoped:
            scoped.delitem(app.dependency_overrides, get_current_org)
            scoped.setattr(auth_identity, "AUTH_REQUIRED", True)
            assert local_client.get(download_url).status_code == 401

        archive.unlink()
        assert local_client.get(download_url).status_code == 404

    @pytest.mark.description(
        (
            "An upload records the contract's secret names, uploader and GitHub source, and the list returns them.\n"
            "\n"
            "Test cases:\n"
            "- A source that is not a GitHub URL is rejected with 422.\n"
            "- A ZIP stored without a record is not listed.\n"
            "- A record whose ZIP is gone can still be removed."
        )
    )
    def test_upload_records_secret_names_and_uploader(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        org = app.dependency_overrides[get_current_org]()
        monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path))
        monkeypatch.setitem(
            app.dependency_overrides, get_current_starter, lambda: RequestIdentity(org=org, email="dev@example.com")
        )
        contract = "name: demo\ninstall_cmd: 'true'\nrun_cmd: 'echo {problem_statement_path}'\nsecrets:\n  B_KEY: b\n  A_KEY: a\n"
        archive = _agent_archive(contract=contract)
        local_client = TestClient(app, base_url="http://localhost")

        rejected = local_client.put(
            "/agents/demo",
            params={"source_url": "https://example.com/agents"},
            headers={"Content-Type": "application/zip"},
            content=archive,
        )
        upload = local_client.put(
            "/agents/demo",
            params={"source_url": "https://github.com/example/agents"},
            headers={"Content-Type": "application/zip"},
            content=archive,
        )
        listed = local_client.get("/agents").json()["agents"]

        assert rejected.status_code == 422
        assert upload.status_code == 200, upload.text
        assert [(agent["secret_names"], agent["uploaded_by"], agent["source_url"]) for agent in listed] == [
            (["A_KEY", "B_KEY"], "dev@example.com", "https://github.com/example/agents")
        ]
        assert listed[0]["last_modified"][:19] == upload.json()["last_modified"][:19]

        assert local_client.delete("/agents/demo").status_code == 200
        stored = tmp_path / "orgs" / str(org.id) / "objects/agents/demo.zip"
        stored.write_bytes(archive)

        assert local_client.get("/agents").json()["agents"] == []
        stored.unlink()
        assert (
            local_client.put("/agents/demo", headers={"Content-Type": "application/zip"}, content=archive).status_code
            == 200
        )
        stored.unlink()

        assert local_client.delete("/agents/demo").status_code == 200
        assert local_client.get("/agents").json()["agents"] == []
        assert local_client.delete("/agents/demo").status_code == 404


@pytest.mark.description(
    "Built-in agent bundles remain available and unchanged when replacement or deletion is attempted."
)
@pytest.mark.parametrize("method", ["PUT", "DELETE"])
def test_builtin_agent_is_read_only(
    database_session: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    monkeypatch.setattr(local_config, "resources", LocalResources(data_root=tmp_path))
    org = app.dependency_overrides[get_current_org]()
    monkeypatch.setitem(
        app.dependency_overrides, get_current_starter, lambda: RequestIdentity(org=org, email="dev@example.com")
    )
    local_client = TestClient(app, base_url="http://localhost")
    body = _agent_archive()
    assert (
        local_client.put("/agents/demo", content=body, headers={"content-type": "application/zip"}).status_code == 200
    )
    org = app.dependency_overrides[get_current_org]()
    entry = database_session.get(AgentLibraryEntry, (org.id, "demo"))
    assert entry is not None
    entry.builtin_key = "demo"
    database_session.commit()

    response = local_client.request(method, "/agents/demo", content=body, headers={"content-type": "application/zip"})

    assert response.status_code == 409
    assert "read-only" in response.json()["detail"]
    assert local_client.get("/agents").json()["agents"][0]["builtin_key"] == "demo"
    assert local_client.get("/agents/demo/download-url?download=true").content == body
