import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from fastapi import HTTPException
import pytest
from starlette.requests import Request

import tracker.auth.identity as auth_identity
from tracker.auth.identity import _authorize_runner as authorize_runner
from tracker.auth.identity import _get_credentials as get_credentials

KEY = "customer-key" * 3
REPLACEMENT_KEY = "replacement-key" * 3


@pytest.fixture
def auth_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "auth.json"
    path.write_text(
        json.dumps(
            {
                "organization": "customer.example",
                "keys": [
                    {
                        "id": "engineer",
                        "email": "engineer@customer.example",
                        "sha256": hashlib.sha256(KEY.encode()).hexdigest(),
                    }
                ],
            }
        )
    )
    monkeypatch.setattr(auth_identity, "AUTH_REQUIRED", True)
    monkeypatch.setattr(auth_identity.config, "SELF_HOSTED_AUTH_FILE", str(path))
    return path


def _request(headers: dict[str, str], method: str = "GET", path: str = "/runs") -> Request:
    return Request(
        {
            "type": "http",
            "method": method,
            "path": path,
            "headers": [(name.encode(), value.encode()) for name, value in headers.items()],
        }
    )


@pytest.mark.description("Customer-local access keys authenticate without external identity services.")
class TestSelfHostedKeys:
    @pytest.mark.parametrize("revoke", [False, True])
    @pytest.mark.description("Valid local key files allow startup, including after the last key is revoked.")
    def test_valid_startup(self, auth_file: Path, revoke: bool) -> None:
        if revoke:
            keys = json.loads(auth_file.read_text())
            keys["keys"] = []
            auth_file.write_text(json.dumps(keys))
        environment = dict(os.environ, SELF_HOSTED_AUTH_FILE=str(auth_file), AUTH_REQUIRED="true")
        environment.update(DESCOPE_PROJECT_ID="", DESCOPE_MANAGEMENT_KEY="")
        subprocess.run(
            [sys.executable, "-c", "import tracker.config"],
            env=environment,
            capture_output=True,
            text=True,
            check=True,
        )

    @pytest.mark.parametrize("content", [None, "{}", "not-json"])
    @pytest.mark.description("Missing or invalid local key files stop Tracker startup.")
    def test_invalid_startup(self, tmp_path: Path, content: str | None) -> None:
        path = tmp_path / "auth.json"
        if content is not None:
            path.write_text(content)
        environment = dict(os.environ, SELF_HOSTED_AUTH_FILE=str(path), AUTH_REQUIRED="true")
        environment.update(DESCOPE_PROJECT_ID="", DESCOPE_MANAGEMENT_KEY="")
        result = subprocess.run(
            [sys.executable, "-c", "import tracker.config"],
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode != 0
        assert "FileNotFoundError" in result.stderr if content is None else "ValidationError" in result.stderr

    @pytest.mark.parametrize("identity", [None, "", "{}", "legacy"])
    @pytest.mark.description(
        "A missing or invalid installation identity stops Tracker instead of falling back to local auth."
    )
    def test_install_identity_requires_valid_json(self, auth_file: Path, identity: str | None) -> None:
        environment = dict(
            os.environ,
            SELF_HOSTED_AUTH_FILE=str(auth_file),
            AUTH_REQUIRED="true",
            DESCOPE_PROJECT_ID="",
            DESCOPE_MANAGEMENT_KEY="",
            TRACKER_INSTALL_IDENTITY_REQUIRED="true",
        )
        environment.pop("TRACKER_INSTALL_IDENTITY", None)
        if identity is not None:
            environment["TRACKER_INSTALL_IDENTITY"] = identity
        result = subprocess.run(
            [sys.executable, "-c", "import tracker.config"], env=environment, capture_output=True, text=True
        )
        if identity == "legacy":
            assert result.returncode == 0, result.stderr
        else:
            assert result.returncode != 0
            assert ("TRACKER_INSTALL_IDENTITY is missing" if identity is None else "ValidationError") in result.stderr

    @pytest.mark.description("A configured key binds a run to its customer organization and owner.")
    async def test_owner(self, auth_file: Path) -> None:
        credentials = await get_credentials(_request({"x-api-key": KEY}))
        assert credentials is not None
        assert (credentials.tenant_name, credentials.user_id, credentials.email) == (
            "customer.example",
            "engineer",
            "engineer@customer.example",
        )
        assert await authorize_runner(credentials) == credentials

    @pytest.mark.parametrize(
        ("headers", "status"),
        [
            ({}, 401),
            ({"x-api-key": "invalid"}, 401),
            ({"authorization": "Bearer customer-key"}, 401),
            ({"x-api-key": KEY, "x-valkyrie-tenant": "other.example"}, 403),
        ],
    )
    @pytest.mark.description("Missing, invalid, session and cross-organization credentials are refused.")
    async def test_refused(self, auth_file: Path, headers: dict[str, str], status: int) -> None:
        with pytest.raises(HTTPException) as error:
            await get_credentials(_request(headers))
        assert error.value.status_code == status

    @pytest.mark.description("A key removed from the file is revoked on the next request.")
    async def test_rotation(self, auth_file: Path) -> None:
        values = json.loads(auth_file.read_text())
        values["keys"][0]["sha256"] = hashlib.sha256(REPLACEMENT_KEY.encode()).hexdigest()
        auth_file.write_text(json.dumps(values))
        with pytest.raises(HTTPException) as error:
            await get_credentials(_request({"x-api-key": KEY}))
        assert error.value.status_code == 401
        assert await get_credentials(_request({"x-api-key": REPLACEMENT_KEY})) is not None

    @pytest.mark.description(
        "Read-only local keys cannot start runs or change resources, but they can mint usage tokens."
    )
    async def test_read_only(self, auth_file: Path) -> None:
        values = json.loads(auth_file.read_text())
        values["keys"][0]["read_only"] = True
        auth_file.write_text(json.dumps(values))
        assert await get_credentials(_request({"x-api-key": KEY})) is not None
        with pytest.raises(HTTPException) as error:
            await get_credentials(_request({"x-api-key": KEY}, "POST"))
        assert error.value.status_code == 403
        assert await get_credentials(_request({"x-api-key": KEY}, "POST", "/usage-tokens")) is not None

    @pytest.mark.description("Revoking the last customer-local access key denies all requests.")
    async def test_last_key_revocation(self, auth_file: Path) -> None:
        values = json.loads(auth_file.read_text())
        values["keys"] = []
        auth_file.write_text(json.dumps(values))
        with pytest.raises(HTTPException) as error:
            await get_credentials(_request({"x-api-key": KEY}))
        assert error.value.status_code == 401

    @pytest.mark.description("Short tokens are refused even when their hash is configured.")
    async def test_short_key(self, auth_file: Path) -> None:
        values = json.loads(auth_file.read_text())
        values["keys"][0]["sha256"] = hashlib.sha256(b"short").hexdigest()
        auth_file.write_text(json.dumps(values))
        with pytest.raises(HTTPException) as error:
            await get_credentials(_request({"x-api-key": "short"}))
        assert error.value.status_code == 401
