import pytest

import json
import os
from pathlib import Path
import subprocess
import sys

from tracker.clients.model_gateway import machine


@pytest.mark.description("A self-hosted Tracker accepts its configured inference origin without a machine key.")
def test_self_hosted_inference_gateway_without_machine_key(tmp_path: Path) -> None:
    keys = tmp_path / "keys.json"
    keys.write_text('{"organization":"customer","keys":[]}')
    env = os.environ | {
        "AUTH_REQUIRED": "true",
        "SELF_HOSTED_AUTH_FILE": str(keys),
        "SELF_HOSTED_MODEL_GATEWAY_URL": "http://10.82.1.12:8080",
        "MODEL_GATEWAY_PROJECT_KEYS_MODE": "manual",
        "MODEL_GATEWAY_URL": "",
        "MODEL_GATEWAY_MACHINE_API_KEY": "",
    }

    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from tracker.config import is_self_hosted_model_gateway; "
            "from tracker.clients.model_gateway.machine import validate_enabled_project_gateway; "
            "validate_enabled_project_gateway(); "
            "assert is_self_hosted_model_gateway('http://10.82.1.12:8080'); "
            "assert not is_self_hosted_model_gateway('http://10.82.1.13:8080')",
        ],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr


@pytest.mark.description("A self-hosted Tracker accepts surrounding whitespace in the legacy Gateway URL.")
def test_self_hosted_gateway_trims_legacy_url(tmp_path: Path) -> None:
    keys = tmp_path / "keys.json"
    keys.write_text('{"organization":"customer","keys":[]}')
    env = os.environ | {
        "AUTH_REQUIRED": "true",
        "SELF_HOSTED_AUTH_FILE": str(keys),
        "MODEL_GATEWAY_PROJECT_KEYS_MODE": "manual",
        "MODEL_GATEWAY_URL": "  http://10.82.1.12:8080  ",
        "MODEL_GATEWAY_MACHINE_API_KEY": "machine-token",
        "VALKYRIE_STAGE": "dev",
    }
    env.pop("SELF_HOSTED_MODEL_GATEWAY_URL", None)

    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from tracker.config import is_self_hosted_model_gateway; "
            "from tracker.clients.model_gateway.machine import validate_enabled_project_gateway; "
            "validate_enabled_project_gateway(); "
            "assert is_self_hosted_model_gateway('http://10.82.1.12:8080')",
        ],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr


@pytest.mark.description("Tracker starts in SaaS mode only when all tenant storage settings are present.")
@pytest.mark.parametrize(
    "missing", [None, "AWS_TENANT_BUCKET_PREFIX", "AWS_DEPLOYMENT_ACCOUNT_ID", "AWS_DEPLOYMENT_REGION"]
)
def test_saas_tenant_storage_at_startup(tmp_path: Path, missing: str | None) -> None:
    keys = tmp_path / "keys.json"
    keys.write_text('{"organization":"operator","keys":[]}')
    identity = {
        "issuer": "https://identity.example",
        "jwks_url": "https://identity.example/jwks",
        "token_url": "https://identity.example/token",
        "audience": "tracker",
        "client_id": "user-client",
        "service_client_id": "service-client",
        "service_client_secret_arn": "arn:aws:secretsmanager:us-east-1:123456789012:secret:service",
        "organization": "operator",
        "saas_multi_org": True,
        "tenant_claim": "tenant",
        "member_group": "member",
    }
    env = {
        **os.environ,
        "PYTHON_DOTENV_DISABLED": "1",
        "TRACKER_INSTALL_IDENTITY": json.dumps(identity),
        "AUTH_REQUIRED": "true",
        "SELF_HOSTED_AUTH_FILE": str(keys),
        "DESCOPE_PROJECT_ID": "",
        "DESCOPE_MANAGEMENT_KEY": "",
        "AWS_TENANT_BUCKET_PREFIX": "demo-tenant",
        "AWS_DEPLOYMENT_ACCOUNT_ID": "123456789012",
        "AWS_DEPLOYMENT_REGION": "us-east-1",
        "AWS_REGION": "",
    }
    if missing:
        env.pop(missing)
    result = subprocess.run(
        [sys.executable, "-c", "import tracker.config"], env=env, cwd=tmp_path, capture_output=True, text=True
    )
    if missing:
        assert result.returncode != 0
        assert f"{missing} is required for SaaS tenant storage" in result.stderr
    else:
        assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("mode", "url", "key", "stage", "invalid_setting"),
    [
        ("manual", "", "", "", None),
        ("manual", "https://gateway.example", "machine-token", "dev", None),
        ("automatic", "", "", "dev", "MODEL_GATEWAY_URL"),
        ("provision", "https://gateway.example:bad", "machine-token", "dev", "MODEL_GATEWAY_URL"),
        ("provision", "https://gateway.example:65536", "machine-token", "dev", "MODEL_GATEWAY_URL"),
        ("invalid", "", "", "dev", "MODEL_GATEWAY_PROJECT_KEYS_MODE"),
        ("manual", "https://gateway.example", "", "dev", "MODEL_GATEWAY_MACHINE_API_KEY"),
        ("manual", "https://gateway.example", "machine-token", "", "VALKYRIE_STAGE"),
    ],
)
@pytest.mark.description(
    "Startup allows a disabled Gateway and names the setting to fix when it cannot use the Gateway."
)
def test_project_gateway_configuration_at_startup(
    monkeypatch: pytest.MonkeyPatch, mode: str, url: str, key: str, stage: str, invalid_setting: str | None
) -> None:
    monkeypatch.setenv("MODEL_GATEWAY_PROJECT_KEYS_MODE", mode)
    monkeypatch.setenv("MODEL_GATEWAY_URL", url)
    monkeypatch.setenv("MODEL_GATEWAY_MACHINE_API_KEY", key)
    monkeypatch.setattr(machine, "VALKYRIE_STAGE", stage)

    if invalid_setting is None:
        machine.validate_enabled_project_gateway()
    else:
        with pytest.raises(ValueError, match=f"Set {invalid_setting} "):
            machine.validate_enabled_project_gateway()


@pytest.mark.description("`TRACKER_PASSKEY_ORGS` parsing into `PASSKEY_ORGS` and `GATEWAY_KEY_ORGS`.")
class TestPasskeyOrgs:
    @pytest.mark.description(
        "Passkey orgs are trimmed and sorted, and each also gets a gateway key along with `vals.ai`."
    )
    def test_listed_orgs_are_trimmed_and_get_gateway_keys(self, tmp_path: Path) -> None:
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                "import json; from tracker.config import GATEWAY_KEY_ORGS, PASSKEY_ORGS; "
                "print(json.dumps([sorted(PASSKEY_ORGS), sorted(GATEWAY_KEY_ORGS)]))",
            ],
            env={**os.environ, "TRACKER_PASSKEY_ORGS": " passkey-org ,other,"},
            cwd=tmp_path,
            capture_output=True,
            text=True,
            check=True,
        )

        passkey_orgs, gateway_key_orgs = json.loads(result.stdout.splitlines()[-1])
        assert passkey_orgs == ["other", "passkey-org"]
        assert gateway_key_orgs == ["other", "passkey-org", "vals.ai"]
