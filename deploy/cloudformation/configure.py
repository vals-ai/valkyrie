import base64
import json
import os
from pathlib import Path
import secrets
import subprocess

root = Path("/srv/valkyrie")
private = root / "private"
private.mkdir(mode=0o700, exist_ok=True)
response = subprocess.check_output(
    [
        "aws",
        "secretsmanager",
        "get-secret-value",
        "--secret-id",
        os.environ["CONFIGURATION_SECRET_ARN"],
        "--region",
        os.environ["AWS_REGION"],
        "--output",
        "json",
    ]
)
configuration = json.loads(json.loads(response)["SecretString"])
sandbox = configuration.get("vals_sandbox")
if not isinstance(sandbox, dict) or set(sandbox) != {"VALS_SANDBOX_API_URL", "VALS_SANDBOX_API_KEY"}:
    raise ValueError(
        "Update the customer configuration secret before replacing the node. "
        "Add vals_sandbox.VALS_SANDBOX_API_URL and vals_sandbox.VALS_SANDBOX_API_KEY, preserve auth, "
        "and remove the legacy daytona block."
    )


def write(name: str, value: str) -> None:
    path = private / name
    path.write_text(value)
    path.chmod(0o600)


def retained(name: str, value: str) -> str:
    path = private / name
    if not path.exists():
        write(name, value)
    return path.read_text()


password = retained("database-password", secrets.token_hex(32))
project_token = retained("project-token", secrets.token_hex(32))
bootstrap_key = retained("executor-bootstrap-key", secrets.token_hex(32))
payload_key = retained("executor-payload-key", base64.b64encode(secrets.token_bytes(32)).decode())
write("auth.json", json.dumps(configuration["auth"]))
write("sandbox.env", "")
write("sandbox-provider.json", json.dumps({**sandbox, "type": "vals_sandbox"}))
write("local.yaml", "data_root: /srv/valkyrie/data\nsecrets_file: /srv/valkyrie/private/sandbox.env\n")
environment = {
    "DATABASE_URL": f"postgresql://tracker:{password}@127.0.0.1:5432/tracker",
    "AUTH_REQUIRED": "true",
    "SELF_HOSTED_AUTH_FILE": "/srv/valkyrie/private/auth.json",
    "EXECUTOR_LAUNCHER": "local",
    "EXECUTOR_CONTROL_URL": "http://127.0.0.1:8002",
    "EXECUTOR_BOOTSTRAP_KEY": bootstrap_key,
    "EXECUTOR_PAYLOAD_LOCAL_KEY": payload_key,
    "PROJECT_SERVICE_URL": "http://127.0.0.1:8010",
    "PROJECT_SERVICE_TOKEN": project_token,
    "AWS_REGION": os.environ["AWS_REGION"],
    "AWS_DEFAULT_REGION": os.environ["AWS_REGION"],
    "SANDBOX_QUEUE_ENABLED": "false",
    "SANDBOX_PROVIDER_FILE": "/srv/valkyrie/private/sandbox-provider.json",
    "SENTRY_DSN": "",
    "BENCHMARK_CATALOG_URL": "",
}
write("tracker.env", "\n".join(f"{name}={value}" for name, value in environment.items()) + "\n")
write("postgres.env", f"POSTGRES_USER=tracker\nPOSTGRES_DB=tracker\nPOSTGRES_PASSWORD={password}\n")
write("projects-postgres.env", f"POSTGRES_USER=projects\nPOSTGRES_DB=projects\nPOSTGRES_PASSWORD={password}\n")
write(
    "projects.env",
    f"DATABASE_URL=postgresql://projects:{password}@127.0.0.1:5433/projects\nPROJECT_SERVICE_TOKEN={project_token}\n",
)
