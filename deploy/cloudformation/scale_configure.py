import base64
import json
import os
from pathlib import Path
import secrets
import shlex

import boto3
import psycopg2

root = Path(os.environ.get("VALKYRIE_ROOT", "/srv/valkyrie"))
private = root / "private"
private.mkdir(mode=0o700, parents=True, exist_ok=True)
(root / "data").mkdir(parents=True, exist_ok=True)
region = os.environ["AWS_REGION"]
response = boto3.client("secretsmanager", region_name=region).get_secret_value(
    SecretId=os.environ["CONFIGURATION_SECRET_ARN"]
)
configuration = json.loads(response["SecretString"])


def write(name: str, value: str) -> None:
    path = private / name
    path.write_text(value)
    path.chmod(0o600)


def retained(name: str, value: str) -> str:
    path = private / name
    if not path.exists():
        write(name, value)
    return path.read_text()


def environment_file(name: str, values: dict[str, str]) -> None:
    write(name, "".join(f"{key}={shlex.quote(str(value))}\n" for key, value in values.items()))


def dotenv_file(name: str, values: dict[str, str]) -> None:
    def quoted(value: str) -> str:
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

    write(name, "".join(f"{key}={quoted(str(value))}\n" for key, value in values.items()))


generated = {
    "project-token",
    "executor-bootstrap-key",
    "executor-payload-key",
    "auth.json",
    "sandbox.env",
    "local.yaml",
    "tracker.env",
    "projects.env",
    "sandbox-agent-token-key",
    "sandbox-provider.json",
}


project_token = retained("project-token", secrets.token_hex(32))
bootstrap_key = retained("executor-bootstrap-key", secrets.token_hex(32))
payload_key = retained("executor-payload-key", base64.b64encode(secrets.token_bytes(32)).decode())
for name, content in configuration.get("files", {}).items():
    if Path(name).name != name or not isinstance(content, str):
        raise ValueError(f"configuration files need a plain name and text content: {name}")
    if name in generated:
        raise ValueError(f"configuration files cannot replace generated file: {name}")
    write(name, content)
write("auth.json", json.dumps(configuration["auth"]))
provider = json.loads(os.environ["SANDBOX_PROVIDER_CONFIG"])
if not isinstance(provider, dict) or "agent_token_key" in provider:
    raise ValueError("SANDBOX_PROVIDER_CONFIG must be a non-secret JSON object")
provider["agent_token_key"] = retained("sandbox-agent-token-key", secrets.token_hex(32))
write("sandbox-provider.json", json.dumps(provider))
dotenv_file("sandbox.env", configuration.get("sandbox", {}))
write("local.yaml", f"data_root: {root / 'data'}\nsecrets_file: {private / 'sandbox.env'}\n")
user = os.environ["DB_USERNAME"]
password = os.environ["DB_PASSWORD"]
host = os.environ["DB_HOST"]
port = os.environ["DB_PORT"]
connection = psycopg2.connect(host=host, port=port, user=user, password=password, dbname="tracker", sslmode="require")
connection.autocommit = True
with connection.cursor() as cursor:
    cursor.execute("SELECT 1 FROM pg_database WHERE datname = 'projects'")
    if cursor.fetchone() is None:
        cursor.execute("CREATE DATABASE projects")
connection.close()
database = f"postgresql://{user}:{password}@{host}:{port}"
environment = {
    "DATABASE_URL": f"{database}/tracker?sslmode=require",
    "AUTH_REQUIRED": "true",
    "SELF_HOSTED_AUTH_FILE": str(private / "auth.json"),
    "EXECUTOR_LAUNCHER": "local",
    "EXECUTOR_CONTROL_URL": "http://127.0.0.1:8002",
    "EXECUTOR_BOOTSTRAP_KEY": bootstrap_key,
    "EXECUTOR_PAYLOAD_LOCAL_KEY": payload_key,
    "PROJECT_SERVICE_URL": "http://127.0.0.1:8010",
    "PROJECT_SERVICE_TOKEN": project_token,
    "AWS_REGION": region,
    "AWS_DEFAULT_REGION": region,
    "SANDBOX_QUEUE_ENABLED": "false",
    "SENTRY_DSN": "",
    "BENCHMARK_CATALOG_URL": "",
}
environment.update(configuration.get("environment", {}))
environment["SANDBOX_PROVIDER_FILE"] = str(private / "sandbox-provider.json")
passkey_orgs = {name.strip() for name in environment.get("TRACKER_PASSKEY_ORGS", "").split(",") if name.strip()}
passkey_orgs.add(configuration["auth"]["organization"])
environment["TRACKER_PASSKEY_ORGS"] = ",".join(sorted(passkey_orgs))
environment_file("tracker.env", environment)
environment_file(
    "projects.env",
    {
        "DATABASE_URL": f"postgresql://{user}:{password}@{host}:{port}/projects?sslmode=require",
        "PROJECT_SERVICE_TOKEN": environment["PROJECT_SERVICE_TOKEN"],
    },
)
