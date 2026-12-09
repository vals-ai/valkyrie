import base64
import json
import os
from pathlib import Path
import secrets
import shlex
import ssl
from urllib.parse import urlsplit

import boto3
import psycopg2

root = Path(os.environ.get("VALKYRIE_ROOT", "/srv/valkyrie"))
private = root / "private"
private.mkdir(mode=0o700, parents=True, exist_ok=True)
(root / "data").mkdir(parents=True, exist_ok=True)
region = os.environ["AWS_REGION"]
secrets_manager = boto3.client("secretsmanager", region_name=region)
response = secrets_manager.get_secret_value(SecretId=os.environ["CONFIGURATION_SECRET_ARN"])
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


def vals_sandbox_config(secret: str) -> dict[str, str]:
    try:
        values = json.loads(secret)
        url = values["VALS_SANDBOX_API_URL"]
        key = values["VALS_SANDBOX_API_KEY"]
        if not isinstance(url, str) or not isinstance(key, str) or not key.strip():
            raise ValueError
        endpoint = urlsplit(url)
        if endpoint.scheme != "https" or not endpoint.hostname or endpoint.username is not None:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError("Vals Sandbox secret must contain an HTTPS API URL and an org API key") from None
    return {"type": "vals_sandbox", "VALS_SANDBOX_API_URL": url, "VALS_SANDBOX_API_KEY": key}


generated = {
    "project-token",
    "executor-bootstrap-key",
    "executor-payload-key",
    "auth.json",
    "sandbox.env",
    "local.yaml",
    "tracker.env",
    "projects.env",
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
provider = secrets_manager.get_secret_value(SecretId=os.environ["VALS_SANDBOX_SECRET_ARN"])
provider_config = vals_sandbox_config(provider["SecretString"])
if default_egress := os.environ.get("VALS_SANDBOX_DEFAULT_EGRESS"):
    provider_config["VALS_SANDBOX_DEFAULT_EGRESS"] = default_egress
write("sandbox-provider.json", json.dumps(provider_config))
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
if proxy_url := os.environ.get("CUSTOMER_PROXY_URL"):
    proxy_directory = root / "gateway-proxy"
    proxy_directory.mkdir(mode=0o755, exist_ok=True)
    proxy_environment = {"HTTP_PROXY": proxy_url, "HTTPS_PROXY": proxy_url, "ALL_PROXY": "", "NO_PROXY": ""}
    if trusted_ca := configuration.get("files", {}).get("trusted-ca.pem"):
        if not ssl.create_default_context(cadata=trusted_ca).get_ca_certs():
            raise ValueError("files.trusted-ca.pem must contain a CA certificate")
        public_roots = ssl.get_default_verify_paths().cafile
        if not public_roots:
            raise ValueError("Public CA bundle is missing")
        bundle = proxy_directory / "ca-bundle.pem"
        bundle.write_text(Path(public_roots).read_text() + "\n" + trusted_ca)
        bundle.chmod(0o644)
        proxy_environment["SSL_CERT_FILE"] = "/srv/valkyrie/private/ca-bundle.pem"
    proxy_file = proxy_directory / ".proxy.env"
    proxy_file.write_text("".join(f"{key}={shlex.quote(value)}\n" for key, value in proxy_environment.items()))
    proxy_file.chmod(0o644)
    proxy_file.replace(proxy_directory / "proxy.env")
for key in ("AWS_TENANT_BUCKET_PREFIX", "AWS_DEPLOYMENT_ACCOUNT_ID"):
    if key in os.environ:
        environment[key] = os.environ[key]
environment["TRACKER_INSTALL_IDENTITY_REQUIRED"] = "true"
if "TRACKER_INSTALL_IDENTITY" in os.environ:
    environment["TRACKER_INSTALL_IDENTITY"] = os.environ["TRACKER_INSTALL_IDENTITY"]
environment["SANDBOX_PROVIDER_FILE"] = str(private / "sandbox-provider.json")
environment["VALS_SANDBOX_PROBE_IMAGE"] = os.environ["VALS_SANDBOX_PROBE_IMAGE"]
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
