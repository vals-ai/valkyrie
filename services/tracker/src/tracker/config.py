import math
from enum import Enum
import os
import re
from urllib.parse import urlsplit

from dotenv import load_dotenv

from tracker.auth.oidc import InstallOIDCAuth, load_install_oidc_auth, load_oidc_auth
from tracker.auth.self_hosted import load_self_hosted_keys
from tracker.logging import configure_logging
from tracker.outbound_security import validate_benchmark_name, validate_service_url_syntax

load_dotenv()
configure_logging()


_BENCHMARK_SERVICE_CLOUDMAP_NAMESPACE: str = os.environ.get("BENCHMARK_SERVICE_CLOUDMAP_NAMESPACE", "local")
_CLOUDMAP_PORT = 8001
_BENCHMARK_SERVICE_BASE_URL: str | None = os.environ.get("BENCHMARK_SERVICE_BASE_URL")
BENCHMARK_CATALOG_URL = os.environ.get("BENCHMARK_CATALOG_URL", "").rstrip("/")
PASSKEY_ORGS = frozenset(name.strip() for name in os.environ.get("TRACKER_PASSKEY_ORGS", "").split(",") if name.strip())
ORG_RUN_LIMITS_PARAMETER = os.environ.get("ORG_RUN_LIMITS_PARAMETER") or None
PROVIDER_SPLIT_BENCHMARKS = frozenset(
    name.strip() for name in os.environ.get("PROVIDER_SPLIT_BENCHMARKS", "").split(",") if name.strip()
)
PROVIDER_SPLIT_PROVIDERS = ("daytona", "daytona_v2", "modal")
VALS_SANDBOX_POOL_PROVIDER = "vals_sandbox_pool"
MANAGED_VALS_SANDBOX_SECRETS = frozenset(filter(None, os.environ.get("MANAGED_VALS_SANDBOX_SECRETS", "").split(",")))
MANAGED_VALS_SANDBOX_URL = os.environ.get("MANAGED_VALS_SANDBOX_URL")
DEFAULT_SANDBOX_PROVIDER = os.environ.get("DEFAULT_SANDBOX_PROVIDER", "").strip()
DEFAULT_SANDBOX_PROVIDER_SECRET_NAME = os.environ.get("DEFAULT_SANDBOX_PROVIDER_SECRET_NAME", "").strip()
PLATFORM_DEFAULT_PROVIDER_SECRET_LABEL = "Valkyrie default"
if bool(DEFAULT_SANDBOX_PROVIDER) != bool(DEFAULT_SANDBOX_PROVIDER_SECRET_NAME):
    raise ValueError("DEFAULT_SANDBOX_PROVIDER and DEFAULT_SANDBOX_PROVIDER_SECRET_NAME must be set together")
if DEFAULT_SANDBOX_PROVIDER and not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", DEFAULT_SANDBOX_PROVIDER):
    raise ValueError("DEFAULT_SANDBOX_PROVIDER must be a valid provider name")


def default_sandbox_provider() -> tuple[str, str] | None:
    if DEFAULT_SANDBOX_PROVIDER and DEFAULT_SANDBOX_PROVIDER_SECRET_NAME:
        return DEFAULT_SANDBOX_PROVIDER, DEFAULT_SANDBOX_PROVIDER_SECRET_NAME
    return None


def default_sandbox_provider_name() -> str | None:
    configured = default_sandbox_provider()
    return configured[0] if configured is not None else None


def is_default_sandbox_provider_secret(secret_name: str | None) -> bool:
    configured = default_sandbox_provider()
    return configured is not None and secret_name == configured[1]


class BenchmarkServiceDestination(Enum):
    HOSTED = "hosted"
    CUSTOM = "custom"


def create_benchmark_service_url(benchmark_name: str) -> str:
    benchmark_name = validate_benchmark_name(benchmark_name)

    if _BENCHMARK_SERVICE_BASE_URL:
        return f"https://{benchmark_name}.{_BENCHMARK_SERVICE_BASE_URL}"

    return f"http://{benchmark_name}.{_BENCHMARK_SERVICE_CLOUDMAP_NAMESPACE}:{_CLOUDMAP_PORT}"


def _normalized_origin(url: str) -> tuple[str, str, int]:
    parsed = urlsplit(url)
    assert parsed.hostname is not None
    default_port = 443 if parsed.scheme == "https" else 80
    port = parsed.port if parsed.port is not None else default_port
    return parsed.scheme, parsed.hostname.lower(), port


def classify_benchmark_service_destination(
    benchmark_name: str,
    service_url: str | None,
) -> BenchmarkServiceDestination:
    try:
        hosted_url = create_benchmark_service_url(benchmark_name)
    except ValueError:
        if service_url is not None:
            return BenchmarkServiceDestination.CUSTOM
        raise
    effective_url = service_url or hosted_url
    if _normalized_origin(effective_url) == _normalized_origin(hosted_url):
        return BenchmarkServiceDestination.HOSTED
    return BenchmarkServiceDestination.CUSTOM


def _positive_int_setting(name: str, default: int) -> int:
    value = int(os.environ.get(name, str(default)))
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")

    return value


def _positive_float_setting(name: str) -> float:
    value = float(os.environ[name])
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number")

    return value


EXTERNAL_SERVICE_GATEWAY_URL = os.environ.get("EXTERNAL_SERVICE_GATEWAY_URL", "").rstrip("/") or None
GENERATION_PROXY_BASE_URL = os.environ.get("GENERATION_PROXY_BASE_URL", "").rstrip("/") or None
UPSTREAM_MODEL_GATEWAY_URL = os.environ.get("UPSTREAM_MODEL_GATEWAY_URL", "").rstrip("/") or None
EXTERNAL_SERVICE_GATEWAY_CONTROL_TOKEN = os.environ.get("EXTERNAL_SERVICE_GATEWAY_CONTROL_TOKEN")
PROJECT_SERVICE_TOKEN = os.environ.get("PROJECT_SERVICE_TOKEN", "")
USAGE_FEED_TOKEN = os.environ.get("USAGE_FEED_TOKEN", "")
STATUS_PAGE_API_TOKEN = os.environ.get("BETTERSTACK_API_TOKEN") or None
STATUS_PAGE_ID = os.environ.get("STATUS_PAGE_ID", "272329")
STATUS_PAGE_API_URL = os.environ.get("STATUS_PAGE_API_URL", "https://uptime.betterstack.com/api/v2")
EXTERNAL_SERVICE_GATEWAY_CREDIT_CAP_SECONDS = (
    _positive_float_setting("EXTERNAL_SERVICE_GATEWAY_CREDIT_CAP_SECONDS")
    if EXTERNAL_SERVICE_GATEWAY_URL is not None
    else None
)


def project_service_configuration() -> tuple[str, str]:
    url = os.environ["PROJECT_SERVICE_URL"]
    token = os.environ["PROJECT_SERVICE_TOKEN"]
    if not url or not token:
        raise ValueError("PROJECT_SERVICE_URL and PROJECT_SERVICE_TOKEN must be nonempty")
    return url, token


RUN_ACCESS_KEY_TTL_SECONDS = _positive_int_setting("RUN_ACCESS_KEY_TTL_SECONDS", 14 * 24 * 3600)
AGENT_UPLOAD_MAX_BYTES = _positive_int_setting("AGENT_UPLOAD_MAX_BYTES", 1073741824)
DATASET_ARCHIVE_UPLOAD_MAX_BYTES = _positive_int_setting("DATASET_ARCHIVE_UPLOAD_MAX_BYTES", 4294967296)
DATASET_UPLOAD_ORIGINS = tuple(
    origin.strip() for origin in os.environ.get("DATASET_UPLOAD_ORIGINS", "").split(",") if origin.strip()
)
DATASET_TASK_UPLOAD_MAX_BYTES = _positive_int_setting("DATASET_TASK_UPLOAD_MAX_BYTES", 4294967296)
AGENT_ARCHIVE_MAX_EXPANDED_BYTES = _positive_int_setting("AGENT_ARCHIVE_MAX_EXPANDED_BYTES", 5368709120)
AGENT_ARCHIVE_MAX_ENTRIES = _positive_int_setting("AGENT_ARCHIVE_MAX_ENTRIES", 100000)

AWS_S3_BUCKET = os.environ.get("AWS_S3_BUCKET", "agentic-harness")
AWS_SHARED_SECRET_TENANTS = os.environ.get("AWS_SHARED_SECRET_TENANTS", "")
METRIC_RUNNER_FUNCTION = os.environ.get("METRIC_RUNNER_FUNCTION", "")
DATASET_UPLOAD_FUNCTION = os.environ.get("DATASET_UPLOAD_FUNCTION", "")
TRAJECTORY_CONVERTER_FUNCTION = os.environ.get("TRAJECTORY_CONVERTER_FUNCTION", "")
AWS_TENANT_ACCESS_ROLE_ARN = os.environ.get("AWS_TENANT_ACCESS_ROLE_ARN")
AWS_DEPLOYMENT_ACCOUNT_ID = os.environ.get("AWS_DEPLOYMENT_ACCOUNT_ID")
AWS_DEPLOYMENT_REGION = os.environ.get("AWS_DEPLOYMENT_REGION") or os.environ.get("AWS_REGION")
AWS_DEPLOYMENT_S3_BUCKET = os.environ.get("AWS_DEPLOYMENT_S3_BUCKET")
AWS_TENANT_BUCKET_PREFIX = os.environ.get("AWS_TENANT_BUCKET_PREFIX")
TENANT_DATA_KMS_KEY_ID = os.environ.get("TENANT_DATA_KMS_KEY_ID") or None
TENANT_DATA_PRINCIPALS = tuple(
    principal.strip() for principal in os.environ.get("TENANT_DATA_PRINCIPALS", "").split(",") if principal.strip()
)
TENANT_BUCKET_PRINCIPALS = tuple(
    principal.strip() for principal in os.environ.get("TENANT_BUCKET_PRINCIPALS", "").split(",") if principal.strip()
)
DEFAULT_AGENTS_ORG = os.environ.get("DEFAULT_AGENTS_ORG", "valkyrie-defaults")
AWS_DEPLOYMENT_LOG_GROUP = os.environ.get("AWS_DEPLOYMENT_LOG_GROUP")
AWS_DEPLOYMENT_LOG_RETENTION_DAYS = os.environ.get("AWS_DEPLOYMENT_LOG_RETENTION_DAYS")
ENVIRONMENT = os.environ.get("ENVIRONMENT", "development")


def build_database_url() -> str:
    if url := os.environ.get("DATABASE_URL"):
        return url
    db_user = os.environ.get("DB_USERNAME", "tracker")
    db_pass = os.environ.get("DB_PASSWORD", "tracker")
    db_host = os.environ.get("DB_HOST", "localhost")
    db_port = os.environ.get("DB_PORT", "5432")
    db_name = os.environ.get("DB_NAME", "tracker")
    return f"postgresql://{db_user}:{db_pass}@{db_host}:{db_port}/{db_name}"


AUTH_REQUIRED = os.environ.get("AUTH_REQUIRED", "false").lower() == "true"
SELF_HOSTED_AUTH_FILE = os.environ.get("SELF_HOSTED_AUTH_FILE", "")
SELF_SERVE_ORGS_ENABLED = os.environ.get("SELF_SERVE_ORGS_ENABLED", "false").lower() == "true"
VALKYRIE_STAGE = os.environ.get("VALKYRIE_STAGE", "")
ORG_CONSOLE_ENABLED = os.environ.get("ORG_CONSOLE_ENABLED", "true").lower() == "true"
TRACKER_PUBLIC_URL = os.environ.get("TRACKER_PUBLIC_URL", "").rstrip("/")
USAGE_TOKEN_KMS_KEY_ID = os.environ.get("USAGE_TOKEN_KMS_KEY_ID", "")
USAGE_TOKEN_PREVIOUS_KMS_KEY_ID = os.environ.get("USAGE_TOKEN_PREVIOUS_KMS_KEY_ID", "")
SANDBOX_QUEUE_ENABLED = os.environ.get("SANDBOX_QUEUE_ENABLED", "false").lower() == "true"
SANDBOX_BUILD_RATE_PER_MINUTE = int(os.environ.get("SANDBOX_BUILD_RATE_PER_MINUTE", "0"))
SANDBOX_CHECKPOINT_INTERVAL_SECONDS = float(os.environ.get("SANDBOX_CHECKPOINT_INTERVAL_SECONDS", "0"))
SANDBOX_CHECKPOINT_RETAIN = int(os.environ.get("SANDBOX_CHECKPOINT_RETAIN", "2"))
SANDBOX_CHECKPOINT_COOLDOWN_SECONDS = float(os.environ.get("SANDBOX_CHECKPOINT_COOLDOWN_SECONDS", "60"))
SANDBOX_CHECKPOINT_SWEEP_INTERVAL_SECONDS = float(os.environ.get("SANDBOX_CHECKPOINT_SWEEP_INTERVAL_SECONDS", "60"))
DESCOPE_PROJECT_ID = os.environ.get("DESCOPE_PROJECT_ID", "")
DESCOPE_MANAGEMENT_KEY = os.environ.get("DESCOPE_MANAGEMENT_KEY", "")
SESSION_COOKIE = os.environ.get("SESSION_COOKIE_NAME") or "DS"
PLATFORM_ORIGINS = frozenset(
    origin.strip() for origin in os.environ.get("PLATFORM_CORS_ORIGINS", "").split(",") if origin.strip()
)
if "*" in PLATFORM_ORIGINS:
    raise ValueError("PLATFORM_CORS_ORIGINS must list explicit origins")
PLATFORM_URL = os.environ.get("PLATFORM_URL", "").rstrip("/")
ADMIN_URL = os.environ.get("ADMIN_URL", "").strip().rstrip("/") or None
INVITE_EMAIL_SENDER = os.environ.get("INVITE_EMAIL_SENDER", "")
if SELF_HOSTED_AUTH_FILE and (not AUTH_REQUIRED or DESCOPE_PROJECT_ID or DESCOPE_MANAGEMENT_KEY):
    raise ValueError("SELF_HOSTED_AUTH_FILE requires AUTH_REQUIRED=true and no Descope configuration")
if SELF_HOSTED_AUTH_FILE:
    load_self_hosted_keys(SELF_HOSTED_AUTH_FILE)
SELF_HOSTED_MODEL_GATEWAY_URL = (
    os.environ.get("SELF_HOSTED_MODEL_GATEWAY_URL", os.environ.get("MODEL_GATEWAY_URL", "")).strip()
    if SELF_HOSTED_AUTH_FILE
    else ""
)
if SELF_HOSTED_MODEL_GATEWAY_URL:
    SELF_HOSTED_MODEL_GATEWAY_URL = validate_service_url_syntax(SELF_HOSTED_MODEL_GATEWAY_URL)


def is_self_hosted_model_gateway(url: str) -> bool:
    return bool(SELF_HOSTED_MODEL_GATEWAY_URL) and _normalized_origin(url) == _normalized_origin(
        SELF_HOSTED_MODEL_GATEWAY_URL
    )


identity_document = os.environ.get("TRACKER_INSTALL_IDENTITY")
if identity_document is None and os.environ.get("TRACKER_INSTALL_IDENTITY_REQUIRED") == "true":
    raise ValueError("TRACKER_INSTALL_IDENTITY is missing")
OIDC_AUTH = (
    load_install_oidc_auth(
        identity_document, SELF_HOSTED_AUTH_FILE, jwks_proxy=os.environ.get("TRACKER_INSTALL_JWKS_PROXY", "")
    )
    if identity_document is not None and identity_document != "legacy"
    else load_oidc_auth(
        issuer=os.environ.get("OIDC_ISSUER", ""),
        audience=os.environ.get("OIDC_AUDIENCE", ""),
        jwks_url=os.environ.get("OIDC_JWKS_URL", ""),
        principals_file=os.environ.get("OIDC_PRINCIPALS_FILE", ""),
        local_keys_file=SELF_HOSTED_AUTH_FILE,
    )
)
SAAS_MULTI_ORG = isinstance(OIDC_AUTH, InstallOIDCAuth) and OIDC_AUTH.identity.saas_multi_org
if SAAS_MULTI_ORG:
    for setting, value in (
        ("AWS_TENANT_BUCKET_PREFIX", AWS_TENANT_BUCKET_PREFIX),
        ("AWS_DEPLOYMENT_ACCOUNT_ID", AWS_DEPLOYMENT_ACCOUNT_ID),
        ("AWS_DEPLOYMENT_REGION", AWS_DEPLOYMENT_REGION),
    ):
        if not value or not value.strip():
            raise ValueError(f"{setting} is required for SaaS tenant storage")
DESCOPE_BASE_URL = os.environ.get("DESCOPE_BASE_URL", "https://api.descope.com").rstrip("/")
DESCOPE_CLI_CLIENT_ID = os.environ.get("DESCOPE_CLI_CLIENT_ID", "")
DESCOPE_ORG_ADMIN_ROLE = os.environ.get("DESCOPE_ORG_ADMIN_ROLE", "Valkyrie Admin")
PLATFORM_ADMIN_PERMISSION = "platform-admin"
USAGE_EXPORT_TOKEN = os.environ.get("USAGE_EXPORT_TOKEN", "")
PAYMENT_SERVICE_URL = os.environ.get("PAYMENT_SERVICE_URL", "").rstrip("/")
BILLING_MARKUP_PERCENT = os.environ.get("BILLING_MARKUP_PERCENT", "{}")
