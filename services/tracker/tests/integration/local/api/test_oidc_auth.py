from collections.abc import Generator
from datetime import UTC, datetime
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from threading import Thread
from typing import Any, cast
from unittest.mock import Mock
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import Depends, FastAPI
from fastapi import HTTPException
from fastapi.testclient import TestClient
import httpx
import jwt
from jwt import PyJWKClient
from jwt.algorithms import RSAAlgorithm
import pytest
from sqlmodel import Session

import main as tracker_main
from tests.factories import make_benchmark
from tests.unit.datasets.support import TASK, archive_digest_of, zip_bytes
from tests.utils import TEST_ORG_ID
import tracker.auth.descope as auth_descope
import tracker.auth.identity as auth_identity
from tracker.api.login import router
from tracker.api.organizations import router as organization_router
from tracker.auth.identity import RequestIdentity, get_current_identity, get_current_runner
from tracker.auth.oidc import InstallIdentity, InstallOIDCAuth, load_install_oidc_auth, load_oidc_auth
from tracker.aws.tenant_storage import TenantBucketError
from tracker.database.models import DEFAULT_ORG_NAME, BenchmarkDefinition, Dataset, DatasetVersion, Org
from tracker.database.session import get_session
from tracker.local import config as local_config
from tracker.local.resources import LocalResources
from tracker.repositories.organization import OrganizationRepository

NOW = 2_000_000_000
ISSUER = "https://identity.customer.example/"
AUDIENCE = "https://tracker.customer.example"
EMAIL = "engineer@customer.example"
LOCAL_KEY = "local-proof-access-key-at-least-32-characters"


@pytest.mark.description("The install acceptance client can start only its pinned dataset and read only its own runs.")
def test_install_acceptance_routes(
    local_app: FastAPI,
    database_session: Session,
    signing_key: rsa.RSAPrivateKey,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark = BenchmarkDefinition(org_id=TEST_ORG_ID, name="fixture")
    pinned = Dataset(benchmark_definition_id=benchmark.id, name="acceptance")
    other = Dataset(benchmark_definition_id=benchmark.id, name="another")
    database_session.add(benchmark)
    database_session.flush()
    database_session.add_all([pinned, other])
    database_session.flush()
    database_session.add_all(
        [
            DatasetVersion(dataset_id=dataset.id, revision=1, digest="sha256:" + "a" * 64, task_count=0)
            for dataset in (pinned, other)
        ]
    )
    database_session.commit()
    other_run = make_benchmark(started_by_id="oidc-service:valsmith", session=database_session)
    keys = tmp_path / "auth.json"
    keys.write_text(json.dumps({"organization": DEFAULT_ORG_NAME, "keys": []}))
    verifier = load_install_oidc_auth(
        json.dumps(
            {
                "issuer": ISSUER,
                "jwks_url": f"{ISSUER}jwks",
                "token_url": f"{ISSUER}token",
                "audience": AUDIENCE,
                "client_id": "users",
                "organization": DEFAULT_ORG_NAME,
                "tenant_claim": "tenant",
                "member_group": "member",
                "admin_group": "admin",
                "service_client_id": "valsmith",
                "service_client_secret_arn": "server-secret",
                "acceptance_client_id": "fixture-client",
                "acceptance_client_secret_arn": "fixture-secret",
                "acceptance_repository": "owner/fixture",
                "acceptance_dataset_id": str(pinned.id),
            }
        ),
        str(keys),
    )
    monkeypatch.setattr(auth_identity.config, "OIDC_AUTH", verifier)
    monkeypatch.setattr(jwt.api_jwt, "datetime", FixedDatetime)
    monkeypatch.setattr(
        verifier.jwks, "get_signing_key_from_jwt", Mock(return_value=Mock(key=signing_key.public_key()))
    )
    token = jwt.encode(
        {
            "iss": ISSUER,
            "aud": AUDIENCE,
            "exp": NOW + 60,
            "iat": NOW,
            "tenant": DEFAULT_ORG_NAME,
            "sub": "fixture-client",
            "client_id": "fixture-client",
            "groups": ["admin", "member"],
        },
        signing_key,
        algorithm="RS256",
        headers={"typ": "at+jwt"},
    )
    principal = verifier.authenticate(token, None)
    assert principal.role == "install_acceptance"
    own_run = make_benchmark(started_by_id=principal.user_id, session=database_session)
    unbound = InstallOIDCAuth(verifier.identity.model_copy(update={"acceptance_dataset_id": None}), verifier.jwks)
    with pytest.raises(HTTPException) as missing:
        unbound.authenticate(token, None)
    assert missing.value.status_code == 403
    invalid = verifier.identity.model_dump(mode="json")
    invalid["acceptance_dataset_id"] = "not-a-uuid"
    with pytest.raises(ValueError, match="acceptance_dataset_id"):
        load_install_oidc_auth(json.dumps(invalid), str(keys))
    admitted = Mock(side_effect=HTTPException(status_code=418, detail="Passed the launch authorization"))
    monkeypatch.setattr(tracker_main, "user_run_settings", admitted)
    browser = cast(
        httpx.Client, TestClient(local_app, base_url="http://localhost", headers={"Authorization": f"Bearer {token}"})
    )
    try:
        assert browser.get(f"/benchmarks/{own_run.id}").status_code == 200
        replacement_issuer = "https://replacement.customer.example/"
        replacement = InstallOIDCAuth(
            verifier.identity.model_copy(update={"issuer": replacement_issuer}), verifier.jwks
        )
        replacement_claims = jwt.decode(token, options={"verify_signature": False})
        replacement_claims["iss"] = replacement_issuer
        replacement_token = jwt.encode(replacement_claims, signing_key, algorithm="RS256", headers={"typ": "at+jwt"})
        assert replacement.authenticate(replacement_token, None).user_id != principal.user_id
        with monkeypatch.context() as changed:
            changed.setattr(auth_identity.config, "OIDC_AUTH", replacement)
            assert (
                browser.get(
                    f"/benchmarks/{own_run.id}", headers={"Authorization": f"Bearer {replacement_token}"}
                ).status_code
                == 403
            )
        assert browser.get(f"/benchmarks/{other_run.id}").status_code == 403
        assert browser.get("/fetch-benchmark", params={"benchmark_id": str(other_run.id)}).status_code == 403
        assert browser.get(f"/benchmarks/{other_run.id}/artifacts").status_code == 403
        assert browser.get(f"/benchmarks/{uuid4()}/artifacts/download-url?path=result.json").status_code == 403
        assert browser.get("/v1/benchmarks").status_code == 403
        assert browser.get("/auth/me").status_code == 403
        wrong_claims = jwt.decode(token, options={"verify_signature": False})
        wrong_claims["client_id"] = "unregistered-client"
        wrong = jwt.encode(wrong_claims, signing_key, algorithm="RS256", headers={"typ": "at+jwt"})
        assert browser.get(f"/benchmarks/{own_run.id}", headers={"Authorization": f"Bearer {wrong}"}).status_code == 403
        dataset = browser.get("/v1/benchmarks/fixture/datasets/acceptance")
        assert dataset.status_code == 200
        assert dataset.json()["id"] == str(pinned.id)
        assert browser.get("/v1/benchmarks/fixture/datasets/another").status_code == 403
        assert browser.get("/v1/benchmarks/missing/datasets/acceptance/versions/1").status_code == 403
        assert browser.get("/v1/benchmarks/fixture/datasets/acceptance/versions/1").status_code == 200
        base = "/v1/benchmarks/fixture/datasets"
        assert browser.patch(f"{base}/another", json={"description": "Fixture"}).status_code == 403
        path = f"{base}/acceptance"
        updated = browser.patch(path, json={"description": "Fixture"})
        assert updated.status_code == 200
        assert updated.json()["description"] == "Fixture"
        archive = zip_bytes(TASK)
        digest = archive_digest_of(archive)
        with monkeypatch.context() as local:
            local.setattr(local_config, "resources", LocalResources(data_root=tmp_path))
            missing_blobs = browser.post(f"{path}/blobs/missing", json={"digests": [digest]})
            assert missing_blobs.status_code == 200, missing_blobs.text
            assert missing_blobs.json() == {"missing": [digest]}
            uploaded = browser.put(
                f"{path}/blobs/{digest}", content=archive, headers={"content-type": "application/zip"}
            )
            assert uploaded.status_code == 201, uploaded.text
            published = browser.post(f"{path}/versions", json={"tasks": {"fixture": digest}})
            assert published.status_code == 201, published.text
        for dataset, status in (("another", 403), ("acceptance", 418)):
            response = browser.post(
                "/start-benchmark",
                json={
                    "benchmark_name": "fixture",
                    "contract": {"name": "test", "install_cmd": "true", "run_cmd": "true"},
                    "dataset_ref": {
                        "kind": "hosted",
                        "benchmark": "fixture",
                        "dataset": dataset,
                        "dataset_id": str(pinned.id),
                        "ref": "1",
                    },
                },
            )
            assert response.status_code == status, response.text
    finally:
        browser.close()
    admitted.assert_called_once()


def _install_verifier(
    local_keys_file: Path,
    signing_key: rsa.RSAPrivateKey,
    monkeypatch: pytest.MonkeyPatch,
    *,
    access_scope: str | None = None,
    jwks_url: str = f"{ISSUER}jwks",
) -> InstallOIDCAuth:
    verifier = load_install_oidc_auth(
        json.dumps(
            {
                "issuer": ISSUER,
                "jwks_url": jwks_url,
                "token_url": f"{ISSUER}token",
                "audience": AUDIENCE,
                **({"access_scope": access_scope} if access_scope is not None else {}),
                "client_id": "users",
                "organization": DEFAULT_ORG_NAME,
                "tenant_claim": "tenant",
                "member_group": "member",
                "admin_group": "admin",
                "service_client_id": "valsmith",
                "service_client_secret_arn": "arn:aws:secretsmanager:us-east-1:123456789012:secret:valsmith-Ab12Cd",
                "service_client_secret_kms_key_arn": "arn:aws:kms:us-east-1:123456789012:key/example",
            }
        ),
        str(local_keys_file),
    )
    monkeypatch.setattr(
        verifier.jwks, "get_signing_key_from_jwt", Mock(return_value=Mock(key=signing_key.public_key()))
    )

    return verifier


@pytest.mark.description("Tracker rejects an installation signing-key URL with a malformed port at startup.")
@pytest.mark.parametrize("port", ["not-a-port", "65536", "0", ""])
def test_install_oidc_rejects_invalid_jwks_port(
    local_keys_file: Path, signing_key: rsa.RSAPrivateKey, monkeypatch: pytest.MonkeyPatch, port: str
) -> None:
    with pytest.raises(ValueError, match="Install OIDC requires customer HTTPS URLs"):
        _install_verifier(
            local_keys_file, signing_key, monkeypatch, jwks_url=f"https://identity.customer.example:{port}/jwks"
        )


@pytest.mark.description("Install tokens bind both users and the service client to the configured organization.")
@pytest.mark.parametrize(
    "actor",
    [
        "user",
        "service",
        "cognito-user",
        "cognito-service",
        "cognito-wrong-scope",
        "cognito-no-configured-scope",
        "foreign",
        "wrong-client",
        "nonmember",
        "id-token",
        "wrong-aud",
    ],
)
def test_install_oidc_binds_actors(
    actor: str, signing_key: rsa.RSAPrivateKey, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    local_auth_file = tmp_path / "auth.json"
    local_auth_file.write_text(json.dumps({"organization": DEFAULT_ORG_NAME, "keys": []}))
    cognito = actor.startswith("cognito-")
    access_scope = "customer-api/use"
    verifier = _install_verifier(
        local_auth_file,
        signing_key,
        monkeypatch,
        access_scope=access_scope if cognito and actor != "cognito-no-configured-scope" else None,
    )
    monkeypatch.setattr(jwt.api_jwt, "datetime", FixedDatetime)
    service = actor in ("service", "cognito-service")
    token = jwt.encode(
        {
            "iss": ISSUER,
            **({} if cognito else {"aud": "other" if actor == "wrong-aud" else AUDIENCE}),
            "exp": NOW + 60,
            "iat": NOW,
            "sub": "valsmith" if service else "user",
            "client_id": "valsmith" if service or actor == "wrong-client" else "users",
            **(
                {"token_use": "access", "scope": f"openid {access_scope}"}
                if cognito and actor != "cognito-wrong-scope"
                else {"token_use": "access", "scope": "openid unrelated/access"}
                if cognito
                else {}
            ),
            **({"token_use": "id"} if actor == "id-token" else {}),
            "tenant": "other" if actor == "foreign" else DEFAULT_ORG_NAME,
            **(
                {"groups": ["member"], "email": EMAIL, "email_verified": True}
                if not service and actor != "nonmember"
                else {}
            ),
        },
        signing_key,
        algorithm="RS256",
        headers={"typ": None if actor == "cognito-service" else "JWT" if cognito or actor == "id-token" else "at+jwt"},
    )
    if actor not in ("user", "service", "cognito-user", "cognito-service"):
        with pytest.raises(HTTPException) as exc:
            verifier.authenticate(token, DEFAULT_ORG_NAME)
        assert exc.value.status_code == (
            401 if actor in ("id-token", "wrong-aud", "cognito-wrong-scope", "cognito-no-configured-scope") else 403
        )
    else:
        assert verifier.authenticate(token, DEFAULT_ORG_NAME).organization == DEFAULT_ORG_NAME
        with pytest.raises(HTTPException) as exc:
            verifier.authenticate(token, "other")
        assert exc.value.status_code == 403


class FixedDatetime(datetime):
    @classmethod
    def now(cls, tz: object = None) -> datetime:
        return datetime.fromtimestamp(NOW, UTC)


@pytest.fixture
def signing_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture
def jwks_url(signing_key: rsa.RSAPrivateKey) -> Generator[str, None, None]:
    public = json.loads(RSAAlgorithm.to_jwk(signing_key.public_key()))
    body = json.dumps({"keys": [{**public, "kid": "proof", "use": "sig", "alg": "RS256"}]}).encode()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/.well-known/jwks.json"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.fixture
def principals_file(tmp_path: Path) -> Path:
    path = tmp_path / "principals.json"
    path.write_text(
        json.dumps(
            {
                "organization": DEFAULT_ORG_NAME,
                "principals": {"stable-subject": {"email": EMAIL, "role": "runner"}},
            }
        )
    )

    return path


@pytest.fixture
def local_keys_file(tmp_path: Path) -> Path:
    local = tmp_path / "keys.json"
    local.write_text(
        json.dumps(
            {
                "organization": DEFAULT_ORG_NAME,
                "keys": [{"id": "requester", "email": EMAIL, "sha256": hashlib.sha256(LOCAL_KEY.encode()).hexdigest()}],
            }
        )
    )

    return local


@pytest.fixture
def client(
    database_session: Session,
    principals_file: Path,
    jwks_url: str,
    local_keys_file: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Generator[httpx.Client, None, None]:
    monkeypatch.setattr(auth_identity, "AUTH_REQUIRED", True)
    monkeypatch.setattr(auth_identity.config, "SELF_HOSTED_AUTH_FILE", str(local_keys_file))
    monkeypatch.setattr(
        auth_identity.config,
        "OIDC_AUTH",
        load_oidc_auth(
            issuer=ISSUER,
            audience=AUDIENCE,
            jwks_url=jwks_url,
            principals_file=str(principals_file),
            local_keys_file=str(local_keys_file),
        ),
    )
    monkeypatch.setattr(jwt.api_jwt, "datetime", FixedDatetime)
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_session] = lambda: database_session

    def start(identity: RequestIdentity = Depends(get_current_runner)) -> dict[str, str | None]:
        return {"email": identity.email, "user_id": identity.user_id}

    app.add_api_route("/proof/start", start, methods=["POST"])
    with TestClient(app) as result:
        yield cast(httpx.Client, result)


@pytest.fixture
def install_oidc_client(
    client: httpx.Client, local_keys_file: Path, signing_key: rsa.RSAPrivateKey, monkeypatch: pytest.MonkeyPatch
) -> httpx.Client:
    monkeypatch.setattr(auth_identity.config, "OIDC_AUTH", _install_verifier(local_keys_file, signing_key, monkeypatch))

    return client


def _install_headers(
    signing_key: rsa.RSAPrivateKey, *, service: bool = False, groups: list[str] | None = None
) -> dict[str, str]:
    token = jwt.encode(
        {
            "iss": ISSUER,
            "aud": AUDIENCE,
            "exp": NOW + 60,
            "iat": NOW,
            "sub": "valsmith" if service else "user",
            "client_id": "valsmith" if service else "users",
            "tenant": DEFAULT_ORG_NAME,
            **(
                {"groups": ["member"] if groups is None else groups, "email": EMAIL.upper(), "email_verified": True}
                if not service
                else {}
            ),
        },
        signing_key,
        algorithm="RS256",
        headers={"typ": "at+jwt"},
    )

    return {"Authorization": f"Bearer {token}"}


@pytest.mark.description("Install user and service logins resolve their identities and can start runs.")
@pytest.mark.parametrize(
    ("service", "email"),
    [pytest.param(False, EMAIL, id="user"), pytest.param(True, "valsmith@service.invalid", id="service")],
)
def test_install_oidc_identity_and_runner(
    install_oidc_client: httpx.Client, signing_key: rsa.RSAPrivateKey, service: bool, email: str
) -> None:
    bearer = _install_headers(signing_key, service=service)

    identity = install_oidc_client.get("/auth/me", headers=bearer)
    started = install_oidc_client.post("/proof/start", headers=bearer)

    assert identity.status_code == 200
    assert identity.json()["organization"] == DEFAULT_ORG_NAME
    assert identity.json()["credential"] == "login"
    assert identity.json()["email"] == email
    assert started.status_code == 200
    assert started.json()["email"] == email
    if service:
        assert started.json()["user_id"] == "oidc-service:valsmith"
    else:
        assert started.json()["user_id"].startswith("oidc:")


@pytest.mark.description(
    "Install logins cannot resolve an identity or start runs across tenants or without membership."
)
@pytest.mark.parametrize(
    ("groups", "tenant", "detail"),
    [
        pytest.param(["member"], "other", "This login cannot access the requested organization", id="wrong-tenant"),
        pytest.param([], None, "OIDC subject is not authorized", id="nonmember"),
    ],
)
def test_install_oidc_denies_unbound_user(
    install_oidc_client: httpx.Client,
    signing_key: rsa.RSAPrivateKey,
    groups: list[str],
    tenant: str | None,
    detail: str,
) -> None:
    bearer = _install_headers(signing_key, groups=groups)
    if tenant is not None:
        bearer["x-valkyrie-tenant"] = tenant

    identity = install_oidc_client.get("/auth/me", headers=bearer)
    started = install_oidc_client.post("/proof/start", headers=bearer)

    assert identity.status_code == 403
    assert identity.json()["detail"] == detail
    assert started.status_code == 403
    assert started.json()["detail"] == detail


@pytest.fixture
def claims() -> dict[str, Any]:
    return {
        "iss": ISSUER,
        "aud": [AUDIENCE],
        "sub": "stable-subject",
        "iat": NOW - 1,
        "exp": NOW + 300,
        "scope": "openid email valkyrie",
        "ext": {"email": EMAIL, "email_verified": True},
    }


def headers(claims: dict[str, Any], signing_key: rsa.RSAPrivateKey) -> dict[str, str]:
    token = jwt.encode(claims, signing_key, algorithm="RS256", headers={"kid": "proof"})

    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def saas_tracker(
    database_session: Session, signing_key: rsa.RSAPrivateKey, monkeypatch: pytest.MonkeyPatch
) -> Generator[httpx.Client, None, None]:
    identity = InstallIdentity(
        issuer=ISSUER,
        jwks_url=f"{ISSUER}jwks",
        token_url=f"{ISSUER}token",
        audience=AUDIENCE,
        client_id="buyers",
        organization=DEFAULT_ORG_NAME,
        saas_multi_org=True,
        tenant_claim="tenant",
        member_group="member",
        service_client_id="valsmith",
        service_client_secret_arn="service-secret",
    )
    verifier = InstallOIDCAuth(identity, PyJWKClient(identity.jwks_url))
    monkeypatch.setattr(
        verifier.jwks, "get_signing_key_from_jwt", Mock(return_value=Mock(key=signing_key.public_key()))
    )
    monkeypatch.setattr(jwt.api_jwt, "datetime", FixedDatetime)
    monkeypatch.setattr(auth_identity, "AUTH_REQUIRED", True)
    monkeypatch.setattr(auth_identity.config, "OIDC_AUTH", verifier)
    app = FastAPI()
    app.include_router(organization_router)
    app.dependency_overrides[get_session] = lambda: database_session

    def whoami(identity: RequestIdentity = Depends(get_current_identity)) -> str:
        return identity.tenant_name

    app.add_api_route("/proof/organization", whoami, methods=["GET"])
    with TestClient(app) as result:
        yield cast(httpx.Client, result)


@pytest.mark.description("SaaS recognizes a signed tenant only when it exists and the request uses that tenant.")
@pytest.mark.parametrize(
    ("tenant", "requested", "status"),
    [("org:buyer", "buyer", 200), ("org:missing", None, 403), ("org:buyer", "missing", 403), ("buyer", None, 403)],
)
def test_install_saas_tenant_binding(
    saas_tracker: httpx.Client,
    signing_key: rsa.RSAPrivateKey,
    database_session: Session,
    tenant: str,
    requested: str | None,
    status: int,
) -> None:
    repository = OrganizationRepository(database_session)
    repository.create("buyer")
    bearer = headers(
        {
            "iss": ISSUER,
            "aud": AUDIENCE,
            "sub": "buyer",
            "iat": NOW - 1,
            "exp": NOW + 60,
            "client_id": "buyers",
            "tenant": tenant,
            "groups": ["member"],
            "email": EMAIL,
            "email_verified": True,
        },
        signing_key,
    )
    if requested is not None:
        bearer["X-Valkyrie-Tenant"] = requested

    response = saas_tracker.get("/proof/organization", headers=bearer)

    assert response.status_code == status
    if status == 200:
        assert response.json() == "buyer"
    assert repository.get_by_name("missing") is None


@pytest.mark.description(
    "Only the install service can provision an organization, and a repeat leaves its bucket unchanged."
)
@pytest.mark.parametrize("storage_error", [False, True])
def test_install_saas_provisions_once(
    saas_tracker: httpx.Client,
    signing_key: rsa.RSAPrivateKey,
    database_session: Session,
    monkeypatch: pytest.MonkeyPatch,
    storage_error: bool,
) -> None:
    def store(session: Session, org: Org) -> str:
        OrganizationRepository(session).set_storage_key(org, "private-bucket")

        return "private-bucket"

    bucket = Mock(side_effect=store)
    monkeypatch.setattr("tracker.api.organizations.ensure_org_bucket", bucket)
    descope = Mock(side_effect=AssertionError("SaaS provisioning must not call Descope"))
    monkeypatch.setattr("tracker.api.organizations.descope_management", descope)
    monkeypatch.setattr(auth_descope, "descope_management", descope)
    claims = {"iss": ISSUER, "aud": AUDIENCE, "iat": NOW - 1, "exp": NOW + 60}
    rejected = [
        {},
        headers({**claims, "sub": "buyer", "client_id": "buyers"}, signing_key),
        headers({**claims, "sub": "buyer", "client_id": "valsmith"}, signing_key),
    ]
    service = headers({**claims, "sub": "valsmith", "client_id": "valsmith"}, signing_key)

    for bearer in rejected:
        assert saas_tracker.post("/install/orgs", headers=bearer, json={"id": "buyer"}).status_code == 403
    assert OrganizationRepository(database_session).get_by_name("buyer") is None
    assert saas_tracker.post("/install/orgs", headers=service, json={"id": ""}).status_code == 422

    if storage_error:
        bucket.side_effect = TenantBucketError("unavailable")
        assert saas_tracker.post("/install/orgs", headers=service, json={"id": "buyer"}).status_code == 503
        bucket.reset_mock()
        bucket.side_effect = store

    for _ in range(2):
        assert saas_tracker.post("/install/orgs", headers=service, json={"id": "buyer"}).status_code == 204

    bucket.assert_called_once()
    descope.assert_not_called()
    org = OrganizationRepository(database_session).get_by_name("buyer")
    assert org is not None
    assert org.storage_key == "private-bucket"


@pytest.mark.description("The install service cannot provision the organization that holds the default agents.")
def test_install_saas_refuses_the_default_agents_org(
    saas_tracker: httpx.Client, signing_key: rsa.RSAPrivateKey, database_session: Session
) -> None:
    claims = {
        "iss": ISSUER,
        "aud": AUDIENCE,
        "iat": NOW - 1,
        "exp": NOW + 60,
        "sub": "valsmith",
        "client_id": "valsmith",
    }

    response = saas_tracker.post(
        "/install/orgs", headers=headers(claims, signing_key), json={"id": auth_identity.config.DEFAULT_AGENTS_ORG}
    )

    assert response.status_code == 409
    assert OrganizationRepository(database_session).get_by_name(auth_identity.config.DEFAULT_AGENTS_ORG) is None


@pytest.mark.description("OIDC authentication uses signed tokens and operator-owned tenant and role bindings.")
class TestOIDCAuthentication:
    @pytest.mark.description("A signed bearer token resolves its verified owner through HTTP JWKS and can start runs.")
    def test_identity_and_runner(
        self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey
    ) -> None:
        bearer = headers(claims, signing_key)

        response = client.get("/auth/me", headers=bearer)
        started = client.post("/proof/start", headers=bearer)

        assert response.status_code == 200
        assert response.json()["credential"] == "login"
        assert response.json()["organization"] == DEFAULT_ORG_NAME
        assert response.json()["email"] == EMAIL
        assert started.status_code == 200
        assert started.json()["user_id"].startswith("oidc:")
        assert started.json()["email"] == EMAIL

    @pytest.mark.parametrize(
        ("claim", "value", "status"),
        [
            ("iss", "https://attacker.example/", 401),
            ("aud", "another-api", 401),
            ("exp", NOW - 1, 401),
            ("iat", NOW + 60, 401),
            ("nbf", NOW + 60, 401),
            ("sub", 42, 401),
            ("sub", "unregistered-subject", 403),
            ("scope", "openid email", 403),
            ("scope", ["valkyrie"], 403),
            ("ext", {"email": EMAIL, "email_verified": False}, 401),
            ("ext", {"email": EMAIL, "email_verified": "true"}, 401),
            ("ext", {"email": "impostor@customer.example", "email_verified": True}, 403),
            ("ext", None, 401),
        ],
    )
    @pytest.mark.description("Wrong issuer, audience, time, subject, scope and email proofs deny access.")
    def test_invalid_claims(
        self,
        client: httpx.Client,
        claims: dict[str, Any],
        signing_key: rsa.RSAPrivateKey,
        claim: str,
        value: object,
        status: int,
    ) -> None:
        claims[claim] = value

        response = client.get("/auth/me", headers=headers(claims, signing_key))

        assert response.status_code == status

    @pytest.mark.parametrize("claim", ["iss", "aud", "exp", "iat", "sub"])
    @pytest.mark.description("Every required standard token claim must be present.")
    def test_missing_claim(
        self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey, claim: str
    ) -> None:
        del claims[claim]

        response = client.get("/auth/me", headers=headers(claims, signing_key))

        assert response.status_code == 401

    @pytest.mark.description("A cross-tenant header is denied even when a signed token claims the requested tenant.")
    def test_cross_tenant(self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey) -> None:
        claims["tenants"] = {"another-tenant": {"roles": ["admin"]}}
        bearer = {**headers(claims, signing_key), "x-valkyrie-tenant": "another-tenant"}

        response = client.get("/auth/me", headers=bearer)

        assert response.status_code == 403

    @pytest.mark.description("Reader bindings ignore signed role escalation claims and cannot start runs.")
    def test_reader(
        self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey, principals_file: Path
    ) -> None:
        principals_file.write_text(
            json.dumps(
                {"organization": DEFAULT_ORG_NAME, "principals": {"stable-subject": {"email": EMAIL, "role": "reader"}}}
            )
        )
        claims["roles"] = ["admin", "runner"]
        bearer = headers(claims, signing_key)

        assert client.get("/auth/me", headers=bearer).status_code == 200
        assert client.post("/proof/start", headers=bearer).status_code == 403

    @pytest.mark.description("Removing a subject binding revokes the bearer token on the next request.")
    def test_subject_revocation(
        self, client: httpx.Client, claims: dict[str, Any], signing_key: rsa.RSAPrivateKey, principals_file: Path
    ) -> None:
        bearer = headers(claims, signing_key)
        assert client.get("/auth/me", headers=bearer).status_code == 200
        principals_file.write_text(json.dumps({"organization": DEFAULT_ORG_NAME, "principals": {}}))

        assert client.get("/auth/me", headers=bearer).status_code == 403

    @pytest.mark.description("A signature from another RSA key is refused.")
    def test_invalid_signature(self, client: httpx.Client, claims: dict[str, Any]) -> None:
        attacker_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

        assert client.get("/auth/me", headers=headers(claims, attacker_key)).status_code == 401

    @pytest.mark.parametrize("algorithm", ["HS256", "none"])
    @pytest.mark.description("Unsigned and symmetric tokens cannot replace RSA-signed access tokens.")
    def test_invalid_algorithm(self, client: httpx.Client, claims: dict[str, Any], algorithm: str) -> None:
        token = jwt.encode(
            claims,
            "not-a-signing-key-at-least-32-bytes" if algorithm == "HS256" else "",
            algorithm=algorithm,
            headers={"kid": "proof"},
        )

        assert client.get("/auth/me", headers={"Authorization": f"Bearer {token}"}).status_code == 401

    @pytest.mark.description("The explicit local access-key route remains separate and reports access-key identity.")
    def test_local_key(self, client: httpx.Client) -> None:
        response = client.get("/auth/me", headers={"x-api-key": LOCAL_KEY})

        assert response.status_code == 200
        assert response.json()["credential"] == "access_key"
        assert response.json()["email"] == EMAIL
        assert client.post("/proof/start", headers={"x-api-key": LOCAL_KEY}).status_code == 200

    @pytest.mark.description("A rejected OIDC token never falls back to a local key or hosted auth.")
    def test_no_fallback(self, client: httpx.Client, monkeypatch: pytest.MonkeyPatch) -> None:
        assert auth_identity.config.OIDC_AUTH is not None
        verifier = Mock(wraps=auth_identity.config.OIDC_AUTH.authenticate)
        fallback = Mock(side_effect=AssertionError("Rejected OIDC tokens cannot try another auth route"))
        monkeypatch.setattr(type(auth_identity.config.OIDC_AUTH), "authenticate", verifier)
        monkeypatch.setattr(auth_identity, "load_self_hosted_keys", fallback)
        monkeypatch.setattr(auth_descope, "run_in_executor", fallback)

        assert client.get("/auth/me", headers={"Authorization": f"Bearer {LOCAL_KEY}"}).status_code == 401
        verifier.assert_called_once_with(LOCAL_KEY, None)
        assert (
            client.get("/auth/me", headers={"Authorization": "Bearer invalid", "x-api-key": LOCAL_KEY}).status_code
            == 401
        )
        assert client.get("/auth/me").status_code == 401
        assert client.get("/auth/cli").status_code == 404
        fallback.assert_not_called()
