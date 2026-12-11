import base64
import importlib
from collections.abc import Generator
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlmodel import Session

import main as main_module
import tracker.auth.descope as auth_descope
import tracker.auth.identity as auth_identity
import tracker.config as config_module
from main import app
from tests.utils import TEST_ORG_ID
from tracker.auth.identity import get_current_org
from tracker.database.models import DEFAULT_ORG_NAME, Org
from tracker.database.session import get_session


@pytest.fixture(autouse=True)
def local_executor_payload_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("EXECUTOR_LAUNCHER", "local")
    monkeypatch.setenv("EXECUTOR_PAYLOAD_LOCAL_KEY", base64.b64encode(b"k" * 32).decode())
    monkeypatch.delenv("EXECUTOR_PAYLOAD_KMS_KEY_ID", raising=False)


@pytest.fixture(autouse=True)
def setup_app_dependencies(
    tracker_database: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def get_test_session() -> Generator[Session, None, None]:
        yield tracker_database

    monkeypatch.setitem(app.dependency_overrides, get_session, get_test_session)
    test_org = Org(id=TEST_ORG_ID, name=DEFAULT_ORG_NAME, storage_key="test-bucket")
    monkeypatch.setitem(app.dependency_overrides, get_current_org, lambda: test_org)


@pytest.fixture
def local_app(
    monkeypatch: pytest.MonkeyPatch,
    database_session: Session,
) -> Generator[FastAPI, None, None]:
    try:
        with monkeypatch.context() as mp:
            mp.setattr(config_module, "AUTH_REQUIRED", True)
            mp.setattr(config_module, "DESCOPE_PROJECT_ID", "P_fake")

            importlib.reload(auth_descope)
            importlib.reload(auth_identity)
            importlib.reload(main_module)

            for key, value in {
                "AWS_DEPLOYMENT_ACCOUNT_ID": "123456789012",
                "AWS_DEPLOYMENT_REGION": "us-east-1",
                "AWS_DEPLOYMENT_S3_BUCKET": "test-bucket",
                "AWS_DEPLOYMENT_LOG_GROUP": "test-log-group",
                "AWS_DEPLOYMENT_LOG_RETENTION_DAYS": "30",
            }.items():
                mp.setattr(config_module, key, value)

            def get_test_session() -> Generator[Session, None, None]:
                yield database_session

            main_module.app.dependency_overrides[get_session] = get_test_session
            mp.setattr("tracker.database.session.engine", database_session.bind)

            try:
                yield main_module.app
            finally:
                main_module.app.dependency_overrides.clear()
    finally:
        importlib.reload(auth_descope)
        importlib.reload(auth_identity)
        importlib.reload(main_module)


@pytest.fixture
def access_key_auth(local_app: FastAPI) -> Generator[None, None, None]:
    with patch.object(auth_descope, "client") as mock_client:
        mock_client.exchange_access_key.return_value = {
            "tenants": {"default": {}},
            "keyId": "K_caller",
            "sub": "K_caller",
            "userId": "U_caller",
            "user_id": "U_caller",
            "email": "caller@example.com",
        }
        with patch.object(auth_descope, "user_client", mock_client):
            yield


@pytest.fixture
def session_client(local_app: FastAPI) -> Generator[TestClient, None, None]:
    with patch.object(auth_descope, "client") as mock_client:
        mock_client.validate_session.return_value = {"tenants": {"default": {}}}
        with patch.object(auth_descope, "user_client", mock_client), TestClient(local_app) as test_client:
            yield test_client


@pytest.fixture
def access_key_client(access_key_auth: None, local_app: FastAPI) -> Generator[TestClient, None, None]:
    with TestClient(local_app) as test_client:
        yield test_client


@pytest.fixture
def client(access_key_client: TestClient) -> Generator[TestClient, None, None]:
    yield access_key_client
