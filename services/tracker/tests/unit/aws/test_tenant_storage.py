import hashlib
import io
import json
import zipfile
from threading import Event
from typing import Any, cast
from unittest.mock import MagicMock, call

import boto3
import pytest
import yaml
from botocore.exceptions import ClientError
from botocore.stub import Stubber
from sqlalchemy import update
from sqlmodel import Session, col

from tracker import config
from tracker.agent.contract import get_contract_from_zip_bytes
from tracker.agent.schemas import AgentConfig
from tracker.aws import tenant_storage
from tracker.aws.tenant_storage import (
    TenantBucketError,
    ensure_managed_org_bucket,
    ensure_org_bucket,
    tenant_bucket_name,
)
from tracker.database.models import AgentLibraryEntry, DatasetTag, Org
from tracker.repositories.agent_library import AgentLibraryRepository
from tracker.repositories.benchmark_definition import BenchmarkDefinitionRepository
from tracker.repositories.dataset import DatasetRepository
from tracker.repositories.dataset_version import DatasetVersionRepository
from tracker.runtime.artifacts import dataset_blob_key
from tracker.services.agents import seed
from tracker.services.datasets import seed as dataset_seed
from tracker.services.datasets.version_ref import VersionRef
from tracker.services.datasets.starter import (
    STARTER_BENCHMARK_DESCRIPTION,
    STARTER_BENCHMARK_NAME,
    STARTER_DATASET_DESCRIPTION,
    STARTER_DATASET_NAME,
    STARTER_DATASET_TAG,
    starter_task_archives,
)

_PREFIX = "valkyrie-123456789012-dev"
_COPIED = {"CopyObjectResult": {"ETag": '"copied"'}}


@pytest.fixture(autouse=True)
def tenant_bucket_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AWS_TENANT_BUCKET_PREFIX", _PREFIX)
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_REGION", "us-east-1")
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
    monkeypatch.setattr(config, "DATASET_UPLOAD_ORIGINS", ("https://dashboards.vals.ai",))


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    client = MagicMock()
    client.get_bucket_policy.side_effect = ClientError({"Error": {"Code": "NoSuchBucketPolicy"}}, "GetBucketPolicy")
    monkeypatch.setattr(tenant_storage.boto3, "client", MagicMock(return_value=client))
    return client


def _org(session: Session, name: str, storage_key: str | None = None) -> Org:
    org = Org(name=name, storage_key=storage_key)
    session.add(org)
    session.commit()
    session.refresh(org)
    return org


def _agent_zip(name: str, secrets: list[str]) -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr(
            f"{name}/contract.yaml",
            yaml.safe_dump(
                {
                    "name": name,
                    "install_cmd": "true",
                    "run_cmd": f"sh /bundle/{name}/run.sh {{problem_statement_path}}",
                    "secrets": {secret: secret.lower() for secret in secrets},
                }
            ),
        )
    return stream.getvalue()


def _store_agents(s3: MagicMock, archives: dict[str, bytes]) -> None:
    def get_object(**request: Any) -> dict[str, io.BytesIO]:
        content = archives[request["Key"].removeprefix("default-agents/")]
        if "Range" in request:
            start, end = (int(offset) for offset in request["Range"].removeprefix("bytes=").split("-"))
            content = content[start : end + 1]
        return {"Body": io.BytesIO(content)}

    s3.copy_object.return_value = _COPIED
    s3.head_object.side_effect = lambda **request: {"ContentLength": len(archives[request["Key"]])}
    s3.get_object.side_effect = get_object


def _default_agents(s3: MagicMock) -> None:
    s3.list_objects_v2.return_value = {"KeyCount": 0}
    s3.get_paginator.return_value.paginate.return_value = [
        {
            "Contents": [
                {"Key": "default-agents/agents/codex.zip"},
                {"Key": "default-agents/agents/pi.zip"},
                {"Key": "default-agents/agents/notes.txt"},
            ]
        },
        {
            "Contents": [
                {"Key": "default-agents/agents/claude_code.zip"},
                {"Key": "default-agents/agents/nested/extra.zip"},
            ]
        },
    ]
    _store_agents(
        s3,
        {
            "agents/claude_code.zip": _agent_zip("claude_code", ["ANTHROPIC_API_KEY"]),
            "agents/codex.zip": _agent_zip("codex", ["OPENAI_API_KEY", "CODEX_HOME"]),
            "agents/pi.zip": _agent_zip("pi", []),
        },
    )


def _new_org(session: Session, s3: MagicMock) -> Org:
    org = _org(session, "acme.example")
    s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(org.id)}]}
    return org


@pytest.mark.description(
    (
        "Bucket names never contain the tenant name and stay under S3's 63-character limit.\n"
        "\n"
        "Test cases:\n"
        "- The name is the configured prefix plus the first 16 hex characters of the tenant name's SHA-256.\n"
        "- Different tenants get different buckets."
    )
)
def test_bucket_name_hashes_the_tenant_name() -> None:
    name = tenant_bucket_name("acme.example")

    assert name == f"{_PREFIX}-{hashlib.sha256(b'acme.example').hexdigest()[:16]}"
    assert "acme" not in name
    assert len(name) <= 63
    assert tenant_bucket_name("other.example") != name


@pytest.mark.description("A tenant bucket name needs the configured prefix.")
def test_bucket_name_requires_the_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "AWS_TENANT_BUCKET_PREFIX", None)

    with pytest.raises(TenantBucketError, match="AWS_TENANT_BUCKET_PREFIX"):
        tenant_bucket_name("acme.example")


@pytest.mark.description(
    "A stage with its own data key encrypts tenant buckets with it and denies reads and policy changes to others."
)
@pytest.mark.parametrize("valsmith_storage", [False, True])
def test_new_tenant_bucket_denies_reads_outside_the_stage(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch, valsmith_storage: bool
) -> None:
    stage_roles = ("arn:aws:iam::123456789012:role/*-smith",)
    bucket_roles = (*stage_roles, "arn:aws:iam::123456789012:role/ValSmithDatasetViewLambdaExecution")
    monkeypatch.setattr(config, "TENANT_DATA_PRINCIPALS", stage_roles)
    monkeypatch.setattr(config, "TENANT_BUCKET_PRINCIPALS", bucket_roles if valsmith_storage else ())
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
    monkeypatch.setattr(
        config, "TENANT_DATA_KMS_KEY_ID", "arn:aws:kms:us-east-1:123456789012:alias/valkyrie-smith-data"
    )
    org = _org(database_session, "acme.example")
    s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(org.id)}]}

    bucket = ensure_org_bucket(database_session, org)

    statements = json.loads(s3.put_bucket_policy.call_args.kwargs["Policy"])["Statement"]
    assert [statement["Sid"] for statement in statements] == [
        "DenyInsecureTransport",
        "DenyOtherStagePrincipals",
        "DenyOtherStagePolicyChanges",
    ]
    assert statements[1]["Resource"] == [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"]
    assert {"s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"} <= set(statements[1]["Action"])
    assert statements[1]["Condition"] == {
        "ArnNotLike": {"aws:PrincipalArn": list(bucket_roles if valsmith_storage else stage_roles)},
        "BoolIfExists": {"aws:PrincipalIsAWSService": "false"},
    }
    assert statements[2]["Action"] == ["s3:PutBucketPolicy", "s3:DeleteBucketPolicy"]
    assert statements[2]["Resource"] == [f"arn:aws:s3:::{bucket}"]
    assert statements[2]["Condition"]["ArnNotLike"] == {
        "aws:PrincipalArn": [*stage_roles, "arn:aws:iam::123456789012:root"]
    }
    encryption = s3.put_bucket_encryption.call_args.kwargs["ServerSideEncryptionConfiguration"]["Rules"][0]
    assert encryption["ApplyServerSideEncryptionByDefault"] == {
        "SSEAlgorithm": "aws:kms",
        "KMSMasterKeyID": "arn:aws:kms:us-east-1:123456789012:alias/valkyrie-smith-data",
    }


@pytest.mark.description(
    "An existing bucket's stage guards are replaced in place when the stage principals change, and left alone otherwise."
)
@pytest.mark.parametrize("principals_changed", [False, True])
def test_existing_bucket_guards_follow_the_stage_principals(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch, principals_changed: bool
) -> None:
    stage_roles = ("arn:aws:iam::123456789012:role/*-smith",)
    bucket_roles = (*stage_roles, "arn:aws:iam::123456789012:role/ValSmithDatasetViewLambdaExecution")
    monkeypatch.setattr(config, "TENANT_DATA_PRINCIPALS", stage_roles)
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_ACCOUNT_ID", "123456789012")
    org = _org(database_session, "acme.example")
    bucket = tenant_bucket_name(org.name)
    s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(org.id)}]}
    ensure_org_bucket(database_session, org)
    current = json.loads(s3.put_bucket_policy.call_args.kwargs["Policy"])
    s3.put_bucket_policy.reset_mock()
    other = {"Sid": "AllowAudit", "Effect": "Allow", "Principal": "*", "Action": "s3:GetBucketTagging"}
    s3.get_bucket_policy.side_effect = None
    s3.get_bucket_policy.return_value = {
        "Policy": json.dumps({"Version": "2012-10-17", "Statement": [other, *current["Statement"]]})
    }
    org.storage_key = None
    database_session.add(org)
    database_session.commit()
    if principals_changed:
        monkeypatch.setattr(config, "TENANT_BUCKET_PRINCIPALS", bucket_roles)

    assert ensure_org_bucket(database_session, org) == bucket

    if not principals_changed:
        s3.put_bucket_policy.assert_not_called()
        return

    statements = json.loads(s3.put_bucket_policy.call_args.kwargs["Policy"])["Statement"]
    assert [statement["Sid"] for statement in statements] == [
        "AllowAudit",
        "DenyInsecureTransport",
        "DenyOtherStagePrincipals",
        "DenyOtherStagePolicyChanges",
    ]
    assert statements[2]["Condition"]["ArnNotLike"] == {"aws:PrincipalArn": list(bucket_roles)}


@pytest.mark.description(
    (
        "A tenant's first bucket matches the deployment bucket's settings and is saved on the org row.\n"
        "\n"
        "Test cases:\n"
        "- The bucket is created tagged with the org id, versioned, given a lifecycle rule, and has ABAC turned on.\n"
        "- Every configuration call checks the expected bucket owner.\n"
        "- A second call returns the recorded bucket without calling S3 again."
    )
)
def test_new_tenant_gets_a_configured_bucket_recorded_on_its_org(database_session: Session, s3: MagicMock) -> None:
    org = _org(database_session, "acme.example")
    org_tag = {"Key": "valkyrie:org-id", "Value": str(org.id)}
    s3.get_bucket_tagging.return_value = {"TagSet": [org_tag]}

    bucket = ensure_org_bucket(database_session, org)

    assert bucket == tenant_bucket_name("acme.example")
    s3.create_bucket.assert_called_once_with(Bucket=bucket, CreateBucketConfiguration={"Tags": [org_tag]})
    owner = {"Bucket": bucket, "ExpectedBucketOwner": "123456789012"}
    s3.get_bucket_policy.assert_called_once_with(**owner)
    written_policy = s3.put_bucket_policy.call_args.kwargs
    assert {key: written_policy[key] for key in owner} == owner
    assert json.loads(written_policy["Policy"]) == {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyInsecureTransport",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"],
                "Condition": {"Bool": {"aws:SecureTransport": "false"}},
            }
        ],
    }
    s3.put_bucket_versioning.assert_called_once_with(VersioningConfiguration={"Status": "Enabled"}, **owner)
    rule = s3.put_bucket_lifecycle_configuration.call_args.kwargs["LifecycleConfiguration"]["Rules"][0]
    assert rule["AbortIncompleteMultipartUpload"] == {"DaysAfterInitiation": 1}
    assert rule["NoncurrentVersionExpiration"] == {"NoncurrentDays": 30}
    rules = s3.put_bucket_lifecycle_configuration.call_args.kwargs["LifecycleConfiguration"]["Rules"]
    assert rules[1]["Filter"] == {"Prefix": "dataset-uploads/"}
    assert rules[1]["Expiration"] == {"Days": 2}
    assert rules[1]["NoncurrentVersionExpiration"] == {"NoncurrentDays": 1}
    assert rules[2]["Filter"] == {"Prefix": "dataset-uploads/"}
    assert rules[2]["Expiration"] == {"ExpiredObjectDeleteMarker": True}
    s3.put_bucket_cors.assert_called_once_with(
        CORSConfiguration={
            "CORSRules": [
                {
                    "ID": "dataset-uploads",
                    "AllowedMethods": ["POST"],
                    "AllowedOrigins": ["https://dashboards.vals.ai"],
                    "AllowedHeaders": ["content-type"],
                    "MaxAgeSeconds": 300,
                }
            ]
        },
        **owner,
    )
    s3.put_bucket_abac.assert_called_once_with(AbacStatus={"Status": "Enabled"}, **owner)
    s3.tag_resource.assert_not_called()
    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key == bucket

    s3.reset_mock()
    assert ensure_org_bucket(database_session, org) == bucket
    s3.create_bucket.assert_not_called()


@pytest.mark.description("Every setup call is valid for the installed S3 SDK, which a mock client never checks.")
@pytest.mark.parametrize("region", ["us-east-1", "eu-west-1"])
def test_bucket_setup_requests_match_the_s3_api(
    database_session: Session, monkeypatch: pytest.MonkeyPatch, region: str
) -> None:
    monkeypatch.setattr(config, "AWS_DEPLOYMENT_REGION", region)
    client = boto3.client("s3", region_name=region, aws_access_key_id="test", aws_secret_access_key="test")  # pyright: ignore[reportUnknownMemberType]
    monkeypatch.setattr(tenant_storage.boto3, "client", MagicMock(return_value=client))
    org = _org(database_session, "acme.example")
    bucket = tenant_bucket_name("acme.example")

    with Stubber(client) as stubber:
        stubber.add_response(
            "create_bucket",
            {},
            {
                "Bucket": bucket,
                "CreateBucketConfiguration": {
                    "Tags": [{"Key": "valkyrie:org-id", "Value": str(org.id)}],
                    **({"LocationConstraint": region} if region != "us-east-1" else {}),
                },
            },
        )
        stubber.add_response(
            "get_bucket_tagging",
            {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(org.id)}]},
            {"Bucket": bucket, "ExpectedBucketOwner": "123456789012"},
        )
        stubber.add_client_error("get_bucket_policy", service_error_code="NoSuchBucketPolicy")
        stubber.add_response("put_bucket_policy", {})
        stubber.add_response("put_bucket_versioning", {})
        stubber.add_response("put_bucket_lifecycle_configuration", {})
        stubber.add_response("put_bucket_cors", {})
        stubber.add_response(
            "put_bucket_abac",
            {},
            {"Bucket": bucket, "AbacStatus": {"Status": "Enabled"}, "ExpectedBucketOwner": "123456789012"},
        )

        assert ensure_org_bucket(database_session, org) == bucket
        stubber.assert_no_pending_responses()


@pytest.mark.description("Bucket setup keeps the existing policy statements when it adds the HTTP deny.")
@pytest.mark.parametrize("single_statement", [True, False])
def test_https_deny_preserves_existing_policy(database_session: Session, s3: MagicMock, single_statement: bool) -> None:
    org = _org(database_session, "acme.example")
    bucket = tenant_bucket_name(org.name)
    existing = {
        "Sid": "RequireConditionalWrites",
        "Effect": "Deny",
        "Principal": "*",
        "Action": "s3:PutObject",
        "Resource": f"arn:aws:s3:::{bucket}/*",
        "Condition": {"Null": {"s3:if-none-match": "true"}},
    }
    s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(org.id)}]}
    s3.get_bucket_policy.side_effect = None
    s3.get_bucket_policy.return_value = {
        "Policy": json.dumps({"Version": "2012-10-17", "Statement": existing if single_statement else [existing]})
    }

    assert ensure_org_bucket(database_session, org) == bucket

    policy = json.loads(s3.put_bucket_policy.call_args.kwargs["Policy"])
    assert len(policy["Statement"]) == 2
    assert existing in policy["Statement"]


@pytest.mark.description("Bucket setup preserves the existing HTTP deny and rejects a conflict without rewriting it.")
@pytest.mark.parametrize("secure_transport", ["false", "true"])
def test_https_deny_is_not_duplicated(database_session: Session, s3: MagicMock, secure_transport: str) -> None:
    org = _org(database_session, "acme.example")
    bucket = tenant_bucket_name(org.name)
    s3.get_bucket_policy.side_effect = None
    s3.get_bucket_policy.return_value = {
        "Policy": json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Sid": "DenyInsecureTransport",
                        "Effect": "Deny",
                        "Principal": "*",
                        "Action": "s3:*",
                        "Resource": [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"],
                        "Condition": {"Bool": {"aws:SecureTransport": secure_transport}},
                    }
                ],
            }
        )
    }

    if secure_transport == "false":
        assert ensure_org_bucket(database_session, org) == bucket
    else:
        with pytest.raises(TenantBucketError, match="conflicting policy statement"):
            ensure_org_bucket(database_session, org)
    s3.put_bucket_policy.assert_not_called()


@pytest.mark.description("An existing tenant bucket gets the org tag only when it is missing.")
@pytest.mark.parametrize(
    ("create_error", "untagged"),
    [("BucketAlreadyOwnedByYou", True), (None, True), ("BucketAlreadyOwnedByYou", False)],
    ids=["owned-untagged", "us-east-1-recreate-untagged", "owned-tagged"],
)
def test_an_existing_bucket_is_tagged_for_its_org(
    database_session: Session, s3: MagicMock, create_error: str | None, untagged: bool
) -> None:
    if create_error:
        s3.create_bucket.side_effect = ClientError({"Error": {"Code": create_error}}, "CreateBucket")
    org = _org(database_session, "acme.example")
    if untagged:
        s3.get_bucket_tagging.side_effect = ClientError({"Error": {"Code": "NoSuchTagSet"}}, "GetBucketTagging")
    else:
        s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(org.id)}]}

    bucket = ensure_org_bucket(database_session, org)

    assert bucket == tenant_bucket_name("acme.example")
    s3.put_bucket_abac.assert_called_once()
    s3.put_bucket_tagging.assert_not_called()
    if untagged:
        s3.tag_resource.assert_called_once_with(
            AccountId="123456789012",
            ResourceArn=f"arn:aws:s3:::{bucket}",
            Tags=[{"Key": "valkyrie:org-id", "Value": str(org.id)}],
        )
    else:
        s3.tag_resource.assert_not_called()


@pytest.mark.description("A bucket tagged for a different org is not saved as the org's `storage_key`.")
def test_bucket_tagged_for_another_org_is_refused(database_session: Session, s3: MagicMock) -> None:
    s3.create_bucket.side_effect = ClientError({"Error": {"Code": "BucketAlreadyOwnedByYou"}}, "CreateBucket")
    s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": "another-org"}]}
    org = _org(database_session, "acme.example")

    with pytest.raises(TenantBucketError, match="another organization"):
        ensure_org_bucket(database_session, org)

    s3.tag_resource.assert_not_called()
    s3.put_bucket_policy.assert_not_called()
    s3.put_bucket_abac.assert_not_called()
    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key is None


@pytest.mark.description("A reinstall reuses a retained bucket only when its tenant and deployment tags match.")
@pytest.mark.parametrize(
    ("slug", "deployment"), [("buyer", _PREFIX), ("other", _PREFIX), ("buyer", "other-tenant"), (None, None)]
)
def test_saas_reinstall_reuses_only_matching_retained_bucket(
    monkeypatch: pytest.MonkeyPatch, database_session: Session, s3: MagicMock, slug: str | None, deployment: str | None
) -> None:
    monkeypatch.setattr(config, "SAAS_MULTI_ORG", True)
    org = _org(database_session, "buyer")
    tags = [{"Key": "valkyrie:org-id", "Value": "pre-reinstall-org-id"}]
    if slug is not None and deployment is not None:
        tags.extend(
            [{"Key": "valkyrie:tenant-slug", "Value": slug}, {"Key": "valkyrie:tenant-prefix", "Value": deployment}]
        )
    s3.get_bucket_tagging.return_value = {"TagSet": tags}
    s3.create_bucket.side_effect = ClientError({"Error": {"Code": "BucketAlreadyOwnedByYou"}}, "CreateBucket")

    if slug == org.name and deployment == _PREFIX:
        bucket = ensure_org_bucket(database_session, org)
        assert org.storage_key == bucket
        s3.tag_resource.assert_called_once_with(
            AccountId="123456789012",
            ResourceArn=f"arn:aws:s3:::{bucket}",
            Tags=[{"Key": "valkyrie:org-id", "Value": str(org.id)}],
        )
    else:
        with pytest.raises(TenantBucketError, match="another organization"):
            ensure_org_bucket(database_session, org)
        assert org.storage_key is None
        s3.tag_resource.assert_not_called()
        s3.put_bucket_abac.assert_not_called()
    s3.create_bucket.assert_not_called()


@pytest.mark.description("A new SaaS bucket records the tenant and deployment tags at creation.")
def test_new_saas_bucket_records_stable_ownership(
    monkeypatch: pytest.MonkeyPatch, database_session: Session, s3: MagicMock
) -> None:
    monkeypatch.setattr(config, "SAAS_MULTI_ORG", True)
    org = _org(database_session, "buyer")
    tags = [
        {"Key": "valkyrie:org-id", "Value": str(org.id)},
        {"Key": "valkyrie:tenant-slug", "Value": "buyer"},
        {"Key": "valkyrie:tenant-prefix", "Value": _PREFIX},
    ]
    s3.get_bucket_tagging.side_effect = [
        ClientError({"Error": {"Code": "NoSuchBucket"}}, "GetBucketTagging"),
        {"TagSet": tags},
    ]

    bucket = ensure_org_bucket(database_session, org)

    assert org.storage_key == bucket
    s3.create_bucket.assert_called_once_with(Bucket=bucket, CreateBucketConfiguration={"Tags": tags})
    s3.tag_resource.assert_not_called()


@pytest.mark.description("When bucket creation or setup fails, the org's `storage_key` stays empty.")
@pytest.mark.parametrize(
    "failing_call",
    [
        "create_bucket",
        "get_bucket_tagging",
        "tag_resource",
        "get_bucket_policy",
        "put_bucket_policy",
        "put_bucket_versioning",
        "put_bucket_lifecycle_configuration",
        "put_bucket_cors",
        "put_bucket_abac",
    ],
)
def test_failed_bucket_setup_leaves_the_org_without_a_bucket(
    database_session: Session, s3: MagicMock, failing_call: str
) -> None:
    error: Any = ClientError({"Error": {"Code": "AccessDenied"}}, failing_call)
    getattr(s3, failing_call).side_effect = error
    org = _org(database_session, "acme.example")

    with pytest.raises(TenantBucketError):
        ensure_org_bucket(database_session, org)

    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key is None


@pytest.mark.description("Vals' migrated row points at the deployment bucket and follows the same path as every org.")
def test_recorded_storage_key_is_used_as_is(database_session: Session, s3: MagicMock) -> None:
    org = _org(database_session, "vals.ai", storage_key="agentic-harness")

    assert ensure_org_bucket(database_session, org) == "agentic-harness"
    s3.create_bucket.assert_not_called()


@pytest.mark.description("With no tenant bucket prefix configured, no bucket is created and `storage_key` stays empty.")
def test_no_bucket_is_created_without_a_tenant_bucket_prefix(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = _org(database_session, "acme.example")
    monkeypatch.setattr(config, "AWS_TENANT_BUCKET_PREFIX", None)

    ensure_managed_org_bucket(database_session, org)

    s3.create_bucket.assert_not_called()
    assert org.storage_key is None


@pytest.mark.description("An org's first request saves `tenant_bucket_name` of its domain as its `storage_key`.")
def test_every_org_gets_a_bucket_on_its_first_request(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = _org(database_session, "acme.example")
    monkeypatch.setattr(config, "AWS_SHARED_SECRET_TENANTS", "")

    ensure_managed_org_bucket(database_session, org)

    assert org.storage_key == tenant_bucket_name("acme.example")


@pytest.mark.description(
    (
        "A new org's bucket starts with a copy of every agent ZIP under `default-agents/` in the stage bucket.\n"
        "\n"
        "Test cases:\n"
        "- Each agent ZIP is copied to `agents/` in the org bucket, checking both bucket owners.\n"
        "- A copy never replaces an object that is already at that key.\n"
        "- Files that are not agent ZIPs are left behind.\n"
        "- Each copy is listed with the secret names of its own contract, read from the copied ZIP by its ETag.\n"
        "- The uploader is the defaults org, and no source URL is recorded."
    )
)
def test_new_org_starts_with_the_default_agents(database_session: Session, s3: MagicMock) -> None:
    _default_agents(s3)
    org = _new_org(database_session, s3)

    bucket = ensure_org_bucket(database_session, org)

    owner = {"ExpectedBucketOwner": "123456789012"}
    assert call(Bucket=bucket, Prefix="agents/", **owner) in s3.list_objects_v2.call_args_list
    s3.get_paginator.return_value.paginate.assert_called_once_with(
        Bucket=config.AWS_S3_BUCKET, Prefix="default-agents/agents/", **owner
    )
    assert s3.copy_object.call_args_list == [
        call(
            Bucket=bucket,
            Key=f"agents/{name}.zip",
            CopySource={"Bucket": config.AWS_S3_BUCKET, "Key": f"default-agents/agents/{name}.zip"},
            ExpectedSourceBucketOwner="123456789012",
            IfNoneMatch="*",
            **owner,
        )
        for name in ("claude_code", "codex", "pi")
    ]

    copy = {"Bucket": bucket, "IfMatch": '"copied"', **owner}
    assert s3.head_object.call_args_list == [
        call(Key=f"agents/{name}.zip", **copy) for name in ("claude_code", "codex", "pi")
    ]
    assert s3.get_object.call_count >= 3
    for read in s3.get_object.call_args_list:
        assert {name: read.kwargs[name] for name in copy} == copy

    database_session.expire_all()
    library = AgentLibraryRepository(database_session).list_all(org.id)
    assert {entry.name: entry.secret_names for entry in library} == {
        "claude_code": ["ANTHROPIC_API_KEY"],
        "codex": ["CODEX_HOME", "OPENAI_API_KEY"],
        "pi": [],
    }
    assert {entry.source_url for entry in library} == {None}
    assert {entry.uploaded_by_email for entry in library} == {config.DEFAULT_AGENTS_ORG}


@pytest.mark.description(
    "When a copy stalls, the org gets its bucket and earlier agents before S3 responds, and later agents are skipped."
)
def test_stalled_copy_releases_the_org(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    _default_agents(s3)
    org = _new_org(database_session, s3)
    monkeypatch.setattr(seed, "_SEED_SECONDS", 1.0)
    monkeypatch.setattr(dataset_seed, "seed_starter_benchmark", MagicMock())
    release = Event()
    finished = Event()

    def copy(**request: Any) -> dict[str, dict[str, str]]:
        if request["Key"] == "agents/codex.zip":
            release.wait(10)
        return _COPIED

    s3.copy_object.side_effect = copy
    s3.close.side_effect = finished.set
    try:
        bucket = ensure_org_bucket(database_session, org)

        assert s3.copy_object.call_count == 2
        assert not finished.is_set()
        database_session.expire_all()
        assert org.storage_key == bucket
        assert [entry.name for entry in AgentLibraryRepository(database_session).list_all(org.id)] == ["claude_code"]
    finally:
        release.set()

    assert finished.wait(10)
    assert ensure_org_bucket(database_session, org) == bucket
    assert s3.copy_object.call_count == 2
    assert s3.head_object.call_count == 1


@pytest.mark.description(
    (
        "A default agent that fails to copy is left out, and the org still gets its bucket and the other agents.\n"
        "\n"
        "Test cases:\n"
        "- S3 refuses the copy because the key already holds an object.\n"
        "- The copy fails with expired credentials.\n"
        "- Agents copied before and after the failure keep their library rows."
    )
)
@pytest.mark.parametrize(
    "error",
    [
        ClientError({"Error": {"Code": "PreconditionFailed"}}, "CopyObject"),
        RuntimeError("Credentials were refreshed, but the refreshed credentials are expired"),
    ],
)
def test_failed_default_agent_copy_does_not_block_the_org(
    database_session: Session, s3: MagicMock, error: Exception
) -> None:
    _default_agents(s3)
    org = _new_org(database_session, s3)
    s3.copy_object.side_effect = [_COPIED, error, _COPIED]

    bucket = ensure_org_bucket(database_session, org)

    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key == bucket

    library = AgentLibraryRepository(database_session).list_all(org.id)
    assert [entry.name for entry in library] == ["claude_code", "pi"]
    assert library[0].secret_names == ["ANTHROPIC_API_KEY"]


@pytest.mark.description(
    (
        "A copied default agent whose contract cannot be read stays in the bucket with no library row.\n"
        "\n"
        "Test cases:\n"
        "- One copied file is not a ZIP, and the other agents still get their rows.\n"
        "- The copies changed before they were read, so S3 refuses every read and no row is written.\n"
        "- The org gets its bucket in both cases."
    )
)
@pytest.mark.parametrize("failure", ["not a ZIP", "changed after the copy"])
def test_unreadable_default_agent_gets_no_library_row(database_session: Session, s3: MagicMock, failure: str) -> None:
    _default_agents(s3)
    org = _new_org(database_session, s3)
    if failure == "not a ZIP":
        _store_agents(
            s3,
            {
                "agents/claude_code.zip": _agent_zip("claude_code", ["ANTHROPIC_API_KEY"]),
                "agents/codex.zip": b"not a ZIP",
                "agents/pi.zip": _agent_zip("pi", []),
            },
        )
    else:
        s3.head_object.side_effect = ClientError({"Error": {"Code": "PreconditionFailed"}}, "HeadObject")

    bucket = ensure_org_bucket(database_session, org)

    assert s3.copy_object.call_count == 3
    s3.delete_object.assert_not_called()
    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key == bucket
    assert [entry.name for entry in AgentLibraryRepository(database_session).list_all(org.id)] == (
        ["claude_code", "pi"] if failure == "not a ZIP" else []
    )


@pytest.mark.description(
    "An org of a multi-org SaaS install gets no default agents, even when an org there is named like the defaults org."
)
def test_saas_install_orgs_are_not_seeded(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "SAAS_MULTI_ORG", True)
    _default_agents(s3)
    org = _org(database_session, "buyer")
    s3.get_bucket_tagging.side_effect = [
        ClientError({"Error": {"Code": "NoSuchBucket"}}, "GetBucketTagging"),
        {
            "TagSet": [
                {"Key": "valkyrie:org-id", "Value": str(org.id)},
                {"Key": "valkyrie:tenant-slug", "Value": "buyer"},
                {"Key": "valkyrie:tenant-prefix", "Value": _PREFIX},
            ]
        },
    ]

    bucket = ensure_org_bucket(database_session, org)

    assert org.storage_key == bucket
    s3.get_paginator.assert_not_called()
    s3.copy_object.assert_not_called()
    assert AgentLibraryRepository(database_session).list_all(org.id) == []


@pytest.mark.description("An error while listing either bucket is logged, and the org still gets its bucket.")
@pytest.mark.parametrize("failing_call", ["list_objects_v2", "get_paginator"])
def test_failed_listing_does_not_block_the_org(
    database_session: Session,
    s3: MagicMock,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    failing_call: str,
) -> None:
    monkeypatch.setattr(seed.logger, "handlers", [caplog.handler])
    _default_agents(s3)
    org = _new_org(database_session, s3)
    getattr(s3, failing_call).side_effect = RuntimeError("Credentials were refreshed, but they are expired")

    bucket = ensure_org_bucket(database_session, org)

    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key == bucket
    assert AgentLibraryRepository(database_session).list_all(org.id) == []
    assert f"Failed to seed default agents for org {org.id}" in caplog.text


@pytest.mark.description(
    "A library row the database refuses is rolled back with the other seeded rows, and the org still gets its bucket."
)
def test_refused_library_row_does_not_block_the_org(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = _new_org(database_session, s3)
    rows = [
        AgentLibraryEntry(org_id=org.id, name="codex", secret_names=[], uploaded_by_email="defaults"),
        AgentLibraryEntry(org_id=org.id, name="pi", secret_names=[], uploaded_by_email=cast(str, None)),
    ]
    monkeypatch.setattr(seed, "_copy_default_agents", MagicMock(return_value=rows))

    bucket = ensure_org_bucket(database_session, org)

    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key == bucket
    assert AgentLibraryRepository(database_session).list_all(org.id) == []


@pytest.mark.description(
    "Default agents get unique aliases without replacing user agents or orphaned bundles, and retries preserve their identity."
)
@pytest.mark.parametrize("recorded", [True, False])
def test_existing_agents_keep_their_names(database_session: Session, s3: MagicMock, recorded: bool) -> None:
    _default_agents(s3)
    org = _new_org(database_session, s3)
    if recorded:
        database_session.add(
            AgentLibraryEntry(
                org_id=org.id, name="codex", secret_names=["USER_KEY"], uploaded_by_email="dev@acme.example"
            )
        )
        database_session.commit()
    s3.list_objects_v2.return_value = {"KeyCount": 1, "Contents": [{"Key": "agents/codex.zip"}]}

    bucket = ensure_org_bucket(database_session, org)

    library = AgentLibraryRepository(database_session).list_all(org.id)
    defaults = {entry.builtin_key: entry for entry in library if entry.builtin_key}
    assert set(defaults) == {"claude_code", "codex", "pi"}
    assert defaults["codex"].name != "codex"
    if recorded:
        user = next(entry for entry in library if entry.name == "codex")
        assert (user.secret_names, user.uploaded_by_email, user.builtin_key) == (["USER_KEY"], "dev@acme.example", None)
    renamed = next(write.kwargs for write in s3.put_object.call_args_list if write.kwargs["Key"].startswith("agents/"))
    assert renamed["Key"] == f"agents/{defaults['codex'].name}.zip"
    assert renamed["IfNoneMatch"] == "*"
    contract = get_contract_from_zip_bytes(defaults["codex"].name, renamed["Body"], AgentConfig())
    assert contract.name == defaults["codex"].name
    with zipfile.ZipFile(io.BytesIO(renamed["Body"])) as archive:
        assert f"{defaults['codex'].name}/contract.yaml" in archive.namelist()
    copies, writes = s3.copy_object.call_count, s3.put_object.call_count

    seed.seed_default_agents(database_session, org, bucket)
    database_session.commit()

    assert s3.copy_object.call_count == copies
    assert s3.put_object.call_count == writes
    assert {
        entry.builtin_key: entry.name
        for entry in AgentLibraryRepository(database_session).list_all(org.id)
        if entry.builtin_key
    } == {key: entry.name for key, entry in defaults.items()}


@pytest.mark.description(
    "A bucket that another request recorded after this one loaded the org is reused, with no bucket setup or copy."
)
def test_bucket_recorded_by_another_request_is_reused(database_session: Session, s3: MagicMock) -> None:
    _default_agents(s3)
    org = _new_org(database_session, s3)
    database_session.execute(
        update(Org)
        .where(col(Org.id) == org.id)
        .values(storage_key="recorded-elsewhere")
        .execution_options(synchronize_session=False)
    )

    assert org.storage_key is None
    assert ensure_org_bucket(database_session, org) == "recorded-elsewhere"
    s3.create_bucket.assert_not_called()
    s3.copy_object.assert_not_called()


@pytest.mark.description(
    (
        "An org gets no default agents when there is no S3 library to copy from or into.\n"
        "\n"
        "Test cases:\n"
        "- The Tracker has no deployment account.\n"
        "- The Tracker keeps agent libraries on local storage."
    )
)
@pytest.mark.parametrize("case", ["no deployment account", "local storage"])
def test_no_agents_are_copied_without_an_s3_library(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    _default_agents(s3)
    org = _new_org(database_session, s3)
    if case == "local storage":
        monkeypatch.setattr(seed.local_config, "resources", MagicMock())
    else:
        monkeypatch.setattr(seed.config, "AWS_DEPLOYMENT_ACCOUNT_ID", None)

    seed.seed_default_agents(database_session, org, "acme-bucket")

    s3.copy_object.assert_not_called()
    assert AgentLibraryRepository(database_session).list_all(org.id) == []


@pytest.mark.description("Creating the defaults org's own bucket uploads no starter benchmark into it.")
def test_defaults_org_gets_no_starter_benchmark(database_session: Session, s3: MagicMock) -> None:
    defaults = _org(database_session, config.DEFAULT_AGENTS_ORG)
    s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(defaults.id)}]}

    ensure_org_bucket(database_session, defaults)

    s3.put_object.assert_not_called()
    assert BenchmarkDefinitionRepository(database_session).list_all(defaults.id, include_archived=True) == []


@pytest.mark.description(
    (
        "A new org's bucket starts with the 10-task starter benchmark, dataset, and uploaded task archives.\n"
        "\n"
        "Test cases:\n"
        "- All 10 task archives are uploaded under `datasets/{dataset_id}/blobs/sha256/{digest}.zip`.\n"
        "- The benchmark, dataset, revision 1 version, task rows, and `latest`/`v1` tags are recorded.\n"
        "- The creator is the defaults org, and uploads never overwrite existing objects."
    )
)
def test_new_org_starts_with_the_starter_benchmark(database_session: Session, s3: MagicMock) -> None:
    org = _new_org(database_session, s3)
    s3.list_objects_v2.return_value = {"KeyCount": 0}

    bucket = ensure_org_bucket(database_session, org)

    owner = {"ExpectedBucketOwner": "123456789012"}

    database_session.expire_all()
    benchmarks = BenchmarkDefinitionRepository(database_session).list_all(org.id)
    assert len(benchmarks) == 1
    benchmark = benchmarks[0]
    assert benchmark.builtin_key == "starter"
    assert benchmark.name == STARTER_BENCHMARK_NAME
    assert benchmark.description == STARTER_BENCHMARK_DESCRIPTION
    assert benchmark.created_by_email == config.DEFAULT_AGENTS_ORG

    datasets = DatasetRepository(database_session).list_all(benchmark.id)
    assert len(datasets) == 1
    dataset = datasets[0]
    assert dataset.builtin_key == "starter"
    assert dataset.name == STARTER_DATASET_NAME
    assert dataset.description == STARTER_DATASET_DESCRIPTION
    assert dataset.created_by_email == config.DEFAULT_AGENTS_ORG

    archives = starter_task_archives()
    assert s3.put_object.call_args_list == [
        call(
            Bucket=bucket,
            Key=dataset_blob_key(str(dataset.id), task.digest),
            Body=task.archive,
            ContentType="application/zip",
            IfNoneMatch="*",
            **owner,
        )
        for task in archives
    ]

    versions = DatasetVersionRepository(database_session)
    latest = versions.get(dataset.id, VersionRef("tag", "latest"))
    tagged = versions.get(dataset.id, VersionRef("tag", STARTER_DATASET_TAG))
    assert latest is not None and tagged is not None and latest.id == tagged.id
    assert latest.revision == 1
    assert latest.task_count == 10
    assert {row.task_id: (row.digest, row.size_bytes) for row in versions.tasks(latest.id)} == {
        task.task_id: (task.digest, task.size_bytes) for task in archives
    }


@pytest.mark.description(
    "When a starter benchmark upload stalls, the org still gets its bucket and no benchmark row is written."
)
def test_stalled_starter_upload_releases_the_org(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = _new_org(database_session, s3)
    s3.list_objects_v2.return_value = {"KeyCount": 0}
    monkeypatch.setattr(seed, "_copy_default_agents", MagicMock(return_value=[]))
    monkeypatch.setattr(dataset_seed, "_SEED_SECONDS", 0.5)
    release = Event()
    finished = Event()

    def put_object(**_: Any) -> dict[str, str]:
        release.wait(10)
        return {}

    s3.put_object.side_effect = put_object
    s3.close.side_effect = finished.set
    try:
        bucket = ensure_org_bucket(database_session, org)

        assert not finished.is_set()
        database_session.expire_all()
        assert org.storage_key == bucket
        assert BenchmarkDefinitionRepository(database_session).list_all(org.id, include_archived=True) == []
    finally:
        release.set()

    assert finished.wait(10)


@pytest.mark.description("A failed starter benchmark upload is logged and does not block org bucket setup.")
@pytest.mark.parametrize(
    "error",
    [
        ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject"),
        RuntimeError("Credentials were refreshed, but the refreshed credentials are expired"),
    ],
)
def test_failed_starter_upload_does_not_block_the_org(
    database_session: Session,
    s3: MagicMock,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    monkeypatch.setattr(dataset_seed.logger, "handlers", [caplog.handler])
    org = _new_org(database_session, s3)
    s3.list_objects_v2.return_value = {"KeyCount": 0}
    s3.put_object.side_effect = error

    bucket = ensure_org_bucket(database_session, org)

    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key == bucket
    assert BenchmarkDefinitionRepository(database_session).list_all(org.id, include_archived=True) == []
    assert f"Failed to seed starter benchmark for org {org.id}" in caplog.text


@pytest.mark.description("A starter benchmark database failure rolls back cleanly, and the org still gets its bucket.")
def test_refused_starter_benchmark_row_does_not_block_the_org(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = _new_org(database_session, s3)
    s3.list_objects_v2.return_value = {"KeyCount": 0}
    monkeypatch.setattr(
        DatasetVersionRepository, "publish", MagicMock(side_effect=RuntimeError("database insert refused"))
    )

    bucket = ensure_org_bucket(database_session, org)

    database_session.expire_all()
    stored = database_session.get(Org, org.id)
    assert stored is not None and stored.storage_key == bucket
    assert BenchmarkDefinitionRepository(database_session).list_all(org.id, include_archived=True) == []
    assert database_session.get(DatasetTag, (org.id, "latest")) is None


@pytest.mark.description(
    (
        "Starter benchmark seeding is skipped in unsupported deployments.\n"
        "\n"
        "Test cases:\n"
        "- Multi-org SaaS installs skip starter benchmark seeding.\n"
        "- Local storage mode skips starter benchmark seeding."
    )
)
@pytest.mark.parametrize("case", ["saas", "local"])
def test_starter_benchmark_seeding_skips_when_present_or_disabled(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    if case == "saas":
        monkeypatch.setattr(config, "SAAS_MULTI_ORG", True)
        org = _org(database_session, "buyer")
        s3.get_bucket_tagging.side_effect = [
            ClientError({"Error": {"Code": "NoSuchBucket"}}, "GetBucketTagging"),
            {
                "TagSet": [
                    {"Key": "valkyrie:org-id", "Value": str(org.id)},
                    {"Key": "valkyrie:tenant-slug", "Value": "buyer"},
                    {"Key": "valkyrie:tenant-prefix", "Value": _PREFIX},
                ]
            },
        ]
    else:
        org = _new_org(database_session, s3)
    if case == "local":
        monkeypatch.setattr(dataset_seed.local_config, "resources", MagicMock())
    s3.list_objects_v2.return_value = {"KeyCount": 0}

    bucket = ensure_org_bucket(database_session, org)

    assert org.storage_key == bucket
    s3.put_object.assert_not_called()
    assert BenchmarkDefinitionRepository(database_session).list_all(org.id, include_archived=True) == []


@pytest.mark.description(
    "Backfilling a populated organization creates one protected starter benchmark and preserves a conflicting user benchmark."
)
def test_starter_backfill_preserves_existing_resources(database_session: Session, s3: MagicMock) -> None:
    org = _org(database_session, "populated", "existing-bucket")
    original = BenchmarkDefinitionRepository(database_session).create(
        org.id, STARTER_BENCHMARK_NAME, "User benchmark", "user@example.com"
    )
    s3.list_objects_v2.return_value = {"KeyCount": 1, "Contents": [{"Key": "datasets/existing"}]}

    dataset_seed.seed_starter_benchmark(database_session, org, org.storage_key)
    database_session.commit()
    dataset_seed.seed_starter_benchmark(database_session, org, org.storage_key)
    database_session.commit()

    benchmarks = BenchmarkDefinitionRepository(database_session).list_all(org.id)
    assert len(benchmarks) == 2
    builtin = next(row for row in benchmarks if row.builtin_key == "starter")
    assert builtin.name != original.name
    assert original.description == "User benchmark"
    assert original.builtin_key is None
    dataset = DatasetRepository(database_session).list_all(builtin.id)[0]
    assert dataset.builtin_key == "starter"
    assert s3.put_object.call_count == 10


@pytest.mark.description(
    "The defaults backfill previews without writes and safely retries an existing organization after applying its resources."
)
def test_backfill_preview_and_apply(
    database_session: Session, s3: MagicMock, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from tracker import backfill_defaults

    _default_agents(s3)
    org = _org(database_session, "backfill", tenant_bucket_name("backfill"))
    monkeypatch.setattr(backfill_defaults, "engine", database_session.get_bind())
    s3.get_caller_identity.return_value = {"Account": "123456789012"}
    s3.get_bucket_tagging.return_value = {"TagSet": [{"Key": "valkyrie:org-id", "Value": str(org.id)}]}

    backfill_defaults.main(["--org", org.name])

    s3.copy_object.assert_not_called()
    s3.put_object.assert_not_called()
    assert json.loads(capsys.readouterr().out)["starter_benchmark"] is None

    backfill_defaults.main(["--org", org.name, "--apply"])
    copies, writes = s3.copy_object.call_count, s3.put_object.call_count
    listings, ownership_checks = s3.list_objects_v2.call_count, s3.get_bucket_tagging.call_count
    backfill_defaults.main(["--org", org.name, "--apply"])

    reports = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert all(
        report["missing_agents"] == [] and report["starter_benchmark"] == STARTER_BENCHMARK_NAME for report in reports
    )
    assert s3.copy_object.call_count == copies == 3
    assert s3.put_object.call_count == writes == 10
    assert s3.list_objects_v2.call_count == listings
    assert s3.get_bucket_tagging.call_count == ownership_checks


@pytest.mark.description(
    "Legacy system agents receive current default bundles under their existing aliases and become read-only without duplicates."
)
@pytest.mark.parametrize("alias,source", [("codex", "codex"), ("claude_code-v1.0.0", "claude_code")])
def test_legacy_defaults_are_replaced(database_session: Session, s3: MagicMock, alias: str, source: str) -> None:
    _default_agents(s3)
    org = _org(database_session, "legacy-defaults", "existing-bucket")
    database_session.add(
        AgentLibraryEntry(
            org_id=org.id, name=alias, secret_names=["OLD_KEY"], uploaded_by_email=config.DEFAULT_AGENTS_ORG
        )
    )
    database_session.commit()
    s3.list_objects_v2.return_value = {"Contents": [{"Key": f"agents/{alias}.zip"}]}

    seed.seed_default_agents(database_session, org, "existing-bucket")
    database_session.commit()

    library = AgentLibraryRepository(database_session).list_all(org.id)
    assert len(library) == 3
    upgraded = next(entry for entry in library if entry.name == alias)
    assert upgraded.builtin_key == source
    assert "OLD_KEY" not in upgraded.secret_names
    replacement = next(
        write.kwargs for write in s3.put_object.call_args_list if write.kwargs["Key"] == f"agents/{alias}.zip"
    )
    assert "IfNoneMatch" not in replacement
    contract = get_contract_from_zip_bytes(alias, replacement["Body"], AgentConfig())
    assert contract.name == alias
    assert contract.run_cmd == f"sh /bundle/{alias}/run.sh {{problem_statement_path}}"
    assert sorted(contract.secrets) == upgraded.secret_names
    writes = s3.put_object.call_count

    seed.seed_default_agents(database_session, org, "existing-bucket")
    database_session.commit()

    assert s3.put_object.call_count == writes
    assert len(AgentLibraryRepository(database_session).list_all(org.id)) == 3
