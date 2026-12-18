import hashlib
import json
from typing import TYPE_CHECKING, cast

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from sqlmodel import Session

from tracker import config
from tracker.aws.dataset_upload_storage import upload_cors_rule, upload_lifecycle_rules
from tracker.aws.principal_guard import policy_guard, principal_guard
from tracker.aws.tags import ORG_ID_TAG
from tracker.database.models import Org
from tracker.repositories.organization import OrganizationRepository

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_s3.literals import BucketLocationConstraintType
    from mypy_boto3_s3.type_defs import CreateBucketConfigurationTypeDef, TagTypeDef


_TENANT_SLUG_TAG = "valkyrie:tenant-slug"
_TENANT_PREFIX_TAG = "valkyrie:tenant-prefix"
_TENANT_DATA_ACTIONS = [
    "s3:GetObject",
    "s3:GetObjectVersion",
    "s3:ListBucket",
    "s3:ListBucketVersions",
    "s3:PutObject",
    "s3:DeleteObject",
    "s3:DeleteObjectVersion",
]


class TenantBucketError(RuntimeError):
    pass


def tenant_bucket_name(org_name: str) -> str:
    prefix = config.AWS_TENANT_BUCKET_PREFIX
    if not prefix:
        raise TenantBucketError("AWS_TENANT_BUCKET_PREFIX is not configured")
    return f"{prefix}-{hashlib.sha256(org_name.encode()).hexdigest()[:16]}"


def ensure_org_bucket(session: Session, org: Org) -> str:
    if org.storage_key:
        return org.storage_key

    from tracker.services.agents.seed import seed_default_agents
    from tracker.services.datasets.seed import seed_starter_benchmark

    organizations = OrganizationRepository(session)
    organizations.lock(org)
    if recorded := org.storage_key:
        organizations.commit_and_refresh(org)
        return recorded

    bucket = tenant_bucket_name(org.name)
    _create_bucket(bucket, org)
    seed_default_agents(session, org, bucket)
    seed_starter_benchmark(session, org, bucket)
    organizations.set_storage_key(org, bucket)
    return bucket


def ensure_managed_org_bucket(session: Session, org: Org) -> None:
    if org.storage_key or not config.AWS_TENANT_BUCKET_PREFIX:
        return
    ensure_org_bucket(session, org)


def _ensure_org_tag(s3: "S3Client", bucket: str, org: Org, account_id: str) -> None:
    try:
        tags = s3.get_bucket_tagging(Bucket=bucket, ExpectedBucketOwner=account_id)["TagSet"]
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") != "NoSuchTagSet":
            raise
        tags = []
    owner = next((tag["Value"] for tag in tags if tag["Key"] == ORG_ID_TAG), None)
    if owner == str(org.id):
        return
    if owner is not None:
        raise TenantBucketError(f"The organization bucket {bucket} belongs to another organization")
    _tag_org_id(s3, bucket, org, account_id)


def _tag_org_id(s3: "S3Client", bucket: str, org: Org, account_id: str) -> None:
    s3control = boto3.client("s3control", region_name=s3.meta.region_name)  # pyright: ignore[reportUnknownMemberType]
    s3control.tag_resource(
        AccountId=account_id, ResourceArn=f"arn:aws:s3:::{bucket}", Tags=[{"Key": ORG_ID_TAG, "Value": str(org.id)}]
    )


def _ensure_bucket_policy(s3: "S3Client", bucket: str, account_id: str) -> None:
    try:
        policy: dict[str, object] = json.loads(
            s3.get_bucket_policy(Bucket=bucket, ExpectedBucketOwner=account_id)["Policy"]
        )
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") != "NoSuchBucketPolicy":
            raise
        policy = {"Version": "2012-10-17", "Statement": []}

    statements = policy["Statement"]
    existing = (
        cast("list[dict[str, object]]", statements)
        if isinstance(statements, list)
        else [cast("dict[str, object]", statements)]
    )
    bucket_resources = [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"]
    https = {
        "Sid": "DenyInsecureTransport",
        "Effect": "Deny",
        "Principal": "*",
        "Action": "s3:*",
        "Resource": bucket_resources,
        "Condition": {"Bool": {"aws:SecureTransport": "false"}},
    }
    guard = principal_guard(
        _TENANT_DATA_ACTIONS,
        bucket_resources,
        principals=config.TENANT_BUCKET_PRINCIPALS or config.TENANT_DATA_PRINCIPALS,
    )
    policy_changes = policy_guard(["s3:PutBucketPolicy", "s3:DeleteBucketPolicy"], [bucket_resources[0]])
    guards = [statement for statement in (guard, policy_changes) if statement is not None]
    guard_sids = {statement["Sid"] for statement in guards}
    kept = [statement for statement in existing if statement.get("Sid") not in guard_sids]
    if https in kept and len(kept) + len(guards) == len(existing) and all(item in existing for item in guards):
        return

    if https not in kept and any(statement.get("Sid") == https["Sid"] for statement in kept):
        raise TenantBucketError(f"The organization bucket {bucket} has a conflicting policy statement")

    policy["Statement"] = [*kept, *([] if https in kept else [https]), *guards]
    s3.put_bucket_policy(Bucket=bucket, ExpectedBucketOwner=account_id, Policy=json.dumps(policy))


def _read_bucket_tags(s3: "S3Client", bucket: str, account_id: str) -> dict[str, str] | None:
    try:
        return {
            tag["Key"]: tag["Value"]
            for tag in s3.get_bucket_tagging(Bucket=bucket, ExpectedBucketOwner=account_id)["TagSet"]
        }
    except ClientError as error:
        code = error.response.get("Error", {}).get("Code")
        if code == "NoSuchBucket":
            return None
        if code == "NoSuchTagSet":
            return {}
        raise


def _create_or_reuse_saas_bucket(
    s3: "S3Client", bucket: str, org: Org, account_id: str, configuration: "CreateBucketConfigurationTypeDef"
) -> None:
    prefix = config.AWS_TENANT_BUCKET_PREFIX
    if not prefix:
        raise TenantBucketError("AWS_TENANT_BUCKET_PREFIX is not configured")
    ownership = {_TENANT_SLUG_TAG: org.name, _TENANT_PREFIX_TAG: prefix}
    tags = _read_bucket_tags(s3, bucket, account_id)
    if tags is None:
        identity_tags: list[TagTypeDef] = [{"Key": key, "Value": value} for key, value in ownership.items()]
        configuration["Tags"] = [*configuration.get("Tags", ()), *identity_tags]
        try:
            s3.create_bucket(Bucket=bucket, CreateBucketConfiguration=configuration)
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") != "BucketAlreadyOwnedByYou":
                raise
        tags = _read_bucket_tags(s3, bucket, account_id)
    if tags is None or any(tags.get(key) != value for key, value in ownership.items()):
        raise TenantBucketError(f"The organization bucket {bucket} belongs to another organization")
    if tags.get(ORG_ID_TAG) != str(org.id):
        _tag_org_id(s3, bucket, org, account_id)


def _create_bucket(bucket: str, org: Org) -> None:
    region = config.AWS_DEPLOYMENT_REGION
    account_id = config.AWS_DEPLOYMENT_ACCOUNT_ID
    if not region or not account_id:
        raise TenantBucketError("AWS_DEPLOYMENT_REGION and AWS_DEPLOYMENT_ACCOUNT_ID are required to create buckets")

    s3 = boto3.client("s3", region_name=region)  # pyright: ignore[reportUnknownMemberType]
    bucket_configuration: CreateBucketConfigurationTypeDef = {"Tags": [{"Key": ORG_ID_TAG, "Value": str(org.id)}]}
    if region != "us-east-1":
        bucket_configuration["LocationConstraint"] = cast("BucketLocationConstraintType", region)

    try:
        if config.SAAS_MULTI_ORG:
            _create_or_reuse_saas_bucket(s3, bucket, org, account_id, bucket_configuration)
        else:
            try:
                s3.create_bucket(Bucket=bucket, CreateBucketConfiguration=bucket_configuration)
            except ClientError as error:
                if error.response.get("Error", {}).get("Code") != "BucketAlreadyOwnedByYou":
                    raise
            _ensure_org_tag(s3, bucket, org, account_id)
        _ensure_bucket_policy(s3, bucket, account_id)
        if config.TENANT_DATA_KMS_KEY_ID:
            s3.put_bucket_encryption(
                Bucket=bucket,
                ExpectedBucketOwner=account_id,
                ServerSideEncryptionConfiguration={
                    "Rules": [
                        {
                            "ApplyServerSideEncryptionByDefault": {
                                "SSEAlgorithm": "aws:kms",
                                "KMSMasterKeyID": config.TENANT_DATA_KMS_KEY_ID,
                            },
                            "BucketKeyEnabled": True,
                        }
                    ]
                },
            )

        s3.put_bucket_versioning(
            Bucket=bucket, VersioningConfiguration={"Status": "Enabled"}, ExpectedBucketOwner=account_id
        )
        s3.put_bucket_lifecycle_configuration(
            Bucket=bucket,
            LifecycleConfiguration={
                "Rules": [
                    {
                        "ID": "expire-noncurrent-versions-and-incomplete-uploads",
                        "Status": "Enabled",
                        "Filter": {},
                        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1},
                        "NoncurrentVersionExpiration": {"NoncurrentDays": 30},
                    },
                    *upload_lifecycle_rules(),
                ]
            },
            ExpectedBucketOwner=account_id,
        )
        if config.DATASET_UPLOAD_ORIGINS:
            s3.put_bucket_cors(
                Bucket=bucket,
                ExpectedBucketOwner=account_id,
                CORSConfiguration={"CORSRules": [upload_cors_rule(list(config.DATASET_UPLOAD_ORIGINS))]},
            )
        s3.put_bucket_abac(Bucket=bucket, AbacStatus={"Status": "Enabled"}, ExpectedBucketOwner=account_id)
    except (ClientError, BotoCoreError) as error:
        raise TenantBucketError(f"Could not create the organization bucket {bucket}") from error
