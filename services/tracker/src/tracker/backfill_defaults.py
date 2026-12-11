import argparse
import json
from collections.abc import Sequence
from contextlib import closing

import boto3
from botocore.config import Config
from sqlmodel import Session

from tracker import config
from tracker.aws.tags import ORG_ID_TAG
from tracker.aws.tenant_storage import ensure_org_bucket, tenant_bucket_name
from tracker.database.session import engine
from tracker.repositories.agent_library import AgentLibraryRepository
from tracker.repositories.benchmark_definition import BenchmarkDefinitionRepository
from tracker.repositories.organization import OrganizationRepository
from tracker.services.agents.seed import legacy_default_key, list_default_agent_names, seed_default_agents
from tracker.services.datasets.seed import seed_starter_benchmark
from tracker.local import config as local_config


_AWS_CONFIG = Config(connect_timeout=2, read_timeout=3, retries={"total_max_attempts": 2})


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Preview or backfill protected onboarding resources in hosted organizations."
    )
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument(
        "--org", action="append", help="Organization name to backfill. Repeat for several organizations."
    )
    scope.add_argument(
        "--all-orgs", action="store_true", help="Backfill every organization in the configured Tracker database."
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Replace legacy defaults and create missing built-ins after checking bucket ownership.",
    )
    args = parser.parse_args(argv)
    account = config.AWS_DEPLOYMENT_ACCOUNT_ID
    if (
        not account
        or not config.AWS_TENANT_BUCKET_PREFIX
        or config.SAAS_MULTI_ORG
        or local_config.resources is not None
    ):
        parser.error("This command requires a hosted tenant-bucket deployment with default-agent seeding enabled")
    with closing(boto3.client("sts", region_name=config.AWS_DEPLOYMENT_REGION, config=_AWS_CONFIG)) as sts:  # pyright: ignore[reportUnknownMemberType]
        if sts.get_caller_identity()["Account"] != account:
            parser.error("AWS credentials belong to a different deployment account")
    with closing(boto3.client("s3", region_name=config.AWS_DEPLOYMENT_REGION, config=_AWS_CONFIG)) as s3:  # pyright: ignore[reportUnknownMemberType]
        expected = set(list_default_agent_names(s3, config.AWS_S3_BUCKET, account))
        if not expected:
            parser.error("The deployment has no default agent bundles")
        with Session(engine) as session:
            organizations = OrganizationRepository(session)
            if args.org:
                selected = [organizations.get_by_name(name) for name in args.org]
                if any(org is None for org in selected):
                    parser.error("At least one requested organization does not exist")
                ids = [org.id for org in selected if org is not None]
            else:
                ids = organizations.list_ids()
        failures: list[str] = []
        for org_id in ids:
            with Session(engine) as session:
                organizations = OrganizationRepository(session)
                org = organizations.get(org_id)
                if org is None or org.name == config.DEFAULT_AGENTS_ORG:
                    continue
                try:
                    if args.apply:
                        organizations.lock(org, nowait=True)
                    agents = AgentLibraryRepository(session).list_all(org.id)
                    starter_installed = any(
                        row.builtin_key == "starter" for row in BenchmarkDefinitionRepository(session).list_all(org.id)
                    )
                    missing_agents = expected - {row.builtin_key for row in agents}
                    complete = not missing_agents and starter_installed
                    bucket = tenant_bucket_name(org.name)
                    if org.storage_key and org.storage_key != bucket:
                        raise ValueError("The recorded bucket is outside this deployment's tenant namespace")
                    if org.storage_key and not complete:
                        tags = s3.get_bucket_tagging(Bucket=bucket, ExpectedBucketOwner=account)["TagSet"]
                        if not any(tag["Key"] == ORG_ID_TAG and tag["Value"] == str(org.id) for tag in tags):
                            raise ValueError("The bucket ownership tag does not match the organization")
                    replacements = [row.name for row in agents if legacy_default_key(row) in expected]
                    if args.apply and not complete:
                        if org.storage_key:
                            if missing_agents:
                                seed_default_agents(session, org, bucket)
                            if not starter_installed:
                                seed_starter_benchmark(session, org, bucket)
                            session.commit()
                        else:
                            ensure_org_bucket(session, org)
                    installed = {row.builtin_key for row in AgentLibraryRepository(session).list_all(org.id)}
                    starter = next(
                        (
                            row.name
                            for row in BenchmarkDefinitionRepository(session).list_all(org.id)
                            if row.builtin_key == "starter"
                        ),
                        None,
                    )
                    missing = sorted(expected - installed)
                    print(
                        json.dumps(
                            {
                                "org": org.name,
                                "applied": args.apply,
                                "missing_agents": missing,
                                "replace_legacy_agents": replacements,
                                "starter_benchmark": starter,
                            }
                        ),
                        flush=True,
                    )
                    if args.apply and (missing or starter is None):
                        failures.append(org.name)
                except Exception as error:
                    session.rollback()
                    failures.append(org.name)
                    print(json.dumps({"org": org.name, "error": str(error)}), flush=True)
        if failures:
            parser.exit(
                1, f"Incomplete organizations: {', '.join(failures)}. Rerunning preserves completed resources.\n"
            )


if __name__ == "__main__":
    main()
