from typing import Any, cast

import boto3
from botocore.config import Config

_CONFIG = Config(connect_timeout=2, read_timeout=5, retries={"total_max_attempts": 2})


def _reader_client(role: str, region: str) -> Any:
    sts = cast(Any, boto3.client)("sts", region_name=region, config=_CONFIG)
    credentials = sts.assume_role(RoleArn=role, RoleSessionName="projects-usage", DurationSeconds=900)["Credentials"]
    return cast(Any, boto3.client)(
        "redshift-data",
        region_name=region,
        config=_CONFIG,
        aws_access_key_id=credentials["AccessKeyId"],
        aws_secret_access_key=credentials["SecretAccessKey"],
        aws_session_token=credentials["SessionToken"],
    )


class RedshiftClient:
    def __init__(self, role: str, region: str, secret: str, workgroup: str, database: str) -> None:
        self._client = _reader_client(role, region)
        self._secret = secret
        self._workgroup = workgroup
        self._database = database

    def execute(self, sql: str, parameters: dict[str, str]) -> str:
        return self._client.execute_statement(
            WorkgroupName=self._workgroup,
            Database=self._database,
            SecretArn=self._secret,
            Sql=sql,
            Parameters=[{"name": name, "value": value} for name, value in parameters.items()],
        )["Id"]

    def status(self, statement: str) -> tuple[str, str | None]:
        result = self._client.describe_statement(Id=statement)
        return result["Status"], result.get("Error")

    def cancel(self, statement: str) -> None:
        self._client.cancel_statement(Id=statement)

    def result(self, statement: str, token: str | None = None) -> tuple[list[list[dict[str, Any]]], str | None]:
        args = {"Id": statement}
        if token is not None:
            args["NextToken"] = token
        page = self._client.get_statement_result(**args)
        return page["Records"], page.get("NextToken")
