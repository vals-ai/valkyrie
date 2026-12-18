from tracker import config

PRINCIPAL_GUARD_SID = "DenyOtherStagePrincipals"
POLICY_GUARD_SID = "DenyOtherStagePolicyChanges"


def principal_guard(
    actions: list[str], resources: list[str], *, principals: tuple[str, ...] | None = None
) -> dict[str, object] | None:
    if principals is None:
        principals = config.TENANT_DATA_PRINCIPALS

    if not principals:
        return None

    return _deny_others(PRINCIPAL_GUARD_SID, actions, resources, principals)


def policy_guard(actions: list[str], resources: list[str]) -> dict[str, object] | None:
    if not config.TENANT_DATA_PRINCIPALS:
        return None

    account_id = config.AWS_DEPLOYMENT_ACCOUNT_ID
    root = (f"arn:aws:iam::{account_id}:root",) if account_id else ()
    return _deny_others(POLICY_GUARD_SID, actions, resources, (*config.TENANT_DATA_PRINCIPALS, *root))


def _deny_others(sid: str, actions: list[str], resources: list[str], principals: tuple[str, ...]) -> dict[str, object]:
    return {
        "Sid": sid,
        "Effect": "Deny",
        "Principal": "*",
        "Action": actions,
        "Resource": resources,
        "Condition": {
            "ArnNotLike": {"aws:PrincipalArn": list(principals)},
            "BoolIfExists": {"aws:PrincipalIsAWSService": "false"},
        },
    }
