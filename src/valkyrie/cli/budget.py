import json
from collections.abc import Callable
from math import isfinite
from pathlib import Path
from typing import TYPE_CHECKING, Any

import click

from valkyrie.cli.client import call_as_login
from valkyrie.cli.display import Failure, details, emit, format_table, json_option

if TYPE_CHECKING:
    from valkyrie.sdk.models import BudgetModelPolicy, BudgetModelPolicyDetail, BudgetPolicySettings

_BUDGET_OPTIONS: dict[str, dict[str, Any]] = json.loads(
    Path(__file__).with_name("budget_options.json").read_text(encoding="utf-8")
)


class _FiniteFloatRange(click.FloatRange):
    def convert(self, value: Any, param: click.Parameter | None, ctx: click.Context | None) -> Any:
        converted = super().convert(value, param, ctx)
        if not isfinite(converted):
            self.fail("Enter a finite number.", param, ctx)
        return converted


def _budget_options(command: Callable[..., None]) -> Callable[..., None]:
    for name, schema in reversed(list(_BUDGET_OPTIONS.items())):
        option = next((part for part in schema.get("anyOf", ()) if part["type"] != "null"), schema)
        default = schema["default"]
        if default is None:
            default_text = "service running model" if name == "running_estimator" else "Gateway setting"
        elif isinstance(default, bool):
            default_text = "on" if default else "off"
        else:
            default_text = str(default)
        flag = "--" + name.replace("_", "-")
        kind = option["type"]
        if kind == "boolean":
            flag += "/--disabled" if name == "enabled" else "/--no-" + flag[2:]
        range_type = click.IntRange if kind == "integer" else _FiniteFloatRange if kind == "number" else None
        parameter_type = (
            range_type(
                option.get("exclusiveMinimum", option.get("minimum")),
                option.get("maximum"),
                min_open="exclusiveMinimum" in option,
            )
            if range_type is not None
            else None
        )
        command = click.option(
            flag,
            name,
            type=parameter_type,
            default=None,
            help=f"{(schema.get('description') or option['description']).removesuffix('.')}, defaulting to {default_text}.",
        )(command)
    return command


@click.group(help="Configure admission for model quotas.")
def budget() -> None:
    pass


@budget.group(help="Manage Budget policies by model or alternative key.")
def model() -> None:
    pass


def _settings(response: "BudgetModelPolicy") -> "BudgetPolicySettings":
    return response.effective or response.defaults


def _alternative_keys(response: "BudgetModelPolicy") -> str:
    return ", ".join(key for key in response.quota_members if key != response.quota_key) or "None"


def _display(response: "BudgetModelPolicyDetail", key: str, output_format: str) -> None:
    if emit(response, output_format):
        return
    details(
        f"Model Budget: {key}",
        [
            ("Quota owner", response.quota_key),
            ("Alternative keys", _alternative_keys(response)),
            *([("Registry policy", "Invalid")] if response.registry_policy_invalid else []),
            *(
                [
                    (
                        "Pending quota changes",
                        ", ".join(f"{key} → {owner}" for key, owner in response.pending_quota_changes.items()),
                    )
                ]
                if response.pending_quota_changes
                else []
            ),
            *(
                [("Stale registry observed at", response.registry_observed_at.isoformat())]
                if response.registry_stale
                else []
            ),
            ("Used TPM", str(response.used_tpm if response.used_tpm is not None else "unavailable")),
            ("Running tasks on this Tracker", str(response.running_tasks)),
            ("Queued tasks waiting for Budget", str(response.held_tasks)),
            ("Configured estimator available", "Yes" if response.estimator_available else "No"),
            *(
                [("Configured running estimator available", "Yes" if response.running_estimator_available else "No")]
                if response.running_estimator_available is not None
                else []
            ),
            *(
                (f"Peak miss rate ({score.estimator})", f"{score.miss_rate:.1%} of {score.scored_attempts} attempts")
                for score in response.estimator_scores
            ),
            *((name.replace("_", " "), str(value)) for name, value in _settings(response).model_dump().items()),
        ],
    )


@model.command(help="Show a model's effective policy, alternative keys, and peak miss rates.")
@click.argument("key", metavar="MODEL")
@json_option()
def show(key: str, output_format: str) -> None:
    _display(call_as_login(lambda client: client.budget.show(key)), key, output_format)


@model.command("list", help="List configured models with their admission settings and quota usage.")
@json_option()
def list_models(output_format: str) -> None:
    policies = call_as_login(lambda client: client.budget.list())
    if emit(policies, output_format):
        return
    rows: list[dict[str, str]] = []
    for policy in policies:
        effective = _settings(policy)
        rows.append(
            {
                "Model": policy.model_key,
                "Budget": ("On" if effective.enabled else "Off") + (" (stale)" if policy.registry_stale else ""),
                "TPM": str(effective.tpm or "-"),
                "Target": f"{effective.target:.0%}",
                "Used TPM": str(policy.used_tpm if policy.used_tpm is not None else "-"),
            }
        )
    format_table(rows, ["Model", "Budget", "TPM", "Target", "Used TPM"])


@model.command("set", help="Update Budget settings for a model and its alternative keys.")
@click.argument("key", metavar="MODEL")
@json_option()
@click.option("--dry-run", is_flag=True, help="Preview changes without saving, with saving as the default.")
@click.option("--expected-quota-key", help="Apply the change only if this key still owns the shared quota.")
@click.option(
    "--inherit",
    type=click.Choice([name.replace("_", "-") for name in _BUDGET_OPTIONS]),
    multiple=True,
    help="Remove an override for this setting. Repeat to remove several overrides.",
)
@_budget_options
def set_model(
    key: str,
    output_format: str,
    dry_run: bool,
    expected_quota_key: str | None,
    inherit: tuple[str, ...],
    **options: object,
) -> None:
    from pydantic import ValidationError
    from valkyrie.sdk.models import BudgetPolicyUpdate

    body = {name: value for name, value in options.items() if value is not None}
    for field in inherit:
        name = field.replace("-", "_")
        if name in body and body[name] is not None:
            raise Failure(f"Cannot set and inherit {field} in the same update.")
        body[name] = None
    if not body:
        raise Failure("Choose at least one Budget setting to change.")
    try:
        update = BudgetPolicyUpdate.model_validate(body)
    except ValidationError as exc:
        raise Failure("Invalid Budget settings.", detail=str(exc)) from exc
    if not dry_run:
        if expected_quota_key is None and body != {"enabled": False}:
            expected_quota_key = call_as_login(lambda client: client.budget.show(key)).quota_key
        _display(
            call_as_login(lambda client: client.budget.update(key, update, expected_quota_key)),
            key,
            output_format,
        )
        return
    current = call_as_login(lambda client: client.budget.show(key))
    if expected_quota_key is not None and current.quota_key != expected_quota_key:
        raise Failure(f"Expected quota owner {expected_quota_key!r}, but {key!r} uses {current.quota_key!r}.")
    settings = _settings(current).model_dump()
    changes = {name: {"before": settings[name], "after": value} for name, value in body.items()}
    if not emit({"quota_members": current.quota_members, "changes": changes}, output_format):
        details(
            f"Preview Model Budget changes: {key}",
            [
                ("Quota owner", current.quota_key),
                ("Alternative keys", _alternative_keys(current)),
                *(
                    (name, f"{pair['before']} → {pair['after'] if pair['after'] is not None else 'Inherited'}")
                    for name, pair in changes.items()
                ),
            ],
        )


@model.command(help="Reset the Budget policy for a model and its alternative keys.")
@click.argument("key", metavar="MODEL")
@click.option("--expected-quota-key", help="Reset only if this key still owns the shared quota.")
@json_option()
def reset(key: str, expected_quota_key: str | None, output_format: str) -> None:
    _display(call_as_login(lambda client: client.budget.reset(key, expected_quota_key)), key, output_format)
