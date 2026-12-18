import json
from datetime import datetime, timezone

import httpx
import pytest
from click.testing import CliRunner, Result

from tests.unit.cli.conftest import MockTracker, _install_tracker
from valkyrie.cli.main import cli
from valkyrie.sdk import LoginSession
from valkyrie.sdk.models import BudgetModelPolicyDetail, BudgetPolicySettings


class MockBudgetTracker(MockTracker):
    path = "/budget/models/alias"

    def reply_policy(self, method: str = "GET", **updates: object) -> None:
        defaults = BudgetPolicySettings(
            enabled=False,
            tpm=None,
            count_cache_reads=None,
            target=0.7,
            estimator="trained",
        )
        policy = BudgetModelPolicyDetail(
            model_key="alias",
            quota_key="owner",
            quota_members=["owner", "alias"],
            pending_quota_changes={},
            registry_observed_at=datetime(2026, 7, 27, 12, tzinfo=timezone.utc),
            registry_policy_invalid=False,
            gateway=None,
            used_tpm=None,
            overrides={},
            defaults=defaults,
            effective=defaults.model_copy(update={"target": 0.8}),
            running_tasks=0,
            held_tasks=0,
        )
        self.reply(method, self.path, httpx.Response(200, json=policy.model_dump(mode="json") | updates))


@pytest.fixture
def budget_tracker(monkeypatch: pytest.MonkeyPatch) -> MockBudgetTracker:
    LoginSession(
        tracker_url="https://tracker.test",
        project_id="project",
        refresh_url="https://login.test/refresh",
        access_token="user-login",
        expires_at=253402300799,
    ).save()

    return _install_tracker(monkeypatch, MockBudgetTracker())


def _invoke(cli_runner: CliRunner, *arguments: str) -> Result:
    return cli_runner.invoke(cli, ["budget", "model", *arguments])


@pytest.mark.description("Budget rejects invalid numeric settings before sending a request.")
@pytest.mark.parametrize(
    ("option", "value", "error"),
    [("--pacing-share", "0", None), ("--target", "nan", "Enter a finite number.")],
    ids=["exclusive-zero", "nonfinite"],
)
def test_budget_rejects_invalid_number(
    cli_runner: CliRunner, budget_tracker: MockBudgetTracker, option: str, value: str, error: str | None
) -> None:
    result = _invoke(cli_runner, "set", "alias", option, value)

    assert result.exit_code == 2
    assert f"Invalid value for '{option}'" in result.output
    if error is not None:
        assert error in result.output
    assert not budget_tracker.requests


@pytest.mark.description("Budget shows stale registry status and pending owner changes for a shared quota.")
def test_budget_show_warns_about_registry(cli_runner: CliRunner, budget_tracker: MockBudgetTracker) -> None:
    budget_tracker.reply_policy(
        registry_stale=True,
        registry_policy_invalid=True,
        pending_quota_changes={"alias": "new-owner"},
    )

    result = _invoke(cli_runner, "show", "alias")

    assert result.exit_code == 0, result.output
    output = " ".join(result.output.split())
    assert "Alternative keys alias" in output
    assert "Registry policy Invalid" in output
    assert "Queued tasks waiting for Budget" in output
    assert "Stale registry observed at" in output
    assert "Pending quota changes alias → new-owner" in output


@pytest.mark.description("Budget reports the configured estimator's availability and the measured peak miss rate.")
def test_budget_show_reports_estimator_health(cli_runner: CliRunner, budget_tracker: MockBudgetTracker) -> None:
    budget_tracker.reply_policy(
        estimator_available=False,
        estimator_scores=[{"estimator": "sample-v2", "scored_attempts": 4, "miss_rate": 0.25}],
    )

    result = _invoke(cli_runner, "show", "alias")

    assert result.exit_code == 0, result.output
    output = " ".join(result.output.split())
    assert "Configured estimator available No" in output
    assert "Peak miss rate (sample-v2) 25.0% of 4 attempts" in output


@pytest.mark.description("A Budget dry run shows changes for the shared quota without writing.")
def test_budget_previews_changes_without_writing(cli_runner: CliRunner, budget_tracker: MockBudgetTracker) -> None:
    budget_tracker.reply_policy()
    budget_tracker.reply_policy("PATCH")

    result = _invoke(
        cli_runner,
        "set",
        "alias",
        "--estimator",
        "sample-v2",
        "--target",
        "0.9",
        "--pacing-share",
        "0.25",
        "--dry-run",
        "--json",
    )

    assert not budget_tracker.requested("PATCH", budget_tracker.path)
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["quota_members"] == ["owner", "alias"]
    assert payload["changes"] == {
        "estimator": {"before": "trained", "after": "sample-v2"},
        "target": {"before": 0.8, "after": 0.9},
        "pacing_share": {"before": 0.5, "after": 0.25},
    }


@pytest.mark.description("A Budget update uses the saved login and pins the owner while clearing inherited overrides.")
def test_budget_update_pins_owner_and_inherits(cli_runner: CliRunner, budget_tracker: MockBudgetTracker) -> None:
    budget_tracker.reply_policy()
    budget_tracker.reply_policy("PATCH")

    result = _invoke(cli_runner, "set", "alias", "--enabled", "--inherit", "target", "--json")

    assert result.exit_code == 0, result.output
    (request,) = budget_tracker.requested("PATCH", budget_tracker.path)
    assert request.headers.get("Authorization") == "Bearer user-login"
    assert request.url.params["expected_quota_key"] == "owner"
    assert json.loads(request.content) == {"enabled": True, "target": None}


@pytest.mark.description("Budget rejects an update that sets and inherits the same setting without contacting Tracker.")
def test_budget_rejects_conflicting_edits(cli_runner: CliRunner, budget_tracker: MockBudgetTracker) -> None:
    result = _invoke(cli_runner, "set", "alias", "--inherit", "target", "--target", "0.9")

    assert not budget_tracker.requests
    assert result.exit_code != 0
    assert "Cannot set and inherit target" in result.output


@pytest.mark.description("Disabling Budget still succeeds when the current policy cannot be read.")
def test_budget_disables_without_reading_policy(cli_runner: CliRunner, budget_tracker: MockBudgetTracker) -> None:
    budget_tracker.reply("GET", budget_tracker.path, httpx.Response(503, json={"detail": "Registry unavailable"}))
    budget_tracker.reply_policy("PATCH")

    result = _invoke(cli_runner, "set", "alias", "--disabled")

    assert result.exit_code == 0, result.output
    assert not budget_tracker.requested("GET", budget_tracker.path)
    (request,) = budget_tracker.requested("PATCH", budget_tracker.path)
    assert json.loads(request.content) == {"enabled": False}


@pytest.mark.description("A pinned Budget preview refuses to describe changes for a different quota owner.")
def test_budget_preview_rejects_changed_owner(cli_runner: CliRunner, budget_tracker: MockBudgetTracker) -> None:
    budget_tracker.reply_policy(quota_key="new", quota_members=["new", "alias"])

    result = _invoke(cli_runner, "set", "alias", "--target", "0.9", "--dry-run", "--expected-quota-key", "old")

    assert result.exit_code != 0
    assert "Expected quota owner 'old', but 'alias' uses 'new'." in result.output
    assert not budget_tracker.requested("PATCH", budget_tracker.path)


@pytest.mark.description("Resetting Budget sends the expected quota owner with the delete request.")
def test_budget_reset_pins_owner(cli_runner: CliRunner, budget_tracker: MockBudgetTracker) -> None:
    budget_tracker.reply_policy("DELETE")

    result = _invoke(cli_runner, "reset", "alias", "--expected-quota-key", "owner")

    assert result.exit_code == 0, result.output
    (request,) = budget_tracker.requested("DELETE", budget_tracker.path)
    assert request.url.params.get("expected_quota_key") == "owner"
