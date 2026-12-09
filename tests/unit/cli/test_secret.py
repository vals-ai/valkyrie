import io
import json
from collections.abc import Callable

import httpx
import pytest
from click.testing import CliRunner, Result

import valkyrie.cli.secret as secret_cli
from valkyrie.cli.main import cli

from tests.unit.cli.conftest import MockTracker

_REFERENCE = "valkyrie/tenants/00000000-0000-0000-0000-000000000001/daytona"
_ENTRY = {"name": "daytona", "reference": _REFERENCE}


@pytest.fixture
def invoke(tracker: MockTracker) -> Callable[..., Result]:
    def run(*arguments: str, input: str | None = None) -> Result:
        tracker.reply("PUT", "/secrets/daytona", httpx.Response(200, json=_ENTRY))
        tracker.reply("PUT", "/secrets/openai-key", httpx.Response(200, json=_ENTRY))
        tracker.reply("DELETE", "/secrets/daytona", httpx.Response(200, json=_ENTRY))
        tracker.reply("GET", "/secrets", httpx.Response(200, json={"secrets": [_ENTRY]}))
        return CliRunner().invoke(cli, ["secret", *arguments], input=input)

    return run


@pytest.fixture
def requests(tracker: MockTracker) -> list[httpx.Request]:
    return tracker.requests


@pytest.mark.description(
    "`secret set` sends the trimmed value in the body only and prints the reference, not the value."
)
@pytest.mark.parametrize("stdin", ['{"api_key": "s3cret"}\n', '  {"api_key": "s3cret"}\r\n\n'])
def test_set_sends_the_trimmed_value_only_in_the_body(
    invoke: Callable[..., Result], requests: list[httpx.Request], stdin: str
) -> None:
    result = invoke("set", "daytona", input=stdin)

    assert result.exit_code == 0, result.output
    (request,) = requests
    assert (request.method, request.url.path) == ("PUT", "/secrets/daytona")
    assert json.loads(request.content) == {"value": '{"api_key": "s3cret"}'}
    assert "s3cret" not in str(request.url)
    assert "s3cret" not in result.output
    assert _REFERENCE in result.output


@pytest.mark.description("On a terminal, `secret set` reads the value from a hidden prompt and never echoes it.")
def test_set_reads_a_hidden_prompt_on_a_terminal(
    invoke: Callable[..., Result], requests: list[httpx.Request], monkeypatch: pytest.MonkeyPatch
) -> None:
    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr(secret_cli.click, "get_text_stream", lambda _name: Terminal())

    result = invoke("set", "openai-key", input="tok-123\n")

    assert result.exit_code == 0, result.output
    assert json.loads(requests[0].content) == {"value": "tok-123"}
    assert "tok-123" not in result.output


@pytest.mark.description("`secret set` with an empty value or bad name exits nonzero and sends nothing.")
@pytest.mark.parametrize(("name", "stdin"), [("daytona", " \n"), ("..", "value"), ("a/b", "value")])
def test_set_rejects_empty_values_and_bad_names_without_a_request(
    invoke: Callable[..., Result], requests: list[httpx.Request], name: str, stdin: str
) -> None:
    result = invoke("set", name, input=stdin)

    assert result.exit_code != 0
    assert requests == []


@pytest.mark.description("`secret list` prints each secret's name and store reference.")
@pytest.mark.parametrize("output_format", ["text", "json"])
def test_list_shows_names_and_references(invoke: Callable[..., Result], output_format: str) -> None:
    result = invoke("list", *([] if output_format == "text" else [f"--{output_format}"]))

    assert result.exit_code == 0, result.output
    if output_format == "json":
        assert json.loads(result.output) == {
            "secrets": [{**_ENTRY, "created_at": None, "updated_at": None, "created_by": None}]
        }
    else:
        assert "daytona" in result.output and _REFERENCE in result.output


@pytest.mark.description("`secret remove` sends the DELETE only after the user confirms.")
@pytest.mark.parametrize(
    ("arguments", "answer", "deleted"), [(["-y"], None, True), ([], "y\n", True), ([], "n\n", False)]
)
def test_remove_asks_before_deleting(
    invoke: Callable[..., Result],
    requests: list[httpx.Request],
    arguments: list[str],
    answer: str | None,
    deleted: bool,
) -> None:
    result = invoke("remove", "daytona", *arguments, input=answer)

    assert result.exit_code == 0, result.output
    assert [(request.method, request.url.path) for request in requests] == (
        [("DELETE", "/secrets/daytona")] if deleted else []
    )
