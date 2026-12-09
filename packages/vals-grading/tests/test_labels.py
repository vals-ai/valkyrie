import json

import pytest
from conftest import RecordedModel
from pydantic import ValidationError

from vals_grading import Check, CheckJudge, GradingCase, GradingResult
from vals_grading.judge import LABEL_FEEDBACK_PROMPT, LABEL_REQUERY_PROMPT, _bare_label

LABELS = ("PASS", "FAIL", "NOT_APPLICABLE")


def reply(label: str, explanation: str = "because") -> str:
    return json.dumps({"explanation": explanation, "label": label})


def case(weights: tuple[float, ...] = (1,), labels: tuple[str, ...] = LABELS) -> GradingCase:
    return GradingCase(
        id="test-1",
        input_under_test="Question",
        context={},
        checks=tuple(
            Check(operator="criterion", prompt="{{criteria}}", criteria=f"Rule {i}", severity=w, labels=labels)
            for i, w in enumerate(weights)
        ),
    )


async def test_labelled_prompt_asks_for_one_of_the_labels() -> None:
    model = RecordedModel([reply("PASS", "meets it")])
    result = await CheckJudge(model).grade_test(case(), "Answer", {})
    assert model.prompts[0].endswith(
        "Start by explaining your reasoning, then give exactly one of these labels: PASS, FAIL, NOT_APPLICABLE.\n"
        'Strictly follow this JSON format:\n\n```json\n{\n    "explanation": "...",\n'
        '    "label": "PASS | FAIL | NOT_APPLICABLE"\n}\n```\n</PROMPT>'
    )
    outcome = result.check_results[0]
    assert (outcome.label, outcome.auto_eval, outcome.feedback, outcome.eval_error) == ("PASS", 1, "meets it", False)


@pytest.mark.parametrize(
    ("weights", "labels", "percentages"),
    [
        ((2, 1, 1), ("PASS", "FAIL", "NOT_APPLICABLE"), (0.5, 2 / 3, 0)),
        ((1, -1), ("PASS", "NOT_APPLICABLE"), (1, 1, 0)),
        ((1, -1), ("PASS", "FAIL"), (0.5, 0, 0)),
        ((1,), ("NOT_APPLICABLE",), (1, 0, 0)),
    ],
)
async def test_labels_other_than_pass_and_fail_leave_the_percentages(
    weights: tuple[float, ...], labels: tuple[str, ...], percentages: tuple[float, ...]
) -> None:
    result = await CheckJudge(RecordedModel([reply(label) for label in labels])).grade_test(case(weights), "Answer", {})
    assert [outcome.label for outcome in result.check_results] == list(labels)
    assert (result.pass_percentage, result.pass_percentage_with_weight, result.low_confidence_percentage) == percentages


@pytest.mark.parametrize(
    ("replies", "label"),
    [
        ([reply("not_applicable")], "NOT_APPLICABLE"),
        (["no json", "NOT_APPLICABLE"], "NOT_APPLICABLE"),
        ([reply("MAYBE"), "Label: fail."], "FAIL"),
        (['{"label": "PASS"}', "PASS"], "PASS"),
        (["no json", "PASS or FAIL", "FAIL"], "FAIL"),
        ([reply("Not Applicable")], "NOT_APPLICABLE"),
        ([reply("not-applicable")], "NOT_APPLICABLE"),
        (["no json", "Not applicable."], "NOT_APPLICABLE"),
    ],
)
async def test_unreadable_replies_fall_back_to_a_bare_label(replies: list[str | BaseException], label: str) -> None:
    model = RecordedModel(replies)
    result = await CheckJudge(model).grade_test(case(), "Answer", {})
    outcome = result.check_results[0]
    assert (outcome.label, outcome.eval_error) == (label, False)
    assert len(model.prompts) == len(replies)
    if len(replies) > 1:
        assert model.prompts[1].startswith(LABEL_FEEDBACK_PROMPT.split("{labels}")[0] + "PASS, FAIL, NOT_APPLICABLE.")
    if len(replies) > 2:
        assert model.prompts[2] == LABEL_REQUERY_PROMPT.format(
            labels="PASS, FAIL, NOT_APPLICABLE", initial_output=replies[1], initial_prompt=model.prompts[1]
        )


@pytest.mark.parametrize("last", ["maybe", "PASS or NOT_APPLICABLE", "  "])
async def test_a_judge_that_never_names_a_label_errors(last: str) -> None:
    result = await CheckJudge(RecordedModel(["no json", "no label", last])).grade_test(case(), "Answer", {})
    outcome = result.check_results[0]
    assert (outcome.label, outcome.auto_eval, outcome.eval_error) == (None, 0, True)
    assert "Judge gave none of the labels PASS, FAIL, NOT_APPLICABLE after two requests" in outcome.feedback
    assert outcome.scored
    assert (result.pass_percentage, result.low_confidence_percentage) == (0, 1)


async def test_binary_and_labelled_checks_mix_in_one_case() -> None:
    binary = Check(operator="criterion", prompt="{{criteria}}", criteria="Binary", severity=1)
    test = case((1,)).model_copy(update={"checks": (binary, case().checks[0])})
    model = RecordedModel(['{"explanation": "ok", "result": 0}', reply("NOT_APPLICABLE")])
    result = await CheckJudge(model).grade_test(test, "Answer", {})
    assert [(outcome.label, outcome.auto_eval) for outcome in result.check_results] == [
        (None, 0),
        ("NOT_APPLICABLE", 0),
    ]
    assert '"result": 1 | 0' in model.prompts[0]
    assert result.pass_percentage == 0


@pytest.mark.parametrize(
    "labels",
    [
        ("PASS",),
        ("PASS", "NOT_APPLICABLE"),
        ("PASS", "FAIL", "PASS"),
        ("PASS", "FAIL", "n/a"),
        ("PASS", "fail"),
        ("PASS", "FAIL", "FAIL_"),
        ("PASS", "FAIL", "_FAIL"),
        ("PASS", "FAIL", "NOT__APPLICABLE"),
    ],
)
def test_labels_must_include_pass_and_fail_as_uppercase_words(labels: tuple[str, ...]) -> None:
    with pytest.raises(ValidationError):
        Check(operator="criterion", prompt="p", criteria="c", severity=1, labels=labels)


def test_saved_cases_and_results_without_labels_still_load() -> None:
    saved_case = '{"id": "t", "input_under_test": "q", "context": {}, "checks": [{"operator": "o", "prompt": "p", "criteria": "c", "severity": 1}]}'
    loaded = GradingCase.model_validate_json(saved_case)
    assert loaded.checks[0].labels == ()
    saved_result = json.dumps(
        {
            "test_id": "t",
            "grading_case": json.loads(saved_case),
            "check_results": [{"operator": "o", "criteria": "c", "auto_eval": 1, "feedback": "f", "eval_error": False}],
            "pass_percentage": 1,
            "pass_percentage_with_weight": 1,
            "low_confidence_percentage": 0,
        }
    )
    result = GradingResult.model_validate_json(saved_result)
    assert result.check_results[0].label is None and result.check_results[0].scored


@pytest.mark.parametrize(
    ("replies", "label"),
    [
        ([reply("FAIL_PARTIAL")], "FAIL_PARTIAL"),
        (["no json", "fail partial"], "FAIL_PARTIAL"),
        (["no json", "FAIL"], "FAIL"),
        (["no json", "FAIL or FAIL_PARTIAL", "fail"], "FAIL"),
        ([reply("FAIL _PARTIAL")], "FAIL_PARTIAL"),
        (["no json", "FAIL-SAFE or PASS1", "FAIL"], "FAIL"),
    ],
)
async def test_a_label_inside_a_longer_label_is_not_also_named(replies: list[str | BaseException], label: str) -> None:
    labels = ("PASS", "FAIL", "FAIL_PARTIAL")
    result = await CheckJudge(RecordedModel(replies)).grade_test(case(labels=labels), "Answer", {})
    assert result.check_results[0].label == label


async def test_labels_without_not_applicable_score_like_binary() -> None:
    model = RecordedModel([reply("PASS"), reply("FAIL")])
    result = await CheckJudge(model).grade_test(case((2, 1), labels=("PASS", "FAIL")), "Answer", {})
    assert (result.pass_percentage, result.pass_percentage_with_weight) == (0.5, 2 / 3)


async def test_saved_json_leaves_out_unused_label_fields() -> None:
    binary = Check(operator="o", prompt="{{criteria}}", criteria="c", severity=1)
    test = case().model_copy(update={"checks": (binary, case().checks[0])})
    result = await CheckJudge(RecordedModel(['{"explanation": "ok", "result": 1}', reply("PASS")])).grade_test(
        test, "Answer", {}
    )
    saved = json.loads(result.model_dump_json())
    assert "labels" not in saved["grading_case"]["checks"][0] and "label" not in saved["check_results"][0]
    assert saved["grading_case"]["checks"][1]["labels"] == list(LABELS) and saved["check_results"][1]["label"] == "PASS"
    assert GradingResult.model_validate_json(result.model_dump_json()) == result


@pytest.mark.parametrize(
    ("text", "labels", "named"),
    [
        ("PARTIAL FAIL PARTIAL", ("PASS", "FAIL", "FAIL_PARTIAL", "PARTIAL_FAIL"), None),
        ("PASS PASS", LABELS, "PASS"),
        ("PASS-THROUGH", LABELS, None),
        ("PASSÉ", LABELS, None),
        ("It does not apply; it's applicable", LABELS, None),
    ],
)
def test_bare_labels_must_be_whole_and_unambiguous(text: str, labels: tuple[str, ...], named: str | None) -> None:
    assert _bare_label(text, labels) == named
