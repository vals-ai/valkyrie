import asyncio

import pytest
from conftest import RecordedModel
from pydantic import JsonValue

from vals_grading import Check, GradingCase, PanelJudge, PanelResult, UnsupportedCheckError
from vals_grading.judge import CHUNK_TOKENS

PASS = '{"explanation":"meets it","result":1}'
FAIL = '{"explanation":"misses it","result":0}'


def case(weights: tuple[float, ...] = (1,), prompt: str = "{{criteria}}") -> GradingCase:
    return GradingCase(
        id="test-1",
        input_under_test="Question",
        context={},
        checks=tuple(
            Check(operator="criterion", prompt=prompt, criteria=f"Rule {i}", severity=w) for i, w in enumerate(weights)
        ),
    )


async def test_two_judges_that_disagree_average_to_half() -> None:
    first, second = RecordedModel([PASS]), RecordedModel([FAIL])
    result = await PanelJudge({"first": first, "second": second}).grade_test(case(), "Answer", {})
    assert (result.pass_percentage, result.pass_percentage_with_weight, result.disagreements) == (0.5, 0.5, 1)
    assert [result.judges[name].pass_percentage for name in ("first", "second")] == [1, 0]
    assert first.prompts == second.prompts
    assert result.test_id == "test-1" and result.complete


async def test_weighted_scores_average_across_three_judges() -> None:
    models = {
        "a": RecordedModel([PASS, PASS, FAIL]),
        "b": RecordedModel([PASS, FAIL, FAIL]),
        "c": RecordedModel([PASS, PASS, PASS]),
    }
    result = await PanelJudge(models).grade_test(case((2, 1, 1)), "Answer", {})
    assert [result.judges[name].pass_percentage_with_weight for name in models] == [0.75, 0.5, 1]
    assert result.pass_percentage_with_weight == pytest.approx(0.75)
    assert result.pass_percentage == pytest.approx(2 / 3)
    assert result.disagreements == 2


async def test_judges_that_agree_have_no_disagreements() -> None:
    models = {"a": RecordedModel([PASS, FAIL]), "b": RecordedModel([PASS, FAIL])}
    result = await PanelJudge(models).grade_test(case((1, 1)), "Answer", {})
    assert (result.pass_percentage, result.disagreements) == (0.5, 0)


async def test_a_judge_error_leaves_the_panel_incomplete() -> None:
    models = {"a": RecordedModel([PASS]), "b": RecordedModel([RuntimeError("provider down")])}
    result = await PanelJudge(models).grade_test(case(), "Answer", {})
    assert result.judges["b"].check_results[0].eval_error
    assert not result.complete
    assert (result.pass_percentage, result.low_confidence_percentage, result.disagreements) == (0.5, 0.5, 1)


async def test_panel_results_round_trip() -> None:
    result = await PanelJudge({"a": RecordedModel([PASS])}).grade_test(case(), "Answer", {})
    dumped = result.model_dump()
    assert "complete" not in dumped
    assert PanelResult.model_validate_json(result.model_dump_json()) == result


def test_a_panel_needs_a_judge() -> None:
    with pytest.raises(ValueError, match="at least one model"):
        PanelJudge({})


async def test_unsupported_input_raises_without_querying() -> None:
    models = {"a": RecordedModel([]), "b": RecordedModel([])}
    with pytest.raises(UnsupportedCheckError):
        await PanelJudge(models).grade_test(case(prompt="{{files}}"), "Answer", {})
    assert models["a"].prompts == models["b"].prompts == []


class BlockingModel(RecordedModel):
    def __init__(self) -> None:
        super().__init__([])
        self.started = asyncio.Event()
        self.cancelled = False

    async def generate(self, prompt: str, system: str = "") -> str:
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        raise AssertionError("unreachable")


async def test_cancelling_the_panel_cancels_every_judge() -> None:
    models = {"a": BlockingModel(), "b": BlockingModel()}
    task = asyncio.create_task(PanelJudge(models).grade_test(case(), "Answer", {}))
    await asyncio.gather(*(model.started.wait() for model in models.values()))
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert all(model.cancelled for model in models.values())


class TokenCounts(RecordedModel):
    def __init__(self, counts: list[int]) -> None:
        super().__init__([])
        self.counts = iter(counts)

    async def count_tokens(self, text: str) -> int:
        return next(self.counts)


def large_context_case() -> GradingCase:
    return case(prompt="{{context.input}}").model_copy(update={"context": {"f": "x"}})


async def test_an_input_one_judge_cant_grade_raises_before_any_request() -> None:
    blocked, other = TokenCounts([CHUNK_TOKENS + 1]), BlockingModel()
    async with asyncio.timeout(5):
        with pytest.raises(UnsupportedCheckError):
            await PanelJudge({"a": blocked, "b": other}).grade_test(large_context_case(), "Answer", {})
    assert blocked.prompts == [] and not other.started.is_set()


async def test_a_judge_that_raises_while_grading_cancels_the_rest() -> None:
    failing, running = TokenCounts([1, CHUNK_TOKENS + 1]), BlockingModel()
    task = asyncio.create_task(PanelJudge({"a": failing, "b": running}).grade_test(large_context_case(), "Answer", {}))
    async with asyncio.timeout(5):
        with pytest.raises(UnsupportedCheckError):
            await task
    assert running.cancelled


class MutatingModel(RecordedModel):
    def __init__(self, test: GradingCase, output_context: dict[str, JsonValue]) -> None:
        super().__init__([PASS])
        self.test, self.output_context = test, output_context

    async def generate(self, prompt: str, system: str = "") -> str:
        self.test.context["state"] = "changed"
        self.output_context["status"] = "changed"
        return await super().generate(prompt, system)


async def test_the_panel_records_the_inputs_it_graded() -> None:
    test = case(prompt="{{context.input}} {{context.output}}").model_copy(update={"context": {"state": "CA"}})
    output_context: dict[str, JsonValue] = {"status": "done"}
    model = MutatingModel(test, output_context)
    result = await PanelJudge({"a": model}).grade_test(test, "Answer", output_context)
    assert result.grading_case.context == {"state": "CA"}
    assert result.judges["a"].grading_case == result.grading_case
    assert "changed" not in model.prompts[0]


@pytest.mark.parametrize(
    "verdicts",
    [("PASS", "NOT_APPLICABLE"), ("FAIL", "NOT_APPLICABLE"), ("NOT_APPLICABLE", "NOT_APPLICABLE")],
)
async def test_checks_with_labels_are_rejected_before_any_judge_is_asked(verdicts: tuple[str, str]) -> None:
    replies = [f'{{"explanation":"x","label":"{label}"}}' for label in verdicts]
    models = {"a": RecordedModel([replies[0]]), "b": RecordedModel([replies[1]])}
    labelled = Check(
        operator="criterion",
        prompt="{{criteria}}",
        criteria="Applies",
        severity=1,
        labels=("PASS", "FAIL", "NOT_APPLICABLE"),
    )
    test = case((1,)).model_copy(update={"checks": (*case((1,)).checks, labelled)})

    with pytest.raises(UnsupportedCheckError, match=r"can't grade checks with labels yet.*\['Applies'\]"):
        await PanelJudge(models).grade_test(test, "Answer", {})

    assert models["a"].prompts == models["b"].prompts == []
