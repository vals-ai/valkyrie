"""Grade with several judges and average their scores."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping

from pydantic import JsonValue

from vals_grading.judge import TRAJECTORY_OUTPUT_CONTEXT_KEY, CheckJudge, UnsupportedCheckError
from vals_grading.models import GradingCase, GradingModel, GradingResult
from vals_grading.protocols import JudgeModel


class PanelResult(GradingModel):
    """Each judge's full result, and the panel's percentages: the mean of the judges' percentages."""

    test_id: str
    grading_case: GradingCase
    judges: dict[str, GradingResult]
    pass_percentage: float
    pass_percentage_with_weight: float
    low_confidence_percentage: float
    disagreements: int

    @property
    def complete(self) -> bool:
        """Whether every judge scored every check, with no check failed by a grading error."""
        return not any(check.eval_error for result in self.judges.values() for check in result.check_results)


class PanelJudge:
    """Grade each test with every judge independently, then average the judges' percentages.

    A check the judges score differently counts as a disagreement. Averaging keeps it in the score as
    partial credit instead of dropping it, as Financial Health and Harvey Labs grade with several judges.
    """

    def __init__(self, models: Mapping[str, JudgeModel]) -> None:
        if not models:
            raise ValueError("A judge panel needs at least one model.")
        self._judges = {name: CheckJudge(model) for name, model in models.items()}

    async def grade_test(self, test: GradingCase, llm_output: str, output_context: dict[str, JsonValue]) -> PanelResult:
        """Grade a candidate response with every judge and return the averaged scores.

        Every judge checks the input before any judge sends a grading request, so an input one judge can't
        grade costs nothing. An unsupported input, or cancellation, stops every judge and propagates to the
        caller.

        Checks with `labels` raise `UnsupportedCheckError` before any request. A judge that finds a check
        doesn't apply has no percentage to average yet, so how to combine those verdicts is still undefined.
        """
        labelled = [check.criteria for check in test.checks if check.labels]
        if labelled:
            raise UnsupportedCheckError(
                f"A judge panel can't grade checks with labels yet. Grade them with one CheckJudge: {labelled}"
            )
        # Caller-owned dictionaries can change while model requests are in flight, so the panel grades
        # and records its own copy.
        test = test.model_copy(deep=True)
        context = json.loads(json.dumps(output_context))
        context.pop(TRAJECTORY_OUTPUT_CONTEXT_KEY, None)
        for judge in self._judges.values():
            await judge.require_gradeable(test, llm_output, context)
        tasks = {
            name: asyncio.create_task(judge.grade_test(test, llm_output, context))
            for name, judge in self._judges.items()
        }
        try:
            await asyncio.gather(*tasks.values())
        except BaseException:
            for task in tasks.values():
                task.cancel()
            await asyncio.gather(*tasks.values(), return_exceptions=True)
            raise
        results = {name: task.result() for name, task in tasks.items()}
        count = len(results)
        verdicts = zip(*(result.check_results for result in results.values()), strict=True)
        return PanelResult(
            test_id=test.id,
            grading_case=test,
            judges=results,
            pass_percentage=sum(result.pass_percentage for result in results.values()) / count,
            pass_percentage_with_weight=sum(result.pass_percentage_with_weight for result in results.values()) / count,
            low_confidence_percentage=sum(result.low_confidence_percentage for result in results.values()) / count,
            disagreements=sum(len({check.auto_eval for check in checks}) > 1 for checks in verdicts),
        )
