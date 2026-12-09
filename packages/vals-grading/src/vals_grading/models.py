"""Local grading inputs and results."""

import re

from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator

PASS_LABEL = "PASS"
FAIL_LABEL = "FAIL"
SCORED_LABELS = frozenset({PASS_LABEL, FAIL_LABEL})
_LABEL_PATTERN = re.compile(r"[A-Z]+(?:_[A-Z]+)*")


class GradingModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


class Check(GradingModel):
    """One criterion with its complete judge prompt.

    With no `labels` the check is binary, as on the platform: the judge answers 1 or 0. With `labels`,
    the judge answers one of them. `PASS` and `FAIL` must be among them, and any other label, such as
    `NOT_APPLICABLE`, leaves the check out of the percentages.
    """

    operator: str
    prompt: str
    criteria: str
    severity: float
    # Left out of saved JSON when empty, so a case without labels still loads in earlier versions.
    labels: tuple[str, ...] = Field(default=(), exclude_if=lambda labels: not labels)

    @field_validator("labels")
    @classmethod
    def _valid_labels(cls, labels: tuple[str, ...]) -> tuple[str, ...]:
        if not labels:
            return labels
        if len(set(labels)) != len(labels):
            raise ValueError(f"labels repeat a value: {labels}")
        bad = [label for label in labels if not _LABEL_PATTERN.fullmatch(label)]
        if bad:
            raise ValueError(f"labels must be uppercase words joined by underscores: {bad}")
        if not SCORED_LABELS <= set(labels):
            raise ValueError(f"labels must include {PASS_LABEL} and {FAIL_LABEL}: {labels}")
        return labels


class GradingCase(GradingModel):
    """Saved inputs needed to grade one candidate response."""

    id: str
    input_under_test: str
    context: dict[str, JsonValue]
    checks: tuple[Check, ...]


class CheckResult(GradingModel):
    operator: str
    criteria: str
    auto_eval: int
    feedback: str
    eval_error: bool
    label: str | None = Field(default=None, exclude_if=lambda label: label is None)

    @property
    def scored(self) -> bool:
        """Whether the check counts toward the percentages: binary, errored, `PASS` or `FAIL`."""
        return self.label is None or self.label in SCORED_LABELS

    @property
    def eval_cont(self) -> float:
        """Platform confidence value when confidence evaluation is disabled."""
        return 0 if self.eval_error else 0.5


class GradingResult(GradingModel):
    test_id: str
    grading_case: GradingCase
    check_results: tuple[CheckResult, ...]
    pass_percentage: float
    pass_percentage_with_weight: float
    low_confidence_percentage: float

    @property
    def complete(self) -> bool:
        """Whether no check failed with a grading error (`eval_error`). A test with no checks is complete.

        The percentages count an errored check as a failure, as the platform does. A caller that must not
        score grading errors reads this and leaves the test ungraded instead.
        """
        return not any(check.eval_error for check in self.check_results)
