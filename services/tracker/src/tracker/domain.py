from collections.abc import Mapping
from enum import Enum


class BudgetWaitReason(str, Enum):
    PENDING = "pending"
    UNREACHABLE = "unreachable"
    MISCONFIGURED = "misconfigured"
    QUOTA = "quota"
    HISTORY = "history"

    @property
    def label(self) -> str:
        return _BUDGET_WAIT_LABELS[self]


_BUDGET_WAIT_LABELS = {
    BudgetWaitReason.PENDING: "waiting for Model Budget admission",
    BudgetWaitReason.UNREACHABLE: "model budget unreachable",
    BudgetWaitReason.MISCONFIGURED: "model budget misconfigured",
    BudgetWaitReason.QUOTA: "waiting for room on the quota",
    BudgetWaitReason.HISTORY: "no eligible benchmark history before this attempt",
}


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    BUILDING = "BUILDING"
    IN_PROGRESS = "IN_PROGRESS"
    EVALUATING = "EVALUATING"
    STOPPED = "STOPPED"
    FINISHED = "FINISHED"
    ERROR = "ERROR"


RUNNABLE_TASK_STATUSES = (TaskStatus.PENDING, TaskStatus.BUILDING, TaskStatus.IN_PROGRESS, TaskStatus.EVALUATING)


def budget_wait_label(status: TaskStatus, code: str | None) -> str | None:
    if code is None or status not in (TaskStatus.PENDING, TaskStatus.BUILDING):
        return None
    return BudgetWaitReason(code).label


def count_finished_tasks(counts: Mapping[TaskStatus, int]) -> int:
    return sum(counts.get(status, 0) for status in (TaskStatus.FINISHED, TaskStatus.ERROR, TaskStatus.STOPPED))


class BenchmarkStatus(str, Enum):
    IN_PROGRESS = "IN_PROGRESS"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"
    FINISHED = "FINISHED"
    ERROR = "ERROR"


class SpendType(str, Enum):
    DEVELOPMENT = "development"
    INTERNAL = "internal"
    CUSTOMER = "customer"


class ExecutorReleaseStatus(str, Enum):
    CANDIDATE = "CANDIDATE"
    ACTIVE = "ACTIVE"
    DRAINING = "DRAINING"
    RETIRED = "RETIRED"


class ExecutorDispatchKind(str, Enum):
    START = "START"
    RETRY = "RETRY"
    RESUME = "RESUME"


class DocentReadingStatus(str, Enum):
    IDLE = "IDLE"
    RUNNING = "RUNNING"
    ERROR = "ERROR"
    DONE = "DONE"


class DatasetUploadStatus(str, Enum):
    UPLOADING = "UPLOADING"
    QUEUED = "QUEUED"
    VALIDATING = "VALIDATING"
    READY = "READY"
    PUBLISH_QUEUED = "PUBLISH_QUEUED"
    PUBLISHING = "PUBLISHING"
    SUCCEEDED = "SUCCEEDED"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


class AgentCausedExitReason(str, Enum):
    TIMEOUT = "TIMEOUT"
    OS_KILLED = "OS_KILLED"


class FailureCategory(str, Enum):
    INFRASTRUCTURE = "infrastructure"
    BENCHMARK_SERVICE = "benchmark_service"
    DATASET = "dataset"
    AGENT = "agent"
    CANCELLED = "cancelled"
    UNKNOWN = "unknown"


FailureCategory.__doc__ = "Coarse classification of a task or run failure, decided where the failure is caught."


class FailurePhase(str, Enum):
    ADMISSION = "admission"
    SANDBOX = "sandbox"
    SETUP = "setup"
    AGENT = "agent"
    EVALUATION = "evaluation"


class SandboxResource(str, Enum):
    CPU = "cpu"
    MEMORY = "memory"
    DISK = "disk"
    GPU = "gpu"


class RetryMode(str, Enum):
    AUTO = "auto"
    FROM_SCRATCH = "from_scratch"


SANDBOX_REJECTED_CAUSE = "sandbox_rejected"
ACCOUNT_REJECTION_SOURCE = "account"


def failure_cause_key(error_type: str | None, cause_code: str | None) -> str:
    return f"{error_type or ''}:{cause_code or ''}"
