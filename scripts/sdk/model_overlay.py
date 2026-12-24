from typing import Any, NotRequired, TypedDict


class ModelOverlay(TypedDict):
    module: str
    doc: NotRequired[str]
    schema: NotRequired[str]
    aliases: NotRequired[tuple[str, ...]]
    referenced: NotRequired[bool]
    parent: NotRequired[str]
    base: NotRequired[str]
    config: NotRequired[dict[str, str]]
    drop: NotRequired[tuple[str, ...]]
    optional: NotRequired[tuple[str, ...]]
    fields: NotRequired[dict[str, dict[str, Any]]]


REQUEST = "pydantic.BaseModel"
DATETIME: dict[str, Any] = {"format": "date-time", "x-python-type": "valkyrie.sdk.models._base.UTCDateTime"}
FINITE_NON_NEGATIVE: dict[str, Any] = {"minimum": 0, "x-python-type": "pydantic.FiniteFloat"}

MODELS: dict[str, ModelOverlay] = {
    "BudgetGatewayPolicy": {"module": "budget"},
    "BudgetPolicySettings": {"module": "budget"},
    "BudgetPolicyUpdate": {
        "module": "budget",
        "base": REQUEST,
        "config": {"extra": "'forbid'"},
        "fields": {"tpm": {"maximum": 2**63 - 1}},
    },
    "BudgetEstimatorScore": {"module": "budget"},
    "BudgetModelPolicy": {"module": "budget", "fields": {"estimator_scores": {"default": []}}},
    "BudgetModelPolicyDetail": {"module": "budget", "parent": "BudgetModelPolicy"},
    "AccessKeyResponse": {
        "module": "account",
        "doc": "A new access key; Tracker returns `key` only when it creates the key.",
        "fields": {"key": {"x-repr": False}},
    },
    "IdentityResponse": {
        "module": "account",
        "doc": "The organization and user behind a request's credential.",
        "fields": {"credential": {"x-enum-field-as-literal": True}},
        "drop": ("own_model_keys",),
    },
    "InviteResponse": {"module": "account", "doc": "An invitation to the current organization."},
    "MemberEntry": {
        "module": "account",
        "doc": "A member of the current organization, or someone it invited.",
        "fields": {"status": {"x-enum-field-as-literal": True}},
    },
    "MembersResponse": {"module": "account", "doc": "The current organization's members and pending invitations."},
    "OrganizationEntry": {
        "module": "account",
        "doc": "One organization your login belongs to; `current` marks the one requests act for.",
    },
    "OrganizationResponse": {"module": "account", "doc": "A created organization."},
    "OrganizationsResponse": {
        "module": "account",
        "doc": "Your login's email, its organizations, and the organizations that invited it.",
        "drop": ("usage_token",),
    },
    "AgentReleaseSelection": {
        "module": "agents",
        "doc": "A saved agent version and its configuration.",
        "fields": {"prescribed_configuration": {"default": {}}, "overrides": {"default": {}}},
        "base": REQUEST,
        "config": {"extra": '"forbid"', "frozen": "True"},
    },
    "AgentExecutionAttempt": {
        "module": "runs",
        "doc": "The agent version and configuration used for one execution attempt.",
        "fields": {"successor_dispatch_ids": {"default": []}},
        "base": REQUEST,
    },
    "AgentContractRequest": {
        "module": "agents",
        "schema": "AgentContractRequest-Input",
        "aliases": ("AgentContractRequest-Output",),
        "doc": "Agent definition submitted when starting a run.",
        "base": "valkyrie.sdk.models._validation.AgentContractRequestBase",
    },
    "AgentDownloadURLResponse": {"module": "agents", "doc": "Temporary URL for downloading an uploaded agent archive."},
    "AgentEntry": {"module": "agents", "doc": "One uploaded agent visible to the configured tenant."},
    "AgentTurns": {"module": "agents", "base": REQUEST},
    "AgentsResponse": {"module": "agents", "doc": "Uploaded agents visible to the configured tenant."},
    "OutputArtifact": {
        "module": "agents",
        "schema": "OutputArtifact-Input",
        "aliases": ("OutputArtifact-Output",),
        "doc": "One artifact copied from a sandbox after an agent run.",
        "base": "valkyrie.sdk.models._validation.OutputArtifactBase",
    },
    "RunArtifactDownloadResponse": {"module": "artifacts", "doc": "A temporary URL for a single run artifact."},
    "RunArtifactEntry": {"module": "artifacts", "doc": "An object stored beneath one run's artifact directory."},
    "RunArtifactsResponse": {"module": "artifacts", "doc": "One page of run artifacts."},
    "BenchmarkStatusEntry": {
        "module": "benchmarks",
        "doc": "Lightweight status and task counts for one run.",
        "fields": {"task_state_counts": {"default": {}}, "finished_at": {**DATETIME}},
    },
    "BenchmarkStatusResponse": {"module": "benchmarks", "doc": "Status entries returned for a group of runs."},
    "SingleBenchmarkResponse": {
        "module": "benchmarks",
        "doc": "Hosted run detail used by benchmark inspection views.",
        "fields": {"task_state_counts": {"default": {}}, "started_at": {**DATETIME}, "finished_at": {**DATETIME}},
    },
    "SingleTaskResponse": {
        "module": "benchmarks",
        "doc": "Detailed state and evaluation output for one task.",
        "fields": {"started_at": {**DATETIME}, "finished_at": {**DATETIME}, "last_log_at": {**DATETIME}},
    },
    "TaskArtifactsResponse": {"module": "benchmarks", "doc": "Temporary artifact and log links for one task."},
    "TaskBreakdown": {"module": "benchmarks", "doc": "Per-task runtime and generation accounting metadata."},
    "TaskSummary": {
        "module": "benchmarks",
        "doc": "Summary information for one task in a paginated run.",
        "fields": {"started_at": {**DATETIME}, "finished_at": {**DATETIME}, "last_log_at": {**DATETIME}},
    },
    "TasksResponse": {
        "module": "benchmarks",
        "doc": "Paginated task summaries for one run.",
        "fields": {"issue_counts": {"default": {}}},
    },
    "TaskErrorEvent": {
        "module": "benchmarks",
        "doc": "One task failure and whether Valkyrie scheduled an automatic retry.",
        "fields": {"created_at": {**DATETIME}},
    },
    "RunErrorHistoryPage": {
        "module": "benchmarks",
        "doc": "One page of task failures for a run, oldest first. `next_offset` is `None` on the last page.",
    },
    "AWSResources": {
        "module": "config",
        "config": {"frozen": "True"},
        "base": REQUEST,
        "fields": {"log_group": {"minLength": 1}},
    },
    "LocalResources": {
        "module": "config",
        "config": {"frozen": "True"},
        "base": "valkyrie.sdk.models._validation.LocalResourcesBase",
    },
    "ProjectCostRow": {
        "module": "costs",
        "doc": "Spend in one month for one cost type, vendor and project, with the number of runs that incurred it.",
    },
    "ProjectRun": {
        "module": "costs",
        "doc": "One run that incurred spend in the window, with the project it ran in.",
        "fields": {"started_at": {**DATETIME}},
    },
    "CostsByProjectResponse": {
        "module": "costs",
        "doc": "Spend grouped by month, cost type, vendor and project over a time window, with the runs behind it.",
        "fields": {"start": {**DATETIME}, "end": {**DATETIME}},
    },
    "UsageTokenResponse": {
        "module": "usage",
        "doc": "A read token for the current organization's Usage API data, and when it expires.",
        "fields": {"token": {"x-repr": False}, "expires_at": {**DATETIME}},
    },
    "MonthModelCost": {
        "module": "costs",
        "doc": "A project's model spend in one UTC month.",
    },
    "ProjectModelCosts": {
        "module": "costs",
        "doc": "A project's model spend per UTC month, with its key's spend on no project's run.",
        "fields": {"start": {**DATETIME}, "end": {**DATETIME}, "through": {**DATETIME}},
    },
    "RunResourceCost": {
        "module": "costs",
        "doc": "A run's spend of one cost type with one provider, resource and unit, with the summed quantity.",
    },
    "RunCosts": {
        "module": "costs",
        "doc": "A run's spend in total, per cost type and per resource.",
        "fields": {"model_through": {**DATETIME}},
    },
    "DatasetTaskResponse": {
        "module": "datasets",
        "doc": "One task of a dataset version, with the digest of its files and the size of its archive.",
    },
    "ResourceResponse": {
        "module": "datasets",
        "doc": "What a benchmark and a dataset have in common.",
        "schema": "BenchmarkDefinitionResponse",
        "referenced": False,
        "fields": {"created_at": {**DATETIME}, "updated_at": {**DATETIME}, "archived_at": {**DATETIME}},
        "drop": ("dataset_count",),
    },
    "BenchmarkDefinitionResponse": {
        "module": "datasets",
        "doc": "One saved benchmark.",
        "parent": "ResourceResponse",
        "fields": {"created_at": {**DATETIME}, "updated_at": {**DATETIME}, "archived_at": {**DATETIME}},
        "drop": ("dataset_count",),
    },
    "BenchmarkDefinitionsResponse": {"module": "datasets", "doc": "The organization's active benchmarks, by name."},
    "DatasetResponse": {
        "module": "datasets",
        "doc": "One saved dataset and the name of the benchmark it belongs to.",
        "parent": "ResourceResponse",
        "optional": ("id",),
        "fields": {
            "created_at": {**DATETIME},
            "updated_at": {**DATETIME},
            "archived_at": {**DATETIME},
            "id": {"replace": {"anyOf": [{"type": "string", "format": "uuid"}, {"type": "null"}], "default": None}},
        },
        "drop": ("newest_version",),
    },
    "DatasetTaskDownloadResponse": {
        "module": "datasets",
        "doc": "A task and a temporary URL to download its archive.",
        "parent": "DatasetTaskResponse",
    },
    "DatasetVersionResponse": {
        "module": "datasets",
        "doc": "One version of a dataset: a numbered revision holding exactly the tasks it was published with.",
        "fields": {"created_at": {**DATETIME}},
    },
    "DatasetTasksPage": {
        "module": "datasets",
        "doc": "One page of a dataset version's tasks in task ID order, and the cursor of the next page if any.",
    },
    "DatasetVersionDetailResponse": {
        "module": "datasets",
        "doc": "A dataset version with the digest of its metric script and the dataset.toml it was published with, if any.",
        "parent": "DatasetVersionResponse",
    },
    "DatasetVersionsResponse": {"module": "datasets", "doc": "A dataset's versions, newest first."},
    "BlobResponse": {
        "module": "datasets",
        "doc": "A task archive the dataset stores under the digest of its files, with what the Tracker warns about.",
        "fields": {"warnings": {"default": []}},
    },
    "Digest": {"module": "datasets", "doc": "A content digest written as sha256: and 64 lowercase hex digits."},
    "MissingBlobsResponse": {
        "module": "datasets",
        "doc": "The digests among those asked about whose archive the dataset does not store yet.",
    },
    "ManifestAuthor": {"module": "datasets", "doc": "An author named in a dataset.toml."},
    "ManifestInfo": {
        "module": "datasets",
        "doc": "What a dataset.toml says about its dataset, as stored with a version.",
        "fields": {"authors": {"default": []}, "keywords": {"default": []}, "metadata": {"default": {}}},
    },
    "ManifestTask": {
        "module": "datasets",
        "doc": "A task a dataset.toml lists, by the name in its task.toml, with the digest of its files.",
        "base": REQUEST,
    },
    "ManifestFile": {"module": "datasets", "doc": "A dataset file a dataset.toml pins.", "base": REQUEST},
    "VersionManifest": {
        "module": "datasets",
        "doc": "A dataset.toml sent with a version, whose tasks are keyed by task ID.",
        "fields": {
            "authors": {"default": []},
            "keywords": {"default": []},
            "metadata": {"default": {}},
            "files": {"default": []},
        },
    },
    "HostedDataset": {
        "module": "datasets",
        "doc": "A dataset stored in the Tracker, named by its benchmark and its own name.",
        "base": REQUEST,
    },
    "LocalDataset": {
        "module": "datasets",
        "doc": "A folder of tasks on the machine of a local Tracker.",
        "base": REQUEST,
    },
    "DatasetsResponse": {"module": "datasets", "doc": "A benchmark's active datasets, by name."},
    "LogEvent": {"module": "logs", "schema": "LogEventResponse", "doc": "One log message returned by the tracker."},
    "LogPage": {
        "module": "logs",
        "schema": "LogPageResponse",
        "doc": "A bounded page of log events and its continuation cursor.",
        "drop": ("available",),
    },
    "ProjectCreateRequest": {
        "module": "projects",
        "doc": "A new project: its immutable handle, name, spend type and subcategory, and optional customer and extra tags.\n"
        "\n"
        "``handle`` is the string runs are started with (lowercase letters, digits and hyphens, e.g. ``my-project``) and\n"
        "``name`` is the label people read (``My Project``). Default subcategories for built-in spend types live in\n"
        "``SPEND_SUBCATEGORIES``; organizations with fixed spend rules validate against them.",
        "config": {"extra": "'forbid'"},
        "base": REQUEST,
        "fields": {"extra_tags": {"default": {}}},
    },
    "NewProjectRequest": {
        "module": "projects",
        "doc": "A project to create with its main key's budget and reason.",
        "config": {"extra": "'forbid'"},
        "parent": "ProjectCreateRequest",
        "fields": {
            "budget": {
                "replace": {"type": ["number", "null"], "format": "decimal", "exclusiveMinimum": 0, "default": None}
            }
        },
    },
    "ProjectResponse": {
        "module": "projects",
        "doc": "One saved project.",
        "fields": {"extra_tags": {"default": {}}, "created_at": {**DATETIME}, "archived_at": {**DATETIME}},
    },
    "ProjectsResponse": {"module": "projects", "doc": "The organization's projects, by handle."},
    "ProjectBudget": {
        "module": "projects",
        "doc": "A project's spend counted against its limit, remaining budget, and spend data watermark.",
        "fields": {
            "limit_usd": {"replace": {"type": ["number", "null"], "format": "decimal"}},
            "spend_usd": {"replace": {"type": "number", "format": "decimal"}},
            "remaining_usd": {"replace": {"type": ["number", "null"], "format": "decimal"}},
        },
    },
    "GatewaySessionRequest": {
        "module": "projects",
        "doc": "Models requested for an interactive pass-through Model Gateway session.",
        "config": {"extra": "'forbid'"},
        "base": REQUEST,
    },
    "GatewaySessionResponse": {
        "module": "projects",
        "doc": "A 12-hour pass-through Model Gateway session token backed by a project's key.",
        "fields": {"token": {"x-repr": False}, "provider_models": {"default": {}}},
    },
    "AWSBenchmarkArguments": {
        "module": "runs",
        "doc": "Stored arguments for an AWS run.",
        "fields": {"agent_attempts": {"default": []}},
        "drop": ("model_keys",),
    },
    "AnalyzeBenchmarkRequest": {
        "module": "runs",
        "doc": "Wire payload used to trigger Docent analysis for a run.",
        "base": REQUEST,
    },
    "AverageTaskBreakdown": {"module": "runs", "doc": "Average timing breakdown across completed tasks."},
    "BenchmarkStatus": {"module": "runs", "doc": "Lifecycle states for a benchmark run."},
    "BenchmarkTableRow": {
        "module": "runs",
        "doc": "Summary row returned by the run-list endpoint.",
        "fields": {"task_state_counts": {"default": {}}, "started_at": {**DATETIME}, "finished_at": {**DATETIME}},
        "drop": ("archived_at",),
    },
    "DatasetVersion": {"module": "runs", "doc": "Exact dataset release saved for a run."},
    "ExecutionOutcome": {"module": "runs", "doc": "How generation ended for the current task attempt."},
    "FailureCategory": {"module": "runs", "doc": "Coarse classification of a task or run failure."},
    "GradingOutcome": {"module": "runs", "doc": "Grading state independent of the generation outcome."},
    "TaskIssue": {"module": "runs", "doc": "A categorized issue affecting one benchmark task."},
    "FetchBenchmarkMetadataResponse": {
        "module": "runs",
        "doc": "Stored launch metadata for one run.",
        "base": "valkyrie.sdk.models._validation.StoredArgumentsBase",
    },
    "FetchBenchmarksResponse": {"module": "runs", "doc": "Page of benchmark runs."},
    "FilterOptionsResponse": {
        "module": "runs",
        "doc": "Values available for run filters in the caller's organization.",
    },
    "FinalEvaluation": {
        "module": "runs",
        "doc": "Final aggregate evaluation stored for a run.",
        "base": "valkyrie.sdk.models._validation.FinalEvaluationBase",
        "drop": ("id",),
        "fields": {"properties": {"default": {}}, "org_id": {"replace": {"type": "string"}}},
    },
    "FinalViewResponse": {
        "module": "runs",
        "doc": "Inline final results for a benchmark run.",
        "base": "valkyrie.sdk.models._validation.StoredArgumentsBase",
    },
    "LocalBenchmarkArguments": {
        "module": "runs",
        "doc": "Stored arguments for a local run.",
        "fields": {"agent_attempts": {"default": []}},
        "drop": ("model_keys",),
    },
    "Order": {"module": "runs", "doc": "Sort order for run listings."},
    "RescoreBenchmarkResponse": {
        "module": "runs",
        "doc": "The score a finished dataset run has after its metric script ran again.",
    },
    "RetryMode": {"module": "runs", "doc": "Supported retry strategies."},
    "StatusResponse": {
        "module": "runs",
        "doc": "Generic status response.",
        "schema": "StopBenchmarkResponse",
        "referenced": False,
    },
    "RegradeBenchmarkRequest": {
        "module": "runs",
        "doc": "The dataset to regrade a finished run's saved task states against.",
        "fields": {"service_headers": {"x-repr": False, "default": {}}},
        "base": REQUEST,
    },
    "RegradeBenchmarkResponse": {
        "module": "runs",
        "doc": "The new run and which source tasks it regrades or skips.",
    },
    "RetryOrResumeBenchmarkResponse": {
        "module": "runs",
        "doc": "Response returned after retrying or resuming a run.",
        "parent": "StatusResponse",
    },
    "RunMonitoring": {
        "module": "runs",
        "doc": "Opt-in external monitoring under the monitor's built-in rules.",
        "config": {"extra": "'forbid'"},
        "base": REQUEST,
    },
    "RunMonitoringRules": {"module": "runs", "doc": "Monitor rules the benchmark declares for its runs."},
    "RunBudgetStatus": {"module": "runs", "doc": "Shared quota usage and admission counts for a run."},
    "S3UploadResultsResponse": {"module": "runs", "doc": "URLs returned when final results are uploaded to S3."},
    "ShedBenchmarkRequest": {
        "module": "runs",
        "doc": "A concurrency limit below the run's current one; ``dry_run`` only previews the tasks to stop.",
        "fields": {"concurrency": {"x-strict": True}},
        "base": REQUEST,
    },
    "ShedBenchmarkResponse": {
        "module": "runs",
        "doc": "The new limit and the newest tasks stopped (or, on a dry run, selected) to get under it.",
    },
    "StartBenchmarkRequest": {
        "module": "runs",
        "doc": "Wire payload used to start a benchmark run.",
        "config": {"extra": "'forbid'"},
        "fields": {
            "priority": {"x-strict": True},
            "service_headers": {"x-repr": False, "default": {}},
            "environment": {"x-enum-field-as-literal": True},
            "sandbox_provider": {"replace": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None}},
            "dataset_ref": {"x-discriminator": "kind"},
        },
        "base": "valkyrie.sdk.models._validation.StartBenchmarkRequestBase",
        "drop": (
            "model_keys",
            "properties",
            "custom_benchmark_service",
            "sandbox_provider_secret_name",
            "service_auth_header_name",
            "service_auth_secret_name",
        ),
    },
    "StartBenchmarkResponse": {"module": "runs", "doc": "Response returned after starting a run."},
    "StopBenchmarkResponse": {
        "module": "runs",
        "doc": "Response returned after stopping a run.",
        "parent": "StatusResponse",
    },
    "TaskStatus": {"module": "runs", "doc": "Lifecycle states for one benchmark task."},
    "FailurePhase": {"module": "runs", "doc": "Task phase where a failure happened or a task is spending its time."},
    "UpdateBenchmarkConcurrencyRequest": {
        "module": "runs",
        "doc": "A positive concurrency limit for an active run.",
        "fields": {"concurrency": {"x-strict": True}},
        "base": REQUEST,
    },
    "UpdateBenchmarkConcurrencyResponse": {
        "module": "runs",
        "doc": "The run state after changing its concurrency limit.",
    },
    "LaunchBenchmark": {"module": "groups", "doc": "A benchmark, or a dataset, that a launch runs.", "base": REQUEST},
    "RunGroupLaunchRequest": {
        "module": "groups",
        "doc": "Runs to start in a group: `run` repeated `repeats` times for each benchmark and model.",
        "config": {"extra": "'forbid'"},
        "base": REQUEST,
    },
    "NewRunGroupRequest": {
        "module": "groups",
        "doc": "A named group and the first launch of runs into it.",
        "config": {"extra": "'forbid'"},
        "parent": "RunGroupLaunchRequest",
    },
    "LaunchOutcome": {
        "module": "groups",
        "doc": "Whether a launched run started, already existed, or failed to start.",
    },
    "LaunchedRun": {"module": "groups", "doc": "One run of a launch with its trial number and outcome."},
    "RunGroupResponse": {
        "module": "groups",
        "doc": "A run group with its run counts by status and its cost.",
        "fields": {"created_at": {**DATETIME}, "archived_at": {**DATETIME}},
    },
    "RunGroupLaunchResponse": {
        "module": "groups",
        "doc": "A run group and the outcome of each run a launch asked for.",
    },
    "RunGroupsResponse": {"module": "groups", "doc": "A page of run groups and the total that match the filters."},
    "RunVariantRun": {
        "module": "groups",
        "doc": "One trial in a run group variant, with its status and final score.",
        "drop": ("started_by_email",),
    },
    "RunVariantResponse": {
        "module": "groups",
        "doc": "One configuration in a run group, with its trials, score mean and standard error, and cost.",
    },
    "RunGroupDetailResponse": {
        "module": "groups",
        "doc": "A run group with each of its variants.",
        "parent": "RunGroupResponse",
        "optional": ("error_count", "long_running_count"),
        "fields": {
            "error_count": {
                "type": ["integer", "null"],
                "default": None,
                "description": "Number of distinct error signatures before the list limit. None when the server omits the count.",
            },
            "long_running_count": {
                "type": ["integer", "null"],
                "default": None,
                "description": "Number of active tasks over their phase p90 before the list limit. None when the server omits the count.",
            },
        },
    },
    "RunGroupError": {
        "module": "groups",
        "doc": "Task errors in a run group that share one signature.",
        "fields": {"first_seen": {**DATETIME}, "last_seen": {**DATETIME}},
    },
    "RunGroupErrorsResponse": {"module": "groups", "doc": "A run group's errors, most frequent first."},
    "LongRunningTask": {
        "module": "groups",
        "doc": "An active task whose current phase is past its usual p90 duration.",
    },
    "LongRunningTasksResponse": {"module": "groups", "doc": "A run group's long-running tasks, slowest first."},
    "RunActionResult": {"module": "groups", "doc": "Whether a group action succeeded for one run."},
    "RunGroupActionResponse": {"module": "groups", "doc": "The result of a group action for each run it reached."},
    "SchedulerActiveEntryResponse": {
        "module": "scheduler",
        "doc": "One task currently building, running, or evaluating.",
        "fields": {"started_at": {**DATETIME}},
    },
    "SchedulerActiveStatus": {"module": "scheduler", "doc": "Task states included in the scheduler's active entries."},
    "SchedulerCapacityDomainResponse": {
        "module": "scheduler",
        "doc": "Capacity scoped to one provider target and sandbox class.",
    },
    "SchedulerCapacityResponse": {
        "module": "scheduler",
        "doc": "CPU, memory, disk, and optional GPU capacity for one target and sandbox class.",
    },
    "SchedulerOverviewResponse": {
        "module": "scheduler",
        "doc": "Scheduler totals and bounded task entries for the authenticated organization.",
        "fields": {
            "waiting_next_offset": {"description": "Next waiting offset, or null when this list is exhausted."},
            "active_next_offset": {"description": "Next active offset, or null when this list is exhausted."},
            "observed_at": {**DATETIME},
        },
    },
    "SchedulerPoolResponse": {
        "module": "scheduler",
        "doc": "Waiting task count and optional capacity for one sandbox admission pool.",
    },
    "SchedulerResourceCapacityResponse": {
        "module": "scheduler",
        "doc": "Available and total capacity for one resource.",
        "fields": {"available": FINITE_NON_NEGATIVE, "total": FINITE_NON_NEGATIVE},
    },
    "SchedulerSummaryResponse": {
        "module": "scheduler",
        "doc": "Total waiting and active task counts, independent of entry limits.",
    },
    "SchedulerWaitingEntryResponse": {
        "module": "scheduler",
        "doc": "One waiting task with its priority and position within its pool.",
        "fields": {"enqueued_at": {**DATETIME}},
    },
    "SecretEntry": {
        "module": "secrets",
        "doc": "One stored secret: its short name, and the reference runs use to read it.",
    },
    "SecretsResponse": {"module": "secrets", "doc": "Secrets stored for the configured tenant, without their values."},
    "BenchmarkServiceCatalogResponse": {
        "module": "services",
        "doc": "Benchmark services visible to the configured tenant.",
    },
    "BenchmarkServiceEntry": {
        "module": "services",
        "doc": "One benchmark service available through the hosted catalog.",
        "base": "valkyrie.sdk.models._validation.BenchmarkServiceEntryBase",
    },
    "BenchmarkServiceHealth": {"module": "services", "doc": "Health-check result for one benchmark service."},
    "BenchmarkServicesRequest": {
        "module": "services",
        "doc": "Benchmark services to health-check through Tracker.",
        "base": REQUEST,
        "fields": {"services": {"default": []}},
    },
    "BenchmarkServicesResponse": {"module": "services", "doc": "Health-check results for benchmark services."},
    "FetchBenchmarkTasksRequest": {
        "module": "services",
        "doc": "Wire payload for discovering task IDs from a benchmark service.",
        "fields": {"service_headers": {"x-repr": False, "default": {}}},
        "base": REQUEST,
        "drop": ("custom_benchmark_service",),
    },
    "TaskIDsResponse": {
        "module": "services",
        "schema": "VerifyTaskIdsResponse",
        "doc": "Task IDs returned by a benchmark service through Tracker.",
    },
    "ProvidersResponse": {
        "module": "settings",
        "doc": "The organization's sandbox provider secret names and optional regions, without credentials.",
        "fields": {"regions": {"default": {}}},
    },
    "RunSettingsResponse": {
        "module": "settings",
        "doc": "Your default sandbox provider and saved benchmark services; empty for access keys without a user.",
    },
    "SavedBenchmarkService": {
        "module": "settings",
        "doc": "A benchmark service URL saved for your runs, and the secret Tracker sends to it as a header.",
    },
}
