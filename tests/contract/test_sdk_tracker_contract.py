from __future__ import annotations

import json
from datetime import UTC, date, datetime
from enum import Enum
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from benchmark_service.schemas import VerifyTaskIdsResponse
from pydantic import BaseModel, TypeAdapter, ValidationError
from services.tracker.main import app
from tracker.agent.schemas import AgentContract, Parameter
from tracker.api.costs import CostsByProjectResponse, ProjectCostRow, ProjectRun, WindowBound
from tracker.api.filter_options import FilterOptionsResponse
from tracker.api.login import AccessKeyResponse, IdentityResponse
from tracker.api.organizations import (
    InviteResponse,
    MemberEntry,
    MembersResponse,
    OrganizationEntry,
    OrganizationResponse,
    OrganizationsResponse,
)
from tracker.services.costs import MonthModelCost, ProjectModelCosts, RunCosts, RunResourceCost
from tracker.types import FinalEvaluation
from tracker.types import (
    AWSBenchmarkArguments,
    LocalBenchmarkArguments,
    OutputArtifact,
    AgentContractRequest,
    SecretEntry,
    SecretsResponse,
    ProvidersResponse,
    RunSettingsResponse,
    SavedBenchmarkService,
    AgentDownloadURLResponse,
    AgentEntry,
    AgentsResponse,
    AnalyzeBenchmarkRequest,
    AverageTaskBreakdown,
    BenchmarkDetails,
    BenchmarkServiceCatalogResponse,
    BenchmarkServiceEntry,
    BenchmarkServiceHealth,
    BenchmarkServicesRequest,
    BenchmarkServicesResponse,
    BenchmarkDefinitionResponse,
    BenchmarkDefinitionsResponse,
    BlobResponse,
    DatasetResponse,
    DatasetsResponse,
    DatasetTaskDownloadResponse,
    DatasetTaskResponse,
    DatasetTasksPage,
    DatasetVersionDetailResponse,
    DatasetVersionResponse,
    DatasetVersionsResponse,
    BenchmarkStatusEntry,
    BenchmarkStatusResponse,
    BenchmarkTableRow,
    FetchBenchmarkResponse,
    FetchBenchmarkMetadataResponse,
    FetchBenchmarkTasksRequest,
    FetchBenchmarksRequest,
    FetchBenchmarksResponse,
    FinalViewResponse,
    LogEventResponse,
    ManifestAuthor,
    ManifestFile,
    ManifestInfo,
    ManifestTask,
    MissingBlobsResponse,
    RescoreBenchmarkResponse,
    RegradeBenchmarkRequest,
    RegradeBenchmarkResponse,
    RetryOrResumeBenchmarkResponse,
    S3UploadResultsResponse,
    SchedulerActiveEntryResponse,
    SchedulerOverviewResponse,
    SchedulerPoolResponse,
    SchedulerSummaryResponse,
    SchedulerWaitingEntryResponse,
    SingleBenchmarkResponse,
    SingleTaskResponse,
    StartBenchmarkRequest,
    StartBenchmarkResponse,
    ShedBenchmarkRequest,
    ShedBenchmarkResponse,
    SPEND_SUBCATEGORIES,
    GatewaySessionRequest,
    GatewaySessionResponse,
    NewProjectRequest,
    ProjectBudget,
    ProjectCreateRequest,
    ProjectResponse,
    ProjectsResponse,
    StopBenchmarkResponse,
    RunErrorHistoryPage,
    TaskArtifactsResponse,
    TaskBreakdown,
    TaskErrorEvent,
    TasksResponse,
    TaskSummary,
)
from valkyrie.sdk import ValkyrieClient, ValkyrieConfig
from valkyrie.sdk.models.costs import (
    CostsByProjectResponse as SDKCostsByProjectResponse,
    MonthModelCost as SDKMonthModelCost,
    ProjectCostRow as SDKProjectCostRow,
    ProjectModelCosts as SDKProjectModelCosts,
    ProjectRun as SDKProjectRun,
    RunCosts as SDKRunCosts,
    RunResourceCost as SDKRunResourceCost,
)
from valkyrie.sdk.models import (
    AccessKeyResponse as SDKAccessKeyResponse,
    BudgetPolicySettings as SDKBudgetPolicySettings,
    BudgetPolicyUpdate as SDKBudgetPolicyUpdate,
    IdentityResponse as SDKIdentityResponse,
    InviteResponse as SDKInviteResponse,
    MemberEntry as SDKMemberEntry,
    MembersResponse as SDKMembersResponse,
    OrganizationEntry as SDKOrganizationEntry,
    OrganizationResponse as SDKOrganizationResponse,
    OrganizationsResponse as SDKOrganizationsResponse,
    AgentContract as SDKAgentContract,
    AgentContractRequest as SDKAgentContractRequest,
    Parameter as SDKParameter,
    AgentDownloadURLResponse as SDKAgentDownloadURLResponse,
    AgentEntry as SDKAgentEntry,
    AgentsResponse as SDKAgentsResponse,
    BenchmarkDefinitionResponse as SDKBenchmarkDefinitionResponse,
    BenchmarkDefinitionsResponse as SDKBenchmarkDefinitionsResponse,
    BlobResponse as SDKBlobResponse,
    DatasetResponse as SDKDatasetResponse,
    DatasetsResponse as SDKDatasetsResponse,
    DatasetTaskDownloadResponse as SDKDatasetTaskDownloadResponse,
    DatasetTaskResponse as SDKDatasetTaskResponse,
    DatasetTasksPage as SDKDatasetTasksPage,
    DatasetVersionDetailResponse as SDKDatasetVersionDetailResponse,
    DatasetVersionResponse as SDKDatasetVersionResponse,
    DatasetVersionsResponse as SDKDatasetVersionsResponse,
    ManifestAuthor as SDKManifestAuthor,
    ManifestFile as SDKManifestFile,
    ManifestInfo as SDKManifestInfo,
    ManifestTask as SDKManifestTask,
    MissingBlobsResponse as SDKMissingBlobsResponse,
    RescoreBenchmarkResponse as SDKRescoreBenchmarkResponse,
    SecretEntry as SDKSecretEntry,
    SecretsResponse as SDKSecretsResponse,
    ProvidersResponse as SDKProvidersResponse,
    RunSettingsResponse as SDKRunSettingsResponse,
    SavedBenchmarkService as SDKSavedBenchmarkService,
    AnalyzeBenchmarkRequest as SDKAnalyzeBenchmarkRequest,
    AverageTaskBreakdown as SDKAverageTaskBreakdown,
    AWSBenchmarkArguments as SDKAWSBenchmarkArguments,
    LocalBenchmarkArguments as SDKLocalBenchmarkArguments,
    BenchmarkDetails as SDKBenchmarkDetails,
    BenchmarkServiceCatalogResponse as SDKBenchmarkServiceCatalogResponse,
    BenchmarkServiceEntry as SDKBenchmarkServiceEntry,
    BenchmarkServiceHealth as SDKBenchmarkServiceHealth,
    BenchmarkServicesRequest as SDKBenchmarkServicesRequest,
    BenchmarkServicesResponse as SDKBenchmarkServicesResponse,
    BenchmarkStatusEntry as SDKBenchmarkStatusEntry,
    BenchmarkStatusResponse as SDKBenchmarkStatusResponse,
    BenchmarkTableRow as SDKBenchmarkTableRow,
    FetchBenchmarkResponse as SDKFetchBenchmarkResponse,
    FetchBenchmarkMetadataResponse as SDKFetchBenchmarkMetadataResponse,
    FetchBenchmarkTasksRequest as SDKFetchBenchmarkTasksRequest,
    FetchBenchmarksRequest as SDKFetchBenchmarksRequest,
    FetchBenchmarksResponse as SDKFetchBenchmarksResponse,
    FinalEvaluation as SDKFinalEvaluation,
    FilterOptionsResponse as SDKFilterOptionsResponse,
    FinalViewResponse as SDKFinalViewResponse,
    LogEvent as SDKLogEvent,
    OutputArtifact as SDKOutputArtifact,
    RegradeBenchmarkRequest as SDKRegradeBenchmarkRequest,
    RegradeBenchmarkResponse as SDKRegradeBenchmarkResponse,
    RetryOrResumeBenchmarkResponse as SDKRetryResponse,
    S3UploadResultsResponse as SDKS3ResultsResponse,
    SchedulerActiveEntryResponse as SDKSchedulerActiveEntryResponse,
    SchedulerOverviewResponse as SDKSchedulerOverviewResponse,
    SchedulerPoolResponse as SDKSchedulerPoolResponse,
    SchedulerSummaryResponse as SDKSchedulerSummaryResponse,
    SchedulerWaitingEntryResponse as SDKSchedulerWaitingEntryResponse,
    SingleBenchmarkResponse as SDKSingleBenchmarkResponse,
    SingleTaskResponse as SDKSingleTaskResponse,
    StartBenchmarkRequest as SDKStartBenchmarkRequest,
    StartBenchmarkResponse as SDKStartBenchmarkResponse,
    ShedBenchmarkRequest as SDKShedBenchmarkRequest,
    ShedBenchmarkResponse as SDKShedBenchmarkResponse,
    SPEND_SUBCATEGORIES as SDK_SPEND_SUBCATEGORIES,
    GatewaySessionRequest as SDKGatewaySessionRequest,
    GatewaySessionResponse as SDKGatewaySessionResponse,
    NewProjectRequest as SDKNewProjectRequest,
    ProjectBudget as SDKProjectBudget,
    ProjectCreateRequest as SDKProjectCreateRequest,
    ProjectResponse as SDKProjectResponse,
    ProjectsResponse as SDKProjectsResponse,
    StopBenchmarkResponse as SDKStopBenchmarkResponse,
    RunErrorHistoryPage as SDKRunErrorHistoryPage,
    TaskArtifactsResponse as SDKTaskArtifactsResponse,
    TaskBreakdown as SDKTaskBreakdown,
    TaskErrorEvent as SDKTaskErrorEvent,
    TaskIDsResponse as SDKTaskIDsResponse,
    TasksResponse as SDKTasksResponse,
    TaskSummary as SDKTaskSummary,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "sdk_api"
ROUTES = (
    ("/budget/models", "get", ""),
    ("/budget/models/{model_key}", "get", "model_key"),
    ("/budget/models/{model_key}", "patch", "model_key expected_quota_key"),
    ("/budget/models/{model_key}", "delete", "model_key expected_quota_key"),
    ("/benchmarks/filter-options", "get", "project"),
    ("/benchmarks/{benchmark_id}/concurrency", "patch", "benchmark_id"),
    ("/benchmarks/{benchmark_id}/shed", "post", "benchmark_id"),
    ("/benchmarks/{benchmark_id}/project", "post", "benchmark_id"),
    ("/projects", "post", ""),
    ("/run-groups", "post", ""),
    (
        "/run-groups",
        "get",
        "project name created_by status created_after created_before include_archived archived limit offset order_by include_model_spend",
    ),
    ("/run-groups/{group_id}", "get", "group_id include_model_spend"),
    ("/run-groups/{group_id}/runs", "post", "group_id"),
    ("/run-groups/{group_id}/errors", "get", "group_id limit"),
    ("/run-groups/{group_id}/long-running", "get", "group_id limit"),
    ("/run-groups/{group_id}/stop", "post", "group_id force"),
    ("/run-groups/{group_id}/retry", "post", "group_id"),
    ("/run-groups/{group_id}/resume", "post", "group_id"),
    ("/run-groups/{group_id}/archive", "post", "group_id"),
    ("/run-groups/{group_id}/restore", "post", "group_id"),
    ("/projects", "get", "include_archived"),
    ("/projects/{handle}", "get", "handle"),
    ("/projects/{handle}", "put", "handle"),
    ("/projects/{handle}", "delete", "handle"),
    ("/projects/{handle}/budget", "get", "handle"),
    ("/projects/{handle}/gateway-session", "post", "handle"),
    ("/v1/benchmarks", "post", ""),
    ("/v1/benchmarks", "get", "include_archived"),
    ("/v1/benchmarks/{benchmark}", "get", "benchmark"),
    ("/v1/benchmarks/{benchmark}", "patch", "benchmark"),
    ("/v1/benchmarks/{benchmark}", "delete", "benchmark"),
    ("/v1/benchmarks/{benchmark}/restore", "post", "benchmark"),
    ("/v1/benchmarks/{benchmark}/datasets", "post", "benchmark"),
    ("/v1/benchmarks/{benchmark}/datasets", "get", "benchmark include_archived"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}", "get", "benchmark name"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}", "patch", "benchmark name"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}", "delete", "benchmark name"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/restore", "post", "benchmark name"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/blobs/missing", "post", "benchmark name"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/blobs/{digest}", "put", "benchmark name digest"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/files/{digest}", "put", "benchmark name digest"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions", "post", "benchmark name"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions", "get", "benchmark name"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}", "get", "benchmark name ref"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}/tasks", "get", "benchmark name ref cursor limit"),
    (
        "/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}/tasks/{task_id}",
        "get",
        "benchmark name ref task_id download",
    ),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/tags/{tag}", "put", "benchmark name tag"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/tags/{tag}", "delete", "benchmark name tag"),
    ("/benchmarks/{benchmark_id}/artifacts", "get", "benchmark_id prefix cursor limit attempts"),
    ("/benchmarks/{benchmark_id}/artifacts/download-url", "get", "benchmark_id path download attempts"),
    ("/start-benchmark", "post", ""),
    ("/fetch-benchmark", "get", "benchmark_id connect"),
    (
        "/fetch-benchmarks",
        "get",
        "agent_name benchmark_name model dataset label q status started_by started_after started_before project archived group_id variant_id order_by cursor limit offset",
    ),
    ("/retrieve-results", "get", "benchmark_id s3 task_ids"),
    ("/preview-results", "get", "benchmark_id task_ids"),
    ("/stop-benchmark/{benchmark_id}", "post", "benchmark_id force"),
    (
        "/retry-or-resume-benchmark/{benchmark_id}",
        "post",
        "benchmark_id retry retry_mode force concurrency update_agent",
    ),
    ("/rescore-benchmark/{benchmark_id}", "post", "benchmark_id"),
    ("/regrade-benchmark/{benchmark_id}", "post", "benchmark_id"),
    ("/benchmarks/status", "get", "ids"),
    ("/scheduler/overview", "get", "waiting_limit active_limit waiting_offset active_offset include_capacity"),
    ("/benchmarks/{benchmark_id}", "get", "benchmark_id"),
    ("/benchmarks/{benchmark_id}/error-history", "get", "benchmark_id limit offset"),
    (
        "/benchmarks/{benchmark_id}/tasks",
        "get",
        "benchmark_id status task_id_search sort sort_dir limit offset outcome issue",
    ),
    ("/benchmarks/{benchmark_id}/tasks/{task_id}", "get", "benchmark_id task_id"),
    ("/benchmarks/{benchmark_id}/tasks/{task_id}/artifacts", "get", "benchmark_id task_id"),
    (
        "/benchmarks/{benchmark_id}/logs",
        "get",
        "benchmark_id task_id query start_time end_time cursor limit",
    ),
    (
        "/benchmarks/{benchmark_id}/logs/stream",
        "get",
        "benchmark_id task_id query start_time end_time",
    ),
    ("/costs/by-project", "get", "start end"),
    ("/usage-tokens", "post", ""),
    ("/costs/project-model", "get", "project start end"),
    ("/benchmarks/{benchmark_id}/costs", "get", "benchmark_id"),
    ("/agents", "get", ""),
    ("/agents/{name}/download-url", "get", "name download"),
    ("/agents/{name}", "put", "name source_url overwrite"),
    ("/agents/{name}", "delete", "name"),
    ("/secrets", "get", ""),
    ("/secrets/{name}", "put", "name"),
    ("/secrets/{name}", "delete", "name"),
    ("/auth/me", "get", ""),
    ("/access-keys", "post", ""),
    ("/access-keys/{key_id}", "delete", "key_id"),
    ("/orgs", "get", ""),
    ("/orgs", "post", ""),
    ("/orgs/members", "get", ""),
    ("/orgs/members", "post", ""),
    ("/orgs/members/{email}", "delete", "email"),
    ("/orgs/invitations/{organization}/accept", "post", "organization"),
    ("/orgs/invitations/{organization}", "delete", "organization"),
    ("/sandbox-providers", "get", "include_regions"),
    ("/sandbox-providers/{provider}", "put", "provider"),
    ("/sandbox-providers/{provider}", "delete", "provider"),
    ("/settings", "get", ""),
    ("/settings/default-provider", "put", ""),
    ("/settings/benchmark-services/{benchmark}", "put", "benchmark"),
    ("/settings/benchmark-services/{benchmark}", "delete", "benchmark"),
    ("/benchmark-services", "get", ""),
    ("/benchmark-services", "post", ""),
    ("/fetch-benchmark-tasks", "post", ""),
    ("/analyze-benchmark/{benchmark_id}", "post", "benchmark_id"),
    ("/check-results-exist", "get", "benchmark_id"),
    ("/fetch-benchmark-metadata/{benchmark_id}", "get", "benchmark_id"),
    ("/fetch-run-outputs/{benchmark_id}", "get", "benchmark_id task_ids include_zip_outputs"),
)
RESPONSE_MODELS = {
    ("/benchmarks/filter-options", "get"): "FilterOptionsResponse",
    ("/start-benchmark", "post"): "StartBenchmarkResponse",
    ("/fetch-benchmarks", "get"): "FetchBenchmarksResponse",
    ("/stop-benchmark/{benchmark_id}", "post"): "StopBenchmarkResponse",
    ("/retry-or-resume-benchmark/{benchmark_id}", "post"): "RetryOrResumeBenchmarkResponse",
    ("/rescore-benchmark/{benchmark_id}", "post"): "RescoreBenchmarkResponse",
    ("/regrade-benchmark/{benchmark_id}", "post"): "RegradeBenchmarkResponse",
    ("/benchmarks/status", "get"): "BenchmarkStatusResponse",
    ("/scheduler/overview", "get"): "SchedulerOverviewResponse",
    ("/benchmarks/{benchmark_id}", "get"): "SingleBenchmarkResponse",
    ("/benchmarks/{benchmark_id}/error-history", "get"): "RunErrorHistoryPage",
    ("/benchmarks/{benchmark_id}/tasks", "get"): "TasksResponse",
    ("/benchmarks/{benchmark_id}/tasks/{task_id}", "get"): "SingleTaskResponse",
    ("/benchmarks/{benchmark_id}/tasks/{task_id}/artifacts", "get"): "TaskArtifactsResponse",
    ("/benchmarks/{benchmark_id}/logs", "get"): "LogPageResponse",
    ("/agents", "get"): "AgentsResponse",
    ("/agents/{name}/download-url", "get"): "AgentDownloadURLResponse",
    ("/agents/{name}", "put"): "AgentEntry",
    ("/agents/{name}", "delete"): "AgentEntry",
    ("/secrets", "get"): "SecretsResponse",
    ("/secrets/{name}", "put"): "SecretEntry",
    ("/secrets/{name}", "delete"): "SecretEntry",
    ("/auth/me", "get"): "IdentityResponse",
    ("/access-keys", "post"): "AccessKeyResponse",
    ("/orgs", "get"): "OrganizationsResponse",
    ("/orgs/members", "get"): "MembersResponse",
    ("/orgs/members", "post"): "InviteResponse",
    ("/sandbox-providers", "get"): "ProvidersResponse",
    ("/sandbox-providers/{provider}", "put"): "ProvidersResponse",
    ("/sandbox-providers/{provider}", "delete"): "ProvidersResponse",
    ("/settings", "get"): "RunSettingsResponse",
    ("/settings/default-provider", "put"): "RunSettingsResponse",
    ("/settings/benchmark-services/{benchmark}", "put"): "RunSettingsResponse",
    ("/settings/benchmark-services/{benchmark}", "delete"): "RunSettingsResponse",
    ("/benchmark-services", "get"): "BenchmarkServiceCatalogResponse",
    ("/benchmark-services", "post"): "BenchmarkServicesResponse",
    ("/fetch-benchmark-tasks", "post"): "VerifyTaskIdsResponse",
    ("/fetch-benchmark-metadata/{benchmark_id}", "get"): "FetchBenchmarkMetadataResponse",
    ("/benchmarks/{benchmark_id}/project", "post"): "ProjectResponse",
    ("/projects", "post"): "ProjectResponse",
    ("/projects", "get"): "ProjectsResponse",
    ("/projects/{handle}", "get"): "ProjectResponse",
    ("/projects/{handle}", "put"): "ProjectResponse",
    ("/costs/by-project", "get"): "CostsByProjectResponse",
    ("/usage-tokens", "post"): "UsageTokenResponse",
    ("/costs/project-model", "get"): "ProjectModelCosts",
    ("/benchmarks/{benchmark_id}/costs", "get"): "RunCosts",
    ("/projects/{handle}/budget", "get"): "ProjectBudget",
    ("/projects/{handle}/gateway-session", "post"): "GatewaySessionResponse",
    ("/projects/{handle}", "delete"): "ProjectResponse",
    ("/v1/benchmarks", "get"): "BenchmarkDefinitionsResponse",
    ("/v1/benchmarks/{benchmark}", "get"): "BenchmarkDefinitionResponse",
    ("/v1/benchmarks/{benchmark}", "patch"): "BenchmarkDefinitionResponse",
    ("/v1/benchmarks/{benchmark}", "delete"): "BenchmarkDefinitionResponse",
    ("/v1/benchmarks/{benchmark}/restore", "post"): "BenchmarkDefinitionResponse",
    ("/v1/benchmarks/{benchmark}/datasets", "get"): "DatasetsResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}", "get"): "DatasetResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}", "patch"): "DatasetResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}", "delete"): "DatasetResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/restore", "post"): "DatasetResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/blobs/missing", "post"): "MissingBlobsResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/blobs/{digest}", "put"): "BlobResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/files/{digest}", "put"): "BlobResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions", "get"): "DatasetVersionsResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}", "get"): "DatasetVersionDetailResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}/tasks", "get"): "DatasetTasksPage",
    (
        "/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}/tasks/{task_id}",
        "get",
    ): "DatasetTaskDownloadResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/tags/{tag}", "put"): "DatasetVersionResponse",
    ("/v1/benchmarks/{benchmark}/datasets/{name}/tags/{tag}", "delete"): "DatasetVersionResponse",
    ("/preview-results", "get"): "S3UploadResultsResponse",
}
MODEL_PAIRS = (
    (FilterOptionsResponse, SDKFilterOptionsResponse),
    (OutputArtifact, SDKOutputArtifact),
    (SecretEntry, SDKSecretEntry),
    (SecretsResponse, SDKSecretsResponse),
    (AccessKeyResponse, SDKAccessKeyResponse),
    (IdentityResponse, SDKIdentityResponse),
    (InviteResponse, SDKInviteResponse),
    (MemberEntry, SDKMemberEntry),
    (MembersResponse, SDKMembersResponse),
    (OrganizationEntry, SDKOrganizationEntry),
    (OrganizationResponse, SDKOrganizationResponse),
    (OrganizationsResponse, SDKOrganizationsResponse),
    (ProvidersResponse, SDKProvidersResponse),
    (RunSettingsResponse, SDKRunSettingsResponse),
    (SavedBenchmarkService, SDKSavedBenchmarkService),
    (AgentContractRequest, SDKAgentContractRequest),
    (AgentContract, SDKAgentContract),
    (Parameter, SDKParameter),
    (LogEventResponse, SDKLogEvent),
    (StartBenchmarkRequest, SDKStartBenchmarkRequest),
    (BenchmarkDetails, SDKBenchmarkDetails),
    (StartBenchmarkResponse, SDKStartBenchmarkResponse),
    (FetchBenchmarkResponse, SDKFetchBenchmarkResponse),
    (FetchBenchmarksRequest, SDKFetchBenchmarksRequest),
    (BenchmarkTableRow, SDKBenchmarkTableRow),
    (FetchBenchmarksResponse, SDKFetchBenchmarksResponse),
    (AWSBenchmarkArguments, SDKAWSBenchmarkArguments),
    (LocalBenchmarkArguments, SDKLocalBenchmarkArguments),
    (FinalEvaluation, SDKFinalEvaluation),
    (AverageTaskBreakdown, SDKAverageTaskBreakdown),
    (FinalViewResponse, SDKFinalViewResponse),
    (S3UploadResultsResponse, SDKS3ResultsResponse),
    (StopBenchmarkResponse, SDKStopBenchmarkResponse),
    (ShedBenchmarkRequest, SDKShedBenchmarkRequest),
    (ShedBenchmarkResponse, SDKShedBenchmarkResponse),
    (ProjectCreateRequest, SDKProjectCreateRequest),
    (NewProjectRequest, SDKNewProjectRequest),
    (ProjectResponse, SDKProjectResponse),
    (ProjectsResponse, SDKProjectsResponse),
    (ProjectCostRow, SDKProjectCostRow),
    (ProjectRun, SDKProjectRun),
    (CostsByProjectResponse, SDKCostsByProjectResponse),
    (MonthModelCost, SDKMonthModelCost),
    (ProjectModelCosts, SDKProjectModelCosts),
    (RunResourceCost, SDKRunResourceCost),
    (RunCosts, SDKRunCosts),
    (ProjectBudget, SDKProjectBudget),
    (GatewaySessionRequest, SDKGatewaySessionRequest),
    (GatewaySessionResponse, SDKGatewaySessionResponse),
    (BenchmarkDefinitionResponse, SDKBenchmarkDefinitionResponse),
    (BenchmarkDefinitionsResponse, SDKBenchmarkDefinitionsResponse),
    (DatasetResponse, SDKDatasetResponse),
    (DatasetsResponse, SDKDatasetsResponse),
    (BlobResponse, SDKBlobResponse),
    (ManifestAuthor, SDKManifestAuthor),
    (ManifestInfo, SDKManifestInfo),
    (ManifestTask, SDKManifestTask),
    (ManifestFile, SDKManifestFile),
    (MissingBlobsResponse, SDKMissingBlobsResponse),
    (DatasetTaskResponse, SDKDatasetTaskResponse),
    (DatasetTasksPage, SDKDatasetTasksPage),
    (RescoreBenchmarkResponse, SDKRescoreBenchmarkResponse),
    (DatasetTaskDownloadResponse, SDKDatasetTaskDownloadResponse),
    (DatasetVersionResponse, SDKDatasetVersionResponse),
    (DatasetVersionDetailResponse, SDKDatasetVersionDetailResponse),
    (DatasetVersionsResponse, SDKDatasetVersionsResponse),
    (RetryOrResumeBenchmarkResponse, SDKRetryResponse),
    (RegradeBenchmarkRequest, SDKRegradeBenchmarkRequest),
    (RegradeBenchmarkResponse, SDKRegradeBenchmarkResponse),
    (BenchmarkStatusEntry, SDKBenchmarkStatusEntry),
    (BenchmarkStatusResponse, SDKBenchmarkStatusResponse),
    (SchedulerActiveEntryResponse, SDKSchedulerActiveEntryResponse),
    (SchedulerOverviewResponse, SDKSchedulerOverviewResponse),
    (SchedulerPoolResponse, SDKSchedulerPoolResponse),
    (SchedulerSummaryResponse, SDKSchedulerSummaryResponse),
    (SchedulerWaitingEntryResponse, SDKSchedulerWaitingEntryResponse),
    (SingleBenchmarkResponse, SDKSingleBenchmarkResponse),
    (RunErrorHistoryPage, SDKRunErrorHistoryPage),
    (TaskErrorEvent, SDKTaskErrorEvent),
    (TaskSummary, SDKTaskSummary),
    (TasksResponse, SDKTasksResponse),
    (TaskBreakdown, SDKTaskBreakdown),
    (SingleTaskResponse, SDKSingleTaskResponse),
    (TaskArtifactsResponse, SDKTaskArtifactsResponse),
    (AgentEntry, SDKAgentEntry),
    (AgentsResponse, SDKAgentsResponse),
    (AgentDownloadURLResponse, SDKAgentDownloadURLResponse),
    (BenchmarkServiceEntry, SDKBenchmarkServiceEntry),
    (BenchmarkServiceHealth, SDKBenchmarkServiceHealth),
    (BenchmarkServicesRequest, SDKBenchmarkServicesRequest),
    (BenchmarkServicesResponse, SDKBenchmarkServicesResponse),
    (BenchmarkServiceCatalogResponse, SDKBenchmarkServiceCatalogResponse),
    (FetchBenchmarkTasksRequest, SDKFetchBenchmarkTasksRequest),
    (VerifyTaskIdsResponse, SDKTaskIDsResponse),
    (AnalyzeBenchmarkRequest, SDKAnalyzeBenchmarkRequest),
    (FetchBenchmarkMetadataResponse, SDKFetchBenchmarkMetadataResponse),
)
INTERNAL_ROUTES = {
    ("/access-keys", "get"),
    ("/models", "get"),
    ("/admin/access", "get"),
    ("/admin/access", "post"),
    ("/admin/overview", "get"),
    ("/admin/live", "get"),
    ("/admin/orgs", "get"),
    ("/admin/orgs/{org_id}", "get"),
    ("/admin/totals", "get"),
    ("/admin/runs/{run_id}", "get"),
    ("/admin/explore", "get"),
    ("/admin/explore/breakdown", "get"),
    ("/admin/explore/options", "get"),
    ("/admin/explore/runs", "get"),
    ("/admin/incidents", "get"),
    ("/admin/incidents", "post"),
    ("/admin/incidents/{incident_id}/updates", "post"),
    ("/admin/members", "get"),
    ("/agents/{name}/contract", "get"),
    ("/org/explore", "get"),
    ("/org/explore/breakdown", "get"),
    ("/org/explore/options", "get"),
    ("/org/explore/runs", "get"),
    ("/secrets/usage", "get"),
    ("/benchmarks/{benchmark_id}/archive", "post"),
    ("/benchmarks/{benchmark_id}/restore", "post"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads", "get"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads/{upload_id}", "put"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads/{upload_id}", "get"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads/{upload_id}/events", "get"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads/{upload_id}/form", "post"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads/{upload_id}/complete", "post"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads/{upload_id}/tasks", "get"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads/{upload_id}/publish", "post"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/uploads/{upload_id}/cancel", "post"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}/search", "get"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}/tasks/{task_id}/files", "get"),
    ("/v1/benchmarks/{benchmark}/datasets/{name}/versions/{ref}/tasks/{task_id}/preview", "get"),
    ("/benchmarks/{benchmark_id}/monitor/tasks", "get"),
    ("/benchmarks/{benchmark_id}/monitor/stop-receipt", "get"),
    ("/monitor/runs", "get"),
    ("/benchmarks/{benchmark_id}/tasks/{task_id}/native-output/files", "get"),
    ("/benchmarks/{benchmark_id}/tasks/{task_id}/native-output/file", "get"),
    ("/benchmarks/{benchmark_id}/tasks/{task_id}/checkpoints", "get"),
    ("/benchmarks/{benchmark_id}/tasks/{task_id}/trajectory", "get"),
    ("/benchmarks/{benchmark_id}/artifacts/preview", "get"),
    ("/costs/by-email", "get"),
    ("/costs/model-by-project", "get"),
    ("/costs/project-daytona", "get"),
    ("/costs/daytona-unmatched", "get"),
    ("/costs/sandbox-rows", "get"),
    ("/costs/project-sandbox", "get"),
    ("/costs/runs/{run_id}/reported", "post"),
    ("/costs/runs/{run_id}", "get"),
    ("/costs/runs/{run_id}/attempts/{attempt_id}", "get"),
    ("/costs/month-to-date", "get"),
    ("/billing/org", "get"),
    ("/billing/org", "post"),
    ("/orgs/members/{email}", "patch"),
    ("/projects/{handle}/archive", "post"),
    ("/projects/{handle}/unarchive", "post"),
    ("/project-key-directory", "get"),
    ("/project-limits", "get"),
    ("/auth/cli", "get"),
    ("/aws-runtime", "get"),
    ("/health", "get"),
    ("/health/ready", "get"),
    ("/.well-known/openid-configuration", "get"),
    ("/.well-known/jwks.json", "get"),
    ("/secrets", "get"),
    ("/secrets/{name}", "put"),
    ("/secrets/{name}", "delete"),
    ("/projects/by-id/{project_id}", "get"),
    ("/limit-requests", "get"),
    ("/projects/by-id/{project_id}/limit", "put"),
    ("/projects/by-id/{project_id}/budget", "get"),
    ("/projects/by-id/{project_id}/budget-spend", "get"),
    ("/projects/by-id/{project_id}/key-limits", "get"),
    ("/projects/by-id/{project_id}/key-limits/{key_id}", "put"),
    ("/projects/by-id/{project_id}/key-limits/{key_id}", "delete"),
    ("/projects/by-id/{project_id}/limit-requests", "post"),
    ("/projects/by-id/{project_id}/limit-requests", "get"),
    ("/projects/by-id/{project_id}/limit-requests/{request_id}/{decision}", "post"),
    ("/raw-key-links", "get"),
    ("/raw-key-links", "put"),
    ("/raw-key-links", "delete"),
    ("/key-requests", "get"),
    ("/projects/by-id/{project_id}/key-requests", "post"),
    ("/projects/by-id/{project_id}/key-requests/{request_id}/{decision}", "post"),
    ("/gateway-services", "get"),
    ("/gateway-services", "post"),
    ("/gateway-services/{service_id}", "get"),
    ("/projects/by-id/{project_id}/keys", "get"),
    ("/projects/by-id/{project_id}/keys/{key_id}", "get"),
    ("/projects/by-id/{project_id}/keys/{key_id}/revoke", "post"),
    ("/projects/by-id/{project_id}/personal-keys", "post"),
    ("/projects/by-id/{project_id}/personal-keys/{key_id}/collect", "post"),
    ("/projects/by-id/{project_id}/personal-keys/{key_id}/rotate", "post"),
    ("/projects/by-id/{project_id}/personal-keys/{key_id}/revoke", "post"),
    ("/projects/by-id/{project_id}/service-keys", "post"),
    ("/projects/by-id/{project_id}/service-keys/{key_id}/collect", "post"),
    ("/projects/by-id/{project_id}/service-keys/{key_id}/rotate", "post"),
    ("/projects/by-id/{project_id}/gateway-key-eligibility", "get"),
    ("/remote-grader/registrations", "post"),
    ("/remote-grader/registrations/{registration_id}/lease", "post"),
    ("/remote-grader/registrations/{registration_id}/stop", "post"),
}


TRACKER_ONLY_FIELDS: dict[type[BaseModel], set[str]] = {
    StartBenchmarkRequest: {
        "model_keys",
        "properties",
        "custom_benchmark_service",
        "sandbox_provider_secret_name",
        "service_auth_header_name",
        "service_auth_secret_name",
    },
    FetchBenchmarkTasksRequest: {"custom_benchmark_service"},
    FetchBenchmarksRequest: {"q", "archived"},
    BenchmarkTableRow: {"archived_at"},
    BenchmarkDefinitionResponse: {"dataset_count"},
    DatasetResponse: {"newest_version"},
    OrganizationsResponse: {"usage_token"},
    IdentityResponse: {"own_model_keys"},
    AWSBenchmarkArguments: {"model_keys"},
    LocalBenchmarkArguments: {"model_keys"},
}

TRACKER_ONLY_NESTED_FIELDS: dict[type[BaseModel], dict[str, Any]] = {
    FetchBenchmarksResponse: {"benchmarks": {"__all__": {"archived_at"}}},
}

SDK_OPTIONAL_FIELDS: dict[type[BaseModel], set[str]] = {
    DatasetResponse: {"id"},
    StartBenchmarkRequest: {"sandbox_provider"},
}

SDK_OMITTED_EMPTY_FIELDS: dict[type[BaseModel], dict[str, set[str]]] = {
    FinalViewResponse: {"benchmark_arguments": {"agent_attempts"}},
}


def load_fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.mark.description(
    "Each canonical fixture parses in both the SDK and Tracker models and dumps back to the same payload."
)
@pytest.mark.parametrize(
    ("name", "key", "tracker_model", "sdk_model"),
    [
        ("start.json", "request", StartBenchmarkRequest, SDKStartBenchmarkRequest),
        ("start.json", "response", StartBenchmarkResponse, SDKStartBenchmarkResponse),
        ("fetch.json", "response", FetchBenchmarkResponse, SDKFetchBenchmarkResponse),
        ("list.json", "request", FetchBenchmarksRequest, SDKFetchBenchmarksRequest),
        ("list.json", "response", FetchBenchmarksResponse, SDKFetchBenchmarksResponse),
        ("project_budget.json", "over_limit", ProjectBudget, SDKProjectBudget),
        ("project_budget.json", "uncapped", ProjectBudget, SDKProjectBudget),
        ("results.json", "inline", FinalViewResponse, SDKFinalViewResponse),
        ("results.json", "s3", S3UploadResultsResponse, SDKS3ResultsResponse),
        ("stop.json", "response", StopBenchmarkResponse, SDKStopBenchmarkResponse),
        ("retry_resume.json", "response", RetryOrResumeBenchmarkResponse, SDKRetryResponse),
        ("regrade.json", "request", RegradeBenchmarkRequest, SDKRegradeBenchmarkRequest),
        ("regrade.json", "response", RegradeBenchmarkResponse, SDKRegradeBenchmarkResponse),
    ],
)
def test_sdk_and_tracker_accept_canonical_fixture(
    name: str,
    key: str,
    tracker_model: type[BaseModel],
    sdk_model: type[BaseModel],
) -> None:
    payload = load_fixture(name)[key]
    tracker_value = tracker_model.model_validate(payload)
    sdk_value = sdk_model.model_validate(payload)

    assert isinstance(tracker_value, tracker_model)
    assert isinstance(sdk_value, sdk_model)
    tracker_only = TRACKER_ONLY_NESTED_FIELDS.get(tracker_model) or TRACKER_ONLY_FIELDS.get(tracker_model, set())
    assert tracker_value.model_dump(mode="json", warnings=False, exclude=tracker_only) == payload
    sdk_omitted = SDK_OMITTED_EMPTY_FIELDS.get(tracker_model, {})
    assert sdk_value.model_dump(mode="json", exclude=sdk_omitted) == payload


@pytest.mark.description("Matching SDK and Tracker wire models have the same fields with the same defaults.")
@pytest.mark.parametrize(("tracker_model", "sdk_model"), MODEL_PAIRS)
def test_sdk_and_tracker_wire_models_have_the_same_fields(
    tracker_model: type[BaseModel], sdk_model: type[BaseModel]
) -> None:
    tracker_schema = tracker_model.model_json_schema()
    sdk_schema = sdk_model.model_json_schema()
    tracker_properties = {
        name: tracker_schema["properties"][name]
        for name, field in tracker_model.model_fields.items()
        if not field.exclude and name not in TRACKER_ONLY_FIELDS.get(tracker_model, set())
    }
    sdk_properties = {
        name: sdk_schema["properties"][name] for name, field in sdk_model.model_fields.items() if not field.exclude
    }
    assert tracker_properties.keys() == sdk_properties.keys()
    assert (
        set(tracker_schema.get("required", []))
        & tracker_properties.keys() - SDK_OPTIONAL_FIELDS.get(tracker_model, set())
        == set(sdk_schema.get("required", [])) & sdk_properties.keys()
    )

    for name in tracker_properties:
        tracker_property = _normalized_wire_schema(tracker_properties[name])
        sdk_property = _normalized_wire_schema(sdk_properties[name])
        if name in SDK_OPTIONAL_FIELDS.get(tracker_model, set()):
            assert sdk_property == {"anyOf": [tracker_property, {"type": "null"}]}
            assert sdk_model.model_fields[name].default is None
            continue
        if tracker_model is FinalViewResponse and name == "final_evaluation":
            tracker_ref = tracker_property["anyOf"][0]["$ref"].rsplit("/", 1)[-1]
            sdk_ref = sdk_property["anyOf"][0]["$ref"].rsplit("/", 1)[-1]
            assert tracker_property == {"anyOf": [{"$ref": f"#/$defs/{tracker_ref}"}, {"type": "null"}]}
            assert sdk_property == {"anyOf": [{"$ref": f"#/$defs/{sdk_ref}"}, {"type": "null"}]}
            assert _normalized_wire_schema(tracker_schema["$defs"][tracker_ref]["properties"]) == (
                _normalized_wire_schema(sdk_schema["$defs"][sdk_ref]["properties"])
            )
        else:
            assert tracker_property == sdk_property

        tracker_field = tracker_model.model_fields[name]
        sdk_field = sdk_model.model_fields[name]
        if tracker_field.is_required() or (tracker_field.default_factory and sdk_field.default_factory):
            continue
        tracker_default = tracker_field.get_default(call_default_factory=True)
        sdk_default = sdk_field.get_default(call_default_factory=True)
        assert _normalized_default(tracker_default) == _normalized_default(sdk_default)


@pytest.mark.description("The start priority override is optional and strictly validated.")
@pytest.mark.parametrize("model", [StartBenchmarkRequest, SDKStartBenchmarkRequest])
def test_start_priority_override_is_optional_and_strict(model: type[BaseModel]) -> None:
    payload = load_fixture("start.json")["request"]
    default_request = cast(
        StartBenchmarkRequest | SDKStartBenchmarkRequest,
        model.model_validate(payload),
    )

    assert default_request.priority is None

    for priority in range(5):
        accepted = cast(
            StartBenchmarkRequest | SDKStartBenchmarkRequest,
            model.model_validate({**payload, "sandbox_provider": "modal", "priority": priority}),
        )
        assert accepted.priority == priority

    for invalid in (False, True, "1", -1, 5):
        with pytest.raises(ValidationError):
            model.model_validate({**payload, "sandbox_provider": "modal", "priority": invalid})


@pytest.mark.description("`client.runs.start` sends a body and API key header the Tracker start route accepts.")
async def test_sdk_start_matches_tracker_api_key_contract() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        started = StartBenchmarkRequest.model_validate(payload)

        assert started.concurrency == 5
        assert not {"sandbox_provider", "custom_benchmark_service"} & started.model_fields_set
        assert request.headers["x-api-key"] == "vals-key"
        assert "authorization" not in request.headers
        assert "sandbox_provider_secret_name" not in payload
        return httpx.Response(200, json=load_fixture("start.json")["response"])

    async with ValkyrieClient(
        ValkyrieConfig.model_validate({"api_key": "vals-key", "url": "https://tracker.test"}),
        transport=httpx.MockTransport(handler),
    ) as client:
        await client.runs.start("sweagent", "swebench")


@pytest.mark.description("`client.costs` sends a date and a datetime as bounds the Tracker cost window accepts.")
async def test_sdk_costs_send_bounds_the_tracker_accepts() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        window = {"start": "2026-06-01T00:00:00Z", "end": "2026-12-01T00:00:00Z"}
        if request.url.path == "/costs/by-project":
            return httpx.Response(200, json={**window, "rows": [], "runs": []})
        return httpx.Response(
            200, json={**window, "months": [], "unattributed_usd": 0.0, "through": "2026-11-16T09:30:00Z"}
        )

    async with ValkyrieClient(
        ValkyrieConfig(url="https://tracker.test"), transport=httpx.MockTransport(handler)
    ) as client:
        await client.costs.by_project(date(2026, 6, 1), datetime(2026, 12, 1, tzinfo=UTC))
        await client.costs.project_model("alpha", date(2026, 6, 1), datetime(2026, 12, 1, tzinfo=UTC))

    bound = TypeAdapter(WindowBound)
    assert [request.url.path for request in requests] == ["/costs/by-project", "/costs/project-model"]
    for request in requests:
        assert bound.validate_python(request.url.params["start"]) == date(2026, 6, 1)
        assert bound.validate_python(request.url.params["end"]) == datetime(2026, 12, 1, tzinfo=UTC)
    assert requests[1].url.params["project"] == "alpha"


def _normalized_wire_schema(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _normalized_wire_schema(item)
            for key, item in value.items()
            if key not in {"default", "description", "format", "title"}
        }
    if isinstance(value, list):
        return [_normalized_wire_schema(item) for item in value]
    return value


def _normalized_default(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    return value


@pytest.mark.description(
    "Every event in the fetch stream fixture parses into both the Tracker and SDK fetch response models unchanged."
)
def test_fetch_stream_fixture_matches_tracker_and_sdk_response_models() -> None:
    event = load_fixture("fetch.json")["sse"]

    assert event["event"] == ""
    tracker_value = FetchBenchmarkResponse.model_validate(event["data"])
    sdk_value = SDKFetchBenchmarkResponse.model_validate(event["data"])
    assert tracker_value.model_dump(mode="json") == event["data"]
    assert sdk_value.model_dump(mode="json") == event["data"]


@pytest.mark.description("Each SDK route's method, path, and response model match the Tracker OpenAPI schema.")
def test_tracker_routes_match_the_sdk_http_contract() -> None:
    schema = app.openapi()
    expected_methods: dict[str, set[str]] = {}
    for path, method, _names in ROUTES:
        expected_methods.setdefault(path, set()).add(method)
    for path, methods in expected_methods.items():
        assert set(schema["paths"][path]) == methods | {method for route, method in INTERNAL_ROUTES if route == path}

    for path, method, names in ROUTES:
        operation = schema["paths"][path][method]
        actual_parameters = {(parameter["name"], parameter["in"]) for parameter in operation.get("parameters", [])}
        if path in ("/benchmarks/{benchmark_id}/logs", "/benchmarks/{benchmark_id}/logs/stream"):
            assert ("expected_attempt_id", "query") in actual_parameters
            actual_parameters.remove(("expected_attempt_id", "query"))
        if path == "/benchmarks/{benchmark_id}/logs":
            assert ("tail", "query") in actual_parameters
            actual_parameters.remove(("tail", "query"))
        if path == "/benchmarks/{benchmark_id}/artifacts":
            assert ("inline", "query") in actual_parameters
            actual_parameters.remove(("inline", "query"))
        if path == "/orgs" and method == "get":
            assert ("include_usage_token", "query") in actual_parameters
            actual_parameters.remove(("include_usage_token", "query"))
        if path in ("/v1/benchmarks", "/v1/benchmarks/{benchmark}/datasets") and method == "get":
            for extra in ("archived", "q"):
                assert (extra, "query") in actual_parameters
                actual_parameters.remove((extra, "query"))
        if path == "/projects" and method == "get":
            for extra in ("archived", "q", "created_by"):
                assert (extra, "query") in actual_parameters
                actual_parameters.remove((extra, "query"))
        if path == "/agents" and method == "get":
            assert ("q", "query") in actual_parameters
            actual_parameters.remove(("q", "query"))
        expected_parameters = {(name, "path" if f"{{{name}}}" in path else "query") for name in names.split()}
        assert actual_parameters == expected_parameters

    start = schema["paths"]["/start-benchmark"]["post"]
    assert start["requestBody"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/StartBenchmarkRequest"
    }
    for path, model in (
        ("/analyze-benchmark/{benchmark_id}", "AnalyzeBenchmarkRequest"),
        ("/benchmark-services", "BenchmarkServicesRequest"),
        ("/fetch-benchmark-tasks", "FetchBenchmarkTasksRequest"),
        ("/regrade-benchmark/{benchmark_id}", "RegradeBenchmarkRequest"),
    ):
        operation = schema["paths"][path]["post"]
        assert operation["requestBody"]["content"]["application/json"]["schema"] == {
            "$ref": f"#/components/schemas/{model}"
        }

    retry = schema["paths"]["/retry-or-resume-benchmark/{benchmark_id}"]["post"]
    retry_schema_ref = retry["requestBody"]["content"]["application/json"]["schema"]["$ref"]
    retry_schema = schema["components"]["schemas"][retry_schema_ref.rsplit("/", 1)[-1]]
    retry_fixture = load_fixture("retry_resume.json")
    assert set(retry_schema["properties"]) == {
        *retry_fixture["body"],
        "benchmark_url",
        "lambda_function",
        "agent_release",
    }
    retry_properties = retry_schema["properties"]
    assert {
        name: (retry_properties[name]["type"], retry_properties[name]["default"])
        for name in ("task_ids", "service_headers", "secrets")
    } == {
        "task_ids": ("array", []),
        "service_headers": ("object", {}),
        "secrets": ("object", {}),
    }
    assert retry_properties["benchmark_url"]["anyOf"] == [{"type": "string"}, {"type": "null"}]
    assert retry_properties["lambda_function"]["anyOf"] == [{"type": "string", "minLength": 1}, {"type": "null"}]

    retry_parameters = {parameter["name"]: parameter for parameter in retry["parameters"]}
    assert retry_parameters["retry"]["schema"]["default"] == retry_fixture["query"]["retry"]
    assert retry_parameters["retry_mode"]["schema"]["default"] == retry_fixture["query"]["retry_mode"]
    assert retry_parameters["force"]["schema"] == {"type": "boolean", "default": False, "title": "Force"}
    assert {option.get("type") for option in retry_parameters["concurrency"]["schema"]["anyOf"]} == {
        "integer",
        "null",
    }
    assert isinstance(retry_fixture["query"]["concurrency"], int)

    fetch = schema["paths"]["/fetch-benchmark"]["get"]
    fetch_parameters = {parameter["name"]: parameter for parameter in fetch["parameters"]}
    assert fetch_parameters["connect"]["required"] is False
    assert fetch_parameters["connect"]["schema"] == {
        "type": "boolean",
        "default": False,
        "title": "Connect",
    }
    assert "default" not in retry_parameters["concurrency"]["schema"]

    status_parameters = {
        parameter["name"]: parameter for parameter in schema["paths"]["/benchmarks/status"]["get"]["parameters"]
    }
    assert status_parameters["ids"]["schema"]["default"] == ""

    task_parameters = {
        parameter["name"]: parameter
        for parameter in schema["paths"]["/benchmarks/{benchmark_id}/tasks"]["get"]["parameters"]
    }
    assert task_parameters["status"]["schema"]["default"] == ""
    assert task_parameters["sort"]["schema"]["enum"] == ["task_id", "started_at", "duration", "status", "last_log_at"]
    assert task_parameters["sort"]["schema"]["default"] == "started_at"
    assert task_parameters["sort_dir"]["schema"]["enum"] == ["asc", "desc"]
    assert task_parameters["sort_dir"]["schema"]["default"] == "desc"
    assert task_parameters["limit"]["schema"] == {
        "type": "integer",
        "maximum": 500,
        "minimum": 1,
        "default": 50,
        "title": "Limit",
    }
    assert task_parameters["offset"]["schema"] == {
        "type": "integer",
        "maximum": 9223372036854775807,
        "minimum": 0,
        "default": 0,
        "title": "Offset",
    }

    for path, method, parameter_name in (
        ("/fetch-benchmark", "get", "benchmark_id"),
        ("/retrieve-results", "get", "benchmark_id"),
        ("/preview-results", "get", "benchmark_id"),
        ("/stop-benchmark/{benchmark_id}", "post", "benchmark_id"),
        ("/retry-or-resume-benchmark/{benchmark_id}", "post", "benchmark_id"),
        ("/rescore-benchmark/{benchmark_id}", "post", "benchmark_id"),
        ("/regrade-benchmark/{benchmark_id}", "post", "benchmark_id"),
        ("/analyze-benchmark/{benchmark_id}", "post", "benchmark_id"),
        ("/check-results-exist", "get", "benchmark_id"),
        ("/fetch-benchmark-metadata/{benchmark_id}", "get", "benchmark_id"),
        ("/fetch-run-outputs/{benchmark_id}", "get", "benchmark_id"),
    ):
        operation = schema["paths"][path][method]
        parameter = next(item for item in operation["parameters"] if item["name"] == parameter_name)
        assert parameter["required"] is True
        assert parameter["schema"]["format"] == "uuid"

    for (path, method), model in RESPONSE_MODELS.items():
        response = schema["paths"][path][method]["responses"]["200"]["content"]["application/json"]["schema"]
        assert response == {"$ref": f"#/components/schemas/{model}"}

    policy_operations = schema["paths"]["/budget/models/{model_key}"]
    policy_request = policy_operations["patch"]["requestBody"]["content"]["application/json"]["schema"]
    assert policy_request == {"$ref": "#/components/schemas/BudgetPolicyUpdate"}
    reset_invalid = policy_operations["delete"]["responses"]["422"]
    assert reset_invalid["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/BudgetPolicyValidationError"
    }
    policy_controls = {
        "enabled",
        "tpm",
        "target",
        "count_cache_reads",
        "estimator",
        "running_estimator",
        "pacing_share",
        "pacing_refill_seconds",
    }
    policy_schemas = schema["components"]["schemas"]
    policy_update = policy_schemas["BudgetPolicyUpdate"]
    assert policy_update["additionalProperties"] is False
    assert set(policy_update["properties"]) == SDKBudgetPolicyUpdate.model_fields.keys() == policy_controls
    assert (
        set(policy_schemas["BudgetPolicySettings"]["properties"])
        == SDKBudgetPolicySettings.model_fields.keys()
        == policy_controls
    )
    for field, value in (("peak_percentile", 0.8), ("scale_learning_rate", 0.2), ("meter_window", "average")):
        with pytest.raises(ValidationError, match="extra_forbidden"):
            SDKBudgetPolicyUpdate.model_validate({field: value})
    with pytest.raises(ValidationError, match="string_pattern_mismatch"):
        SDKBudgetPolicyUpdate(estimator="simple")
    for estimator in ("trained", "opening-v2"):
        assert SDKBudgetPolicyUpdate(estimator=estimator).estimator == estimator

    fetch_content = schema["paths"]["/fetch-benchmark"]["get"]["responses"]["200"]["content"]
    assert (
        fetch_content["application/json"]["schema"]
        == fetch_content["text/event-stream"]["schema"]
        == {"$ref": "#/components/schemas/FetchBenchmarkResponse"}
    )
    result_schema = schema["paths"]["/retrieve-results"]["get"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ]
    assert {item["$ref"].rsplit("/", 1)[-1] for item in result_schema["anyOf"]} == {
        "FinalViewResponse",
        "S3UploadResultsResponse",
    }


@pytest.mark.description("Every Tracker route is either called by the SDK or listed in `INTERNAL_ROUTES`.")
def test_every_tracker_route_is_classified_as_sdk_supported_or_internal() -> None:
    schema = app.openapi()
    tracker_routes = {(path, method) for path, operations in schema["paths"].items() for method in operations}
    sdk_routes = {(path, method) for path, method, _names in ROUTES}

    assert tracker_routes == sdk_routes | INTERNAL_ROUTES


@pytest.mark.description("Final evaluation preserves Tracker's serialized string identifiers.")
def test_final_evaluation_preserves_serialized_string_ids() -> None:
    payload = load_fixture("results.json")["inline"]
    tracker_evaluation = FinalViewResponse.model_validate(payload).final_evaluation
    sdk_evaluation = SDKFinalViewResponse.model_validate(payload).final_evaluation

    assert tracker_evaluation is not None
    assert sdk_evaluation is not None
    tracker_wire = tracker_evaluation.model_dump(mode="json", warnings=False)
    sdk_wire = sdk_evaluation.model_dump(mode="json")
    for field in ("id", "org_id", "benchmark"):
        assert isinstance(tracker_wire[field], str)
        assert tracker_wire[field] == sdk_wire[field] == payload["final_evaluation"][field]
    assert tracker_wire == sdk_wire


@pytest.mark.description("The SDK and the Tracker list the same subcategories for each spend type.")
def test_sdk_and_tracker_allow_the_final_subcategories() -> None:
    expected = {
        "development": (
            "new_benchmark_generation",
            "new_benchmark_launch_runs",
            "post_launch_benchmark_update",
        ),
        "customer": ("report", "paid_run", "eval_server", "platform"),
        "internal": (
            "unpaid_leaderboard_run",
            "other_unpaid_run",
            "fellows_interns",
            "blog",
            "miscellaneous",
        ),
    }

    assert {spend_type.value: choices for spend_type, choices in SPEND_SUBCATEGORIES.items()} == expected
    assert {spend_type.value: choices for spend_type, choices in SDK_SPEND_SUBCATEGORIES.items()} == expected
