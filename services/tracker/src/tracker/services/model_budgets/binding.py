import json
from hashlib import sha256
from typing import Literal
from uuid import UUID, uuid4

from tracker.clients import model_budget as budget_client
from tracker.clients.model_gateway import MODEL_GATEWAY_API_KEY, MODEL_GATEWAY_URL
from tracker.database.models import Benchmark
from tracker.secret_access import PROJECT_SERVICE_GATEWAY_SECRET_PREFIX, tenant_secret_prefix
from tracker.services.datasets.ref import HostedDataset
from tracker.types import AgentContractRequest, ModelBudgetBinding, ModelBudgetDispatchScope


def has_managed_binding(scope: ModelBudgetDispatchScope | None) -> bool:
    return scope is not None and scope.binding is not None and scope.binding.managed


def dispatch_scope(contract: AgentContractRequest, binding: ModelBudgetBinding | None) -> ModelBudgetDispatchScope:
    return ModelBudgetDispatchScope(
        selected_model=contract.model,
        agent_model=contract.kwargs.get("model"),
        inference_settings_attested=contract.inference_settings_attested,
        binding=binding,
    )


def workload_binding(
    benchmark: Benchmark,
    model_key: str | None,
    gateway_minter_id: UUID | None,
    *,
    managed: bool,
) -> ModelBudgetBinding:
    arguments = benchmark.arguments
    contract = arguments.contract
    dataset = arguments.dataset_ref
    release = contract.agent_release
    if (
        isinstance(dataset, HostedDataset)
        and dataset.dataset_id is not None
        and dataset.revision is not None
        and release is not None
        and release.archive_sha256 is not None
        and contract.inference_settings_attested
    ):
        fields = {
            "dataset_id": str(dataset.dataset_id),
            "dataset_revision": dataset.revision,
            "agent": contract.name,
            "allow_provider_tools": contract.allow_provider_tools,
            "egress_allowlist": contract.egress_allowlist,
            "install_egress": contract.install_egress,
            "isolate_agent_uid": contract.isolate_agent_uid,
            "archive_sha256": release.archive_sha256,
            "configuration": {key: value for key, value in contract.kwargs.items() if key != "model"},
        }
        digest = sha256(json.dumps(fields, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        workload_key = f"workload:v1:{digest}"
    else:
        workload_key = f"provisional:v1:{uuid4()}"
    gateway_source: Literal["dev", "prod"] | None = None
    if budget_client.GATEWAY_SOURCE == "dev":
        gateway_source = "dev"
    elif budget_client.GATEWAY_SOURCE == "prod":
        gateway_source = "prod"
    return ModelBudgetBinding(
        model_key=model_key,
        workload_key=workload_key,
        gateway_source=gateway_source,
        gateway_minter_id=gateway_minter_id,
        managed=managed,
    )


def _binding_matches_contract(benchmark: Benchmark, binding: ModelBudgetBinding) -> bool:
    contract = benchmark.arguments.contract
    if (
        not contract.inference_settings_attested
        or binding.model_key is None
        or binding.model_key != contract.model
        or contract.kwargs.get("model", contract.model) != contract.model
        or binding.gateway_source != budget_client.GATEWAY_SOURCE
        or binding.gateway_minter_id is None
    ):
        return False
    reference = (
        f"{tenant_secret_prefix(benchmark.org_id)}{PROJECT_SERVICE_GATEWAY_SECRET_PREFIX}{binding.gateway_minter_id}"
    )
    return (
        benchmark.arguments.selected_project_gateway_secret_ref == reference
        and contract.secrets.get(MODEL_GATEWAY_URL) == reference
        and contract.secrets.get(MODEL_GATEWAY_API_KEY) == reference
    )


def refresh_workload_binding(benchmark: Benchmark, *, gateway_credentials_changed: bool) -> None:
    arguments = benchmark.arguments
    previous = benchmark.model_budget_binding
    model_key = None
    minter_id = None
    contract = arguments.contract
    if (
        previous is not None
        and not gateway_credentials_changed
        and contract.inference_settings_attested
        and previous.model_key == contract.model
        and (previous.gateway_minter_id is None or _binding_matches_contract(benchmark, previous))
    ):
        model_key, minter_id = previous.model_key, previous.gateway_minter_id
    benchmark.model_budget_binding = workload_binding(
        benchmark, model_key, minter_id, managed=previous is not None and previous.managed
    )
