import io
from pathlib import Path
from typing import Any, cast

from pydantic import ValidationError as PydanticValidationError

from tracker.archives import open_archive
from tracker.agent.archive import load_contract_yaml, read_contract_member
from tracker.agent.schemas import AgentConfig, AgentContract
from tracker.exceptions import BundlerError, ContractValidationError
from tracker.types import AgentContractRequest


def read_agent_name(agent_dir: Path) -> str:
    for ext in (".yaml", ".yml"):
        contract_file = agent_dir / f"contract{ext}"
        if contract_file.exists():
            data = load_contract_yaml(contract_file.read_bytes())
            if not isinstance(data, dict):
                raise BundlerError(f"Invalid contract file '{contract_file}': expected a mapping")
            try:
                return AgentContract(**cast(dict[str, Any], data)).name
            except PydanticValidationError as e:
                raise BundlerError(f"Invalid contract file '{contract_file}': {e}") from e

    raise BundlerError(f"No contract file found in agent directory '{agent_dir}'")


def get_contract_from_zip_bytes(agent_name: str, zip_bytes: bytes, agent_config: AgentConfig) -> AgentContractRequest:
    try:
        with open_archive(io.BytesIO(zip_bytes), limit_error=BundlerError) as archive:
            names = archive.namelist()
            for ext in (".yaml", ".yml"):
                path = f"{agent_name}/contract{ext}"
                if path in names:
                    content = read_contract_member(archive, path)
                    return _parse_contract(content, path, agent_config).model_copy(update={"name": agent_name})

            raise BundlerError(f"No contract file found in zip for agent '{agent_name}'")
    except BundlerError:
        raise
    except Exception as e:
        raise BundlerError(f"Failed to load contract from zip for agent '{agent_name}':\n{e}") from e


def _parse_yaml_contract(contract_path: Path, agent_config: AgentConfig) -> AgentContractRequest:
    return _parse_contract(contract_path.read_bytes(), "/".join(contract_path.parts[-2:]), agent_config)


def _parse_contract(content: bytes, contract_name: str, agent_config: AgentConfig) -> AgentContractRequest:
    try:
        contract_dict = load_contract_yaml(content)
        contract_dict.pop("provided", None)

        try:
            agent_contract = AgentContract(**contract_dict)
        except PydanticValidationError as e:
            raise ContractValidationError(e, context=f"Invalid contract `{contract_name}`") from e

        all_schema = {**agent_contract.defaults, **agent_contract.kwargs}

        user_values = {**agent_config.kwargs}
        if agent_config.model and "model" not in user_values:
            user_values["model"] = agent_config.model

        validated_kwargs = agent_contract.validate_kwargs(all_schema, user_values)

        request = AgentContractRequest(
            name=agent_contract.name,
            model=agent_config.model,
            kwargs={key: str(value) for key, value in validated_kwargs.items()},
            run_cmd=agent_contract.run_cmd,
            turns=agent_contract.turns,
            install_cmd=agent_contract.install_cmd,
            final_output=str(agent_contract.final_output) if agent_contract.final_output is not None else None,
            output_artifacts=agent_contract.output_artifacts,
            egress_allowlist=agent_contract.egress_allowlist,
            install_egress=agent_contract.install_egress,
            allow_provider_tools=agent_contract.allow_provider_tools,
            isolate_agent_uid=agent_contract.isolate_agent_uid,
            secrets=agent_contract.secrets,
        )
        request._model_default_kwargs = frozenset(
            name for name, param in agent_contract.kwargs.items() if param.matches_model_default
        )
        return request
    except ContractValidationError:
        raise
    except Exception as e:
        raise ValueError(f"Failed to parse YAML contract from `{contract_name}`:\n{e}") from e


def get_contract(contract_path: Path, agent_config: AgentConfig) -> AgentContractRequest:
    try:
        match contract_path.suffix:
            case ".yaml" | ".yml":
                return _parse_yaml_contract(contract_path, agent_config)
            case _:
                raise ValueError(f"Unsupported contract format: `{contract_path.suffix}`. Expected '.yaml' or '.yml'")
    except ValueError:
        raise
    except Exception as e:
        raise BundlerError(f"Failed to get contract from `{contract_path}`: {e}") from e
