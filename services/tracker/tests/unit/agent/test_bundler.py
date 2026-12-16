import zipfile
from io import BytesIO
from pathlib import Path

import pytest

from pydantic import ValidationError

from tracker.agent.archive import read_agent_contract, validate_agent_archive
from tracker.agent.contract import get_contract_from_zip_bytes, read_agent_name
from tracker.agent.schemas import AgentConfig, AgentContract, OutputArtifact, validate_agent_name
from tracker.exceptions import BundlerError


@pytest.mark.description("Contract loading from agent zip archives.")
class TestGetContractFromZipBytes:
    @pytest.mark.description("An agent zip's YAML contract loads from its bytes.")
    @pytest.mark.parametrize("agent_name", ["agent-a", "library-alias"])
    def test_get_contract_from_zip_bytes_loads_yaml_contract(self, agent_name: str) -> None:
        zip_buffer = BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as zf:
            zf.writestr(
                f"{agent_name}/contract.yaml",
                """
name: agent-a
install_cmd: echo install
run_cmd: python run.py --problem {problem_statement_path} --model {model}
kwargs:
  model:
    type: str
    required: true
final_output: /tmp/final.txt
output_artifacts:
  - path: logs
    source: /tmp/logs
    required: false
secrets:
  API_KEY: API key
""",
            )

        contract = get_contract_from_zip_bytes(agent_name, zip_buffer.getvalue(), AgentConfig(model="gpt-4o"))

        assert contract.name == agent_name
        assert contract.model == "gpt-4o"
        assert contract.kwargs == {"model": "gpt-4o"}
        assert contract.install_cmd == "echo install"
        assert contract.run_cmd == "python run.py --problem {problem_statement_path} --model {model}"
        assert contract.final_output == "/tmp/final.txt"
        output_artifact = contract.output_artifacts[0]
        assert output_artifact == OutputArtifact(
            path="logs",
            source="/tmp/logs",
            required=False,
        )

        serialized_artifact = contract.model_dump(mode="json")["output_artifacts"][0]
        assert serialized_artifact["required"] is False
        assert contract.secrets == {"API_KEY": "API key"}

    @pytest.mark.description("Publishing, inspecting and running an agent reject oversized or aliased YAML contracts.")
    @pytest.mark.parametrize(
        ("extension", "extra", "error"),
        [
            (".yml", " " * 1024**2, "contract exceeds"),
            (".yaml", "base: &a {key: x}\nkwargs:\n  opt: {type: dict, required: false, default: *a}", "aliases"),
        ],
        ids=["large", "alias"],
    )
    def test_rejects_unsafe_agent_contracts(self, extension: str, extra: str, error: str) -> None:
        stream = BytesIO()
        with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(
                f"demo/contract{extension}",
                "name: demo\ninstall_cmd: 'true'\nrun_cmd: 'echo {problem_statement_path}'\n" + extra,
            )

        with pytest.raises(ValueError, match=error):
            validate_agent_archive(stream, "demo")
        with pytest.raises(ValueError, match=error):
            read_agent_contract(stream, "demo")
        with pytest.raises(BundlerError, match=error):
            get_contract_from_zip_bytes("demo", stream.getvalue(), AgentConfig())

    @pytest.mark.description("An agent zip without a contract reports the missing contract.")
    def test_get_contract_from_zip_bytes_reports_missing_contract(self) -> None:
        zip_buffer = BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as zf:
            zf.writestr("agent-a/README.md", "no contract")

        with pytest.raises(BundlerError, match="No contract file found"):
            get_contract_from_zip_bytes("agent-a", zip_buffer.getvalue(), AgentConfig())


@pytest.mark.description("Agent name validation for bundles and contracts.")
class TestAgentNameValidation:
    @pytest.mark.description("Valid agent names pass validation.")
    def test_validate_agent_name_accepts_valid(self) -> None:
        assert validate_agent_name("my-agent_1.0") == "my-agent_1.0"

    @pytest.mark.description("Invalid agent names fail validation.")
    def test_validate_agent_name_rejects_invalid(self) -> None:
        with pytest.raises(ValueError):
            validate_agent_name("bad name")

    @pytest.mark.description("An agent contract with an invalid name is rejected.")
    def test_agent_contract_rejects_invalid_name(self) -> None:
        with pytest.raises(ValidationError):
            AgentContract(name="bad name", install_cmd="true", run_cmd="echo {problem_statement_path}")


@pytest.mark.description("Agent name loading from contract files.")
class TestReadAgentNameFromContract:
    @pytest.mark.description("The agent name is read from its contract.")
    def test_read_agent_name_from_contract(self, tmp_path: Path) -> None:
        (tmp_path / "contract.yaml").write_text(
            'name: my_agent\ninstall_cmd: bash setup.sh\nrun_cmd: "agent --task {problem_statement_path}"\n'
        )

        assert read_agent_name(tmp_path) == "my_agent"

    @pytest.mark.description("Reading the name of an agent with no contract fails.")
    def test_read_agent_name_missing_contract(self, tmp_path: Path) -> None:
        with pytest.raises(BundlerError, match="No contract file found"):
            read_agent_name(tmp_path)

    @pytest.mark.description("Reading the name from a malformed contract fails.")
    def test_read_agent_name_malformed_contract(self, tmp_path: Path) -> None:
        (tmp_path / "contract.yaml").write_text("")

        with pytest.raises(BundlerError, match="expected a mapping"):
            read_agent_name(tmp_path)

    @pytest.mark.description("Reading the name from a contract missing required fields fails.")
    def test_read_agent_name_missing_required_fields(self, tmp_path: Path) -> None:
        (tmp_path / "contract.yaml").write_text("name: my_agent\n")

        with pytest.raises(BundlerError, match="Invalid contract file"):
            read_agent_name(tmp_path)
