import stat
import zipfile
from typing import BinaryIO

import yaml

from tracker import config
from tracker.agent.schemas import AgentContract, AgentContractSummary


class ArchiveLimitError(ValueError):
    pass


def validate_agent_archive(stream: BinaryIO, name: str) -> AgentContract:
    with zipfile.ZipFile(stream) as archive:
        members = archive.infolist()
        if len(members) > config.AGENT_ARCHIVE_MAX_ENTRIES:
            raise ArchiveLimitError("Agent archive exceeds AGENT_ARCHIVE_MAX_ENTRIES")
        if sum(member.file_size for member in members) > config.AGENT_ARCHIVE_MAX_EXPANDED_BYTES:
            raise ArchiveLimitError("Agent archive exceeds AGENT_ARCHIVE_MAX_EXPANDED_BYTES")

        paths: dict[str, bool] = {}
        for member in members:
            path = member.filename.rstrip("/")
            parts = path.split("/")
            mode = member.external_attr >> 16
            if (
                member.orig_filename != member.filename
                or "\\" in path
                or ":" in path
                or any(part in {"", ".", ".."} for part in parts)
                or parts[0] != name
                or (len(parts) == 1 and not member.is_dir())
                or stat.S_IFMT(mode) not in {0, stat.S_IFREG, stat.S_IFDIR}
                or member.flag_bits & 1
                or path.casefold() in paths
            ):
                raise ValueError(f"Unsafe agent archive member: {member.filename!r}")
            paths[path.casefold()] = member.is_dir()
        for path in paths:
            parts = path.split("/")
            if any(paths.get("/".join(parts[:index])) is False for index in range(1, len(parts))):
                raise ValueError("Agent archive contains conflicting file and directory paths")

        contract_members = sorted(
            (
                member
                for member in members
                if member.filename in {f"{name}/contract.yaml", f"{name}/contract.yml"} and not member.is_dir()
            ),
            key=lambda member: member.filename.endswith("contract.yaml"),
        )
        if not contract_members:
            raise ValueError("Agent archive must contain contract.yaml or contract.yml under its named root")

        expanded_bytes = 0
        for member in members:
            with archive.open(member) as source:
                while chunk := source.read(1024 * 1024):
                    expanded_bytes += len(chunk)
                    if expanded_bytes > config.AGENT_ARCHIVE_MAX_EXPANDED_BYTES:
                        raise ArchiveLimitError("Agent archive exceeds AGENT_ARCHIVE_MAX_EXPANDED_BYTES")
        contracts = [AgentContract.model_validate(yaml.safe_load(archive.read(member))) for member in contract_members]

    stream.seek(0)
    return contracts[-1]


def read_agent_contract(stream: BinaryIO, name: str) -> AgentContractSummary:
    with zipfile.ZipFile(stream) as archive:
        members = {member.filename for member in archive.infolist() if not member.is_dir()}
        path = next((path for path in (f"{name}/contract.yaml", f"{name}/contract.yml") if path in members), None)
        if path is None:
            raise ValueError("Agent archive must contain contract.yaml or contract.yml under its named root")
        contract = AgentContract.model_validate(yaml.safe_load(archive.read(path)))
    return AgentContractSummary(
        name=contract.name,
        parameters={**contract.defaults, **contract.kwargs},
        secrets=contract.secrets,
    )
