import stat
import zipfile
from typing import Any, BinaryIO

import yaml

from tracker import config
from tracker.archives import open_archive
from tracker.agent.schemas import AgentContract, AgentContractSummary

_MAX_CONTRACT_BYTES = 1024**2
_ALLOWED_COMPRESSION = (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)


class ArchiveLimitError(ValueError):
    pass


class _ContractLoader(yaml.SafeLoader):
    def fetch_alias(self) -> None:
        raise ValueError("Agent contracts cannot contain YAML aliases")


def read_contract_member(archive: zipfile.ZipFile, path: str) -> bytes:
    member = archive.getinfo(path)
    if member.file_size > _MAX_CONTRACT_BYTES:
        raise ArchiveLimitError(f"Agent contract exceeds {_MAX_CONTRACT_BYTES} bytes")
    if member.compress_type not in _ALLOWED_COMPRESSION:
        raise ValueError("Unsupported agent contract compression")
    with archive.open(member) as source:
        return source.read(_MAX_CONTRACT_BYTES)


def load_contract_yaml(content: bytes) -> Any:
    return yaml.load(content, Loader=_ContractLoader)


def validate_agent_archive(stream: BinaryIO, name: str) -> AgentContract:
    with open_archive(stream, limit_error=ArchiveLimitError) as archive:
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
                or member.compress_type not in _ALLOWED_COMPRESSION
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

        contents = [read_contract_member(archive, member.filename) for member in contract_members]
        expanded_bytes = sum(map(len, contents))
        if expanded_bytes > config.AGENT_ARCHIVE_MAX_EXPANDED_BYTES:
            raise ArchiveLimitError("Agent archive exceeds AGENT_ARCHIVE_MAX_EXPANDED_BYTES")
        for member in members:
            if member in contract_members:
                continue
            with archive.open(member) as source:
                while chunk := source.read(1024 * 1024):
                    expanded_bytes += len(chunk)
                    if expanded_bytes > config.AGENT_ARCHIVE_MAX_EXPANDED_BYTES:
                        raise ArchiveLimitError("Agent archive exceeds AGENT_ARCHIVE_MAX_EXPANDED_BYTES")

    contracts = [AgentContract.model_validate(load_contract_yaml(content)) for content in contents]
    stream.seek(0)
    return contracts[-1]


def read_agent_contract(stream: BinaryIO, name: str) -> AgentContractSummary:
    with open_archive(stream, limit_error=ArchiveLimitError) as archive:
        members = {member.filename for member in archive.infolist() if not member.is_dir()}
        path = next((path for path in (f"{name}/contract.yaml", f"{name}/contract.yml") if path in members), None)
        if path is None:
            raise ValueError("Agent archive must contain contract.yaml or contract.yml under its named root")
        contract = AgentContract.model_validate(load_contract_yaml(read_contract_member(archive, path)))
    return AgentContractSummary(
        name=contract.name,
        parameters={**contract.defaults, **contract.kwargs},
        secrets=contract.secrets,
    )
