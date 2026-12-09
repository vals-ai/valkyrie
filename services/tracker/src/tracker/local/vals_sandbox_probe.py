import asyncio
import os
from pathlib import Path
from uuid import uuid4

from benchmark_service.sandbox import (
    ImageSource,
    Resources,
    SandboxCreateRequest,
    SandboxProvider,
    ValsSandboxProviderConfig,
)
from tracker.local.secrets import load_sandbox_provider_file


async def probe(provider: SandboxProvider, image: str) -> None:
    nonce = uuid4().hex
    sandbox = await provider.create_sandbox(
        SandboxCreateRequest(
            source=ImageSource(image=image),
            resources=Resources(vcpu=1, memory=2, disk=4),
            name=f"valkyrie-health-{nonce}",
            labels={"purpose": "valkyrie-health"},
            env_vars={},
            auto_stop_interval=5,
            create_timeout=180,
            network_block_all=True,
        )
    )
    try:
        async with asyncio.timeout(30):
            path = f"/tmp/valkyrie-health-{nonce}"
            await sandbox.upload_file(path, nonce.encode())
            result = await sandbox.exec(f"cat {path}", timeout=15)
            if result.exit_code != 0 or result.output != nonce or await sandbox.download_file(path) != nonce.encode():
                raise RuntimeError("Vals Sandbox envd round trip failed")
    finally:
        await provider.delete_sandbox(sandbox.id)


async def main() -> None:
    config = load_sandbox_provider_file(Path(os.environ["SANDBOX_PROVIDER_FILE"]), "vals_sandbox")
    if not isinstance(config, ValsSandboxProviderConfig):
        raise ValueError("Vals Sandbox provider is required")
    async with config.model_copy(update={"VALS_SANDBOX_TIMEOUT_SECONDS": 300}).create_provider() as provider:
        await probe(provider, os.environ["VALS_SANDBOX_PROBE_IMAGE"])


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception:
        raise SystemExit("Vals Sandbox API or envd round trip failed") from None
