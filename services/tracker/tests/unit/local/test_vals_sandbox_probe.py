from unittest.mock import AsyncMock, Mock

import pytest

from benchmark_service.sandbox import ExecResult
from tracker.local.vals_sandbox_probe import probe


@pytest.mark.description("The health probe checks exec and file transfer and deletes the sandbox even on failure.")
@pytest.mark.parametrize("transferred", [True, False])
async def test_probe_checks_round_trip_and_deletes_sandbox(transferred: bool) -> None:
    sandbox = AsyncMock(id="sandbox-id")
    sandbox.exec.side_effect = lambda *_args, **_kwargs: ExecResult(
        output=sandbox.upload_file.await_args.args[1].decode(), exit_code=0
    )
    sandbox.download_file.side_effect = lambda _path: sandbox.upload_file.await_args.args[1] if transferred else b""
    provider = Mock(create_sandbox=AsyncMock(return_value=sandbox), delete_sandbox=AsyncMock())

    if transferred:
        await probe(provider, "mirror:probe")
    else:
        with pytest.raises(RuntimeError, match="envd round trip failed"):
            await probe(provider, "mirror:probe")

    assert provider.create_sandbox.await_args.args[0].network_block_all
    path = sandbox.upload_file.await_args.args[0]
    sandbox.exec.assert_awaited_once_with(f"cat {path}", timeout=15)
    sandbox.download_file.assert_awaited_once_with(path)
    provider.delete_sandbox.assert_awaited_once_with("sandbox-id")
