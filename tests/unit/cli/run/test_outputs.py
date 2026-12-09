import io
import json
import tarfile
import zipfile
from pathlib import Path
from uuid import UUID

import click
import httpx
import pytest
from click.testing import CliRunner
from valkyrie.sdk.resources.artifacts import ArtifactsResource

from valkyrie.cli.run import outputs as outputs_module
from valkyrie.cli.run.outputs import files as artifacts, extract_run_outputs, download as outputs

from tests.unit.cli.conftest import MockTracker
from tests.unit.cli.factories import make_fetch_metadata, ok

_RUN_ID = UUID("123e4567-e89b-12d3-a456-426614174000")


@pytest.mark.description("Selected artifact paths match whole task IDs, including slashes, but not adjacent names.")
@pytest.mark.parametrize(
    ("task_id", "path", "matched"),
    [
        ("task", "task/result.txt", True),
        ("group/task", "group/task/result.txt", True),
        ("group/task", "group/task", True),
        ("group/task", "group/task-other/result.txt", False),
        ("group/task", "group/other/result.txt", False),
    ],
)
def test_selected_artifact_paths_match_task_id_boundaries(
    cli_runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    task_id: str,
    path: str,
    matched: bool,
) -> None:
    downloads: list[str] = []

    async def download(
        self: ArtifactsResource, run_id: UUID, output_dir: str | Path, *, path: str = "", attempts: bool = False
    ) -> Path:
        downloads.append(path)
        destination = Path(output_dir)
        destination.mkdir()
        (destination / "result.txt").write_text("result")
        return destination

    monkeypatch.setattr(ArtifactsResource, "download", download)
    output_dir = tmp_path / "selected"

    result = cli_runner.invoke(outputs, [str(_RUN_ID), path, "--task-ids", task_id, "--output", str(output_dir)])

    assert result.exit_code == (0 if matched else 1), result.output
    assert downloads == ([path] if matched else [])
    assert output_dir.exists() is matched
    if matched:
        assert (output_dir / "result.txt").read_text() == "result"
    else:
        assert "No artifacts found" in result.output


def _tar(files: dict[str, bytes], mode: str = "w") -> bytes:
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode=mode) as tar:
        for name, content in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))

    return archive.getvalue()


@pytest.mark.description("The default directory names the benchmark, agent and run. Selected task IDs reach Tracker.")
@pytest.mark.parametrize("json_output", [False, True])
def test_outputs_extract_into_a_named_directory_and_unpack_task_archives(
    tracker: MockTracker, cli_runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, json_output: bool
) -> None:
    nested = _tar({"nested.txt": b"nested contents"}, mode="w:gz")
    tracker.reply("GET", f"/fetch-benchmark-metadata/{_RUN_ID}", ok(make_fetch_metadata(_RUN_ID)))
    tracker.reply(
        "GET",
        f"/fetch-run-outputs/{_RUN_ID}",
        httpx.Response(200, content=_tar({"task-a/output.txt": b"run output", "task-a/artifacts.tar.gz": nested})),
    )
    monkeypatch.chdir(tmp_path)

    result = cli_runner.invoke(
        outputs, [str(_RUN_ID), "--task-ids", "task-a, task-b", *(["--json"] if json_output else [])]
    )

    assert result.exit_code == 0, result.output
    assert tracker.requested("GET", f"/fetch-run-outputs/{_RUN_ID}")[0].url.params.get_list("task_ids") == [
        "task-a",
        "task-b",
    ]

    output_dir = tmp_path / f"swebench_mini_sweagent_{_RUN_ID}"
    if json_output:
        assert json.loads(result.stdout) == {"run_id": str(_RUN_ID), "path": output_dir.name}
        assert "Extracting archives" in result.stderr
        assert "Unpacking 1 nested" in result.stderr
    else:
        assert f"Run outputs extracted to: {output_dir.name}" in result.output
    assert (output_dir / "task-a" / "output.txt").read_bytes() == b"run output"
    assert (output_dir / "task-a" / "artifacts" / "nested.txt").read_bytes() == b"nested contents"
    assert not (output_dir / "task-a" / "artifacts.tar.gz").exists()


@pytest.mark.description("Output extraction rejects paths that escape the archive.")
@pytest.mark.parametrize("nested", [False, True], ids=["outer-archive", "nested-archive"])
def test_extract_run_outputs_rejects_archive_traversal(nested: bool, tmp_path: Path) -> None:
    if nested:
        archive = _tar({"task/artifacts.tar.gz": _tar({"../../escaped.txt": b"escaped"}, mode="w:gz")})
        escaped_path = tmp_path / "output" / "escaped.txt"
    else:
        archive = _tar({"../escaped.txt": b"escaped"})
        escaped_path = tmp_path / "escaped.txt"

    with pytest.raises(tarfile.FilterError):
        extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

    assert not escaped_path.exists()


def _zip(files: dict[str, bytes], symlink: str | None = None) -> bytes:
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as zip_file:
        for name, content in files.items():
            zip_file.writestr(name, content)
        if symlink is not None:
            info = zipfile.ZipInfo(symlink)
            info.external_attr = (0o120777) << 16
            zip_file.writestr(info, "/etc/passwd")
    return archive.getvalue()


class TestExtractRunOutputsZip:
    @pytest.mark.description("A task holding both archives unpacks the zip and keeps the tarball as a file.")
    def test_both_archives_unpack_zip_and_keep_tarball(self, tmp_path: Path) -> None:
        tarball = _tar({"from_tar.txt": b"tar"}, mode="w:gz")
        archive = _tar(
            {
                "task/agent_output.zip": _zip({"result.txt": b"zip", "sub/deep.txt": b"deep"}),
                "task/agent_output.tar.gz": tarball,
            }
        )

        extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

        task = tmp_path / "output" / "task"
        assert (task / "agent_output" / "result.txt").read_bytes() == b"zip"
        assert (task / "agent_output" / "sub" / "deep.txt").read_bytes() == b"deep"
        assert not (task / "agent_output" / "from_tar.txt").exists()
        assert not (task / "agent_output.zip").exists()
        assert (task / "agent_output.tar.gz").read_bytes() == tarball

    @pytest.mark.description("Verifier tarballs beside a task or step zip still unpack.")
    def test_verifier_tarballs_beside_a_zip_unpack(self, tmp_path: Path) -> None:
        archive = _tar(
            {
                "task/agent_output.zip": _zip({"result.txt": b"zip"}),
                "task/agent_output.tar.gz": _tar({"result.txt": b"tar"}, mode="w:gz"),
                "task/verifier_output.tar.gz": _tar({"score.txt": b"1"}, mode="w:gz"),
                "task/steps/one/agent_output.zip": _zip({"step.txt": b"zip"}),
                "task/steps/one/agent_output.tar.gz": _tar({"step.txt": b"tar"}, mode="w:gz"),
                "task/steps/one/verifier_output.tar.gz": _tar({"step_score.txt": b"1"}, mode="w:gz"),
            }
        )

        extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

        task = tmp_path / "output" / "task"
        assert (task / "verifier_output" / "score.txt").read_bytes() == b"1"
        assert not (task / "verifier_output.tar.gz").exists()
        assert (task / "steps" / "one" / "verifier_output" / "step_score.txt").read_bytes() == b"1"
        assert not (task / "steps" / "one" / "verifier_output.tar.gz").exists()
        assert (task / "agent_output" / "result.txt").read_bytes() == b"zip"
        assert (task / "steps" / "one" / "agent_output" / "step.txt").read_bytes() == b"zip"

    @pytest.mark.description("A task ID with slashes unpacks its task and step zips instead of their tarballs.")
    def test_slash_task_ids_unpack_their_zips(self, tmp_path: Path) -> None:
        archive = _tar(
            {
                "group/task/agent_output.zip": _zip({"result.txt": b"zip"}),
                "group/task/agent_output.tar.gz": _tar({"result.txt": b"tar"}, mode="w:gz"),
                "group/task/steps/one/agent_output.zip": _zip({"step.txt": b"zip"}),
                "group/task/steps/one/agent_output.tar.gz": _tar({"step.txt": b"tar"}, mode="w:gz"),
            }
        )

        extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

        task = tmp_path / "output" / "group" / "task"
        assert (task / "agent_output" / "result.txt").read_bytes() == b"zip"
        assert not (task / "agent_output.zip").exists()
        assert (task / "agent_output.tar.gz").exists()
        assert (task / "steps" / "one" / "agent_output" / "step.txt").read_bytes() == b"zip"
        assert not (task / "steps" / "one" / "agent_output.zip").exists()

    @pytest.mark.description("A task holding only a zip unpacks it and removes the zip.")
    def test_zip_only_unpacks(self, tmp_path: Path) -> None:
        archive = _tar({"task/agent_output.zip": _zip({"result.txt": b"zip"})})

        extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

        assert (tmp_path / "output" / "task" / "agent_output" / "result.txt").read_bytes() == b"zip"
        assert not (tmp_path / "output" / "task" / "agent_output.zip").exists()

    @pytest.mark.description("A task holding only `agent_output.tar.gz` still unpacks the tarball.")
    def test_tarball_only_unpacks(self, tmp_path: Path) -> None:
        archive = _tar({"task/agent_output.tar.gz": _tar({"from_tar.txt": b"tar"}, mode="w:gz")})

        extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

        assert (tmp_path / "output" / "task" / "agent_output" / "from_tar.txt").read_bytes() == b"tar"
        assert not (tmp_path / "output" / "task" / "agent_output.tar.gz").exists()

    @pytest.mark.description("Unsafe zip entries are refused with an error and nothing escapes the output directory.")
    @pytest.mark.parametrize(
        "entries",
        [
            pytest.param({"../x": b"escaped"}, id="traversal"),
            pytest.param({"C:/x": b"drive"}, id="drive"),
            pytest.param({"result": b"one", "./result": b"two"}, id="same-path"),
            pytest.param({"Result": b"one", "result": b"two"}, id="case-insensitive-duplicate"),
            pytest.param(None, id="symlink"),
        ],
    )
    def test_unsafe_zip_entry_is_refused(self, tmp_path: Path, entries: dict[str, bytes] | None) -> None:
        zipped = _zip({}, symlink="link") if entries is None else _zip(entries)
        archive = _tar({"task/agent_output.zip": zipped})

        with pytest.raises(click.ClickException, match="Could not unpack task/agent_output.zip"):
            extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

        assert not (tmp_path / "output" / "task" / "agent_output").exists()
        assert not (tmp_path / "x").exists()

    @pytest.mark.description(
        "A second download into the same folder leaves the archives and edits of earlier downloads untouched."
    )
    def test_second_download_leaves_earlier_tasks_alone(self, tmp_path: Path) -> None:
        output = tmp_path / "output"
        first = _tar(
            {
                "task_a/agent_output.zip": _zip({"result.txt": b"zip"}),
                "task_a/agent_output.tar.gz": _tar({"result.txt": b"tar"}, mode="w:gz"),
            }
        )
        extract_run_outputs(io.BytesIO(first), output)
        edited = output / "task_a" / "agent_output" / "result.txt"
        edited.write_bytes(b"edited")

        extract_run_outputs(io.BytesIO(_tar({"task_b/agent_output.zip": _zip({"b.txt": b"b"})})), output)

        assert edited.read_bytes() == b"edited"
        assert (output / "task_a" / "agent_output.tar.gz").exists()
        assert (output / "task_b" / "agent_output" / "b.txt").read_bytes() == b"b"

    @pytest.mark.description("The zip extraction limits apply to the whole download, not to each zip.")
    def test_zip_limits_cover_the_whole_download(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(outputs_module, "MAX_ZIP_EXPANDED_BYTES", 6)
        archive = _tar(
            {
                "task_a/agent_output.zip": _zip({"a.txt": b"aaaa"}),
                "task_b/agent_output.zip": _zip({"b.txt": b"bbbb"}),
            }
        )

        with pytest.raises(click.ClickException, match="exceeds the extraction limits"):
            extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

    @pytest.mark.description(
        "A zip never writes through an `agent_output` path that already exists in the output folder."
    )
    def test_zip_refuses_existing_destination(self, tmp_path: Path) -> None:
        outside = tmp_path / "outside.txt"
        outside.write_bytes(b"untouched")
        destination = tmp_path / "output" / "task" / "agent_output"
        destination.mkdir(parents=True)
        (destination / "report").symlink_to(outside)
        archive = _tar({"task/agent_output.zip": _zip({"report": b"overwritten"})})

        with pytest.raises(click.ClickException, match="already exists"):
            extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

        assert outside.read_bytes() == b"untouched"

    @pytest.mark.description("Step zips are unpacked, and a zip outside a task or step folder stays a plain file.")
    def test_only_task_and_step_zips_unpack(self, tmp_path: Path) -> None:
        stray = _zip({"inner.txt": b"stray"})
        archive = _tar(
            {
                "task/steps/one/agent_output.zip": _zip({"step.txt": b"step"}),
                "task/artifacts/data/agent_output.zip": stray,
            }
        )

        extract_run_outputs(io.BytesIO(archive), tmp_path / "output")

        task = tmp_path / "output" / "task"
        assert (task / "steps" / "one" / "agent_output" / "step.txt").read_bytes() == b"step"
        assert (task / "artifacts" / "data" / "agent_output.zip").read_bytes() == stray
        assert not (task / "artifacts" / "data" / "agent_output").exists()


@pytest.mark.description("Run artifacts with --attempts lists the artifacts kept from attempts replaced by a retry.")
def test_artifacts_attempts_lists_kept_attempt_artifacts(tracker: MockTracker, cli_runner: CliRunner) -> None:
    kept = "task-a/attempt-1/vals_format/result.json"
    tracker.reply(
        "GET", f"/benchmarks/{_RUN_ID}/artifacts", httpx.Response(200, json={"artifacts": [{"path": kept, "size": 2}]})
    )

    result = cli_runner.invoke(artifacts, [str(_RUN_ID), "task-a", "--attempts"])

    assert result.exit_code == 0, result.output
    assert kept in result.output
    assert tracker.requested("GET", f"/benchmarks/{_RUN_ID}/artifacts")[0].url.params["attempts"] == "true"
