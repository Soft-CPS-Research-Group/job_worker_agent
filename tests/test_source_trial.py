import hashlib
import zipfile

import pytest

from worker_agent.union.archive import merge_job_results
from worker_agent.union.events import encode_event, parse_event
from worker_agent.union.source_trial import extract_snapshot, prepare_runtime_paths


def test_fresh_source_attempt_preserves_frozen_yaml_and_output_layout(tmp_path):
    job = tmp_path / "jobs" / "example"
    job.mkdir(parents=True)
    config = job / "config.resolved.yaml"
    frozen = b"tracking:\n  mlflow_enabled: false\n"
    config.write_bytes(frozen)
    args = ["--config", str(config), "--job_id", "example"]
    assert prepare_runtime_paths(tmp_path, "example", args) == job
    assert (tmp_path / "mlflow" / "mlruns").is_dir()
    assert not config.exists()
    assert (job / ".source-input.yaml").read_bytes() == frozen
    assert args == ["--config", str(job / ".source-input.yaml"), "--job_id", "example"]


def test_snapshot_verified_before_writing(tmp_path):
    archive = tmp_path / "src.zip"
    with zipfile.ZipFile(archive, "w") as output:
        source = zipfile.ZipInfo("run_experiment.py")
        source.external_attr = 0o100644 << 16
        output.writestr(source, "print('first')")
    root = tmp_path / "attempt"
    root.mkdir()
    with pytest.raises(ValueError, match="digest"):
        extract_snapshot(archive, "0" * 64, root)
    assert not list(root.iterdir())
    extract_snapshot(archive, hashlib.sha256(archive.read_bytes()).hexdigest(), root)
    assert (root / "run_experiment.py").read_text() == "print('first')"


def test_trial_preserves_host_metadata_and_rejects_log_receipts(tmp_path):
    report = encode_event("started", 1, {"verified_source_sha256": "a" * 64})
    assert parse_event("[algorithms] " + report) is None
    for name in ("results/marker", ".worker/private", "job_info.json"):
        p = tmp_path / "extracted/jobs/example" / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("from sandbox")
    merge_job_results(tmp_path / "extracted", tmp_path / "shared", "example", source_trial=True)
    dest = tmp_path / "shared/jobs/example"
    assert (dest / "results/marker").is_file()
    assert not (dest / ".worker").exists()
    assert not (dest / "job_info.json").exists()
