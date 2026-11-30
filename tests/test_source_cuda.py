"""GPU regression test for the Union Algorithms container with staged runner tools."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import pytest

from worker_agent.union.source_trial import command


@pytest.mark.skipif(not os.environ.get("SOURCE_TRIAL_TOOLS"), reason="requires a GPU and the Union runner tools")
def test_offline_source_can_compute_on_cuda():
    tools = Path(os.environ["SOURCE_TRIAL_TOOLS"])
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        root.chmod(0o755)
        home = root / "home"
        home.mkdir()
        os.chown(home, 65534, 65534)
        config = root / "config.yaml"
        config.write_text("{}")
        argv = command(root, "cuda-smoke", ["--config", str(config)], home, tools)
        probe = """
import socket
import torch

assert torch.tensor([3, 7], device="cuda").sum().item() == 10
for family in (socket.AF_INET, socket.AF_INET6):
    try:
        socket.socket(family, socket.SOCK_STREAM)
    except PermissionError:
        continue
    raise AssertionError("IP socket available in an offline trial")
"""
        subprocess.run(
            [*argv, "--", sys.executable, "-I", "-c", probe],
            env={**os.environ, "HOME": str(home), "TMPDIR": str(home)},
            cwd=root, check=True, timeout=120,
        )
