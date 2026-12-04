"""Offline replay of the dependency-free OpenCode production-guard tests.

No OpenCode installation, npm install, real shell command under inspection,
systemctl, production path write, or global configuration change is performed.
The actual matrix lives in plugins/freerouter-production-guard/test/*.test.js.
"""
from pathlib import Path
import shutil
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]
PLUGIN = ROOT / "plugins/freerouter-production-guard"


def test_guard_node_matrix_offline():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required for the OpenCode Promise plugin test")
    completed = subprocess.run(
        [node, "--test", "test/policy.test.js"],
        cwd=PLUGIN,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "fail 0" in completed.stdout
