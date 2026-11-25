from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from nim_openai.nebula_raf import NEBULA_RAF_INSTALL_JS


def test_nebula_raf_controller_is_targeted_and_reversible():
    if shutil.which("node") is None:
        pytest.skip("Node.js is needed for the browser API controller test")
    harness = Path(__file__).with_name("nebula_raf_control.test.cjs")
    result = subprocess.run(
        ["node", str(harness)],
        input=NEBULA_RAF_INSTALL_JS,
        text=True,
        capture_output=True,
        check=False,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert "all assertions passed" in result.stdout
