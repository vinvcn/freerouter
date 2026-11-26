from __future__ import annotations

import os
import stat
import subprocess
import sys
from pathlib import Path

from ttft_monitor.config import REGIONS, load_nodes


ROOT = Path(__file__).resolve().parents[1]


def test_monitor_discovers_nodes_without_historical_dashboard(tmp_path: Path) -> None:
    source = tmp_path / "subscription.yaml"
    source.write_text("""proxies:
  - {name: '🇭🇰 Hong Kong丨01', server: hk.example}
  - {name: '🇯🇵 Japan丨02', server: jp.example}
  - {name: 'Expire Date: 2099-01-01', server: info.example}
  - {name: 'Unknown丨01', server: unknown.example}
""")
    assert load_nodes(source) == [
        {"name": "🇭🇰 Hong Kong丨01", "region": "🇭🇰 Hong Kong", "region_zh": "香港"},
        {"name": "🇯🇵 Japan丨02", "region": "🇯🇵 Japan", "region_zh": "日本"},
    ]
    assert len(REGIONS) == 16


def test_systemd_installer_renders_isolated_user_unit(tmp_path: Path) -> None:
    unit_dir = tmp_path / "user-units"
    python = Path(sys.executable)
    subprocess.run(
        ["bash", "scripts/ttft-monitor-systemd.sh", "--render-only"],
        cwd=ROOT,
        env={**os.environ, "TTFT_MONITOR_UNIT_DIR": str(unit_dir)},
        check=True,
        capture_output=True,
        text=True,
    )
    unit = unit_dir / "ttft-egress-monitor.service"
    content = unit.read_text()
    assert stat.S_IMODE(unit.stat().st_mode) == 0o644
    assert f"WorkingDirectory={ROOT}" in content
    assert f"ExecStart={python} -m ttft_monitor serve" in content
    assert "WantedBy=default.target" in content
    assert "Wants=network-online.target nim-xvfb.service" in content
    assert "Restart=on-failure" in content
    assert "RestartSec=15" in content
    assert "TimeoutStopSec=30" in content
    assert "KillMode=control-group" in content
    for forbidden in ("nim-router", "nim-openai@", "nim-lifecycle", "21033"):
        assert forbidden not in content
    subprocess.run(
        ["systemd-analyze", "--user", "verify", str(unit)], check=True,
        capture_output=True, text=True,
    )
