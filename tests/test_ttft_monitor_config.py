from __future__ import annotations

import os
import stat
import subprocess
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
    root = tmp_path / "freerouter"
    unit_dir = root / "units/monitor/release-1"
    import sys

    python = tmp_path / "release-venv/bin/python"
    python.parent.mkdir(parents=True)
    python.symlink_to(sys.executable)
    subprocess.run(
        ["bash", "scripts/ttft-monitor-systemd.sh", "--render-only"],
        cwd=ROOT,
        env={
            **os.environ,
            "FREEROUTER_ROOT": str(root),
            "FREEROUTER_RELEASE": str(ROOT),
            "FREEROUTER_CURRENT": str(root / "current/monitor"),
            "FREEROUTER_COMPONENT": "monitor",
            "FREEROUTER_UNIT_DIR": str(unit_dir),
            "FREEROUTER_PYTHON": str(python),
            "TTFT_MONITOR_UNIT_DIR": str(tmp_path / "old-monitor-units"),
            "NIM_IMAGE_UNIT_DIR": str(tmp_path / "old-image-units"),
        },
        check=True,
        capture_output=True,
        text=True,
    )
    unit = unit_dir / "ttft-egress-monitor.service"
    content = unit.read_text()
    assert stat.S_IMODE(unit.stat().st_mode) == 0o644
    assert f"WorkingDirectory={root}/current/monitor" in content
    assert f"ExecStart={python} -m ttft_monitor serve" in content
    assert "WantedBy=default.target" in content
    assert "Wants=network-online.target nim-xvfb.service" in content
    assert "Restart=on-failure" in content
    assert "RestartSec=15" in content
    assert "TimeoutStopSec=30" in content
    assert "KillMode=control-group" in content
    assert f"ExecStartPre=/usr/bin/test -s {root}/runtime/monitor/nodes.json" in content
    assert f"ExecStartPre=/usr/bin/test -s {root}/runtime/text/xvfb/Xauthority" in content
    assert "TTFT_MONITOR_DASHBOARD_PORT=8400" in content
    assert "TTFT_MONITOR_API_PORT=8401" in content
    assert "TTFT_MONITOR_PROXY_PORTS=8402,8403,8404" in content
    assert "TTFT_MONITOR_CHROME_PORTS=8405,8406,8407" in content
    assert f"StandardOutput=append:{root}/logs/monitor.log" in content
    for forbidden in ("nim-router", "nim-openai@", "nim-lifecycle", "21033", ".pyenv"):
        assert forbidden not in content
    subprocess.run(
        ["systemd-analyze", "--user", "verify", str(unit)], check=True,
        capture_output=True, text=True,
    )


def test_monitor_render_requires_explicit_isolated_output(tmp_path: Path) -> None:
    real_unit_dir = Path.home() / ".config/systemd/user"
    result = subprocess.run(
        ["bash", "scripts/ttft-monitor-systemd.sh", "--render-only"],
        cwd=ROOT,
        env={
            **os.environ,
            "FREEROUTER_ROOT": str(tmp_path / "root"),
            "FREEROUTER_RELEASE": str(ROOT),
            "FREEROUTER_UNIT_DIR": str(real_unit_dir / "render-test"),
            "TTFT_MONITOR_UNIT_DIR": str(tmp_path / "unused"),
            "NIM_IMAGE_UNIT_DIR": str(tmp_path / "unused-images"),
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "refuses to write the real user unit directory" in result.stderr
    assert not (real_unit_dir / "render-test").exists()


def test_monitor_paths_can_be_overridden(tmp_path: Path) -> None:
    units = tmp_path / "units"
    xauthority = tmp_path / "custom-xauth"
    nodes = tmp_path / "custom-nodes.json"
    subprocess.run(
        ["bash", "scripts/ttft-monitor-systemd.sh", "--render-only"],
        cwd=ROOT,
        env={
            **os.environ,
            "FREEROUTER_ROOT": str(tmp_path / "root"),
            "FREEROUTER_RELEASE": str(ROOT),
            "FREEROUTER_UNIT_DIR": str(units),
            "TTFT_MONITOR_UNIT_DIR": str(tmp_path / "old-monitor"),
            "NIM_IMAGE_UNIT_DIR": str(tmp_path / "old-images"),
            "TTFT_MONITOR_XAUTHORITY": str(xauthority),
            "TTFT_MONITOR_NODES_FILE": str(nodes),
        },
        check=True,
        capture_output=True,
        text=True,
    )
    content = (units / "ttft-egress-monitor.service").read_text()
    assert f"Environment=TTFT_MONITOR_XAUTHORITY={xauthority}" in content
    assert f"ExecStartPre=/usr/bin/test -s {nodes}" in content
