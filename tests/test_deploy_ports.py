from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from nim_openai import deploy_ports


def test_frozen_deployment_is_the_default_source() -> None:
    deployment = deploy_ports.load_deployment()
    assert deploy_ports.config_path() == Path(
        __file__
    ).parents[1] / "config/deployment.example.json"
    assert deploy_ports.text_cdp_ports(deployment) == {
        "ph01": 8100,
        "vietnam01": 8102,
        "malaysia01": 8103,
        "thailand01": 8104,
    }
    assert deploy_ports.text_proxy_ports(deployment) == {
        "ph01": 8110,
        "vietnam01": 8111,
        "malaysia01": 8112,
        "thailand01": 8113,
    }
    assert deploy_ports.image_port_base(deployment) == 8300
    assert deploy_ports.monitor_ports(deployment) == {
        "dashboard": 8400,
        "api": 8401,
        "proxy": [8402, 8403, 8404],
        "cdp": [8405, 8406, 8407],
    }


def test_environment_selects_an_explicit_deployment_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    deployment = deploy_ports.load_deployment()
    deployment["components"]["text"]["ports"]["cdp"]["ph01"] = 8199
    path = tmp_path / "deployment.json"
    path.write_text(json.dumps(deployment), encoding="utf-8")
    monkeypatch.setenv(deploy_ports.CONFIG_ENV, str(path))
    assert deploy_ports.config_path() == path
    assert deploy_ports.text_cdp_port() == 8199


@pytest.mark.parametrize("port", [21000, 21240, 23999, 7999, 9000])
def test_production_rejects_worktree_and_out_of_range_ports(port: int) -> None:
    with pytest.raises(ValueError):
        deploy_ports.validate_production_port(port)


@pytest.mark.parametrize(
    "port", [8020, 8021, 8080, 8088, 8090, 8101, 8200, 8501, 8766, 8787, 8848]
)
def test_production_rejects_reserved_out_of_band_ports(port: int) -> None:
    with pytest.raises(ValueError, match="out-of-band"):
        deploy_ports.validate_production_port(port)


def test_nonproduction_is_an_explicit_rehearsal_escape_hatch() -> None:
    assert deploy_ports.validate_production_port(21240, allow_nonproduction=True) == 21240
    assert deploy_ports.validate_image_port_base(21240, allow_nonproduction=True) == 21240
    assert deploy_ports.validate_image_port_base(8300) == 8300
    with pytest.raises(ValueError):
        deploy_ports.validate_production_port(65536, allow_nonproduction=True)


def test_monitor_env_and_path_overrides(tmp_path: Path) -> None:
    result = subprocess.run(
        [
            "/home/pc/.pyenv/versions/3.13.14/bin/python3",
            "-c",
            "from ttft_monitor.config import *; "
            "print(DASHBOARD_PORT, API_PORT, PROXY_PORTS, CHROME_PORTS); "
            "print(LAB); print(SOURCE); print(XAUTHORITY)",
        ],
        cwd=Path(__file__).parents[1],
        env={
            **os.environ,
            "TTFT_MONITOR_DASHBOARD_PORT": "21001",
            "TTFT_MONITOR_API_PORT": "21002",
            "TTFT_MONITOR_PROXY_PORTS": "21003,21004,21005",
            "TTFT_MONITOR_CHROME_PORTS": "21006,21007,21008",
            "TTFT_MONITOR_LAB": str(tmp_path / "lab"),
            "TTFT_MONITOR_SOURCE": str(tmp_path / "source.yaml"),
            "TTFT_MONITOR_XAUTHORITY": str(tmp_path / "Xauthority"),
        },
        check=True,
        capture_output=True,
        text=True,
    )
    lines = result.stdout.splitlines()
    assert lines[0] == "21001 21002 (21003, 21004, 21005) (21006, 21007, 21008)"
    assert lines[1:] == [
        str(tmp_path / "lab"),
        str(tmp_path / "source.yaml"),
        str(tmp_path / "Xauthority"),
    ]
