"""Deployment and geographic-node configuration for the isolated monitor."""

from __future__ import annotations

import os
import re
from pathlib import Path

import yaml

from nim_openai.deploy_ports import monitor_ports


def _path_env(name: str, default: Path) -> Path:
    return Path(os.environ.get(name, str(default))).expanduser()


def _port_env(name: str, default: int) -> int:
    return int(os.environ.get(name, str(default)))


def _ports_env(name: str, defaults: tuple[int, ...]) -> tuple[int, ...]:
    configured = os.environ.get(name)
    if configured is None:
        return defaults
    return tuple(int(port.strip()) for port in configured.split(",") if port.strip())


LAB = _path_env(
    "TTFT_MONITOR_LAB",
    Path.home() / ".local/share/nim-openai-lab/ttft-lab/continuous",
)
SOURCE = _path_env(
    "TTFT_MONITOR_SOURCE",
    Path.home()
    / ".local/share/io.github.clash-verge-rev.clash-verge-rev/clash-verge.yaml",
)
_MONITOR_PORTS = monitor_ports()
DASHBOARD_PORT = _port_env("TTFT_MONITOR_DASHBOARD_PORT", _MONITOR_PORTS["dashboard"])
API_PORT = _port_env("TTFT_MONITOR_API_PORT", _MONITOR_PORTS["api"])
PROXY_PORTS = _ports_env("TTFT_MONITOR_PROXY_PORTS", tuple(_MONITOR_PORTS["proxy"]))
CHROME_PORTS = _ports_env("TTFT_MONITOR_CHROME_PORTS", tuple(_MONITOR_PORTS["cdp"]))
DISPLAY = ":99"
XAUTHORITY = _path_env(
    "TTFT_MONITOR_XAUTHORITY",
    Path.home() / ".local/share/nim-openai/xvfb/Xauthority",
)
CYCLE_SECONDS = 1800
SLOT_SECONDS = CYCLE_SECONDS / 36
PROBE_TIMEOUT = 90.0
MAX_TOKENS = 150
IP_CHECK_TIMEOUT = 8.0
IP_VERIFICATION_URL = "https://api.ipify.org"
IP_VERIFICATION_FALLBACK_URL = "https://ifconfig.me/ip"
RECOVERY_ACTIONS = 2
RAW_DAYS = 30
INDEX_DAYS = 90
GROUPS = ("MonitorLane0", "MonitorLane1", "MonitorLane2")

INFORMATIONAL = (" GB | ", "Traffic Reset:", "Expire Date:")
REGIONS = {
    "🇭🇰 Hong Kong": "香港",
    "🇯🇵 Japan": "日本",
    "🇸🇬 Singapore": "新加坡",
    "🇨🇳 Taiwan": "台湾",
    "🇺🇸 United States": "美国",
    "🇰🇷 South Korea": "韩国",
    "🇨🇦 Canada": "加拿大",
    "🇬🇧 Great Britain": "英国",
    "🇹🇷 Turkey": "土耳其",
    "🇳🇱 Netherlands": "荷兰",
    "🇫🇷 France": "法国",
    "🇩🇪 Germany": "德国",
    "🇻🇳 Vietnam": "越南",
    "🇲🇾 Malaysia": "马来西亚",
    "🇹🇭 Thailand": "泰国",
    "🇵🇭 Philippines": "菲律宾",
}


def region_of(name: str) -> str:
    return re.sub(r"\s*[丨|]\s*\d+$", "", name).strip()


def load_nodes(source: Path = SOURCE, *, all_variants: bool = True) -> list[dict[str, str]]:
    """Read geographic nodes without changing the subscription or production proxy."""
    raw = yaml.safe_load(source.read_text(encoding="utf-8")) or {}
    nodes = []
    for proxy in raw.get("proxies") or []:
        name = str(proxy.get("name") or "")
        region = region_of(name)
        if region not in REGIONS or any(x in name for x in INFORMATIONAL):
            continue
        if not all_variants and not re.search(r"[丨|]\s*01$", name):
            continue
        nodes.append({"name": name, "region": region, "region_zh": REGIONS[region]})
    order = {name: index for index, name in enumerate(REGIONS)}
    return sorted(nodes, key=lambda node: (order[node["region"]], node["name"]))
