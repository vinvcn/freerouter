"""Deployment and geographic-node configuration for the isolated monitor."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

LAB = Path.home() / ".local/share/nim-openai-lab/ttft-lab/continuous"
SOURCE = Path.home() / (
    ".local/share/io.github.clash-verge-rev.clash-verge-rev/clash-verge.yaml"
)
DASHBOARD_PORT = 21043
API_PORT = 21044
PROXY_PORTS = (21045, 21046, 21047)
CHROME_PORTS = (21048, 21049, 21050)
DISPLAY = ":99"
XAUTHORITY = Path.home() / ".local/share/nim-openai/xvfb/Xauthority"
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
