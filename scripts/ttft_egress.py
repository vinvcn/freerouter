#!/usr/bin/env python3
"""Serial, single-browser TTFT measurements across Clash egress nodes.

All mutable state and credentials live below the lab runtime directory. The
production Clash configuration and NIM services are never modified.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import httpx
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from nim_openai.cdp import CDPClient  # noqa: E402
from nim_openai.config import Config  # noqa: E402
from nim_openai.tokens import TokenBroker  # noqa: E402
from nim_openai.upstream import UpstreamClient  # noqa: E402
from scripts.ttft_lab_bench import mint, payload_for, production_state, send  # noqa: E402
from scripts.egress_core import mihomo_binary  # noqa: E402

LAB = Path.home() / ".local/share/nim-openai-lab/ttft-lab/egress"
SOURCE = Path.home() / (
    ".local/share/io.github.clash-verge-rev.clash-verge-rev/clash-verge.yaml"
)
MIXED_PORT = 21035
API_PORT = 21034
CHROME_PORT = 21031
DASHBOARD_PORT = 21033
DISPLAY = ":98"
GROUP = "LabEgress"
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


def atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    temporary.replace(path)


def append_jsonl(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(value, ensure_ascii=False) + "\n")
        handle.flush()


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []
    records = []
    for line in lines:
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            records.append(value)
    return records


def region_of(name: str) -> str:
    return re.sub(r"\s*[丨|]\s*\d+$", "", name).strip()


def load_nodes(source: Path = SOURCE, *, all_variants: bool = True) -> list[dict[str, str]]:
    """Read real geographic nodes, excluding subscription information rows."""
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


def lab_config(source: Path, nodes: list[dict[str, str]]) -> dict[str, Any]:
    """Create an isolated proxy config; credentials never enter repo files."""
    raw = yaml.safe_load(source.read_text(encoding="utf-8")) or {}
    names = {node["name"] for node in nodes}
    proxies = [
        dict(proxy) for proxy in raw.get("proxies") or [] if proxy.get("name") in names
    ]
    return {
        "mixed-port": MIXED_PORT,
        "allow-lan": False,
        "bind-address": "127.0.0.1",
        "mode": "rule",
        "log-level": "info",
        "ipv6": False,
        "external-controller": f"127.0.0.1:{API_PORT}",
        "profile": {"store-selected": False, "store-fake-ip": False},
        "dns": {"enable": False},
        "proxies": proxies,
        "proxy-groups": [
            {"name": GROUP, "type": "select", "proxies": [n["name"] for n in nodes]}
        ],
        "rules": [f"MATCH,{GROUP}"],
    }


def select_nodes(
    nodes: list[dict[str, str]], *, regions: str = "", variants: str = "",
) -> list[dict[str, str]]:
    """Select an explicit second batch without rewriting the source config."""
    wanted_regions = {part.strip() for part in regions.split(",") if part.strip()}
    wanted_variants = {part.strip().zfill(2) for part in variants.split(",") if part.strip()}
    selected = []
    for node in nodes:
        if wanted_regions and node["region"] not in wanted_regions and node["region_zh"] not in wanted_regions:
            continue
        variant = re.search(r"[丨|]\s*(\d+)$", node["name"])
        if wanted_variants and (not variant or variant.group(1).zfill(2) not in wanted_variants):
            continue
        selected.append(node)
    if not selected:
        raise ValueError("node selection matched no geographic egress nodes")
    return selected


def prepare(
    source: Path = SOURCE, *, all_variants: bool = True,
    nodes: list[dict[str, str]] | None = None,
) -> list[dict[str, str]]:
    if nodes is None:
        nodes = load_nodes(source, all_variants=all_variants)
    if not nodes:
        raise RuntimeError("no geographic egress nodes found")
    LAB.mkdir(parents=True, exist_ok=True)
    (LAB / "logs").mkdir(exist_ok=True)
    (LAB / "results").mkdir(exist_ok=True)
    (LAB / "instances/egress-kimi").mkdir(parents=True, exist_ok=True)
    (LAB / "xvfb").mkdir(exist_ok=True)
    config = LAB / "mihomo.yaml"
    config.write_text(
        yaml.safe_dump(lab_config(source, nodes), allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    config.chmod(0o600)
    atomic_json(LAB / "nodes.json", nodes)
    instance = LAB / "instances/egress-kimi"
    atomic_json(
        instance / "playground-models.json",
        {"version": 1, "managed": True, "models": [Config.public_model]},
    )
    env = instance / "env"
    env.write_text(
        "\n".join(
            (
                "NIM_INSTANCE=egress-kimi",
                f"NIM_INSTANCE_DIR={instance}",
                f"NIM_PH_CHROME_PORT={CHROME_PORT}",
                f"NIM_PH_PROXY=http://127.0.0.1:{MIXED_PORT}",
                'NIM_NODE_LABEL="TTFT-EGRESS-LAB"',
                'NIM_INSTANCE_LABEL="egress-lab"',
                "NIM_CHROME_HEADLESS=0",
                'NIM_TAB_LABEL="TTFT egress lab | serial"',
                "NIM_FREEZE_IDLE=0",
                f"NIM_DISPLAY={DISPLAY}",
                f"NIM_IDLE_KEEPER_DIR={LAB / 'idle-keeper'}",
                f"NIM_PLAYGROUND_PAGES_FILE={instance / 'playground-models.json'}",
                "",
            )
        ),
        encoding="utf-8",
    )
    env.chmod(0o600)
    return nodes


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    position = (len(values) - 1) * fraction
    lower = math.floor(position)
    upper = math.ceil(position)
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


def summarize(records: list[dict[str, Any]], nodes: list[dict[str, str]]) -> dict[str, Any]:
    """Only successful measured requests contribute to latency rankings."""
    measured = [r for r in records if r.get("kind") == "measure"]
    by_node: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in measured:
        by_node[str(record.get("node"))].append(record)

    def aggregate(group: list[dict[str, Any]]) -> dict[str, Any]:
        good = [r for r in group if r.get("success") and r.get("ttft_ms") is not None]
        values = [float(r["ttft_ms"]) / 1000 for r in good]
        latest = group[-1] if group else None
        return {
            "samples": len(good),
            "attempts": len(group),
            "success_rate": round(len(good) / len(group), 3) if group else None,
            "latest_s": round(values[-1], 2) if values else None,
            "min_s": round(min(values), 2) if values else None,
            "median_s": round(statistics.median(values), 2) if values else None,
            "mean_s": round(statistics.mean(values), 2) if values else None,
            "p90_s": round(percentile(values, 0.9), 2) if values else None,
            "max_s": round(max(values), 2) if values else None,
            "last_error": (latest or {}).get("error"),
            "last_ts": (latest or {}).get("started_ts"),
        }

    node_rows = []
    for node in nodes:
        row = {**node, **aggregate(by_node[node["name"]])}
        node_rows.append(row)
    by_region: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in measured:
        by_region[str(record.get("region"))].append(record)
    region_rows = []
    for node in nodes:
        if any(row["region"] == node["region"] for row in region_rows):
            continue
        items = by_region[node["region"]]
        round_groups: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for record in items:
            round_groups[int(record.get("round") or 0)].append(record)
        region_rows.append({
            "region": node["region"],
            "region_zh": node["region_zh"],
            **aggregate(items),
            "rounds": [
                {
                    "round": round_number,
                    **aggregate(round_groups[round_number]),
                }
                for round_number in sorted(round_groups)
            ],
        })
    ranked = sorted(
        (row for row in node_rows if row["attempts"]),
        key=lambda row: (
            -(row["success_rate"] or 0),
            row["median_s"] if row["median_s"] is not None else math.inf,
            row["p90_s"] if row["p90_s"] is not None else math.inf,
        ),
    )
    for index, row in enumerate(ranked, start=1):
        row["rank"] = index
    return {
        "nodes": node_rows,
        "regions": region_rows,
        "overall": aggregate(measured),
        "warmups": sum(r.get("kind") == "warmup" for r in records),
        "total_records": len(records),
    }


def completed_counts(records: list[dict[str, Any]]) -> dict[tuple[str, str, int], int]:
    counts: dict[tuple[str, str, int], int] = defaultdict(int)
    for record in records:
        key = (str(record.get("node")), str(record.get("kind")), int(record.get("round") or 0))
        counts[key] += 1
    return counts


def round_order(nodes: list[dict[str, str]], round_number: int) -> list[dict[str, str]]:
    """Balance early/late positions across rounds instead of ranking by time drift."""
    if round_number % 2 == 0:
        return list(reversed(nodes))
    shift = ((round_number - 1) // 2 * max(1, len(nodes) // 2)) % len(nodes)
    return nodes[shift:] + nodes[:shift]


class LabRuntime:
    """Own only lab-spawned processes, with explicit PID-based cleanup."""

    def __init__(self, lab: Path = LAB) -> None:
        self.lab = lab
        self.children: list[subprocess.Popen[Any]] = []

    def spawn(self, name: str, command: list[str], env: dict[str, str] | None = None) -> None:
        log_path = self.lab / "logs" / f"{name}.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        handle = log_path.open("a", encoding="utf-8")
        process = subprocess.Popen(  # noqa: S603 - fixed local commands
            command,
            cwd=ROOT,
            env=env,
            stdout=handle,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        handle.close()
        self.children.append(process)
        (self.lab / "logs" / f"{name}.pid").write_text(str(process.pid), encoding="utf-8")

    @staticmethod
    def _env(instance: Path) -> dict[str, str]:
        env = os.environ.copy()
        for line in (instance / "env").read_text(encoding="utf-8").splitlines():
            key, separator, value = line.partition("=")
            if separator and key:
                env[key] = value.strip().strip('"')
        return env

    def start(self) -> None:
        if not Path(f"/tmp/.X{DISPLAY[1:]}-lock").exists():
            self.spawn(
                "xvfb",
                ["Xvfb", DISPLAY, "-screen", "0", "1440x900x24", "-nolisten", "tcp", "-ac"],
            )
            time.sleep(1)
        self.spawn("mihomo", [str(mihomo_binary()), "-d", str(self.lab), "-f", str(self.lab / "mihomo.yaml")])
        deadline = time.monotonic() + 15
        while True:
            try:
                with socket.create_connection(("127.0.0.1", MIXED_PORT), timeout=1):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("lab Mihomo listener did not become ready")
                time.sleep(0.1)
        env = self._env(self.lab / "instances/egress-kimi")
        self.spawn("chrome", [sys.executable, "scripts/ph_chrome.py", "serve"], env=env)
        ws = self.lab / "instances/egress-kimi/ph-chrome.ws"
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            if ws.exists() and ws.stat().st_size:
                return
            if any(child.poll() is not None for child in self.children):
                raise RuntimeError("lab startup failed; inspect mihomo.log and chrome.log")
            time.sleep(1)
        raise RuntimeError("lab Chrome did not become ready within 180s")

    def close(self) -> None:
        for child in reversed(self.children):
            if child.poll() is None:
                child.terminate()
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline and any(c.poll() is None for c in self.children):
            time.sleep(0.2)
        for child in self.children:
            if child.poll() is None:
                child.kill()


class Runner:
    def __init__(
        self, lab: Path = LAB, *, samples: int = 3, node_limit: int | None = None,
        result_name: str = "egress.jsonl",
    ) -> None:
        self.lab = lab
        self.samples = samples
        self.node_limit = node_limit
        self.nodes = json.loads((lab / "nodes.json").read_text(encoding="utf-8"))
        if Path(result_name).name != result_name or not result_name.endswith(".jsonl"):
            raise ValueError("result name must be a simple .jsonl filename")
        self.results_path = lab / "results" / result_name
        self.state_path = lab / "state.json"
        self.resume_event = asyncio.Event()
        self.resume_event.set()
        self.stop_requested = False
        self.running = False
        self.current: dict[str, Any] = {}
        self.started_mono = 0.0
        self.last_error: str | None = None
        self.runtime = LabRuntime(lab)
        self.status = "idle"
        self.read_only = False

    def write_state(self) -> None:
        records = read_jsonl(self.results_path)
        current = dict(self.current)
        if current and self.started_mono:
            current["elapsed_s"] = round(time.monotonic() - self.started_mono, 1)
        atomic_json(
            self.state_path,
            {
                "status": self.status,
                "running": self.running,
                "paused": not self.resume_event.is_set(),
                "stop_requested": self.stop_requested,
                "current": current or None,
                "samples_per_node": self.samples,
                "result_name": self.results_path.name,
                "planned_node_count": self.node_limit or len(self.nodes),
                "last_error": self.last_error,
                "summary": summarize(records, self.nodes),
                "updated_ts": time.time(),
            },
        )

    def phase(self, phase: str, **extra: Any) -> None:
        self.current = {"phase": phase, **extra}
        self.started_mono = time.monotonic()
        self.write_state()

    def pause(self) -> None:
        self.resume_event.clear()
        if self.running:
            self.status = "pausing"
        self.write_state()

    def resume(self) -> None:
        self.resume_event.set()
        if self.running:
            self.status = "running"
        self.write_state()

    def stop(self) -> None:
        self.stop_requested = True
        self.resume_event.set()
        self.write_state()

    async def _checkpoint(self) -> bool:
        await self.resume_event.wait()
        if self.stop_requested:
            return False
        return True

    async def switch(self, name: str) -> str:
        async with httpx.AsyncClient(trust_env=False, timeout=15) as client:
            response = await client.put(
                f"http://127.0.0.1:{API_PORT}/proxies/{GROUP}", json={"name": name}
            )
            response.raise_for_status()
            await asyncio.sleep(1.5)
            async with httpx.AsyncClient(
                trust_env=False, timeout=20,
                proxy=f"http://127.0.0.1:{MIXED_PORT}",
            ) as egress_client:
                ip = await egress_client.get("https://api.ipify.org")
            ip.raise_for_status()
            return ip.text.strip()

    async def request(
        self,
        broker: TokenBroker,
        upstream: UpstreamClient,
        node: dict[str, str],
        *,
        kind: str,
        round_number: int,
        ip: str,
    ) -> dict[str, Any]:
        label = f"{node['name']}:{kind}:r{round_number}"
        self.phase(
            "连接预热" if kind == "warmup" else "正式采样",
            node=node["name"], region=node["region"], region_zh=node["region_zh"],
            kind=kind, round=round_number, ip=ip,
        )
        prod = await production_state()
        try:
            lease, minted = await asyncio.wait_for(mint(broker), timeout=80)
        except TimeoutError:
            lease, minted = None, {"mint_ok": False, "mint_ms": 80000, "error": "mint exceeded 80s"}
        try:
            if lease is None:
                record = {"label": label, "started_ts": time.time(), **minted}
            else:
                record = await asyncio.wait_for(
                    send(
                        upstream, payload_for(), lease.value, label=label,
                        stop_after="first_any", max_wait_s=150, extra=minted,
                    ),
                    timeout=200,
                )
        except TimeoutError:
            record = {
                "label": label, "started_ts": time.time(), **minted,
                "first_any_ms": None, "error": "request exceeded 200s hard timeout",
            }
        record.update(
            {
                "node": node["name"], "region": node["region"],
                "region_zh": node["region_zh"], "kind": kind,
                "round": round_number, "egress_ip": ip,
                "mint_ms": record.get("mint_ms"),
                "ttft_ms": (
                    int(minted["mint_ms"]) + int(record["first_any_ms"])
                    if record.get("first_any_ms") is not None else None
                ),
                "success": record.get("first_any_ms") is not None,
                "production": prod,
            }
        )
        if not record["success"] and not record.get("error"):
            record["error"] = "no token received"
        append_jsonl(self.results_path, record)
        self.last_error = record.get("error") if not record["success"] else self.last_error
        self.write_state()
        return record

    async def run(self) -> None:
        if self.running:
            return
        self.running = True
        self.status = "running"
        self.stop_requested = False
        self.resume_event.set()
        upstream: UpstreamClient | None = None
        broker: TokenBroker | None = None
        try:
            self.phase("启动独立实验环境")
            self.runtime.start()
            ws = (self.lab / "instances/egress-kimi/ph-chrome.ws").read_text().strip()
            cdp = CDPClient(ws, timeout=30)
            broker = TokenBroker(
                cdp, page_url_substr=Config.page_url_substr,
                page_url=Config.page_url, mint_timeout=30,
            )
            upstream = UpstreamClient(
                Config.buildapi_url, function_id=Config.function_id,
                connect_timeout=15, read_timeout=180,
                proxy=f"http://127.0.0.1:{MIXED_PORT}",
            )
            current_node = None
            ip = None

            async def selected_request(
                node: dict[str, str], kind: str, round_number: int,
            ) -> None:
                assert ip is not None and upstream is not None
                current_upstream = upstream
                current_ip = ip
                self.phase(
                    "连接预热" if kind == "warmup" else "正式采样",
                    node=node["name"], region=node["region"],
                    region_zh=node["region_zh"], kind=kind,
                    round=round_number, ip=current_ip,
                )
                await self.request(
                    broker, current_upstream, node,
                    kind=kind, round_number=round_number, ip=current_ip,
                )

            for round_number in range(1, self.samples + 1):
                selected = self.nodes[:self.node_limit] if self.node_limit else self.nodes
                for position, node in enumerate(round_order(selected, round_number)):
                    if round_number > 1 and position:
                        self.phase("请求间隔", next_node=node["name"])
                        await asyncio.sleep(5)
                    if not await self._checkpoint():
                        break
                    counts = completed_counts(read_jsonl(self.results_path))
                    if counts[(node["name"], "measure", round_number)]:
                        continue
                    if current_node != node["name"]:
                        self.phase("切换出口", node=node["name"], region_zh=node["region_zh"])
                        if upstream is not None:
                            await upstream.close()
                            upstream = None
                        try:
                            ip = await self.switch(node["name"])
                            upstream = UpstreamClient(
                                Config.buildapi_url, function_id=Config.function_id,
                                connect_timeout=15, read_timeout=180,
                                proxy=f"http://127.0.0.1:{MIXED_PORT}",
                            )
                        except Exception as exc:  # noqa: BLE001 - record and move on
                            self.last_error = f"{type(exc).__name__}: {exc}"[:500]
                            append_jsonl(self.results_path, {
                                "node": node["name"], "region": node["region"],
                                "region_zh": node["region_zh"], "kind": "measure",
                                "round": round_number, "success": False,
                                "error": self.last_error, "started_ts": time.time(),
                            })
                            current_node = None
                            self.write_state()
                            continue
                        current_node = node["name"]
                    assert upstream is not None and ip is not None
                    if not counts[(node["name"], "warmup", 0)]:
                        await selected_request(node, "warmup", 0)
                    if await self._checkpoint():
                        await selected_request(node, "measure", round_number)
                if self.stop_requested:
                    break
            self.status = "stopped" if self.stop_requested else "completed"
        except Exception as exc:  # noqa: BLE001 - dashboard shows fatal errors
            self.last_error = f"{type(exc).__name__}: {exc}"[:500]
            self.status = "error"
        finally:
            if upstream is not None:
                await upstream.close()
            if broker is not None:
                await broker.close()
            self.runtime.close()
            self.running = False
            self.current = {}
            self.write_state()
            print(json.dumps({
                "status": self.status,
                "result": str(self.results_path),
                "summary": summarize(
                    read_jsonl(self.results_path), self.nodes
                )["overall"],
                "last_error": self.last_error,
            }, ensure_ascii=False), flush=True)


def load_dashboard_state(
    lab: Path = LAB, results_path: Path | None = None, *, read_only: bool = False,
) -> dict[str, Any]:
    try:
        state = json.loads((lab / "state.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        state = {}
    nodes = json.loads((lab / "nodes.json").read_text(encoding="utf-8"))
    results = results_path or lab / "results/egress.jsonl"
    state["summary"] = summarize(read_jsonl(results), nodes)
    state["read_only"] = read_only
    if read_only:
        state.update({
            "status": "read-only", "running": False, "paused": False,
            "current": None,
        })
        state.setdefault("samples_per_node", 3)
        state.setdefault("planned_node_count", len(nodes))
        state.setdefault("result_name", results.name)
    if state.get("current") and state.get("updated_ts") and not read_only:
        # The wall-clock fallback only advances a live, unpaused phase.
        if state.get("running") and not state.get("paused"):
            state["current"]["elapsed_s"] = round(
                (state["current"].get("elapsed_s") or 0)
                + max(0, time.time() - state["updated_ts"]), 1
            )
    return state


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=("prepare", "serve", "status", "pause", "resume", "stop"),
    )
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--regions", default="", help="Comma-separated region names for this batch.")
    parser.add_argument("--variants", default="", help="Comma-separated node numbers, e.g. 02,03.")
    parser.add_argument("--keep", action="store_true", help="Keep the dashboard open after sampling.")
    parser.add_argument("--read-only", action="store_true", help="View results without starting Chrome or Mihomo.")
    parser.add_argument("--all-batches", action="store_true", help="Read-only view of both completed batches.")
    parser.add_argument(
        "--result-name", default="egress.jsonl",
        help="JSONL filename inside the lab results directory (default: egress.jsonl).",
    )
    parser.add_argument("--first-only", action="store_true")
    parser.add_argument(
        "--node-limit", type=int,
        help="Limit new work to the first N nodes; existing samples are preserved.",
    )
    args = parser.parse_args()
    if args.command == "prepare":
        nodes = select_nodes(
            load_nodes(all_variants=True), regions=args.regions, variants=args.variants,
        )
        nodes = prepare(all_variants=not args.first_only, nodes=nodes)
        print(json.dumps({"nodes": len(nodes), "regions": len({n['region'] for n in nodes})}))
        return
    if not (LAB / "nodes.json").exists():
        prepare()
    if args.command == "status":
        print(json.dumps(load_dashboard_state(), ensure_ascii=False, indent=2))
        return
    if args.command != "serve":
        response = httpx.post(
            f"http://127.0.0.1:{DASHBOARD_PORT}/api/{args.command}",
            trust_env=False, timeout=10,
        )
        response.raise_for_status()
        print(response.text)
        return
    from scripts.ttft_egress_dashboard import serve_dashboard

    if args.all_batches and not args.read_only:
        parser.error("--all-batches requires --read-only")
    if args.read_only:
        if args.regions or args.variants or args.keep:
            parser.error("--read-only cannot be combined with --regions, --variants or --keep")

        class ReadOnlyRunner:
            def __init__(self) -> None:
                self.lab = LAB
                self.results_path = LAB / "results" / args.result_name
                self.read_only = True
                if args.all_batches:
                    self.batch_paths = {
                        "first": LAB / "results/egress.jsonl",
                        "second": LAB / "results/egress-second.jsonl",
                    }

            def pause(self) -> None:
                pass

            def resume(self) -> None:
                pass

            def stop(self) -> None:
                pass

        server = serve_dashboard(ReadOnlyRunner(), port=DASHBOARD_PORT)
        print(f"Read-only dashboard: http://127.0.0.1:{DASHBOARD_PORT}/", flush=True)
        stopped = threading.Event()
        signal.signal(signal.SIGTERM, lambda *_: stopped.set())
        signal.signal(signal.SIGINT, lambda *_: stopped.set())
        try:
            stopped.wait()
        finally:
            server.shutdown()
            server.server_close()
        return

    if args.regions or args.variants:
        selected = select_nodes(
            load_nodes(all_variants=True), regions=args.regions, variants=args.variants,
        )
        prepare(nodes=selected)
    runner = Runner(
        samples=max(1, args.samples),
        node_limit=max(1, args.node_limit) if args.node_limit else None,
        result_name=args.result_name,
    )
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    stopped = threading.Event()

    def stop_or_shutdown() -> None:
        if runner.running:
            runner.stop()
        else:
            stopped.set()

    loop.add_signal_handler(signal.SIGTERM, stop_or_shutdown)
    loop.add_signal_handler(signal.SIGINT, stop_or_shutdown)
    server = serve_dashboard(runner, port=DASHBOARD_PORT)
    try:
        loop.run_until_complete(runner.run())
        if args.keep and not runner.stop_requested:
            runner.read_only = True
            print(f"Read-only dashboard: http://127.0.0.1:{DASHBOARD_PORT}/", flush=True)
            while not stopped.wait(0.2):
                pass
        if runner.running:
            runner.stop()
            loop.run_until_complete(runner.run())
    finally:
        server.shutdown()
        server.server_close()
        loop.close()


if __name__ == "__main__":
    main()
