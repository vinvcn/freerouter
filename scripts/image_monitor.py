#!/usr/bin/env python3
"""Passive Images monitor: JSON report, exit code, and journal output.

Reads /api/state, /metrics, /api/resources plus systemd unit states and
loopback listener sockets. Never calls /health, never wakes pages, never
generates images, never restarts services.

Exit codes:
  0  healthy
  1  degraded (one worker missing, resource snapshot incomplete)
  2  critical (frontend down, both workers missing, or probe unreachable)
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.image_node import ports_for_base

UNITS = [
    "nim-image-frontend.service",
    "nim-image-xvfb.service",
    "nim-image-mihomo@1.service",
    "nim-image-mihomo@2.service",
    "nim-image-chrome@1.service",
    "nim-image-chrome@2.service",
    "nim-image-worker@1.service",
    "nim-image-worker@2.service",
]


def unit_state(unit: str) -> str:
    result = subprocess.run(
        ["systemctl", "--user", "is-active", unit],
        capture_output=True, text=True, timeout=5,
    )
    return result.stdout.strip() or "unknown"


def listener_alive(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            return True
    except OSError:
        return False


def check(base_url: str, key: str, *, port_base: int = 21240) -> dict:
    ports, workers = ports_for_base(port_base)
    report: dict = {"ts": time.time(), "healthy": True, "severity": "ok", "findings": []}

    # 1. Passive API probe
    api_ok = False
    try:
        with httpx.Client(
            base_url=base_url,
            headers={"Authorization": f"Bearer {key}"},
            timeout=5,
            trust_env=False,
        ) as client:
            payloads = {}
            for path in ("/api/state", "/metrics", "/api/resources"):
                response = client.get(path)
                response.raise_for_status()
                payloads[path] = response.json()
            state = payloads["/api/state"]
            resources = payloads["/api/resources"]
        api_ok = True
        if state.get("parallelism") != 2:
            report["findings"].append("parallelism_not_2")
        if len(state.get("pages") or []) != 4:
            report["findings"].append("pages_not_4")
        if any(w.get("error") for w in (state.get("workers") or [])):
            report["findings"].append("worker_error_in_state")
        if resources.get("complete") is not True:
            report["findings"].append("resource_snapshot_incomplete")
    except Exception as exc:
        report["findings"].append(f"api_unreachable:{type(exc).__name__}")

    # 2. Systemd unit states
    failed_units = []
    for unit in UNITS:
        status = unit_state(unit)
        if status != "active":
            failed_units.append(unit)
            report["findings"].append(f"unit_inactive:{unit}:{status}")

    # 3. Listener sockets (loopback only, no page wake)
    listener_ports = {
        "frontend": ports["provider"],
        "worker-1-proxy": workers[0]["proxy"],
        "worker-2-proxy": workers[1]["proxy"],
        "worker-1-api": workers[0]["port"],
        "worker-2-api": workers[1]["port"],
    }
    dead_listeners = []
    for label, port in listener_ports.items():
        if not listener_alive(port):
            dead_listeners.append(label)
            report["findings"].append(f"listener_down:{label}:{port}")

    # Severity classification
    worker_units_down = sum(1 for unit in failed_units if "worker@" in unit)
    worker_proxy_listeners_down = sum(
        1 for label in dead_listeners if label.endswith("-proxy")
    )
    worker_api_listeners_down = sum(
        1 for label in dead_listeners if label.endswith("-api")
    )

    if not api_ok:
        report["severity"] = "critical"
        report["healthy"] = False
    elif any("frontend" in finding for finding in report["findings"]):
        report["severity"] = "critical"
        report["healthy"] = False
    elif (
        worker_units_down >= 2
        or worker_proxy_listeners_down >= 2
        or worker_api_listeners_down >= 2
    ):
        report["severity"] = "critical"
        report["healthy"] = False
    elif report["findings"]:
        report["severity"] = "degraded"
        report["healthy"] = False

    report["exit_code"] = {"ok": 0, "degraded": 1, "critical": 2}[report["severity"]]
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:21240")
    parser.add_argument("--key-file", type=Path)
    parser.add_argument("--port-base", type=int, default=21240)
    args = parser.parse_args()

    key_path = args.key_file or Path(
        os.environ.get("NIM_IMAGE_API_KEY_FILE", str(ROOT / ".tmp/image-api-key"))
    )
    key = key_path.read_text(encoding="utf-8").strip()
    if not key:
        raise SystemExit("local API key is empty")

    report = check(args.base_url, key, port_base=args.port_base)
    print(json.dumps(report, indent=2))
    sys.exit(report["exit_code"])


if __name__ == "__main__":
    main()
