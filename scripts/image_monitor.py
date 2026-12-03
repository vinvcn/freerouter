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
import fcntl
import json
import os
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from image_systemd import private_directory, reject_symlink_path
from image_node import DEFAULT_PORT_BASE, ports_for_base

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


def check(
    base_url: str,
    key: str,
    *,
    port_base: int = DEFAULT_PORT_BASE,
    allow_nonproduction: bool | None = None,
) -> dict:
    ports, workers = ports_for_base(
        port_base, allow_nonproduction=allow_nonproduction
    )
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


def _fingerprint(report: dict) -> str:
    import hashlib

    payload = {
        "severity": report["severity"],
        "findings": sorted(report["findings"]),
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True).encode("utf-8")
    ).hexdigest()


def _load_alert_state(path: Path) -> dict:
    try:
        descriptor = os.open(
            path, os.O_RDONLY | os.O_NOFOLLOW
        )
    except FileNotFoundError:
        return {}
    with os.fdopen(descriptor, "rb") as handle:
        info = os.fstat(handle.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) & 0o077
        ):
            raise RuntimeError("monitor alert state must be a private regular file")
        state = json.load(handle)
    if not isinstance(state, dict):
        raise RuntimeError("monitor alert state must be a JSON object")
    if (
        not isinstance(state.get("consecutive_failures", 0), int)
        or state.get("consecutive_failures", 0) < 0
        or not isinstance(state.get("alerting", False), bool)
        or not isinstance(state.get("fingerprint"), str)
    ):
        raise RuntimeError("monitor alert state has invalid fields")
    return state


def _save_alert_state(path: Path, state: dict) -> None:
    import secrets

    temporary = path.with_name(f".{path.name}.{secrets.token_hex(8)}.tmp")
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
        0o600,
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(state, handle, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        info = path.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            raise RuntimeError("monitor alert state was replaced during commit")
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)


def update_alert_state(
    path: Path, report: dict, *, required_failures: int
) -> None:
    """Serialize policy transitions, flush the journal, then commit state."""
    lock_path = path.with_name(f".{path.name}.lock")
    descriptor = os.open(
        lock_path,
        os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW,
        0o600,
    )
    with os.fdopen(descriptor, "r+", encoding="utf-8") as lock:
        info = os.fstat(lock.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) & 0o077
        ):
            raise RuntimeError("monitor alert lock must be a private regular file")
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = _load_alert_state(path)
        next_state, event = apply_alert_policy(
            report, state, required_failures=required_failures
        )
        report["alert"] = event
        print(json.dumps(report, indent=2), flush=True)
        _save_alert_state(path, next_state)


def apply_alert_policy(
    report: dict, state: dict, *, required_failures: int = 3
) -> tuple[dict, dict]:
    """Return the next private state and a journal-only transition event."""
    fingerprint = _fingerprint(report)
    healthy = report["healthy"]
    previous_fingerprint = state.get("fingerprint")
    consecutive = (
        state.get("consecutive_failures", 0) + 1
        if not healthy and previous_fingerprint == fingerprint
        else 1
    )
    was_alerting = state.get("alerting", False)
    next_state = {
        "fingerprint": fingerprint,
        "consecutive_failures": 0 if healthy else consecutive,
        "alerting": was_alerting,
    }
    event = {
        "event": "observation",
        "healthy": healthy,
        "severity": report["severity"],
        "consecutive_failures": next_state["consecutive_failures"],
        "notify": False,
        "findings": report["findings"],
    }
    if healthy:
        next_state["alerting"] = False
        if was_alerting:
            event.update(event="recovered", notify=True)
    elif not was_alerting and consecutive >= required_failures:
        next_state["alerting"] = True
        event.update(event="alert", notify=True)
    elif was_alerting and previous_fingerprint != fingerprint:
        event["event"] = "alert_update"
    return next_state, event


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url")
    parser.add_argument("--key-file", type=Path)
    parser.add_argument("--port-base", type=int)
    parser.add_argument("--state-file", type=Path)
    parser.add_argument("--required-failures", type=int, default=3)
    args = parser.parse_args()
    if args.required_failures < 1:
        parser.error("--required-failures must be positive")

    key_path = args.key_file or Path(
        os.environ.get("NIM_IMAGE_API_KEY_FILE", str(ROOT / ".tmp/image-api-key"))
    )
    key = key_path.read_text(encoding="utf-8").strip()
    if not key:
        raise SystemExit("local API key is empty")

    env_base = os.environ.get("NIM_IMAGE_PORT_BASE")
    if args.port_base is not None:
        port_base = args.port_base
        allow_nonproduction = True
    elif env_base is not None:
        try:
            port_base = int(env_base)
        except ValueError as exc:
            raise SystemExit("NIM_IMAGE_PORT_BASE must be an integer") from exc
        allow_nonproduction = True
    else:
        port_base = DEFAULT_PORT_BASE
        allow_nonproduction = False
    base_url = args.base_url or f"http://127.0.0.1:{port_base}"
    report = check(
        base_url,
        key,
        port_base=port_base,
        allow_nonproduction=allow_nonproduction,
    )
    if args.state_file is not None:
        reject_symlink_path(args.state_file.parent)
        private_directory(args.state_file.parent)
        update_alert_state(
            args.state_file, report, required_failures=args.required_failures
        )
    else:
        print(json.dumps(report, indent=2))
    sys.exit(report["exit_code"])


if __name__ == "__main__":
    main()
