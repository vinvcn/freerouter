#!/usr/bin/env python3
"""Own the isolated image-node processes; never install production units."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from nim_openai.deploy_ports import image_port_base, validate_image_port_base  # noqa: E402

RUNTIME = ROOT / ".tmp"
STATE = RUNTIME / "image-node.json"
SOURCE = (
    Path.home()
    / ".local/share/io.github.clash-verge-rev.clash-verge-rev/clash-verge.yaml"
)
SELECTED_NODE = "🇭🇰 Hong Kong丨02"
DEFAULT_PORT_BASE = image_port_base()


def ports_for_base(
    base: int, *, allow_nonproduction: bool | None = None
) -> tuple[dict[str, int], tuple[dict, ...]]:
    """Shift the fixed port layout, allowing rehearsal only when explicit.

    An explicit NIM_IMAGE_PORT_BASE or the keyword argument opts into rehearsal;
    the deployment-derived default remains subject to production validation.
    """
    if allow_nonproduction is None:
        # Legacy render-only commands pass a base positionally instead of via
        # the environment. A worktree-pool base is itself an explicit rehearsal
        # selection; production defaults and direct production-bad allocations
        # still take the explicit keyword/env path and are validated normally.
        allow_nonproduction = (
            "NIM_IMAGE_PORT_BASE" in os.environ
            or 21000 <= base <= 23999
        )
    try:
        validate_image_port_base(base, allow_nonproduction=allow_nonproduction)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    ports = {
        "provider": base,
        "proxy": base + 2,
        "proxy_control": base + 3,
        "cdp": base + 29,
    }
    workers = (
        {
            "id": "worker-1",
            "port": base + 4,
            "proxy": base + 2,
            "proxy_control": base + 3,
            "cdp": base + 29,
            "chrome": "chrome",
            "profile": "chrome/chrome-nvidia-image-provider",
            "node": "Hongkong-02-worker-1",
        },
        {
            "id": "worker-2",
            "port": base + 5,
            "proxy": base + 6,
            "proxy_control": base + 7,
            "cdp": base + 27,
            "chrome": "chrome-worker-2",
            "profile": "chrome/chrome-nvidia-image-provider-worker-2",
            "node": "Hongkong-02-worker-2",
        },
    )
    return ports, workers


def ports_from_environ() -> tuple[dict[str, int], tuple[dict, ...]]:
    override = os.environ.get("NIM_IMAGE_PORT_BASE")
    raw_base = override if override is not None else str(DEFAULT_PORT_BASE)
    try:
        base = int(raw_base)
    except ValueError as exc:
        raise RuntimeError("NIM_IMAGE_PORT_BASE must be an integer") from exc
    return ports_for_base(base, allow_nonproduction=override is not None)


PORTS, WORKERS = ports_for_base(DEFAULT_PORT_BASE)


def atomic_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    os.replace(temporary, path)


def read_state() -> dict:
    try:
        return json.loads(STATE.read_text())
    except (OSError, ValueError):
        return {}


def process_record(pid: int) -> dict | None:
    path = Path(f"/proc/{pid}")
    try:
        args = (path / "cmdline").read_bytes().split(b"\0")
        args = [arg.decode(errors="replace") for arg in args if arg]
        cwd = str((path / "cwd").resolve())
        start = (path / "stat").read_text().rsplit(")", 1)[1].split()[19]
    except OSError:
        return None
    return {"pid": pid, "args": args, "cwd": cwd, "start": start}


def matches(pid: int, expected: dict) -> bool:
    record = process_record(pid)
    if record is None or record["start"] != expected.get("start"):
        return False
    if record["cwd"] != str(ROOT):
        return False
    return any(token in arg for arg in record["args"] for token in expected["owns"])


def preflight_ports(ports: dict[str, int], workers: tuple[dict, ...]) -> None:
    occupied = []
    ports = dict(ports)
    for worker in workers:
        ports.update({
            f"{worker['id']}-provider": worker["port"],
            f"{worker['id']}-proxy": worker["proxy"],
            f"{worker['id']}-proxy-control": worker["proxy_control"],
            f"{worker['id']}-cdp": worker["cdp"],
        })
    for name, port in ports.items():
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                occupied.append(f"{name}={port}")
        except OSError:
            pass
    if occupied:
        raise RuntimeError(f"claimed ports are already occupied: {', '.join(occupied)}")


def wait_port(
    port: int, process: subprocess.Popen | None = None, timeout: float = 30
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise RuntimeError(
                f"owned process {process.pid} exited with {process.returncode}"
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise TimeoutError(f"127.0.0.1:{port} did not become ready")


def spawn(
    name: str,
    args: list[str],
    owns: list[str],
    state: dict,
    *,
    env=None,
    pass_fds: tuple[int, ...] = (),
) -> subprocess.Popen:
    old = state.get("processes", {}).get(name)
    if old and matches(old["pid"], old):
        raise RuntimeError(
            f"{name} is already running outside this launcher invocation; stop it first"
        )
    log_path = RUNTIME / f"{name}.log"
    with log_path.open("ab") as log:
        process = subprocess.Popen(
            args,
            cwd=ROOT,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            pass_fds=pass_fds,
        )
    record = process_record(process.pid)
    assert record is not None
    state.setdefault("processes", {})[name] = {**record, "owns": owns}
    atomic_json(STATE, state)
    return process


def configure_egress(worker: dict) -> None:
    raw = yaml.safe_load(SOURCE.read_text(encoding="utf-8")) or {}
    proxies = [
        proxy
        for proxy in raw.get("proxies") or []
        if proxy.get("name") == SELECTED_NODE
    ]
    if len(proxies) != 1:
        raise RuntimeError(
            "Hongkong 2 is not uniquely configured in the source subscription"
        )
    config = {
        "allow-lan": False,
        "bind-address": "127.0.0.1",
        "mode": "rule",
        "log-level": "info",
        "ipv6": False,
        "external-controller": f"127.0.0.1:{worker['proxy_control']}",
        "profile": {"store-selected": False, "store-fake-ip": False},
        "dns": {"enable": False},
        "proxies": proxies,
        "proxy-groups": [
            {"name": "NvidiaImageHK2", "type": "select", "proxies": [SELECTED_NODE]}
        ],
        "listeners": [
            {
                "name": "nvidia-image-provider",
                "type": "mixed",
                "listen": "127.0.0.1",
                "port": worker["proxy"],
                "proxy": "NvidiaImageHK2",
            }
        ],
        "rules": ["MATCH,NvidiaImageHK2"],
    }
    target = RUNTIME / f"egress/{worker['id']}/mihomo.yaml"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        yaml.safe_dump(config, allow_unicode=True, sort_keys=False), encoding="utf-8"
    )
    target.chmod(0o600)
    source = SOURCE.parent
    for name in ("geoip.dat", "geosite.dat", "Country.mmdb", "ASN.mmdb"):
        link = target.parent / name
        if not link.exists():
            link.symlink_to(source / name)


class ImageNodeAlreadyRunning(RuntimeError):
    """The existing owned stack must never enter startup rollback."""


def start() -> None:
    ports, configured_workers = ports_from_environ()
    state = read_state() or {"root": str(ROOT), "ports": ports, "processes": {}}
    running = [
        name
        for name, record in state.get("processes", {}).items()
        if matches(record["pid"], record)
    ]
    if running:
        raise ImageNodeAlreadyRunning(
            f"image node is already running: {', '.join(running)}; use status or stop"
        )
    preflight_ports(ports, configured_workers)
    state["processes"] = {}
    atomic_json(STATE, state)
    key_path = RUNTIME / "image-api-key"
    if not key_path.exists():
        key_path.write_text(secrets.token_urlsafe(32) + "\n", encoding="utf-8")
        key_path.chmod(0o600)
    local_key = key_path.read_text(encoding="utf-8").strip()
    if not local_key:
        raise RuntimeError("local image API key is empty")
    for directory in ("output", "probe", "chrome"):
        (RUNTIME / directory).mkdir(parents=True, exist_ok=True)
    workers = configured_workers[: int(os.environ.get("NIM_IMAGE_WORKERS", "2"))]
    if not 1 <= len(workers) <= 2:
        raise RuntimeError("NIM_IMAGE_WORKERS must be 1 or 2")
    for worker in workers:
        configure_egress(worker)
        proxy = spawn(
            f"mihomo-{worker['id']}",
            [
                "verge-mihomo",
                "-d",
                str(RUNTIME / f"egress/{worker['id']}"),
                "-f",
                str(RUNTIME / f"egress/{worker['id']}/mihomo.yaml"),
            ],
            [f"egress/{worker['id']}/mihomo.yaml"],
            state,
        )
        wait_port(worker["proxy"], proxy)
    read_fd, write_fd = os.pipe()
    try:
        spawn(
            "xvfb",
            [
                "Xvfb",
                "-displayfd",
                str(write_fd),
                "-screen",
                "0",
                "1440x1000x24",
                "-nolisten",
                "tcp",
                "-noreset",
            ],
            ["Xvfb", "-displayfd"],
            state,
            pass_fds=(write_fd,),
        )
    finally:
        os.close(write_fd)
    try:
        import select

        ready, _, _ = select.select([read_fd], [], [], 15)
        if not ready:
            raise TimeoutError("Xvfb did not provide a display")
        number = os.read(read_fd, 32).decode().strip()
        if not number.isdigit():
            raise RuntimeError("invalid Xvfb display")
        display = f":{number}"
    finally:
        os.close(read_fd)
    state["display"] = display
    state["workers"] = workers
    atomic_json(STATE, state)
    for worker in workers:
        profile = RUNTIME / worker["profile"]
        profile.mkdir(parents=True, exist_ok=True)
        env = {**os.environ, "DISPLAY": display}
        chrome = spawn(
            worker["chrome"],
            [
                "/opt/google/chrome/chrome",
                f"--user-data-dir={profile}",
                f"--remote-debugging-port={worker['cdp']}",
                "--remote-debugging-address=127.0.0.1",
                f"--proxy-server=http://127.0.0.1:{worker['proxy']}",
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-sync",
                "--disable-background-networking",
                "--disable-component-update",
                "--disable-default-apps",
                "--disable-extensions",
                "--password-store=basic",
                "--window-size=1440,1000",
                "about:blank",
            ],
            [f"--user-data-dir={profile}"],
            state,
            env=env,
        )
        wait_port(worker["cdp"], chrome)
        subprocess.run(
            [
                sys.executable,
                "scripts/prepare_image_node.py",
                "--cdp-port",
                str(worker["cdp"]),
                "--node-label",
                worker["node"],
                "--output",
                f".tmp/{worker['id']}-pages.json",
            ],
            cwd=ROOT,
            check=True,
        )
        spawn(
            f"provider-{worker['id']}",
            [
                sys.executable,
                "-m",
                "nim_openai.image_main",
                "--port",
                str(worker["port"]),
                "--cdp-port",
                str(worker["cdp"]),
                "--proxy",
                f"http://127.0.0.1:{worker['proxy']}",
                "--output-dir",
                str(RUNTIME / "output"),
                "--chrome-profile",
                str(profile),
                "--idle-freeze-after-s",
                "120",
                "--node-label",
                worker["node"],
            ],
            ["nim_openai.image_main", str(worker["port"])],
            state,
            env={**os.environ, "NIM_IMAGE_API_KEY": local_key},
        )
        wait_port(worker["port"])
    frontend = spawn(
        "provider",
        [
            sys.executable,
            "-m",
            "nim_openai.image_main",
            "--port",
            str(ports["provider"]),
            "--proxy",
            f"http://127.0.0.1:{workers[0]['proxy']}",
            "--output-dir",
            str(RUNTIME / "output"),
            "--chrome-profile",
            ",".join(str(RUNTIME / worker["profile"]) for worker in workers),
            "--idle-freeze-after-s",
            "120",
            "--inherit-legacy-metrics",
            *[
                option
                for worker in workers
                for option in ("--worker-url", f"http://127.0.0.1:{worker['port']}")
            ],
        ],
        ["nim_openai.image_main", str(ports["provider"])],
        state,
        env={**os.environ, "NIM_IMAGE_API_KEY": local_key},
    )
    wait_port(ports["provider"], frontend)
    state_request = urllib.request.Request(
        f"http://127.0.0.1:{ports['provider']}/api/state",
        headers={"Authorization": f"Bearer {local_key}"},
    )
    with urllib.request.urlopen(state_request, timeout=10) as response:
        print(json.dumps(json.load(response), ensure_ascii=False, indent=2))
    print(
        f"image node ready: http://127.0.0.1:{ports['provider']} "
        f"parallelism={len(workers)} display={display}"
    )


def _alive(record: dict) -> bool:
    if not matches(record["pid"], record):
        return False
    try:
        state = (
            Path(f"/proc/{record['pid']}/stat").read_text().rsplit(")", 1)[1].split()[0]
        )
    except OSError:
        return False
    return state != "Z"


def _reap(pid: int) -> None:
    try:
        os.waitpid(pid, os.WNOHANG)
    except (ChildProcessError, OSError):
        pass


def stop() -> None:
    state = read_state()
    errors = []
    for name, record in reversed(list(state.get("processes", {}).items())):
        if not _alive(record):
            _reap(record["pid"])
            print(f"skip {name}: process is absent or no longer owned")
            continue
        if name.startswith("chrome"):
            try:
                import asyncio
                import httpx
                import websockets

                cdp_port = next(
                    worker["cdp"]
                    for worker in state.get("workers", WORKERS[:1])
                    if worker["chrome"] == name
                )
                version = httpx.get(
                    f"http://127.0.0.1:{cdp_port}/json/version", timeout=2
                ).json()

                async def close_browser() -> None:
                    async with websockets.connect(
                        version["webSocketDebuggerUrl"], open_timeout=2, close_timeout=2
                    ) as socket:
                        await socket.send('{"id":1,"method":"Browser.close"}')

                asyncio.run(close_browser())
            except Exception:
                pass
        try:
            os.killpg(record["pid"], signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and _alive(record):
            _reap(record["pid"])
            time.sleep(0.1)
        _reap(record["pid"])
        if _alive(record):
            errors.append(f"owned {name} pid {record['pid']} did not stop")
        else:
            print(f"stopped {name}")
    if errors:
        raise RuntimeError("; ".join(errors))
    STATE.unlink(missing_ok=True)


def status() -> None:
    state = read_state()
    print(
        json.dumps(
            {
                "root": str(ROOT),
                "state": state,
                "processes": {
                    name: {
                        "pid": record["pid"],
                        "alive": matches(record["pid"], record),
                    }
                    for name, record in state.get("processes", {}).items()
                },
            },
            indent=2,
            ensure_ascii=False,
        )
    )


def start_with_rollback() -> None:
    try:
        start()
    except ImageNodeAlreadyRunning:
        raise
    except Exception:
        stop()
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("start", "stop", "status"))
    args = parser.parse_args()
    if args.command == "start":
        start_with_rollback()
    elif args.command == "stop":
        stop()
    else:
        status()


if __name__ == "__main__":
    main()
