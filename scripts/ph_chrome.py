#!/usr/bin/env python3
"""Dedicated Chrome for the NVIDIA Playground token factory.

This browser is intentionally separate from the normal desktop browser.  All of
its traffic goes through a Clash Verge listener pinned to the Philippines node,
so the Playground page, hCaptcha traffic, and the wrapper's upstream API calls
share the same egress IP.

Commands:
    python3 scripts/ph_chrome.py start
    python3 scripts/ph_chrome.py status
    python3 scripts/ph_chrome.py stop
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from nim_openai.cdp import CDPClient  # noqa: E402
from nim_openai.models import PLAYGROUND_MODELS, PlaygroundModel  # noqa: E402
from nim_openai.tokens import STATE_JS  # noqa: E402

CHROME_BIN = (
    shutil.which("google-chrome")
    or shutil.which("chromium")
    or "/opt/google/chrome/chrome"
)


def _env_str(key: str, default: str) -> str:
    return os.environ.get(key, default)


# Instance-aware paths: when NIM_INSTANCE is set, all state lives under
# instances/<name>/ so multiple instances never share runtime files.
INSTANCE = os.environ.get("NIM_INSTANCE", "default")
INSTANCE_DIR = Path(
    os.environ.get(
        "NIM_INSTANCE_DIR",
        os.path.expanduser(f"~/.local/share/nim-openai/instances/{INSTANCE}"),
    )
).expanduser()
PROFILE_DIR = Path(
    os.environ.get(
        "NIM_PH_CHROME_PROFILE",
        os.path.join(
            os.environ.get("NIM_INSTANCE_DIR", "~/.local/share/nim-openai/instances/default"),
            "chrome-profile",
        ),
    )
).expanduser()
DATA_DIR = PROFILE_DIR.parent
DEBUG_PORT = int(os.environ.get("NIM_PH_CHROME_PORT", "9333"))
PROXY_URL = os.environ.get(
    "NIM_PH_PROXY", "http://127.0.0.1:17897"
)
PROXY_HOST = "127.0.0.1"
PROXY_PORT = int(PROXY_URL.rsplit(":", 1)[-1])
INSTANCE_LABEL = os.environ.get("NIM_INSTANCE_LABEL", "unknown")
NODE_LABEL = os.environ.get("NIM_NODE_LABEL", "unknown")
HEADLESS = os.environ.get("NIM_CHROME_HEADLESS", "0").lower() in ("1", "true", "yes")


def enabled_models() -> list[PlaygroundModel]:
    """Read public model ids, keeping unverified registry models disabled."""
    configured = {
        item.strip()
        for item in os.environ.get("NIM_PLAYGROUND_PAGES", "").split(",")
        if item.strip()
    }
    return [m for m in PLAYGROUND_MODELS if m.enabled and (
        not configured or m.public_id in configured
    )]


WS_FILE = DATA_DIR / "ph-chrome.ws"
STATE_FILE = DATA_DIR / "ph-chrome.json"
PID_FILE = DATA_DIR / "ph-chrome.pid"
LOG_FILE = DATA_DIR / "chrome-ph.log"


def run(cmd: list[str], *, check: bool = False) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, text=True, capture_output=True, check=check)


def chrome_pids() -> list[int]:
    result = run(["pgrep", "-af", "--", f"--user-data-dir={PROFILE_DIR}"])
    if result.returncode != 0:
        return []
    pids: list[int] = []
    for line in result.stdout.splitlines():
        head = line.split(maxsplit=1)[0]
        if head.isdigit():
            pid = int(head)
            if pid != os.getpid():
                pids.append(pid)
    return pids


def port_open(port: int) -> bool:
    try:
        with socket.create_connection((PROXY_HOST, port), timeout=2):
            return True
    except OSError:
        return False


def ws_url_from_marker() -> str | None:
    marker = PROFILE_DIR / "DevToolsActivePort"
    if not marker.exists():
        return None
    lines = marker.read_text(encoding="utf-8").splitlines()
    if len(lines) < 2:
        return None
    port, path = lines[0].strip(), lines[1].strip()
    if port != str(DEBUG_PORT) or not path:
        return None
    return f"ws://127.0.0.1:{port}{path}"


def ws_url_from_http() -> str | None:
    try:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{DEBUG_PORT}/json/version",
            timeout=2,
        ) as response:
            data = json.load(response)
    except Exception:
        return None
    url = data.get("webSocketDebuggerUrl")
    return url if isinstance(url, str) and url else None


def wait_for_ws(timeout: float = 30.0) -> str:
    deadline = time.monotonic() + timeout
    last: str | None = None
    while time.monotonic() < deadline:
        last = ws_url_from_marker() or ws_url_from_http()
        if last and port_open(DEBUG_PORT):
            return last
        time.sleep(0.25)
    raise RuntimeError(
        f"Chrome did not expose a DevTools WebSocket on port {DEBUG_PORT} "
        f"within {timeout:.0f}s (last URL: {last!r}). "
        f"See {LOG_FILE}."
    )


def check_proxy_listener() -> None:
    if not port_open(PROXY_PORT):
        raise RuntimeError(
            f"Clash listener {PROXY_URL} is not reachable. "
            "Start the nim-openai-out listener first."
        )


def launch_chrome() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    marker = PROFILE_DIR / "DevToolsActivePort"
    marker.unlink(missing_ok=True)
    PID_FILE.unlink(missing_ok=True)

    env = os.environ.copy()
    env["DISPLAY"] = os.environ.get("NIM_DISPLAY", env.get("DISPLAY", ":0"))
    if os.environ.get("NIM_XAUTHORITY"):
        env["XAUTHORITY"] = os.environ["NIM_XAUTHORITY"]
    cmd = [
        CHROME_BIN,
        f"--user-data-dir={PROFILE_DIR}",
        f"--remote-debugging-port={DEBUG_PORT}",
        f"--proxy-server={PROXY_URL}",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-sync",
        "--password-store=basic",
        "--window-size=1440,900",
        "--disable-background-networking",
        "--disable-renderer-backgrounding",
    ]
    if HEADLESS:
        cmd += ["--headless=new", "--disable-gpu"]
    else:
        cmd += ["--disable-background-networking"]
    cmd.append("about:blank")
    with LOG_FILE.open("ab") as log:
        process = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            env=env,
        )
    # The launcher may be a short-lived systemd service; the main Chrome
    # process is the child to keep in the cgroup and later signal on stop.
    PID_FILE.write_text(f"{process.pid}\n", encoding="utf-8")


async def _ensure_model_tab(
    cdp: CDPClient, model: PlaygroundModel,
) -> dict[str, object]:
    """Create one page, or adopt a matching page without closing any model tab."""
    targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
    page = next(
        (
            target for target in targets
            if target.get("type") == "page"
            and model.page_url_substr in (target.get("url") or "")
        ),
        None,
    )
    if page is None:
        context = await cdp.send(
            "Target.createBrowserContext", {"disposeOnDetach": False},
        )
        created = await cdp.send(
            "Target.createTarget", {
                "url": model.page_url,
                "browserContextId": context["browserContextId"],
                "background": False,
            },
        )
        target_id = created["targetId"]
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
            page = next((t for t in targets if t.get("targetId") == target_id), None)
            if page and model.page_url_substr in (page.get("url") or ""):
                break
            await asyncio.sleep(0.5)
    if page is None:
        raise RuntimeError(f"Playground tab was not created: {model.public_id}")

    session_id = await cdp.attach(page["targetId"])
    state: dict[str, object] = {}
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        try:
            state = await cdp.evaluate(
                session_id, STATE_JS, await_promise=False, timeout=10,
            )
        except Exception as exc:  # page may be navigating
            state = {"error": str(exc)}
        if state.get("hcaptcha") == "object" and state.get("widget") is True:
            break
        await asyncio.sleep(1)
    title = f"{model.public_id} | {NODE_LABEL}"
    label = json.dumps(title, ensure_ascii=False)
    await cdp.evaluate(
        session_id,
        f"""(() => {{
  const label = {label};
  const apply = () => {{ if (document.title !== label) document.title = label; }};
  apply();
  if (!window.__phLabelTimer) window.__phLabelTimer = setInterval(apply, 500);
  return document.title;
}})()""",
        await_promise=False,
        timeout=10,
    )
    return {
        "target_id": page["targetId"],
        "url": page.get("url"),
        "model": model.public_id,
        "title": title,
        "hcaptcha": state.get("hcaptcha"),
        "widget": state.get("widget"),
    }


async def ensure_tabs(ws_url: str) -> list[dict[str, object]]:
    cdp = CDPClient(ws_url, timeout=20)
    await cdp.connect()
    try:
        pages = []
        for model in enabled_models():
            try:
                info = await _ensure_model_tab(cdp, model)
            except Exception as exc:
                info = {"model": model.public_id, "widget": False, "error": str(exc)}
            pages.append(info)
            print(f"{model.public_id}: hCaptcha={info.get('hcaptcha')} widget={info['widget']}")

        targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
        for target in targets:
            url = target.get("url") or ""
            if target.get("type") == "page" and (
                url == "about:blank" or "ph-chrome-landing.html" in url
            ):
                try:
                    await cdp.send("Target.closeTarget", {"targetId": target["targetId"]})
                except Exception:
                    pass
        return pages
    finally:
        await cdp.close()


def cmd_start() -> None:
    check_proxy_listener()
    pids = chrome_pids()
    if pids and not port_open(DEBUG_PORT):
        raise RuntimeError(
            f"Chrome profile is running (pids {pids}) but debugging port "
            f"{DEBUG_PORT} is closed. Run `stop` first."
        )
    if not pids:
        print(f"launching Chrome with proxy {PROXY_URL} ...")
        launch_chrome()
    else:
        # Adopt an already-running Chrome when migrating to systemd.
        PID_FILE.write_text(f"{pids[0]}\n", encoding="utf-8")
    try:
        ws_url = wait_for_ws()
    except Exception:
        PID_FILE.unlink(missing_ok=True)
        raise
    print(f"DevTools: {ws_url}")
    try:
        info = asyncio.run(ensure_tabs(ws_url))
    except Exception as exc:
        raise SystemExit(
            f"Could not attach to the dedicated Chrome: {exc}\n"
            "If the wrapper is already running, it owns the browser-level "
            "CDP connection. Stop the wrapper before running `start`; use "
            "`status` for a read-only check."
        ) from exc
    WS_FILE.write_text(ws_url + "\n", encoding="utf-8")
    STATE_FILE.write_text(
        json.dumps(
            {
                "ws": ws_url,
                "proxy": PROXY_URL,
                "node": NODE_LABEL,
                "debug_port": DEBUG_PORT,
                "profile": str(PROFILE_DIR),
                "playgrounds": info,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"Playground tabs: {len(info)}")
    print(f"WS URL saved to {WS_FILE}")
    print()
    print("Start the wrapper with:")
    print(f"  --cdp-transport ws --cdp-ws {ws_url} --proxy {PROXY_URL}")


def cmd_status() -> None:
    pids = chrome_pids()
    print(f"chrome pids: {pids or 'none'}")
    print(f"debug port {DEBUG_PORT}: {'open' if port_open(DEBUG_PORT) else 'closed'}")
    print(f"proxy {PROXY_URL}: {'open' if port_open(PROXY_PORT) else 'closed'}")
    if STATE_FILE.exists():
        print(STATE_FILE.read_text(encoding="utf-8").strip())
    else:
        print("state file: none")


def cmd_stop() -> None:
    pids = chrome_pids()
    if not pids:
        print("dedicated Chrome is not running")
    else:
        for pid in pids:
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and chrome_pids():
            time.sleep(0.25)
        for pid in chrome_pids():
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        print(f"stopped: {pids}")
    WS_FILE.unlink(missing_ok=True)
    STATE_FILE.unlink(missing_ok=True)
    PID_FILE.unlink(missing_ok=True)


def cmd_serve() -> None:
    """Start Chrome, then stay in the foreground monitoring it.

    Designed for a systemd Type=simple unit: when the monitored Chrome
    dies, this exits non-zero so `Restart=on-failure` relaunches it.
    SIGTERM/SIGINT triggers a full `stop` (kill Chrome, clean state) and
    exits 0 so systemd treats a manual stop as clean.
    """
    stop_requested = threading.Event()

    def _handle_signal(signum: int, frame: object) -> None:
        stop_requested.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    cmd_start()
    print("monitoring Chrome; SIGTERM to stop", flush=True)
    while not stop_requested.is_set():
        if not port_open(DEBUG_PORT):
            print("Chrome debug port closed; exiting for restart", flush=True)
            raise SystemExit(1)
        time.sleep(2)
    print("stop requested; cleaning up", flush=True)
    cmd_stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["start", "serve", "status", "stop"])
    args = parser.parse_args()
    if args.command == "start":
        cmd_start()
    elif args.command == "serve":
        cmd_serve()
    elif args.command == "status":
        cmd_status()
    else:
        cmd_stop()


if __name__ == "__main__":
    main()
