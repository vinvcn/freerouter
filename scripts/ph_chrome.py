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
    python3 scripts/ph_chrome.py recreate-tabs
    python3 scripts/ph_chrome.py nebula pause|resume|restore --ws WS --model PUBLIC_ID

Nebula control is enabled for new Playground tabs by default and affects only
the observed Nebula rAF sources. It never reloads a page, handles CAPTCHA, or
sends a model request.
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
from nim_openai.nebula_raf import (  # noqa: E402
    navigate_with_nebula_control,
    nebula_control,
)
from nim_openai.proxy import DIRECT as DIRECT_MODE, is_direct  # noqa: E402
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
PROXY_URL = os.environ.get("NIM_PH_PROXY", "direct").strip()
DIRECT = is_direct(PROXY_URL)
if DIRECT:
    PROXY_URL = ""
PROXY_HOST = "127.0.0.1"
PROXY_PORT = int(PROXY_URL.rsplit(":", 1)[-1]) if PROXY_URL else None
INSTANCE_LABEL = os.environ.get("NIM_INSTANCE_LABEL", "unknown")
NODE_LABEL = os.environ.get("NIM_NODE_LABEL", "unknown")
HEADLESS = os.environ.get("NIM_CHROME_HEADLESS", "0").lower() in ("1", "true", "yes")


def nebula_paused(model: PlaygroundModel) -> bool:
    if os.environ.get("NIM_NEBULA_PAUSE", "1").strip().lower() in {
        "0", "false", "no", "off",
    }:
        return False
    selected = {
        item.strip() for item in os.environ.get("NIM_NEBULA_PAUSE_PAGES", "").split(",")
        if item.strip()
    }
    # Unset means every Playground. An explicit legacy list remains an allow-list.
    return model.public_id in selected if selected else True


def managed_page_list() -> bool:
    pages_file = Path(
        os.environ.get(
            "NIM_PLAYGROUND_PAGES_FILE",
            str(DATA_DIR / "playground-models.json"),
        )
    ).expanduser()
    try:
        raw = json.loads(pages_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(raw, dict) and raw.get("managed") is True


def enabled_models() -> list[PlaygroundModel]:
    """Read the controller-managed page list, then the legacy env fallback."""
    configured: set[str] = set()
    managed = False
    pages_file = Path(
        os.environ.get(
            "NIM_PLAYGROUND_PAGES_FILE",
            str(DATA_DIR / "playground-models.json"),
        )
    ).expanduser()
    try:
        raw = json.loads(pages_file.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            raw = raw.get("models") or []
        if isinstance(raw, list):
            configured = {str(item) for item in raw if str(item).strip()}
            managed = True
    except (OSError, ValueError):
        pass
    if not managed:
        configured = {
            item.strip()
            for item in os.environ.get("NIM_PLAYGROUND_PAGES", "").split(",")
            if item.strip()
        }
    enabled = [m for m in PLAYGROUND_MODELS if m.enabled]
    if managed:
        return [m for m in enabled if m.public_id in configured]
    if configured:
        return [m for m in enabled if m.public_id in configured]
    return enabled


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


def port_open(port: int | None) -> bool:
    if port is None:
        return False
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
    if DIRECT:
        return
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
    ]
    if PROXY_URL:
        cmd.append(f"--proxy-server={PROXY_URL}")
    else:
        cmd.append("--no-proxy-server")
    cmd += [
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-sync",
        "--password-store=basic",
        "--window-size=1440,900",
        "--disable-background-networking",
        "--disable-renderer-backgrounding",
    ]
    if DIRECT:
        # Chrome should ignore these anyway, but a direct launch must not
        # depend on the browser's interpretation of inherited proxy env.
        for key in (
            "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
            "http_proxy", "https_proxy", "all_proxy", "no_proxy",
        ):
            env.pop(key, None)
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
    cdp: CDPClient, model: PlaygroundModel, *, pause_nebula: bool | None = None,
) -> dict[str, object]:
    """Create a default-paused page, or adopt without reloading its scripts."""
    if pause_nebula is None:
        pause_nebula = nebula_paused(model)
    targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
    page = next(
        (
            target for target in targets
            if target.get("type") == "page"
            and model.page_url_substr in (target.get("url") or "")
        ),
        None,
    )
    context_id: str | None = None
    target_id: str | None = None
    state: dict[str, object] = {}
    if page is None:
        context = await cdp.send(
            "Target.createBrowserContext", {"disposeOnDetach": False},
        )
        context_id = str(context["browserContextId"])
        try:
            created = await cdp.send(
                "Target.createTarget", {
                    "url": "about:blank" if pause_nebula else model.page_url,
                    "browserContextId": context_id,
                    "background": False,
                },
            )
            target_id = str(created["targetId"])
            if pause_nebula:
                await navigate_with_nebula_control(
                    cdp, target_id, model.page_url, paused=True,
                )
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
                page = next(
                    (t for t in targets if t.get("targetId") == target_id), None,
                )
                if page and model.page_url_substr in (page.get("url") or ""):
                    break
                await asyncio.sleep(0.5)
            if page is None:
                raise RuntimeError(f"Playground tab was not created: {model.public_id}")
            session_id = await cdp.attach(target_id)
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                try:
                    state = await cdp.evaluate(
                        session_id, STATE_JS, await_promise=False, timeout=10,
                    )
                except Exception as exc:
                    state = {"error": str(exc)}
                if state.get("hcaptcha") == "object" and state.get("widget") is True:
                    break
                await asyncio.sleep(1)
            if not (
                state.get("hcaptcha") == "object" and state.get("widget") is True
            ):
                raise RuntimeError(f"Playground tab is not ready: {model.public_id}: {state}")
        except Exception:
            if target_id is not None:
                try:
                    await cdp.send("Target.closeTarget", {"targetId": target_id})
                except Exception:
                    pass
            try:
                await cdp.send(
                    "Target.disposeBrowserContext", {"browserContextId": context_id},
                )
            except Exception:
                pass
            raise
    if page is None:
        raise RuntimeError(f"Playground tab was not created: {model.public_id}")

    session_id = await cdp.attach(page["targetId"])
    if context_id is None:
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
                info = await _ensure_model_tab(
                    cdp, model, pause_nebula=nebula_paused(model)
                )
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
    # Drop any endpoint left by a previous boot/session FIRST: the wrapper's
    # ExecStartPre only waits for this file to be non-empty, so a stale file
    # lets it start with a dead browser WebSocket UUID (every CDP call 404s).
    WS_FILE.unlink(missing_ok=True)
    STATE_FILE.unlink(missing_ok=True)
    check_proxy_listener()
    pids = chrome_pids()
    if pids and not port_open(DEBUG_PORT):
        raise RuntimeError(
            f"Chrome profile is running (pids {pids}) but debugging port "
            f"{DEBUG_PORT} is closed. Run `stop` first."
        )
    if not pids:
        if DIRECT:
            print("launching Chrome directly (no proxy) ...")
        else:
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
                "proxy": PROXY_URL or DIRECT_MODE,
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
    if DIRECT:
        print(f"  --cdp-transport ws --cdp-ws {ws_url} --no-proxy")
    else:
        print(f"  --cdp-transport ws --cdp-ws {ws_url} --proxy {PROXY_URL}")


def cmd_status() -> None:
    pids = chrome_pids()
    print(f"chrome pids: {pids or 'none'}")
    print(f"debug port {DEBUG_PORT}: {'open' if port_open(DEBUG_PORT) else 'closed'}")
    if DIRECT:
        print("proxy: direct (--no-proxy-server)")
    else:
        print(f"proxy {PROXY_URL}: {'open' if port_open(PROXY_PORT) else 'closed'}")
    if STATE_FILE.exists():
        print(STATE_FILE.read_text(encoding="utf-8").strip())
    else:
        print("state file: none")


async def _recreate_tabs() -> int:
    """Close every model tab and rebuild it in a fresh browser context.

    Recovers tabs stuck behind an AWS WAF challenge loop or an incomplete
    React stream (page rendered but `window.hcaptcha` never appears).
    The wrapper must be stopped first: it owns a browser-level CDP
    connection and its ExecStartPre consumes WS_FILE.
    """
    ws_url = ws_url_from_marker() or ws_url_from_http()
    if not ws_url:
        raise RuntimeError(
            f"Chrome is not reachable on port {DEBUG_PORT}. Run `start` first."
        )
    cdp = CDPClient(ws_url, timeout=20)
    await cdp.connect()
    ready = 0
    try:
        for model in enabled_models():
            for target in (await cdp.send("Target.getTargets")).get("targetInfos", []):
                if target.get("type") == "page" and model.page_url_substr in (
                    target.get("url") or ""
                ):
                    print(f"closing stuck tab {target['targetId']} {target.get('url', '')}")
                    await cdp.send("Target.closeTarget", {"targetId": target["targetId"]})
            await asyncio.sleep(1)
            info = await _ensure_model_tab(cdp, model)
            loaded = info.get("hcaptcha") == "object" and info.get("widget") is True
            ready += int(bool(loaded))
            print(
                f"{model.public_id}: hCaptcha={info.get('hcaptcha')} widget={info['widget']}"
            )
    finally:
        await cdp.close()
    return ready


def cmd_recreate_tabs() -> None:
    ready = asyncio.run(_recreate_tabs())
    models = len(enabled_models())
    if ready < models:
        raise SystemExit(
            f"only {ready}/{models} playground tabs have a loaded hCaptcha "
            "widget; see the wrapper log and retry"
        )


async def _tab_ready(cdp: CDPClient, target_id: str) -> bool:
    try:
        session_id = await cdp.attach(target_id)
        state = await cdp.evaluate(
            session_id, STATE_JS, await_promise=False, timeout=10,
        )
    except Exception:
        return False
    return state.get("hcaptcha") == "object" and state.get("widget") is True


async def _heal_tabs(ws_url: str) -> list[dict[str, object]]:
    """Rebuild only the model tabs whose hCaptcha never loaded.

    `ensure_tabs` must write WS_FILE even when a tab misses its startup
    window, otherwise the wrapper never starts. Tabs stuck behind the AWS
    WAF challenge loop or an incomplete React stream do not recover from a
    reload; closing them and opening a page in a fresh browser context does.
    """
    cdp = CDPClient(ws_url, timeout=20)
    await cdp.connect()
    results: list[dict[str, object]] = []
    try:
        for model in enabled_models():
            targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
            matching = [
                target for target in targets
                if target.get("type") == "page"
                and model.page_url_substr in (target.get("url") or "")
            ]
            ready = False
            for target in matching:
                if await _tab_ready(cdp, target["targetId"]):
                    ready = True
                    break
            if ready:
                results.append({"model": model.public_id, "healed": False})
                continue
            for target in matching:
                try:
                    await cdp.send(
                        "Target.closeTarget", {"targetId": target["targetId"]},
                    )
                except Exception:
                    pass
            if matching:
                await asyncio.sleep(1)
            try:
                info = await _ensure_model_tab(cdp, model)
            except Exception as exc:
                info = {
                    "model": model.public_id, "widget": False, "error": str(exc),
                }
            healed = (
                info.get("hcaptcha") == "object" and info.get("widget") is True
            )
            results.append(
                {"model": model.public_id, "healed": healed, "info": info},
            )
    finally:
        await cdp.close()
    return results


TAB_HEAL_INITIAL_DELAY_S = 15.0
TAB_HEAL_INTERVAL_S = 60.0


def _start_tab_healer(
    ws_url: str, stop_requested: threading.Event,
) -> threading.Thread:
    """Rebuild stuck Playground tabs periodically while Chrome serves."""

    def _loop() -> None:
        if stop_requested.wait(TAB_HEAL_INITIAL_DELAY_S):
            return
        while not stop_requested.is_set():
            if managed_page_list():
                print(
                    "controller-managed tabs: background healer disabled",
                    flush=True,
                )
                return
            try:
                results = asyncio.run(_heal_tabs(ws_url))
            except Exception as exc:  # Chrome may be restarting
                print(f"tab self-heal failed: {exc}", flush=True)
            else:
                healed = [str(r["model"]) for r in results if r.get("healed")]
                if healed:
                    print(f"tab self-heal rebuilt: {', '.join(healed)}", flush=True)
            if stop_requested.wait(TAB_HEAL_INTERVAL_S):
                return

    thread = threading.Thread(target=_loop, name="tab-self-heal", daemon=True)
    thread.start()
    return thread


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
    exits 0 so systemd treats a manual stop as clean. A daemon thread also
    rebuilds model tabs whose hCaptcha never loaded.
    """
    stop_requested = threading.Event()

    def _handle_signal(signum: int, frame: object) -> None:
        stop_requested.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    cmd_start()
    if managed_page_list():
        # The lifecycle controller is the only tab healer once it owns the
        # allow-list; a second background healer would race model release.
        print("controller-managed tabs: background healer disabled", flush=True)
    else:
        # Tabs that miss the 45s startup window are rebuilt in the background;
        # without this the wrapper stays 503 until someone reloads them.
        _start_tab_healer(
            WS_FILE.read_text(encoding="utf-8").strip(), stop_requested,
        )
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
    parser.add_argument(
        "command", choices=["start", "serve", "status", "stop", "recreate-tabs", "nebula"],
    )
    parser.add_argument("action", choices=["pause", "resume", "restore"], nargs="?")
    parser.add_argument("--ws", help="explicit isolated Chrome WebSocket; never inferred")
    parser.add_argument("--model", help="exact public model id")
    args = parser.parse_args()
    if args.command == "nebula":
        if not args.action or not args.ws or not args.model:
            parser.error("nebula requires an action, --ws, and --model")
        model = next((item for item in PLAYGROUND_MODELS if item.public_id == args.model), None)
        if model is None:
            parser.error("unknown public model id")
        print(json.dumps(asyncio.run(nebula_control(
            args.ws, model.page_url_substr, args.action
        )), indent=2))
    elif args.command == "start":
        cmd_start()
    elif args.command == "serve":
        cmd_serve()
    elif args.command == "status":
        cmd_status()
    elif args.command == "recreate-tabs":
        cmd_recreate_tabs()
    else:
        cmd_stop()


if __name__ == "__main__":
    main()
