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
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from nim_openai.cdp import CDPClient  # noqa: E402
from nim_openai.tokens import STATE_JS  # noqa: E402

CHROME_BIN = (
    shutil.which("google-chrome")
    or shutil.which("chromium")
    or "/opt/google/chrome/chrome"
)
PROFILE_DIR = Path(
    os.environ.get(
        "NIM_PH_CHROME_PROFILE",
        "~/.local/share/nim-openai/chrome-ph-profile",
    )
).expanduser()
DATA_DIR = PROFILE_DIR.parent
DEBUG_PORT = int(os.environ.get("NIM_PH_CHROME_PORT", "9333"))
PROXY_URL = os.environ.get(
    "NIM_PH_PROXY", "http://127.0.0.1:17897"
)
PROXY_HOST = "127.0.0.1"
PROXY_PORT = int(PROXY_URL.rsplit(":", 1)[-1])
PLAYGROUND_URL = (
    "https://build.nvidia.com/moonshotai/kimi-k3_1-pro/playground"
)
PAGE_SUBSTR = "build.nvidia.com/moonshotai/kimi-k3_1-pro"
NODE_LABEL = "🇵🇭 Philippines丨01"
TAB_LABEL = "PH-TOKEN · kimi-k3.1-pro Playground · egress 🇵🇭 PH01"
WS_FILE = DATA_DIR / "ph-chrome.ws"
STATE_FILE = DATA_DIR / "ph-chrome.json"
LOG_FILE = DATA_DIR / "chrome-ph.log"
LANDING_FILE = DATA_DIR / "ph-chrome-landing.html"


def landing_html() -> str:
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>PH-CHROME · NVIDIA token factory · proxy 17897 · {NODE_LABEL}</title>
<style>
  body {{ font: 16px/1.6 system-ui, sans-serif; margin: 48px; color: #17202a; }}
  code {{ background: #f2f3f4; padding: 2px 6px; border-radius: 4px; }}
  .box {{ max-width: 860px; border: 1px solid #d5d8dc; border-radius: 10px; padding: 28px; }}
  .warn {{ color: #b03a2e; font-weight: 600; }}
</style>
</head>
<body>
<div class="box">
  <h1>PH-CHROME — NVIDIA token factory</h1>
  <p><b>用途：</b>只为本机的 <code>nim_openai</code> wrapper 生成 NVIDIA Playground 的 hCaptcha token，不用于日常浏览。</p>
  <p><b>固定代理：</b><code>{PROXY_URL}</code>（Clash Verge 专用 listener，强制分流）</p>
  <p><b>出口节点：</b>{NODE_LABEL}</p>
  <p><b>Playground：</b><code>{PLAYGROUND_URL}</code></p>
  <p><b>Wrapper：</b><code>http://127.0.0.1:8000/v1</code></p>
  <p class="warn">不要关闭这个 Chrome，也不要关闭标记为 PH-TOKEN 的 Playground 标签；wrapper 依赖它。</p>
  <p>本标签页只做说明。实际 token 工厂是另一个标签页：<br>
     <code>{TAB_LABEL}</code></p>
</div>
</body>
</html>
"""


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
    LANDING_FILE.write_text(landing_html(), encoding="utf-8")
    marker = PROFILE_DIR / "DevToolsActivePort"
    marker.unlink(missing_ok=True)

    env = os.environ.copy()
    env.setdefault("DISPLAY", ":0")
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
        "about:blank",
    ]
    with LOG_FILE.open("ab") as log:
        subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            env=env,
        )


async def ensure_tabs(ws_url: str) -> dict[str, object]:
    cdp = CDPClient(ws_url, timeout=20)
    await cdp.connect()
    try:
        targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
        landing = next(
            (
                t
                for t in targets
                if t.get("type") == "page"
                and "ph-chrome-landing.html" in (t.get("url") or "")
            ),
            None,
        )
        if landing is None:
            await cdp.send(
                "Target.createTarget",
                {"url": LANDING_FILE.as_uri(), "background": False},
            )

        targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
        page = next(
            (
                t
                for t in targets
                if t.get("type") == "page"
                and PAGE_SUBSTR in (t.get("url") or "")
            ),
            None,
        )
        if page is None:
            context = await cdp.send(
                "Target.createBrowserContext",
                {"disposeOnDetach": False},
            )
            created = await cdp.send(
                "Target.createTarget",
                {
                    "url": PLAYGROUND_URL,
                    "browserContextId": context["browserContextId"],
                    "background": False,
                },
            )
            target_id = created["targetId"]
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                targets = (await cdp.send("Target.getTargets")).get(
                    "targetInfos", []
                )
                page = next(
                    (t for t in targets if t.get("targetId") == target_id),
                    None,
                )
                if page and PAGE_SUBSTR in (page.get("url") or ""):
                    break
                await asyncio.sleep(0.5)
        if page is None:
            raise RuntimeError("Playground tab was not created")

        session_id = await cdp.attach(page["targetId"])
        state: dict[str, object] = {}
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                state = await cdp.evaluate(
                    session_id,
                    STATE_JS,
                    await_promise=False,
                    timeout=10,
                )
            except Exception as exc:  # page may be navigating
                state = {"error": str(exc)}
            if (
                state.get("hcaptcha") == "object"
                and state.get("widget") is True
            ):
                break
            await asyncio.sleep(1)
        else:
            raise RuntimeError(
                "Playground tab loaded but hCaptcha widget did not appear: "
                f"{state!r}"
            )

        label = json.dumps(TAB_LABEL, ensure_ascii=False)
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

        # Keep the window unambiguous: close leftover blank tabs.
        targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
        for target in targets:
            if (
                target.get("type") == "page"
                and target.get("url") == "about:blank"
                and target.get("targetId") != page["targetId"]
            ):
                try:
                    await cdp.send(
                        "Target.closeTarget",
                        {"targetId": target["targetId"]},
                    )
                except Exception:
                    pass

        return {
            "target_id": page["targetId"],
            "url": page.get("url"),
            "title": TAB_LABEL,
            "hcaptcha": state.get("hcaptcha"),
            "widget": state.get("widget"),
        }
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
    ws_url = wait_for_ws()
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
                "playground": info,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"Playground tab: {info['target_id']}")
    print(f"hCaptcha: {info['hcaptcha']} widget={info['widget']}")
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["start", "status", "stop"])
    args = parser.parse_args()
    if args.command == "start":
        cmd_start()
    elif args.command == "status":
        cmd_status()
    else:
        cmd_stop()


if __name__ == "__main__":
    main()
