#!/usr/bin/env python3
"""Read public Playground image schemas and controls without generating output."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import urllib.request
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nim_openai.cdp import CDPClient
from nim_openai.nebula_raf import install_nebula_control

PAGES = {
    "flux3": ("black-forest-labs/flux-3-image-klein", "flux-3-image-klein"),
    "qwen-image": ("qwen/qwen-image", "qwen-image"),
    "qwen-image-edit": ("qwen/qwen-image-edit", "qwen-image-edit"),
    "flux2": ("black-forest-labs/flux_2-klein-4b", "flux_2-klein-4b"),
}
STATE_JS = r"""(() => ({
  url: location.href,
  text: document.body.innerText.slice(-4200),
  run: [...document.querySelectorAll('button')].some(e => e.innerText.trim() === 'Run'),
  modes: [...document.querySelectorAll('[role=combobox]')].map(e => e.innerText.trim()),
  prompt: [...document.querySelectorAll('textarea')].map(e => e.placeholder),
  inputs: [...document.querySelectorAll('input')].map(e => ({
    type: e.type, name: e.name, accept: e.accept, placeholder: e.placeholder
  })),
  buttons: [...document.querySelectorAll('button')].map(e => e.innerText.trim()).filter(Boolean).slice(-20),
  hcaptcha: typeof hcaptcha,
  widget: !!document.querySelector('iframe[data-hcaptcha-widget-id]'),
  images: [...document.querySelectorAll('img')].map(e => ({alt: e.alt, src: e.src.slice(0, 100)})).slice(-10),
  specs: performance.getEntriesByType('resource').map(e => e.name).filter(
    u => u.includes('/spec') || u.includes('partner-endpoints') || u.includes('/predict/')
  ).slice(-8),
  nebula: window.__nebulaRafControl?.state?.() || null,
  rafSource: window.__probeRafSource || null
}))()"""
FETCH_JS = """(async () => {
  const response = await fetch(%s);
  return {status: response.status, body: await response.text()};
})()"""


def public_spec(value: dict[str, Any]) -> dict[str, Any]:
    """Keep public API metadata, discard account/request-specific fields."""
    if isinstance(value.get("openApi"), dict):
        value = value["openApi"]
    paths = value.get("paths") or {}
    schemas = (value.get("components") or {}).get("schemas") or {}
    return {
        "info": value.get("info"),
        "paths": paths,
        "request": schemas.get("ImageRequest"),
        "response": schemas.get("ImageResponse"),
        "artifact": schemas.get("Artifact"),
    }


async def cdp_state(cdp: CDPClient, sid: str) -> dict[str, Any]:
    return await cdp.evaluate(sid, STATE_JS, await_promise=False, timeout=10)


async def wait_ready(cdp: CDPClient, sid: str, timeout: float = 100) -> dict[str, Any]:
    for _ in range(int(timeout)):
        try:
            state = await cdp_state(cdp, sid)
            if state["run"] and state["hcaptcha"] == "object":
                return state
            for label in ("Accept All", "Acknowledge & Continue"):
                clicked = await cdp.evaluate(
                    sid,
                    """(() => {
                  const b = [...document.querySelectorAll('button')].find(
                    e => e.innerText.trim() === %s && e.getBoundingClientRect().width > 0
                  );
                  if (!b) return false; b.click(); return true;
                })()"""
                    % json.dumps(label),
                    await_promise=False,
                )
                if clicked:
                    await asyncio.sleep(1)
        except Exception:
            pass
        await asyncio.sleep(1)
    return await cdp_state(cdp, sid)


async def inspect_one(
    cdp: CDPClient, name: str, page: tuple[str, str]
) -> dict[str, Any]:
    route, artifact = page
    url = f"https://build.nvidia.com/{route}?snippet_tab=Try"
    existing = await cdp.find_pages(f"build.nvidia.com/{route}")
    if existing:
        raise RuntimeError(
            f"refusing to inspect unowned existing page for {name}; "
            "use an isolated Chrome with no matching production tabs"
        )
    created = await cdp.send(
        "Target.createBrowserContext", {"disposeOnDetach": False}
    )
    context_id = created["browserContextId"]
    created = await cdp.send(
        "Target.createTarget",
        {
            "url": "about:blank",
            "browserContextId": context_id,
            "background": False,
        },
    )
    target = {"targetId": created["targetId"]}
    try:
        sid = await cdp.attach(target["targetId"])
        await cdp.send("Page.enable", session_id=sid)
        await install_nebula_control(cdp, sid, paused=True)
        await cdp.send(
            "Emulation.setFocusEmulationEnabled", {"enabled": True}, session_id=sid
        )
        await cdp.send("Page.navigate", {"url": url}, session_id=sid)
        state = await wait_ready(cdp, sid)
        # Observe the next animation callback's exact chunk, never infer minified names.
        await cdp.evaluate(
            sid,
            """(() => {
          if (window.__probeRafInstalled) return true;
          window.__probeRafInstalled = true;
          const original = requestAnimationFrame;
          window.requestAnimationFrame = callback => {
            if (!window.__probeRafSource) window.__probeRafSource = new Error().stack;
            return original(callback);
          };
          return true;
        })()""",
            await_promise=False,
        )
        await asyncio.sleep(1)
        state = await cdp_state(cdp, sid)
        metadata = {}
        for kind, endpoint in (
            (
                "spec",
                f"https://api.ngc.nvidia.com/v2/endpoints/qc69jvmznzxy/{artifact}/spec",
            ),
            (
                "partner",
                f"https://buildapi.ngc.nvidia.com/v2/build/endpoints/qc69jvmznzxy/{artifact}/partner-endpoints",
            ),
        ):
            response = await cdp.evaluate(sid, FETCH_JS % json.dumps(endpoint), timeout=30)
            result: dict[str, Any] = {"status": response["status"]}
            try:
                body = json.loads(response["body"])
            except ValueError:
                result["body"] = response["body"][:300]
            else:
                if kind == "spec":
                    result["schema"] = public_spec(body)
                else:
                    # Preserve endpoint metadata only; do not print credentials or cookies.
                    result["metadata"] = body
            metadata[kind] = result
        return {
            "name": name,
            "page_url": url,
            "target_id": target["targetId"],
            "state": state,
            **metadata,
        }
    finally:
        await cdp.send("Target.closeTarget", {"targetId": target["targetId"]})
        await cdp.send(
            "Target.disposeBrowserContext", {"browserContextId": context_id}
        )


async def main(args: argparse.Namespace) -> int:
    version = json.load(
        urllib.request.urlopen(f"http://127.0.0.1:{args.cdp_port}/json/version")
    )
    cdp = CDPClient(version["webSocketDebuggerUrl"], timeout=20)
    await cdp.connect()
    results = []
    try:
        for name in args.models:
            result = await inspect_one(cdp, name, PAGES[name])
            results.append(result)
            destination = Path(args.output) / f"{name}.json"
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(
                json.dumps(result, indent=2, ensure_ascii=False) + "\n"
            )
            state = result["state"]
            print(
                json.dumps(
                    {
                        "name": name,
                        "run": state["run"],
                        "widget": state["widget"],
                        "inputs": state["inputs"],
                        "modes": state["modes"],
                        "spec": result["spec"]["status"],
                        "partner": result["partner"]["status"],
                        "text": state["text"][-350:],
                        "output": str(destination),
                    },
                    ensure_ascii=False,
                )
            )
    finally:
        await cdp.close()
    return 0 if all(r["state"]["run"] for r in results) else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cdp-port", type=int, default=21509)
    parser.add_argument("--models", nargs="+", choices=PAGES, default=list(PAGES))
    parser.add_argument(
        "--output", default="reports/acceptance/nvidia-image-provider/probe"
    )
    raise SystemExit(asyncio.run(main(parser.parse_args())))
