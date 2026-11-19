#!/usr/bin/env python3
"""Read-only Playground page diagnostics; never prints CAPTCHA tokens or prompts."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from nim_openai.cdp import CDPClient  # noqa: E402
from nim_openai.tokens import STATE_JS  # noqa: E402

INTERESTING_EVENTS = {
    "Runtime.exceptionThrown",
    "Runtime.consoleAPICalled",
    "Log.entryAdded",
    "Network.loadingFailed",
    "Page.frameNavigated",
    "Page.frameStartedLoading",
    "Inspector.targetCrashed",
}


class EventRecorder:
    """Capture bounded diagnostic events, excluding payloads and credentials."""

    def __init__(self, limit: int = 200) -> None:
        self.events: list[dict[str, Any]] = []
        self.limit = limit

    async def __call__(self, message: dict[str, Any]) -> None:
        method = message.get("method")
        if method not in INTERESTING_EVENTS or len(self.events) >= self.limit:
            return
        params = message.get("params") or {}
        item: dict[str, Any] = {"method": method}
        if method == "Runtime.exceptionThrown":
            details = params.get("exceptionDetails") or {}
            item.update({
                "text": details.get("text"),
                "url": details.get("url"),
                "line": details.get("lineNumber"),
                "description": (details.get("exception") or {}).get("description"),
            })
        elif method == "Runtime.consoleAPICalled":
            item.update({
                "type": params.get("type"),
                "args": [str(arg.get("value") or arg.get("description") or "")[:500]
                         for arg in params.get("args") or []],
            })
        elif method == "Log.entryAdded":
            entry = params.get("entry") or {}
            item.update({key: entry.get(key) for key in ("level", "text", "url")})
        elif method == "Network.loadingFailed":
            item.update({key: params.get(key) for key in (
                "requestId", "errorText", "blockedReason", "type", "canceled",
            )})
        elif method == "Page.frameNavigated":
            frame = params.get("frame") or {}
            item.update({"url": frame.get("url"), "frameId": frame.get("id")})
        self.events.append(item)


async def _wait_for_page(client: CDPClient, session_id: str, seconds: float) -> dict[str, Any]:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            state = await client.evaluate(
                session_id, STATE_JS, await_promise=False, timeout=5,
            )
        except Exception as exc:
            state = {"error": str(exc)}
        print(json.dumps(state, ensure_ascii=False), flush=True)
        if state.get("widget") and state.get("hcaptcha") == "object":
            return state
        await asyncio.sleep(1)
    return state


async def _upstream_smoke(
    client: CDPClient, session_id: str, model: dict[str, Any], proxy: str,
    read_timeout: float,
) -> dict[str, Any]:
    """Mint once and POST a tiny prompt, exposing no token or generated text."""
    from nim_openai.tokens import MINT_JS

    started = time.monotonic()
    try:
        token = await client.evaluate(session_id, MINT_JS, await_promise=True, timeout=30)
        if not isinstance(token, str) or not token:
            raise RuntimeError("CAPTCHA mint returned no token")
        return await _post_smoke(model, proxy, token, started, read_timeout)
    except Exception as exc:
        return {
            "elapsed_s": round(time.monotonic() - started, 2),
            "error": f"{type(exc).__name__}: {exc}"[:2000],
        }


async def _post_smoke(
    model: dict[str, Any], proxy: str, token: str, started: float,
    read_timeout: float,
) -> dict[str, Any]:
    payload = {
        "model": model["upstream_model"],
        "messages": [{"role": "user", "content": "Reply OK."}],
        "max_tokens": 64,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    url = (
        "https://buildapi.ngc.nvidia.com/v2/predict/models/"
        f"{model['namespace']}/{model['artifact_name']}"
    )
    headers = {
        "nv-function-id": model["function_id"],
        "nv-captcha-token": token,
    }
    async with httpx.AsyncClient(
        proxy=proxy, trust_env=False,
        timeout=httpx.Timeout(read_timeout, connect=15),
    ) as http:
        async with http.stream("POST", url, headers=headers, json=payload) as response:
            status = response.status_code
            events = []
            if status != 200:
                error = (await response.aread()).decode(errors="replace")[:2000]
                return {
                    "token_length": len(token), "status": status,
                    "elapsed_s": round(time.monotonic() - started, 2), "error": error,
                }
            async for raw in response.aiter_lines():
                if not raw.startswith("data:"):
                    continue
                data = raw[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    event = json.loads(data)
                except ValueError:
                    continue
                summary = {"keys": sorted(event)}
                if event.get("model"):
                    summary["model"] = event["model"]
                if event.get("usage"):
                    summary["usage"] = event["usage"]
                choices = event.get("choices") or []
                if choices:
                    summary["choice_keys"] = sorted(choices[0])
                    delta = choices[0].get("delta") or {}
                    summary["delta_keys"] = sorted(delta)
                    if choices[0].get("finish_reason"):
                        summary["finish_reason"] = choices[0]["finish_reason"]
                events.append(summary)
                if len(events) >= 4 and any("usage" in e for e in events):
                    break
            return {
                "token_length": len(token), "status": status,
                "elapsed_s": round(time.monotonic() - started, 2), "events": events,
            }


@dataclass(frozen=True)
class ProbeOptions:
    ws_file: Path
    url: str
    seconds: float
    output: Path
    smoke: bool = False
    upstream_model: str = ""
    proxy: str = ""
    read_timeout: float = 90.0


async def probe(options: ProbeOptions) -> int:
    client = CDPClient(options.ws_file.read_text().strip(), timeout=30)
    recorder = EventRecorder()
    client.add_event_listener(recorder)
    await client.connect()
    states: list[dict[str, Any]] = []
    specs = []
    smoke = None
    context = None
    try:
        context = await client.send("Target.createBrowserContext", {"disposeOnDetach": True})
        created = await client.send("Target.createTarget", {
            "url": options.url,
            "browserContextId": context["browserContextId"],
            "background": False,
        })
        target_id = created["targetId"]
        session_id = await client.attach(target_id)
        for method in ("Runtime.enable", "Log.enable", "Network.enable", "Page.enable"):
            await client.send(method, session_id=session_id)
        await client.send("Network.setCacheDisabled", {"cacheDisabled": True}, session_id=session_id)
        await client.send("Page.navigate", {"url": options.url}, session_id=session_id)
        states.append(await _wait_for_page(client, session_id, options.seconds))
        resources = await client.evaluate(
            session_id,
            "performance.getEntriesByType('resource').map(e=>e.name).filter(u=>u.includes('/spec?'))",
            await_promise=False,
            timeout=5,
        )
        for url in dict.fromkeys(resources or []):
            spec = await client.evaluate(
                session_id,
                f"fetch({json.dumps(url)}).then(async r=>{{const d=await r.json(); return {{status:r.status,artifactName:d.artifactName,namespace:d.namespace,functionId:d.nvcfFunctionId,inferencePath:d.nvcfInferencePath}}}})",
                await_promise=True,
                timeout=30,
            )
            specs.append(spec)
            print(json.dumps({"spec": spec}, ensure_ascii=False), flush=True)
        if options.smoke and states[-1].get("widget") and specs:
            model_spec = {
                "upstream_model": options.upstream_model,
                "namespace": specs[0]["namespace"],
                "artifact_name": specs[0]["artifactName"],
                "function_id": specs[0]["functionId"],
            }
            smoke = await _upstream_smoke(
                client, session_id, model_spec, options.proxy, options.read_timeout,
            )
            print(json.dumps({"smoke": smoke}, ensure_ascii=False), flush=True)
    finally:
        if context is not None:
            try:
                await client.send("Target.disposeBrowserContext", {
                    "browserContextId": context["browserContextId"],
                })
            except Exception as exc:
                print(f"probe context cleanup: {exc}", file=sys.stderr)
        await client.close()
    report = {
        "model": options.url, "states": states, "events": recorder.events,
        "specs": specs, "smoke": smoke,
    }
    options.output.parent.mkdir(parents=True, exist_ok=True)
    options.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(f"events={len(recorder.events)} report={options.output}")
    return 0 if states and states[-1].get("widget") else 1


async def probe_one(client: CDPClient, model: str, seconds: float) -> dict[str, Any]:
    """Mint in an isolated context using this worker's own CDP connection."""
    from nim_openai.tokens import MINT_JS

    context = None
    started = time.monotonic()
    try:
        await client.connect()
        context = await client.send("Target.createBrowserContext", {"disposeOnDetach": True})
        created = await client.send("Target.createTarget", {
            "url": model,
            "browserContextId": context["browserContextId"],
            "background": False,
        })
        session_id = await client.attach(created["targetId"])
        state = await _wait_for_page(client, session_id, seconds)
        if not state.get("widget"):
            return {"error": "widget not loaded", "elapsed_s": round(time.monotonic() - started, 2)}
        token = await client.evaluate(session_id, MINT_JS, await_promise=True, timeout=30)
        return {
            "token_length": len(token) if isinstance(token, str) else 0,
            "token_fingerprint": hashlib.sha256(token.encode()).hexdigest()[:12],
            "elapsed_s": round(time.monotonic() - started, 2),
        }
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"[:1000], "elapsed_s": round(time.monotonic() - started, 2)}
    finally:
        if context is not None:
            try:
                await client.send("Target.disposeBrowserContext", {
                    "browserContextId": context["browserContextId"],
                })
            except Exception:
                pass
        await client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument("--ws-file", type=Path, required=True)
    parser.add_argument("--seconds", type=float, default=30)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--upstream-model", required=True)
    parser.add_argument("--proxy", required=True)
    parser.add_argument("--read-timeout", type=float, default=90)
    parser.add_argument("--concurrency", type=int, default=1)
    args = parser.parse_args()
    if args.concurrency > 1:
        async def concurrent_probe():
            clients = [CDPClient(args.ws_file.read_text().strip(), timeout=30) for _ in range(args.concurrency)]
            results = await asyncio.gather(*(
                probe_one(client, args.url, args.seconds)
                for client in clients
            ))
            report = {"model": args.url, "concurrency": args.concurrency, "results": results}
            args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
            print(json.dumps(report, ensure_ascii=False))
            return 0 if all(item.get("token_length") for item in results) else 1

        raise SystemExit(asyncio.run(concurrent_probe()))
    raise SystemExit(asyncio.run(probe(ProbeOptions(
        ws_file=args.ws_file,
        url=args.url,
        seconds=args.seconds,
        output=args.output,
        smoke=args.smoke,
        upstream_model=args.upstream_model,
        proxy=args.proxy,
        read_timeout=args.read_timeout,
    ))))


if __name__ == "__main__":
    main()
