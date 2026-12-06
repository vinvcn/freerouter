from __future__ import annotations

import asyncio
import json
import statistics
import time
from pathlib import Path

import httpx

BASE = "http://127.0.0.1:18011"
MODEL = "playground/moonshotai/kimi-k3.1-pro"
OUT = Path("/home/pc/projects/intercept_nvidia_nim_web-race/reports/acceptance/playground-race-20261206")


def token_delta(chunk: bytes) -> bool:
    for line in chunk.splitlines():
        if not line.startswith(b"data: ") or line == b"data: [DONE]":
            continue
        try:
            payload = json.loads(line[6:])
        except json.JSONDecodeError:
            continue
        for choice in payload.get("choices") or []:
            delta = choice.get("delta") or {}
            if any(delta.get(key) for key in ("content", "reasoning_content", "reasoning", "tool_calls")):
                return True
    return False


def summary(values: list[float]) -> dict[str, float | int | None]:
    if not values:
        return {"samples": 0, "median_ms": None, "p25_ms": None, "p75_ms": None, "min_ms": None, "max_ms": None}
    ordered = sorted(values)
    return {
        "samples": len(values),
        "median_ms": round(statistics.median(ordered), 1),
        "p25_ms": round(statistics.median(ordered[: len(ordered) // 2]) if len(ordered) > 1 else ordered[0], 1),
        "p75_ms": round(statistics.median(ordered[(len(ordered) + 1) // 2:]) if len(ordered) > 1 else ordered[0], 1),
        "min_ms": round(ordered[0], 1),
        "max_ms": round(ordered[-1], 1),
    }


async def snapshot(client: httpx.AsyncClient) -> dict:
    metrics = (await client.get("/metrics")).json()["routing"]
    return {"routes_total": metrics["routes_total"], "race": metrics["playground_race"]}


def delta(before: dict, after: dict) -> dict:
    br, ar = before["race"], after["race"]
    keys = (
        "requests_total", "attempts_total", "winner_selected_total",
        "losers_cancelled_total", "all_failed_total", "client_cancelled_total",
    )
    nodes = {}
    all_names = set(br.get("models", {}).get(MODEL, {}).get("nodes", {})) | set(ar.get("models", {}).get(MODEL, {}).get("nodes", {}))
    for name in all_names:
        bn = br.get("models", {}).get(MODEL, {}).get("nodes", {}).get(name, {})
        an = ar.get("models", {}).get(MODEL, {}).get("nodes", {}).get(name, {})
        item = {key: an.get(key, 0) - bn.get(key, 0) for key in ("attempts_total", "wins_total", "cancelled_total", "headers_errors_total")}
        if any(item.values()):
            nodes[name] = item
    return {
        "routes_total": after["routes_total"] - before["routes_total"],
        **{key: ar[key] - br[key] for key in keys},
        "nodes": nodes,
    }


async def main() -> None:
    results = []
    async with httpx.AsyncClient(base_url=BASE, timeout=httpx.Timeout(120, connect=10)) as client:
        for lanes in (1, 2, 3, 4, 5):
            setting = {"action": "set_model", "model": MODEL, "enabled": lanes > 1, "lanes": max(2, lanes)}
            response = await client.post("/control/playground-race/settings", json=setting)
            response.raise_for_status()
            active = response.json()["models"][MODEL]
            assert active == {"enabled": lanes > 1, "lanes": max(2, lanes)}, active
            for sample in range(1, 9):
                before = await snapshot(client)
                body = {
                    "model": MODEL,
                    "messages": [{"role": "user", "content": f"Race acceptance lanes={lanes} sample={sample}. Think briefly, then answer OK."}],
                    "stream": True,
                    "max_tokens": 8,
                    "temperature": 0,
                }
                started = time.perf_counter()
                headers_ms = None
                ttft_ms = None
                raw = bytearray()
                status = None
                error = None
                try:
                    async with client.stream("POST", "/v1/chat/completions", json=body) as response:
                        status = response.status_code
                        headers_ms = (time.perf_counter() - started) * 1000
                        if status == 200:
                            async for chunk in response.aiter_bytes():
                                if ttft_ms is None and token_delta(chunk):
                                    ttft_ms = (time.perf_counter() - started) * 1000
                                raw.extend(chunk)
                        else:
                            raw.extend(await response.aread())
                except Exception as exc:
                    error = f"{type(exc).__name__}: {exc}"
                total_ms = (time.perf_counter() - started) * 1000
                after = await snapshot(client)
                counts = delta(before, after)
                item = {
                    "lanes": lanes,
                    "sample": sample,
                    "status": status,
                    "headers_ms": round(headers_ms, 1) if headers_ms is not None else None,
                    "ttft_ms": round(ttft_ms, 1) if ttft_ms is not None else None,
                    "total_ms": round(total_ms, 1),
                    "done": bytes(raw).rstrip().endswith(b"data: [DONE]"),
                    "bytes": len(raw),
                    "error": error,
                    "response_tail": bytes(raw)[-500:].decode(errors="replace"),
                    "counts": counts,
                }
                results.append(item)
                OUT.joinpath("samples.json").write_text(json.dumps(results, indent=2, ensure_ascii=False))
                print(json.dumps(item, ensure_ascii=False), flush=True)
                await asyncio.sleep(1)
    groups = []
    for lanes in (1, 2, 3, 4, 5):
        items = [item for item in results if item["lanes"] == lanes]
        good = [item for item in items if item["status"] == 200 and item["ttft_ms"] is not None and item["done"]]
        groups.append({
            "lanes": lanes,
            "requests": len(items),
            "successes": len(good),
            "headers": summary([item["headers_ms"] for item in good]),
            "ttft": summary([item["ttft_ms"] for item in good]),
            "routes": [item["counts"]["routes_total"] for item in items],
            "attempts": [item["counts"]["attempts_total"] for item in items],
            "winners": [item["counts"]["winner_selected_total"] for item in items],
            "cancelled": [item["counts"]["losers_cancelled_total"] for item in items],
        })
    OUT.joinpath("summary.json").write_text(json.dumps(groups, indent=2))
    print("SUMMARY", json.dumps(groups, indent=2), flush=True)


asyncio.run(main())
