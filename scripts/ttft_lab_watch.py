#!/usr/bin/env python3
"""Passively sample per-node TTFT counters from the production wrappers.

Read-only: no model requests are sent. Each wrapper exposes cumulative
``ttft_ms_total`` and ``ttft_samples_total``; the delta between polls is the
TTFT of the requests completed in that interval.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from pathlib import Path
from typing import Any

import httpx

NODES = {
    8000: "ph01",
    8001: "vietnam01",
    8002: "malaysia01",
    8003: "thailand01",
}


async def sample(client: httpx.AsyncClient, port: int) -> dict[str, Any] | None:
    try:
        response = await client.get(f"http://127.0.0.1:{port}/metrics")
        data = response.json()
        return {
            "port": port,
            "node": NODES[port],
            "ttft_ms_total": data.get("ttft_ms_total"),
            "ttft_samples_total": data.get("ttft_samples_total"),
            "requests_total": data.get("requests_total"),
            "prompt_tokens_total": data.get("prompt_tokens_total"),
            "completion_tokens_total": data.get("completion_tokens_total"),
            "active_streams": data.get("active_streams"),
            "active_requests": data.get("active_requests"),
            "errors_total": data.get("errors_total"),
        }
    except Exception as exc:  # noqa: BLE001 - observation only
        return {
            "port": port,
            "node": NODES[port],
            "error": f"{type(exc).__name__}: {exc}"[:200],
        }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument("--duration", type=float, default=1200.0)
    parser.add_argument("--interval", type=float, default=5.0)
    args = parser.parse_args()
    out = Path(args.out).expanduser()
    out.parent.mkdir(parents=True, exist_ok=True)
    previous: dict[int, dict[str, Any]] = {}
    deadline = time.monotonic() + args.duration
    async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
        while time.monotonic() < deadline:
            now = time.time()
            results = await asyncio.gather(
                *(sample(client, port) for port in NODES)
            )
            for item in results:
                if item is None or "error" in item:
                    continue
                port = item["port"]
                prior = previous.get(port)
                event = {
                    "ts": now,
                    "node": item["node"],
                    "port": port,
                    "active_streams": item["active_streams"],
                    "active_requests": item["active_requests"],
                    "requests_total": item["requests_total"],
                    "errors_total": item["errors_total"],
                }
                current_samples = item["ttft_samples_total"] or 0
                current_total = item["ttft_ms_total"] or 0.0
                if prior is not None:
                    new_samples = current_samples - (prior["ttft_samples_total"] or 0)
                    new_total = current_total - (prior["ttft_ms_total"] or 0.0)
                    if new_samples > 0:
                        event["new_samples"] = new_samples
                        event["avg_ttft_ms"] = round(new_total / new_samples, 1)
                        event["new_prompt_tokens"] = (
                            (item.get("prompt_tokens_total") or 0)
                            - (prior.get("prompt_tokens_total") or 0)
                        )
                        event["new_completion_tokens"] = (
                            (item.get("completion_tokens_total") or 0)
                            - (prior.get("completion_tokens_total") or 0)
                        )
                        with out.open("a", encoding="utf-8") as handle:
                            handle.write(json.dumps(event, ensure_ascii=False) + "\n")
                        print(json.dumps(event, ensure_ascii=False), flush=True)
                previous[port] = item
            await asyncio.sleep(args.interval)


if __name__ == "__main__":
    asyncio.run(main())
