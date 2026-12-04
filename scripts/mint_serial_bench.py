#!/usr/bin/env python3
"""Mint-only benchmark for one production-style TokenBroker.

No inference request is sent. Records wall-clock mint latency, not raw token
values; short SHA-256 fingerprints make token reuse observable.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from nim_openai.cdp import CDPClient  # noqa: E402
from nim_openai.config import Config
from nim_openai.tokens import TokenBroker


async def measure(broker: TokenBroker, index: int, mode: str) -> dict[str, object]:
    started_ts = time.time()
    started = time.monotonic()
    try:
        lease = await broker.acquire()
        result: dict[str, object] = {
            "index": index,
            "mode": mode,
            "mint_ok": True,
            "token_len": len(lease.value),
            "token_fingerprint": hashlib.sha256(lease.value.encode()).hexdigest()[:12],
        }
    except Exception as exc:  # noqa: BLE001 - every lab failure is recorded
        result = {
            "index": index,
            "mode": mode,
            "mint_ok": False,
            "error": f"{type(exc).__name__}: {exc}"[:500],
        }
    result.update(
        started_ts=started_ts,
        mint_ms=round((time.monotonic() - started) * 1000),
        completed_ts=time.time(),
    )
    return result


async def run(args: argparse.Namespace) -> int:
    cdp = CDPClient(args.ws, timeout=30)
    broker = TokenBroker(
        cdp,
        page_url_substr=Config.page_url_substr,
        page_url=Config.page_url,
        mint_timeout=30,
    )
    out = Path(args.out).expanduser()
    out.parent.mkdir(parents=True, exist_ok=True)
    results: list[dict[str, object]] = []
    try:
        if args.mode == "serial":
            for index in range(args.count):
                record = await measure(broker, index, args.mode)
                results.append(record)
                print(json.dumps(record, ensure_ascii=False), flush=True)
        else:
            results = await asyncio.gather(*(
                measure(broker, index, args.mode) for index in range(args.count)
            ))
            for record in results:
                print(json.dumps(record, ensure_ascii=False), flush=True)
        out.write_text(
            "".join(json.dumps(item, ensure_ascii=False) + "\n" for item in results),
            encoding="utf-8",
        )
    finally:
        await broker.close()
    return 0 if all(item["mint_ok"] for item in results) else 1


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ws", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--mode", choices=("serial", "concurrent"), required=True)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    raise SystemExit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
