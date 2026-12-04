#!/usr/bin/env python3
"""Randomized interleaved concurrency re-test.

Runs N in random order across rounds to separate concurrency effects from
time-window effects. Each round picks a random permutation of the concurrency
levels, runs one burst at each level, and records everything to one JSONL.

Usage:
    python3 scripts/randomized_retest.py \
        --ws-file $LAB/instances/lab-kimi/ph-chrome.ws \
        --proxy http://127.0.0.1:22045 \
        --out $LAB/results/retest.jsonl \
        --levels 1 2 4 10 \
        --rounds 4
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from pathlib import Path

from nim_openai.cdp import CDPClient
from nim_openai.config import Config
from nim_openai.tokens import TokenBroker
from nim_openai.upstream import UpstreamClient

from scripts.concurrency_burst import run_burst
from scripts.ttft_lab_bench import wait_for_quiet


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ws-file", type=Path, required=True)
    parser.add_argument("--proxy", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--levels", type=int, nargs="+", default=[1, 2, 4, 10])
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--max-tokens", type=int, default=64)
    parser.add_argument("--inter-burst-sleep", type=float, default=20.0)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    ws_url = args.ws_file.read_text().strip()

    # Build the full schedule upfront so we can log it.
    schedule = []
    for round_id in range(args.rounds):
        perm = list(args.levels)
        rng.shuffle(perm)
        for n in perm:
            schedule.append((round_id, n))

    print(f"Schedule ({len(schedule)} bursts): {schedule}", flush=True)

    cdp = CDPClient(ws_url, timeout=30)
    broker = TokenBroker(
        cdp,
        page_url_substr=Config.page_url_substr,
        page_url=Config.page_url,
        mint_timeout=30,
    )
    upstream = UpstreamClient(
        Config.buildapi_url,
        function_id=Config.function_id,
        connect_timeout=15,
        read_timeout=300,
        proxy=args.proxy,
    )

    try:
        await wait_for_quiet(10)
        for i, (round_id, n) in enumerate(schedule):
            print(f"\n=== burst {i+1}/{len(schedule)}: round={round_id} N={n} ===", flush=True)
            burst_ts = time.time()
            try:
                await run_burst(
                    broker,
                    upstream,
                    concurrency=n,
                    round_id=round_id,
                    out=args.out,
                    max_tokens=args.max_tokens,
                    mode="full",
                )
            except Exception as exc:
                record = {
                    "label": f"retest_r{round_id}_n{n}_burst_error",
                    "round_id": round_id,
                    "concurrency": n,
                    "mode": "retest",
                    "started_ts": burst_ts,
                    "error": f"{type(exc).__name__}: {exc}"[:500],
                }
                with args.out.open("a") as f:
                    f.write(json.dumps(record, ensure_ascii=False) + "\n")
                print(f"  BURST ERROR: {exc}", flush=True)

            # Tag records from this burst with retest mode.
            # (run_burst already wrote them; we append a schedule marker.)
            with args.out.open("a") as f:
                f.write(json.dumps({
                    "label": "schedule_marker",
                    "round_id": round_id,
                    "concurrency": n,
                    "mode": "retest",
                    "burst_index": i,
                    "ts": time.time(),
                }) + "\n")

            if i < len(schedule) - 1:
                await asyncio.sleep(args.inter_burst_sleep)
    finally:
        await upstream.close()
        await broker.close()


if __name__ == "__main__":
    asyncio.run(main())
