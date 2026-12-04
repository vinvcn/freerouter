#!/usr/bin/env python3
"""Parameterized N-way concurrent burst bench for the concurrency bottleneck lab.

Sends N simultaneous upstream LLM requests through a single lab Chrome/TokenBroker,
recording per-attempt timing (mint, headers, first token, total) and full error
details (status, body, capacity markers). Never touches production.

Usage:
    python3 scripts/concurrency_burst.py \
        --ws-file $LAB/instances/lab-kimi/ph-chrome.ws \
        --proxy http://127.0.0.1:22045 \
        --out $LAB/results/burst.jsonl \
        --concurrency 10 \
        --rounds 3 \
        --mode full

Modes:
    full       — mint N tokens serially (via shared TokenBroker), then fire N
                 concurrent upstream requests. Measures the real wrapper path.
    upstream   — mint N tokens serially, then fire N concurrent requests with
                 per-request independent httpx clients (no shared pool).
    mint_only  — only mint N tokens (no upstream), measure mint timing.
"""

from __future__ import annotations

import argparse
import asyncio
import time
from pathlib import Path
from typing import Any

from nim_openai.cdp import CDPClient
from nim_openai.config import Config
from nim_openai.tokens import TokenBroker
from nim_openai.upstream import UpstreamClient

# Reuse the lab bench's payload/send/emit machinery.
from scripts.ttft_lab_bench import (
    emit,
    mint,
    payload_for,
    production_state,
    send,
    wait_for_quiet,
)


async def run_burst(
    broker: TokenBroker,
    upstream: UpstreamClient,
    *,
    concurrency: int,
    round_id: int,
    out: Path,
    max_tokens: int = 64,
    prompt: str | None = None,
    mode: str = "full",
) -> list[dict[str, Any]]:
    """One burst: mint N tokens, fire N concurrent upstream requests."""
    payload = payload_for(max_tokens=max_tokens, prompt=prompt) if prompt else payload_for(max_tokens=max_tokens)
    await production_state()
    burst_start = time.monotonic()
    burst_ts = time.time()

    # Phase 1: mint N tokens serially (shared TokenBroker = production path).
    mint_tasks = []
    for i in range(concurrency):
        mint_tasks.append(mint(broker))
    mint_results = await asyncio.gather(*mint_tasks)

    leases = []
    mint_records = []
    for i, (lease, mint_rec) in enumerate(mint_results):
        mint_rec["request_index"] = i
        mint_rec["round_id"] = round_id
        mint_records.append(mint_rec)
        if lease is not None:
            leases.append((i, lease, mint_rec))
        else:
            # Record the mint failure and skip this request.
            record = {
                "label": f"r{round_id}_req{i}_mint_fail",
                "round_id": round_id,
                "request_index": i,
                "concurrency": concurrency,
                "mode": mode,
                "started_ts": burst_ts,
                **mint_rec,
            }
            emit(out, record)

    mint_phase_ms = round((time.monotonic() - burst_start) * 1000)

    if not leases:
        return mint_records

    # Phase 2: fire all requests concurrently.
    send_start = time.monotonic()

    if mode == "upstream":
        # Each request gets its own UpstreamClient (no shared connection pool).
        async def send_independent(idx: int, lease: Any, mint_rec: dict) -> dict:
            client = UpstreamClient(
                Config.buildapi_url,
                function_id=Config.function_id,
                connect_timeout=15,
                read_timeout=300,
                proxy=upstream.proxy,
            )
            try:
                extra = {
                    **mint_rec,
                    "round_id": round_id,
                    "request_index": idx,
                    "concurrency": concurrency,
                    "mode": mode,
                    "burst_start_ts": burst_ts,
                    "mint_phase_ms": mint_phase_ms,
                }
                return await send(
                    client, payload, lease.value,
                    label=f"r{round_id}_req{idx}",
                    stop_after="done",
                    max_wait_s=120,
                    extra=extra,
                )
            finally:
                await client.close()

        results = await asyncio.gather(*(
            send_independent(idx, lease, mint_rec)
            for idx, lease, mint_rec in leases
        ))
    else:
        # Shared UpstreamClient (production-like: shared httpx pool).
        results = await asyncio.gather(*(
            send(
                upstream, payload, lease.value,
                label=f"r{round_id}_req{idx}",
                stop_after="done",
                max_wait_s=120,
                extra={
                    **mint_rec,
                    "round_id": round_id,
                    "request_index": idx,
                    "concurrency": concurrency,
                    "mode": mode,
                    "burst_start_ts": burst_ts,
                    "mint_phase_ms": mint_phase_ms,
                },
            )
            for idx, lease, mint_rec in leases
        ))

    send_phase_ms = round((time.monotonic() - send_start) * 1000)
    total_burst_ms = round((time.monotonic() - burst_start) * 1000)

    # Emit all results.
    for record in results:
        record["send_phase_ms"] = send_phase_ms
        record["total_burst_ms"] = total_burst_ms
        emit(out, record)

    return results


async def run_mint_only(
    broker: TokenBroker,
    *,
    concurrency: int,
    round_id: int,
    out: Path,
) -> None:
    """Mint N tokens concurrently via shared TokenBroker (tests lock queuing)."""
    burst_ts = time.time()
    start = time.monotonic()

    tasks = [mint(broker) for _ in range(concurrency)]
    results = await asyncio.gather(*tasks)

    total_ms = round((time.monotonic() - start) * 1000)

    for i, (lease, mint_rec) in enumerate(results):
        record = {
            "label": f"mint_r{round_id}_req{i}",
            "round_id": round_id,
            "request_index": i,
            "concurrency": concurrency,
            "mode": "mint_only",
            "started_ts": burst_ts,
            "total_burst_ms": total_ms,
            **mint_rec,
        }
        emit(out, record)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ws-file", type=Path, required=True)
    parser.add_argument("--proxy", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--concurrency", type=int, required=True)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--max-tokens", type=int, default=64)
    parser.add_argument("--mode", choices=("full", "upstream", "mint_only"), default="full")
    parser.add_argument("--quiet-wait", type=float, default=30.0)
    parser.add_argument("--inter-round-sleep", type=float, default=10.0)
    args = parser.parse_args()

    ws_url = args.ws_file.read_text().strip()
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
        if args.mode == "mint_only":
            for round_id in range(args.rounds):
                await run_mint_only(
                    broker,
                    concurrency=args.concurrency,
                    round_id=round_id,
                    out=args.out,
                )
                if round_id < args.rounds - 1:
                    await asyncio.sleep(args.inter_round_sleep)
        else:
            # Wait for production to be quiet before starting.
            await wait_for_quiet(args.quiet_wait)

            for round_id in range(args.rounds):
                await run_burst(
                    broker,
                    upstream,
                    concurrency=args.concurrency,
                    round_id=round_id,
                    out=args.out,
                    max_tokens=args.max_tokens,
                    mode=args.mode,
                )
                if round_id < args.rounds - 1:
                    await asyncio.sleep(args.inter_round_sleep)
    finally:
        await upstream.close()
        await broker.close()


if __name__ == "__main__":
    asyncio.run(main())
