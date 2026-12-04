#!/usr/bin/env python3
"""T16: per-profile scheduling queue test.

Three arms, randomized order per round:
  single10      - A alone mints 10 and fires 10 (baseline, same as before)
  sameip_split  - A and B each mint 5 and fire 5, SAME egress IP
  dualip_split  - A and C each mint 5 and fire 5, DIFFERENT egress IPs

If per-profile queues exist: sameip_split (2 profiles) should beat single10
(1 profile) even though the egress IP and total concurrency are identical.
If only per-IP queues exist: sameip_split ~= single10, dualip_split better.
If global capacity dominates: all three arms similar.

Every request is a single raw upstream attempt, independent httpx client,
no retry, no failover. Response headers and per-chunk arrival times recorded.
"""
from __future__ import annotations
import argparse, asyncio, json, random, time
from pathlib import Path
from nim_openai.cdp import CDPClient
from nim_openai.config import Config
from nim_openai.tokens import TokenBroker
from nim_openai.upstream import UpstreamClient
from scripts.ttft_lab_bench import mint, payload_for


async def fire_one(profile, proxy, idx, global_idx, arm, round_id, token, mint_ms,
                   minted_at, barrier, out, send_ts_holder):
    """Wait at the barrier, then send one request with its own httpx client."""
    client = UpstreamClient(Config.buildapi_url, function_id=Config.function_id,
                            connect_timeout=15, read_timeout=300, proxy=proxy)
    record = {
        "label": f"{arm}_r{round_id}_{profile}{idx}",
        "arm": arm, "round_id": round_id, "profile": profile,
        "request_index": idx, "global_index": global_idx,
        "mint_ms": mint_ms, "minted_at": minted_at,
    }
    try:
        await barrier.wait()
        send_ts = time.time()
        if send_ts_holder["t"] is None:
            send_ts_holder["t"] = send_ts
        record["actual_send_ts"] = send_ts
        record["send_offset_ms"] = round((send_ts - send_ts_holder["t"]) * 1000)
        record["token_age_at_send_ms"] = round((send_ts - minted_at) * 1000)
        started = time.monotonic()
        chunks = []
        try:
            async with client.open_stream(payload_for(max_tokens=64), token=token) as resp:
                record["http_status"] = resp.status_code
                record["headers_ms"] = round((time.monotonic() - started) * 1000)
                record["response_headers"] = {k.lower(): v for k, v in resp.headers.items()}
                if resp.status_code != 200:
                    body = await resp.aread()
                    record["error_body"] = body.decode("utf-8", "replace")[:800]
                    record["error"] = f"HTTP {resp.status_code}"
                else:
                    buf = ""
                    first_any = None
                    usage = None
                    done = False
                    async for raw in resp.aiter_bytes():
                        now_ms = round((time.monotonic() - started) * 1000)
                        buf += raw.decode("utf-8", "replace")
                        buf = buf.replace("\r\n", "\n")
                        while "\n\n" in buf:
                            event, buf = buf.split("\n\n", 1)
                            for line in event.splitlines():
                                if not line.startswith("data:"):
                                    continue
                                payload = line[5:].strip()
                                if not payload:
                                    continue
                                if payload == "[DONE]":
                                    done = True
                                    continue
                                chunks.append({"t_ms": now_ms, "bytes": len(payload)})
                                try:
                                    body = json.loads(payload)
                                except ValueError:
                                    continue
                                if isinstance(body.get("usage"), dict):
                                    usage = body["usage"]
                                for ch in body.get("choices") or []:
                                    d = ch.get("delta") or {}
                                    if first_any is None and (d.get("content") or d.get("reasoning_content")):
                                        first_any = now_ms
                    record["first_any_ms"] = first_any
                    record["usage"] = usage
                    record["done"] = done
                    record["chunk_timeline"] = chunks
                    if first_any is not None and usage:
                        gen_ms = record["total_ms"] - first_any if record.get("total_ms") else None
                        ct = usage.get("completion_tokens")
                        if gen_ms and ct:
                            record["generation_ms"] = gen_ms
                            record["generation_tps"] = round(ct * 1000 / gen_ms, 2)
        except Exception as exc:
            record["error"] = f"{type(exc).__name__}: {exc}"[:400]
            record["upstream_status"] = getattr(exc, "upstream_status", None)
            record["error_body"] = str(getattr(exc, "body", ""))[:800]
        record["total_ms"] = round((time.monotonic() - started) * 1000)
        if record.get("generation_ms") is None and record.get("first_any_ms") and record.get("usage"):
            gen_ms = record["total_ms"] - record["first_any_ms"]
            ct = (record["usage"] or {}).get("completion_tokens")
            if gen_ms and ct:
                record["generation_ms"] = gen_ms
                record["generation_tps"] = round(ct * 1000 / gen_ms, 2)
    finally:
        await client.close()
        with out.open("a") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
        print(f"  {record['label']}: status={record.get('http_status', 'ERR')} "
              f"mint={mint_ms}ms age={record.get('token_age_at_send_ms')}ms "
              f"ttft={record.get('first_any_ms')}ms total={record.get('total_ms')}ms "
              f"err={str(record.get('error', ''))[:60]}", flush=True)


async def run_arm(arm, round_id, profiles, out):
    """profiles: list of (name, broker, proxy, count)."""
    # Mint all tokens (parallel across profiles, serial within each broker).
    mint_jobs = []
    for name, broker, proxy, count in profiles:
        for i in range(count):
            mint_jobs.append((name, proxy, i, broker))
    results = await asyncio.gather(*[mint(b) for (_, _, _, b) in mint_jobs])

    tasks = []
    global_idx = 0
    barrier = asyncio.Barrier(len(mint_jobs))
    send_ts_holder = {"t": None}
    for (name, proxy, i, _), (lease, mint_rec) in zip(mint_jobs, results):
        if lease is None:
            with out.open("a") as f:
                f.write(json.dumps({"label": f"{arm}_r{round_id}_{name}{i}_mintfail",
                                    "arm": arm, "round_id": round_id, "profile": name,
                                    **mint_rec}, ensure_ascii=False) + "\n")
            continue
        minted_at = time.time() - (mint_rec.get("mint_ms", 0) / 1000)
        tasks.append(fire_one(name, proxy, i, global_idx, arm, round_id,
                              lease.value, mint_rec.get("mint_ms"), minted_at,
                              barrier, out, send_ts_holder))
        global_idx += 1
    if tasks:
        await asyncio.gather(*tasks)


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ws-a", type=Path, required=True)
    p.add_argument("--ws-b", type=Path, required=True)
    p.add_argument("--ws-c", type=Path, required=True)
    p.add_argument("--proxy-ab", required=True)
    p.add_argument("--proxy-c", required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--rounds", type=int, default=4)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--inter-arm-sleep", type=float, default=25.0)
    p.add_argument("--arms", nargs="+", default=["single10", "sameip_split", "dualip_split"])
    args = p.parse_args()

    rng = random.Random(args.seed)
    broker_a = TokenBroker(CDPClient(args.ws_a.read_text().strip(), timeout=30),
                           page_url_substr=Config.page_url_substr, page_url=Config.page_url, mint_timeout=30)
    broker_b = TokenBroker(CDPClient(args.ws_b.read_text().strip(), timeout=30),
                           page_url_substr=Config.page_url_substr, page_url=Config.page_url, mint_timeout=30)
    broker_c = TokenBroker(CDPClient(args.ws_c.read_text().strip(), timeout=30),
                           page_url_substr=Config.page_url_substr, page_url=Config.page_url, mint_timeout=30)
    try:
        for round_id in range(args.rounds):
            arms = list(args.arms)
            rng.shuffle(arms)
            for arm in arms:
                print(f"\n=== round={round_id} arm={arm} ===", flush=True)
                if arm == "single10":
                    profiles = [("A", broker_a, args.proxy_ab, 10)]
                elif arm == "sameip_split":
                    profiles = [("A", broker_a, args.proxy_ab, 5), ("B", broker_b, args.proxy_ab, 5)]
                else:
                    profiles = [("A", broker_a, args.proxy_ab, 5), ("C", broker_c, args.proxy_c, 5)]
                await run_arm(arm, round_id, profiles, args.out)
                await asyncio.sleep(args.inter_arm_sleep)
    finally:
        for b in (broker_a, broker_b, broker_c):
            await b.close()


if __name__ == "__main__":
    asyncio.run(main())
