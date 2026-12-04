#!/usr/bin/env python3
"""T14: Token TTL probe — mint one token, hold it N seconds, then send once."""
from __future__ import annotations
import argparse, asyncio, time
from pathlib import Path
from nim_openai.cdp import CDPClient
from nim_openai.config import Config
from nim_openai.tokens import TokenBroker
from nim_openai.upstream import UpstreamClient
from scripts.ttft_lab_bench import emit, mint, payload_for, send

async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ws-file", type=Path, required=True)
    p.add_argument("--proxy", required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--delays", type=float, nargs="+", default=[0,5,15,30,60,120])
    p.add_argument("--max-tokens", type=int, default=64)
    args = p.parse_args()
    cdp = CDPClient(args.ws_file.read_text().strip(), timeout=30)
    broker = TokenBroker(cdp, page_url_substr=Config.page_url_substr, page_url=Config.page_url, mint_timeout=30)
    upstream = UpstreamClient(Config.buildapi_url, function_id=Config.function_id, connect_timeout=15, read_timeout=300, proxy=args.proxy)
    try:
        for delay in args.delays:
            lease, mint_rec = await mint(broker)
            if lease is None:
                emit(args.out, {"label": f"ttl_{delay}s_mint_fail", "delay_s": delay, **mint_rec})
                continue
            minted_at = time.time()
            if delay > 0:
                await asyncio.sleep(delay)
            token_age_ms = round((time.time() - minted_at) * 1000)
            extra = {**mint_rec, "delay_s": delay, "token_age_at_send_ms": token_age_ms, "minted_at": minted_at}
            record = await send(upstream, payload_for(max_tokens=args.max_tokens), lease.value, label=f"ttl_{delay}s", stop_after="first_any", max_wait_s=120, extra=extra)
            record["token_age_at_send_ms"] = token_age_ms
            emit(args.out, record)
    finally:
        await upstream.close()
        await broker.close()

if __name__ == "__main__":
    asyncio.run(main())
