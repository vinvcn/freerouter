#!/usr/bin/env python3
"""Isolated TTFT lab bench for the Playground Kimi model.

Runs only against the lab Chrome/profile and a dedicated egress. It never
touches production services, ports or profiles.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from pathlib import Path
from typing import Any

import httpx

from nim_openai.adapter import ChatRequest, build_upstream_payload
from nim_openai.cdp import CDPClient
from nim_openai.config import Config
from nim_openai.tokens import TokenBroker
from nim_openai.upstream import UpstreamClient

PROD_PORTS = (8000, 8001, 8002, 8003)
PROMPT = "Reply exactly OK."
PROMPT_LONG = (
    "You are a careful assistant. Read the following notes and reply exactly OK.\n\n"
    + ("The quick brown fox jumps over the lazy dog. " * 700)
)


def ms(t0: float) -> int:
    return round((time.monotonic() - t0) * 1000)


def delta_has_token(delta: Any) -> bool:
    if not isinstance(delta, dict):
        return False
    for key in ("content", "reasoning_content", "reasoning"):
        value = delta.get(key)
        if isinstance(value, str) and value:
            return True
    calls = delta.get("tool_calls")
    if isinstance(calls, list):
        for call in calls:
            function = (call or {}).get("function") or {}
            if function.get("name") or function.get("arguments"):
                return True
    return False


async def production_state() -> dict[str, Any]:
    state: dict[str, Any] = {}
    async with httpx.AsyncClient(trust_env=False, timeout=3) as client:
        for port in PROD_PORTS:
            try:
                response = await client.get(f"http://127.0.0.1:{port}/metrics")
                data = response.json()
                state[str(port)] = {
                    "active_streams": data.get("active_streams"),
                    "active_requests": data.get("active_requests"),
                }
            except Exception as exc:  # noqa: BLE001 - lab observation only
                state[str(port)] = {"error": f"{type(exc).__name__}: {exc}"[:160]}
    return state


async def wait_for_quiet(seconds: float) -> dict[str, Any]:
    deadline = time.monotonic() + seconds
    while True:
        state = await production_state()
        busy = any(
            (item.get("active_streams") or 0) > 0
            or (item.get("active_requests") or 0) > 0
            for item in state.values()
            if isinstance(item, dict)
        )
        if not busy or time.monotonic() >= deadline:
            return state
        await asyncio.sleep(5)


def payload_for(
    *,
    max_tokens: int = 64,
    reasoning_effort: str = "low",
    prompt: str = PROMPT,
    tools: int = 0,
    tool_choice: str | None = "auto",
    continuous_usage: bool = True,
) -> dict[str, Any]:
    request = ChatRequest(
        model=Config.public_model,
        messages=[{"role": "user", "content": prompt}],
        stream=True,
        max_tokens=max_tokens,
        reasoning_effort=reasoning_effort,
        stream_options={"continuous_usage_stats": continuous_usage},
    )
    payload = build_upstream_payload(request, Config())
    if tools:
        payload["tools"] = [
            {
                "type": "function",
                "function": {
                    "name": f"lab_tool_{index}",
                    "description": f"Lab tool {index} for TTFT measurement.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "query": {"type": "string"},
                            "limit": {"type": "integer"},
                        },
                        "required": ["query"],
                    },
                },
            }
            for index in range(tools)
        ]
        payload["tool_choice"] = tool_choice or "auto"
    return payload


async def mint(broker: TokenBroker) -> tuple[Any, dict[str, Any]]:
    started = time.monotonic()
    try:
        lease = await broker.acquire()
        return lease, {
            "mint_ok": True,
            "mint_ms": ms(started),
            "token_len": len(lease.value),
        }
    except Exception as exc:  # noqa: BLE001 - lab records failures
        return None, {
            "mint_ok": False,
            "mint_ms": ms(started),
            "error": f"{type(exc).__name__}: {exc}"[:500],
        }


async def send(
    upstream: UpstreamClient,
    payload: dict[str, Any],
    token: str | None,
    *,
    label: str,
    stop_after: str = "first_any",
    max_wait_s: float = 90.0,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    started = time.monotonic()
    record: dict[str, Any] = {
        "label": label,
        "started_ts": time.time(),
        **(extra or {}),
    }
    first_any: int | None = None
    first_content: int | None = None
    reasoning_chars = 0
    content_chars = 0
    done = False
    usage: dict[str, Any] | None = None
    buffer = ""
    try:
        async with upstream.open_stream(payload, token=token) as response:
            record["http_status"] = response.status_code
            record["headers_ms"] = ms(started)
            chunks = response.aiter_bytes()
            try:
                async for chunk in chunks:
                    buffer += chunk.decode("utf-8", "replace")
                    buffer = buffer.replace("\r\n", "\n")
                    while "\n\n" in buffer:
                        event, buffer = buffer.split("\n\n", 1)
                        for line in event.splitlines():
                            if not line.startswith("data:"):
                                continue
                            raw = line[5:].strip()
                            if not raw:
                                continue
                            if raw == "[DONE]":
                                done = True
                                continue
                            try:
                                body = json.loads(raw)
                            except ValueError:
                                continue
                            if isinstance(body, dict) and isinstance(body.get("usage"), dict):
                                usage = body["usage"]
                            choices = (body.get("choices") or []) if isinstance(body, dict) else []
                            for choice in choices:
                                delta = choice.get("delta") or {}
                                if first_any is None and delta_has_token(delta):
                                    first_any = ms(started)
                                reasoning = delta.get("reasoning_content")
                                if isinstance(reasoning, str):
                                    reasoning_chars += len(reasoning)
                                content = delta.get("content")
                                if isinstance(content, str):
                                    content_chars += len(content)
                                if first_content is None and isinstance(content, str) and content:
                                    first_content = ms(started)
                    if first_any is not None and stop_after == "first_any":
                        break
                    if first_content is not None and stop_after == "first_content":
                        break
                    if ms(started) > max_wait_s * 1000:
                        record["timeout"] = True
                        break
            finally:
                await chunks.aclose()
    except Exception as exc:  # noqa: BLE001 - lab records upstream failures
        record["error"] = f"{type(exc).__name__}: {exc}"[:500]
        for attr in ("upstream_status", "body"):
            value = getattr(exc, attr, None)
            if value is not None:
                record[attr] = str(value)[:500]
    record.update(
        {
            "first_any_ms": first_any,
            "first_content_ms": first_content,
            "reasoning_chars": reasoning_chars,
            "content_chars": content_chars,
            "done": done,
            "usage": usage,
            "total_ms": ms(started),
        }
    )
    if record.get("error") is None and first_any is None:
        record["error"] = "no token before stream close"
    return record


def emit(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    compact = {
        key: record.get(key)
        for key in (
            "label",
            "http_status",
            "mint_ms",
            "headers_ms",
            "first_any_ms",
            "first_content_ms",
            "total_ms",
            "error",
        )
        if record.get(key) is not None
    }
    print(json.dumps(compact, ensure_ascii=False), flush=True)


async def run_one(
    broker: TokenBroker,
    upstream: UpstreamClient,
    *,
    label: str,
    payload: dict[str, Any],
    out: Path,
    quiet_wait: float,
    stop_after: str = "first_any",
    max_wait_s: float = 90.0,
    token: str | None = None,
) -> dict[str, Any]:
    prod = await wait_for_quiet(quiet_wait)
    if token is None:
        lease, minted = await mint(broker)
        if lease is None:
            record = {"label": label, **minted, "prod": prod}
            emit(out, record)
            return record
        token = lease.value
    else:
        minted = {"mint_ok": True, "mint_ms": 0, "reused": True}
    record = await send(
        upstream,
        payload,
        token,
        label=label,
        stop_after=stop_after,
        max_wait_s=max_wait_s,
        extra={"prod": prod, **minted},
    )
    emit(out, record)
    return record


async def p0_gaps(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
    quiet_wait: float,
) -> None:
    ladder = [
        ("cold_start", 0),
        ("gap_10s", 10),
        ("gap_30s", 30),
        ("gap_60s", 60),
        ("gap_120s", 120),
        ("gap_300s", 300),
        ("after_300s_immediate", 0),
    ]
    payload = payload_for()
    for label, gap in ladder:
        if gap:
            print(f"sleep {gap}s before {label}", flush=True)
            await asyncio.sleep(gap)
        await run_one(
            broker,
            upstream,
            label=label,
            payload=payload,
            out=out,
            quiet_wait=quiet_wait,
        )


async def p0_pair(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
    quiet_wait: float,
) -> None:
    payload = payload_for()
    await run_one(
        broker,
        upstream,
        label="pair_first",
        payload=payload,
        out=out,
        quiet_wait=quiet_wait,
    )
    await run_one(
        broker,
        upstream,
        label="pair_second",
        payload=payload,
        out=out,
        quiet_wait=0,
    )


def manual_payload(reasoning_effort: str, *, max_tokens: int = 64) -> dict[str, Any]:
    """Build a payload without adapter validation (to test 'none')."""
    return {
        "reasoning_effort": reasoning_effort,
        "stream": True,
        "model": Config.model,
        "seed": 0,
        "max_tokens": max_tokens,
        "messages": [{"role": "user", "content": PROMPT}],
        "stream_options": {
            "include_usage": True,
            "continuous_usage_stats": True,
        },
    }


async def p0_reasoning(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    for index, effort in enumerate(("none", "low", "none", "low"), start=1):
        await run_one(
            broker,
            upstream,
            label=f"reasoning_{effort}_{index}",
            payload=manual_payload(effort),
            out=out,
            quiet_wait=0,
        )


async def p0_content(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    for index, effort in enumerate(("none", "low", "none", "low"), start=1):
        await run_one(
            broker,
            upstream,
            label=f"content_{effort}_{index}",
            payload=manual_payload(effort),
            out=out,
            quiet_wait=0,
            stop_after="first_content",
            max_wait_s=150.0,
        )


async def p0_context(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    for index in range(1, 3):
        for label, prompt in (
            (f"context_long_{index}", PROMPT_LONG),
            (f"context_short_{index}", PROMPT),
        ):
            await run_one(
                broker,
                upstream,
                label=label,
                payload=payload_for(prompt=prompt),
                out=out,
                quiet_wait=0,
            )


async def p0_tools(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    for index in range(1, 3):
        for label, count in (
            (f"tools_13_{index}", 13),
            (f"tools_0_{index}", 0),
        ):
            await run_one(
                broker,
                upstream,
                label=label,
                payload=payload_for(tools=count),
                out=out,
                quiet_wait=0,
            )


async def p0_tools_more(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    orders = ((13, 0), (0, 13), (13, 0))
    for index, order in enumerate(orders, start=3):
        for count in order:
            await run_one(
                broker,
                upstream,
                label=f"tools_{count}_{index}",
                payload=payload_for(tools=count),
                out=out,
                quiet_wait=0,
            )


async def p0_tools_dose(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    for index in range(1, 3):
        for count in (4, 0, 13):
            await run_one(
                broker,
                upstream,
                label=f"dose_{count}_{index}",
                payload=payload_for(tools=count),
                out=out,
                quiet_wait=0,
            )


async def p0_tools_confirm(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    orders = ((13, 0), (0, 13), (13, 0), (0, 13))
    for index, order in enumerate(orders, start=6):
        for count in order:
            await run_one(
                broker,
                upstream,
                label=f"confirm_{count}_{index}",
                payload=payload_for(tools=count),
                out=out,
                quiet_wait=0,
            )


async def p0_tools_four(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    orders = ((4, 0), (0, 4), (4, 0), (0, 4))
    for index, order in enumerate(orders, start=3):
        for count in order:
            await run_one(
                broker,
                upstream,
                label=f"four_{count}_{index}",
                payload=payload_for(tools=count),
                out=out,
                quiet_wait=0,
            )


async def p0_tools_choice(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    variants = (
        ("choice_none", 13, "none"),
        ("choice_auto", 13, "auto"),
        ("choice_no_tools", 0, None),
    )
    for index in range(1, 3):
        for label, count, choice in variants:
            await run_one(
                broker,
                upstream,
                label=f"{label}_{index}",
                payload=payload_for(tools=count, tool_choice=choice),
                out=out,
                quiet_wait=0,
            )


async def p0_tools_choice2(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    variants = (
        ("rev_auto", 13, "auto"),
        ("rev_none", 13, "none"),
        ("rev_no_tools", 0, None),
        ("rev_no_tools", 0, None),
        ("rev_none", 13, "none"),
        ("rev_auto", 13, "auto"),
    )
    for index, (label, count, choice) in enumerate(variants, start=3):
        await run_one(
            broker,
            upstream,
            label=f"{label}_{index}",
            payload=payload_for(tools=count, tool_choice=choice),
            out=out,
            quiet_wait=0,
        )


async def p0_size(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    for label, max_tokens in (
        ("size_1", 1),
        ("size_64", 64),
        ("size_16384", 16384),
    ):
        await run_one(
            broker,
            upstream,
            label=label,
            payload=payload_for(max_tokens=max_tokens),
            out=out,
            quiet_wait=0,
        )


async def p0_page(
    broker: TokenBroker,
    upstream: UpstreamClient,
    cdp: CDPClient,
    out: Path,
    quiet_wait: float,
) -> None:
    payload = payload_for()
    page = (await cdp.find_pages(Config.page_url_substr))[0]
    session_id = await cdp.attach(page["targetId"])
    for state in ("frozen", "active"):
        await cdp.send(
            "Page.setWebLifecycleState",
            {"state": state},
            session_id=session_id,
        )
        print(f"page {state}; waiting 5s", flush=True)
        await asyncio.sleep(5)
        await run_one(
            broker,
            upstream,
            label=f"page_{state}",
            payload=payload,
            out=out,
            quiet_wait=quiet_wait,
        )


async def p0_concurrent(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
    quiet_wait: float,
) -> None:
    payload = payload_for()
    await wait_for_quiet(quiet_wait)
    lease_a, minted_a = await mint(broker)
    lease_b, minted_b = await mint(broker)
    if lease_a is None or lease_b is None:
        emit(out, {"label": "concurrent_mint", **minted_a, **minted_b})
        return
    results = await asyncio.gather(
        send(upstream, payload, lease_a.value, label="concurrent_a", extra=minted_a),
        send(upstream, payload, lease_b.value, label="concurrent_b", extra=minted_b),
    )
    for record in results:
        emit(out, record)


async def p0_concurrent3(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
) -> None:
    payload = payload_for()
    leases = []
    for _ in range(3):
        lease, minted = await mint(broker)
        if lease is None:
            emit(out, {"label": "concurrent3_mint", **minted})
            return
        leases.append((lease, minted))
    results = await asyncio.gather(
        *(
            send(
                upstream,
                payload,
                lease.value,
                label=f"concurrent3_{index}",
                extra=minted,
            )
            for index, (lease, minted) in enumerate(leases, start=1)
        )
    )
    for record in results:
        emit(out, record)


async def p0_reuse(
    broker: TokenBroker,
    upstream: UpstreamClient,
    out: Path,
    quiet_wait: float,
) -> None:
    payload = payload_for()
    await wait_for_quiet(quiet_wait)
    lease, minted = await mint(broker)
    if lease is None:
        emit(out, {"label": "reuse_mint", **minted})
        return
    first = await send(
        upstream,
        payload,
        lease.value,
        label="reuse_first",
        extra=minted,
    )
    emit(out, first)
    second = await send(
        upstream,
        payload,
        lease.value,
        label="reuse_second_same_token",
        extra={"mint_ms": 0, "reused": True},
    )
    emit(out, second)


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ws", required=True)
    parser.add_argument("--proxy", default="http://127.0.0.1:7897")
    parser.add_argument("--out", required=True)
    parser.add_argument("--label", default="single")
    parser.add_argument(
        "--mode",
        choices=(
            "single", "pair", "size", "reasoning", "content", "context",
            "tools", "tools_more", "tools_dose", "tools_confirm",
            "tools_four", "tools_choice", "tools_choice2", "gaps", "page",
            "concurrent", "concurrent3", "reuse",
        ),
        required=True,
    )
    parser.add_argument("--quiet-wait", type=float, default=60.0)
    args = parser.parse_args()
    out = Path(args.out).expanduser()
    cdp = CDPClient(args.ws, timeout=30)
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
        if args.mode == "single":
            await run_one(
                broker,
                upstream,
                label=args.label,
                payload=payload_for(),
                out=out,
                quiet_wait=args.quiet_wait,
            )
        elif args.mode == "pair":
            await p0_pair(broker, upstream, out, args.quiet_wait)
        elif args.mode == "size":
            await p0_size(broker, upstream, out)
        elif args.mode == "reasoning":
            await p0_reasoning(broker, upstream, out)
        elif args.mode == "content":
            await p0_content(broker, upstream, out)
        elif args.mode == "context":
            await p0_context(broker, upstream, out)
        elif args.mode == "tools":
            await p0_tools(broker, upstream, out)
        elif args.mode == "tools_more":
            await p0_tools_more(broker, upstream, out)
        elif args.mode == "tools_dose":
            await p0_tools_dose(broker, upstream, out)
        elif args.mode == "tools_confirm":
            await p0_tools_confirm(broker, upstream, out)
        elif args.mode == "tools_four":
            await p0_tools_four(broker, upstream, out)
        elif args.mode == "tools_choice":
            await p0_tools_choice(broker, upstream, out)
        elif args.mode == "tools_choice2":
            await p0_tools_choice2(broker, upstream, out)
        elif args.mode == "gaps":
            await p0_gaps(broker, upstream, out, args.quiet_wait)
        elif args.mode == "page":
            await p0_page(broker, upstream, cdp, out, args.quiet_wait)
        elif args.mode == "concurrent":
            await p0_concurrent(broker, upstream, out, args.quiet_wait)
        elif args.mode == "concurrent3":
            await p0_concurrent3(broker, upstream, out)
        elif args.mode == "reuse":
            await p0_reuse(broker, upstream, out, args.quiet_wait)
    finally:
        await upstream.close()
        await broker.close()


if __name__ == "__main__":
    asyncio.run(main())
