#!/usr/bin/env python3
"""
Reproduce the build.nvidia.com "kimi-k3.1-pro" Playground request from Python.

The Playground does NOT call integrate.api.nvidia.com with an nvapi- key.
It calls NVIDIA's Build API proxy:

    POST https://buildapi.ngc.nvidia.com/v2/predict/models/qc69jvmznzxy/kimi-k3_1-pro

with an SSE response and two special headers:
    nv-function-id:   b79234a1-64e1-479e-87e7-1c8e3af74262
    nv-captcha-token: a fresh, unused, invisible-hCaptcha token (single use)

The captcha token is minted by the page's invisible hCaptcha widget right
before each send. It is single-use and short-lived, so this script consumes
one token per LLM call. Supply them via --token / NV_CAPTCHA_TOKENS.

Example:
    export NV_CAPTCHA_TOKENS="P1_xxx,P1_yyy"
    python kimi_k3_1_pro.py \
      "Use the name_a_color tool with color_hex #7B68EE, then tell me the color name it returns. Keep the answer short."

The script implements the complete Playground interaction:
  1. user prompt  -> model streams reasoning + a tool_call
  2. the tool (name_a_color) is executed against api.color.pizza
  3. tool result  -> second LLM request -> final answer
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Iterable

import requests

BUILD_API_URL = (
    "https://buildapi.ngc.nvidia.com/v2/predict/models/"
    "qc69jvmznzxy/kimi-k3_1-pro"
)
FUNCTION_ID = "b79234a1-64e1-479e-87e7-1c8e3af74262"
MODEL = "moonshotai/kimi-k3.1-pro"


# ---------------------------------------------------------------------------
# Tool definitions, byte-for-byte the same schemas the Playground sends.
# ---------------------------------------------------------------------------

TOOLS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "describe_harry_potter_character",
            "description": "Returns information and images of Harry Potter characters.",
            "parameters": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                        "enum": [
                            "Harry James Potter",
                            "Hermione Jean Granger",
                            "Ron Weasley",
                            "Fred Weasley",
                            "George Weasley",
                            "Bill Weasley",
                            "Percy Weasley",
                            "Charlie Weasley",
                            "Ginny Weasley",
                            "Molly Weasley",
                            "Arthur Weasley",
                            "Neville Longbottom",
                            "Luna Lovegood",
                            "Draco Malfoy",
                            "Albus Percival Wulfric Brian Dumbledore",
                            "Minerva McGonagall",
                            "Remus Lupin",
                            "Rubeus Hagrid",
                            "Sirius Black",
                            "Severus Snape",
                            "Bellatrix Lestrange",
                            "Lord Voldemort",
                            "Cedric Diggory",
                            "Nymphadora Tonks",
                            "James Potter",
                        ],
                        "description": "Name of the Harry Potter character",
                    }
                },
                "required": ["name"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "name_a_color",
            "description": "A tool that returns a bunch of color names for a given color_hex.",
            "parameters": {
                "type": "object",
                "properties": {
                    "color_hex": {
                        "type": "string",
                        "description": (
                            "A hexadecimal color value which must be represented "
                            "as a string."
                        ),
                    }
                },
                "required": ["color_hex"],
            },
        },
    },
]


# ---------------------------------------------------------------------------
# HTTP / SSE layer
# ---------------------------------------------------------------------------


class TokenPool:
    """One captcha token per LLM call; tokens are single-use."""

    def __init__(self, tokens: Iterable[str]) -> None:
        self._tokens = [t.strip() for t in tokens if t and t.strip()]

    def __len__(self) -> int:
        return len(self._tokens)

    def take(self, purpose: str) -> str:
        if not self._tokens:
            raise RuntimeError(
                f"No captcha token left for {purpose}. "
                "Each LLM call needs a fresh, unused nv-captcha-token "
                "(single-use, short-lived). Capture another one from the "
                "Playground and pass it with --token / NV_CAPTCHA_TOKENS."
            )
        return self._tokens.pop(0)


def build_payload(
    messages: list[dict[str, Any]],
    *,
    model: str,
    reasoning_effort: str,
    max_tokens: int,
    seed: int,
) -> dict[str, Any]:
    return {
        "reasoning_effort": reasoning_effort,
        "stream": True,
        "model": model,
        "seed": seed,
        "max_tokens": max_tokens,
        "tool_choice": "auto",
        "tools": TOOLS,
        "messages": messages,
        "stream_options": {
            "include_usage": True,
            "continuous_usage_stats": True,
        },
    }


@dataclass
class StreamResult:
    reasoning: str = ""
    content: str = ""
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    finish_reason: str | None = None
    usage: dict[str, Any] | None = None
    request_id: str | None = None
    chunks: int = 0
    ttft_ms: float | None = None
    total_ms: float | None = None


def _merge_tool_call(acc: dict[int, dict[str, Any]], delta: dict[str, Any]) -> None:
    idx = delta.get("index", 0)
    slot = acc.setdefault(
        idx,
        {"index": idx, "id": None, "type": "function", "function": {"name": "", "arguments": ""}},
    )
    if delta.get("id"):
        slot["id"] = delta["id"]
    if delta.get("type"):
        slot["type"] = delta["type"]
    fn = delta.get("function") or {}
    if fn.get("name"):
        slot["function"]["name"] += fn["name"]
    if fn.get("arguments"):
        slot["function"]["arguments"] += fn["arguments"]


def stream_chat(
    *,
    url: str,
    function_id: str,
    token: str,
    payload: dict[str, Any],
    show_reasoning: bool = True,
    show_content: bool = True,
) -> StreamResult:
    headers = {
        "accept": "text/event-stream",
        "content-type": "application/json",
        "nv-function-id": function_id,
        "nv-captcha-token": token,
    }

    result = StreamResult()
    tool_acc: dict[int, dict[str, Any]] = {}
    started = time.monotonic()

    with requests.post(
        url,
        headers=headers,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        stream=True,
        timeout=(15, 300),
    ) as resp:
        if resp.status_code != 200:
            body = resp.text[:2000]
            raise RuntimeError(f"HTTP {resp.status_code}: {body}")
        result.request_id = resp.headers.get("nvcf-reqid") or resp.headers.get("x-request-id")

        for raw in resp.iter_lines(decode_unicode=True):
            if raw is None:
                continue
            line = raw.strip()
            if not line or line.startswith(":"):
                continue
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                break
            try:
                chunk = json.loads(data)
            except json.JSONDecodeError:
                continue

            result.chunks += 1
            if result.ttft_ms is None:
                result.ttft_ms = (time.monotonic() - started) * 1000

            if chunk.get("usage"):
                result.usage = chunk["usage"]
            if chunk.get("id") and not result.request_id:
                result.request_id = chunk["id"]

            for choice in chunk.get("choices") or []:
                delta = choice.get("delta") or {}
                reasoning = delta.get("reasoning_content")
                if reasoning:
                    result.reasoning += reasoning
                    if show_reasoning:
                        sys.stdout.write(reasoning)
                        sys.stdout.flush()
                content = delta.get("content")
                if content:
                    result.content += content
                    if show_content:
                        sys.stdout.write(content)
                        sys.stdout.flush()
                for tc in delta.get("tool_calls") or []:
                    _merge_tool_call(tool_acc, tc)
                if choice.get("finish_reason"):
                    result.finish_reason = choice["finish_reason"]

    result.total_ms = (time.monotonic() - started) * 1000
    result.tool_calls = [tool_acc[i] for i in sorted(tool_acc)]
    return result


# ---------------------------------------------------------------------------
# Tool execution (client-side, exactly what the Playground does)
# ---------------------------------------------------------------------------


def run_tool(name: str, arguments: str) -> str:
    try:
        args = json.loads(arguments)
    except json.JSONDecodeError as exc:
        return json.dumps({"error": f"invalid tool arguments: {exc}"})

    if name == "name_a_color":
        color_hex = str(args.get("color_hex", "")).lstrip("#")
        resp = requests.get(
            "https://api.color.pizza/v1/",
            params={"values": color_hex},
            timeout=20,
        )
        resp.raise_for_status()
        # The Playground forwards color.pizza's payload as compact JSON, but
        # strips the per-color "swatchImg" field (image URLs) before appending
        # the tool message. Keep that behavior so the follow-up request is
        # byte-identical to the browser's.
        palette = resp.json()
        for color in palette.get("colors", []):
            color.pop("swatchImg", None)
        return json.dumps(palette, ensure_ascii=False, separators=(",", ":"))

    if name == "describe_harry_potter_character":
        return json.dumps(
            {
                "error": "not implemented in this repro",
                "note": "The Playground serves this demo tool from its own bundle.",
                "name": args.get("name"),
            }
        )

    return json.dumps({"error": f"unknown tool: {name}"})


# ---------------------------------------------------------------------------
# Agent loop
# ---------------------------------------------------------------------------


def summarize(result: StreamResult) -> str:
    parts = [f"finish={result.finish_reason}"]
    if result.usage:
        u = result.usage
        parts.append(
            "tokens="
            f"{u.get('prompt_tokens')}p/{u.get('completion_tokens')}c"
            f"(reasoning {u.get('completion_tokens_details', {}).get('reasoning_tokens', 0)})"
        )
    if result.ttft_ms is not None:
        parts.append(f"ttft={result.ttft_ms:.0f}ms")
    if result.total_ms is not None:
        parts.append(f"total={result.total_ms:.0f}ms")
    parts.append(f"chunks={result.chunks}")
    return " | ".join(parts)


def run(
    prompt: str,
    *,
    url: str,
    function_id: str,
    model: str,
    reasoning_effort: str,
    max_tokens: int,
    seed: int,
    tokens: TokenPool,
    show_reasoning: bool,
    show_payload: bool,
    max_rounds: int,
) -> None:
    messages: list[dict[str, Any]] = [{"role": "user", "content": prompt}]

    for round_no in range(1, max_rounds + 1):
        payload = build_payload(
            messages,
            model=model,
            reasoning_effort=reasoning_effort,
            max_tokens=max_tokens,
            seed=seed,
        )
        token = tokens.take(f"LLM request #{round_no}")

        print(f"\n=== LLM request #{round_no} ===")
        if show_payload:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
        print("--- reasoning/content ---")

        result = stream_chat(
            url=url,
            function_id=function_id,
            token=token,
            payload=payload,
            show_reasoning=show_reasoning,
            show_content=True,
        )
        print()
        print(f"--- {summarize(result)} ---")

        if not result.tool_calls:
            print("\nFinal answer:", result.content.strip() or "(empty)")
            return

        # Append the assistant tool-call message exactly like the Playground.
        messages.append(
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "index": tc["index"],
                        "id": tc["id"],
                        "type": tc.get("type", "function"),
                        "function": {
                            "name": tc["function"]["name"],
                            "arguments": tc["function"]["arguments"],
                        },
                    }
                    for tc in result.tool_calls
                ],
            }
        )

        for tc in result.tool_calls:
            name = tc["function"]["name"]
            args = tc["function"]["arguments"]
            call_id = tc["id"]
            print(f"\n[tool] {name}({args})")
            output = run_tool(name, args)
            print(f"[tool] -> {output[:300]}{'…' if len(output) > 300 else ''}")
            messages.append(
                {
                    "content": output,
                    "role": "tool",
                    "tool_call_id": call_id,
                    "name": name,
                }
            )

    raise RuntimeError(f"stopped after {max_rounds} rounds")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def gather_tokens(args: argparse.Namespace) -> TokenPool:
    tokens: list[str] = list(args.token or [])

    env = os.environ.get("NV_CAPTCHA_TOKENS", "")
    tokens.extend(t for t in env.replace("\n", ",").split(",") if t.strip())

    if args.tokens_file:
        with open(args.tokens_file, encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            data = data.get("tokens", [])
        for item in data:
            if isinstance(item, str):
                tokens.append(item)
            elif isinstance(item, dict):
                token = (item.get("headers") or {}).get("nv-captcha-token")
                if token:
                    tokens.append(token)

    return TokenPool(tokens)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Reproduce the build.nvidia.com kimi-k3.1-pro Playground request.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("prompt", nargs="*", help="user prompt")
    parser.add_argument(
        "--token",
        action="append",
        help="fresh unused nv-captcha-token (repeat once per expected LLM call)",
    )
    parser.add_argument(
        "--tokens-file",
        help="JSON file with a list of tokens or captured request objects",
    )
    parser.add_argument("--url", default=BUILD_API_URL)
    parser.add_argument("--function-id", default=FUNCTION_ID)
    parser.add_argument("--model", default=MODEL)
    parser.add_argument(
        "--reasoning-effort",
        default="low",
        choices=["low", "medium", "high", "max"],
    )
    parser.add_argument("--max-tokens", type=int, default=16384)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--max-rounds", type=int, default=4)
    parser.add_argument("--hide-reasoning", action="store_true")
    parser.add_argument("--show-payload", action="store_true")
    args = parser.parse_args()

    prompt = " ".join(args.prompt).strip()
    if not prompt:
        prompt = sys.stdin.read().strip()
    if not prompt:
        parser.error("provide a prompt as an argument or on stdin")

    tokens = gather_tokens(args)
    if not len(tokens):
        parser.error(
            "no captcha token supplied. Pass --token P1_... or set "
            "NV_CAPTCHA_TOKENS (comma separated). One token per LLM call."
        )

    print(f"model={args.model} tokens={len(tokens)}")
    run(
        prompt,
        url=args.url,
        function_id=args.function_id,
        model=args.model,
        reasoning_effort=args.reasoning_effort,
        max_tokens=args.max_tokens,
        seed=args.seed,
        tokens=tokens,
        show_reasoning=not args.hide_reasoning,
        show_payload=args.show_payload,
        max_rounds=args.max_rounds,
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        raise SystemExit(130)
