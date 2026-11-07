#!/usr/bin/env python3
"""Live smoke test for the OpenAI-compatible wrapper.

Start the wrapper first:

    python -m nim_openai --backend playground --port 8000

Then run:

    python scripts/live_smoke.py
"""

from __future__ import annotations

import argparse
import json
import time

from openai import OpenAI


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000/v1")
    parser.add_argument("--model", default="kimi-k3.1-pro")
    args = parser.parse_args()

    client = OpenAI(base_url=args.base_url, api_key="dummy")

    models = client.models.list()
    print("models:", [model.id for model in models.data])

    print("\n--- non-stream ---")
    started = time.monotonic()
    response = client.chat.completions.create(
        model=args.model,
        messages=[{"role": "user", "content": "Say OK."}],
        max_tokens=128,
    )
    elapsed = time.monotonic() - started
    print("content:", response.choices[0].message.content)
    print("usage:", response.usage)
    print(f"elapsed: {elapsed:.2f}s")

    print("\n--- stream ---")
    started = time.monotonic()
    stream = client.chat.completions.create(
        model=args.model,
        messages=[{"role": "user", "content": "Count from 1 to 5."}],
        max_tokens=128,
        stream=True,
        stream_options={"include_usage": True},
    )
    pieces: list[str] = []
    usage = None
    for chunk in stream:
        if chunk.usage:
            usage = chunk.usage
        if chunk.choices and chunk.choices[0].delta.content:
            piece = chunk.choices[0].delta.content
            pieces.append(piece)
            print(piece, end="", flush=True)
    print()
    print("usage:", usage)
    print(f"elapsed: {time.monotonic() - started:.2f}s")

    print("\n--- custom tool ---")
    tools = [
        {
            "type": "function",
            "function": {
                "name": "get_weather",
                "description": "Get the current weather for a city.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "city": {"type": "string", "description": "City name"}
                    },
                    "required": ["city"],
                },
            },
        }
    ]
    messages = [
        {
            "role": "user",
            "content": "Use get_weather to check Paris. Do not answer from memory.",
        }
    ]
    response = client.chat.completions.create(
        model=args.model,
        messages=messages,
        tools=tools,
        tool_choice="auto",
        max_tokens=512,
    )
    message = response.choices[0].message
    print("finish_reason:", response.choices[0].finish_reason)
    print("content:", message.content)
    print("tool_calls:", json.dumps(
        [tc.model_dump() for tc in (message.tool_calls or [])],
        indent=2,
        ensure_ascii=False,
    ))

    if message.tool_calls:
        call = message.tool_calls[0]
        messages.append(message.model_dump(exclude_none=True))
        messages.append(
            {
                "role": "tool",
                "tool_call_id": call.id,
                "name": call.function.name,
                "content": json.dumps({"city": "Paris", "temp_c": 21, "sky": "clear"}),
            }
        )
        print("\n--- tool result round trip ---")
        final = client.chat.completions.create(
            model=args.model,
            messages=messages,
            tools=tools,
            tool_choice="auto",
            max_tokens=512,
        )
        print("content:", final.choices[0].message.content)
        print("finish_reason:", final.choices[0].finish_reason)


if __name__ == "__main__":
    main()
