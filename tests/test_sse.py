from __future__ import annotations

import json

from nim_openai.sse import observe_sse_event, parse_sse_lines


def test_observe_complete_event_surfaces_malformed_json() -> None:
    error, usage = observe_sse_event(b'data: {"choices": [broken}\n\n')
    assert error is not None
    assert "malformed" in error
    assert usage is None


def test_observe_complete_event_preserves_valid_usage() -> None:
    error, usage = observe_sse_event(
        b'data: {"choices":[],"usage":{"completion_tokens":3}}\n\n'
    )
    assert error is None
    assert usage == {"completion_tokens": 3}


def test_parse_captured_tool_call_stream() -> None:
    lines = open("capture/response_1.sse", encoding="utf-8").read().splitlines()
    events = parse_sse_lines(lines)

    assert events[-1] == "[DONE]"
    payloads = [json.loads(event) for event in events[:-1]]
    assert len(payloads) == 71

    assert payloads[0]["choices"][0]["delta"]["reasoning_content"] == "I'll"
    assert payloads[-1]["choices"] == []
    assert payloads[-1]["usage"]["prompt_tokens"] == 425

    tool_chunks = [
        choice["delta"]["tool_calls"][0]
        for payload in payloads
        for choice in payload.get("choices", [])
        if choice.get("delta", {}).get("tool_calls")
    ]
    assert tool_chunks
    assert tool_chunks[-1]["function"]["name"] == "name_a_color"
    assert json.loads(tool_chunks[-1]["function"]["arguments"]) == {
        "color_hex": "#7B68EE"
    }


def test_parse_captured_final_stream() -> None:
    lines = open("capture/response_2.sse", encoding="utf-8").read().splitlines()
    events = parse_sse_lines(lines)
    payloads = [json.loads(event) for event in events[:-1]]

    content = "".join(
        choice.get("delta", {}).get("content", "")
        for payload in payloads
        for choice in payload.get("choices", [])
    )
    assert content == "Medium Slate Blue"
    assert payloads[-1]["usage"]["prompt_tokens"] == 652


def test_multiline_data_field() -> None:
    lines = ["data: first", "data: second", "", "data: third", ""]
    assert parse_sse_lines(lines) == ["first\nsecond", "third"]


def test_comments_and_other_fields_are_ignored() -> None:
    lines = [": keep-alive", "event: message", "id: 1", "data: payload", ""]
    assert parse_sse_lines(lines) == ["payload"]
