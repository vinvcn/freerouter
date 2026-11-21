from __future__ import annotations

import json
from typing import Any

import pytest

from nim_openai.sse import SseTokenDetector, payload_has_token


def chunk(delta: dict[str, Any] | None = None, **extra: Any) -> bytes:
    payload = {"choices": [{"delta": delta or {}}], **extra}
    return f"data: {json.dumps(payload)}\n\n".encode()


@pytest.mark.parametrize("delta", [
    {"content": "hello"},
    {"reasoning_content": "thinking"},
    {"reasoning": "thinking"},
    {"tool_calls": [{"function": {"name": "weather"}}]},
])
def test_token_kinds_start_ttft(delta: dict) -> None:
    assert payload_has_token({"choices": [{"delta": delta}]})


@pytest.mark.parametrize("payload", [
    {"choices": [{"delta": {"role": "assistant"}}]},
    {"choices": [{"delta": {"content": ""}, "finish_reason": "stop"}]},
    {"choices": [], "usage": {"completion_tokens": 2}},
])
def test_non_token_chunks_do_not_start_ttft(payload: dict) -> None:
    assert not payload_has_token(payload)


def test_detector_handles_split_crlf_utf8_and_stops_parsing() -> None:
    detector = SseTokenDetector()
    prefix = b'data: {"choices":[{"delta":{"role":"assistant"}}]}\r\n\r\n'
    events = prefix + chunk({"content": "你"}) + chunk({"content": "ignored"})
    detected_at = None
    for index, value in enumerate(events[:len(prefix) + 64]):
        if detector.observe(bytes([value])):
            detected_at = index
            break
    assert detector.detected
    assert detected_at is not None and detected_at >= len(prefix)
    assert detector.observe(chunk({"content": "ignored"}))


def test_detector_flushes_final_event() -> None:
    detector = SseTokenDetector()
    detector.observe(chunk({"content": "last"}).removesuffix(b"\n\n"))
    assert detector.finish()


def test_detector_ignores_invalid_json() -> None:
    detector = SseTokenDetector()
    detector.observe(b"data: {not json}\n\n")
    assert not detector.finish()
