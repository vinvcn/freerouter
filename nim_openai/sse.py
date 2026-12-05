from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator, Iterable
from typing import Any


log = logging.getLogger(__name__)


def delta_has_token(delta: Any) -> bool:
    """Whether one OpenAI delta contains a user-visible token or tool call."""
    if not isinstance(delta, dict):
        return False
    for key in ("content", "reasoning_content", "reasoning"):
        value = delta.get(key)
        if isinstance(value, str) and value:
            return True
    tool_calls = delta.get("tool_calls")
    return isinstance(tool_calls, list) and bool(tool_calls)


def payload_has_token(payload: Any) -> bool:
    """Role-only, usage and finish chunks do not start the TTFT clock."""
    if not isinstance(payload, dict):
        return False
    choices = payload.get("choices")
    if not isinstance(choices, list):
        return False
    return any(
        delta_has_token(choice.get("delta") if isinstance(choice, dict) else None)
        for choice in choices
    )


class SseTokenDetector:
    """Find the first token in raw SSE bytes without altering the stream.

    Detection stops after the first hit, so normal forwarding does not parse
    every chunk. Split events, CRLF and split UTF-8 characters are supported.
    """

    def __init__(self) -> None:
        self._buffer = b""
        self.detected = False

    def observe(self, chunk: bytes) -> bool:
        if self.detected:
            return True
        self._buffer += chunk
        while True:
            self._buffer = self._buffer.replace(b"\r\n", b"\n")
            separator = self._buffer.find(b"\n\n")
            if separator < 0:
                return False
            event = self._buffer[:separator]
            self._buffer = self._buffer[separator + 2:]
            if self._event_has_token(event):
                self.detected = True
                self._buffer = b""
                return True

    def finish(self) -> bool:
        """Observe a final event when upstream omits its blank delimiter."""
        if self.detected:
            return True
        if self._buffer and self._event_has_token(self._buffer):
            self.detected = True
        self._buffer = b""
        return self.detected

    @staticmethod
    def _event_has_token(event: bytes) -> bool:
        data = [
            line[5:].lstrip() for line in event.split(b"\n")
            if line.startswith(b"data:")
        ]
        if not data:
            return False
        try:
            payload = json.loads(b"\n".join(data).decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return False
        return payload_has_token(payload)


def sse_done(event: bytes) -> bool:
    """Whether one complete SSE event carries the upstream end marker."""
    for line in event.replace(b"\r\n", b"\n").split(b"\n"):
        if line.startswith(b"data:") and line[5:].strip() == b"[DONE]":
            return True
    return False


def complete_sse_events(data: bytes) -> tuple[list[bytes], bytes]:
    """Split complete SSE events, preserving their original bytes."""
    events: list[bytes] = []
    start = 0
    while True:
        lf = data.find(b"\n\n", start)
        crlf = data.find(b"\r\n\r\n", start)
        candidates = [value for value in (lf, crlf) if value >= 0]
        if not candidates:
            return events, data[start:]
        end = min(candidates)
        delimiter = 4 if end == crlf else 2
        stop = end + delimiter
        events.append(data[start:stop])
        start = stop


def observe_sse_event(event: bytes) -> tuple[str | None, dict[str, Any] | None]:
    """Observe the last cumulative usage and error in one complete SSE event."""
    error: str | None = None
    usage: dict[str, Any] | None = None
    for block in event.replace(b"\r\n", b"\n").split(b"\n\n"):
        if not block.startswith(b"data:"):
            continue
        raw = block[5:].strip()
        if raw == b"[DONE]":
            continue
        try:
            payload = json.loads(raw)
        except (ValueError, AttributeError, TypeError):
            continue
        if not isinstance(payload, dict):
            continue
        if payload.get("error"):
            error = json.dumps(payload["error"], ensure_ascii=False)[:500]
        if isinstance(payload.get("usage"), dict):
            usage = payload["usage"]
    return error, usage


def parse_sse_lines(lines: Iterable[str]) -> list[str]:
    """Turn SSE lines into event data strings.

    Only the ``data`` field is used. Multi-line data fields are joined with
    newlines, as the SSE specification requires.
    """
    events: list[str] = []
    data_lines: list[str] = []

    for raw in lines:
        line = raw.rstrip("\r")
        if line == "":
            if data_lines:
                events.append("\n".join(data_lines))
                data_lines = []
            continue
        if line.startswith(":"):
            continue
        field, sep, value = line.partition(":")
        if field != "data":
            continue
        if sep and value.startswith(" "):
            value = value[1:]
        data_lines.append(value)

    if data_lines:
        events.append("\n".join(data_lines))
    return events


async def iter_sse_data(response: Any) -> AsyncIterator[str]:
    """Yield ``data:`` payloads from an httpx streaming response."""
    data_lines: list[str] = []
    async for raw in response.aiter_lines():
        line = raw.rstrip("\r")
        if line == "":
            if data_lines:
                yield "\n".join(data_lines)
                data_lines = []
            continue
        if line.startswith(":"):
            continue
        field, sep, value = line.partition(":")
        if field != "data":
            continue
        if sep and value.startswith(" "):
            value = value[1:]
        data_lines.append(value)

    if data_lines:
        yield "\n".join(data_lines)


async def iter_sse_json(
    response: Any,
    *,
    on_done: Any = None,
) -> AsyncIterator[dict[str, Any]]:
    """Yield JSON objects from an SSE response, stopping at ``[DONE]``.

    ``on_done`` is an optional observation hook for terminal accounting. It
    does not alter parsing or make an EOF without ``[DONE]`` an exception.
    """
    async for data in iter_sse_data(response):
        if data.strip() == "[DONE]":
            if on_done is not None:
                on_done()
            return
        try:
            obj = json.loads(data)
        except json.JSONDecodeError:
            log.warning("ignoring non-JSON SSE data: %r", data[:200])
            continue
        if isinstance(obj, dict):
            yield obj
