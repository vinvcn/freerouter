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


async def iter_sse_json(response: Any) -> AsyncIterator[dict[str, Any]]:
    """Yield JSON objects from an SSE response, stopping at ``[DONE]``."""
    async for data in iter_sse_data(response):
        if data.strip() == "[DONE]":
            return
        try:
            obj = json.loads(data)
        except json.JSONDecodeError:
            log.warning("ignoring non-JSON SSE data: %r", data[:200])
            continue
        if isinstance(obj, dict):
            yield obj
