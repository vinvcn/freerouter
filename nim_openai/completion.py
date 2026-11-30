"""Aggregate an upstream SSE completion for a non-streaming client."""

from __future__ import annotations

import json
import time
from collections.abc import AsyncIterator
from typing import Any

from .adapter import ChatRequest, aggregate_chunks
from .errors import UpstreamError, UpstreamProtocolError
from .sse import complete_sse_events, payload_has_token


class SseCompletionAggregator:
    """Collect one upstream stream without imposing a total-duration deadline.

    The HTTP client's read timeout still applies between upstream reads. Usage
    and the first-token timestamp remain available if collection is cancelled
    or fails, so callers can finish their accounting in ``finally`` blocks.
    """

    def __init__(self, body: dict[str, Any], *, started: float) -> None:
        self.request = ChatRequest.model_validate(body)
        self.started = started
        self.chunks: list[dict[str, Any]] = []
        self.usage: dict[str, Any] | None = None
        self.first_token_s: float | None = None
        self.done = False
        self._saw_choice = False

    async def collect(self, upstream: Any) -> dict[str, Any]:
        buffer = b""
        async for chunk in upstream.aiter_bytes():
            buffer += chunk
            events, buffer = complete_sse_events(buffer)
            for event in events:
                self._consume(event)
                if self.done:
                    break
            if self.done:
                break
        if buffer and not self.done:
            self._consume(buffer)
        return self.finish()

    async def iter_chunks(self, upstream: Any) -> AsyncIterator[dict[str, Any]]:
        """Yield validated chunks so Playground can reuse its normal consumer."""
        buffer = b""
        async for chunk in upstream.aiter_bytes():
            buffer += chunk
            events, buffer = complete_sse_events(buffer)
            for event in events:
                before = len(self.chunks)
                self._consume(event)
                for payload in self.chunks[before:]:
                    yield payload
                if self.done:
                    return
        if buffer and not self.done:
            before = len(self.chunks)
            self._consume(buffer)
            for payload in self.chunks[before:]:
                yield payload
        if not self.done:
            raise UpstreamProtocolError(
                "upstream stream ended before the completion finished"
            )

    def finish(self) -> dict[str, Any]:
        if not self.done:
            raise UpstreamProtocolError(
                "upstream stream ended before the completion finished"
            )
        if not self._saw_choice:
            raise UpstreamProtocolError(
                "upstream stream completed without a completion choice"
            )
        return aggregate_chunks(
            self.chunks,
            usage=self.usage,
            req=self.request,
            expose_reasoning=True,
        )

    def _consume(self, event: bytes) -> None:
        try:
            text = event.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise UpstreamProtocolError(
                "upstream stream returned invalid UTF-8"
            ) from exc
        data_lines: list[str] = []
        for line in text.replace("\r\n", "\n").split("\n"):
            if line == "":
                self._consume_data(data_lines)
                data_lines = []
                continue
            if line.startswith(":"):
                continue
            field, separator, value = line.partition(":")
            if field == "data":
                if separator and value.startswith(" "):
                    value = value[1:]
                data_lines.append(value)
        self._consume_data(data_lines)

    def _consume_data(self, lines: list[str]) -> None:
        if not lines or self.done:
            return
        raw = "\n".join(lines)
        if raw.strip() == "[DONE]":
            self.done = True
            return
        try:
            payload = json.loads(raw)
        except ValueError as exc:
            raise UpstreamProtocolError(
                "upstream stream returned invalid JSON"
            ) from exc
        if not isinstance(payload, dict):
            raise UpstreamProtocolError(
                "upstream stream returned a non-object completion chunk"
            )
        if payload.get("error"):
            # Do not copy upstream error text: it can contain request data.
            raise UpstreamError(
                "upstream stream returned an error",
                code="upstream_stream_error",
            )
        usage = payload.get("usage")
        if usage is not None and not isinstance(usage, dict):
            raise UpstreamProtocolError(
                "upstream completion chunk has invalid usage"
            )
        if isinstance(usage, dict):
            self.usage = usage
        if self.first_token_s is None and payload_has_token(payload):
            self.first_token_s = time.perf_counter() - self.started
        choices = payload.get("choices")
        if not isinstance(choices, list):
            raise UpstreamProtocolError(
                "upstream completion chunk has no choices list"
            )
        if choices:
            self._saw_choice = True
        self.chunks.append(payload)
