from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator, Iterable
from typing import Any


log = logging.getLogger(__name__)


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
