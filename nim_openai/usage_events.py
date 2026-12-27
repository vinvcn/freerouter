"""Bounded, in-memory final-usage events for API throughput attribution."""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Any

from .probe import proxy_attempt


class UsageEventLog:
    """Assign one sequence number to each request's final upstream usage.

    A monotonic timestamp is converted to wall time only once, when the
    request finishes. Events are diagnostic data, not billing records; the
    bounded 48-hour history is intentionally lost when the router restarts.
    """

    def __init__(
        self, *, max_events: int = 20000, retention_s: float = 172800.0
    ) -> None:
        self._events: deque[dict[str, Any]] = deque()
        self._max_events = max_events
        self._retention_s = retention_s
        self._next_seq = 1
        self._dropped_total = 0
        self._lock = threading.Lock()
        self._generation = f"{time.time_ns()}-{id(self):x}"

    def record(
        self,
        *,
        provider: str,
        model: str,
        account: str,
        started: float,
        first_token_s: float | None,
        stream: bool,
        status: str,
        usage: Any,
        extra: dict[str, Any] | None = None,
    ) -> None:
        """Commit a request once; never sum cumulative per-chunk usage."""
        if not isinstance(usage, dict):
            return
        details = usage.get("prompt_tokens_details") or {}
        if not isinstance(details, dict):
            details = {}
        end_perf = time.perf_counter()
        end_ts = time.time()
        start_ts = end_ts - max(0.0, end_perf - started)
        first_token_ts = (
            end_ts - max(0.0, end_perf - started - first_token_s)
            if first_token_s is not None else None
        )
        completion_tokens = usage.get("completion_tokens")
        event = {
            "provider": provider,
            "model": model,
            "account": account,
            "start_ts": start_ts,
            "first_token_ts": first_token_ts,
            "end_ts": end_ts,
            "stream": stream,
            "status": status,
            "prompt_tokens": max(0, int(usage.get("prompt_tokens") or 0)),
            "completion_tokens": (
                None if completion_tokens is None
                else max(0, int(completion_tokens))
            ),
            "cached_tokens": max(0, int(details.get("cached_tokens") or 0)),
        }
        if proxy_attempt.get():
            event["proxied"] = True
        if isinstance(extra, dict):
            for key, value in extra.items():
                if key not in event and key not in {"seq"}:
                    event[key] = value
        with self._lock:
            event["seq"] = self._next_seq
            self._next_seq += 1
            self._events.append(event)
            cutoff = end_ts - self._retention_s
            while (
                len(self._events) > self._max_events
                or self._events[0]["end_ts"] < cutoff
            ):
                self._events.popleft()
                self._dropped_total += 1

    def snapshot(self, since: int = 0) -> dict[str, Any]:
        """Return only new events and an explicit gap for an expired cursor."""
        with self._lock:
            first_seq = self._events[0]["seq"] if self._events else self._next_seq
            events = [dict(event) for event in self._events if event["seq"] > since]
            return {
                "ok": True,
                "generation": self._generation,
                "first_seq": first_seq,
                "seq": self._next_seq - 1,
                "dropped": (
                    max(0, first_seq - max(0, since) - 1)
                    if self._dropped_total else 0
                ),
                "dropped_total": self._dropped_total,
                "events": events,
            }
