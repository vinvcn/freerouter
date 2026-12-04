"""Bounded, observation-only accounting for raw upstream attempts.

A wrapper-level request is not an upstream attempt. The Playground wrapper may
mint and send several times before producing headers; a router may then fail
over to another wrapper. This module records each send separately without
changing admission, retries, responses, or the existing business metrics.

No prompt, credential, captcha token, exception message, or response body is
retained. Events and request summaries are bounded so instrumentation cannot
grow memory without limit. A 200 response is only *accepted*, not completed:
final success is recorded separately when the SSE stream ends normally.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import deque
from typing import Any


class AttemptLedger:
    """Thread-safe in-memory raw-attempt ledger for one wrapper process."""

    def __init__(
        self,
        *,
        window_seconds: float = 3600.0,
        max_events: int = 20000,
    ) -> None:
        self._lock = threading.Lock()
        self._window = float(window_seconds)
        self._max_events = max(1, int(max_events))
        self._events: deque[dict[str, Any]] = deque()
        self._requests: dict[str, dict[str, Any]] = {}
        self._request_order: deque[str] = deque()
        self._completions: deque[dict[str, Any]] = deque()
        self._started = time.time()
        self._total = 0
        self._by_status: dict[str, int] = {}
        self._by_source: dict[str, int] = {}
        self._by_result: dict[str, int] = {}
        self._mint_total = 0
        self._mint_succeeded_total = 0
        self._mint_failed_total = 0
        self._mint_cancelled_total = 0
        self._backoff_total = 0
        self._requests_completed_total = 0
        self._requests_failed_total = 0
        self._requests_cancelled_total = 0

    def begin_request(self, *, source: str) -> str:
        """Create an opaque correlation ID for one wrapper-level request."""
        request_id = f"req-{uuid.uuid4().hex[:16]}"
        now = time.time()
        with self._lock:
            self._requests[request_id] = {
                "request_id": request_id,
                "source": source,
                "created_ts": now,
                "updated_ts": now,
                "attempts": 0,
                "mints": 0,
                "accepted": False,
            }
            self._request_order.append(request_id)
            self._prune_requests(now)
        return request_id

    def record_mint(self, request_id: str) -> None:
        """Record a broker acquire call, before knowing whether it succeeded."""
        with self._lock:
            self._mint_total += 1
            request = self._requests.get(request_id)
            if request is not None:
                request["mints"] += 1
                request["updated_ts"] = time.time()

    def record_mint_result(
        self,
        request_id: str,
        *,
        outcome: str,
    ) -> None:
        if outcome not in {"succeeded", "failed", "cancelled"}:
            raise ValueError(f"unknown mint outcome: {outcome}")
        counter = getattr(self, f"_mint_{outcome}_total")
        with self._lock:
            setattr(self, f"_mint_{outcome}_total", counter + 1)

    def record_backoff(self) -> None:
        with self._lock:
            self._backoff_total += 1

    def record_attempt(
        self,
        request_id: str,
        *,
        attempt_seq: int,
        source: str,
        upstream_ms: float,
        upstream_status: int | None = None,
        accepted: bool = False,
        outcome: str = "http_error",
        failure_category: str | None = None,
        error_type: str | None = None,
    ) -> None:
        """Record exactly one entry into the real upstream async context.

        ``accepted`` means HTTP 200 headers arrived, not that the SSE stream
        later completed. Transport failures and cancellations have no status
        but still count as attempts. No error body or token crosses this API.
        """
        if outcome not in {"accepted", "http_error", "transport", "cancelled"}:
            raise ValueError(f"unknown attempt outcome: {outcome}")
        now = time.time()
        status_key = (
            str(upstream_status) if upstream_status is not None else outcome
        )
        with self._lock:
            self._total += 1
            self._by_status[status_key] = self._by_status.get(status_key, 0) + 1
            self._by_source[source] = self._by_source.get(source, 0) + 1
            self._by_result[outcome] = self._by_result.get(outcome, 0) + 1
            request = self._requests.get(request_id)
            if request is not None:
                request["attempts"] += 1
                request["accepted"] = request["accepted"] or accepted
                request["updated_ts"] = now
            self._events.append({
                "ts": now,
                "request_id": request_id,
                "attempt_seq": attempt_seq,
                "source": source,
                "upstream_ms": round(max(0.0, upstream_ms), 1),
                "upstream_status": upstream_status,
                "accepted": accepted,
                "outcome": outcome,
                "failure_category": failure_category,
                "error_type": error_type,
            })
            self._prune(now)

    def finish_request(
        self,
        request_id: str,
        *,
        outcome: str,
        error_type: str | None = None,
    ) -> None:
        """Finish one wrapper request; repeated calls are harmless."""
        if outcome not in {"completed", "failed", "cancelled"}:
            raise ValueError(f"unknown request outcome: {outcome}")
        now = time.time()
        with self._lock:
            request = self._requests.pop(request_id, None)
            if request is None:
                return
            counter = getattr(self, f"_requests_{outcome}_total")
            setattr(self, f"_requests_{outcome}_total", counter + 1)
            self._completions.append({
                "ts": now,
                "source": request["source"],
                "attempts": request["attempts"],
                "mints": request["mints"],
                "outcome": outcome,
                "error_type": error_type,
            })
            self._prune(now)

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            self._prune(now)
            recent = list(self._events)
            accepted = sum(1 for event in recent if event["accepted"])
            count = len(recent)
            status: dict[str, int] = {}
            sources: dict[str, int] = {}
            outcomes: dict[str, int] = {}
            for event in recent:
                key = (
                    str(event["upstream_status"])
                    if event["upstream_status"] is not None
                    else event["outcome"]
                )
                status[key] = status.get(key, 0) + 1
                source = event["source"]
                sources[source] = sources.get(source, 0) + 1
                outcome = event["outcome"]
                outcomes[outcome] = outcomes.get(outcome, 0) + 1

            finished = list(self._completions)
            completed = sum(
                1 for item in finished if item["outcome"] == "completed"
            )
            finished_attempts = sum(item["attempts"] for item in finished)
            request_outcomes: dict[str, int] = {}
            for item in finished:
                outcome = item["outcome"]
                request_outcomes[outcome] = request_outcomes.get(outcome, 0) + 1
            return {
                "enabled": True,
                "mode": "observe_only",
                "scope": "wrapper_local",
                "accepted_semantics": "http_200_headers_not_stream_completion",
                "window_seconds": self._window,
                "uptime_s": round(now - self._started, 1),
                "raw_attempts_total": self._total,
                "raw_attempts_by_status": dict(self._by_status),
                "raw_attempts_by_source": dict(self._by_source),
                "raw_attempts_by_result": dict(self._by_result),
                "mint_acquire_total": self._mint_total,
                "mint_succeeded_total": self._mint_succeeded_total,
                "mint_failed_total": self._mint_failed_total,
                "mint_cancelled_total": self._mint_cancelled_total,
                "retry_backoff_total": self._backoff_total,
                "wrapper_requests_completed_total": self._requests_completed_total,
                "wrapper_requests_failed_total": self._requests_failed_total,
                "wrapper_requests_cancelled_total": self._requests_cancelled_total,
                "active_wrapper_requests": len(self._requests),
                "window": {
                    "raw_attempts": count,
                    "accepted_attempts": accepted,
                    "raw_accept_rate": (
                        round(accepted / count, 4) if count else None
                    ),
                    "attempts_per_second": round(count / self._window, 4),
                    "by_status": status,
                    "by_source": sources,
                    "by_result": outcomes,
                    "finished_wrapper_requests": len(finished),
                    "completed_wrapper_requests": completed,
                    "finished_request_outcomes": request_outcomes,
                    "attempts_per_finished_request": (
                        round(finished_attempts / len(finished), 4)
                        if finished else None
                    ),
                    "attempts_per_completed_request": (
                        round(finished_attempts / completed, 4)
                        if completed else None
                    ),
                },
            }

    def _prune(self, now: float) -> None:
        cutoff = now - self._window
        active_before = now - max(self._window, 24 * 3600.0)
        while (
            self._request_order
            and (
                self._request_order[0] not in self._requests
                or self._requests[self._request_order[0]]["created_ts"]
                < active_before
            )
        ):
            self._request_order.popleft()
        while self._events and self._events[0]["ts"] < cutoff:
            self._events.popleft()
        while len(self._events) > self._max_events:
            self._events.popleft()
        while self._completions and self._completions[0]["ts"] < cutoff:
            self._completions.popleft()
        while len(self._completions) > self._max_events:
            self._completions.popleft()
        self._prune_requests(now)

    def _prune_requests(self, now: float) -> None:
        # Active streams may legitimately exceed the event window. Keep them,
        # but cap abandoned entries as well as the total active-request map.
        abandoned_before = now - max(self._window, 24 * 3600.0)
        stale = [
            request_id for request_id, request in self._requests.items()
            if request["updated_ts"] < abandoned_before
        ]
        for request_id in stale:
            self._requests.pop(request_id, None)
        limit = max(100, self._max_events // 2)
        while len(self._requests) > limit:
            request_id = self._request_order.popleft()
            self._requests.pop(request_id, None)
        while (
            self._request_order
            and self._request_order[0] not in self._requests
        ):
            self._request_order.popleft()
