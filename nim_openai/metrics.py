"""In-process request metrics for one wrapper instance.

Tracks a bounded event history so the dashboard can compute live
tokens-per-second over sliding windows. Streams record token deltas as
they arrive (``record_tokens``), so TPS is live during generation, not
only after a request finishes. ``record_start`` counts a request when it
is received; ``record_end`` records its completion status, duration and
error without counting it again. All methods are thread-safe and cheap;
no external state is involved.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Any

from .request_metrics import (
    RequestMetricEventLog,
    add_request_metrics,
    empty_request_metrics,
    request_metric_sample,
    request_metrics_totals,
)

WINDOWS_S = (1.0, 10.0, 60.0)


class Metrics:
    def __init__(
        self,
        *,
        window_seconds: float = 3600.0,
        max_events: int = 20000,
    ) -> None:
        self._lock = threading.Lock()
        self._window = float(window_seconds)
        self._max_events = int(max_events)
        # kind "tok": token deltas; "start": received request; "end": result.
        self._events: deque[dict[str, Any]] = deque()
        self._started = time.time()
        self._requests_total = 0
        self._errors_total = 0
        self._prompt_tokens_total = 0
        self._completion_tokens_total = 0
        self._active_streams = 0
        self._active_requests = 0
        self._ttft_ms_total = 0.0
        self._ttft_samples_total = 0
        self._request_metrics = empty_request_metrics()
        self._request_metric_events = RequestMetricEventLog(max_events=max_events)
        self._last_error: str | None = None
        self._last_error_ts: float | None = None

    # -- recording ------------------------------------------------------

    def record_start(self, *, stream: bool, counted: bool = True) -> None:
        """Count one accepted request and track all accepted work.

        ``counted=False`` keeps drain accounting but excludes control-plane
        probes from business request/TPS history.
        """
        with self._lock:
            self._active_requests += 1
            if not counted:
                return
            self._requests_total += 1
            if stream:
                self._active_streams += 1
            now = time.time()
            self._events.append({
                "kind": "start", "ts": now, "ctok": 0, "ptok": 0, "rtok": 0,
            })
            self._prune(now)

    def record_tokens(
        self,
        *,
        prompt_delta: int = 0,
        completion_delta: int = 0,
        reasoning_delta: int = 0,
    ) -> None:
        """Count tokens as they arrive (streaming)."""
        ptok = max(0, int(prompt_delta))
        ctok = max(0, int(completion_delta))
        rtok = max(0, int(reasoning_delta))
        if not (ptok or ctok or rtok):
            return
        now = time.time()
        with self._lock:
            self._prompt_tokens_total += ptok
            self._completion_tokens_total += ctok
            self._events.append(
                {
                    "kind": "tok",
                    "ts": now,
                    "ok": True,
                    "dur": 0.0,
                    "ptok": ptok,
                    "ctok": ctok,
                    "rtok": rtok,
                    "error": None,
                }
            )
            self._prune(now)

    def record_cancel(self, *, stream: bool, duration_s: float) -> None:
        """Drain a client-cancelled request without creating a success sample."""
        self.record_end(
            stream=stream, status="cancelled", duration_s=duration_s,
        )

    def record_end(
        self,
        *,
        stream: bool,
        status: str,
        duration_s: float,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        reasoning_tokens: int = 0,
        ttft_s: float | None = None,
        request_completion_tokens: int | None = None,
        usage_known: bool = True,
        error: str | None = None,
        counted: bool = True,
        proxied: bool = False,
    ) -> None:
        """Finish a previously received request; never increment its count.

        For streamed requests pass zero token counts here when the
        tokens were already counted incrementally via ``record_tokens``.
        ``usage_known=False`` suppresses throughput samples without treating
        absent upstream usage as a measured zero; timing samples remain valid.
        Request activity is always decremented; ``counted=False`` excludes
        control-plane probes from all business counters and history.
        """
        now = time.time()
        ok = status == "ok"
        ttft_ms = (
            max(0.0, float(ttft_s)) * 1000
            if ok and stream and ttft_s is not None else None
        )
        with self._lock:
            self._active_requests = max(0, self._active_requests - 1)
            if stream and counted:
                self._active_streams = max(0, self._active_streams - 1)
            if not counted:
                return
            if not ok and status != "cancelled":
                self._errors_total += 1
                self._last_error = error or status
                self._last_error_ts = now
            self._prompt_tokens_total += max(0, int(prompt_tokens))
            self._completion_tokens_total += max(0, int(completion_tokens))
            if ttft_ms is not None:
                self._ttft_ms_total += ttft_ms
                self._ttft_samples_total += 1
            if ok:
                tokens = (
                    completion_tokens if request_completion_tokens is None
                    else request_completion_tokens
                )
                request_sample = request_metric_sample(
                    completion_tokens=tokens,
                    duration_s=duration_s, ttft_s=ttft_s, stream=stream,
                )
                if usage_known:
                    add_request_metrics(self._request_metrics, request_sample)
                    if proxied:
                        request_sample["proxied"] = True
                    self._request_metric_events.record(request_sample, end_ts=now)
            self._events.append(
                {
                    "kind": "end",
                    "ts": now,
                    "ok": ok,
                    "status": status,
                    "dur": max(0.0, float(duration_s)),
                    "ptok": max(0, int(prompt_tokens)),
                    "ctok": max(0, int(completion_tokens)),
                    "rtok": max(0, int(reasoning_tokens)),
                    "ttft_ms": ttft_ms,
                    "error": error,
                }
            )
            self._prune(now)

    def _prune(self, now: float) -> None:
        cutoff = now - self._window
        while self._events and self._events[0]["ts"] < cutoff:
            self._events.popleft()
        while len(self._events) > self._max_events:
            self._events.popleft()

    # -- reporting ------------------------------------------------------

    def request_metric_events(self, since: int = 0) -> dict[str, Any]:
        return self._request_metric_events.snapshot(since)

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            self._prune(now)
            stats: dict[str, Any] = {}
            for w in WINDOWS_S:
                cutoff = now - w
                ctok = 0
                ptok = 0
                reqs = 0
                errs = 0
                durs: list[float] = []
                ttfts: list[float] = []
                for ev in self._events:
                    if ev["ts"] < cutoff:
                        continue
                    ctok += ev["ctok"]
                    ptok += ev["ptok"]
                    if ev["kind"] == "start":
                        reqs += 1
                    elif ev["kind"] == "end":
                        if not ev["ok"] and ev.get("status") != "cancelled":
                            errs += 1
                        durs.append(ev["dur"])
                        if ev["ttft_ms"] is not None:
                            ttfts.append(ev["ttft_ms"])
                stats[f"ttft_ms_avg_{int(w)}s"] = (
                    round(sum(ttfts) / len(ttfts), 3) if ttfts else None
                )
                stats[f"tps_{int(w)}s"] = round(ctok / w, 3)
                stats[f"req_{int(w)}s"] = reqs
                stats[f"err_{int(w)}s"] = errs
                stats[f"ptok_{int(w)}s"] = ptok
                if durs:
                    stats[f"dur_avg_{int(w)}s"] = round(sum(durs) / len(durs), 3)
                else:
                    stats[f"dur_avg_{int(w)}s"] = None
            # reasoning tokens over 60s (streams deliver them incrementally)
            rtok60 = sum(
                ev["rtok"]
                for ev in self._events
                if ev["ts"] >= now - 60.0
            )
            stats["tps_60s_rtok"] = round(rtok60 / 60.0, 3)
            return {
                "ok": True,
                "uptime_s": round(now - self._started, 1),
                "active_streams": self._active_streams,
                "active_requests": self._active_requests,
                "requests_total": self._requests_total,
                "errors_total": self._errors_total,
                "prompt_tokens_total": self._prompt_tokens_total,
                "completion_tokens_total": self._completion_tokens_total,
                "ttft_ms_total": round(self._ttft_ms_total, 3),
                "ttft_samples_total": self._ttft_samples_total,
                **request_metrics_totals(self._request_metrics),
                "last_error": self._last_error,
                "last_error_age_s": (
                    round(now - self._last_error_ts, 1)
                    if self._last_error_ts is not None
                    else None
                ),
                "windows": stats,
            }
