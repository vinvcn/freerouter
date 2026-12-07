"""Additive per-request TTFT/GTPS/TPS statistics and bounded raw events.

A completed request contributes its tokens, TTFT, generation and total duration
once. Consumers sum these counters before dividing; they never average averages.
The counters deliberately coexist with the existing time-attributed TPS metric.
"""

from __future__ import annotations

import math
import threading
import time
from collections import deque
from typing import Any

FIELDS = (
    "request_tps_sum",
    "request_tps_samples",
    "request_generation_s_total",
    "request_gtps_sum",
    "request_gtps_samples",
    "request_duration_s_total",
    "request_duration_samples",
    "request_ttft_ms_squares_total",
    "request_completion_tokens_total",
    "request_gtps_completion_tokens_total",
    "ttft_ms_total",
    "ttft_samples_total",
)


SQUARES_FIELD = "request_ttft_ms_squares_total"
SQUARES_AVAILABLE_FIELD = "request_ttft_ms_squares_available"


def empty_request_metrics() -> dict[str, float | int]:
    result = {field: 0 for field in FIELDS}
    result[SQUARES_AVAILABLE_FIELD] = True
    return result


def _squares_known(metrics: dict[str, Any]) -> bool:
    if SQUARES_AVAILABLE_FIELD in metrics:
        # Some persisted integer histories use 0/1 rather than JSON booleans.
        return metrics[SQUARES_AVAILABLE_FIELD] not in (False, None, 0, "0", "")
    return SQUARES_FIELD in metrics


def add_request_metrics(
    target: dict[str, float | int], source: dict[str, Any],
    *, factor: float = 1,
) -> None:
    """Add one snapshot or delta to another additive snapshot exactly once."""
    for field in FIELDS:
        target[field] = target.get(field, 0) + float(source.get(field) or 0) * factor
    target[SQUARES_AVAILABLE_FIELD] = (
        _squares_known(target) and _squares_known(source)
    )


def diff_request_metrics(
    current: dict[str, Any] | None, previous: dict[str, Any] | None,
) -> dict[str, float | int]:
    """Return a non-negative counter delta; reset means current is the delta."""
    delta = empty_request_metrics()
    delta[SQUARES_AVAILABLE_FIELD] = (
        current is not None and _squares_known(current)
    )
    if current is None:
        return delta
    for field in FIELDS:
        value = float(current.get(field) or 0)
        old = float((previous or {}).get(field) or 0)
        delta[field] = max(0.0, value - old) if value >= old else value
    return delta


def request_metrics_totals(metrics: dict[str, Any]) -> dict[str, float | int]:
    """Read additive fields without duplicating the legacy TTFT counters."""
    result = {
        field: float(metrics.get(field) or 0)
        for field in FIELDS
        if field not in {"ttft_ms_total", "ttft_samples_total"}
    }
    if SQUARES_AVAILABLE_FIELD not in metrics:
        result[SQUARES_AVAILABLE_FIELD] = SQUARES_FIELD in metrics
    return result


def percentile(values: list[float], fraction: float) -> float | None:
    """Linearly interpolated percentile; P90 uses fraction=0.9."""
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower, upper = math.floor(position), math.ceil(position)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def summarize_request_metrics(
    totals: dict[str, Any], *, ttft_ms_total: float | None = None,
    ttft_samples_total: int | None = None,
    ttft_samples: list[float] | None = None,
) -> dict[str, Any]:
    """Derive rates only after all raw counters have been merged.

    ``ttft_samples=None`` means the source has no raw values, so P90 is null.
    Raw values use a two-pass population variance; counter-only fallback uses
    additive sums and clamps tiny floating-point cancellation to zero.
    """
    tokens = float(totals.get("request_completion_tokens_total") or 0)
    generation = float(totals.get("request_generation_s_total") or 0)
    duration = float(totals.get("request_duration_s_total") or 0)
    gtps_n = int(totals.get("request_gtps_samples") or 0)
    tps_n = int(totals.get("request_duration_samples") or 0)
    ttft_total = float(
        totals.get("ttft_ms_total") or 0
        if ttft_ms_total is None else ttft_ms_total
    )
    ttft_n = int(
        totals.get("ttft_samples_total") or 0
        if ttft_samples_total is None else ttft_samples_total
    )
    ttft_mean = ttft_total / ttft_n if ttft_n else None
    ttft_squares = float(totals.get(SQUARES_FIELD) or 0)
    squares_known = _squares_known(totals)
    if ttft_samples is not None and len(ttft_samples) >= 2:
        raw_mean = math.fsum(ttft_samples) / len(ttft_samples)
        variance = math.fsum(
            (value - raw_mean) ** 2 for value in ttft_samples
        ) / len(ttft_samples)
    else:
        # One exact raw/counter value has no spread. An older wrapper's absent
        # squared counter is not the same fact as a known zero squared sum.
        variance = (
            max(0.0, (ttft_squares - 2 * ttft_mean * ttft_total
                      + ttft_n * ttft_mean ** 2) / ttft_n)
            if squares_known and ttft_n and ttft_mean is not None else None
        )
    return {
        "tokens": tokens,
        "gtps_tokens": float(totals.get("request_gtps_completion_tokens_total") or 0),
        "generation_s_total": generation,
        "duration_s_total": duration,
        "gtps": float(totals.get("request_gtps_completion_tokens_total") or 0) / generation if generation > 0 and gtps_n else None,
        "gtps_avg": float(totals.get("request_gtps_sum") or 0) / gtps_n if gtps_n else None,
        "gtps_samples": gtps_n,
        "tps": tokens / duration if duration > 0 and tps_n else None,
        "tps_avg": float(totals.get("request_tps_sum") or 0) / tps_n if tps_n else None,
        "tps_samples": tps_n,
        "ttft_total_ms": ttft_total,
        "ttft_mean_ms": ttft_mean,
        "ttft_stddev_ms": (
            math.sqrt(variance)
            if variance is not None and (ttft_n >= 2 or ttft_samples is None)
            else None
        ),
        "ttft_p30_ms": percentile(ttft_samples or [], 0.3),
        "ttft_p90_ms": percentile(ttft_samples or [], 0.9),
        "ttft_samples": ttft_n,
        "ttft_p90_available": ttft_samples is not None,
    }


def request_metric_sample(
    *, completion_tokens: int, duration_s: float,
    ttft_s: float | None, stream: bool,
) -> dict[str, float | int]:
    """Convert one successful completed request into additive counters.

    Non-streaming requests contribute only TPS/duration. Streaming GTPS and
    TTFT require a measured first token. Generation time uses a one-second
    minimum resolution so an upstream-buffered burst cannot fabricate a huge
    rate; TPS and TTFT keep their real measured values. Failed, cancelled and
    monitor-probe requests must not reach this function.
    """
    result = empty_request_metrics()
    tokens = max(0, int(completion_tokens))
    duration = max(0.0, float(duration_s))
    if duration <= 0:
        return result
    result["request_tps_sum"] = tokens / duration
    result["request_tps_samples"] = 1
    result["request_duration_s_total"] = duration
    result["request_duration_samples"] = 1
    if stream and ttft_s is not None:
        ttft = max(0.0, float(ttft_s))
        # Declared resolution: sub-second post-TTFT delivery is a buffered
        # burst, not a sustained rate. Clamp the stored denominator itself so
        # bucket sums and per-sample means stay consistent with this policy.
        generation = max(1.0, duration - ttft)
        result["request_generation_s_total"] = generation
        result["request_gtps_sum"] = tokens / generation
        result["request_gtps_samples"] = 1
        result["request_gtps_completion_tokens_total"] = tokens
        result["request_ttft_ms_squares_total"] = (ttft * 1000) ** 2
        result["ttft_ms_total"] = ttft * 1000
        result["ttft_samples_total"] = 1
    result["request_completion_tokens_total"] = tokens
    return result


class RequestMetricEventLog:
    """Bounded successful-request samples for exact completion-time bucketing."""

    def __init__(
        self, *, max_events: int = 20000, retention_s: float = 172800.0,
        clock=time.time,
    ) -> None:
        self._events: deque[dict[str, Any]] = deque()
        self._clock = clock
        self._max_events = max_events
        self._retention_s = retention_s
        self._next_seq = 1
        self._dropped_total = 0
        self._retention_dropped_seq = 0
        self._generation = f"{time.time_ns()}-{id(self):x}"
        self._lock = threading.Lock()

    def _prune(self, newest_ts: float) -> None:
        cutoff = newest_ts - self._retention_s
        while (
            self._events
            and (len(self._events) > self._max_events
                 or self._events[0]["end_ts"] < cutoff)
        ):
            expired = self._events[0]["end_ts"] < cutoff
            removed_seq = self._events.popleft()["seq"]
            self._dropped_total += 1
            if expired:
                if removed_seq > self._retention_dropped_seq:
                    self._retention_dropped_seq = removed_seq
                    self._generation = f"{time.time_ns()}-{id(self):x}"

    def record(self, sample: dict[str, Any], *, end_ts: float) -> None:
        """Commit a request once; zero-duration/non-request samples are ignored."""
        if not sample.get("request_duration_samples"):
            return
        with self._lock:
            event = {"seq": self._next_seq, "end_ts": end_ts, **sample}
            self._next_seq += 1
            self._events.append(event)
            self._prune(end_ts)

    def snapshot(self, since: int = 0) -> dict[str, Any]:
        """Return new samples plus an explicit cursor-gap indication."""
        since = max(0, int(since))
        with self._lock:
            newest_ts = self._events[-1]["end_ts"] if self._events else self._clock()
            if (
                since > 0 and self._events
                and newest_ts < self._clock() - self._retention_s
            ):
                # Only an established cursor whose entire buffer is idle beyond
                # retention uses wall-clock expiry. Initial historical reads
                # retain the original newest-event reference semantics.
                newest_ts = self._clock()
            self._prune(newest_ts)
            reset = since > 0 and since <= self._retention_dropped_seq
            # Sequence numbers stay monotonic. Generation rotates at the expiry
            # boundary, so pollers clear disconnected history before consuming
            # events. ``reset`` is a sticky gap indication, like ``dropped``.
            first_seq = self._events[0]["seq"] if self._events else self._next_seq
            return {
                "ok": True,
                "generation": self._generation,
                "first_seq": first_seq,
                "seq": self._next_seq - 1,
                "reset": reset,
                "dropped": (
                    max(
                        1 if reset else 0,
                        first_seq - since - 1,
                    ) if self._dropped_total else 0
                ),
                "dropped_total": self._dropped_total,
                "events": [dict(event) for event in self._events if event["seq"] > since],
            }
