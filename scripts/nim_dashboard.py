#!/usr/bin/env python3
"""Aggregated live dashboard for all nim_openai wrapper instances.

Scans ~/.local/share/nim-openai/instances/*/env, polls each wrapper's
/health and /metrics endpoints once per second (one thread per
instance), and serves a realtime HTML panel plus /api/stats JSON on
NIM_DASHBOARD_PORT (default 8010). Stdlib only.

Run ``scripts/nim_dashboard.py terminal`` for a terminal client of the
same data, including selectable instance detail views. It adds no
wrapper traffic and can run while the web dashboard remains in systemd.
"""

from __future__ import annotations

import itertools
import json
import math
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
import urllib.error
import urllib.parse
import urllib.request
import websocket
from collections import deque
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nim_openai.models import model_by_public_id, model_for_instance  # noqa: E402
from nim_openai.request_metrics import (  # noqa: E402
    FIELDS,
    add_request_metrics,
    diff_request_metrics,
    empty_request_metrics,
    request_metric_sample,
    request_metrics_totals,
    summarize_request_metrics,
)
from nim_openai.nebula_raf import NEBULA_RAF_STATE_JS  # noqa: E402
from nim_openai.opencode_go_settings import OPENCODE_GO_MODEL_LABELS  # noqa: E402
from nim_openai.smoke_job import SmokeJobError, SmokeJobManager  # noqa: E402
from context7_mcp.dashboard import api as context7_cache_api  # noqa: E402

INSTANCES_DIR = os.path.expanduser(
    os.environ.get("NIM_INSTANCES_DIR", "~/.local/share/nim-openai/instances")
)
PORT = int(os.environ.get("NIM_DASHBOARD_PORT", "8010"))
POLL_INTERVAL_S = 1.0
RESCAN_INTERVAL_S = 15.0
HISTORY_LEN = 180  # legacy live sparklines retain their 3-minute view
RAW_HISTORY_LEN = 1800  # exact per-second samples through 30 minutes
MINUTE_HISTORY_LEN = 2881  # 48 hours plus the partially elapsed edge bucket
MAX_CHART_POINTS = 96
WINDOW_OPTIONS = {
    1: "1s", 10: "10s", 60: "60s", 300: "5min", 600: "10min",
    1800: "30min", 3600: "1h", 7200: "2h",
    21600: "6h", 43200: "12h", 86400: "24h", 172800: "48h",
}
DEFAULT_WINDOW_S = 300
STATS_CACHE_TTL_S = 0.75
NEBULA_POLL_INTERVAL_S = float(os.environ.get("NIM_NEBULA_POLL_INTERVAL_S", "30"))
NEBULA_CHECK_TIMEOUT_S = float(os.environ.get("NIM_NEBULA_CHECK_TIMEOUT_S", "5"))
NEBULA_VERIFIED_MAX_AGE_S = float(os.environ.get(
    "NIM_NEBULA_VERIFIED_MAX_AGE_S", str(max(60, 6 * NEBULA_POLL_INTERVAL_S)),
))
NEBULA_KNOWN_CHUNKS = (
    "chunks/2byb0u2k1gvgd.js",
    "chunks/0zm327vdmyxvy.js",
    "chunks/1-6pvhbnk6lq-.js",
    "chunks/42fbteaand2v2.js",
    "chunks/27ux9loe0rq5z.js",
    "chunks/2pu-5ges11duc.js",
)

# Unified router (nim-router.service): what clients get told to call.
ROUTER_PORT = int(os.environ.get("NIM_ROUTER_PORT", "8011"))
ROUTER_BASE = f"http://127.0.0.1:{ROUTER_PORT}"
ROUTER_V1 = f"{ROUTER_BASE}/v1"
DEFAULT_MODEL = os.environ.get(
    "NIM_ROUTER_DEFAULT", "playground/moonshotai/kimi-k3.1-pro"
)
DEFAULT_INSTANCE = os.environ.get(
    "NIM_ROUTER_DEFAULT_INSTANCE", "playground/moonshotai/kimi-k3.1-pro@ph01"
)
SMOKE_RUNS_DIR = os.environ.get(
    "NIM_SMOKE_RUNS_DIR",
    os.path.join(os.path.expanduser("~/.local/share/nim-openai"), "smoke-runs"),
)
SMOKE_TARGET_V1 = os.environ.get("NIM_SMOKE_TARGET_V1", ROUTER_V1)
smoke_manager = SmokeJobManager(
    runs_dir=SMOKE_RUNS_DIR,
    chat_url=f"{SMOKE_TARGET_V1.rstrip('/')}/chat/completions",
    settings_url=f"{ROUTER_BASE}/control/playground-race/settings",
    metrics_url=f"{ROUTER_BASE}/metrics",
)
# Load the chart asset once: the overview is served on every refresh and a
# missing asset should fail at startup, not as an empty HTTP response.
PROXY_CHARTS = Path(__file__).with_name("proxy_charts.js").read_text(encoding="utf-8")
TTFT_CHARTS = Path(__file__).with_name("ttft_charts.js").read_text(encoding="utf-8")
REQUEST_METRIC_CHARTS = Path(__file__).with_name(
    "request_metric_charts.js"
).read_text(encoding="utf-8")
EGRESS_MONITOR_PAGE = Path(__file__).with_name("egress_monitor_page.html").read_text(
    encoding="utf-8"
)
EGRESS_MONITOR_SCRIPT = Path(__file__).with_name("egress_monitor_panel.js").read_text(
    encoding="utf-8"
)
EGRESS_MONITOR_DIAGNOSTICS_PAGE = Path(__file__).with_name(
    "egress_monitor_diagnostics.html"
).read_text(encoding="utf-8")
EGRESS_MONITOR_DIAGNOSTICS_SCRIPT = Path(__file__).with_name(
    "egress_monitor_diagnostics.js"
).read_text(encoding="utf-8")
EGRESS_MONITOR_NODE_PAGE = Path(__file__).with_name(
    "egress_monitor_node.html"
).read_text(encoding="utf-8")
EGRESS_MONITOR_NODE_SCRIPT = Path(__file__).with_name(
    "egress_monitor_node.js"
).read_text(encoding="utf-8")
EGRESS_MONITOR_URL = os.environ.get(
    "NIM_EGRESS_MONITOR_URL", "http://127.0.0.1:21043"
)
OPENCODE_GO_SETTINGS_PAGE = (
    Path(__file__).resolve().parents[1]
    / "reports" / "router" / "opencode-go-settings.html"
)
NIM_SETTINGS_PAGE = (
    Path(__file__).resolve().parents[1]
    / "reports" / "router" / "nim-settings.html"
)
CONTEXT7_CACHE_PAGE = (
    Path(__file__).resolve().parents[1]
    / "context7_mcp" / "dashboard.html"
)
LIFECYCLE_URL = os.environ.get(
    "NIM_LIFECYCLE_URL", "http://127.0.0.1:8012"
)
IMAGE_URL = os.environ.get("NIM_IMAGE_URL", "http://127.0.0.1:21480")
IMAGE_API_KEY_FILE = os.environ.get(
    "NIM_IMAGE_API_KEY_FILE",
    str(Path(__file__).resolve().parents[1] / ".tmp" / "image-api-key"),
)
IMAGE_POLL_INTERVAL_S = 2.0
IMAGE_FILE_PREFIX = "/images/v1/images/files/"
# Public path -> (fixed loopback upstream path, timeout). No arbitrary proxying.
IMAGE_GET_ROUTES = {
    "/images/api/state": ("/api/state", 10),
    "/images/metrics": ("/metrics", 10),
    "/images/api/resources": ("/api/resources", 10),
    "/images/v1/models": ("/v1/models", 10),
}
IMAGE_POST_ROUTES = {
    "/images/v1/images/generations": ("/v1/images/generations", 330),
    "/images/v1/images/edits": ("/v1/images/edits", 330),
    "/images/api/models/action": ("/api/models/action", 90),
}

_lock = threading.Lock()
# name -> {"config": {...}, "metrics": dict|None, "health": dict|None,
#          "history": deque, "up": bool, "error": str|None,
#          "updated": float, "last_success": float}
state: dict[str, dict] = {}
_pollers: dict[str, threading.Thread] = {}
# Router metrics are stored separately from instance state to avoid
# api_stats treating the router entry as a wrapper instance.
router_state: dict = {"routing": None, "updated": 0.0}
control_state: dict = {"ok": False, "models": [], "updated": 0.0, "error": None}
race_settings_state: dict = {
    "ok": False, "snapshot": None, "updated": 0.0, "error": None,
}
# (instance, public model) -> read-only controller check. Kept separate from
# wrapper health: an animation failure never changes the request route.
nebula_state: dict[tuple[str, str], dict] = {}
_nebula_cdp_ports: dict[str, int] = {}
_nebula_executor = ThreadPoolExecutor(
    max_workers=8, thread_name_prefix="nebula-readonly",
)
image_state: dict = {
    "ok": False,
    "state": None,
    "metrics": None,
    "resources": None,
    "updated": 0.0,
    "error": "waiting for first poll",
}
router_history: deque = deque(maxlen=RAW_HISTORY_LEN)
router_minutes: deque = deque(maxlen=MINUTE_HISTORY_LEN)
_router_cum_valid = False


def record_router_sample(routing: dict | None, now: float) -> None:
    """Record current values and counter deltas for the overview charts."""
    global _router_cum_valid
    if routing is None:
        _router_cum_valid = False
        router_history.append([now, None, None, None])
        return
    previous = router_state.get("routing") or {}
    inflight = routing.get("inflight") or {}
    active = sum(int(value or 0) for value in inflight.values())
    prompt = int(routing.get("prompt_tokens_total") or 0)
    cached = int(routing.get("cached_tokens_total") or 0)
    old_prompt = int(previous.get("prompt_tokens_total") or 0)
    old_cached = int(previous.get("cached_tokens_total") or 0)
    prompt_delta = prompt - old_prompt
    cached_delta = cached - old_cached
    cache_rate = (
        cached_delta / prompt_delta * 100
        if previous and prompt_delta > 0 and cached_delta >= 0
        else None
    )
    old_overflow = int(previous.get("overflow_routes") or 0)
    current_overflow = int(routing.get("overflow_routes") or 0)
    overflow = (
        max(0, current_overflow - old_overflow)
        if _router_cum_valid and current_overflow >= old_overflow else 0
    )
    _router_cum_valid = True
    router_history.append([now, active, cache_rate, overflow])
    minute = int(now // MINUTE_S) * MINUTE_S
    if router_minutes and router_minutes[-1][0] == minute:
        router_minutes[-1] = [minute, active, router_minutes[-1][2] + overflow]
    else:
        router_minutes.append([minute, active, overflow])
    router_state["routing"] = routing


# -- per-scope sliding statistics (provider → model → account/node) ------
#
# Each second every poller diffs the cumulative counters of its source
# (the router for API accounts, wrappers for Playground nodes) into a
# per-scope row [ts, ctok_d, ptok_d, cached_d, req_d, err_d, inflight].
# Rows drive the TPS windows, 60s request/error counts and cache rates;
# hourly buckets keep the 24h sliding totals. Only the dashboard writes
# these, so no extra wrapper traffic is created. Counter resets (service
# restarts) contribute zero for the reset components.

NIM_MODEL_LABELS = {
    "nim/z-ai/glm-5.3-flash": "GLM 5.3 Flash",
    "nim/moonshotai/kimi-k3.1-pro": "Kimi K3.1 Pro · NIM",
    "nim/nvidia/nemotron-3.5-super-vl-120b-a12b": "Nemotron 3.5 Super VL 120B A12B",
    "nim/nvidia/nemotron-3.5-lightning-30b-a3b": "Nemotron 3.5 Lightning 30B A3B",
    "nim/nvidia/nemotron-3-ultra-550b-a55b": "Nemotron 3 Ultra 550B A55B",
    "nim/nvidia/nemotron-3-nano-omni-30b-a3b-reasoning": "Nemotron 3 Nano Omni 30B A3B Reasoning",
    "nim/google/gemma-4-31b-it": "Gemma 4 31B IT",
    "nim/minimaxai/minimax-m3.1-flash": "MiniMax M3.1 Flash",
    "nim/mistralai/mistral-large-4-1t-a52b": "Mistral Large 4 1T A52B",
    "nim/stepfun-ai/step-5-preview": "Step 5 Preview · NIM",
    "nim/thinkingmachines/inkling-2-small": "Inkling 2 Small · NIM",
}
PLAYGROUND_MODEL_LABELS = {
    "playground/moonshotai/kimi-k3.1-pro": "Kimi K3.1 Pro",
    "playground/z-ai/glm-5-3-flash": "GLM 5.3 Flash Playground",
    "playground/stepfun-ai/step-5-preview": "Step 5 Preview",
    "playground/thinkingmachines/inkling-2-small": "Inkling 2 Small",
}
DAY_S = 86400
HOUR_S = 3600
MINUTE_S = 60

_scope_rows: dict[str, deque] = {}
_scope_hours: dict[str, deque] = {}
_scope_minutes: dict[str, deque] = {}
_scope_cum: dict[str, tuple] = {}
_scope_started: dict[str, float] = {}
# TTFT is a request-completion weighted average, not a token-weighted rate.
# Keep its [ts, ms_delta, sample_delta] rows independent from token rows.
_scope_ttft_rows: dict[str, deque] = {}
_scope_ttft_minutes: dict[str, deque] = {}
_scope_ttft_cum: dict[str, tuple[float, int]] = {}
# Additive completed-request counters for GTPS/TPS/TTFT sigma. API providers
# additionally use their final-usage events for exact P90.
_scope_request_rows: dict[str, deque] = {}
_scope_request_minutes: dict[str, deque] = {}
_scope_request_cum: dict[str, dict] = {}
# Raw completion events support exact TTFT P90. Counter-only older wrappers
# remain supported, but explicitly leave P90 unavailable.
_request_metric_events: deque = deque(maxlen=20000)
_request_metric_event_scopes: set[str] = set()
_request_metric_event_cursors: dict[str, dict] = {}
# API completion tokens arrive only in final usage. Keep their independently
# attributed generation intervals separate from completion-time counter diffs.
_api_usage_events: deque = deque()
_api_usage_cursor = 0
_api_usage_available = False
_api_usage_dropped = 0
_api_usage_generation: str | None = None


def _is_api_scope(scope: str) -> bool:
    return scope.startswith(("nim|", "opencode-go|"))


def _api_scopes(scopes: list[str]) -> list[str]:
    return [scope for scope in scopes if _is_api_scope(scope)]


def _counter_scopes(scopes: list[str]) -> list[str]:
    return [scope for scope in scopes if not _is_api_scope(scope)]


def _usage_interval(event: dict) -> tuple[float, float, float] | None:
    try:
        start = float(event["start_ts"])
        end = max(start, float(event["end_ts"]))
        first = event.get("first_token_ts")
        generation_start = (
            float(first) if event.get("stream") and first is not None else start
        )
        tokens = max(0, int(event.get("completion_tokens") or 0))
    except (KeyError, TypeError, ValueError):
        return None
    if not all(math.isfinite(value) for value in (start, end, generation_start)):
        return None
    return min(end, max(start, generation_start)), end, tokens


def _usage_overlap(event: dict, start: float, end: float) -> float:
    interval = _usage_interval(event)
    if interval is None:
        return 0.0
    generation_start, generation_end, tokens = interval
    overlap = max(0.0, min(end, generation_end) - max(start, generation_start))
    if generation_end > generation_start:
        return tokens * overlap / (generation_end - generation_start)
    return tokens if start <= generation_start <= end else 0.0


def _usage_window(scopes: list[str], start: float, end: float,
                  events: tuple | None = None) -> float:
    selected = set(_api_scopes(scopes))
    total = 0.0
    for event in reversed(_api_usage_events if events is None else events):
        scope = f"{event.get('provider')}|{event.get('model')}|{event.get('account')}"
        if scope in selected:
            total += _usage_overlap(event, start, end)
    return total


def _usage_bucket_sums(
    scopes: list[str], now: float, window: float, events: tuple,
) -> dict[int, float]:
    """Intersect each event once with the stable grid, including the live edge."""
    selected = set(_api_scopes(scopes))
    step = chart_bucket_s(window)
    cut = now - window
    result: dict[int, float] = {}
    for event in events:
        scope = f"{event.get('provider')}|{event.get('model')}|{event.get('account')}"
        if scope not in selected:
            continue
        interval = _usage_interval(event)
        if interval is None:
            continue
        generation_start, generation_end, tokens = interval
        if generation_end < cut or generation_start > now:
            continue
        if generation_end == generation_start:
            if cut <= generation_start <= now:
                bucket = int(generation_start // step) * step
                result[bucket] = result.get(bucket, 0.0) + tokens
            continue
        start = max(cut, generation_start)
        end = min(now, generation_end)
        if end <= start:
            continue
        rate = tokens / (generation_end - generation_start)
        bucket = int(start // step) * step
        while bucket < end:
            overlap = max(0.0, min(end, bucket + step) - start)
            if overlap:
                result[bucket] = result.get(bucket, 0.0) + rate * overlap
            start = bucket + step
            bucket += step
    return result


def consume_usage_events(payload: dict) -> None:
    """Advance the cursor only after every returned event has been stored."""
    global _api_usage_cursor, _api_usage_available, _api_usage_dropped
    global _api_usage_generation
    if not payload.get("ok"):
        return
    try:
        first_seq = int(payload.get("first_seq") or 0)
        dropped = max(0, int(payload.get("dropped") or 0))
        events = payload.get("events") or []
    except (TypeError, ValueError):
        return
    generation = payload.get("generation")
    previous_generation = _api_usage_generation
    restarted = (
        _api_usage_available and (
            generation is not None and generation != previous_generation
            or generation is None and events
            and events[0].get("seq") <= _api_usage_cursor
        )
    )
    if _api_usage_available and restarted:
        _api_usage_events.clear()
        _api_usage_dropped += max(dropped, first_seq - _api_usage_cursor - 1, 1)
    elif _api_usage_available and first_seq > _api_usage_cursor + 1:
        # Only the returned events are attributable after an overflow. Older
        # events might overlap the lost generation interval, so do not mix
        # them into a fake complete history; the gap remains visible.
        _api_usage_events.clear()
        _api_usage_dropped += max(dropped, first_seq - _api_usage_cursor - 1)
    elif dropped:
        _api_usage_dropped += dropped
    for event in events:
        record_usage_event(event)
    _api_usage_cursor = int(payload.get("seq") or _api_usage_cursor)
    _api_usage_available = True
    _api_usage_generation = generation


def usage_event_health() -> dict:
    return {
        "available": _api_usage_available,
        "seq": _api_usage_cursor,
        "dropped": _api_usage_dropped,
    }


def set_usage_events_available(available: bool) -> None:
    """Reflect endpoint availability without discarding an incremental cursor."""
    global _api_usage_available
    _api_usage_available = available


def prune_usage_events(now: float) -> None:
    """Bound memory even when the router has been idle for a long time."""
    cutoff = now - 172800
    while (
        _api_usage_events
        and float(_api_usage_events[0].get("end_ts") or 0) < cutoff
    ):
        _api_usage_events.popleft()


def record_usage_event(event: dict) -> None:
    """Keep one final usage event for later interval-average aggregation."""
    if not isinstance(event, dict):
        return
    if event.get("provider") not in ("nim", "opencode-go"):
        return
    if _usage_interval(event) is None:
        return
    _api_usage_events.append(dict(event))
    prune_usage_events(float(event["end_ts"]))


def record_traffic(scope, now, sample, uptime, *, wrapper=False, baseline=True):
    """Keep the provider's full load and the overview's direct traffic separate."""
    for prefix, values in (("", sample), ("direct:", sample.get("direct"))):
        if values is None:
            continue
        record_scope_sample(
            prefix + scope, now,
            {
                "prompt_tokens": values.get("prompt_tokens_total"),
                "completion_tokens": values.get("completion_tokens_total"),
                "cached_tokens": values.get("cached_tokens_total"),
                "requests": values.get("requests_total"),
                "errors": values.get("errors_total"),
                "ttft_ms_total": values.get("ttft_ms_total"),
                "ttft_samples_total": values.get("ttft_samples_total"),
                **(request_metrics_totals(values) if wrapper else {}),
            },
            int(values.get("active_streams" if wrapper else "inflight") or 0),
            source_uptime=uptime, baseline=baseline,
        )


def record_scope_sample(
    scope: str, now: float, cum: dict | None, inflight: int | None,
    source_uptime: float | None = None,
    baseline: bool = True,
) -> None:
    """Diff counters, counting scopes introduced between baseline rounds."""
    _scope_started.setdefault(scope, now)
    _record_ttft_sample(scope, now, cum, baseline=baseline)
    _record_request_sample(scope, now, cum, baseline=baseline)
    rows = _scope_rows.setdefault(scope, deque(maxlen=RAW_HISTORY_LEN))
    uptime_key = f"{scope}|uptime"
    previous_uptime = _scope_cum.get(uptime_key)
    restarted = (
        source_uptime is not None and previous_uptime is not None
        and source_uptime < previous_uptime[0]
    )
    if source_uptime is not None:
        _scope_cum[uptime_key] = (source_uptime,)
    if restarted:
        _scope_cum.pop(scope, None)
    if cum is None:
        rows.append([now, None, None, None, None, None, inflight])
        return
    current = (
        int(cum.get("prompt_tokens") or 0),
        int(cum.get("completion_tokens") or 0),
        int(cum.get("cached_tokens") or 0),
        int(cum.get("requests") or 0),
        int(cum.get("errors") or 0),
    )
    previous = _scope_cum.get(scope)
    _scope_cum[scope] = current
    if previous is None:
        if baseline:
            rows.append([now, 0, 0, 0, 0, 0, inflight])
            return
        previous = (0, 0, 0, 0, 0)
    ptok_d, ctok_d, cached_d, req_d, err_d = (
        max(0, cur - old) for cur, old in zip(current, previous)
    )
    rows.append([now, ctok_d, ptok_d, cached_d, req_d, err_d, inflight])
    minutes = _scope_minutes.setdefault(scope, deque(maxlen=MINUTE_HISTORY_LEN))
    minute = int(now // MINUTE_S) * MINUTE_S
    values = [ptok_d, ctok_d, cached_d, req_d, err_d]
    if minutes and minutes[-1][0] == minute:
        minutes[-1] = [minute, inflight] + [
            a + b for a, b in zip(minutes[-1][2:], values)
        ]
    else:
        minutes.append([minute, inflight] + values)
    hours = _scope_hours.setdefault(scope, deque(maxlen=49))
    slot = int(now // HOUR_S) * HOUR_S
    values = [ptok_d, ctok_d, cached_d, req_d, err_d]
    if hours and hours[-1][0] == slot:
        hours[-1] = [slot] + [a + b for a, b in zip(hours[-1][1:], values)]
    else:
        hours.append([slot] + values)


def _counter_request_totals(
    scopes: list[str], now: float, start: float,
    rows: dict[str, deque], minutes: dict[str, deque], window: float,
    *, use_minutes: bool | None = None,
) -> dict[str, Any]:
    """Sum counters from the selected source for this exact time range."""
    totals = empty_request_metrics()
    cutoff = now - RAW_HISTORY_LEN
    for scope in scopes:
        if use_minutes is not None:
            source = minutes if use_minutes else rows
            for row in source.get(scope) or ():
                ts = float(row.get("ts") or 0)
                if start <= ts < now:
                    add_request_metrics(totals, row)
            continue
        raw = rows.get(scope) or ()
        for row in minutes.get(scope) or ():
            ts = float(row.get("ts") or 0)
            if start <= ts < min(now, cutoff):
                add_request_metrics(totals, row)
        for row in raw:
            ts = float(row.get("ts") or 0)
            if start <= ts < now and ts >= cutoff:
                add_request_metrics(totals, row)
    return totals


def _record_request_sample(
    scope: str, now: float, cum: dict | None, *, baseline: bool = True,
) -> None:
    """Diff additive request metrics once per poll, including on token idle."""
    rows = _scope_request_rows.setdefault(scope, deque(maxlen=RAW_HISTORY_LEN))
    minutes = _scope_request_minutes.setdefault(
        scope, deque(maxlen=MINUTE_HISTORY_LEN)
    )
    previous = _scope_request_cum.get(scope)
    current = request_metrics_totals(cum or {})
    if cum is not None:
        current.update({
            field: float(cum.get(field) or 0)
            for field in ("ttft_ms_total", "ttft_samples_total")
        })
    _scope_request_cum[scope] = current
    delta = diff_request_metrics(current, previous)
    if previous is None and baseline:
        delta = empty_request_metrics()
    row = {"ts": now, **delta}
    if cum is not None:
        # Legacy TTFT counters are tracked separately from request counters.
        # Include them in this saved baseline so an idle poll contributes zero.
        for field in ("ttft_ms_total", "ttft_samples_total"):
            current_value = float(cum.get(field) or 0)
            previous_value = float((previous or {}).get(field) or 0)
            row[field] = (
                max(0.0, current_value - previous_value)
                if current_value >= previous_value else current_value
            )
    if previous is None and baseline:
        for field in FIELDS:
            row[field] = 0
    rows.append(row)
    minute = int(now // MINUTE_S) * MINUTE_S
    if minutes and minutes[-1]["ts"] == minute:
        merged = dict(minutes[-1])
        for field in FIELDS:
            merged[field] = merged.get(field, 0) + row.get(field, 0)
        minutes[-1] = merged
    else:
        minutes.append({**row, "ts": minute})


def _fetch_request_metric_events(
    name: str, port: int, scope: str, now: float,
) -> tuple[str, dict, bool, list[dict]] | None:
    """Perform request-event I/O without holding the dashboard state lock."""
    with _lock:
        cursor = _request_metric_event_cursors.setdefault(name, {
            "generation": None, "seq": 0, "baseline": True,
        })
        previous_seq = int(cursor["seq"] or 0)
        previous_generation = cursor["generation"]
    try:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/request-metric-events?since={previous_seq}",
            timeout=1,
        ) as response:
            payload = json.loads(response.read().decode("utf-8"))
        if not payload.get("ok"):
            return None
        generation = payload.get("generation")
        reset = generation != previous_generation or bool(payload.get("reset"))
        seq = int(payload.get("seq") or 0)
        first_seq = int(payload.get("first_seq") or 0)
        dropped = max(0, int(payload.get("dropped") or 0))
        gap = dropped > 0 or (previous_seq > 0 and first_seq > previous_seq + 1)
        raw_events = payload.get("events") or ()
        events = []
        for event in raw_events:
            ended = _probe_number(event.get("end_ts"))
            if ended is None:
                raise ValueError("request metric event has no finite end_ts")
            events.append({**event, "scope": scope, "end_ts": ended})
    except (urllib.error.URLError, OSError, ValueError, TypeError):
        return None
    return scope, {
        "generation": generation, "seq": seq, "baseline": False, "updated": now,
    }, reset or gap, events


def _poll_request_metric_events(
    name: str, port: int, scope: str, now: float,
) -> bool:
    """Poll and commit new completion samples, preserving restart/gap semantics."""
    fetched = _fetch_request_metric_events(name, port, scope, now)
    if fetched is None:
        return False
    scope, cursor, reset, events = fetched
    with _lock:
        if reset:
            # Replace this scope's history on restart/cursor loss, including an
            # idle buffer whose events all expired while the cursor caught up.
            retained = [
                event for event in _request_metric_events
                if event.get("scope") != scope
            ]
            _request_metric_events.clear()
            _request_metric_events.extend(retained)
            _request_metric_event_scopes.discard(scope)
        _request_metric_events.extend(events)
        # An ordinary idle poll is not proof that an old counter scope suddenly
        # acquired a complete raw distribution.
        if events:
            _request_metric_event_scopes.add(scope)
        _request_metric_event_cursors[name] = cursor
    return True


def _request_window_totals(
    scopes: list[str], now: float, window: float, history: tuple | None = None,
    start_ts: float | None = None,
) -> dict[str, Any]:
    """Public request totals retain their original half-open time window."""
    start = now - window if start_ts is None else start_ts
    source = _request_metric_history(history)
    aggregation = _new_request_aggregation(scopes, start, now, source)
    _add_request_events(aggregation, source[2])
    _add_counter_fallback(aggregation)
    _add_api_usage_events(aggregation, source[4])
    return _finish_request_aggregation(aggregation)


def _request_metric_history(history: tuple | None) -> tuple:
    """Read only the request sources from the stable legacy history tuple."""
    return (
        history[9] if history and len(history) > 9 else _scope_request_rows,
        history[10] if history and len(history) > 10 else _scope_request_minutes,
        history[11] if history and len(history) > 11 else _request_metric_events,
        history[12] if history and len(history) > 12 else _request_metric_event_scopes,
        history[7] if history and len(history) > 7 else _api_usage_events,
    )


def _new_request_aggregation(
    scopes: list[str], start: float, end: float, source: tuple,
    *, bucket_step: float | None = None, bucket_origin: float = 0,
) -> dict[str, Any]:
    # The Router's ``playground`` rollup is legacy/cache accounting, not an
    # independent request sample. Only wrapper instance scopes feed new cards.
    counter_scopes = {
        scope for scope in _counter_scopes(scopes) if scope.count("|") == 2
    }
    event_scopes = set(source[3])
    fallback_scopes = sorted(counter_scopes - event_scopes)
    return {
        "totals": empty_request_metrics(),
        "samples": [],
        "unknown": False,
        "counter_scopes": counter_scopes,
        "api_scopes": set(_api_scopes(scopes)),
        "raw_scopes": counter_scopes & event_scopes,
        "fallback": bool(fallback_scopes),
        "fallback_scopes": fallback_scopes,
        "fallback_rows": source[0], "fallback_minutes": source[1],
        "window": end - start, "start": start, "end": end,
        "step": bucket_step, "origin": bucket_origin,
        "buckets": {} if bucket_step is not None else None,
    }


def _request_aggregation_bucket(aggregation: dict, ended: float) -> dict:
    step = aggregation["step"]
    index = math.floor((ended - aggregation["origin"]) / step)
    bucket = aggregation["buckets"].get(index)
    if bucket is None:
        bucket = {
            "totals": empty_request_metrics(), "samples": [],
            "unknown": aggregation["unknown"],
        }
        aggregation["buckets"][index] = bucket
    return bucket


def _add_request_sample(aggregation: dict, event: dict, ended: float) -> None:
    add_request_metrics(aggregation["totals"], event)
    bucket = (
        _request_aggregation_bucket(aggregation, ended)
        if aggregation["step"] is not None else None
    )
    if bucket is not None:
        add_request_metrics(bucket["totals"], event)
    if event.get("ttft_samples_total"):
        value = float(event.get("ttft_ms_total") or 0)
        aggregation["samples"].append(value)
        if bucket is not None:
            bucket["samples"].append(value)


def _add_request_events(aggregation: dict, events) -> None:
    for event in events:
        ended = _probe_number(event.get("end_ts"))
        if ended is None or ended < aggregation["start"] or ended >= aggregation["end"]:
            continue
        scope = event.get("scope")
        if scope not in aggregation["counter_scopes"]:
            continue
        _add_request_sample(aggregation, event, ended)
        if scope not in aggregation["raw_scopes"]:
            # Never combine a partial raw log with counter samples and call the
            # resulting percentiles exact. Totals from every valid raw row remain.
            aggregation["unknown"] = True
            if aggregation["buckets"] is not None:
                for bucket in aggregation["buckets"].values():
                    bucket["unknown"] = True


def _add_api_usage_events(aggregation: dict, events) -> None:
    for event in events:
        scope = f"{event.get('provider')}|{event.get('model')}|{event.get('account')}"
        if scope not in aggregation["api_scopes"] or event.get("status") != "ok":
            continue
        ended = _probe_number(event.get("end_ts"))
        started = _probe_number(event.get("start_ts"))
        first = _probe_number(event.get("first_token_ts"))
        if (
            ended is None or started is None
            or ended < aggregation["start"] or ended >= aggregation["end"]
        ):
            continue
        stream = bool(event.get("stream"))
        ttft_s = first - started if stream and first is not None else None
        completion_tokens = event.get("completion_tokens")
        if completion_tokens is None:
            # Unknown usage has no rate sample, but its measured TTFT is exact.
            sample = empty_request_metrics()
            if ttft_s is not None and ended > started:
                ttft_ms = max(0.0, ttft_s) * 1000
                sample["request_ttft_ms_squares_total"] = ttft_ms ** 2
                sample["ttft_ms_total"] = ttft_ms
                sample["ttft_samples_total"] = 1
        else:
            sample = request_metric_sample(
                completion_tokens=max(0, int(completion_tokens)),
                duration_s=max(0.0, ended - started), ttft_s=ttft_s, stream=stream,
            )
        _add_request_sample(aggregation, sample, ended)


def _add_counter_fallback(aggregation: dict) -> None:
    if not aggregation["fallback"]:
        return
    fallback = _counter_request_totals(
        aggregation["fallback_scopes"], aggregation["end"], aggregation["start"],
        aggregation["fallback_rows"], aggregation["fallback_minutes"],
        aggregation["window"], use_minutes=aggregation.get("use_minutes"),
    )
    add_request_metrics(aggregation["totals"], fallback)
    if fallback.get("ttft_samples_total"):
        aggregation["unknown"] = True
        if aggregation["buckets"] is not None:
            for bucket in aggregation["buckets"].values():
                bucket["unknown"] = True


def _finish_request_aggregation(aggregation: dict) -> dict[str, Any]:
    return summarize_request_metrics(
        aggregation["totals"],
        ttft_samples=None if aggregation["unknown"] else aggregation["samples"],
    )


def request_metric_bucket_s(window: float, kind: str = "gtps") -> float:
    """All request cards share the legacy window-throughput time grid."""
    return chart_bucket_s(window)


def _request_metric_buckets(
    scopes: list[str], now: float, window: float, kind: str,
    history: tuple | None = None,
) -> list[dict[str, Any]]:
    """Group complete requests by end time; no request is split across buckets."""
    step = request_metric_bucket_s(window, kind)
    origin = _bucket_origin(now, window, step)
    source = _request_metric_history(history)
    aggregation = _new_request_aggregation(
        scopes, origin, now, source,
        bucket_step=step, bucket_origin=origin,
    )
    aggregation["window"] = window
    _add_request_events(aggregation, source[2])
    _add_api_usage_events(aggregation, source[4])
    result = []
    for index in range(max(1, math.ceil((now - origin) / step))):
        start = origin + index * step
        if start >= now:
            break
        end = min(now, start + step)
        if end <= start or start >= now:
            continue
        aggregation["start"], aggregation["end"] = start, end
        bucket = aggregation["buckets"].get(index)
        if bucket is None:
            bucket = {
                "totals": empty_request_metrics(), "samples": [],
                "unknown": aggregation["unknown"],
            }
        if aggregation["fallback"]:
            # Isolate counter-only samples from window-wide raw/API totals and
            # select the counter source at this bucket's timestamp.
            fallback = {
                **aggregation,
                "totals": empty_request_metrics(),
                "samples": [], "unknown": False, "buckets": None,
                "use_minutes": start < now - RAW_HISTORY_LEN,
            }
            _add_counter_fallback(fallback)
            add_request_metrics(bucket["totals"], fallback["totals"])
            bucket["unknown"] = bucket["unknown"] or fallback["unknown"]
        bucket["unknown"] = bucket["unknown"] or aggregation["unknown"]
        result.append({
            "ts": start, "end_ts": start + step,
            **_finish_request_aggregation(bucket),
        })
    return result


def request_metric_series(
    scopes: list[str], now: float, window: float, history: tuple | None = None,
) -> dict[str, Any]:
    """Attach raw-backed request metrics without altering legacy window TPS."""
    summary = _request_window_totals(scopes, now, window, history)
    series = {}
    for kind in ("gtps", "tps", "ttft"):
        series[kind] = _request_metric_buckets(scopes, now, window, kind, history)
    return {"request_metrics": summary, "request_series": series}


def _record_ttft_sample(
    scope: str, now: float, cum: dict | None, *,
    baseline: bool = True,
) -> None:
    """Diff completed streams; never infer TTFT from duration or token usage."""
    rows = _scope_ttft_rows.setdefault(scope, deque(maxlen=RAW_HISTORY_LEN))
    if cum is None or cum.get("ttft_ms_total") is None:
        # Preserve the last real counter while an upstream is temporarily
        # unavailable; a later valid snapshot is not a fresh baseline.
        rows.append([now, None, None])
        return
    current = (
        float(cum["ttft_ms_total"]), int(cum.get("ttft_samples_total") or 0)
    )
    previous = _scope_ttft_cum.get(scope)
    _scope_ttft_cum[scope] = current
    if previous is None:
        _record_ttft_delta(
            scope, now,
            0.0 if baseline else current[0],
            0 if baseline else current[1],
        )
        return
    if current[0] < previous[0] or current[1] < previous[1]:
        # Counters reset on restart; everything in the new counter is new.
        _record_ttft_delta(scope, now, current[0], current[1])
        return
    _record_ttft_delta(
        scope, now, current[0] - previous[0], current[1] - previous[1]
    )


def _record_ttft_delta(
    scope: str, now: float, ms_delta: float, sample_delta: int
) -> None:
    _scope_ttft_rows.setdefault(scope, deque(maxlen=RAW_HISTORY_LEN)).append(
        [now, ms_delta, sample_delta]
    )
    minutes = _scope_ttft_minutes.setdefault(
        scope, deque(maxlen=MINUTE_HISTORY_LEN)
    )
    minute = int(now // MINUTE_S) * MINUTE_S
    if minutes and minutes[-1][0] == minute:
        # Replace the row, never mutate a list already captured by a reader.
        minutes[-1] = [
            minute,
            minutes[-1][1] + ms_delta,
            minutes[-1][2] + sample_delta,
        ]
    else:
        minutes.append([minute, ms_delta, sample_delta])


def _ttft_buckets(
    scopes: list[str], now: float, window: float,
    rows: dict | None = None, minutes: dict | None = None,
) -> dict[float, list[float]]:
    """Return [ms_sum, samples] on the same absolute grid as the TPS chart."""
    use_minutes = window > RAW_HISTORY_LEN
    source = (minutes if minutes is not None else _scope_ttft_minutes) \
        if use_minutes else (rows if rows is not None else _scope_ttft_rows)
    span = MINUTE_S if use_minutes else 1
    cut = now - window
    step = chart_bucket_s(window)
    origin = _bucket_origin(now, window, step)
    slots: dict[float, list[float]] = {}
    for scope in scopes:
        for ts, ms_delta, sample_delta in reversed(source.get(scope) or ()):
            if ts + span <= cut:
                break
            if ms_delta is None:
                continue
            sample_at = max(cut, ts)
            bucket = origin + int((sample_at - origin) // step) * step
            cell = slots.setdefault(bucket, [0.0, 0.0])
            cell[0] += ms_delta
            cell[1] += sample_delta
    return slots


def _window_sums(rows: deque, now: float, window: float) -> tuple:
    """Sum the non-None row deltas of the last ``window`` seconds."""
    cut = now - window
    ctok = ptok = cached = reqs = errs = 0
    seen = False
    for row in rows:
        if row[0] < cut or row[1] is None:
            continue
        seen = True
        ctok += row[1]
        ptok += row[2]
        cached += row[3]
        reqs += row[4]
        errs += row[5]
    return seen, ctok, ptok, cached, reqs, errs


def scope_live(scopes: list[str], now: float, cache_from: list[str] | None = None) -> dict:
    """TPS windows, 60s request/error counts and cache rate for scopes."""
    if isinstance(scopes, str):
        scopes = [scopes]
    seen1 = seen10 = seen60 = False
    ctok1 = ctok10 = ctok60 = ptok60 = cached60 = req60 = err60 = 0
    inflight = 0
    any_inflight = False
    for scope in scopes:
        latest = None
        for row in reversed(_scope_rows.get(scope) or ()):
            if row[0] < now - 5:
                break
            if row[6] is not None:
                latest = row[6]
                break
        if latest is not None:
            inflight += latest
            any_inflight = True
        seen, c1, _, _, _, _ = _window_sums(
            _scope_rows.get(scope) or (), now, 1.0
        )
        seen1 = seen1 or seen
        ctok1 += c1
        seen, c10, _, _, _, _ = _window_sums(
            _scope_rows.get(scope) or (), now, 10.0
        )
        seen10 = seen10 or seen
        ctok10 += c10
        seen, c60, p60, ca60, r60, e60 = _window_sums(
            _scope_rows.get(scope) or (), now, 60.0
        )
        seen60 = seen60 or seen
        ctok60 += c60
        ptok60 += p60
        cached60 += ca60
        req60 += r60
        err60 += e60
    out: dict = {
        "tps_1s": round(ctok1, 3) if seen1 else None,
        "tps_10s": round(ctok10 / 10.0, 3) if seen10 else None,
        "tps_60s": round(ctok60 / 60.0, 3) if seen60 else None,
        "req_60s": req60 if seen60 else None,
        "err_60s": err60 if seen60 else None,
        "cache_rate": None,
        "inflight": inflight if any_inflight else None,
    }
    cache_scopes = cache_from if cache_from is not None else scopes
    c_seen = False
    c_ptok = c_cached = 0
    for scope in cache_scopes:
        seen, _, p60, ca60, _, _ = _window_sums(
            _scope_rows.get(scope) or (), now, 60.0
        )
        c_seen = c_seen or seen
        c_ptok += p60
        c_cached += ca60
    if c_seen and c_ptok > 0:
        out["cache_rate"] = round(c_cached / c_ptok, 4)
    return out


def scope_24h(scopes: list[str], now: float) -> dict:
    """24h sliding totals plus per-hour arrays for the trend charts."""
    if isinstance(scopes, str):
        scopes = [scopes]
    cut = now - DAY_S
    tokens: dict[int, list[int]] = {}
    requests: dict[int, list[int]] = {}
    total = [0, 0, 0, 0, 0]
    for scope in scopes:
        for slot in _scope_hours.get(scope) or ():
            hour, ptok, ctok, cached, reqs, errs = slot
            # The bucket covers [hour, hour + 1h): keep it until its final
            # second leaves the sliding window, not at its starting tick.
            if hour + HOUR_S <= cut:
                continue
            total[0] += ptok
            total[1] += ctok
            total[2] += cached
            total[3] += reqs
            total[4] += errs
            cell = tokens.setdefault(hour, [0, 0])
            cell[0] += ptok
            cell[1] += ctok
            rcell = requests.setdefault(hour, [0, 0])
            rcell[0] += reqs
            rcell[1] += errs
    return {
        "tokens_24h": {"input": total[0], "output": total[1], "cached": total[2]},
        "requests_24h": total[3],
        "errors_24h": total[4],
        "tokens_hourly": [[h, v[0], v[1]] for h, v in sorted(tokens.items())],
        "requests_hourly": [[h, v[0], v[1]] for h, v in sorted(requests.items())],
    }


def scope_series(scopes: list[str], now: float, cache_from: list[str] | None = None) -> dict:
    """Downsampled 3-minute series (tps / active / cache %) for charts."""
    if isinstance(scopes, str):
        scopes = [scopes]
    cache_scopes = cache_from if cache_from is not None else scopes
    step = 3.0
    slots: dict[int, dict[str, list]] = {}
    for scope in scopes:
        for row in _scope_rows.get(scope) or ():
            if row[1] is None or row[0] < now - HISTORY_LEN:
                continue
            slots.setdefault(int(row[0] // step), {}).setdefault(
                scope, []
            ).append(row)
    tps: list[list] = []
    active: list[list] = []
    cache: list[list] = []
    for slot in sorted(slots):
        by_scope = slots[slot]
        rows = [r for group in by_scope.values() for r in group]
        ts = max(r[0] for r in rows)
        # Partial tail slots cover less than ``step`` seconds; divide by
        # the span the rows actually cover so the newest point is honest.
        span = max(1.0, ts - min(r[0] for r in rows) + 1.0)
        ctok = sum(r[1] for r in rows)
        tps.append([ts, round(ctok / span, 3)])
        # Inflight is a gauge: take each scope's newest value, then sum.
        inflight = 0
        for group in by_scope.values():
            if group[-1][6] is not None:
                inflight += group[-1][6]
        active.append([ts, inflight])
    # Cache rate: a request's usage can arrive between polling ticks, so an
    # instantaneous 3s bucket is often empty. Use the same 60s sliding
    # window as the headline cache rate, anchored at each sample's ts.
    cache_rows = [
        r
        for scope in cache_scopes
        for r in (_scope_rows.get(scope) or ())
        if r[1] is not None and r[0] >= now - 60.0
    ]
    for row in sorted(cache_rows, key=lambda r: r[0]):
        ts = row[0]
        window = [r for r in cache_rows if ts - 60.0 <= r[0] <= ts]
        ptok = sum(r[2] for r in window)
        cached = sum(r[3] for r in window)
        if ptok > 0:
            cache.append([ts, round(cached / ptok * 100, 2)])
    return {"tps": tps, "active": active, "cache": cache}


def chart_bucket_s(window: float) -> float:
    """Bound every trend to 96 points; long ranges use coarse buckets."""
    return max(1.0, (window + MAX_CHART_POINTS - 1) // MAX_CHART_POINTS)


def _bucket_origin(now: float, window: float, step: float) -> float:
    """Anchor chart slots to absolute time so refreshes cannot remix history."""
    return int((now - window) // step) * step


def _scope_buckets(
    scopes: list[str], now: float, window: float,
    rows: dict | None = None, minutes: dict | None = None,
) -> dict:
    """Aggregate [ptok, ctok, cached, req, err], retaining latest gauges."""
    use_minutes = window > RAW_HISTORY_LEN
    source = (minutes if minutes is not None else _scope_minutes) if use_minutes \
        else (rows if rows is not None else _scope_rows)
    step = chart_bucket_s(window)
    cut = now - window
    span = MINUTE_S if use_minutes else 1
    slots: dict[int, dict] = {}
    for scope in scopes:
        for row in reversed(source.get(scope) or ()):
            if row[0] + span <= cut:
                break
            # Raw: [ts, ctok, ptok, cached, req, err, inflight].
            # Minute: [minute, inflight, ptok, ctok, cached, req, err].
            if not use_minutes and row[1] is None:
                continue
            # A minute can intersect the sliding edge while its real bucket
            # predates the next absolute-time slot. Keep that edge separate;
            # never merge it into a genuine historical bucket.
            ts = int(row[0] // step) * step
            cell = slots.setdefault(
                ts, {"latest": row[0], "gauges": {}, "sums": [0] * 5}
            )
            cell["latest"] = max(
                cell["latest"], min(now, row[0] + span) if use_minutes else row[0]
            )
            gauge = row[1] if use_minutes else row[6]
            if gauge is not None and scope not in cell["gauges"]:
                cell["gauges"][scope] = gauge
            values = row[2:7] if use_minutes else (
                row[2], row[1], row[3], row[4], row[5]
            )
            for i, value in enumerate(values):
                cell["sums"][i] += value
    return slots


def _overflow_series(
    now: float, window: float, history: tuple | None = None,
) -> list[list]:
    """Downsample router overflow deltas onto the selected window's grid."""
    use_minutes = window > RAW_HISTORY_LEN
    source = (history[4] if history else router_minutes) if use_minutes \
        else (history[3] if history else router_history)
    span = MINUTE_S if use_minutes else 1
    cut = now - window
    step = chart_bucket_s(window)
    slots: dict[int, int] = {}
    for row in reversed(source):
        if row[0] + span <= cut:
            break
        if row[-1] is None:
            continue
        ts = int(row[0] // step) * step
        slots[ts] = slots.get(ts, 0) + row[-1]
    return [[ts, count] for ts, count in sorted(slots.items())]


def scope_window(
    scopes: list[str], now: float, window: float = DEFAULT_WINDOW_S,
    cache_from: list[str] | None = None, history: tuple | None = None,
) -> dict:
    """Windowed totals and stable, absolute-time buckets for every metric."""
    if isinstance(scopes, str):
        scopes = [scopes]
    scope_rows = history[0] if history else _scope_rows
    scope_minutes = history[1] if history else _scope_minutes
    scope_started = history[2] if history else _scope_started
    cache_scopes = cache_from if cache_from is not None else scopes
    slots = _scope_buckets(scopes, now, window, scope_rows, scope_minutes)
    for cell in slots.values():
        cell["sums"][1] = 0
    # API counters keep request/error/input/TTFT. Their completion component
    # is replaced by the final usage event's generation-time attribution.
    usage_events = history[7] if history and len(history) > 7 else _api_usage_events
    usage_available = (
        history[8] if history and len(history) > 8
        else history is not None or _api_usage_available
    )
    step = chart_bucket_s(window)
    if usage_available:
        for ts, value in _usage_bucket_sums(
            scopes, now, window, usage_events
        ).items():
            cell = slots.setdefault(
                ts, {"latest": ts, "gauges": {}, "sums": [0] * 5}
            )
            cell["sums"][1] += value
    # Playground has already recorded token deltas as chunks arrive.
    playground_source = scope_minutes if window > RAW_HISTORY_LEN else scope_rows
    for scope in _counter_scopes(scopes):
        for row in playground_source.get(scope) or ():
            if window > RAW_HISTORY_LEN:
                ts, value = row[0], row[3]
                if ts + 60 <= now - window or ts >= now:
                    continue
            else:
                ts, value = row[0], row[1]
                if value is None or ts < now - window or ts >= now:
                    continue
            bucket = int(ts // step) * step
            cell = slots.setdefault(
                bucket, {"latest": ts, "gauges": {}, "sums": [0] * 5}
            )
            cell["sums"][1] += value
    ttft_rows = history[5] if history and len(history) > 5 else _scope_ttft_rows
    ttft_minutes = (
        history[6] if history and len(history) > 6 else _scope_ttft_minutes
    )
    ttft_slots = _ttft_buckets(scopes, now, window, ttft_rows, ttft_minutes)
    shared_cache = cache_scopes == scopes
    cache_slots = (
        slots if shared_cache else _scope_buckets(
            cache_scopes, now, window, scope_rows, scope_minutes,
        )
    )

    ctok = ptok = cached = reqs = errs = 0
    tps, active, cache, tokens, requests = [], [], [], [], []
    for ts, cell in sorted(slots.items()):
        p, c, ca, r, e = cell["sums"]
        ctok += c
        ptok += p
        cached += ca
        reqs += r
        errs += e
        # Keep the stable-window contract; partial live buckets are handled
        # separately from this historical trend.
        tps.append([ts, round(c / chart_bucket_s(window), 3)])
        active.append([ts, sum(v or 0 for v in cell["gauges"].values())])
        tokens.append([ts, p, c])
        requests.append([ts, r, e])
    # A cache-only slot is real data even if its leaf scopes have no samples.
    for ts, cell in sorted(cache_slots.items()):
        p, ca = cell["sums"][0], cell["sums"][2]
        if p > 0:
            cache.append([ts, round(ca / p * 100, 2)])
    cache_ptok = (
        ptok if shared_cache
        else sum(c["sums"][0] for c in cache_slots.values())
    )
    cache_cached = (
        cached if shared_cache
        else sum(c["sums"][2] for c in cache_slots.values())
    )
    inflight = 0
    any_inflight = False
    for scope in scopes:
        for row in reversed(scope_rows.get(scope) or ()):
            if row[0] < now - 5:
                break
            if row[6] is not None:
                inflight += row[6]
                any_inflight = True
                break
    # Scope discovery is not zero throughput. The selected window always
    # determines the average; coverage separately exposes partial history.
    elapsed = window
    tps_value = (
        round(ctok / elapsed, 3)
        if slots and (not _api_scopes(scopes) or usage_available)
        else None
    )
    ttft_ms_total = sum(cell[0] for cell in ttft_slots.values())
    ttft_samples = int(sum(cell[1] for cell in ttft_slots.values()))
    ttft_series = [
        [ts, round(cell[0] / cell[1], 3), int(cell[1])]
        for ts, cell in sorted(ttft_slots.items()) if cell[1] > 0
    ]
    coverage = min(window, max(0.0, now - min(
        (scope_started.get(s, now) for s in [*scopes, *cache_scopes]), default=now,
    )))
    return {
        "coverage_s": coverage,
        "tps_window": tps_value,
        "ttft_ms": round(ttft_ms_total / ttft_samples, 3) if ttft_samples else None,
        "ttft_samples": ttft_samples,
        "tokens_window": {
            "input": round(ptok), "output": round(ctok), "cached": round(cached)
        },
        "requests_window": reqs,
        "errors_window": errs,
        "cache_rate": round(cache_cached / cache_ptok, 4) if cache_ptok > 0 else None,
        "inflight": inflight if any_inflight else None,
        # Legacy names follow the selected window; detail pages stay unchanged.
        "tps_1s": tps_value,
        "tps_10s": tps_value,
        "tps_60s": tps_value,
        "req_60s": reqs,
        "err_60s": errs,
        "tokens_24h": {"input": ptok, "output": ctok, "cached": cached},
        "requests_24h": reqs,
        "errors_24h": errs,
        "series": {
            "tps": tps, "active": active, "cache": cache, "ttft": ttft_series,
            "tokens_hourly": tokens, "requests_hourly": requests,
        },
        **request_metric_series(scopes, now, window, history),
    }


def _probe_number(value) -> float | None:
    """Accept only finite measurements; a missing field never becomes zero."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def aggregate_probe_metrics(metrics: list[dict]) -> dict:
    """Average child TPS per bucket; weight TTFT by its actual sample count.

    This is deliberately hierarchical: providers consume model aggregates and
    the global view consumes provider aggregates, matching the approved UI.
    """
    tps_slots: dict[float, list[float]] = {}
    ttft_slots: dict[float, list[float]] = {}
    ttft_ms_total = 0.0
    ttft_samples = 0
    for item in metrics:
        series = item.get("series") or {}
        for row in series.get("tps") or ():
            if not isinstance(row, (list, tuple)) or len(row) < 2:
                continue
            ts, value = _probe_number(row[0]), _probe_number(row[1])
            if ts is not None and value is not None:
                tps_slots.setdefault(ts, []).append(value)
        for row in series.get("ttft") or ():
            if not isinstance(row, (list, tuple)) or len(row) < 3:
                continue
            ts, ms, count = (
                _probe_number(row[0]), _probe_number(row[1]), _probe_number(row[2])
            )
            if ts is None or ms is None or count is None or count <= 0:
                continue
            samples = int(count)
            cell = ttft_slots.setdefault(ts, [0.0, 0])
            cell[0] += ms * samples
            cell[1] += samples
            ttft_ms_total += ms * samples
            ttft_samples += samples
    tps_series = [
        [ts, round(sum(values) / len(values), 3)]
        for ts, values in sorted(tps_slots.items())
    ]
    return {
        # The headline is the mean of the same bucket rates shown in the chart.
        "tps_window": (
            round(sum(row[1] for row in tps_series) / len(tps_series), 3)
            if tps_series else None
        ),
        "ttft_ms": round(ttft_ms_total / ttft_samples, 3) if ttft_samples else None,
        "ttft_samples": ttft_samples,
        "series": {
            "tps": tps_series,
            "ttft": [
                [ts, round(cell[0] / cell[1], 3), cell[1]]
                for ts, cell in sorted(ttft_slots.items()) if cell[1] > 0
            ],
        },
    }


def probe_window(samples, now: float, window: float = DEFAULT_WINDOW_S) -> dict:
    """Window valid discrete probe samples without touching business history."""
    if isinstance(samples, dict):
        samples = samples.get(samples.get("model")) or ()
    cut = now - window
    step = chart_bucket_s(window)
    origin = _bucket_origin(now, window, step)
    tps_slots: dict[float, list[float]] = {}
    ttft_slots: dict[float, list[float]] = {}
    for sample in samples or ():
        if not isinstance(sample, dict):
            continue
        ts = _probe_number(sample.get("checked_ts"))
        if ts is None or ts < cut or ts > now:
            continue
        bucket = origin + int((ts - origin) // step) * step
        tps = _probe_number(sample.get("tps"))
        if tps is not None:
            tps_slots.setdefault(bucket, []).append(tps)
        ms = _probe_number(sample.get("ttft_ms"))
        if ms is not None:
            cell = ttft_slots.setdefault(bucket, [0.0, 0])
            cell[0] += ms
            cell[1] += 1
    # Each probe is one endpoint measurement: equal-weight probes in a bucket,
    # and weight TTFT only by valid TTFT samples, never by token volume.
    return aggregate_probe_metrics([{
        "series": {
            "tps": [
                [ts, round(sum(values) / len(values), 3)]
                for ts, values in sorted(tps_slots.items())
            ],
            "ttft": [
                [ts, round(cell[0] / cell[1], 3), cell[1]]
                for ts, cell in sorted(ttft_slots.items()) if cell[1] > 0
            ],
        },
    }])


def poll_usage_events() -> None:
    """Fetch one incremental page and reflect endpoint availability."""
    try:
        payload = _fetch_json(
            f"{ROUTER_BASE}/usage-events?since={_api_usage_cursor}"
        )
    except (urllib.error.URLError, OSError, ValueError):
        payload = None
    with _lock:
        if payload is not None and payload.get("ok"):
            consume_usage_events(payload)
            set_usage_events_available(True)
        else:
            set_usage_events_available(False)


def router_poll_loop() -> None:
    """Poll metrics and incremental final usage without waking browser tabs."""
    url = f"http://127.0.0.1:{ROUTER_PORT}/metrics"
    router_uptime: float | None = None
    baseline_round = True
    while True:
        routing = None
        try:
            metrics = _fetch_json(url)
            routing = metrics.get("routing")
        except (urllib.error.URLError, OSError, ValueError):
            routing = None
        poll_usage_events()
        with _lock:
            now = time.time()
            record_router_sample(routing, now)
            if routing:
                uptime = metrics.get("uptime_s")
                if (
                    router_uptime is not None and uptime is not None
                    and uptime < router_uptime
                ):
                    baseline_round = True
                router_uptime = uptime
                # Playground-level cache source: only the router counts
                # cached prompt tokens for wrapper traffic.
                record_scope_sample("playground", now, {
                    "prompt_tokens": routing.get("prompt_tokens_total"),
                    "completion_tokens": routing.get("completion_tokens_total"),
                    "cached_tokens": routing.get("cached_tokens_total"),
                    "requests": routing.get("routes_total"),
                    "errors": 0,
                }, None, source_uptime=metrics.get("uptime_s"))
                direct = routing.get("direct")
                if direct is not None:
                    record_scope_sample("direct:playground", now, {
                        "prompt_tokens": direct.get("prompt_tokens_total"),
                        "cached_tokens": direct.get("cached_tokens_total"),
                        "requests": direct.get("overflow_routes"),
                    }, None, source_uptime=uptime)
                api_providers = (
                    ("nim", routing.get("nim") or {}),
                    ("opencode-go", routing.get("opencode_go") or {}),
                )
                for provider_id, provider in api_providers:
                    if not provider.get("configured"):
                        continue
                    for model in provider.get("models") or []:
                        model_state = (
                            provider.get("models_state") or {}
                        ).get(model) or {}
                        for label, st in (
                            model_state.get("accounts") or {}
                        ).items():
                            record_traffic(
                                f"{provider_id}|{model}|{label}", now, st,
                                metrics.get("uptime_s"), baseline=baseline_round,
                            )
                baseline_round = False
            else:
                record_scope_sample("playground", now, None, None)
            router_state["routing"] = routing
            router_state["updated"] = now
        time.sleep(POLL_INTERVAL_S)


def control_poll_loop() -> None:
    """Poll the lifecycle controller; observation must not mutate resources."""
    while True:
        now = time.time()
        try:
            payload = _fetch_json(f"{LIFECYCLE_URL}/api/models", timeout=2)
            models = payload.get("models") if isinstance(payload, dict) else []
            models = models if isinstance(models, list) else []
            error = None
        except (urllib.error.URLError, OSError, ValueError) as exc:
            models = []
            error = f"{type(exc).__name__}: {exc}"
        with _lock:
            control_state["ok"] = error is None
            control_state["models"] = models
            control_state["error"] = error
            control_state["updated"] = now
        time.sleep(2)


def race_poll_loop() -> None:
    """Mirror Playground race settings for every tab without mutating them."""
    while True:
        status, result = _router_settings_action(
            None, "/control/playground-race/settings", 2,
        )
        snapshot = (
            result
            if status == 200 and isinstance(result, dict)
            and isinstance(result.get("models"), dict) else None
        )
        error = None if snapshot is not None else (
            (result.get("error") or {}).get("message")
            if isinstance(result, dict)
            and isinstance(result.get("error"), dict)
            else f"router HTTP {status}"
        )
        with _lock:
            race_settings_state["ok"] = snapshot is not None
            race_settings_state["snapshot"] = snapshot
            race_settings_state["error"] = error
            race_settings_state["updated"] = time.time()
        time.sleep(2)


def image_poll_loop() -> None:
    """Poll only passive Images endpoints; /health can wake frozen Chrome pages."""
    while True:
        current = None
        metrics = None
        resources = None
        error = None
        try:
            current = _image_json("/api/state", timeout=2)
            metrics = _image_json("/metrics", timeout=2)
            resources = _image_json("/api/resources", timeout=2)
        except (urllib.error.URLError, OSError, RuntimeError, ValueError) as exc:
            error = f"{type(exc).__name__}: {exc}"
        now = time.time()
        with _lock:
            image_state["ok"] = error is None
            image_state["state"] = current
            image_state["metrics"] = metrics
            image_state["resources"] = resources
            image_state["error"] = error
            image_state["updated"] = now
        time.sleep(IMAGE_POLL_INTERVAL_S)


# -- discovery ----------------------------------------------------------

def parse_env(path: str) -> dict[str, str]:
    out: dict[str, str] = {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            out[key.strip()] = value
    return out


def discover() -> list[dict[str, str]]:
    found: list[dict[str, str]] = []
    try:
        names = sorted(os.listdir(INSTANCES_DIR))
    except OSError:
        return found
    for name in names:
        env_path = os.path.join(INSTANCES_DIR, name, "env")
        if not os.path.isfile(env_path):
            continue
        env = parse_env(env_path)
        if "NIM_PORT" not in env:
            continue
        instance = env.get("NIM_INSTANCE", name)
        model = model_for_instance(instance)
        public_model = env.get("NIM_PUBLIC_MODEL") or (
            model.public_id if model else DEFAULT_MODEL
        )
        found.append(
            {
                "name": instance,
                "dir": name,
                "port": env["NIM_PORT"].strip(),
                "proxy": env.get("NIM_PH_PROXY", "?"),
                "node": env.get("NIM_NODE_LABEL", "?"),
                "label": env.get("NIM_TAB_LABEL", name),
                "model": public_model,
                "freeze_enabled": env.get("NIM_FREEZE_IDLE", "1").lower()
                not in {"0", "false", "no", "off"},
                "cdp_port": env.get("NIM_PH_CHROME_PORT"),
                "chrome_instance": env.get("NIM_CHROME_INSTANCE") or instance,
                "nebula_pause": env.get("NIM_NEBULA_PAUSE", "1").strip().lower()
                not in {"0", "false", "no", "off"},
                "nebula_pause_models": (
                    {item.strip() for item in env.get(
                        "NIM_NEBULA_PAUSE_PAGES", "",
                    ).split(",") if item.strip()} or None
                ),
            }
        )
    return found


# -- polling ------------------------------------------------------------

def _fetch_json(url: str, timeout: float = 2.0) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def egress_monitor_api(kind: str, query: str = "") -> tuple[int, dict]:
    """Read only the isolated monitor; never forward controls or export data."""
    if kind == "state":
        if query:
            return 400, {"ok": False, "error": "state does not accept query parameters"}
        upstream_query = ""
    elif kind == "best":
        values = urllib.parse.parse_qs(query, keep_blank_values=True)
        if not set(values) <= {"count", "profile"}:
            return 400, {"ok": False, "error": "only count and profile are accepted"}
        count = values.get("count", [])
        profile = values.get("profile", ["interactive"])
        if len(count) != 1:
            return 400, {"ok": False, "error": "exactly one count is required"}
        try:
            number = int(count[0])
        except ValueError:
            number = 0
        if not 1 <= number <= 36 or len(profile) != 1 or profile[0] not in {
            "interactive", "throughput", "reliability",
        }:
            return 400, {"ok": False, "error": "invalid count or profile"}
        upstream_query = urllib.parse.urlencode({"count": number, "profile": profile[0]})
    elif kind == "node":
        values = urllib.parse.parse_qs(query, keep_blank_values=True)
        if not set(values) <= {"name", "hours", "tps"}:
            return 400, {"ok": False, "error": "only name, hours and tps are accepted"}
        name = values.get("name", [])
        hours = values.get("hours", [])
        tps = values.get("tps", [])
        if (
            len(name) != 1 or not name[0] or len(name[0]) > 300
            or len(hours) != 1 or hours[0] not in {"1", "2", "6", "12"}
            or len(tps) != 1 or tps[0] not in {"generation", "end_to_end"}
        ):
            return 400, {"ok": False, "error": "invalid node, hours or tps"}
        upstream_query = urllib.parse.urlencode({
            "name": name[0], "hours": hours[0], "tps": tps[0],
        })
    else:
        return 404, {"ok": False, "error": "unknown monitor endpoint"}
    url = f"{EGRESS_MONITOR_URL}/api/{kind}"
    if upstream_query:
        url += "?" + upstream_query
    try:
        with urllib.request.urlopen(url, timeout=3) as response:
            body = json.loads(response.read().decode("utf-8"))
            if not isinstance(body, dict):
                raise ValueError("monitor response must be a JSON object")
            return response.status, body
    except urllib.error.HTTPError as exc:
        return 502, {"ok": False, "error": f"monitor upstream HTTP {exc.code}"}
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        return 503, {
            "ok": False,
            "error": f"线路检测服务不可用：{type(exc).__name__}",
        }


def egress_monitor_export() -> tuple[int, bytes, str]:
    """Read sanitized raw measurements only when the user explicitly exports."""
    try:
        with urllib.request.urlopen(
            f"{EGRESS_MONITOR_URL}/api/export.jsonl", timeout=30,
        ) as response:
            return response.status, response.read(), "application/x-ndjson; charset=utf-8"
    except urllib.error.HTTPError as exc:
        return 502, json.dumps({"ok": False, "error": f"monitor upstream HTTP {exc.code}"}).encode(), "application/json; charset=utf-8"
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return 503, json.dumps({
            "ok": False, "error": f"线路检测服务不可用：{type(exc).__name__}",
        }, ensure_ascii=False).encode(), "application/json; charset=utf-8"


def poll_loop(cfg: dict[str, str]) -> None:
    name = cfg["name"]
    base = f"http://127.0.0.1:{cfg['port']}"
    while name in state:
        metrics = None
        health = None
        error = None
        try:
            metrics = _fetch_json(f"{base}/metrics")
            health = _fetch_json(f"{base}/health")
        except (urllib.error.URLError, OSError, ValueError) as exc:
            error = f"{type(exc).__name__}: {exc}"
        now = time.time()
        scope = f"playground|{cfg['model']}|{name}"
        _poll_request_metric_events(name, int(cfg["port"]), scope, now)
        with _lock:
            entry = state.get(name)
            if entry is None:
                return
            entry["up"] = (
                error is None
                and bool(metrics and metrics.get("ok"))
                and bool(health and health.get("ok"))
            )
            entry["error"] = error
            entry["updated"] = now
            if health:
                entry["health"] = health
            if metrics and metrics.get("ok"):
                entry["metrics"] = metrics
                entry["last_success"] = now
                direct = metrics.get("direct", metrics)
                wins = direct.get("windows") or {}
                entry["history"].append(
                    [
                        now,
                        float(wins.get("tps_1s") or 0.0),
                        float(wins.get("tps_10s") or 0.0),
                        float(wins.get("tps_60s") or 0.0),
                        int(direct.get("active_streams") or 0),
                    ]
                )
                record_traffic(scope, now, metrics, metrics.get("uptime_s"), wrapper=True)
        time.sleep(POLL_INTERVAL_S)


def ensure_poller(cfg: dict[str, str]) -> None:
    name = cfg["name"]
    with _lock:
        entry = state.get(name)
        if entry is not None:
            entry["config"] = cfg
        if name in _pollers and _pollers[name].is_alive():
            return
        if entry is None:
            entry = {
                "config": cfg,
                "metrics": None,
                "health": None,
                "history": deque(maxlen=HISTORY_LEN),
                "up": False,
                "error": "waiting for first poll",
                "updated": 0.0,
                "last_success": 0.0,
            }
            state[name] = entry
    thread = threading.Thread(target=poll_loop, args=(cfg,), daemon=True)
    _pollers[name] = thread
    thread.start()


def rescan_loop() -> None:
    while True:
        for cfg in discover():
            ensure_poller(cfg)
        time.sleep(RESCAN_INTERVAL_S)


# -- Playground Nebula health (read-only; no model probes) ----------------

def nebula_enabled(cfg: dict, public_model: str) -> bool:
    if not cfg.get("nebula_pause", True):
        return False
    selected = cfg.get("nebula_pause_models")
    return selected is None or public_model in selected


def classify_nebula(state: dict | None) -> dict:
    """Classify evidence only; never install, pause, resume or reload."""
    if not isinstance(state, dict):
        return {"status": "unverified", "reason": "控制器状态不可读"}
    if state.get("chunkEvidence"):
        return {
            "status": "unknown_chunk",
            "reason": f"站点更新，优化未生效：{state['chunkEvidence']}",
            "chunk": state["chunkEvidence"],
        }
    if not state.get("installed"):
        if state.get("error"):
            return {"status": "unverified", "reason": state["error"]}
        return {"status": "missing", "reason": "控制器丢失或旧页面未安装"}
    if state.get("paused") is not True:
        return {"status": "resumed", "reason": "控制器意外恢复，Nebula 正在运行"}
    callbacks = state.get("nebulaCallbacks")
    if callbacks:
        return {"status": "callbacks", "reason": f"Nebula 回调为 {callbacks}"}
    if not state.get("nebulaRequests"):
        return {"status": "unverified", "reason": "尚未观测到精确 Nebula 请求"}
    return {
        "status": "ok", "reason": "Nebula 回调为 0",
        "chunk": state.get("chunkSource"),
    }


class NebulaPageCDP:
    """One bounded read-only page connection; never a browser-level session."""

    def __init__(self, ws_url: str, *, deadline: float | None = None) -> None:
        self.deadline = (
            time.monotonic() + NEBULA_CHECK_TIMEOUT_S + 3
            if deadline is None else deadline
        )
        remaining = max(0.001, self.deadline - time.monotonic())
        self.ws = websocket.create_connection(
            ws_url, timeout=min(NEBULA_CHECK_TIMEOUT_S, remaining),
            suppress_origin=True,
        )
        self.ids = itertools.count(1)
        self.scripts: dict[str, str] = {}

    def call(self, method: str, params: dict | None = None) -> dict:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Nebula page read exceeded its total deadline")
        self.ws.sock.settimeout(min(1, remaining))
        request_id = next(self.ids)
        self.ws.send(json.dumps({"id": request_id, "method": method,
                                 "params": params or {}}))
        while True:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Nebula page read exceeded its total deadline")
            self.ws.sock.settimeout(min(1, remaining))
            message = json.loads(self.ws.recv())
            if message.get("method") == "Debugger.scriptParsed":
                script = message.get("params") or {}
                self.scripts[str(script.get("scriptId"))] = script.get("url") or ""
            if message.get("id") != request_id:
                continue
            if "error" in message:
                raise RuntimeError(str(message["error"])[:200])
            result = message.get("result") or {}
            if result.get("exceptionDetails"):
                raise RuntimeError("页面只读表达式无法执行")
            return result

    def evaluate(self, expression: str, *, by_value: bool = True) -> dict:
        return (self.call("Runtime.evaluate", {
            "expression": expression, "awaitPromise": False,
            "returnByValue": by_value, "userGesture": False,
        }).get("result") or {})

    def chunk_evidence(self) -> str | None:
        """Resolve the mounted Nebula component's script URL, not its source.

        Debugger.enable only emits metadata here; no breakpoints, code
        injection, script source, callback scheduling or DOM mutation.
        """
        self.call("Debugger.enable", {"maxScriptsCacheSize": 1000})
        element = self.evaluate(
            'document.querySelector(\'[data-testid="nv-nebula"]\')',
            by_value=False,
        )
        if not element.get("objectId"):
            return None
        props = self.call("Runtime.getProperties", {
            "objectId": element["objectId"], "ownProperties": True,
        }).get("result") or []
        fiber = next((item.get("value") for item in props
                      if item.get("name", "").startswith("__reactFiber")), None)
        for _ in range(12):
            if not fiber or fiber.get("type") != "object":
                return None
            props = self.call("Runtime.getProperties", {
                "objectId": fiber["objectId"], "ownProperties": True,
            }).get("result") or []
            values = {item.get("name"): item.get("value") for item in props}
            component = values.get("type") or {}
            if component.get("type") == "function":
                internal = self.call("Runtime.getProperties", {
                    "objectId": component["objectId"], "ownProperties": False,
                }).get("internalProperties") or []
                location = next((item["value"].get("value") for item in internal
                                 if item.get("name") == "[[FunctionLocation]]"), None)
                if not location:
                    return None
                url = self.scripts.get(str(location.get("scriptId")), "")
                chunk = next((part for part in url.split("/")
                              if part.endswith(".js")), "")
                if chunk and not any(url.endswith(name) for name in NEBULA_KNOWN_CHUNKS):
                    return f"chunks/{chunk}"
                return None
            fiber = values.get("return")
        return None

    def close(self) -> None:
        try:
            self.ws.close()
        except OSError:
            pass


def read_nebula_state(
    cfg: dict, model: str, *, deadline: float | None = None,
) -> dict:
    """Read on the caller's bounded poller thread, never re-queue to its pool."""
    return _read_nebula_state(cfg, model, deadline=deadline)


def _read_nebula_state(
    cfg: dict, model: str, *, deadline: float | None = None,
) -> dict:
    """Read a page on the poller thread with a bounded total wait.

    Each socket operation has a timeout; this deadline prevents many page
    reads from exceeding one poll interval. ``read_nebula_state`` must never
    submit this function back to the same pool that is waiting for it.

    This never shares or replaces the wrapper's browser-level CDP connection.
    No call installs code, schedules a frame or sends a model request.
    """
    if deadline is None:
        deadline = time.monotonic() + NEBULA_CHECK_TIMEOUT_S + 3
    public_model = model_by_public_id(model)
    if public_model is None:
        raise ValueError(f"Unknown Playground model: {model}")
    port = _nebula_cdp_ports.get(cfg.get("chrome_instance") or cfg["name"])
    if port is None:
        raise ValueError("共享 Chrome 的 CDP 端口尚未发现")
    remaining = max(0.001, deadline - time.monotonic())
    targets = _fetch_json(
        f"http://127.0.0.1:{port}/json/list", timeout=min(2.0, remaining),
    )
    page = next((target for target in targets
                 if target.get("type") == "page"
                 and public_model.page_url_substr in (target.get("url") or "")), None)
    if page is None:
        return {"installed": False, "error": "目标 Playground 页面不存在"}
    ws_url = page.get("webSocketDebuggerUrl")
    if not ws_url:
        raise ValueError("Playground 页面没有 CDP 地址")
    cdp = NebulaPageCDP(ws_url, deadline=deadline)
    try:
        state = cdp.evaluate(NEBULA_RAF_STATE_JS).get("value")
        result = state if isinstance(state, dict) else {"installed": False}
        try:
            chunk = cdp.chunk_evidence()
        except (OSError, RuntimeError, ValueError):
            chunk = None
        if chunk:
            result["chunkEvidence"] = chunk
        return result
    finally:
        try:
            cdp.close()
        except OSError:
            pass


def check_nebula(
    cfg: dict, health: dict | None, *, deadline: float | None = None,
) -> dict:
    """Update one node's cached health without changing the page or wrapper."""
    key = (cfg["name"], cfg.get("model") or DEFAULT_MODEL)
    now = time.time()
    previous = dict(nebula_state.get(key) or {})
    frozen = (health or {}).get("idle_freezer", {}).get("state") == "frozen"
    if not nebula_enabled(cfg, key[1]):
        result = {"status": "disabled", "reason": "节点已明确关闭 Nebula 暂停"}
    elif frozen:
        result = {**previous, "frozen": True}
        if previous.get("status") in {"ok", "missing", "unknown_chunk",
                                      "resumed", "callbacks"}:
            result["reason"] = previous["reason"].removeprefix("冻结前最后验证：")
        else:
            result.update(status="unverified", reason="页面冻结，尚无有效验证")
    else:
        verified = {
            key: previous[key]
            for key in ("status", "reason", "chunk", "verified_ts")
            if key in previous
        } if previous.get("status") in {
            "ok", "missing", "unknown_chunk", "resumed", "callbacks",
        } else None
        if verified is not None:
            verified["reason"] = previous.get(
                "verified_reason", verified["reason"],
            )
            evidence_ts = float(
                verified.get("verified_ts")
                or previous.get("observed_ts") or 0,
            )
            if now - evidence_ts > NEBULA_VERIFIED_MAX_AGE_S:
                verified = None
        try:
            result = classify_nebula(read_nebula_state(
                cfg, key[1], deadline=deadline,
            ))
            result["observed_ts"] = now
            if result["status"] == "ok":
                result["verified_ts"] = now
        except Exception as exc:  # one CDP failure never blocks other nodes
            if verified is not None:
                result = {
                    **verified,
                    "verified_reason": verified["reason"],
                    "reason": (
                        f"{verified['reason']}（本轮只读检测失败："
                        f"{type(exc).__name__}，保留上次结果）"
                    ),
                }
            else:
                result = {
                    "status": "unverified",
                    "reason": (
                        f"上次有效证据已过期；本轮只读检测失败：{type(exc).__name__}"
                    ),
                }
        result["frozen"] = False
    result.update(checked_ts=now, frozen=frozen)
    nebula_state[key] = result
    return result


def nebula_poll_once() -> None:
    """Run one bounded polling cycle without re-queueing worker jobs."""
    deadline = time.monotonic() + NEBULA_POLL_INTERVAL_S
    configs = discover()
    _nebula_cdp_ports.clear()
    for cfg in configs:
        if cfg.get("cdp_port"):
            _nebula_cdp_ports[cfg["name"]] = int(cfg["cdp_port"])
    checks = []
    for cfg in configs:
        name = cfg["name"]
        with _lock:
            entry = state.get(name)
            health = (entry or {}).get("health")
            control = {
                str(model.get("id")): model
                for model in control_state.get("models") or []
                if isinstance(model, dict) and model.get("id")
            }
        model = control.get(cfg["model"]) or {}
        if model and model.get("enabled") is False:
            nebula_state[(name, cfg["model"])] = {
                "status": "disabled", "reason": "模型已停用，未执行检测",
                "checked_ts": time.time(), "frozen": False,
            }
        else:
            checks.append((cfg, health))
    def run_check(item):
        try:
            check_nebula(*item, deadline=deadline)
        except Exception as exc:  # a failed node must not kill the cycle
            cfg = item[0]
            nebula_state[(cfg["name"], cfg.get("model") or DEFAULT_MODEL)] = {
                "status": "unverified",
                "reason": f"本轮检测异常：{type(exc).__name__}",
                "checked_ts": time.time(), "frozen": False,
            }

    list(_nebula_executor.map(run_check, checks))


def nebula_poll_loop() -> None:
    """Low-frequency checks; stats requests only read this cached snapshot."""
    while True:
        started = time.monotonic()
        nebula_poll_once()
        time.sleep(max(0, NEBULA_POLL_INTERVAL_S - (time.monotonic() - started)))


# -- reporting ----------------------------------------------------------

def _instance_snapshot(name: str, entry: dict, now: float) -> dict:
    """Copy one instance's state while the collection lock is held."""
    return {
        "name": name,
        "config": dict(entry["config"]),
        "up": entry["up"],
        "error": entry["error"],
        "age_s": round(now - entry["updated"], 1) if entry["updated"] else None,
        "last_success_age_s": (
            round(now - entry["last_success"], 1)
            if entry["last_success"]
            else None
        ),
        "metrics": entry["metrics"],
        "health": entry["health"],
        "history": list(entry["history"]),
    }


def api_instance(name: str) -> dict:
    """Detailed snapshot of one instance (no extra wrapper traffic)."""
    with _lock:
        entry = state.get(name)
        if entry is None:
            return {"ok": False, "error": "unknown instance"}
        return {
            "ok": True,
            "now": time.time(),
            "instance": _instance_snapshot(name, entry, time.time()),
        }


def global_tps_history(instances: list[dict], now: float) -> list[list[float]]:
    """Sum TPS 10s across nodes, aligning their independently polled clocks.

    A missing node sample means no data at that instant, not zero throughput.
    Only sum nodes with a sample at most two seconds older than the newest one.
    """
    points = sorted(
        (float(row[0]), float(row[2]))
        for inst in instances
        for row in inst["history"]
        if now - float(row[0]) <= HISTORY_LEN
    )
    timeline: list[list[float]] = []
    latest_by_node: dict[str, tuple[float, float]] = {}
    positions = {inst["config"]["name"]: 0 for inst in instances}
    for ts in sorted({ts for ts, _ in points}):
        for inst in instances:
            history = inst["history"]
            index = positions[inst["name"]]
            while index < len(history) and float(history[index][0]) <= ts:
                latest_by_node[inst["name"]] = (
                    float(history[index][0]), float(history[index][2])
                )
                index += 1
            positions[inst["name"]] = index
        total = sum(
            value for sample_ts, value in latest_by_node.values()
            if ts - sample_ts <= POLL_INTERVAL_S * 2
        )
        timeline.append([ts, round(total, 3)])
    return timeline


def direct_history(history, *, split=False):
    """Use the same window functions for the aggregate, including P90 and TPS.

    Older sources without a direct series predate the split. Replace each
    upgraded source as a unit, even when no direct events have arrived yet.
    """
    direct = list(history)
    for index in (0, 1, 2, 5, 6, 9, 10):
        rows = history[index]
        direct[index] = {
            scope.removeprefix("direct:"): values
            for scope, values in rows.items()
            if scope.startswith("direct:") or "direct:" + scope not in history[2]
        }
    for index in (7, 11):
        direct[index] = tuple(e for e in history[index] if not e.get("proxied"))
    if split:
        # Old wrapper events have no origin marker, including those retained
        # across an upgrade. Never infer direct traffic from those samples.
        direct[11] = tuple(e for e in direct[11] if e.get("proxied") is False)
    return tuple(direct)


def api_stats(window: int = DEFAULT_WINDOW_S) -> dict:
    now = time.time()
    window = window if window in WINDOW_OPTIONS else DEFAULT_WINDOW_S
    with _lock:
        prune_usage_events(now)
        instances = [
            _instance_snapshot(name, entry, now)
            for name, entry in sorted(state.items())
        ]
        routing = router_state.get("routing")
        control = {
            "ok": control_state["ok"],
            "error": control_state["error"],
            "models": list(control_state["models"]),
        }
        race_settings = {
            "ok": race_settings_state["ok"],
            "error": race_settings_state["error"],
            "snapshot": race_settings_state["snapshot"],
            "updated": race_settings_state["updated"],
        }
        images = {
            "ok": image_state["ok"],
            "error": image_state["error"],
            "updated": image_state["updated"],
            "age_s": (
                round(now - image_state["updated"], 1)
                if image_state["updated"] else None
            ),
            "state": image_state["state"],
            "metrics": image_state["metrics"],
            "resources": image_state["resources"],
        }
        # Pollers use the same lock: take one coherent, shallow history snapshot.
        history = (
            {scope: tuple(rows) for scope, rows in _scope_rows.items()},
            {scope: tuple(rows) for scope, rows in _scope_minutes.items()},
            dict(_scope_started), tuple(router_history), tuple(router_minutes),
            {
                scope: tuple(rows)
                for scope, rows in _scope_ttft_rows.items()
            },
            {
                scope: tuple(rows)
                for scope, rows in _scope_ttft_minutes.items()
            },
            tuple(_api_usage_events),
            _api_usage_available,
            {scope: tuple(rows) for scope, rows in _scope_request_rows.items()},
            {scope: tuple(rows) for scope, rows in _scope_request_minutes.items()},
            tuple(_request_metric_events), set(_request_metric_event_scopes),
        )
        # Probe and usage events are independent samples, not counter rows.
        # Legacy history indices 0..6 stay stable; index 7 is raw API usage,
        # index 8 records whether the endpoint handshake has succeeded.
        probe_history = {
            model: tuple(samples)
            for model, samples in ((routing or {}).get("probe_history") or {}).items()
            if isinstance(samples, (list, tuple))
        }
    total_tps_10s = 0.0
    total_tps_60s = 0.0
    total_active = 0
    split = "direct" in (routing or {}) or "direct:playground" in history[2]
    unclassified = {
        inst["name"] for inst in instances
        if split and inst["metrics"] and "direct" not in inst["metrics"]
    }
    classified = [inst for inst in instances if inst["name"] not in unclassified]
    for inst in classified:
        raw = inst["metrics"] or {}
        direct = raw.get("direct", raw)
        wins = direct.get("windows") or {}
        total_tps_10s += float(wins.get("tps_10s") or 0.0)
        total_tps_60s += float(wins.get("tps_60s") or 0.0)
        total_active += int(direct.get("active_streams") or 0)

    # Cache identical scope groups (Playground model/provider share one).
    (
        scope_rows, scope_minutes, scope_started, overflow_history,
        overflow_minutes, _ttft_history, _ttft_minute_history, _usage_events,
        _usage_available, _request_history, _request_minute_history,
        _request_event_history, _request_event_scopes,
    ) = history
    payload_cache: dict[tuple, dict] = {}

    def payload(scopes: list[str], cache_from: list[str] | None = None) -> dict:
        key = (tuple(scopes), tuple(cache_from or scopes))
        if key not in payload_cache:
            metrics = scope_window(
                scopes, now, window, cache_from=cache_from, history=history,
            )
            payload_cache[key] = {"metrics": metrics, "series": metrics["series"]}
        return payload_cache[key]

    # -- hierarchy: provider → model → account / node --------------------
    nim_state = (routing or {}).get("nim") or {}
    go_state = (routing or {}).get("opencode_go") or {}
    models_state = nim_state.get("models_state") or {}
    probes = (routing or {}).get("probes") or {}

    def model_probe(model: str) -> dict:
        return probes.get(model) or {
            "status": "unknown",
            "target": "–",
            "tps": None,
            "ttft_ms": None,
            "checked_age_s": None,
            "error": None,
        }

    def model_probe_metrics(model: str) -> dict:
        return probe_window(probe_history.get(model) or (), now, window)

    nim_models: list[dict] = []
    nim_scopes: list[str] = []
    nim_labels = nim_state.get("labels") or {}
    for model in nim_state.get("models") or sorted(models_state):
        accounts_state = (models_state.get(model) or {}).get("accounts") or {}
        leaves = []
        model_scopes = []
        # Model-level health rollup: how many accounts are cooling, and is
        # the whole pool exhausted (every account unavailable for auto-route)?
        total_accounts = 0
        cooling_accounts = 0
        for label, st in accounts_state.items():
            scope = f"nim|{model}|{label}"
            model_scopes.append(scope)
            nim_scopes.append(scope)
            total_accounts += 1
            if st.get("rate_limit_state", "available") != "available":
                cooling_accounts += 1
            leaves.append({
                "id": label,
                "kind": "account",
                "scope": scope,
                "state": {
                    "inflight": int(st.get("inflight") or 0),
                    "routes_total": st.get("routes_total"),
                    "sticky_routes": st.get("sticky_routes"),
                    "last_error": st.get("last_error"),
                    "last_error_age_s": st.get("last_error_age_s"),
                    "rate_limit_state": st.get("rate_limit_state", "available"),
                    "rate_limited_since_ts": st.get("rate_limited_since_ts"),
                    "rate_limit_age_s": st.get("rate_limit_age_s"),
                    "consecutive_rate_limits": st.get(
                        "consecutive_rate_limits", 0
                    ),
                    "last_rate_limit_ts": st.get("last_rate_limit_ts"),
                    "next_recovery_probe_ts": st.get("next_recovery_probe_ts"),
                    "next_recovery_probe_in_s": st.get(
                        "next_recovery_probe_in_s"
                    ),
                    "last_recovery_probe_ts": st.get("last_recovery_probe_ts"),
                    "last_recovery_probe_status": st.get(
                        "last_recovery_probe_status"
                    ),
                    "last_success_ts": st.get("last_success_ts"),
                    "last_success_age_s": st.get("last_success_age_s"),
                },
                **payload([scope]),
            })
        # next recovery = soonest probe across cooling accounts only;
        # available accounts have no pending probe and must not skew it.
        next_probe = min(
            (
                a.get("next_recovery_probe_in_s")
                for a in accounts_state.values()
                if a.get("rate_limit_state", "available") != "available"
                and a.get("next_recovery_probe_in_s") is not None
            ),
            default=None,
        )
        probe = model_probe(model)
        # A model is only "all available" when no account is cooling AND the
        # latest model probe is not reporting an upstream/auth failure.
        probe_status = probe.get("status") or "unknown"
        health = {
            "total_accounts": total_accounts,
            "cooling_accounts": cooling_accounts,
            "pool_exhausted": total_accounts > 0
            and cooling_accounts == total_accounts,
            "next_recovery_in_s": next_probe,
            "probe_status": probe_status,
            "probe_error": probe.get("error"),
        }
        nim_models.append({
            "id": model,
            "label": nim_labels.get(
                model, NIM_MODEL_LABELS.get(model, model)
            ),
            "scope": f"nim|{model}",
            "probe": model_probe(model),
            "probe_metrics": model_probe_metrics(model),
            "health": health,
            **payload(model_scopes),
            "leaves": leaves,
        })
    nim_metrics = payload(nim_scopes)["metrics"]
    nim_metrics["routes_total"] = nim_state.get("routes_total")
    nim_metrics["sticky_routes"] = nim_state.get("sticky_routes")

    go_models: list[dict] = []
    go_scopes: list[str] = []
    go_models_state = go_state.get("models_state") or {}
    for model in go_state.get("models") or sorted(go_models_state):
        accounts_state = (
            go_models_state.get(model) or {}
        ).get("accounts") or {}
        leaves = []
        model_scopes = []
        for label, st in accounts_state.items():
            scope = f"opencode-go|{model}|{label}"
            model_scopes.append(scope)
            go_scopes.append(scope)
            leaves.append({
                "id": label,
                "kind": "account",
                "scope": scope,
                "state": {
                    "inflight": int(st.get("inflight") or 0),
                    "routes_total": st.get("routes_total"),
                    "sticky_routes": st.get("sticky_routes"),
                    "last_error": st.get("last_error"),
                    "last_error_age_s": st.get("last_error_age_s"),
                },
                **payload([scope]),
            })
        go_models.append({
            "id": model,
            "label": (go_state.get("labels") or {}).get(
                model, OPENCODE_GO_MODEL_LABELS.get(model, model)
            ),
            "scope": f"opencode-go|{model}",
            "account_kind": "credential",
            "probe": model_probe(model),
            "probe_metrics": model_probe_metrics(model),
            **payload(model_scopes),
            "leaves": leaves,
        })
    go_metrics = payload(go_scopes)["metrics"]
    go_metrics["routes_total"] = go_state.get("routes_total")
    go_metrics["sticky_routes"] = go_state.get("sticky_routes")
    api_scopes = nim_scopes + go_scopes

    pg_scopes: list[str] = []
    pg_groups: dict[str, list[dict]] = {}
    control_models = {
        str(model.get("id")): model
        for model in control.get("models") or []
        if isinstance(model, dict) and model.get("id")
    }
    probe_inflight = (
        routing.get("probe_inflight") if isinstance(routing, dict) else None
    ) or {}
    for inst in instances:
        m = inst["metrics"] or {}
        health = inst["health"] or {}
        # Local admission state published by the wrapper (slots + waiters).
        queue = health.get("queue") or {}
        model = inst["config"].get("model", DEFAULT_MODEL)
        scope = f"playground|{model}|{inst['name']}"
        pg_scopes.append(scope)
        pg_groups.setdefault(model, []).append({
            "id": inst["name"],
            "kind": "node",
            "scope": scope,
            "up": inst["up"],
            "config": {
                "node": inst["config"].get("node"),
                "port": inst["config"].get("port"),
                "proxy": inst["config"].get("proxy"),
                "model": model,
                "freeze_enabled": bool(
                    inst["config"].get("freeze_enabled", False)
                ),
            },
            "idle_freezer": health.get("idle_freezer"),
            "nebula": dict(nebula_state.get((inst["name"], model)) or {
                "status": "unverified", "reason": "等待首轮只读检测",
            }),
            "windows": m.get("windows") or {},
            "active_cap": int(queue.get("max_concurrency") or 2),
            "queue": queue or None,
            "probe_inflight": int(probe_inflight.get(inst["name"], 0) or 0),
            "history": inst["history"],
            **payload([scope]),
            "last_error": m.get("last_error"),
            "last_error_age_s": m.get("last_error_age_s"),
            "error": inst["error"],
        })
    # A managed model keeps its card while disabled or preparing even though
    # no wrapper instance exists yet.
    for public_id in control_models:
        pg_groups.setdefault(public_id, [])
    # Playground cache rate: only the router counts cached prompt tokens.
    pg_metrics = payload(pg_scopes, ["playground"])["metrics"]
    overflow_series = _overflow_series(now, window, history)
    pg_metrics["overflow_routes"] = sum(value for _, value in overflow_series)
    pg_metrics["series"]["overflow"] = overflow_series

    # Global cache mixes the router's Playground counters with the API
    # providers' own cached tokens (node rows carry cached_tokens = 0, so
    # they must stay out of the denominator).
    global_cache_from = api_scopes + ["playground"]
    direct_pg = [s for s in pg_scopes if not split or "direct:" + s in scope_started]
    global_scopes = direct_pg + api_scopes
    overview = direct_history(history, split=split)
    _usage_events = overview[7]

    def direct_window(scopes, cache_from=None):
        return scope_window(scopes, now, window, cache_from=cache_from, history=overview)

    global_metrics = direct_window(global_scopes, global_cache_from)
    direct_providers = {
        "nim": direct_window(nim_scopes),
        "opencode-go": direct_window(go_scopes),
        "playground": direct_window(direct_pg, ["playground"]),
    }
    total_tps_10s += _usage_window(api_scopes, now - 10, now, _usage_events) / 10
    total_tps_60s += _usage_window(api_scopes, now - 60, now, _usage_events) / 60
    coverage_scopes = [
        scope for scope in [*global_scopes, *global_cache_from]
        if scope in scope_started
    ] or list(scope_started)
    global_metrics["coverage_s"] = min(window, max(0.0, now - min(
        (scope_started[scope] for scope in coverage_scopes), default=now,
    )))
    if "direct:playground" in scope_rows:
        # Router direct cache samples carry the direct overflow counter.
        slots = _scope_buckets(["playground"], now, window, overview[0], overview[1])
        overflow_series = [[ts, cell["sums"][3]] for ts, cell in sorted(slots.items())]
    for summary in (global_metrics, direct_providers["playground"]):
        summary["overflow_routes"] = sum(value for _, value in overflow_series)
        summary["series"]["overflow"] = overflow_series

    providers: list[dict] = []
    if nim_state.get("configured"):
        providers.append({
            "id": "nim",
            "label": "NIM API",
            "configured": True,
            "accounts": nim_state.get("accounts") or 0,
            "metrics": nim_metrics,
            "probe_metrics": aggregate_probe_metrics([
                model["probe_metrics"] for model in nim_models
            ]),
            "models": nim_models,
        })
    if go_state.get("configured"):
        providers.append({
            "id": "opencode-go",
            "label": "OpenCode Go",
            "configured": True,
            "accounts": go_state.get("accounts") or 0,
            "account_kind": "credential",
            "metrics": go_metrics,
            "probe_metrics": aggregate_probe_metrics([
                model["probe_metrics"] for model in go_models
            ]),
            "models": go_models,
        })
    pg_models = []
    for model, leaves in sorted(pg_groups.items()):
        scopes = [leaf["scope"] for leaf in leaves]
        control_model = control_models.get(model)
        pg_models.append({
            "id": model,
            "label": (
                control_model.get("label")
                if control_model else PLAYGROUND_MODEL_LABELS.get(model, model)
            ),
            "scope": f"playground|{model}",
            "probe": model_probe(model),
            "probe_metrics": model_probe_metrics(model),
            **payload(scopes, ["playground"]),
            "leaves": leaves,
            "control": control_model,
        })
    providers.append({
        "id": "playground",
        "label": "Playground",
        "metrics": pg_metrics,
        "probe_metrics": aggregate_probe_metrics([
            model["probe_metrics"] for model in pg_models
        ]),
        "models": pg_models,
    })
    for provider in providers:
        provider["direct_metrics"] = direct_providers[provider["id"]]
    global_probe_metrics = aggregate_probe_metrics([
        provider["probe_metrics"] for provider in providers
    ])
    smoke_model_ids = [
        model["id"] for provider in providers for model in provider["models"]
    ]

    result = {
        "ok": True,
        "now": now,
        "window": {
            "seconds": int(window), "label": WINDOW_OPTIONS[window],
            "bucket_s": int(chart_bucket_s(window)),
            "coverage_s": global_metrics["coverage_s"],
            "unclassified_nodes": len(unclassified),
        },
        "totals": {
            "tps_10s": round(total_tps_10s, 3),
            "tps_60s": round(total_tps_60s, 3),
            "active_streams": total_active,
            "instances": len(instances),
            "instances_up": sum(1 for i in instances if i["up"]),
            "api_accounts": (
                (nim_state.get("accounts") or 0)
                + (go_state.get("accounts") or 0)
            ),
        },
        "instances": instances,
        "global_tps_history": global_tps_history(classified, now),
        "router": routing,
        "control": control,
        "race_settings": race_settings,
        "smoke": smoke_manager.dashboard_snapshot(smoke_model_ids),
        "usage_events": usage_event_health(),
        "images": images,
        # Keep legacy live views bounded; window trends use the compact series.
        "router_history": list(overflow_history)[-HISTORY_LEN:],
        "metrics": global_metrics,
        "probe_metrics": global_probe_metrics,
        "providers": providers,
    }
    return result


_stats_cache_lock = threading.Lock()
_stats_cache: dict[int, tuple[float, bytes]] = {}
_stats_building: dict[int, float] = {}


def compact_stats(result: dict) -> dict:
    """Remove fields redundant with provider metrics for the web UI."""
    providers = []
    for provider in result["providers"]:
        provider = dict(provider)
        models = []
        for model in provider["models"]:
            model = dict(model)
            model.pop("series", None)
            leaves = []
            for leaf in model["leaves"]:
                leaf = dict(leaf)
                leaf.pop("series", None)
                leaf.pop("history", None)
                leaf.pop("windows", None)
                leaves.append(leaf)
            model["leaves"] = leaves
            models.append(model)
        provider["models"] = models
        providers.append(provider)
    router = dict(result.get("router") or {})
    router.pop("probe_history", None)
    return {
        **result,
        "providers": providers,
        "router": router,
        # These legacy fields duplicate the provider tree used by this page.
        "instances": [],
        "global_tps_history": [],
        "router_history": [],
    }


def stats_json(window: int) -> bytes:
    """Share one build among concurrent clients; serve stale data during rebuild."""
    window = window if window in WINDOW_OPTIONS else DEFAULT_WINDOW_S
    while True:
        now = time.monotonic()
        with _stats_cache_lock:
            cached = _stats_cache.get(window)
            if cached is not None and now - cached[0] < STATS_CACHE_TTL_S:
                return cached[1]
            started = _stats_building.get(window)
            if started is None:
                _stats_building[window] = time.monotonic()
                break
            if cached is not None:
                return cached[1]
        # Wait for the single in-flight build; no stampede on the first request.
        time.sleep(0.01)
    try:
        result = compact_stats(api_stats(window))
        body = json.dumps(result, separators=(",", ":")).encode("utf-8")
        with _stats_cache_lock:
            _stats_cache[window] = (time.monotonic(), body)
        return body
    finally:
        with _stats_cache_lock:
            _stats_building.pop(window, None)


PAGE = """
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NIM / OpenCode Go — live TPS</title>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  [hidden] { display: none !important; }
  body { margin: 0; background: #0d1117; color: #c9d1d9;
         font: 16px/1.6 -apple-system, "Segoe UI", "Noto Sans CJK SC", sans-serif; }
  .dashboard-shell { display: grid; grid-template-columns: 220px minmax(0, 1fr); min-height: 100vh; }
  .dashboard-shell.nav-collapsed { grid-template-columns: 64px minmax(0, 1fr); }
  .dashboard-content { min-width: 0; }
  .sidebar { position: sticky; top: 0; z-index: 20; height: 100vh; padding: 18px 10px;
             background: #10161f; border-right: 1px solid #30363d; overflow: hidden auto; }
  .sidebar-brand { display: flex; align-items: center; justify-content: space-between;
                   gap: 6px; min-height: 38px; margin: 0 2px 20px; }
  .sidebar-title { color: #e6edf3; font-size: 15px; font-weight: 600; white-space: nowrap; }
  .sidebar-toggle { flex: 0 0 32px; width: 32px; height: 32px; padding: 0; border: 1px solid #30363d;
                    border-radius: 6px; background: #161b22; color: #79c0ff; cursor: pointer;
                    font-size: 20px; line-height: 1; }
  .sidebar-toggle:hover, .nav-link:hover { border-color: #58a6ff; color: #58a6ff; }
  .nav-link { display: flex; align-items: center; gap: 10px; min-height: 40px; margin: 3px 0;
              padding: 7px 9px; border: 1px solid transparent; border-radius: 6px;
              color: #c9d1d9; text-decoration: none; font-size: 13px; white-space: nowrap; }
  .nav-link:hover { background: #161b22; }
  .nav-link:focus-visible, .sidebar-toggle:focus-visible { outline: 2px solid #58a6ff; outline-offset: 2px; }
  .nav-icon { display: inline-flex; flex: 0 0 24px; width: 24px; height: 24px; align-items: center;
              justify-content: center; border-radius: 5px; background: #161b22; color: #79c0ff;
              font-size: 12px; font-weight: 600; }
  .nav-section-label { display: block; margin: 20px 10px 6px; color: #8b949e; font-size: 11px;
                       text-transform: uppercase; letter-spacing: .08em; white-space: nowrap; }
  .model-nav { margin-left: 21px; padding-left: 9px; border-left: 1px solid #30363d; }
  .model-nav .nav-link { color: #8b949e; }
  .sidebar-footer { margin: 24px 10px 0; color: #8b949e; font-size: 11px; white-space: nowrap; }
  .nav-collapsed .sidebar-title, .nav-collapsed .nav-label,
  .nav-collapsed .nav-section-label, .nav-collapsed .sidebar-footer { display: none; }
  .nav-collapsed .sidebar-brand { justify-content: center; }
  .nav-collapsed .nav-link { justify-content: center; padding: 7px 4px; }
  .nav-collapsed .model-nav { margin-left: 0; padding-left: 0; border-left: 0; }
  #overview, #connection-guide, .provider, .model-card { scroll-margin-top: 72px; }
  .mobile-nav-open { display: none; }
  header { max-width: 1440px; margin: auto; padding: 28px 24px 20px;
           display: flex; justify-content: space-between; gap: 16px; flex-wrap: wrap; }
  .dashboard-title-bar { padding-bottom: 12px; }
  h1 { font-size: 25px; margin: 0; color: #e6edf3; letter-spacing: -.02em; }
  h2 { font-size: 19px; margin: 0; color: #e6edf3; }
  .totals { display: flex; flex-wrap: wrap; gap: 4px 16px; align-self: center;
            color: #8b949e; font-size: 14px; }
  #totals:empty { display: none; }
  .local-clock { white-space: nowrap; }
  .window-sticky { position: sticky; top: 0; z-index: 60; margin: 0 0 14px;
                   padding: 0 24px; background: rgba(13, 17, 23, .96);
                   border-bottom: 1px solid #30363d; backdrop-filter: blur(10px); }
  .window-sticky-inner { max-width: 1440px; margin: auto; padding: 10px 0; }
  .window-sticky .window-controls { justify-content: flex-end; }
  .sidebar { z-index: 80; }
  .window-controls { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .window-controls label { color: #c9d1d9; font-size: 13px; }
  #window-selector { background: #161b22; border: 1px solid #30363d; border-radius: 6px;
                     color: #e6edf3; padding: 6px 28px 6px 10px; font: inherit; font-size: 13px; }
  #window-selector:focus-visible { outline: 2px solid #58a6ff; outline-offset: 2px; }
  #window-coverage { color: #8b949e; font-size: 12px; }
  main { max-width: 1440px; margin: auto; padding: 0 24px 36px; }
  .hint { color: #8b949e; font-size: 14px; margin: 14px 0 0; }
  .sub { color: #8b949e; font-size: 13px; }
  .expand { background: #161b22; border: 1px solid #30363d; border-radius: 5px;
            color: #79c0ff; font-size: 12px; padding: 3px 10px; cursor: pointer; }
  a.expand { display: inline-flex; align-items: center; text-decoration: none; }
  .expand:hover { border-color: #58a6ff; color: #58a6ff; }
  /* aggregate panel (global vs providers) */
  .aggregate-panel { background: #10161f; border: 1px solid #30363d;
                     border-radius: 8px; overflow: hidden; margin-top: 6px; }
  .table-wrap { overflow-x: auto; }
  table { border-collapse: collapse; width: 100%; font-size: 14px; }
  th, td { padding: 10px 12px; border-bottom: 1px solid #21262d; text-align: left;
           vertical-align: middle; }
  th { color: #8b949e; font-size: 12px; white-space: nowrap; }
  .aggregate-table { min-width: 950px; }
  .aggregate-table th, .aggregate-table td { padding: 12px 18px; }
  .aggregate-table tbody tr + tr { border-top: 1px solid #21262d; }
  .aggregate-table tbody tr:last-child td { border-bottom: 0; }
  .aggregate-table .name { font-weight: 600; color: #e6edf3; }
  .aggregate-table .num { text-align: right; font-variant-numeric: tabular-nums; }
  .aggregate-table .num strong { color: #58a6ff; font-size: 22px; font-weight: 600; }
  .aggregate-panel.is-charts-only > .table-wrap { display: none; }
  .aggregate-trends { padding: 14px 18px 18px; }
  /* Compact numbers stay in a single strip. Expanded charts get room to breathe. */
  .metrics { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr));
             gap: 16px; padding: 8px 18px 20px; }
  .metrics > div { background: #0d1117; border: 1px solid #21262d;
                   border-radius: 8px; padding: 16px; min-width: 0; }
  .metrics .label { display: block; color: #8b949e; font-size: 12px; }
  .metrics strong { display: block; color: #58a6ff; font-size: 25px; font-weight: 600;
                    line-height: 1.3; margin: 5px 0; font-variant-numeric: tabular-nums; }
  .metrics > div > span:not(.label):not(.chart-label):not(.chart-legend) {
    display: block; color: #8b949e; font-size: 12px; }
  .metrics .trend { display: block; width: 100%; height: 140px; margin-top: 14px; }
  .metrics .chart-label { display: block; color: #8b949e; font-size: 11px; margin-top: 6px; }
  .aggregate-trends { padding: 12px 18px 4px; }
  .aggregate-trends .metrics { grid-template-columns: repeat(2, minmax(0, 1fr));
                               padding: 8px 0 16px; }
  .aggregate-trends .metrics .trend { height: 190px; }
  .metrics.is-collapsed { grid-template-columns: repeat(6, minmax(115px, 1fr));
                          gap: 12px; overflow-x: auto; padding: 0 18px 16px; }
  .metrics.is-collapsed > div { border: 0; background: none; padding: 4px 0; }
  .metrics.is-collapsed strong { font-size: 22px; margin: 3px 0; }
  .metrics.is-collapsed .trend, .metrics.is-collapsed .chart-label,
  .metrics.is-collapsed > div > span:not(.label):not(.chart-legend) { display: none; }
  .chart-legend { display: flex; gap: 4px 12px; flex-wrap: wrap; color: #8b949e;
                  font-size: 12px; }
  .legend-line { display: inline-block; width: 16px; height: 3px; vertical-align: middle;
                 margin-right: 5px; border-radius: 3px; }
  /* providers → models → accounts/nodes */
  .provider { margin-top: 28px; }
  .proxy-head,.proxy-detail summary { padding: 12px 16px; overflow-wrap: anywhere; }
  .proxy-head { display:flex; gap:6px 18px; justify-content:space-between; flex-wrap:wrap;
                border-bottom:1px solid #30363d; font-weight:600; }
  .proxy-head span { font-size:13px; font-weight:400; }
  .proxy-detail summary { cursor:pointer; font-size:14px; }
  .proxy-detail summary:hover { background:#1a2330; }
  .proxy-detail .provider-summary { margin:6px 0 0 16px; }
  .proxy-detail .provider-summary span { white-space:nowrap; }
  .proxy-detail .proxy-detail { border-top:1px solid #30363d; margin-left:14px; }
  #proxy-rows > .proxy-detail { background:#10161f; border:1px solid #30363d; border-radius:8px; margin-top:12px; }
  .provider-heading { display: flex; align-items: flex-start; justify-content: space-between;
                      gap: 16px; flex-wrap: wrap; }
  .provider-heading > div:first-child p { margin: 2px 0 0; }
  .provider-summary { display: flex; gap: 6px 18px; flex-wrap: wrap; color: #8b949e;
                      font-size: 13px; align-items: baseline; }
  .provider-summary strong { color: #58a6ff; font-weight: 600; margin-left: 4px;
                             font-variant-numeric: tabular-nums; }
  .provider-actions { display: flex; gap: 8px; justify-content: flex-end; }
  .provider.is-collapsed .provider-body { display: none; }
  .provider-body { margin-top: 12px; }
  .model-health { padding: 0 18px 4px; }
  .model-health-banner { display: flex; align-items: center; gap: 6px;
    font-size: 12px; padding: 4px 10px; border-radius: 4px; margin-top: 4px; }
  .model-health-banner.healthy { color: #3fb950; background: rgba(63,185,80,.06); }
  .model-health-banner.cooling { color: #d29922; background: rgba(210,153,34,.08); }
  .model-health-banner.pool-exhausted { color: #f85149; background: rgba(248,81,73,.1);
    border: 1px solid rgba(248,81,73,.3); }
  .model-health-banner .dot { flex-shrink: 0; }
  .model-lifecycle { padding: 0 18px 10px; }
  .model-lifecycle-row { display: grid; grid-template-columns: minmax(260px, 1.5fr)
                         minmax(280px, 2fr) auto; gap: 10px 16px; align-items: center;
                         padding: 9px 12px; background: #0d1117;
                         border: 1px solid #21262d; border-radius: 7px; }
  .model-lifecycle-status { font-size: 13px; color: #c9d1d9; }
  .model-lifecycle-status .sub { display: block; margin-top: 2px; }
  .node-chips { display: flex; flex-wrap: wrap; gap: 6px; }
  .node-chip { display: inline-flex; align-items: center; gap: 5px; padding: 3px 7px;
               border: 1px solid #30363d; border-radius: 999px; color: #8b949e;
               font-size: 11px; background: #0d1117; }
  .node-chip.ready { border-color: #238636; color: #3fb950; }
  .node-chip.observing, .node-chip.preparing, .node-chip.validating,
  .node-chip.starting_wrapper, .node-chip.retry_wait { border-color: #9e6a03; color: #d29922; }
  .node-chip.blocked { border-color: #da3633; color: #f85149; }
  .control-actions { display: flex; gap: 6px; justify-content: flex-end; }
  .control-toggle { min-width: 78px; padding: 5px 12px; border-radius: 6px;
                    border: 1px solid #30363d; background: #161b22; color: #79c0ff;
                    font: inherit; font-size: 12px; cursor: pointer; }
  .control-toggle:hover:not(:disabled) { border-color: #58a6ff; color: #58a6ff; }
  .control-toggle.disable { color: #ff7b72; border-color: #6e2a2a; }
  .control-toggle:disabled { opacity: .45; cursor: wait; }
  .control-error { margin: 0; padding: 0 18px 12px; color: #f85149; font-size: 12px; }
  .model-lifecycle .control-error { padding: 6px 0 0; }
  .model-race { padding: 0 18px 10px; }
  .race-row { display: flex; align-items: center; gap: 8px 16px; flex-wrap: wrap;
              padding: 8px 12px; background: #0d1117; border: 1px solid #21262d;
              border-radius: 7px; font-size: 12px; color: #c9d1d9; }
  .race-row label { display: inline-flex; align-items: center; gap: 6px; }
  .race-row input[type=checkbox] { accent-color: #2f81f7; width: 15px; height: 15px; }
  .race-row select { background: #161b22; color: #e6edf3; border: 1px solid #30363d;
                     border-radius: 5px; padding: 3px 6px; font: inherit; }
  .race-row input:disabled, .race-row select:disabled { opacity: .5; cursor: not-allowed; }
  .race-note { color: #8b949e; }
  .race-note.race-on { color: #3fb950; }
  .race-error { color: #f85149; padding: 5px 0 0; margin: 0; }
  .smoke-block { display: flex; align-items: center; gap: 8px; flex-wrap: wrap;
                 justify-content: flex-end; }
  .smoke-button { min-width: 76px; padding: 5px 10px; border-radius: 6px;
                  border: 1px solid #30363d; background: #161b22; color: #79c0ff;
                  font: inherit; font-size: 12px; cursor: pointer; }
  .smoke-button:hover:not(:disabled) { border-color: #58a6ff; color: #58a6ff; }
  .smoke-button:disabled { opacity: .5; cursor: not-allowed; }
  .smoke-cancel { color: #ff7b72; border-color: #6e2a2a; }
  .smoke-status { font-size: 11px; color: #8b949e; text-align: right; max-width: 340px; }
  .smoke-status strong { color: #e6edf3; font-weight: 600; }
  .smoke-status .smoke-error { color: #f85149; }
  .smoke-bar { width: 120px; height: 5px; background: #21262d; border-radius: 999px;
               overflow: hidden; }
  .smoke-bar > i { display: block; height: 100%; background: #2f81f7; }
  .smoke-link { color: #79c0ff; text-decoration: none; }
  .smoke-link:hover { text-decoration: underline; }
  .nebula-alert { margin:0 18px 10px; padding:9px 12px; border:1px solid #a44040;
    border-left:3px solid #f85149; border-radius:6px; background:#2d1418; color:#ffa198; }
  .nebula-alert strong { display:block; font-size:13px; }
  .nebula-alert span { color:#e6b8b4; font-size:12px; }
  .nebula-state { display:flex; align-items:center; flex-wrap:wrap; gap:3px 6px; margin-top:5px;
    white-space:normal; font-size:12px; font-weight:600; }
  .nebula-state.ok { color:#3fb950; }
  .nebula-state.bad { color:#ff7b72; }
  .nebula-state.warn { color:#d29922; }
  .nebula-state.disabled { color:#8b949e; }
  .nebula-state .dot { flex:0 0 7px; width:7px; height:7px; margin-right:0; }
  .nebula-frozen { color:#79c0ff; font-weight:400; }
  .nebula-toggle { padding:0; border:0; background:transparent; color:#79c0ff;
    font:inherit; font-weight:400; cursor:pointer; }
  .nebula-toggle:hover { text-decoration:underline; }
  .nebula-toggle:focus-visible { outline:2px solid #58a6ff; outline-offset:2px; }
  .nebula-reason { color:#ff7b72; font-size:11px; line-height:1.5; margin-top:2px; }
  .nebula-detail td { padding:10px 18px; background:#0d1117; border-top:1px solid #21262d; }
  .nebula-detail dl { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:8px 24px; margin:0; }
  .nebula-detail dt { color:#8b949e; font-size:11px; }
  .nebula-detail dd { margin:2px 0 0; color:#c9d1d9; font-size:12px; overflow-wrap:anywhere; }
  .nebula-detail code { overflow-wrap:anywhere; }
  @media (max-width:650px) { .nebula-detail dl { grid-template-columns:1fr; } }
  .control-offline { margin: 0; padding: 12px 18px 16px; color: #d29922; font-size: 13px; }
  .dot.warn { background: #d29922; }
  .model-card { background: #10161f; border: 1px solid #30363d; border-radius: 8px;
                margin-top: 14px; overflow: hidden; }
  .model-header { display: flex; align-items: flex-start; justify-content: space-between;
                  gap: 16px; padding: 16px 18px 12px; flex-wrap: wrap; }
  .model-header h3 { color: #e6edf3; font-size: 17px; font-weight: 600; margin: 0; }
  .model-header p { margin: 2px 0 0; }
  .model-header > div:last-child { display: flex; align-items: center; gap: 8px; }
  .model-card .metrics { margin-top: 4px; }
  .accounts { padding: 0 0 6px; }
  .accounts thead th { border-top: 1px solid #21262d; padding: 8px 18px; }
  .accounts td { padding: 8px 12px; }
  .accounts td:first-child, .accounts th:first-child { padding-left: 18px; }
  .accounts td:last-child, .accounts th:last-child { padding-right: 18px; }
  .account-table { min-width: 1130px; }
  .spark.combo { width: 190px; height: 48px; display: block; }
  .account-row[role="button"] { cursor: pointer; }
  .account-row[role="button"]:hover, .account-row[aria-expanded="true"] { background: #161b22; }
  .probe-row td { background: #0e1721; border-bottom: 1px solid #30363d; }
  .probe-row .name { font-weight: 600; }
  .probe-target { color: #8b949e; font-size: 11px; }
  .probe-age { color: #8b949e; font-size: 11px; }
  .probe-status.healthy { color: #3fb950; }
  .probe-status.unhealthy { color: #f85149; }
  .probe-status.unknown { color: #8b949e; }
  .chart-tooltip { position: fixed; z-index: 100; max-width: min(360px, calc(100vw - 16px));
                   padding: 6px 9px; border: 1px solid #484f58; border-radius: 6px;
                   background: #161b22; color: #e6edf3; box-shadow: 0 4px 16px #0008;
                   font-size: 12px; line-height: 1.45; white-space: pre-line;
                   pointer-events: none; }
  .probe-tps, .probe-ttft { color: #79c0ff; font-variant-numeric: tabular-nums;
                            white-space: nowrap; }
  .probe-error { max-width: 220px; overflow: hidden; text-overflow: ellipsis;
                 white-space: nowrap; }
  .account-detail td { padding: 14px 18px 16px; background: #0d1117;
                       border-bottom: 1px solid #21262d; }
  .account-detail .metrics { padding: 0; }
  .name { color: #e6edf3; text-decoration: none; background: none; border: 0; padding: 0;
          font: inherit; text-align: left; }
  a.name:hover { color: #58a6ff; text-decoration: underline; }
  .caret { color: #8b949e; font-size: 11px; }
  .dot { display: inline-block; width: 10px; height: 10px; border-radius: 50%;
         margin-right: 8px; background: #484f58; }
  .dot.ok { background: #3fb950; }
  .dot.down { background: #f85149; }
  .idle-state { font-weight: 600; white-space: nowrap; }
  .idle-state.frozen { color: #79c0ff; }
  .idle-state.active, .idle-state.keeper { color: #3fb950; }
  .idle-state.off, .idle-state.unknown { color: #8b949e; }
  .tps { color: #58a6ff; font-weight: 700; }
  .err { color: #f85149; font-size: 12px; max-width: 220px; overflow: hidden;
         text-overflow: ellipsis; white-space: nowrap; }
  .active { font-size: 17px; font-weight: 600; }
  .num { font-variant-numeric: tabular-nums; }
  .api { margin-top: 26px; color: #8b949e; font-size: 14px; line-height: 2; }
  code { background: #161b22; color: #79c0ff; padding: 2px 6px; border-radius: 4px; }
  footer { max-width: 1400px; margin: auto; color: #8b949e; font-size: 13px;
           padding: 0 20px 20px; }
  @media (max-width: 1000px) {
    .dashboard-shell, .dashboard-shell.nav-collapsed { display: block; }
    .sidebar { position: fixed; left: 0; top: 0; width: 240px; visibility: hidden;
               transform: translateX(-100%); transition: transform .18s ease, visibility .18s;
               box-shadow: 12px 0 28px #0008; }
    .sidebar.mobile-open { visibility: visible; transform: translateX(0); }
    .dashboard-shell.nav-collapsed .sidebar-title,
    .dashboard-shell.nav-collapsed .nav-label,
    .dashboard-shell.nav-collapsed .nav-section-label,
    .dashboard-shell.nav-collapsed .sidebar-footer { display: initial; }
    .dashboard-shell.nav-collapsed .sidebar-brand { justify-content: space-between; }
    .dashboard-shell.nav-collapsed .nav-link { justify-content: flex-start; padding: 7px 9px; }
    .dashboard-shell.nav-collapsed .model-nav { margin-left: 21px; padding-left: 9px;
                                               border-left: 1px solid #30363d; }
    .mobile-nav-open { display: inline-flex; position: fixed; left: 12px; bottom: 16px; z-index: 19;
                       width: 42px; height: 42px; border-radius: 50%; background: #161b22;
                       border: 1px solid #30363d; color: #79c0ff; cursor: pointer;
                       align-items: center; justify-content: center; font-size: 22px; }
    .metrics { grid-template-columns: repeat(2, minmax(0, 1fr)); }
    .metrics.is-collapsed { grid-template-columns: repeat(3, 150px); }
  }
  @media (max-width: 650px) {
    th, td { padding: 8px 6px; font-size: 12px; }
    .proxy-detail .metrics { grid-template-columns:minmax(0,1fr); padding:8px; }
    .proxy-detail .proxy-detail { margin-left:4px; }
    .proxy-detail .provider-summary { margin-left:0; gap:4px 12px; }
    .metrics, .aggregate-trends .metrics { grid-template-columns: 1fr; }
    .metrics { gap: 12px; padding: 0 12px 14px; }
    .metrics > div { padding: 12px; }
    .metrics .trend { height: 120px; }
    .aggregate-trends { padding: 8px 12px 4px; }
    .aggregate-trends .metrics { padding: 8px 0 12px; }
    .aggregate-trends .metrics .trend { height: 150px; }
    .metrics.is-collapsed { grid-template-columns: repeat(3, 150px); gap: 10px;
                            padding: 0 12px 12px; }
    .metrics strong { font-size: 22px; }
    .model-header, .aggregate-table th, .aggregate-table td { padding-left: 12px;
                                                              padding-right: 12px; }
    .provider-heading { flex-direction: column; }
    .model-lifecycle-row { grid-template-columns: 1fr; gap: 8px; }
    .control-actions { justify-content: flex-start; }
    .window-sticky { margin: 0 0 12px; padding: 0 12px; }
    .window-sticky .window-controls { justify-content: flex-start; }
  }
  /* Completed-request metric cards share a nested grid, outside legacy canvas order. */
.request-metric-grid { grid-column: 1 / -1; display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 16px; }
.request-metric-card { background: #0d1117; border: 1px solid #30363d; border-radius: 8px;
  padding: 16px; min-width: 0; }
.request-metric-card > .label { display: block; color: #8b949e; font-size: 12px; }
.request-metric-card > strong { display: block; margin: 5px 0; font-size: 25px;
  font-weight: 600; line-height: 1.3; font-variant-numeric: tabular-nums; }
.request-metric-card.gtps > strong { color: #3fb950; }
.request-metric-card.tps > strong { color: #79c0ff; }
.request-metric-card.ttft > strong { color: #d2a8ff; }
.request-metric-card > .sub { display: block; color: #8b949e; font-size: 12px; }
.request-metric-card .trend { display: block; width: 100%; height: 170px; margin-top: 14px; }
.request-metric-card .chart-label { display: block; margin-top: 6px; color: #8b949e; font-size: 11px; }
.request-metric-formula { margin-top: 8px; border-top: 1px solid #21262d; color: #8b949e; font-size: 11px; }
.request-metric-formula > summary { padding: 7px 0 3px; color: #a9b4c0; cursor: pointer; }
.request-metric-formula p { margin: 6px 0; line-height: 1.65; }
.request-metric-formula b { color: #c9d1d9; font-weight: 550; }
.request-metric-formula code { display: block; color: #a9b4c0; font-size: 10px;
  white-space: normal; overflow-wrap: anywhere; }
.request-metric-tooltip { position: fixed; z-index: 150; display: flex; flex-direction: column;
  gap: 3px; max-width: 350px; padding: 10px 12px; border: 1px solid #484f58; border-radius: 7px;
  background: #161b22; box-shadow: 0 8px 26px #0009; color: #c9d1d9; font-size: 11px;
  line-height: 1.5; pointer-events: none; }
.request-metric-tooltip[hidden] { display: none; }
.request-metric-grid, .metrics { position: relative; }
.metrics > div { position: relative; }
.unified-chart-overlay { position: absolute; z-index: 4; pointer-events: none;
  left: 0; top: 0; }
.metrics > div > .unified-chart-overlay, .request-metric-card > .unified-chart-overlay {
  left: 0; top: 0; }
.unified-chart-tooltip { position: fixed; z-index: 240; display: flex;
  flex-direction: column; gap: 3px; width: max-content; max-width: min(340px, 45vw);
  max-height: min(42vh, 320px); overflow-x: hidden; overflow-y: auto;
  padding: 8px 10px; border: 1px solid #6e7681; border-radius: 7px;
  background: #161b22f5; box-shadow: 0 8px 26px #000b; color: #c9d1d9;
  font-size: 11px; line-height: 1.45; pointer-events: none; white-space: normal; }
.unified-chart-tooltip[hidden] { display: none; }
.unified-chart-tooltip strong { color: #79c0ff; font-size: 11px; }
.unified-chart-tooltip-time { color: #f0f6fc; margin-bottom: 2px; }
.request-metric-card { position: relative; }
.request-metric-expand { position: absolute; z-index: 3; top: 8px; right: 8px;
  width: 28px; height: 28px; padding: 0; border: 1px solid #30363d; border-radius: 5px;
  background: #161b22; color: #a9b4c0; font-size: 17px; line-height: 1; cursor: pointer; }
.request-metric-expand:hover, .request-metric-expand:focus-visible { color: #f0f6fc; border-color: #79c0ff; }
.request-metric-card > .label { padding-right: 32px; }
.ttft-layer-controls { display: flex; flex-wrap: wrap; gap: 5px; margin-top: 10px; }
.ttft-layer-controls button { padding: 3px 7px; border: 1px solid #30363d; border-radius: 4px;
  background: #161b22; color: #c9d1d9; font-size: 10px; cursor: pointer; }
.ttft-layer-controls button[aria-pressed="true"] { border-color: #705b8f; background: #282139; }
.ttft-layer-controls button.is-off { color: #6e7681; text-decoration: line-through; opacity: .75; }
.request-metric-card.is-expanded { position: fixed; z-index: 200; inset: 20px;
  display: flex; flex-direction: column; overflow: auto; padding: 24px;
  background: #0d1117; border-color: #79c0ff; box-shadow: 0 0 0 100vmax #000c; }
.request-metric-card.is-expanded > strong { font-size: 36px; }
.request-metric-card.is-expanded .trend { flex: 1; min-height: 300px; height: auto; }
.request-metric-card.is-expanded .request-metric-formula { flex-shrink: 0; }
.request-metric-card.is-expanded .request-metric-expand { top: 16px; right: 16px;
  width: 36px; height: 36px; font-size: 25px; }
.request-metric-modal-open { overflow: hidden; }
@media (max-width: 650px) { .request-metric-card.is-expanded { inset: 8px; padding: 16px; }
  .request-metric-card.is-expanded .trend { min-height: 240px; } }
@media (max-width: 1100px) { .request-metric-grid { grid-template-columns: 1fr; } }
@media (max-width: 650px) {
  /* The account table retains horizontal scrolling, but expanded metric
     cards must follow the visible container instead of its 11-column width. */
  .accounts { container-type: inline-size; }
  .account-detail { display: block; width: 100cqw; max-width: 100cqw; overflow: hidden; }
  .account-detail td { display: block; box-sizing: border-box;
    width: 100cqw; max-width: 100cqw; padding: 12px; }
  .account-detail .metrics, .account-detail .request-metric-grid {
    width: 100%; min-width: 0; max-width: 100%; }
  .account-detail .request-metric-grid { grid-template-columns: minmax(0, 1fr); }
}
/* Charts without data shrink to a compact strip instead of a tall blank box. */
  .metrics .trend.is-empty, .aggregate-trends .metrics .trend.is-empty { height: 64px; }
</style>
</head>
<body>
<div class="dashboard-shell" id="dashboard-shell">
<aside class="sidebar" id="sidebar" aria-label="看板区域导航">
  <div class="sidebar-brand">
    <span class="sidebar-title">区域导航</span>
    <button class="sidebar-toggle" id="sidebar-toggle" type="button" aria-expanded="true"
            aria-controls="dashboard-nav" title="折叠导航" aria-label="折叠导航">‹</button>
  </div>
  <nav id="dashboard-nav">
    <span class="nav-section-label">概览</span>
    <a class="nav-link" href="#overview" title="全局聚合">
      <span class="nav-icon" aria-hidden="true">全</span><span class="nav-label">全局聚合</span>
    </a>
    <a class="nav-link" href="/egress-monitor" title="线路检测">
      <span class="nav-icon" aria-hidden="true">测</span><span class="nav-label">线路检测</span>
    </a>
    <a class="nav-link" href="/context7-cache.html" title="Context7 文档缓存">
      <span class="nav-icon" aria-hidden="true">文</span><span class="nav-label">文档缓存</span>
    </a>
    <span class="nav-section-label">服务</span>
    <div id="provider-nav"></div>
    <a class="nav-link" href="/model-proxy.html" title="模型代理">
      <span class="nav-icon">P</span><span class="nav-label">模型代理</span>
    </a>
    <span class="nav-section-label">图片 Provider</span>
    <a class="nav-link" href="/images" title="Playground Images">
      <span class="nav-icon" aria-hidden="true">I</span><span class="nav-label">Playground Images</span>
    </a>
    <span class="nav-section-label">Provider 设置</span>
    <a class="nav-link" href="/nim-settings.html" title="NIM API 设置">
      <span class="nav-icon" aria-hidden="true">N</span><span class="nav-label">NIM API</span>
    </a>
    <a class="nav-link" href="/opencode-go-settings.html" title="OpenCode Go 设置">
      <span class="nav-icon" aria-hidden="true">Go</span><span class="nav-label">OpenCode Go</span>
    </a>
    <span class="nav-section-label">接入</span>
    <a class="nav-link" href="#connection-guide" title="连接和使用">
      <span class="nav-icon" aria-hidden="true">接</span><span class="nav-label">连接和使用</span>
    </a>
  </nav>
  <p class="sidebar-footer">每秒自动刷新</p>
</aside>
<button class="mobile-nav-open" id="mobile-nav-open" type="button" aria-expanded="false"
        aria-controls="sidebar" aria-label="展开区域导航" title="展开区域导航">☰</button>
<div class="dashboard-content">
<header class="dashboard-title-bar"><h1>模型自动路由</h1>
  <div class="totals">
    <span id="totals"></span>
    <span class="local-clock">本地时间 <time class="num" id="local-clock"></time></span>
  </div>
</header>
<div class="window-sticky" id="window-sticky">
  <div class="window-sticky-inner">
    <div class="window-controls">
      <label for="window-selector">统一统计窗口</label>
      <select id="window-selector" aria-label="统一统计窗口">__WINDOW_OPTIONS__</select>
      <span id="window-coverage" role="status">读取中…</span>
    </div>
  </div>
</div>
<main>
  <div id="overview" style="display:flex; align-items:center; justify-content:space-between; margin-bottom:8px;">
    <span class="sub">全局聚合仅统计直连请求 · <a href="#section-proxied">查看模型代理统计</a></span>
    <button class="expand" id="aggregate-toggle" type="button" aria-expanded="false"
            aria-controls="aggregate-trends">展开指标 ▾</button>
  </div>
  <section class="aggregate-panel" aria-label="全局与提供者聚合">
    <div class="table-wrap"><table class="aggregate-table">
      <thead><tr>
        <th>聚合</th><th class="num">窗口吞吐 · <span data-window-label>5min</span></th><th class="num">上游流 · 实时</th>
        <th class="num">缓存命中率 · <span data-window-label>5min</span></th><th class="num">满载转移 · <span data-window-label>5min</span></th>
        <th class="num">Tokens · <span data-window-label>5min</span><br><span class="sub">输入 / 输出</span></th>
        <th class="num">请求 / 错误 · <span data-window-label>5min</span></th>
      </tr></thead>
      <tbody id="aggregate-rows"></tbody>
    </table></div>
    <div class="aggregate-trends" id="aggregate-trends" hidden>
      <div class="metrics" id="aggregate-cells"></div>
    </div>
  </section>
  <p class="hint">同一会话尽量走同一节点 / 账号；活动节点有空位时优先，满后才唤醒冻结节点；
    NIM API 账号按最少占用分配并粘连 5 分钟；OpenCode Go 使用单凭据并透传稳定会话 ID；
    直接调用沿用原路由，proxied/ 模型按配置顺序切换目标。</p>
  <details class="provider" id="network-proxy">
    <summary>网络代理</summary>
    <form id="network-proxy-form" autocomplete="off">
      <label for="network-proxy-url">代理地址</label>
      <input id="network-proxy-url" type="password" autocomplete="new-password"
             placeholder="http://127.0.0.1:7890">
      <button class="expand" type="submit">保存地址</button>
      <label for="network-proxy-test-provider">测试 Provider</label>
      <select id="network-proxy-test-provider">
        <option value="nim">NVIDIA NIM</option>
        <option value="opencode-go">OpenCode Go</option>
      </select>
      <button class="expand" type="button" data-network-action="test">测试连接</button>
      <button class="expand" type="button" data-network-action="clear">清除代理并关闭全部</button>
    </form>
    <p class="sub" id="network-proxy-status" role="status"></p>
  </details>
  <div id="providers"></div>
  <section class="provider" id="section-proxied" aria-label="Proxied 模型代理">
    <div class="provider-heading">
      <div><h2>Proxied · 模型代理</h2><p class="sub" id="proxy-summary" role="status">正在读取代理状态…</p></div>
      <div class="provider-actions"><a class="expand" href="/model-proxy.html">管理模型代理</a></div>
    </div>
    <p class="sub">代理请求及其所有底层尝试均不计入全局聚合。仅统计业务流量，按结束时间归属，输出按生成区间回填。</p>
    <div id="proxy-rows" hidden></div>
  </section>

  <section class="provider image-provider" id="section-image-provider" aria-label="图片 Provider">
    <div class="provider-heading">
      <div><h2>图片 Provider</h2><p class="sub">独立 Images API；不折算为文本 TPS、缓存命中率或 Tokens</p></div>
      <div class="provider-actions"><a class="expand" href="/images">进入图片看板</a></div>
    </div>
    <div id="images-overview" class="model-card" style="padding:16px 18px;"></div>
  </section>
  <div class="api" id="connection-guide">
    <h2>如何连接和使用？</h2>
    <p>所有请求都发送到同一个地址：<code>__ROUTER_V1__/chat/completions</code></p>
    <p>
      <a href="__ROUTER_V1__/models" target="_blank">查看模型列表</a> ·
      <a href="__ROUTER_BASE__/health" target="_blank">健康检查</a> ·
      <a href="/how-to-connect.html" target="_blank">连接与使用说明（curl / Python / OpenCode）</a>
    </p>
    <p class="sub">Base URL：<code>__ROUTER_V1__</code> · API Key 填 <code>dummy</code> ·
      默认模型 <code>__DEFAULT_MODEL__</code> 自动选节点；NIM API 模型
      自动选 API 账号（最少占用 + 会话粘连）；模型名加 <code>@account-N</code>（如
      <code>nim/z-ai/glm-5.3-flash@account-2</code>）固定账号；Playground 模型名加
      <code>@node</code>（如 <code>__DEFAULT_INSTANCE__</code>）固定节点；
      OpenCode Go 使用 <code>opencode-go/deepseek-v4.1-flash</code>，不提供账号别名；
      未知名称返回 <code>model_not_found</code>。</p>
  </div>
</main>
<footer>每秒自动刷新 · 点击账号行可展开该账号的完整指标 · 点击节点名称查看技术详情</footer>
</div>
</div>
<script>
__PROXY_CHARTS__
const GLOBAL_COLOR = "#ff9f43", NIM_COLOR = "#22d3ee", PG_COLOR = "#a3e635",
      GO_COLOR = "#d29922", GO_TTFT_COLOR = "#f0b72f",
      NIM_TTFT_COLOR = "#b392f0", PG_TTFT_COLOR = "#e2c9ff",
      ERR_COLOR = "#ff5c7a", BLUE = "#58a6ff", CACHE_COLOR = "#a3e635",
      OVERFLOW_COLOR = "#d29922", DEFAULT_WINDOW_S = 300,
      INPUT_COLOR = "#58a6ff", OUTPUT_COLOR = "#bc8cff", SUCCESS_COLOR = "#39d353",
      GO_INPUT_COLOR = "#e3b341", GO_OUTPUT_COLOR = "#9e6a03",
      GO_SUCCESS_COLOR = "#d29922", GO_ERR_COLOR = "#ff9f43",
      PG_INPUT_COLOR = "#8b949e", PG_OUTPUT_COLOR = "#6e568f",
      PG_SUCCESS_COLOR = "#8b949e", PG_ERR_COLOR = "#a85d68",
      CUMULATIVE_COLOR = "#f0f6fc";
const PROVIDER_STYLE = {
  nim: {color: NIM_COLOR, input: INPUT_COLOR, output: OUTPUT_COLOR,
        success: SUCCESS_COLOR, error: ERR_COLOR, ttft: NIM_TTFT_COLOR},
  "opencode-go": {color: GO_COLOR, input: GO_INPUT_COLOR, output: GO_OUTPUT_COLOR,
                  success: GO_SUCCESS_COLOR, error: GO_ERR_COLOR, ttft: GO_TTFT_COLOR},
  playground: {color: PG_COLOR, input: PG_INPUT_COLOR, output: PG_OUTPUT_COLOR,
               success: PG_SUCCESS_COLOR, error: PG_ERR_COLOR, ttft: PG_TTFT_COLOR},
};
function providerShort(label) {
  return label === "NIM API" ? "NIM" : label === "OpenCode Go" ? "Go" : label;
}
const fmt = v => v == null ? "–" : Number(v).toFixed(2);
const fmtInt = v => v == null ? "–" : String(Math.round(v));
function fmtTtftMs(ms) {
  if (ms == null) return "–";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const seconds = ms / 1000;
  return `${seconds >= 10 ? seconds.toFixed(1) : seconds.toFixed(2)} s`;
}
const fmtPct = v => v == null ? "–" : (100 * v).toFixed(1) + "%";
function fmtTokens(n) {
  if (n == null) return "–";
  if (n >= 1e6) return (n / 1e6).toFixed(2) + "M";
  if (n >= 1e3) return (n / 1e3).toFixed(1) + "K";
  return String(Math.round(n));
}
function fmtAge(s) { return s == null ? "" : `${Math.round(s)}s 前`; }
function accountNote(st, live) {
  const state = st.rate_limit_state || "available";
  if (["cooling", "persistent", "probing"].includes(state)) {
    const age = formatCoverage(st.rate_limit_age_s || 0);
    if (state === "probing") return `恢复探测中 · 已限流 ${age}`;
    return `限流中 · 已持续 ${age} · 下次探测 ${formatCoverage(st.next_recovery_probe_in_s || 0)}`;
  }
  if (st.last_error) return `最近错误 · ${fmtAge(st.last_error_age_s)}`;
  return (live.requests_window || 0) > 0 ? "最近请求成功" : "已配置 · 暂无流量";
}
const esc = value => String(value).replace(/[&<>"']/g, char => ({
  "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
})[char]);
function windowLabel() { return (DATA && DATA.window || {}).label || "5min"; }
function windowSeconds() { return (DATA && DATA.window || {}).seconds || DEFAULT_WINDOW_S; }
function trendLabel() { return `最近 ${windowLabel()} · 每桶 ${(DATA && DATA.window || {}).bucket_s || 4}s`; }
function formatCoverage(s) {
  if (s < 60) return `${Math.floor(s)}s`;
  if (s < 3600) return `${Math.floor(s / 60)}min`;
  return `${Math.floor(s / 3600)}h${Math.floor(s % 3600 / 60) ? ` ${Math.floor(s % 3600 / 60)}min` : ""}`;
}
function successRate(m) {
  if (!m || !m.requests_window) return "–";
  return ((1 - (m.errors_window || 0) / m.requests_window) * 100).toFixed(1) + "%";
}
const tokSum = m => m && m.tokens_window ? (m.tokens_window.input || 0) + (m.tokens_window.output || 0) : null;
const seriesOf = m => (m && (m.series || (m.metrics && m.metrics.series))) || {};
const inputPoints = m => (seriesOf(m).tokens_hourly || []).map(r => [r[0], r[1]]);
const outputPoints = m => (seriesOf(m).tokens_hourly || []).map(r => [r[0], r[2]]);
const reqPoints = m => (seriesOf(m).requests_hourly || [])
  .map(r => [r[0], Math.max(0, r[1] - r[2])]);
const errPoints = m => (seriesOf(m).requests_hourly || []).map(r => [r[0], r[2]]);
const overflowPoints = m => seriesOf(m).overflow || [];
function tokenLines(m, name = "") {
  return [{name: `${name}输入`, values: inputPoints(m), color: INPUT_COLOR},
          {name: `${name}输出`, values: outputPoints(m), color: OUTPUT_COLOR}];
}
function comboLegend(token, aggregate = false) {
  const muted = aggregate ? 0.48 : null;
  return legendHTML(token ? [[INPUT_COLOR, aggregate ? "NIM 输入" : "输入"],
    [OUTPUT_COLOR, aggregate ? "NIM 输出" : "输出"],
    [PG_INPUT_COLOR, aggregate ? "Playground 输入" : "", muted],
    [PG_OUTPUT_COLOR, aggregate ? "Playground 输出" : "", muted],
    [CUMULATIVE_COLOR, "累计（右轴）"]].filter(item => item[1])
    : [[SUCCESS_COLOR, aggregate ? "NIM 非失败" : "非失败"],
      [ERR_COLOR, aggregate ? "NIM 错误" : "错误"],
      [PG_SUCCESS_COLOR, aggregate ? "Playground 非失败" : "", muted],
      [PG_ERR_COLOR, aggregate ? "Playground 错误" : "", muted],
      [CUMULATIVE_COLOR, "累计（右轴）"]].filter(item => item[1]));
}
function requestLines(m, name = "") {
  return [{name: `${name}非失败`, values: reqPoints(m), color: SUCCESS_COLOR},
          {name: `${name}错误`, values: errPoints(m), color: ERR_COLOR}];
}

const state = {
  topology: "",
  openTrends: false,
  collapsedProviders: new Set(),
  openModelMetrics: new Set(),
  collapsedAccounts: new Set(),
  openLeaf: new Set(),
};
let DATA = null;
const lastCells = {};   // scope -> cell descriptors (for late expansion draws)

function setText(el, value) {
  const selection = getSelection();
  if (el.textContent === value) return;
  if (selection.rangeCount && selection.anchorNode && el.contains(selection.anchorNode)) {
    // Replacing text would destroy an active user selection in this cell.
    return;
  }
  el.textContent = value;
}

// -- chart primitives ----------------------------------------------------
function prepare(canvas) {
  const w = canvas.width = canvas.clientWidth || canvas.width || 300;
  const h = canvas.height = parseInt(getComputedStyle(canvas).height) || canvas.height || 70;
  const ctx = canvas.getContext("2d");
  ctx.clearRect(0, 0, w, h);
  ctx.fillStyle = "#8b949e"; ctx.font = "11px sans-serif"; ctx.textAlign = "left";
  return {ctx, w, h};
}
function drawEmpty(canvas, text) {
  const {ctx} = prepare(canvas);
  hideChartTooltip(canvas);
  canvas._chartHover = null;
  canvas.onmousemove = null;
  canvas.onmouseleave = null;
  ctx.fillText(text || "暂无趋势数据", 4, 18);
}
let chartTooltip = null;
let chartTooltipOwner = null;
function hideChartTooltip(canvas) {
  if (canvas) canvas.title = "";
  if (canvas && chartTooltipOwner !== canvas) return;
  if (chartTooltip) chartTooltip.hidden = true;
  chartTooltipOwner = null;
}
function showChartTooltip(canvas, event, text) {
  if (!chartTooltip) {
    chartTooltip = document.createElement("div");
    chartTooltip.className = "chart-tooltip";
    chartTooltip.setAttribute("role", "tooltip");
    document.body.appendChild(chartTooltip);
  }
  chartTooltipOwner = canvas;
  chartTooltip.textContent = text;
  chartTooltip.hidden = false;
  canvas.title = text;
  const margin = 8, offset = 14;
  const rect = chartTooltip.getBoundingClientRect();
  const left = Math.max(margin, Math.min(window.innerWidth - rect.width - margin,
    event.clientX + offset));
  const top = Math.max(margin, Math.min(window.innerHeight - rect.height - margin,
    event.clientY + offset));
  chartTooltip.style.left = `${left}px`;
  chartTooltip.style.top = `${top}px`;
}
function shortTime(ts, withSeconds = false) {
  return new Date(ts * 1000).toLocaleTimeString("zh-CN", {
    hour: "2-digit", minute: "2-digit", ...(withSeconds ? {second: "2-digit"} : {}),
    hourCycle: "h23",
  });
}
function shortDateTime(ts) {
  return new Date(ts * 1000).toLocaleString("zh-CN", {
    month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit", hour12: false,
  });
}
function chartPoint(canvas, event) {
  const rect = canvas.getBoundingClientRect();
  const x = (event.clientX - rect.left) * canvas.width / Math.max(1, rect.width);
  const y = (event.clientY - rect.top) * canvas.height / Math.max(1, rect.height);
  return {x, y};
}
function drawLines(canvas, lines, opts = {}) {
  const clean = (lines || [])
    .map(l => ({name: l.name, color: l.color, alwaysVisible: l.alwaysVisible,
                pts: (l.values || []).filter(p => p[1] != null)}))
    .filter(l => l.pts.length > 1 || (l.alwaysVisible && l.pts.length > 0));
  if (!clean.length) {
    hideChartTooltip(canvas);
    drawEmpty(canvas, opts.emptyText);
    return;
  }
  hideChartTooltip(canvas);
  const {ctx, w, h} = prepare(canvas);
  let t0 = Infinity, t1 = -Infinity, max = opts.fixedMax || 0;
  for (const l of clean) {
    t0 = Math.min(t0, l.pts[0][0]);
    t1 = Math.max(t1, l.pts[l.pts.length - 1][0]);
    if (!opts.fixedMax) for (const p of l.pts) max = Math.max(max, p[1]);
  }
  if (opts.windowEnd && opts.windowStart) { t0 = opts.windowStart; t1 = opts.windowEnd; }
  const roundedTicks = opts.currentFmt === fmtInt ||
    (opts.currentFmt === fmtTokens && max < 1000);
  if (roundedTicks) max = Math.max(1, Math.ceil(max));
  else if (!opts.fixedMax && max === 0) max = 1;
  max = opts.fixedMax || Math.max(1e-9, max);
  const left = 48, right = 18, top = 18, bottom = 28;
  const plotW = Math.max(20, w - left - right), plotH = Math.max(20, h - top - bottom);
  const x = ts => t0 === t1 ? left + plotW / 2
    : left + (ts - t0) / (t1 - t0) * plotW;
  const y = v => top + plotH - (v / max) * plotH;
  const ticks = roundedTicks ? Math.min(4, max) : 4;
  ctx.lineWidth = 1; ctx.strokeStyle = "#21262d"; ctx.fillStyle = "#8b949e"; ctx.font = "11px sans-serif";
  for (let i = 0; i <= ticks; i++) {
    const value = max * i / ticks, yy = y(value);
    ctx.beginPath(); ctx.moveTo(left, yy); ctx.lineTo(w - right, yy); ctx.stroke();
    ctx.fillText(opts.currentFmt ? opts.currentFmt(value) : String(Number(value.toFixed(2))), 4, yy + 4);
  }
  ctx.textAlign = "center";
  for (let i = 0; i <= 3; i++) {
    const ts = t0 + (t1 - t0) * i / 3;
    const label = t1 - t0 > 43200 ? shortDateTime(ts) : shortTime(ts, t1 - t0 <= 180);
    const labelX = Math.min(w - ctx.measureText(label).width / 2 - 3,
                            Math.max(left + ctx.measureText(label).width / 2, x(ts)));
    ctx.fillText(label, labelX, h - 7);
  }
  for (const l of clean) {
    ctx.beginPath();
    l.pts.forEach((p, i) => i ? ctx.lineTo(x(p[0]), y(p[1])) : ctx.moveTo(x(p[0]), y(p[1])));
    ctx.strokeStyle = l.color; ctx.lineWidth = 2; ctx.stroke();
    if (l.pts.length === 1) {
      ctx.fillStyle = l.color;
      ctx.fillRect(x(l.pts[0][0]) - 3, y(l.pts[0][1]) - 3, 6, 6);
    }
  }
  canvas._chartHover = {
    t0, t1, left, right, top, bottom, label: "趋势",
    values: timestamp => clean.map(l => {
      const point = l.pts.reduce((nearest, p) =>
        Math.abs(p[0] - timestamp) < Math.abs(nearest[0] - timestamp) ? p : nearest, l.pts[0]);
      return `${l.name || "值"} ${opts.currentFmt ? opts.currentFmt(point[1]) : Number(point[1]).toFixed(2)}`;
    }),
  };
}
function drawStackedBars(canvas, lines, opts = {}) {
  const cumulative = Boolean(opts.cumulative);
  const sources = (lines || []).map(l => ({
    name: l.name || "", color: l.color, alwaysVisible: l.alwaysVisible,
    values: new Map((l.values || []).filter(p => p[1] != null).map(p => [p[0], Number(p[1])])),
    alpha: l.alpha,
  })).filter(l => l.values.size);
  const timestamps = [...new Set(sources.flatMap(l => [...l.values.keys()]))].sort((a, b) => a - b);
  const rows = timestamps.map(ts => ({
    ts, parts: sources.map(l => ({name: l.name, color: l.color, alpha: l.alpha,
      value: l.values.get(ts) || 0})),
  })).filter(row => row.parts.some(p => p.value > 0));
  if (!rows.length) {
    hideChartTooltip(canvas);
    drawEmpty(canvas, opts.emptyText);
    return;
  }
  hideChartTooltip(canvas);
  const {ctx, w, h} = prepare(canvas);
  let t0 = rows[0].ts, t1 = rows[rows.length - 1].ts, max = opts.fixedMax || 0;
  let running = 0, cumulativeMax = 0;
  const cumulativePoints = rows.map(row => {
    running += row.parts.reduce((sum, part) => sum + part.value, 0);
    cumulativeMax = Math.max(cumulativeMax, running);
    return [row.ts, running];
  });
  if (!opts.fixedMax) for (const row of rows) {
    max = Math.max(max, row.parts.reduce((sum, part) => sum + part.value, 0));
  }
  if (opts.windowEnd && opts.windowStart) { t0 = opts.windowStart; t1 = opts.windowEnd; }
  const roundedTicks = opts.currentFmt === fmtInt ||
    (opts.currentFmt === fmtTokens && max < 1000);
  if (roundedTicks) max = Math.max(1, Math.ceil(max));
  else if (!opts.fixedMax && max === 0) max = 1;
  max = opts.fixedMax || Math.max(1e-9, max);
  const left = 48, right = cumulative ? 52 : 18, top = 18, bottom = 28;
  const plotW = Math.max(20, w - left - right), plotH = Math.max(20, h - top - bottom);
  const x = ts => t0 === t1 ? left + plotW / 2
    : left + (ts - t0) / (t1 - t0) * plotW;
  const y = v => top + plotH - (v / max) * plotH;
  const yCumulative = v => top + plotH - (v / Math.max(1, cumulativeMax)) * plotH;
  const ticks = roundedTicks ? Math.min(4, max) : 4;
  ctx.lineWidth = 1; ctx.strokeStyle = "#21262d"; ctx.fillStyle = "#8b949e"; ctx.font = "11px sans-serif";
  for (let i = 0; i <= ticks; i++) {
    const value = max * i / ticks, yy = y(value);
    ctx.beginPath(); ctx.moveTo(left, yy); ctx.lineTo(w - right, yy); ctx.stroke();
    ctx.fillText(opts.currentFmt ? opts.currentFmt(value) : String(Number(value.toFixed(2))), 4, yy + 4);
  }
  ctx.textAlign = "center";
  for (let i = 0; i <= 3; i++) {
    const ts = t0 + (t1 - t0) * i / 3;
    const label = t1 - t0 > 43200 ? shortDateTime(ts) : shortTime(ts, t1 - t0 <= 180);
    const labelX = Math.min(w - ctx.measureText(label).width / 2 - 3,
                            Math.max(left + ctx.measureText(label).width / 2, x(ts)));
    ctx.fillText(label, labelX, h - 7);
  }
  if (cumulative) {
    ctx.textAlign = "right";
    for (let i = 0; i <= 4; i++) {
      const value = cumulativeMax * i / 4;
      ctx.fillStyle = CUMULATIVE_COLOR;
      ctx.fillText(opts.currentFmt ? opts.currentFmt(value) : String(Number(value.toFixed(2))),
                   w - 3, yCumulative(value) + 4);
    }
    ctx.textAlign = "left";
    ctx.fillStyle = CUMULATIVE_COLOR;
    ctx.fillText("累计 →", w - right, 10);
  }
  const bucketS = (DATA.window || {}).bucket_s || 1;
  const availableW = t1 > t0 ? Math.abs(x(t0 + bucketS) - x(t0)) : plotW;
  // Leave breathing room between buckets; never turn one point into a wall.
  const barW = Math.min(28, Math.max(1, Math.floor(availableW * 0.72)));
  const bars = [];
  for (const row of rows) {
    let base = 0;
    for (const part of row.parts) {
      const next = base + part.value;
      if (part.value <= 0) { base = next; continue; }
      const topY = y(next), bottomY = y(base);
      ctx.globalAlpha = part.alpha ?? (cumulative ? 0.78 : 1);
      ctx.fillStyle = part.color;
      ctx.fillRect(x(row.ts) - barW / 2, topY, barW, bottomY - topY);
      ctx.globalAlpha = 1;
      bars.push({x: x(row.ts), top: topY, bottom: bottomY, ts: row.ts, part});
      base = next;
    }
  }
  if (cumulative) {
    ctx.beginPath();
    cumulativePoints.forEach((p, i) => i
      ? ctx.lineTo(x(p[0]), yCumulative(p[1])) : ctx.moveTo(x(p[0]), yCumulative(p[1])));
    ctx.setLineDash([6, 4]);
    ctx.strokeStyle = CUMULATIVE_COLOR; ctx.lineWidth = 2; ctx.stroke();
    ctx.setLineDash([]);
  }
  // Standalone fallback; the overview disables this in favor of shared hover.
  canvas.onmousemove = event => {
    const pos = chartPoint(canvas, event);
    let nearest = null;
    if (cumulative) {
      for (const p of cumulativePoints) {
        const d = Math.abs(x(p[0]) - pos.x);
        if (!nearest || d < nearest.d) nearest = {d, point: p};
      }
      if (nearest) {
        showChartTooltip(canvas, event,
          `${shortDateTime(nearest.point[0])} · 全局累计 ${opts.currentFmt ? opts.currentFmt(nearest.point[1]) : Number(nearest.point[1].toFixed(2))}`);
        return;
      }
    }
    for (const bar of bars) {
      if (pos.y < bar.top - 3 || pos.y > bar.bottom + 3) continue;
      const d = Math.abs(bar.x - pos.x);
      if (!nearest || d < nearest.d) nearest = {d, bar};
    }
    if (!nearest) { hideChartTooltip(canvas); return; }
    const {ts, part} = nearest.bar;
    const value = opts.currentFmt ? opts.currentFmt(part.value) : Number(part.value.toFixed(2));
    showChartTooltip(canvas, event,
      `${shortDateTime(ts)} · ${part.name ? `${part.name} · ` : ""}${value}`);
  };
  canvas.onmouseleave = () => hideChartTooltip(canvas);
  canvas._chartHover = {
    t0, t1, left, right, top, bottom, label: "堆叠趋势",
    values: timestamp => {
      const row = rows.reduce((nearest, item) =>
        Math.abs(item.ts - timestamp) < Math.abs(nearest.ts - timestamp) ? item : nearest, rows[0]);
      const values = row.parts.map(part =>
        `${part.name || "值"} ${opts.currentFmt ? opts.currentFmt(part.value) : Number(part.value).toFixed(2)}`);
      if (cumulative) {
        const point = cumulativePoints.reduce((nearest, item) =>
          Math.abs(item[0] - timestamp) < Math.abs(nearest[0] - timestamp) ? item : nearest, cumulativePoints[0]);
        values.push(`累计 ${opts.currentFmt ? opts.currentFmt(point[1]) : Number(point[1]).toFixed(2)}`);
      }
      return values;
    },
  };
}
function drawSpark(canvas, values, color) {
  const points = (values || []).filter(p => Array.isArray(p) && p[1] != null);
  hideChartTooltip(canvas);
  canvas.onmousemove = null;
  canvas.onmouseleave = null;
  if (points.length < 2) {
    canvas.getContext("2d").clearRect(0, 0, canvas.width, canvas.height);
    return;
  }
  const ctx = canvas.getContext("2d");
  const w = canvas.width, h = canvas.height;
  const pts = points.map(p => p[1]);
  const t0 = points[0][0], t1 = points[points.length - 1][0];
  const x = ts => t0 === t1 ? w / 2 : (ts - t0) / (t1 - t0) * (w - 2) + 1;
  ctx.clearRect(0, 0, w, h);
  const max = Math.max(1e-9, ...pts);
  ctx.beginPath();
  points.forEach((point, i) => {
    const y = h - 2 - (point[1] / max) * (h - 6);
    i ? ctx.lineTo(x(point[0]), y) : ctx.moveTo(x(point[0]), y);
  });
  ctx.strokeStyle = color || BLUE; ctx.lineWidth = 1.5; ctx.stroke();
  canvas._chartHover = {
    t0, t1, left: 0, right: 2, top: 0, bottom: 0, label: "TPS 迷你趋势",
    values: timestamp => {
      const point = points.reduce((nearest, item) =>
        Math.abs(item[0] - timestamp) < Math.abs(nearest[0] - timestamp) ? item : nearest, points[0]);
      return [`TPS ${fmt(point[1])} tokens/s`];
    },
  };
}

__TTFT_CHARTS__
__REQUEST_METRIC_CHARTS__
// Shared hover layer for every old and new trend chart. Each chart owns its
// values; this layer alone draws one crosshair and one nearby tooltip per chart.
window.nimUnifiedChartHover = true;
(() => {
  const overlays = new WeakMap();
  const tooltips = new WeakMap();
  let active = null;
  let lastTimestamp = null;

  function labelFor(canvas) {
    return canvas.closest(".request-metric-card")?.querySelector(".label")?.textContent ||
      canvas.closest(".metrics > div")?.querySelector(".label")?.textContent ||
      canvas.getAttribute("aria-label");
  }
  function panelFor(canvas) {
    return canvas.closest(".request-metric-grid") ||
      canvas.closest(".metrics") || canvas.closest(".model-card");
  }
  function charts() {
    // Sparklines are compact 1-second history, not part of the shared business
    // window. Every full-size trend uses the same absolute-time crosshair.
    return [...document.querySelectorAll("canvas.trend")].filter(canvas =>
      canvas._chartHover || canvas._drawState);
  }
  function stateFor(canvas) {
    if (canvas._chartHover) {
      const h = canvas._chartHover;
      return {t0: h.t0, t1: h.t1, left: h.left, right: canvas.width - h.right,
        top: h.top, bottom: canvas.height - h.bottom,
        label: labelFor(canvas) || h.label || "趋势图",
        values: h.values, width: canvas.width, height: canvas.height};
    }
    const h = canvas._drawState;
    if (!h) return null;
    const points = h.points;
    return {t0: h.t0 ?? points[0].bucket.ts, t1: h.t1 ?? points.at(-1).bucket.end_ts,
      left: h.margin.left, right: canvas.width - h.margin.right,
      top: h.margin.top, bottom: h.margin.top + h.innerH,
      label: labelFor(canvas) || "趋势图", width: h.width, height: h.height,
      values: timestamp => {
        const point = points.reduce((nearest, item) =>
          Math.abs(item.bucket.ts - timestamp) < Math.abs(nearest.bucket.ts - timestamp)
            ? item : nearest, points[0]);
        return requestMetricBucketLines(point.bucket,
          canvas.closest(".request-metric-card").dataset.metricKind);
      }};
  }
  function hideLegacyTooltips() {
    document.querySelectorAll(".chart-tooltip, .request-metric-tooltip").forEach(tip => {
      tip.hidden = true;
    });
  }
  function tooltipFor(canvas) {
    const host = canvas.closest(".request-metric-card.is-expanded") || document.body;
    let tip = tooltips.get(canvas);
    if (!tip) {
      tip = document.createElement("div");
      tip.className = "unified-chart-tooltip";
      tip.setAttribute("role", "tooltip");
      tip.hidden = true;
      tooltips.set(canvas, tip);
    }
    if (tip.parentElement !== host) host.append(tip);
    tip._chart = canvas;
    return tip;
  }
  function showTooltip(canvas, state, timestamp, x, y) {
    const tip = tooltipFor(canvas);
    const rect = canvas.getBoundingClientRect();
    const visible = rect.bottom > 0 && rect.top < innerHeight &&
      rect.right > 0 && rect.left < innerWidth;
    if (!visible) { tip.hidden = true; return; }
    const title = document.createElement("strong");
    title.textContent = state.label;
    const timeLine = document.createElement("span");
    timeLine.className = "unified-chart-tooltip-time";
    timeLine.textContent = shortDateTime(timestamp);
    tip.replaceChildren(title, timeLine);
    for (const value of state.values(timestamp) || []) {
      const line = document.createElement("span");
      line.textContent = value;
      tip.append(line);
    }
    tip.hidden = false;
    // Constrain by the actual viewport, including charts near either edge.
    tip.style.maxHeight = `${Math.max(0, Math.min(320, innerHeight - 16))}px`;
    const crossX = rect.left + x * rect.width / Math.max(1, canvas.width);
    const crossY = rect.top + y * rect.height / Math.max(1, canvas.height);
    const margin = 8, gap = 12;
    const maxLeft = Math.max(margin, innerWidth - tip.offsetWidth - margin);
    const maxTop = Math.max(margin, innerHeight - tip.offsetHeight - margin);
    let left = crossX + gap;
    if (left > maxLeft) left = crossX - gap - tip.offsetWidth;
    tip.style.left = `${Math.max(margin, Math.min(maxLeft, left))}px`;
    tip.style.top = `${Math.max(margin, Math.min(maxTop,
      crossY - Math.min(32, tip.offsetHeight / 2)))}px`;
    tip.dataset.crosshairTime = String(timestamp);
  }
  function syncOverlay(canvas) {
    const overlay = overlays.get(canvas);
    if (!overlay) return;
    const rect = canvas.getBoundingClientRect();
    overlay.width = canvas.width; overlay.height = canvas.height;
    overlay.style.width = `${rect.width}px`;
    overlay.style.height = `${rect.height}px`;
    overlay.style.left = `${canvas.offsetLeft}px`;
    overlay.style.top = `${canvas.offsetTop}px`;
  }
  function clearCanvas(canvas) {
    const overlay = overlays.get(canvas);
    if (overlay) overlay.getContext("2d").clearRect(0, 0, overlay.width, overlay.height);
    const tip = tooltips.get(canvas);
    if (tip) tip.hidden = true;
    delete canvas.dataset.crosshairTime;
  }
  function hide() {
    for (const canvas of charts()) clearCanvas(canvas);
    hideLegacyTooltips();
    active = null;
    lastTimestamp = null;
  }
  function refreshSource() {
    if (!active) return null;
    if (active.canvas.isConnected) return active.canvas;
    // New metric cards replace their canvas during refresh. The renderer
    // supplies a stable semantic key before detaching the old canvas.
    if (active.sourceKey) {
      const replacement = charts().find(canvas => canvas._hoverSourceKey === active.sourceKey);
      if (replacement) return replacement;
    }
    return null;
  }
  function drawActive(canvas, timestamp, event) {
    const sourceState = stateFor(canvas);
    if (!sourceState) return;
    const rect = canvas.getBoundingClientRect();
    const px = (event.clientX - rect.left) * canvas.width / Math.max(1, rect.width);
    const py = (event.clientY - rect.top) * canvas.height / Math.max(1, rect.height);
    if (canvas._drawState) {
      canvas._drawState.hoverY = Math.max(sourceState.top,
        Math.min(sourceState.bottom, py));
    }
    const expanded = document.querySelector(".request-metric-card.is-expanded");
    for (const peer of charts()) {
      if (expanded && peer !== canvas) { clearCanvas(peer); continue; }
      const state = stateFor(peer);
      if (!state) { clearCanvas(peer); continue; }
      let overlay = overlays.get(peer);
      if (!overlay) {
        overlay = document.createElement("canvas");
        overlay.className = "unified-chart-overlay";
        peer.after(overlay); overlays.set(peer, overlay);
      }
      overlay._chart = peer;
      overlay.hidden = false;
      const peerRect = peer.getBoundingClientRect();
      overlay.width = peer.width; overlay.height = peer.height;
      overlay.style.width = `${peerRect.width}px`;
      overlay.style.height = `${peerRect.height}px`;
      overlay.style.left = `${peer.offsetLeft}px`;
      overlay.style.top = `${peer.offsetTop}px`;
      const ctx = overlay.getContext("2d");
      ctx.clearRect(0, 0, overlay.width, overlay.height);
      const x = state.left + (timestamp - state.t0) / Math.max(1e-9, state.t1 - state.t0) *
        (state.right - state.left);
      const y = peer === canvas ? py : (state.top + state.bottom) / 2;
      ctx.strokeStyle = "#e6edf3"; ctx.lineWidth = 1;
      ctx.setLineDash([4, 4]); ctx.globalAlpha = .8;
      ctx.beginPath(); ctx.moveTo(x, state.top); ctx.lineTo(x, state.bottom);
      ctx.moveTo(state.left, y); ctx.lineTo(state.right, y); ctx.stroke();
      peer.dataset.crosshairTime = String(timestamp);
      showTooltip(peer, state, timestamp, x, y);
    }
  }
  function hover(canvas, event) {
    if (!panelFor(canvas)) return;
    active = {canvas, event: {clientX: event.clientX, clientY: event.clientY},
      sourceKey: canvas._hoverSourceKey || null};
    hideLegacyTooltips();
    canvas.title = "";
    const sourceState = stateFor(canvas);
    if (!sourceState) return;
    const rect = canvas.getBoundingClientRect();
    const px = (event.clientX - rect.left) * canvas.width / Math.max(1, rect.width);
    const timestamp = sourceState.t0 + Math.max(0, Math.min(1,
      (px - sourceState.left) / Math.max(1, sourceState.right - sourceState.left))) *
      (sourceState.t1 - sourceState.t0);
    lastTimestamp = timestamp;
    drawActive(canvas, timestamp, active.event);
  }
  document.addEventListener("mousemove", event => {
    const canvas = event.target.closest?.("canvas");
    const panel = canvas && panelFor(canvas);
    if (canvas) canvas.onmousemove = null;
    if (canvas && panel && (canvas._chartHover || canvas._drawState)) hover(canvas, event);
    else if (active) hide();
  }, true);
  document.addEventListener("mouseout", event => {
    if (active && !active.canvas.contains(event.relatedTarget)) hide();
  }, true);
  document.addEventListener("scroll", () => { if (active) hide(); }, true);
  window.redrawUnifiedHover = () => {
    document.querySelectorAll(".unified-chart-tooltip, .unified-chart-overlay").forEach(el => {
      if (!el.isConnected || el._chart && !el._chart.isConnected) el.remove();
    });
    // The chart peer redraws before calling this hook. Reuse overlays and sync
    // their geometry even without hover; otherwise stale fixed dimensions can
    // widen the document after a mobile viewport resize.
    for (const canvas of charts()) {
      syncOverlay(canvas);
      if (!active) clearCanvas(canvas);
    }
    if (!active) return;
    const canvas = refreshSource();
    if (!canvas || !stateFor(canvas)) { hide(); return; }
    const previousCanvas = active.canvas;
    if (previousCanvas !== canvas) {
      const previousTip = tooltips.get(previousCanvas);
      if (previousTip) previousTip.hidden = true;
      const previousOverlay = overlays.get(previousCanvas);
      if (previousOverlay) previousOverlay.hidden = true;
    }
    const timestamp = lastTimestamp;
    active.canvas = canvas;
    canvas.onmousemove = null;
    hideLegacyTooltips();
    // Keep the absolute timestamp: data windows slide forward on every poll,
    // so recomputing it from pixels would make the tooltip jump between buckets.
    if (Number.isFinite(timestamp)) drawActive(canvas, timestamp, active.event);
  };
})();
// -- cell builders --------------------------------------------------------
function legendHTML(items) {
  return items.map(([color, text, alpha]) =>
    `<span><i class="legend-line" style="background:${color}${alpha == null ? "" : `;opacity:${alpha}`}"></i>${text}</span>`
  ).join("");
}
function cellHTML(c) {
  return `<div>
    <span class="label">${c.label}</span>
    ${c.legend ? `<span class="chart-legend">${c.legend}</span>` : ""}
    <strong>${c.value}</strong>
    <span>${c.sub || ""}</span>
    <canvas class="trend"></canvas>
    <span class="chart-label">${c.chartLabel || ""}</span>
  </div>`;
}
function addRequestMetricCards(panel, m, level) {
  const metrics = m.request_metrics;
  if (!metrics || !panel || typeof requestMetricCell !== "function" ||
      panel.classList.contains("is-collapsed")) return;
  const first = panel.querySelector(":scope > div");
  if (!first) return;
  let container = panel.querySelector(":scope > .request-metric-grid");
  if (!container) {
    container = document.createElement("div");
    container.className = "request-metric-grid";
    first.insertAdjacentElement("afterend", container);
  }
  // Refresh replaces the card canvases, but must not reset the reader's
  // formula disclosure state every two seconds.
  const formulaState = new Map([...container.children].map(item => [
    item.dataset.metricKind,
    item.querySelector(".request-metric-formula")?.open || false,
  ]));
  const expandedKind = document.body.classList.contains("request-metric-modal-open")
    ? container.querySelector(".request-metric-card.is-expanded")?.dataset.metricKind : null;
  container.innerHTML = ["gtps", "ttft", "tps"].map(kind =>
    requestMetricCell(kind, metrics, (m.request_series || {})[kind] || [], level)
  ).join("");
  [...container.children].forEach((item, index) => {
    const kind = ["gtps", "ttft", "tps"][index];
    item.dataset.metricKind = kind;
    item.querySelector("canvas")._hoverSourceKey =
      `${panel.id || panel.dataset.metrics || "metrics"}:${kind}`;
    const formula = item.querySelector(".request-metric-formula");
    if (formula && formulaState.get(kind)) formula.open = true;
    if (kind === expandedKind) item.classList.add("is-expanded");
    drawRequestMetricCell(item, kind, (m.request_series || {})[kind] || []);
  });
  if (typeof redrawUnifiedHover === "function") redrawUnifiedHover();
}
function raceEntry(model) {
  const settings = DATA && DATA.race_settings;
  const snapshot = settings && settings.snapshot;
  return snapshot && snapshot.models ? (snapshot.models[model] || null) : null;
}
function playgroundRaceModels() {
  const race = DATA && DATA.router && DATA.router.playground_race;
  const models = race && race.models;
  return models && typeof models === "object" ? models : null;
}
function playgroundRaceCount(model) {
  const models = playgroundRaceModels();
  if (!models) return null;
  const entry = models[model];
  if (!entry || typeof entry !== "object") {
    // The router materializes a model on its first race. No entry means no
    // recorded race request, not a missing stream count.
    return {races: 0, lanes: 0, recorded: false};
  }
  if (!Number.isFinite(entry.active_races) ||
      !Number.isFinite(entry.active_lanes)) {
    // Never substitute wrapper streams for an unavailable race counter.
    return {races: null, lanes: null, recorded: true};
  }
  return {races: entry.active_races, lanes: entry.active_lanes, recorded: true};
}
function playgroundProviderCounts(provider) {
  const models = playgroundRaceModels();
  if (!models) return null;
  let races = 0;
  let lanes = 0;
  let tracked = 0;
  for (const model of provider.models || []) {
    const entry = models[model.id];
    if (!entry || typeof entry !== "object") continue;
    if (!Number.isFinite(entry.active_races) ||
        !Number.isFinite(entry.active_lanes)) return null;
    races += entry.active_races;
    lanes += entry.active_lanes;
    tracked += 1;
  }
  return {races, lanes, tracked};
}
function raceNLabel(setting) {
  return setting && Number.isFinite(setting.lanes) ? `N=${setting.lanes}` : "N 未知";
}
function nimCells(m, level, providerLabel = "NIM API") {
  const who = level === "account" ? "账号" : level === "model" ? "模型" : "提供者";
  const short = providerShort(providerLabel);
  const cacheSub = level === "account" ? "本账号缓存输入 / 总输入"
    : level === "model" ? "本模型缓存输入 / 总输入" : "所有账号缓存输入 / 总输入";
  return [
    {label: `${who} 窗口吞吐 · ${windowLabel()}`, value: fmt(m.tps_window),
     sub: `tokens / 秒（${windowLabel()} 平均；按生成区间归属，结束后回填）`,
     points: seriesOf(m).tps, color: BLUE, chartType: "ttftCombo",
     ttftPoints: seriesOf(m).ttft,
     legend: legendHTML([[BLUE, "TPS · 左轴 tokens/s"], ["#d2a8ff", "TTFT · 右轴 ms / s"]]),
     chartLabel: `${trendLabel()} · 柱：TPS · 紫线：TTFT（按样本数加权，无样本不补零）`},
    {label: "正在处理 · 实时", value: fmtInt(m.inflight),
     sub: "单路上游流 / 请求（该 Provider 无竞速 lane）",
     points: seriesOf(m).active, color: BLUE, chartLabel: `${trendLabel()} · 桶末各节点并发之和（非采样累加）`},
    {label: "缓存命中率", value: fmtPct(m.cache_rate), sub: cacheSub,
     points: seriesOf(m).cache, color: CACHE_COLOR, fixedMax: 100, chartType: "line",
     chartLabel: `${trendLabel()} · 桶内缓存输入 / 总输入（按 Tokens 加权）`},
    {label: "满载转移", value: "–", sub: `${short} 不提供此指标`,
     points: [], color: OVERFLOW_COLOR, empty: "不适用", chartType: "line",
     chartLabel: "不适用 · 账号间不自动转移"},
    {label: `Tokens · ${windowLabel()}`, value: fmtTokens(tokSum(m)),
     sub: `输入 ${fmtTokens(m.tokens_window && m.tokens_window.input)} · 输出 ${fmtTokens(m.tokens_window && m.tokens_window.output)}`,
     lines: tokenLines(m, `${short} `),
     legend: legendHTML([[INPUT_COLOR, `${short} 输入`],
                         [OUTPUT_COLOR, `${short} 输出`],
                         [CUMULATIVE_COLOR, "累计（右轴）"]]),
     allowSingle: true, currentFmt: fmtTokens, cumulative: true,
     chartLabel: `${trendLabel()} · 柱：桶内输入/输出 Tokens 之和 · 线：累计（右轴）`},
    {label: `请求 / 错误 · ${windowLabel()}`, value: `${fmtInt(m.requests_window)} / ${fmtInt(m.errors_window)}`,
     sub: `成功率 ${successRate(m)} · 已接收请求 / 其中失败；实时上游流另列`,
     lines: requestLines(m, `${short} `),
     legend: legendHTML([[SUCCESS_COLOR, `${short} 非失败`],
                         [ERR_COLOR, `${short} 错误`],
                         [CUMULATIVE_COLOR, "累计（右轴）"]]),
     allowSingle: true, currentFmt: fmtInt, cumulative: true,
     chartLabel: `${trendLabel()} · 柱：桶内接收请求/失败之和 · 线：累计（右轴）`},
  ];
}
function pgCells(m, level, modelId) {
  const who = level === "model" ? "模型" : "提供者";
  const queued = (DATA.router || {}).queued_now || 0;
  const setting = raceEntry(modelId);
  const live = playgroundRaceCount(modelId);
  const nLabel = raceNLabel(setting);
  const stateNote = setting && !setting.enabled
    ? " · 竞速当前停用（既有请求收尾仍计入）"
    : "";
  const raceSub = live == null
    ? "Router 竞速指标不可用；不以 wrapper 流代替"
    : !live.recorded
      ? `Router 尚无该模型竞速计数（当前 0） · ${nLabel}`
      : live.races == null
        ? "Router active_races 字段缺失，无法计数"
        : `Router active_races · ${nLabel}`;
  const laneSub = live == null
    ? "Router 竞速指标不可用；不以 wrapper 流代替"
    : !live.recorded
      ? `Router 尚无该模型 lane 计数（当前 0） · ${nLabel}`
      : live.lanes == null
        ? "Router active_lanes 字段缺失，无法计数"
        : `Router active_lanes · 每请求最多 ${nLabel} · 含失败/清理 lane`;
  return [
    {label: `${who} 窗口吞吐 · ${windowLabel()}`, value: fmt(m.tps_window), sub: `tokens / 秒（${windowLabel()} 平均）`,
     points: seriesOf(m).tps, color: BLUE, chartType: "ttftCombo",
     ttftPoints: seriesOf(m).ttft,
     legend: legendHTML([[BLUE, "TPS · 左轴 tokens/s"], ["#d2a8ff", "TTFT · 右轴 ms / s"]]),
     chartLabel: `${trendLabel()} · 柱：TPS · 紫线：TTFT（按样本数加权，无样本不补零）`},
    {label: "客户端请求（竞速） · 实时", value: fmtInt(live && live.races),
     sub: `${raceSub}${stateNote}`, empty: "实时计数 · 无历史"},
    {label: "竞速 lane · 实时", value: fmtInt(live && live.lanes),
     sub: `${laneSub}${stateNote}`, empty: "实时计数 · 无历史"},
    {label: "上游流 · 实时", value: fmtInt(m.inflight),
     sub: `wrapper active_streams · ${nLabel} 竞速时含多条 lane/失败流，非请求数`
       + (queued > 0 ? ` · router 全局排队 ${queued}` : "") + wrapperQueueBadge(),
     points: seriesOf(m).active, color: BLUE,
     chartLabel: `${trendLabel()} · 桶末各节点 wrapper 流之和（非请求数）`},
    {label: "缓存命中率", value: fmtPct(m.cache_rate), sub: "缓存输入 / 总输入（仅 Playground 上报）",
     points: seriesOf(m).cache, color: CACHE_COLOR, fixedMax: 100, chartType: "line",
     chartLabel: `${trendLabel()} · 桶内缓存输入 / 总输入（按 Tokens 加权）`},
    {label: `满载转移 · ${windowLabel()}`, value: fmtInt(m.overflow_routes), sub: "窗口内新增次数",
     points: overflowPoints(m), color: OVERFLOW_COLOR, currentFmt: fmtInt, chartType: "line",
     chartLabel: `${trendLabel()} · 桶内新增转移次数之和`},
    {label: `Tokens · ${windowLabel()}`, value: fmtTokens(tokSum(m)),
     sub: `输入 ${fmtTokens(m.tokens_window && m.tokens_window.input)} · 输出 ${fmtTokens(m.tokens_window && m.tokens_window.output)}`,
     lines: tokenLines(m), legend: comboLegend(true),
     allowSingle: true, currentFmt: fmtTokens, cumulative: true,
     chartLabel: `${trendLabel()} · 柱：桶内输入/输出 Tokens 之和 · 线：累计（右轴）`},
    {label: `请求 / 错误 · ${windowLabel()}`, value: `${fmtInt(m.requests_window)} / ${fmtInt(m.errors_window)}`,
     sub: `成功率 ${successRate(m)} · 已接收请求 / 其中失败；实时客户端竞速 / lane / 上游流另列`,
     lines: requestLines(m), legend: comboLegend(false),
     allowSingle: true, currentFmt: fmtInt, cumulative: true,
     chartLabel: `${trendLabel()} · 柱：桶内接收请求/失败之和 · 线：累计（右轴）`},
  ];
}

function drawCells(panel, cells) {
  if (panel.dataset.cellKey !== "expanded") {
    panel.innerHTML = cells.map(cellHTML).join("");
    panel.dataset.cellKey = "expanded";
  }
  const items = panel.querySelectorAll(":scope > div:not(.request-metric-grid)");
  cells.forEach((c, i) => {
    const item = items[i];
    if (!item) return;
    item.querySelector(".label").textContent = c.label;
    item.querySelector("strong").textContent = c.value;
    item.querySelector(":scope > span:not(.label):not(.chart-label):not(.chart-legend)").textContent = c.sub || "";
    item.querySelector(".chart-label").textContent = c.chartLabel || "";
  });
  const canvases = panel.querySelectorAll(
    ":scope > div:not(.request-metric-grid) > canvas:not(.unified-chart-overlay)");
  cells.forEach((c, i) => {
    const cv = canvases[i];
    if (!cv) return;
    const bucketS = c.bucketS || (DATA.window || {}).bucket_s || 1;
    const now = c.asOf ?? DATA.now;
    const chartStart = Math.floor((now - windowSeconds()) / bucketS) * bucketS;
    const chartEnd = c.liveBucket ? Math.floor(now / bucketS) * bucketS + bucketS : chartStart + windowSeconds();
    const opts = {fixedMax: c.fixedMax, emptyText: c.empty, currentFmt: c.currentFmt,
                  cumulative: c.cumulative,
                  windowStart: chartStart, windowEnd: chartEnd};
    const lines = (c.lines || [{name: "TPS", values: c.points || [], color: c.color || BLUE}])
      .map(l => ({...l, values: (l.values || []).filter(p =>
                  p[1] != null && p[0] >= chartStart && p[0] < chartEnd),
                  alwaysVisible: c.allowSingle}));
    const enough = c.allowSingle ? 1 : 2;
    const ttftSamplePoints = Array.isArray(c.ttftPoints) &&
      c.ttftPoints.length && Array.isArray(c.ttftPoints[0])
      ? c.ttftPoints
      : (c.ttftPoints || []).flatMap(series => series.values || []);
    const comboHasPoints = c.chartType === "ttftCombo" && (
      lines.some(l => l.values.length) || ttftSamplePoints.length);
    cv.classList.toggle("is-empty", c.chartType === "ttftCombo"
      ? !comboHasPoints : !lines.some(l => l.values.length >= enough));
    cv.setAttribute("role", "img");
    const chartType = c.chartType === "ttftCombo" ? "TPS 柱状图 + TTFT 右轴折线图"
      : c.chartType === "line" ? "折线图"
      : c.cumulative ? "柱状图 + 右轴累计折线" : "堆叠柱状图";
    cv.setAttribute("aria-label", `${c.label}${chartType}`);
    if (c.chartType === "ttftCombo") {
      drawTtftCombo(cv, lines, c.ttftPoints || [], opts);
    } else if (c.chartType === "line") drawLines(cv, lines, opts);
    else drawStackedBars(cv, lines, opts);
  });
}

// -- topology -------------------------------------------------------------
function sectionId(kind, id) { return `section-${kind}-${id.replace(/[^a-zA-Z0-9_-]/g, "-")}`; }
function navLink(id, label, icon, nested = false) {
  return `<a class="nav-link ${nested ? "model-nav-link" : ""}" href="#${id}" title="${label}">
    <span class="nav-icon" aria-hidden="true">${icon}</span><span class="nav-label">${label}</span>
  </a>`;
}
function renderProviderNav(providers) {
  document.getElementById("provider-nav").innerHTML = providers.map(p => {
    const modelLinks = p.models.map((m, i) =>
      navLink(sectionId("model", m.scope), m.label, i + 1, true)
    ).join("");
    const icon = p.id === "nim" ? "N" : p.id === "opencode-go" ? "G" : "P";
    return `<div>${navLink(sectionId("provider", p.id), p.label, icon)}
      <div class="model-nav">${modelLinks}</div></div>`;
  }).join("");
}
function supportsNetworkProxy(provider) {
  return provider === "nim" || provider === "opencode-go";
}

let networkProxy = null;
let networkProxyPending = false;
let networkProxyReading = false;
let networkProxyRevision = 0;
const networkProxyInput = document.getElementById("network-proxy-url");
const networkProxyStatus = document.getElementById("network-proxy-status");

function renderNetworkProxy() {
  const enabled = new Set(networkProxy?.models || []);
  for (const button of document.querySelectorAll("[data-network-model], [data-network-batch]")) {
    button.disabled = networkProxyPending || !networkProxy?.configured;
    if (button.dataset.networkModel) {
      const on = enabled.has(button.dataset.networkModel);
      button.textContent = networkProxy ? (on ? "代理 · 开启" : "代理 · 关闭") : "代理 · 状态未知";
      button.setAttribute("aria-pressed", String(on));
    }
  }
  for (const button of document.querySelectorAll("#network-proxy-form button, #network-proxy-form select")) {
    button.disabled = networkProxyPending;
  }
}

async function requestNetworkProxy(payload) {
  const options = payload ? {
    method: "POST",
    headers: {"content-type": "application/json"},
    body: JSON.stringify(payload),
  } : {};
  const response = await fetch("/api/network-proxy", options);
  const result = await response.json();
  if (!response.ok) throw new Error(result.error?.message || result.error || "代理操作失败");
  return result;
}

function showNetworkProxyStatus(message = "") {
  const endpoint = networkProxy?.endpoint;
  networkProxyStatus.textContent = [
    !networkProxy ? "代理设置不可用" : endpoint ? "已配置 " + endpoint : "未配置代理",
    message,
  ].filter(Boolean).join(" · ");
}

async function changeNetworkProxy(payload) {
  if (networkProxyPending) return;
  networkProxyPending = true;
  networkProxyRevision++;
  const testContext = payload.action === "test"
    ? `${payload.url ? "未保存的地址" : "已保存的地址"} · ${payload.provider === "nim" ? "NVIDIA NIM" : "OpenCode Go"} · `
    : "";
  renderNetworkProxy();
  try {
    const result = await requestNetworkProxy(payload);
    if (payload.action === "test") {
      showNetworkProxyStatus(`${testContext}连接成功 · ${result.latency_ms} ms · HTTP ${result.status}`);
    } else {
      networkProxy = result;
      if (["save", "clear"].includes(payload.action)) networkProxyInput.value = "";
      showNetworkProxyStatus("已保存");
    }
  } catch (error) {
    showNetworkProxyStatus(testContext + error.message);
    document.getElementById("network-proxy").open = true;
  } finally {
    networkProxyPending = false;
    renderNetworkProxy();
  }
}

document.getElementById("network-proxy-form").addEventListener("submit", event => {
  event.preventDefault();
  changeNetworkProxy({action: "save", url: networkProxyInput.value.trim()});
});

document.addEventListener("click", event => {
  const button = event.target.closest("[data-network-action], [data-network-model], [data-network-batch]");
  if (!button) return;
  const {networkAction, networkModel, networkBatch, networkProvider} = button.dataset;
  if (networkAction === "test") {
    changeNetworkProxy({
      action: "test",
      url: networkProxyInput.value.trim() || null,
      provider: document.getElementById("network-proxy-test-provider").value,
    });
  } else if (networkAction === "clear") {
    if (window.confirm("清除代理地址并关闭所有模型的代理？")) changeNetworkProxy({action: "clear"});
  } else if (networkModel) {
    changeNetworkProxy({action: "model", provider: networkProvider, model: networkModel,
                        enabled: !networkProxy?.models.includes(networkModel)});
  } else {
    changeNetworkProxy({action: "provider", provider: networkProvider, enabled: networkBatch === "on"});
  }
});

async function refreshNetworkProxy() {
  if (networkProxyPending || networkProxyReading) return;
  networkProxyReading = true;
  const revision = networkProxyRevision;
  try {
    const snapshot = await requestNetworkProxy();
    if (revision === networkProxyRevision && JSON.stringify(snapshot) !== JSON.stringify(networkProxy)) {
      networkProxy = snapshot;
      showNetworkProxyStatus();
      renderNetworkProxy();
    }
  } catch (error) {
    if (revision === networkProxyRevision) {
      networkProxy = null;
      showNetworkProxyStatus(error.message);
      renderNetworkProxy();
    }
  } finally {
    networkProxyReading = false;
  }
}
refreshNetworkProxy();
setInterval(() => {
  if (!document.hidden) refreshNetworkProxy();
}, 10000);

function providerHTML(p) {
  const collapsed = state.collapsedProviders.has(p.id);
  const isNode = p.models.length && p.models[0].leaves.length &&
                 p.models[0].leaves[0].kind === "node";
  const count = p.models.reduce((a, m) => a + m.leaves.length, 0);
  const sub = p.id === "nim"
    ? `${p.models.length} 个模型 · ${p.accounts} 个 API 账号`
    : p.id === "opencode-go"
      ? `${p.models.length} 个模型 · ${p.accounts} 个 API 凭据`
      : `${p.models.length} 个模型 · ${count} ${isNode ? "个节点" : "个账号"}`;
  return `<article class="provider ${collapsed ? "is-collapsed" : ""}" id="${sectionId("provider", p.id)}" data-provider="${p.id}">
    <div class="provider-heading">
      <div><h2>${p.label}</h2><p class="sub">${sub}</p></div>
      <div class="provider-summary">
        <span>窗口吞吐 · <span data-window-label>5min</span><strong data-ps="tps">–</strong></span>
        ${p.id === "playground"
          ? `<span title="Router active_races：仅竞速分支的客户端请求，不含 lane/流">客户端请求（竞速） · 实时<strong data-ps="active-races">–</strong></span>
        <span title="Router active_lanes：每请求最多 N 条，可含失败/清理 lane">竞速 lane · 实时<strong data-ps="active-lanes">–</strong></span>
        <span title="wrapper active_streams：含 lane/失败流，不等于请求数">上游流 · 实时<strong data-ps="active-streams">–</strong></span>`
          : `<span title="wrapper active_streams；单路请求">正在处理 · 实时<strong data-ps="active">–</strong></span>`}
        <span>Tokens · <span data-window-label>5min</span><strong data-ps="tokens">–</strong></span>
        <span>请求 / 错误 · <span data-window-label>5min</span><strong data-ps="reqs">–</strong></span>
        <span class="probe-summary">检测 TPS / TTFT · <span data-window-label>5min</span><strong data-ps="probe-tps">–</strong><span class="sub"> / </span><strong data-ps="probe-ttft">–</strong></span>
      </div>
      <div class="provider-actions">
        ${supportsNetworkProxy(p.id) && p.models.length ? `
          <button class="expand" type="button" data-network-batch="on" data-network-provider="${p.id}">全部开启代理</button>
          <button class="expand" type="button" data-network-batch="off" data-network-provider="${p.id}">全部关闭代理</button>` : ""}
        ${p.id === "nim" ? `<a class="expand provider-settings-link" href="/nim-settings.html">Provider 设置</a>` : ""}
        ${p.id === "opencode-go" ? `<a class="expand provider-settings-link" href="/opencode-go-settings.html">Provider 设置</a>` : ""}
        <button class="expand provider-toggle" type="button" aria-expanded="${!collapsed}"
                data-provider-toggle="${p.id}">${collapsed ? "展开 provider ▸" : "收起 provider ▴"}</button>
      </div>
    </div>
    <div class="provider-body">${p.models.map(m => modelHTML(m, p.id)).join("")}</div>
  </article>`;
}
function modelHealthHTML(m) {
  const h = m.health;
  if (!h || !h.total_accounts) return "";
  if (h.pool_exhausted) {
    const next = h.next_recovery_in_s != null ? ` · 距下次恢复探测 ${formatCoverage(h.next_recovery_in_s)}` : "";
    return `<div class="model-health-banner pool-exhausted">
      <span class="dot down"></span><strong>全账号冷却</strong> · ${h.cooling_accounts}/${h.total_accounts} 个账号限流中，自动路由已暂停${next}
    </div>`;
  }
  if (h.cooling_accounts > 0) {
    return `<div class="model-health-banner cooling">
      <span class="dot warn"></span>${h.cooling_accounts}/${h.total_accounts} 个账号限流中 · 其余账号正常
    </div>`;
  }
  // No account cooling, but the model probe may still report an upstream or
  // auth failure — do not equate "not rate limited" with "healthy".
  if (h.probe_status === "unhealthy") {
    return `<div class="model-health-banner cooling">
      <span class="dot warn"></span>${h.total_accounts} 个账号未限流 · 探测异常${h.probe_error ? `：${esc(h.probe_error)}` : ""}
    </div>`;
  }
  return `<div class="model-health-banner healthy">
    <span class="dot ok"></span>${h.total_accounts} 个账号全部可用
  </div>`;
}
function modelHTML(m, providerId) {
  const isNode = m.leaves.length && m.leaves[0].kind === "node";
  const accountWord = m.account_kind === "credential" ? "凭据" : "账号";
  const metricsOpen = state.openModelMetrics.has(m.scope);
  const accountsCollapsed = state.collapsedAccounts.has(m.scope);
  const hasLeaves = m.leaves.length > 0;
  return `<article class="model-card" id="${sectionId("model", m.scope)}" data-model="${m.scope}">
    <div class="model-header">
      <div><h3>${m.label}</h3><p class="sub">${m.id} · ${hasLeaves ? `${m.leaves.length} ${isNode ? "个节点" : `个${accountWord}`}` : "受管模型"}</p></div>
      <div>
        ${supportsNetworkProxy(providerId) ? `<button class="expand" type="button"
          data-network-model="${esc(m.id)}" data-network-provider="${providerId}">代理</button>` : ""}
        <div class="model-smoke" data-model-smoke="${esc(m.id)}"
             data-smoke-provider="${esc(providerId || "")}"></div>
        ${hasLeaves ? `<button class="expand metric-toggle" type="button" aria-expanded="${metricsOpen}"
                data-metrics-toggle="${m.scope}">${metricsOpen ? "收起指标 ▴" : "展开指标 ▾"}</button>
        <button class="expand accounts-toggle" type="button" aria-expanded="${!accountsCollapsed}"
                data-accounts-toggle="${m.scope}">${accountsCollapsed ? "展开列表 ▸" : "收起列表 ▾"}</button>` : ""}
      </div>
    </div>
    <div class="model-health" data-model-health="${m.scope}">${modelHealthHTML(m)}</div>
    <div class="model-lifecycle" data-model-lifecycle="${m.scope}"></div>
    ${isNode ? `<div data-nebula-alert="${esc(m.scope)}">${nebulaAlertHTML(m)}</div>` : ""}
    ${providerId === "playground" ? `<div class="model-race" data-model-race="${esc(m.id)}"></div>` : ""}
    ${hasLeaves ? `<div class="metrics ${metricsOpen ? "" : "is-collapsed"}" data-metrics="${m.scope}"></div>
    <div class="accounts table-wrap" data-accounts-body="${m.scope}" ${accountsCollapsed ? "hidden" : ""}>
      <table class="account-table">
        <thead><tr>
          <th>${isNode ? "节点" : accountWord}</th><th>状态</th><th>${isNode ? "上游流 · 实时" : "正在处理 · 实时"}</th>
          <th>窗口吞吐 · <span data-window-label>5min</span></th>
          <th>TPS 检测<br><span class="sub">业务窗口聚合</span></th>
          <th>TTFT<br><span class="sub">业务 · 样本加权</span></th>
          <th>请求 · <span data-window-label>5min</span></th><th>错误 · <span data-window-label>5min</span></th>
          <th>Tokens · <span data-window-label>5min</span>（输入/输出）</th><th>TPS + TTFT 趋势 · <span data-window-label>5min</span><br><span class="sub">左 tokens/s · 右 ms / s</span></th><th>最近错误</th>
        </tr></thead>
        <tbody></tbody>
      </table>
    </div>` : ""}
  </article>`;
}
function renderTopology(data) {
  const sig = JSON.stringify(data.providers.map(p => [
    p.id, p.accounts, p.models.map(m => [m.id, m.leaves.map(l => l.id)]),
  ]));
  const root = document.getElementById("providers");
  if (sig === state.topology) return;
  state.topology = sig;
  root.innerHTML = data.providers.map(providerHTML).join("");
  renderProviderNav(data.providers);
  renderNetworkProxy();
}

// -- independent Images summary ------------------------------------------
function renderImages(images) {
  const root = document.getElementById("images-overview");
  if (!root) return;
  if (!images || images.ok === false) {
    root.innerHTML = `<p class="control-offline" style="padding:0">Images Provider 不可用：${esc(images && images.error || "尚未连接")}</p>`;
    return;
  }
  const current = images.state || {};
  const metrics = images.metrics || {};
  const resources = images.resources || {};
  const models = (current.models || []).filter(model => (model.capabilities || {}).available);
  const pages = current.pages || [];
  const pageByModel = new Map(models.map(model => [model.id, pages.filter(page => page.model === model.id)]));
  const available = models.length;
  const enabled = pages.filter(page => page.enabled !== false).length;
  const frozen = pages.filter(page => page.frozen).length;
  const running = metrics.running_requests ?? metrics.active_requests ?? current.active_requests;
  const waiting = metrics.waiting_requests ?? 0;
  const facts = [
    ["可用模型", `${available}`],
    ["并行 worker", `${current.parallelism || 1}`],
    ["启用 / 冻结页面", `${enabled} / ${frozen}`],
    ["成功 / 总请求", `${fmtInt(metrics.successes_total)} / ${fmtInt(metrics.requests_total)}`],
    ["生成图片", fmtInt(metrics.images_total)],
    ["正在生成 / 等待队列", `${fmtInt(running)} / ${fmtInt(waiting)}`],
    ["平均 / P90 时延", `${metrics.mean_s == null ? "–" : metrics.mean_s + " s"} / ${metrics.p90_s == null ? "–" : metrics.p90_s + " s"}`],
  ];
  const modelRows = models.map(model => {
    const caps = model.capabilities || {};
    const copies = pageByModel.get(model.id) || [];
    const pageEnabled = copies.some(page => page.enabled !== false);
    const pageFrozen = copies.length > 0 && copies.every(page => page.frozen);
    const status = !pageEnabled ? "已停用" : pageFrozen ? "空闲冻结" : "已启用";
    return `<div style="padding:10px 0;border-top:1px solid #21262d"><strong>${esc(model.label || model.id)}</strong>
      <span class="sub"> · ${esc(status)} · 可生成 · 可编辑内置图 ${fmtInt(caps.predefined_images)} 张 · 不可编辑任意图片</span></div>`;
  }).join("");
  root.innerHTML = `<p class="sub">${esc(current.node || "独立节点")} · 独立浏览器 worker · 同步 HTTP，真正并行执行</p>
    <div class="provider-summary" style="margin:12px 0 16px">${facts.map(([label, value]) =>
      `<span>${label}<strong>${value}</strong></span>`).join("")}</div>
    ${modelRows}
    <p class="sub" style="margin-top:12px">CPU ${resources.cpu_percent ?? "–"}% · PSS ${resources.pss_mb ?? "–"} MiB · USS ${resources.uss_mb ?? "–"} MiB · RSS ${resources.rss_mb ?? "–"} MiB · ${fmtInt(resources.processes)} 个进程</p>
    <p class="sub">${resources.peak_scope ? "组件峰值之和（非同一时刻）" : "峰值（自进程启动）"}：PSS ${resources.peak_pss_mb ?? "–"} MiB · USS ${resources.peak_uss_mb ?? "–"} MiB · RSS ${resources.peak_rss_mb ?? "–"} MiB${resources.complete === false ? " · 数据不完整：部分 worker 资源不可用" : ""}。PSS 分摊共享页；RSS 包含共享页重复计数。</p>`;
}

// -- lifecycle controls ---------------------------------------------------
const CONTROL_PHASES = {
  disabled: "已停用", preparing: "准备中", ready: "本地可用",
  degraded: "降级运行", unavailable: "不可用 · 恢复中",
  draining: "停用中", blocked: "阻塞，等待人工重试",
};
const NODE_PHASES = {
  disabled: "已停用", idle: "等待", waiting: "等待", preparing: "准备资源",
  starting_wrapper: "启动 wrapper", validating: "真实请求验收",
  observing: "稳定观察", ready: "可用", retry_wait: "等待重试",
  blocked: "阻塞",
};
function controlSig(control) {
  return JSON.stringify((control.models || []).map(m => [
    m.id, m.enabled, m.phase,
    (m.operation || {}).id, (m.operation || {}).active,
    (m.operation || {}).message,
    (m.nodes || []).map(n => [n.id, n.phase, n.error, n.next_retry_ts, n.request_warning, n.validation_warning]),
  ]));
}
function modelControlHTML(model, globalError) {
  const op = model.operation || {};
  const active = Boolean(op.active);
  const nodes = model.nodes || [];
  const ready = nodes.filter(n => n.phase === "ready").length;
  const phase = ["ready", "degraded"].includes(model.phase)
    ? `本地可用 ${ready}/${nodes.length}` : CONTROL_PHASES[model.phase] || model.phase || "未知";
  const warnings = {timeout: "超时", capacity: "容量不足", upstream_5xx: "上游 5xx"};
  const chips = nodes.map(node => {
    const cls = esc(node.phase || "waiting");
    const warning = warnings[node.request_warning || node.validation_warning];
    const label = warning ? `可用 · ${node.request_warning ? "近期请求" : "上次验证"}${warning}`
      : NODE_PHASES[node.phase] || node.phase || "未知";
    const detail = node.error ? `${node.id}: ${node.error}` : `${node.id}: ${label}`;
    return `<span class="node-chip ${cls}" title="${esc(detail)}">
      <span class="dot ${warning ? "warn" : node.phase === "ready" ? "ok" :
        node.phase === "blocked" ? "down" :
        node.phase === "disabled" ? "" : "warn"}"></span>
      ${esc(node.label || node.id)} · ${esc(label)}</span>`;
  }).join("");
  const error = nodes.map(n => n.error).filter(Boolean)[0] || globalError || "";
  const blocked = nodes.some(n => n.phase === "blocked");
  const action = model.enabled ? "disable" : "enable";
  const actionLabel = active ? "处理中…" : (model.enabled ? "停用" : "启用");
  const canRestart = model.enabled && !active &&
    ["ready", "degraded"].includes(model.phase);
  return `<div class="model-lifecycle-row" data-control-model="${esc(model.id)}">
    <div class="model-lifecycle-status"><span class="dot ${model.phase === "ready" ? "ok" :
      model.phase === "blocked" ? "down" :
      model.phase === "disabled" ? "" : "warn"}"></span>${esc(phase)}
      <span class="sub">${model.enabled ? "期望启用" : "期望停用"}${active && op.message ? " · " + esc(op.message) : ""}</span></div>
    <div class="node-chips">${chips}</div>
    <div class="control-actions">
      ${blocked && model.enabled ? `<button class="control-toggle" type="button"
        data-control-action="retry" data-control-model="${esc(model.id)}">重试</button>` : ""}
      <button class="control-toggle restart" type="button"
        data-control-action="restart" data-control-model="${esc(model.id)}"
        title="${canRestart ? "停用后重新启用该模型" : "仅 ready / degraded 且无进行中操作时可重启"}"
        ${canRestart ? "" : "disabled"}>重启</button>
      <button class="control-toggle ${action === "disable" ? "disable" : ""}" type="button"
        data-control-action="${action}" data-control-model="${esc(model.id)}"
        ${active ? "disabled" : ""}>${actionLabel}</button>
    </div>
  </div>
  ${error ? `<p class="control-error">${esc(error)}</p>` : ""}`;
}
function renderControl(control) {
  const slots = [...document.querySelectorAll("[data-model-lifecycle]")];
  const byScope = new Map(
    (control.models || []).map(model => [`playground|${model.id}`, model])
  );
  for (const slot of slots) {
    const model = byScope.get(slot.dataset.modelLifecycle);
    let sig, html;
    if (!control || control.ok === false) {
      const message = control && control.error ? control.error : "控制器未连接";
      sig = `offline:${message}`;
      html = `<p class="control-offline">生命周期控制器不可用：${esc(message)}</p>`;
    } else if (!model) {
      sig = "absent";
      html = "";
    } else {
      sig = JSON.stringify(controlSig({models: [model]}));
      html = modelControlHTML(model, control.error);
    }
    if (sig !== slot.dataset.sig) {
      slot.innerHTML = html;
      slot.dataset.sig = sig;
    }
  }
}
// -- Playground race settings ---------------------------------------------
const raceBusy = new Set();
const raceErrors = new Map();
const smokeErrors = new Map();
function resultError(result, fallback) {
  if (!result) return fallback;
  if (typeof result.error === "string") return result.error;
  if (result.error && typeof result.error.message === "string") return result.error.message;
  if (typeof result.message === "string") return result.message;
  return fallback;
}
function raceControlHTML(model) {
  const settings = (DATA && DATA.race_settings) || {};
  const entry = raceEntry(model);
  const error = raceErrors.get(model) || (settings.ok === false ? settings.error : null);
  if (!entry) {
    const why = settings.ok === false
      ? `竞速设置不可用：${esc(settings.error || "无法读取")}`
      : "该模型没有竞速设置项";
    return `<div class="race-row"><span class="race-note">${why}</span></div>`;
  }
  const job = (DATA && DATA.smoke && DATA.smoke.job) || {};
  const locked = Boolean(
    DATA && DATA.smoke && DATA.smoke.running &&
    job.provider === "playground" && job.model === model
  );
  const busy = raceBusy.has(model);
  const disabled = locked || busy;
  const note = entry.enabled
    ? `<span class="race-note race-on">已启用 · 新请求最多 ${entry.lanes} 路 · scope=${esc(entry.scope || "canary")}；运行中的请求不重启</span>`
    : `<span class="race-note">已停用 · 新请求单路（保留 N=${entry.lanes}）</span>`;
  const lockNote = locked ? `<span class="race-note">Smoke 运行中，竞速设置已锁定</span>` : "";
  return `<div class="race-row">
    <label><input type="checkbox" data-race-enabled="${esc(model)}"
      ${entry.enabled ? "checked" : ""} ${disabled ? "disabled" : ""}>请求竞速</label>
    <label>N <select data-race-lanes="${esc(model)}" ${disabled ? "disabled" : ""}>
      ${[2, 3, 4, 5].map(n => `<option value="${n}" ${n === entry.lanes ? "selected" : ""}>${n}</option>`).join("")}
    </select></label>
    ${note}${lockNote}
  </div>${error ? `<p class="race-error">${esc(error)}</p>` : ""}`;
}
function renderRace(data) {
  for (const slot of document.querySelectorAll("[data-model-race]")) {
    const html = raceControlHTML(slot.dataset.modelRace);
    if (slot.dataset.sig !== html) {
      slot.innerHTML = html;
      slot.dataset.sig = html;
    }
  }
}
async function raceChange(model, change) {
  const entry = raceEntry(model);
  if (!entry || raceBusy.has(model)) return;
  const payload = {
    action: "set_model", model,
    enabled: change.enabled == null ? entry.enabled : change.enabled,
    lanes: change.lanes == null ? entry.lanes : change.lanes,
    admission: entry.admission || "degraded",
    scope: entry.scope || "canary",
  };
  raceBusy.add(model);
  raceErrors.delete(model);
  renderRace(DATA || {});
  try {
    const response = await fetch("/api/playground-race/settings", {
      method: "POST", headers: {"content-type": "application/json"},
      body: JSON.stringify(payload),
    });
    const result = await response.json().catch(() => null);
    if (!response.ok || !result || !result.models) {
      throw new Error(resultError(result, `HTTP ${response.status}`));
    }
    if (DATA && DATA.race_settings) {
      DATA.race_settings.snapshot = result;
      DATA.race_settings.ok = true;
      DATA.race_settings.error = null;
    }
  } catch (err) {
    raceErrors.set(model, `保存失败：${err.message || err}`);
  } finally {
    raceBusy.delete(model);
    renderRace(DATA || {});
    tick();
  }
}

// -- smoke runs ------------------------------------------------------------
function smokeSummaryHTML(model, latest) {
  if (!latest) return "";
  const req = latest.requests || {};
  const ttft = latest.ttft_ms || {};
  const status = latest.status === "completed" ? "完成"
    : latest.status === "cancelled" ? "已取消"
    : latest.status === "failed" ? "失败" : (latest.status || "未知");
  const bits = [`<strong>上次 Smoke ${status}</strong>`,
    `${req.succeeded ?? 0}/${req.completed ?? 0} 成功`];
  if (latest.mode && latest.mode !== "race") bits.push("单路基线");
  if (ttft.p50 != null) bits.push(`TTFT p50 ${fmt(ttft.p50)} ms`);
  if (latest.tps != null) bits.push(`${fmt(latest.tps)} tok/s`);
  if (latest.gtps != null) bits.push(`GTPS ${fmt(latest.gtps)}`);
  if (latest.completion_tokens == null) bits.push("usage 缺失");
  const race = latest.race;
  if (race && race.available) {
    bits.push(`尝试 ${race.attempts}`);
    const winners = Object.entries(race.nodes || {})
      .filter(([, node]) => node.wins > 0)
      .map(([name, node]) => `${name} ${Math.round((node.win_share || 0) * 100)}%`);
    if (race.settings && race.settings.scope) {
      bits.push(`scope ${race.settings.scope}`);
    }
    if (winners.length) bits.push(`胜出 ${winners.join(" / ")}`);
  }
  const link = latest.run_id
    ? ` · <a class="smoke-link" download href="/api/smoke/runs/${encodeURIComponent(model)}/${latest.run_id}/download">下载 JSON</a>`
    : "";
  return `<div class="smoke-status">${bits.join(" · ")}${link}</div>`;
}
function smokeBlockHTML(model, provider) {
  const smoke = (DATA && DATA.smoke) || {};
  const job = smoke.job || null;
  const running = Boolean(smoke.running && job);
  const error = smokeErrors.get(model);
  const latest = (smoke.latest || {})[model];
  let controls;
  if (running) {
    if (job.model === model) {
      const total = job.total || 20;
      const pct = total ? Math.round((job.completed / total) * 100) : 0;
      const mode = job.mode === "race" ? `竞速 ${((job.race_settings || {}).lanes || "")} 路`
        : "单路基线";
      controls = `<div class="smoke-bar" title="${job.completed}/${total}"><i style="width:${pct}%"></i></div>
        <span class="smoke-status">客户端请求 ${job.completed}/${total} · ${esc(mode)}</span>
        <button class="smoke-button smoke-cancel" type="button" data-smoke-cancel="${job.run_id}">取消</button>`;
    } else {
      controls = `<button class="smoke-button" type="button" disabled>Smoke 运行中</button>
        <span class="smoke-status">等待当前 Smoke 完成</span>`;
    }
  } else {
    controls = `<button class="smoke-button" type="button"
      data-smoke-start="${esc(model)}" data-smoke-provider="${esc(provider)}">Smoke 20</button>`;
  }
  return `<div class="smoke-block">${controls}${smokeSummaryHTML(model, latest)}
    ${error ? `<div class="smoke-status smoke-error">${esc(error)}</div>` : ""}</div>`;
}
function renderSmoke(data) {
  for (const slot of document.querySelectorAll("[data-model-smoke]")) {
    const html = smokeBlockHTML(slot.dataset.modelSmoke, slot.dataset.smokeProvider);
    if (slot.dataset.sig !== html) {
      slot.innerHTML = html;
      slot.dataset.sig = html;
    }
  }
}
function smokeConfirm(model, provider) {
  let route;
  if (provider !== "playground") {
    route = "单路（该 Provider 不支持竞速）";
  } else {
    const entry = raceEntry(model);
    if (!entry) {
      route = "竞速状态未知（设置不可用）";
    } else if (!entry.enabled) {
      route = `单路基线（竞速未启用，保留 N=${entry.lanes}）`;
    } else {
      const scope = entry.scope || "canary";
      route = scope === "canary"
        ? `竞速 ${entry.lanes} 路 · scope=canary（Smoke 显式发送 x-nim-race-canary: 1）`
        : `竞速 ${entry.lanes} 路 · scope=all`;
    }
  }
  return confirm(`Smoke 测试 ${model}\n当前：${route}\n固定参数：20 个请求 · stream=true · temperature=0 · max_tokens=32 · 并发 3 · 客户端无重试\n开始？`);
}
async function smokeStart(model, provider) {
  if (!smokeConfirm(model, provider)) return;
  smokeErrors.delete(model);
  try {
    const response = await fetch("/api/smoke", {
      method: "POST", headers: {"content-type": "application/json"},
      body: JSON.stringify({model}),
    });
    const result = await response.json().catch(() => null);
    if (!response.ok || !result || result.ok === false) {
      throw new Error(resultError(result, `HTTP ${response.status}`));
    }
  } catch (err) {
    smokeErrors.set(model, `Smoke 启动失败：${err.message || err}`);
  }
  renderSmoke(DATA || {});
  tick();
}
async function smokeCancel(runId) {
  try {
    const response = await fetch("/api/smoke/cancel", {
      method: "POST", headers: {"content-type": "application/json"},
      body: JSON.stringify({run_id: runId}),
    });
    const result = await response.json().catch(() => null);
    if (!response.ok || !result || result.ok === false) {
      throw new Error(resultError(result, `HTTP ${response.status}`));
    }
  } catch (err) {
    alert(`取消失败：${err.message || err}`);
  }
  tick();
}

async function controlAction(model, action) {
  if (action === "disable" && !confirm(`确定停用 ${model}？将先等待在途请求，最多 120 秒。`)) return;
  if (action === "restart" && !confirm(`确定重启 ${model}？会先停用再重新创建四个出口。`)) return;
  try {
    const response = await fetch("/api/control/models", {
      method: "POST",
      headers: {"content-type": "application/json"},
      body: JSON.stringify({model, action}),
    });
    const result = await response.json();
    if (!response.ok || !result.ok) throw new Error(result.error || `HTTP ${response.status}`);
    tick();
  } catch (err) {
    alert(`操作失败：${err.message || err}`);
  }
}

// -- per-tick updates ------------------------------------------------------
function aggRow(name, sub, m, showOverflow) {
  const t = m.tokens_window || {input: 0, output: 0};
  return `<tr>
    <td><span class="name">${name}</span><br><span class="sub">${sub}</span></td>
    <td class="num"><strong>${fmt(m.tps_window)}</strong></td>
    <td class="num">${fmtInt(m.inflight)}</td>
    <td class="num">${fmtPct(m.cache_rate)}</td>
    <td class="num">${showOverflow ? fmtInt(m.overflow_routes) : "–"}</td>
    <td class="num"><strong>${fmtTokens(tokSum(m))}</strong><br>
        <span class="sub">${fmtTokens(t.input)} / ${fmtTokens(t.output)}</span></td>
    <td class="num">${fmtInt(m.requests_window)} / ${fmtInt(m.errors_window)}</td>
  </tr>`;
}
function aggregateProviders(data) {
  return (data.providers || []).filter(p => p.metrics).map(p => ({
    ...p,
    metrics: p.direct_metrics || p.metrics,
    short: providerShort(p.label),
    style: PROVIDER_STYLE[p.id] || PROVIDER_STYLE.playground,
  }));
}
function cellHeadline(key, g, providers) {
  const values = providers.map(p => p.metrics || {});
  if (key === "tps") return [g, ...values].map(m => fmt(m.tps_window)).join(" / ");
  if (key === "active") return [g, ...values].map(m => fmtInt(m.inflight)).join(" / ");
  if (key === "cache") return [g, ...values].map(m => fmtPct(m.cache_rate)).join(" / ");
  if (key === "overflow") return `${fmtInt(g.overflow_routes)}（仅 Playground）`;
  if (key === "tokens") return [g, ...values].map(m => fmtTokens(tokSum(m))).join(" / ");
  return `全局 ${fmtInt(g.requests_window)} / ${fmtInt(g.errors_window)}` +
    providers.map(p => ` · ${p.short} ${fmtInt(p.metrics.requests_window)} / ${fmtInt(p.metrics.errors_window)}`).join("");
}
function renderAggregate(data) {
  const providers = aggregateProviders(data);
  const apiProviders = providers.filter(p => p.id !== "playground");
  const pg = providers.find(p => p.id === "playground") || {metrics: {}};
  const g = data.metrics || {};
  const providerPath = ["全局", ...providers.map(p => p.short)].join(" / ");
  if (!state.openTrends) {
    const apiRows = apiProviders.map(p => {
      const kind = p.account_kind === "credential" ? "凭据" : "账号";
      return aggRow(p.label, `${p.models.length} 个模型 · ${p.accounts} 个${kind}`,
        p.metrics, false);
    }).join("");
    document.getElementById("aggregate-rows").innerHTML =
      aggRow("全局", "仅直连请求", g, true) +
      apiRows +
      aggRow("Playground", `${(pg.models || []).length} 个模型 · ${(data.totals || {}).instances || 0} 个节点`,
        pg.metrics || {}, true);
    return;
  }
  const legend = legendHTML(providers.map(p => [p.style.color, p.label]));
  const lines = key => providers.map(p => ({
    name: p.label, values: (p.metrics.series || {})[key], color: p.style.color,
  }));
  const ttftPoints = [
    {name: "全局 TTFT", values: (g.series || {}).ttft, color: "#d2a8ff", dash: []},
    ...providers.map((p, index) => ({
      name: `${p.short} TTFT`, values: (p.metrics.series || {}).ttft,
      color: p.style.ttft, dash: index === 0 ? [4, 3] : [2, 3],
    })),
  ];
  const tokenLinesAggregate = () => providers.flatMap(p =>
    tokenLines(p.metrics, `${p.short} `).map((line, index) => ({
      ...line,
      alpha: p.id === "playground" ? 0.48 : null,
      color: index === 0 ? p.style.input : p.style.output,
    })));
  const requestLinesAggregate = () => providers.flatMap(p =>
    requestLines(p.metrics, `${p.short} `).map((line, index) => ({
      ...line,
      alpha: p.id === "playground" ? 0.48 : null,
      color: index === 0 ? p.style.success : p.style.error,
    })));
  const tokenLegend = legendHTML([
    ...providers.flatMap(p => [
      [p.style.input, `${p.short} 输入`, p.id === "playground" ? 0.48 : null],
      [p.style.output, `${p.short} 输出`, p.id === "playground" ? 0.48 : null],
    ]),
    [CUMULATIVE_COLOR, "累计（右轴）"],
  ]);
  const requestLegend = legendHTML([
    ...providers.flatMap(p => [
      [p.style.success, `${p.short} 非失败`, p.id === "playground" ? 0.48 : null],
      [p.style.error, `${p.short} 错误`, p.id === "playground" ? 0.48 : null],
    ]),
    [CUMULATIVE_COLOR, "累计（右轴）"],
  ]);
  const cells = [
    {label: `窗口吞吐 · ${windowLabel()}`, value: cellHeadline("tps", g, providers), sub: providerPath,
     lines: lines("tps"),
     legend: legendHTML([
       ...providers.map(p => [p.style.color, `${p.short} TPS · 左轴`]),
       ["#d2a8ff", "TTFT · 右轴 ms / s"],
     ]),
     chartType: "ttftCombo", ttftPoints,
     chartLabel: `${trendLabel()} · 柱：TPS（左轴）· 线：TTFT（右轴 ms / s，无样本不补零）`},
    {label: "上游流", value: cellHeadline("active", g, providers),
     sub: "仅直连上游流 · " + providerPath,
     lines: lines("active"), legend,
     chartLabel: `${trendLabel()} · 桶末各节点 wrapper 流之和（非请求数）`},
    {label: "缓存命中率", value: cellHeadline("cache", g, providers), sub: "全局按缓存输入量加权",
     lines: lines("cache"), legend, fixedMax: 100, chartType: "line",
     chartLabel: `${trendLabel()} · 桶内缓存输入 / 总输入（按 Tokens 加权）`},
    {label: `满载转移 · ${windowLabel()}`, value: cellHeadline("overflow", g, providers), sub: "仅 Playground 提供此指标",
     lines: [{name: "Playground", values: overflowPoints(g), color: OVERFLOW_COLOR}],
     legend: legendHTML([[OVERFLOW_COLOR, "全局 = Playground"]]),
     currentFmt: fmtInt, chartType: "line",
     chartLabel: `${trendLabel()} · 桶内新增转移次数之和`},
    {label: `Tokens · ${windowLabel()}`, value: cellHeadline("tokens", g, providers), sub: providerPath,
     lines: tokenLinesAggregate(), legend: tokenLegend,
     allowSingle: true, currentFmt: fmtTokens, cumulative: true,
     chartLabel: `${trendLabel()} · 柱：桶内输入/输出 Tokens 之和 · 线：累计（右轴）`},
    {label: `请求 / 错误 · ${windowLabel()}`, value: cellHeadline("requests", g, providers),
     sub: "每组：已接收请求 / 其中失败；实时上游流另列",
     lines: requestLinesAggregate(), legend: requestLegend,
     allowSingle: true, currentFmt: fmtInt, cumulative: true,
     chartLabel: `${trendLabel()} · 柱：桶内接收请求/失败之和 · 线：累计（右轴）`},
  ];
  const probe = data.probe_metrics || {series: {}};
  const probeSeries = probe.series || {};
  cells.splice(1, 0,
    {label: `检测 TPS + TTFT · ${windowLabel()}`, value: fmt(probe.tps_window),
      sub: `全局 = 各 Provider 聚合 · 检测 TTFT ${fmtTtftMs(probe.ttft_ms)}`,
      lines: [{name: "全局检测 TPS", values: probeSeries.tps, color: BLUE}],
      ttftPoints: [{name: "全局检测 TTFT", values: probeSeries.ttft, color: "#d2a8ff", dash: []}],
      chartType: "ttftCombo",
      legend: legendHTML([[BLUE, "全局检测 TPS · 左轴 tokens/s"], ["#d2a8ff", "全局检测 TTFT · 右轴 ms / s"]]),
      chartLabel: `${trendLabel()} · Provider → 全局聚合 · 检测独立历史 · 无样本不补零`});
  drawCells(document.getElementById("aggregate-cells"), cells);
  if (typeof addRequestMetricCards === "function") {
    addRequestMetricCards(document.getElementById("aggregate-cells"), g, "全局");
  }
}
function fillProviderSummary(p) {
  const root = document.querySelector(`[data-provider="${p.id}"]`);
  if (!root) return;
  const m = p.metrics || {};
  const set = (key, v) => {
    const el = root.querySelector(`[data-ps="${key}"]`);
    if (el) el.textContent = v;
  };
  set("tps", fmt(m.tps_window));
  if (p.id === "playground") {
    const counts = playgroundProviderCounts(p);
    set("active-races", counts ? fmtInt(counts.races) : "–");
    set("active-lanes", counts ? fmtInt(counts.lanes) : "–");
    set("active-streams", fmtInt(m.inflight));
  } else {
    set("active", fmtInt(m.inflight));
  }
  set("tokens", fmtTokens(tokSum(m)));
  set("reqs", `${fmtInt(m.requests_window)} / ${fmtInt(m.errors_window)}`);
  const probe = p.probe_metrics || {};
  set("probe-tps", fmt(probe.tps_window));
  set("probe-ttft", fmtTtftMs(probe.ttft_ms));
}
function detailId(scope) { return "detail-" + scope.replace(/[^a-zA-Z0-9-]/g, "_"); }
const ROW_COL = Object.freeze({
  ACTIVE: 2, TPS: 3, PROBE_TPS: 4, TTFT: 5,
  REQUESTS: 6, ERRORS: 7, TOKENS: 8, TREND: 9, LAST_ERROR: 10,
});
function rowMetricsHTML(m) {
  const tokens = m.tokens_window || {input: 0, output: 0};
  return {requests: fmtInt(m.requests_window), errors: fmtInt(m.errors_window),
    tokens: `${fmtTokens(tokens.input)} / ${fmtTokens(tokens.output)}（${fmtTokens(tokSum(m))}）`};
}
function nodeIdlePresentation(leaf) {
  const idle = leaf.idle_freezer;
  const config = leaf.config || {};
  if (!idle) {
    return config.freeze_enabled
      ? {kind: "unknown", label: "状态未上报",
         title: "实例已启用空闲冻结，但健康检查尚未返回 idle_freezer"}
      : {kind: "off", label: "冻结未启用",
         title: "实例设置了 NIM_FREEZE_IDLE=0"};
  }
  const state = String(idle.state || "unknown");
  const details = [`state=${state}`];
  if (idle.model) details.push(`模型 ${idle.model}`);
  if (idle.is_keeper) details.push("keeper");
  if (idle.heartbeat_age_s != null) details.push(`心跳 ${idle.heartbeat_age_s}s`);
  if (idle.takeovers != null) details.push(`接管 ${idle.takeovers} 次`);
  const suffix = ` · ${details.join(" · ")}`;
  if (state === "frozen") {
    return {kind: "frozen", label: "已冻结",
            title: `页面已通过 CDP 冻结，收到请求时会自动唤醒${suffix}`};
  }
  if (state === "active") {
    return idle.is_keeper
      ? {kind: "keeper", label: "活动 · keeper",
         title: `持有该模型 keeper 租约，页面保持活动${suffix}`}
      : {kind: "active", label: "活动",
         title: `页面当前活动，空闲后将按阈值冻结${suffix}`};
  }
  if (state === "disabled") {
    return {kind: "off", label: "冻结功能已停用",
            title: `空闲冻结未运行${suffix}`};
  }
  return {kind: "unknown", label: "状态未知", title: `无法识别的冻结状态${suffix}`};
}
function queueOf(leaf) { return leaf.queue || {}; }
function wrapperQueueState(router) {
  const source = router !== undefined && router !== null
    ? router
    : (typeof DATA === "undefined" ? null : DATA.router);
  const totals = (source || {}).wrapper_queue_totals || {};
  return {
    queued: totals.queued || 0,
    inUse: totals.in_use || 0,
    nodes: totals.nodes_queued || 0,
  };
}
function wrapperQueueBadge(router) {
  const state = wrapperQueueState(router);
  return state.queued > 0 ? ` · 节点排队 ${state.queued}` : "";
}
function probeOf(leaf) { return leaf.probe_inflight || 0; }
function effectiveOccupancy(leaf) {
  return ((leaf.metrics || {}).inflight || 0) + probeOf(leaf);
}
function queueBadge(leaf) {
  const queued = queueOf(leaf).queued || 0;
  return queued > 0 ? ` · 排队 ${queued}` : "";
}
function probeBadge(leaf) {
  const probe = probeOf(leaf);
  return probe > 0 ? ` · 检测 ${probe}` : "";
}
function nodeStatusHTML(leaf) {
  const idle = nodeIdlePresentation(leaf);
  const cap = leaf.active_cap || 2;
  const load = effectiveOccupancy(leaf) >= cap ? "已满" : "可接收";
  return `<span class="dot ${leaf.up ? "ok" : "down"}"></span>${leaf.up ? "正常" : "异常"}<br>
    <span class="sub">${load}${queueBadge(leaf)}${probeBadge(leaf)} ·
    <span class="idle-state ${idle.kind}" title="${esc(idle.title)}">${esc(idle.label)}</span></span>`;
}
const NEBULA_LABELS = {
  ok: "Nebula 已暂停", missing: "Nebula 失效 · 控制器丢失",
  unknown_chunk: "Nebula 失效 · 未知 chunk", resumed: "Nebula 失效 · 意外恢复",
  callbacks: "Nebula 失效 · 回调非零", unverified: "Nebula 未确认",
  disabled: "Nebula 暂停未启用",
};
function nebulaId(leaf) { return "nebula-" + leaf.scope.replace(/[^a-zA-Z0-9-]/g, "_"); }
function nebulaStatusHTML(leaf) {
  const n = leaf.nebula || {status:"unverified",reason:"等待首轮只读检测"};
  const kind = n.status === "ok" ? "ok" : n.status === "disabled" ? "disabled"
    : ["missing","unknown_chunk","resumed","callbacks"].includes(n.status) ? "bad" : "warn";
  return `<div class="nebula-state ${kind}"><span class="dot ${kind === "ok" ? "ok" : kind === "bad" ? "down" : kind === "warn" ? "warn" : ""}"></span>
    <span>${esc(NEBULA_LABELS[n.status] || NEBULA_LABELS.unverified)}${n.frozen ? '<span class="nebula-frozen">（冻结前）</span>' : ""}</span>
    <button class="nebula-toggle" type="button" data-nebula-toggle="${esc(nebulaId(leaf))}"
      aria-expanded="false" aria-controls="${esc(nebulaId(leaf))}">详情</button></div>
    <div class="${kind === "bad" ? "nebula-reason" : "sub"}">${esc(n.reason || "")}</div>`;
}
function nebulaDetailHTML(leaf) {
  const n = leaf.nebula || {};
  const fmtTime = ts => ts == null ? "尚无" : new Date(ts * 1000).toLocaleTimeString("zh-CN", {hour12:false});
  return `<tr class="nebula-detail" id="${esc(nebulaId(leaf))}" hidden><td colspan="11"><dl>
    <div><dt>判断依据</dt><dd>${esc(n.reason || "等待首轮只读检测")}</dd></div>
    <div><dt>观测到的 chunk</dt><dd><code>${esc(n.chunk || "未确认")}</code></dd></div>
    <div><dt>本轮只读检测</dt><dd>${fmtTime(n.checked_ts)} · 每 30 秒</dd></div>
    <div><dt>最后有效验证</dt><dd>${n.frozen ? "冻结前 · " : ""}${fmtTime(n.verified_ts)}</dd></div>
  </dl></td></tr>`;
}
function nebulaAlertHTML(m) {
  const states = m.leaves.filter(leaf => leaf.nebula).map(leaf => leaf.nebula);
  const bad = states.filter(n => ["missing","unknown_chunk","resumed","callbacks"].includes(n.status));
  const warn = states.filter(n => n.status === "unverified").length;
  if (!bad.length && !warn) return "";
  const count = bad.length ? `Nebula 优化异常：${bad.length} 个节点失效` : "Nebula 优化未确认";
  const summary = m.leaves.filter(leaf => leaf.nebula &&
    (bad.includes(leaf.nebula) || leaf.nebula.status === "unverified"))
    .map(leaf => `${(leaf.config || {}).node || leaf.id} ${NEBULA_LABELS[leaf.nebula.status].replace("Nebula ", "")}`).join(" · ");
  return `<div class="nebula-alert" role="status"><strong>${esc(count)}${warn ? `，${warn} 个未确认` : ""}</strong>
    <span>${esc(summary)}。模型服务状态独立判断；仅只读告警，不自动重启或修改页面。</span></div>`;
}
function updateRowCells(tr, leaf, isNode) {
  const live = leaf.metrics || {};
  const inflight = live.inflight == null ? 0 : live.inflight;
  const st = leaf.state || {};
  let nameCell, statusCell, errText;
  if (isNode) {
    nameCell = `<a class="name" href="/instance/${encodeURIComponent(leaf.id)}">${leaf.id}</a><br>
      <span class="sub">${(leaf.config || {}).node ?? "–"} · 端口 ${(leaf.config || {}).port ?? "–"} · ${(leaf.config || {}).proxy ?? "–"}</span>`;
    statusCell = nodeStatusHTML(leaf) + nebulaStatusHTML(leaf);
    errText = leaf.last_error || leaf.error || "";
  } else {
    const note = accountNote(st, live);
    nameCell = `<span class="name"><span class="dot ${inflight > 0 ? "ok" : ""}"></span>${leaf.id}
        <span class="caret">▾</span></span><br><span class="sub">自动 / 固定路由（@account-N）</span>`;
    statusCell = `<span class="dot ${inflight > 0 ? "ok" : ""}"></span>${inflight > 0 ? "可接收" : "空闲"}<br>
      <span class="sub">${note}</span>`;
    errText = st.last_error || "";
  }
  const values = [nameCell, statusCell,
    `${inflight}${isNode ? ` / ${leaf.active_cap || 2} 条${queueBadge(leaf)}${probeBadge(leaf)}` : " 条"}`,
    fmt(live.tps_window), fmt(live.tps_window), fmtTtftMs(live.ttft_ms)];
  const metrics = rowMetricsHTML(live);
  values.push(metrics.requests, metrics.errors, metrics.tokens, null, errText || "–");
  const cells = tr.children;
  // Only rebuild a cell whose markup actually changed. Unchanged cells and
  // their text selections survive the one-second polling refresh.
  const selection = getSelection();
  for (let i = 0; i < 2; i++) {
    if (!selection.rangeCount || !selection.anchorNode || !cells[i].contains(selection.anchorNode)) {
      if (cells[i].innerHTML !== values[i]) cells[i].innerHTML = values[i];
    }
  }
  for (let i = ROW_COL.ACTIVE; i <= ROW_COL.TOKENS; i++) {
    setText(cells[i], values[i]);
  }
  cells[ROW_COL.ERRORS].classList.toggle("err", Boolean(live.errors_window));
  setText(cells[ROW_COL.LAST_ERROR], values[ROW_COL.LAST_ERROR]);
  cells[ROW_COL.LAST_ERROR].className = errText ? "err" : "sub";
  drawTtftSpark(cells[ROW_COL.TREND].querySelector("canvas.spark"), seriesOf(leaf).tps, seriesOf(leaf).ttft, leaf.metrics);
}
function rowCellsHTML(leaf, isNode) {
  const live = leaf.metrics || {};
  const inflight = live.inflight == null ? 0 : live.inflight;
  let nameCell, statusCell, errText;
  if (isNode) {
    nameCell = `<a class="name" href="/instance/${encodeURIComponent(leaf.id)}">${leaf.id}</a><br>
      <span class="sub">${(leaf.config || {}).node ?? "–"} · 端口 ${(leaf.config || {}).port ?? "–"} · ${(leaf.config || {}).proxy ?? "–"}</span>`;
    statusCell = nodeStatusHTML(leaf) + nebulaStatusHTML(leaf);
    errText = leaf.last_error || leaf.error || "";
  } else {
    const st = leaf.state || {};
    const note = accountNote(st, live);
    nameCell = `<span class="name"><span class="dot ${inflight > 0 ? "ok" : ""}"></span>${leaf.id}
        <span class="caret">▾</span></span><br>
      <span class="sub">自动 / 固定路由（@account-N）</span>`;
    statusCell = `<span class="dot ${inflight > 0 ? "ok" : ""}"></span>${inflight > 0 ? "可接收" : "空闲"}<br>
      <span class="sub">${note}</span>`;
    errText = st.last_error || "";
  }
  const t = live.tokens_window || {input: 0, output: 0};
  return `<td>${nameCell}</td>
    <td>${statusCell}</td>
    <td class="active">${inflight}${isNode ? ` / ${leaf.active_cap || 2} 条${queueBadge(leaf)}${probeBadge(leaf)}` : " 条"}</td>
    <td class="tps">${fmt(live.tps_window)}</td>
    <td class="probe-tps">${fmt(live.tps_window)}</td>
    <td class="probe-ttft">${fmtTtftMs(live.ttft_ms)}</td>
    <td>${fmtInt(live.requests_window)}</td>
    <td class="${live.errors_window ? "err" : ""}">${fmtInt(live.errors_window)}</td>
    <td class="sub">${fmtTokens(t.input)} / ${fmtTokens(t.output)}（${fmtTokens(tokSum(live))}）</td>
    <td><canvas class="spark combo" width="190" height="48" role="img" aria-label="TPS 柱状图与 TTFT 折线组合图"></canvas></td>
    <td class="${errText ? "err" : "sub"}">${errText || "–"}</td>`;
}
function probeRowHTML(m) {
  const metrics = m.metrics || {};
  const row = rowMetricsHTML(metrics);
  return `<tr class="probe-row" data-probe-scope="${esc(m.scope)}">
    <td><span class="name"><span class="dot ok"></span>自动路由</span><br>
      <span class="sub probe-target">自动路由业务请求聚合</span></td>
    <td><span class="probe-status">业务窗口</span><br>
      <span class="sub probe-age">不含 probe</span></td>
    <td class="active">${fmtInt(metrics.inflight)}</td>
    <td class="tps">${fmt(metrics.tps_window)}</td>
    <td class="probe-tps">${fmt(metrics.tps_window)}</td>
    <td class="probe-ttft">${fmtTtftMs(metrics.ttft_ms)}</td>
    <td>${row.requests}</td>
    <td class="${metrics.errors_window ? "err" : ""}">${row.errors}</td>
    <td class="sub">${row.tokens}</td>
    <td><canvas class="spark" width="140" height="34"></canvas></td>
    <td class="sub">业务聚合</td>
  </tr>`;
}
function updateProbeRow(tr, m) {
  const metrics = m.metrics || {};
  const row = rowMetricsHTML(metrics);
  const cells = tr.children;
  setText(cells[ROW_COL.ACTIVE], fmtInt(metrics.inflight));
  setText(cells[ROW_COL.TPS], fmt(metrics.tps_window));
  setText(cells[ROW_COL.PROBE_TPS], fmt(metrics.tps_window));
  setText(cells[ROW_COL.TTFT], fmtTtftMs(metrics.ttft_ms));
  setText(cells[ROW_COL.REQUESTS], row.requests);
  setText(cells[ROW_COL.ERRORS], row.errors);
  cells[ROW_COL.ERRORS].classList.toggle("err", Boolean(metrics.errors_window));
  setText(cells[ROW_COL.TOKENS], row.tokens);
  drawTtftSpark(tr.querySelector("canvas.spark"), seriesOf(m).tps, seriesOf(m).ttft, metrics);
}
function leafRow(leaf, isNode) {
  const open = state.openLeaf.has(leaf.scope);
  return `<tr class="${isNode ? "" : "account-row"}" ${isNode ? "" : `role="button" tabindex="0" aria-expanded="${open}"${open ? ` aria-controls="${detailId(leaf.scope)}"` : ""}`}
      data-leaf-scope="${leaf.scope}">
    ${rowCellsHTML(leaf, isNode)}
  </tr>${isNode ? nebulaDetailHTML(leaf) : ""}`;
}
function accountCells(leaf) {
  const m = leaf.metrics || {};
  const cells = nimCells(m, "account", m.provider_label);
  const st = leaf.state || {};
  if (st.routes_total != null) {
    cells[0].sub = `tokens / 秒（${windowLabel()} 平均）· 路由 ${st.routes_total} 次 · 粘连 ${st.sticky_routes || 0}`;
  }
  return cells;
}
function fillAccountsTable(m) {
  const isNode = m.leaves.length && m.leaves[0].kind === "node";
  const body = document.querySelector(`[data-accounts-body="${m.scope}"] tbody`);
  if (!body) return;
  const openLeaves = m.leaves.filter(l => state.openLeaf.has(l.scope));
  const rowsKey = JSON.stringify([m.scope, m.leaves.map(l => l.id), openLeaves.map(l => l.id), isNode]);
  if (body.dataset.rowsKey !== rowsKey) {
    // The virtual automatic-route row and every real leaf use only their own
    // business-window aggregates. Probe samples stay in the metric cards.
    body.innerHTML = probeRowHTML(m) +
      m.leaves.map(leaf => leafRow(leaf, isNode) +
        (openLeaves.includes(leaf) ?
          `<tr class="account-detail" id="${detailId(leaf.scope)}"><td colspan="11"><div class="metrics"></div></td></tr>`
          : "")).join("");
    body.dataset.rowsKey = rowsKey;
  }
  body.querySelectorAll("tr[data-leaf-scope]").forEach(tr => {
    const leaf = m.leaves.find(l => l.scope === tr.dataset.leafScope);
    if (!leaf) return;
    if (!isNode) {
      const open = state.openLeaf.has(leaf.scope);
      tr.setAttribute("aria-expanded", String(open));
      if (open) tr.setAttribute("aria-controls", detailId(leaf.scope));
      else tr.removeAttribute("aria-controls");
    }
    // Keep the row, cells and spark canvas stable across polling ticks.
    updateRowCells(tr, leaf, isNode);
    if (isNode) {
      const detail = document.getElementById(nebulaId(leaf));
      const button = tr.querySelector("[data-nebula-toggle]");
      const open = button && button.getAttribute("aria-expanded") === "true";
      if (detail) detail.outerHTML = nebulaDetailHTML(leaf);
      if (button && open) {
        const updatedDetail = document.getElementById(nebulaId(leaf));
        if (updatedDetail) updatedDetail.hidden = false;
        button.textContent = "收起";
      }
    }
  });
  const probeRow = body.querySelector("tr.probe-row");
  if (probeRow) updateProbeRow(probeRow, m);
  for (const leaf of openLeaves) {
    const panel = document.getElementById(detailId(leaf.scope));
    if (panel) {
      drawCells(panel.querySelector(".metrics"), accountCells(leaf));
      addRequestMetricCards(panel.querySelector(".metrics"), leaf.metrics || {}, "账号");
    }
  }
}
function update(data) {
  const t = data.totals || {};
  document.getElementById("totals").textContent =
    `${t.instances_up ?? "–"} / ${t.instances ?? "–"} 个节点正常 · ${t.api_accounts || 0} 个 API 账号`;
  const w = data.window || {label: "5min", seconds: DEFAULT_WINDOW_S, coverage_s: 0};
  document.getElementById("window-selector").value = String(w.seconds);
  const usageHealth = data.usage_events || {};
  document.getElementById("window-coverage").textContent = !usageHealth.available
    ? "API usage 事件不可用：请先升级 Router；API TPS 暂缺"
    : usageHealth.dropped
      ? `API usage 历史存在 ${usageHealth.dropped} 条断档，未归属部分不计为零`
      : w.coverage_s + 1 < w.seconds
        ? `本次进程已积累 ${formatCoverage(w.coverage_s)}，未积累部分不计为零`
        : `已覆盖完整 ${w.label}`;
  if (w.unclassified_nodes) document.getElementById("window-coverage").textContent +=
    ` · ${w.unclassified_nodes} 个节点未区分直连流量，已从全局聚合排除`;
  document.querySelectorAll("[data-window-label]").forEach(el => { el.textContent = w.label; });
  renderAggregate(data);
  refreshProxySummary(data);
  renderTopology(data);
  renderImages(data.images || {});
  renderControl(data.control || {});
  renderRace(data);
  renderSmoke(data);
  for (const p of data.providers || []) {
    fillProviderSummary(p);
    for (const m of p.models) {
      const panel = document.querySelector(`[data-metrics="${m.scope}"]`);
      if (panel) {
        // Model objects nest their numbers under .metrics; leaf rows are flat.
        // Models keep headline values and chart points under .metrics;
        // seriesOf also accepts the legacy full API's top-level .series.
        const cells = p.id !== "playground"
          ? nimCells(m.metrics || {}, "model", p.label)
          : pgCells(m.metrics || {}, "model", m.id);
        const probe = m.probe_metrics || {series: {}, ttft_samples: 0};
        const probeSeries = probe.series || {};
        cells.splice(1, 0,
          {label: `检测 TPS + TTFT · ${windowLabel()}`, value: fmt(probe.tps_window),
            sub: `检测 TTFT ${fmtTtftMs(probe.ttft_ms)} · 有效样本 ${probe.ttft_samples}`,
            points: probeSeries.tps, color: BLUE, chartType: "ttftCombo",
            ttftPoints: probeSeries.ttft,
            legend: legendHTML([[BLUE, "检测 TPS · 左轴 tokens/s"], ["#d2a8ff", "检测 TTFT · 右轴 ms / s"]]),
            chartLabel: `${trendLabel()} · 按有效检测样本加权 · 不进入业务计数`});
        lastCells[m.scope] = cells;
        if (panel.classList.contains("is-collapsed")) {
          if (panel.dataset.cellKey !== "collapsed") {
            panel.innerHTML = cells.map(c => cellHTML({...c, legend: ""})).join("");
            panel.dataset.cellKey = "collapsed";
          }
          const items = panel.querySelectorAll(":scope > div:not(.request-metric-grid)");
          cells.forEach((c, i) => {
            const item = items[i];
            if (!item) return;
            item.querySelector(".label").textContent = c.label;
            item.querySelector("strong").textContent = c.value;
            item.querySelector(":scope > span:not(.label):not(.chart-label):not(.chart-legend)").textContent = c.sub || "";
          });
        } else {
          drawCells(panel, cells);
          addRequestMetricCards(panel, m.metrics || {}, "模型");
        }
      }
      const nebulaAlert = document.querySelector(`[data-nebula-alert="${m.scope}"]`);
      if (nebulaAlert) nebulaAlert.innerHTML = nebulaAlertHTML(m);
      const healthSlot = document.querySelector(`[data-model-health="${m.scope}"]`);
      if (healthSlot) {
        const html = modelHealthHTML(m);
        if (healthSlot.dataset.sig !== html) {
          healthSlot.innerHTML = html;
          healthSlot.dataset.sig = html;
        }
      }
      fillAccountsTable(m);
    }
  }
  if (typeof redrawUnifiedHover === "function") redrawUnifiedHover();
}

// -- interactions ----------------------------------------------------------
function setMobileNav(open) {
  document.getElementById("sidebar").classList.toggle("mobile-open", open);
  document.getElementById("mobile-nav-open").setAttribute("aria-expanded", String(open));
}
function setSidebarCollapsed(collapsed) {
  const shell = document.getElementById("dashboard-shell");
  const btn = document.getElementById("sidebar-toggle");
  shell.classList.toggle("nav-collapsed", collapsed);
  btn.textContent = collapsed ? "›" : "‹";
  btn.setAttribute("aria-expanded", String(!collapsed));
  btn.setAttribute("aria-label", collapsed ? "展开导航" : "折叠导航");
  btn.title = collapsed ? "展开导航" : "折叠导航";
  try { localStorage.setItem("nim.sidebarCollapsed", String(collapsed)); }
  catch { /* Navigation still works when browser storage is unavailable. */ }
}
function navigateTo(link, event) {
  const target = document.getElementById(decodeURIComponent(link.hash.slice(1)));
  if (!target) return;
  event.preventDefault();
  const provider = target.closest(".provider");
  if (provider && provider.classList.contains("is-collapsed")) {
    toggleProvider(provider.dataset.provider);
  }
  target.scrollIntoView({behavior: "smooth", block: "start"});
  history.replaceState(null, "", link.hash);
  if (window.matchMedia("(max-width: 1000px)").matches) setMobileNav(false);
}
function initializeSidebar() {
  let collapsed = false;
  try { collapsed = localStorage.getItem("nim.sidebarCollapsed") === "true"; }
  catch { /* Use the expanded default when browser storage is unavailable. */ }
  setSidebarCollapsed(collapsed);
}
function toggleAggregate() {
  state.openTrends = !state.openTrends;
  const btn = document.getElementById("aggregate-toggle");
  const panel = document.getElementById("aggregate-trends");
  panel.hidden = !state.openTrends;
  document.querySelector(".aggregate-panel").classList.toggle("is-charts-only", state.openTrends);
  btn.setAttribute("aria-expanded", String(state.openTrends));
  btn.textContent = state.openTrends ? "收起指标 ▴" : "展开指标 ▾";
  if (state.openTrends && DATA) renderAggregate(DATA);
}
function toggleProvider(id) {
  const article = document.querySelector(`[data-provider="${id}"]`);
  const btn = article.querySelector("[data-provider-toggle]");
  const collapsed = article.classList.toggle("is-collapsed");
  if (collapsed) state.collapsedProviders.add(id);
  else state.collapsedProviders.delete(id);
  btn.setAttribute("aria-expanded", String(!collapsed));
  btn.textContent = collapsed ? "展开 provider ▸" : "收起 provider ▴";
}
function toggleModelMetrics(scope) {
  const panel = document.querySelector(`[data-metrics="${scope}"]`);
  if (!panel) return;
  const open = !panel.classList.toggle("is-collapsed");
  const btn = document.querySelector(`[data-metrics-toggle="${scope}"]`);
  if (open) state.openModelMetrics.add(scope);
  else state.openModelMetrics.delete(scope);
  btn.setAttribute("aria-expanded", String(open));
  btn.textContent = open ? "收起指标 ▴" : "展开指标 ▾";
  panel.dataset.cellKey = "";
  if (lastCells[scope]) {
    if (open) drawCells(panel, lastCells[scope]);
    else {
      // Do not leave expanded legends visible until the next polling tick.
      panel.innerHTML = lastCells[scope].map(c => cellHTML({...c, legend: ""})).join("");
      panel.dataset.cellKey = "collapsed";
    }
  }
}
function toggleAccounts(scope) {
  const body = document.querySelector(`[data-accounts-body="${scope}"]`);
  if (!body) return;
  const collapsed = body.hidden = !body.hidden;
  if (collapsed) state.collapsedAccounts.add(scope);
  else state.collapsedAccounts.delete(scope);
  const btn = document.querySelector(`[data-accounts-toggle="${scope}"]`);
  btn.setAttribute("aria-expanded", String(!collapsed));
  btn.textContent = collapsed ? "展开列表 ▸" : "收起列表 ▾";
}
function toggleLeaf(scope) {
  if (state.openLeaf.has(scope)) state.openLeaf.delete(scope);
  else state.openLeaf.add(scope);
  if (DATA) update(DATA);
  const row = document.querySelector(`tr.account-row[data-leaf-scope="${CSS.escape(scope)}"]`);
  if (!row) return;
  const open = state.openLeaf.has(scope);
  row.setAttribute("aria-expanded", String(open));
  if (open) row.setAttribute("aria-controls", detailId(scope));
  else row.removeAttribute("aria-controls");
}
document.addEventListener("click", event => {
  const el = event.target;
  if (!(el instanceof Element)) return;
  const navLinkEl = el.closest("#dashboard-nav a[href^='#']");
  if (navLinkEl) return navigateTo(navLinkEl, event);
  if (el.closest("#sidebar-toggle")) {
    const shell = document.getElementById("dashboard-shell");
    if (window.matchMedia("(max-width: 1000px)").matches) return setMobileNav(false);
    return setSidebarCollapsed(!shell.classList.contains("nav-collapsed"));
  }
  if (el.closest("#mobile-nav-open")) return setMobileNav(true);
  if (el.closest("#aggregate-toggle")) return toggleAggregate();
  const nebulaToggle = el.closest("[data-nebula-toggle]");
  if (nebulaToggle) {
    const row = document.getElementById(nebulaToggle.dataset.nebulaToggle);
    if (!row) return;
    row.hidden = !row.hidden;
    nebulaToggle.setAttribute("aria-expanded", String(!row.hidden));
    nebulaToggle.textContent = row.hidden ? "详情" : "收起";
    return;
  }
  const pt = el.closest("[data-provider-toggle]");
  if (pt) return toggleProvider(pt.dataset.providerToggle);
  const mt = el.closest("[data-metrics-toggle]");
  if (mt) return toggleModelMetrics(mt.dataset.metricsToggle);
  const at = el.closest("[data-accounts-toggle]");
  if (at) return toggleAccounts(at.dataset.accountsToggle);
  const ca = el.closest("[data-control-action]");
  if (ca) return controlAction(ca.dataset.controlModel, ca.dataset.controlAction);
  const smokeStartBtn = el.closest("[data-smoke-start]");
  if (smokeStartBtn) return smokeStart(
    smokeStartBtn.dataset.smokeStart, smokeStartBtn.dataset.smokeProvider);
  const smokeCancelBtn = el.closest("[data-smoke-cancel]");
  if (smokeCancelBtn) return smokeCancel(smokeCancelBtn.dataset.smokeCancel);
  const row = el.closest("tr.account-row[data-leaf-scope]");
  if (row && !el.closest("a")) return toggleLeaf(row.dataset.leafScope);
});
document.addEventListener("change", event => {
  const enabled = event.target.closest("[data-race-enabled]");
  if (enabled) return raceChange(enabled.dataset.raceEnabled, {enabled: enabled.checked});
  const lanes = event.target.closest("[data-race-lanes]");
  if (lanes) return raceChange(lanes.dataset.raceLanes, {lanes: Number(lanes.value)});
});
document.addEventListener("keydown", event => {
  if (event.key === "Escape") { setMobileNav(false); return; }
  if (event.key !== "Enter" && event.key !== " ") return;
  const row = event.target.closest("tr.account-row[data-leaf-scope]");
  if (row) { event.preventDefault(); toggleLeaf(row.dataset.leafScope); }
});

// -- main loop -------------------------------------------------------------
function updateClock() {
  document.getElementById("local-clock").textContent = shortTime(Date.now() / 1000, true);
}
updateClock();
setInterval(updateClock, 1000);

initializeSidebar();
let selectedWindow = DEFAULT_WINDOW_S;
try {
  const saved = Number(localStorage.getItem("nim.statsWindow"));
  if (Array.from(document.getElementById("window-selector").options).some(o => Number(o.value) === saved)) {
    selectedWindow = saved;
  }
} catch { /* Use the default window when storage is unavailable. */ }
document.getElementById("window-selector").value = String(selectedWindow);
document.getElementById("window-selector").addEventListener("change", event => {
  selectedWindow = Number(event.target.value);
  try { localStorage.setItem("nim.statsWindow", String(selectedWindow)); }
  catch { /* Selection still works when browser storage is unavailable. */ }
  tick();
});
let requestController = null;
async function tick() {
  if (document.hidden || requestController) return;
  const controller = requestController = new AbortController();
  let data;
  try {
    const response = await fetch(`/api/stats?view=compact&window=${selectedWindow}`, {signal: controller.signal});
    data = await response.json();
  } catch (err) {
    if (err.name !== "AbortError") document.getElementById("totals").textContent = "读取失败，请检查看板服务";
    return;
  } finally {
    if (requestController === controller) requestController = null;
  }
  if (Number((data.window || {}).seconds) !== selectedWindow) return;
  DATA = data;
  try { update(data); }
  catch (err) { console.error("render failed", err); }
}
document.addEventListener("visibilitychange", () => {
  if (!document.hidden) {
    updateClock();
    tick();
  }
});
tick();
setInterval(tick, 2000);
</script>
</body>
</html>
"""


DETAIL_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>instance — NIM detail</title>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body { margin: 0; background: #0d1117; color: #c9d1d9;
         font: 14px/1.45 -apple-system, "Segoe UI", Roboto, sans-serif; }
  a { color: #58a6ff; text-decoration: none; }
  a:hover { text-decoration: underline; }
  header { padding: 14px 20px 10px; border-bottom: 1px solid #21262d;
           display: flex; gap: 18px; align-items: baseline; flex-wrap: wrap; }
  header h1 { font-size: 17px; margin: 0; color: #e6edf3; }
  header .back { color: #8b949e; font-size: 13px; }
  .status { font-size: 13px; color: #8b949e; }
  nav.links { margin-left: auto; font-size: 12px; display: flex; gap: 14px; }
  main { padding: 16px 20px 30px; max-width: 1100px; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
           gap: 12px; margin-bottom: 16px; }
  .card { background: #10161f; border: 1px solid #21262d; border-radius: 8px;
          padding: 12px 14px; }
  .card .k { color: #8b949e; font-size: 11px; text-transform: uppercase;
             letter-spacing: .05em; margin-bottom: 6px; }
  .card .v { color: #e6edf3; font-size: 22px; font-weight: 700;
             font-variant-numeric: tabular-nums; }
  .card.blue .v { color: #58a6ff; }
  .card.amber .v { color: #d29922; }
  .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%;
         margin-right: 7px; background: #484f58; }
  .dot.ok { background: #3fb950; box-shadow: 0 0 6px #3fb95088; }
  .dot.down { background: #f85149; box-shadow: 0 0 6px #f8514988; }
  .grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
  @media (max-width: 900px) { .grid2 { grid-template-columns: 1fr; } }
  h2 { font-size: 13px; color: #8b949e; text-transform: uppercase;
       letter-spacing: .05em; margin: 0 0 8px; }
  table { border-collapse: collapse; width: 100%; }
  td, th { padding: 6px 8px; border-bottom: 1px solid #161b22;
           text-align: left; vertical-align: top; }
  th { color: #8b949e; font-weight: 600; font-size: 12px; white-space: nowrap; }
  td { font-variant-numeric: tabular-nums; }
  .sub { color: #8b949e; font-size: 12px; word-break: break-all; }
  .errbox { border: 1px solid #f8514955; background: #f8514911; color: #f85149;
            border-radius: 8px; padding: 10px 14px; margin-top: 16px;
            font-size: 13px; white-space: pre-wrap; word-break: break-word; }
  .hidden { display: none; }
  canvas { width: 100%; height: 64px; background: #0d1117; display: block; }
  .chart { margin-bottom: 12px; }
  .chart .k { color: #8b949e; font-size: 11px; text-transform: uppercase;
              letter-spacing: .05em; margin-bottom: 4px; }
  .code { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
          background: #161b22; border-radius: 4px; padding: 1px 6px;
          color: #79c0ff; font-size: 12.5px; word-break: break-all; }
  pre.curl { background: #161b22; border-radius: 6px; padding: 10px 12px;
             margin: 6px 0 0; font-size: 12.5px; overflow-x: auto;
             font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }
  button.copy { margin-top: 6px; background: #161b22; border: 1px solid #30363d;
                border-radius: 5px; color: #79c0ff; font-size: 11px; padding: 3px 10px;
                cursor: pointer; }
  button.copy:hover { border-color: #58a6ff; color: #58a6ff; }
</style>
  <h1 id="title">…</h1>
  <span class="status" id="status"><span class="dot"></span>loading…</span>
  <nav class="links" id="links"></nav>
</header>
<main>
  <div class="cards" id="cards"></div>
  <div class="grid2">
    <div class="card"><h2>Instance</h2><table id="info"></table></div>
    <div class="card"><h2>Windows</h2><table id="wins"></table></div>
    <div class="card"><h2>Cumulative</h2><table id="totals"></table></div>
    <div class="card"><h2>Playground health</h2><table id="health"></table></div>
  </div>
  <div class="card" style="margin-top:16px">
    <h2>Trends · last 3 min (1s samples)</h2>
    <div class="grid2">
      <div class="chart"><div class="k">TPS 1s</div><canvas id="c1"></canvas></div>
      <div class="chart"><div class="k">TPS 10s</div><canvas id="c10"></canvas></div>
      <div class="chart"><div class="k">TPS 60s</div><canvas id="c60"></canvas></div>
      <div class="chart"><div class="k">Active streams</div><canvas id="ca"></canvas></div>
    </div>
  </div>
  <div class="card" id="connect" style="margin-top:16px">
    <h2>Call this node · via the unified API</h2>
    <table id="conn"></table>
    <pre class="curl" id="curlbox"></pre>
    <button class="copy" id="copybtn" type="button">copy curl</button>
  </div>
  <div id="lasterr" class="errbox hidden"></div>
</main>
<footer>auto-refreshes every 1s · data from the dashboard poller (no extra wrapper traffic)</footer>
<script>
const NAME = decodeURIComponent(location.pathname.split("/").pop() || "");
const ROUTER_V1 = "__ROUTER_V1__";
const DEFAULT_MODEL = "__DEFAULT_MODEL__";
const DEFAULT_INSTANCE = "__DEFAULT_INSTANCE__";
const fmt = (v, d=1) => (v==null ? "–" : Number(v).toFixed(d));
function curlFor(model) {
  return "curl " + ROUTER_V1 + "/chat/completions \\\n" +
    "  -H 'content-type: application/json' \\\n" +
    "  -d " + JSON.stringify(JSON.stringify({
      model: model,
      messages: [{role: "user", content: "你好"}],
    }));
}
document.getElementById("copybtn").addEventListener("click", async () => {
  const btn = document.getElementById("copybtn");
  try {
    await navigator.clipboard.writeText(document.getElementById("curlbox").textContent);
    btn.textContent = "copied ✓";
  } catch {
    btn.textContent = "select & copy manually";
  }
  setTimeout(() => { btn.textContent = "copy curl"; }, 1500);
});
function row(k, v) { return "<tr><th>" + k + "</th><td>" + v + "</td></tr>"; }
function cardHTML(cls, k, v) {
  return "<div class='card " + cls + "'><div class='k'>" + k +
         "</div><div class='v'>" + v + "</div></div>";
}
function drawSeries(canvas, values, color) {
  const ctx = canvas.getContext("2d");
  const w = canvas.width = canvas.clientWidth || 500;
  const h = canvas.height = 64;
  ctx.clearRect(0, 0, w, h);
  if (!values || values.length < 2) return;
  const max = Math.max(1, ...values);
  ctx.beginPath();
  values.forEach((v, i) => {
    const x = (i / (values.length - 1)) * (w - 2) + 1;
    const y = h - 4 - (v / max) * (h - 10);
    i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
  });
  ctx.strokeStyle = color; ctx.lineWidth = 1.6; ctx.stroke();
  ctx.lineTo(w - 1, h); ctx.lineTo(1, h); ctx.closePath();
  ctx.fillStyle = color + "22"; ctx.fill();
}
async function tick() {
  let data;
  try {
    data = await (await fetch("/api/instance/" + encodeURIComponent(NAME))).json();
  } catch { return; }
  if (!data.ok) {
    document.title = NAME + " · NIM instance detail";
    document.getElementById("title").textContent = NAME;
    document.getElementById("status").innerHTML =
      "<span class='dot down'></span>unknown instance";
    return;
  }
  const inst = data.instance;
  const cfg = inst.config || {};
  const m = inst.metrics || {};
  const w = m.windows || {};
  const h = inst.health || {};
  const pg = h.page || {};
  const q = h.queue || {};
  document.title = NAME + " · NIM instance detail";
  document.getElementById("title").textContent = NAME;
  const age = inst.age_s == null ? "" : " · polled " + fmt(inst.age_s, 0) + "s ago";
  document.getElementById("status").innerHTML =
    "<span class='dot " + (inst.up ? "ok" : "down") + "'></span>" +
    (inst.up ? "up" : "down") + age;

  const base = "http://127.0.0.1:" + cfg.port;
  const links = document.getElementById("links");
  links.innerHTML = "";
  [["/health", "wrapper health"], ["/metrics", "raw metrics"], ["/docs", "api docs"]]
    .forEach(([p, label]) => {
      const a = document.createElement("a");
      a.href = base + p; a.textContent = label; a.target = "_blank";
      links.appendChild(a);
    });

  document.getElementById("cards").innerHTML =
    cardHTML(inst.up ? "blue" : "", "Status", inst.up ? "up" : "down") +
    cardHTML("amber", "Active streams", fmt(m.active_streams, 0)) +
    (q.max_concurrency == null ? "" :
      cardHTML("amber", "排队", fmt(q.queued, 0))) +
    cardHTML("blue", "TPS 1s", fmt(w.tps_1s, 2)) +
    cardHTML("blue", "TPS 10s", fmt(w.tps_10s, 2)) +
    cardHTML("blue", "TPS 60s", fmt(w.tps_60s, 2));

  document.getElementById("info").innerHTML =
    row("Port", cfg.port ?? "–") +
    row("Proxy", cfg.proxy ?? "–") +
    row("Node", cfg.node ?? "–") +
    row("Tab label", cfg.label ?? "–") +
    row("Wrapper uptime",
        m.uptime_s == null ? "–" : fmt(m.uptime_s, 0) + "s") +
    row("Last poll",
        inst.age_s == null ? "–" : fmt(inst.age_s, 0) + "s ago") +
    row("Last success",
        inst.last_success_age_s == null ? "never" : fmt(inst.last_success_age_s, 0) + "s ago") +
    (q.max_concurrency == null ? "" :
      row("Concurrency",
          fmt(q.in_use, 0) + " 在用 · " + fmt(q.free, 0) + " 空闲 · " +
          fmt(q.max_concurrency, 0) + " 上限")) +
    (q.max_concurrency == null ? "" :
      row("Queue waits",
          fmt(q.queue_waits_total, 0) + " 次 · 平均 " +
          fmt(q.queue_wait_ms_avg, 0) + "ms"));

  const publicModel = (cfg.model || DEFAULT_MODEL) + "@" +
    (NAME.includes("__") ? NAME.split("__")[0] : NAME.split("-").pop());
  document.getElementById("conn").innerHTML =
    row("Base URL", "<span class='code'>" + ROUTER_V1 + "</span>") +
    row("Model", "<span class='code'>" + publicModel + "</span>") +
    row("Route", ROUTER_V1 + "/chat/completions") +
    row("Direct wrapper", "<span class='code'>" + base + "/v1</span>") +
    (publicModel === DEFAULT_INSTANCE
      ? row("Default", "<span class='sub'>" + DEFAULT_MODEL +
            " (without @node) can route here too</span>") : "")
    + row("Wrong model", "unknown model → <span class='code'>model_not_found</span> · no failover");
  const curlBox = document.getElementById("curlbox");
  curlBox.textContent = curlFor(publicModel);

  const winRow = (label, s) =>
    "<tr><th>" + label + "</th>" +
    "<td class='num'>" + fmt(w["tps_" + s], 2) + "</td>" +
    "<td class='num'>" + fmt(w["req_" + s], 0) + "</td>" +
    "<td class='num'>" + fmt(w["err_" + s], 0) + "</td>" +
    "<td class='num'>" + fmt(w["ptok_" + s], 0) + "</td>" +
    "<td class='num'>" + fmt(w["dur_avg_" + s], 2) + "</td></tr>";
  document.getElementById("wins").innerHTML =
    "<tr><th></th><th>TPS</th><th>reqs</th><th>errs</th><th>ptok</th><th>avg dur (s)</th></tr>" +
    winRow("1s", "1s") + winRow("10s", "10s") + winRow("60s", "60s") +
    "<tr><th>reasoning</th><td class='num' colspan='5'>" +
    fmt(w.tps_60s_rtok, 2) + " tok/s (60s)</td></tr>";

  document.getElementById("totals").innerHTML =
    row("Requests", fmt(m.requests_total, 0)) +
    row("Errors", fmt(m.errors_total, 0)) +
    row("Prompt tokens", fmt(m.prompt_tokens_total, 0)) +
    row("Completion tokens", fmt(m.completion_tokens_total, 0));

  document.getElementById("health").innerHTML =
    row("ok", String(h.ok ?? "–")) +
    row("Backend", h.backend ?? "–") +
    row("Model", h.model ?? "–") +
    row("Page URL", "<span class='sub'>" + (pg.url ?? "–") + "</span>") +
    row("hCaptcha", pg.hcaptcha ?? "–") +
    row("Widget", String(pg.widget ?? "–") + (h.widget_id ? " · " + h.widget_id : "")) +
    row("CDP target", h.target_id ?? "–") +
    row("Proxy", h.proxy ?? "–");

  const hist = inst.history || [];
  drawSeries(document.getElementById("c1"), hist.map(r => r[1]), "#58a6ff");
  drawSeries(document.getElementById("c10"), hist.map(r => r[2]), "#58a6ff");
  drawSeries(document.getElementById("c60"), hist.map(r => r[3]), "#58a6ff");
  drawSeries(document.getElementById("ca"), hist.map(r => r[4]), "#d29922");

  const box = document.getElementById("lasterr");
  const errText = m.last_error
    ? "last request error (" + fmt(m.last_error_age_s, 0) + "s ago): " + m.last_error
    : (inst.error ? "poll error: " + inst.error : "");
  if (errText) { box.textContent = errText; box.classList.remove("hidden"); }
  else { box.classList.add("hidden"); }
}
tick();
setInterval(tick, 1000);
</script>
</body>
</html>
"""


def overview_page() -> str:
    return (
        PAGE.replace("__TTFT_CHARTS__", TTFT_CHARTS)
        .replace("__PROXY_CHARTS__", PROXY_CHARTS)
        .replace("__REQUEST_METRIC_CHARTS__", REQUEST_METRIC_CHARTS)
        .replace("__ROUTER_V1__", ROUTER_V1)
        .replace("__ROUTER_BASE__", f"http://127.0.0.1:{ROUTER_PORT}")
        .replace("__DEFAULT_MODEL__", DEFAULT_MODEL)
        .replace("__DEFAULT_INSTANCE__", DEFAULT_INSTANCE)
        .replace("__WINDOW_OPTIONS__", "".join(
            f'<option value="{seconds}"{ " selected" if seconds == DEFAULT_WINDOW_S else ""}>'
            f'{label}</option>'
            for seconds, label in WINDOW_OPTIONS.items()
        ))
    )


def egress_monitor_page() -> str:
    return EGRESS_MONITOR_PAGE.replace("__EGRESS_MONITOR_PAGE__", EGRESS_MONITOR_SCRIPT)


def egress_monitor_diagnostics_page() -> str:
    return EGRESS_MONITOR_DIAGNOSTICS_PAGE.replace(
        "__EGRESS_MONITOR_DIAGNOSTICS__", EGRESS_MONITOR_DIAGNOSTICS_SCRIPT
    )


def egress_monitor_node_page() -> str:
    return EGRESS_MONITOR_NODE_PAGE.replace(
        "__EGRESS_MONITOR_NODE__", EGRESS_MONITOR_NODE_SCRIPT
    )


def detail_page() -> str:
    return (
        DETAIL_PAGE.replace("__ROUTER_V1__", ROUTER_V1)
        .replace("__DEFAULT_MODEL__", DEFAULT_MODEL)
        .replace("__DEFAULT_INSTANCE__", DEFAULT_INSTANCE)
    )


def control_action(payload: dict) -> tuple[int, dict]:
    """Forward one dashboard action to the standalone lifecycle controller."""
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        f"{LIFECYCLE_URL}/api/models/action",
        data=data,
        headers={"content-type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            body = json.loads(exc.read().decode("utf-8"))
        except (ValueError, OSError):
            body = {"ok": False, "error": f"controller HTTP {exc.code}"}
        return exc.code, body


def provider_for_model(model: Any) -> str | None:
    """Resolve a canonical base model id to its dashboard provider group."""
    if (
        not isinstance(model, str) or not model.strip()
        or "@" in model or any(char.isspace() for char in model)
    ):
        return None
    if model_by_public_id(model) is not None:
        return "playground"
    routing = router_state.get("routing") or {}
    nim = routing.get("nim") or {}
    if (
        model in (nim.get("models") or [])
        or model in (nim.get("models_state") or {})
    ):
        return "nim"
    go = routing.get("opencode_go") or {}
    if (
        model in (go.get("models") or [])
        or model in (go.get("models_state") or {})
    ):
        return "opencode-go"
    return None


def smoke_action(payload: dict) -> tuple[int, dict]:
    """Start one background smoke run after server-side eligibility checks."""
    model = payload.get("model")
    provider = provider_for_model(model)
    if provider is None:
        return 404, {
            "ok": False,
            "error": "unknown base model id; smoke runs require a base model card",
            "code": "model_not_found",
        }
    try:
        return 202, smoke_manager.start(model, provider)
    except SmokeJobError as exc:
        return exc.status, {"ok": False, "error": str(exc), "code": exc.code}


def smoke_cancel_action(payload: dict) -> tuple[int, dict]:
    try:
        return 200, smoke_manager.cancel()
    except SmokeJobError as exc:
        return exc.status, {"ok": False, "error": str(exc), "code": exc.code}


def _cache_race_settings(result: dict) -> None:
    if not isinstance(result.get("models"), dict):
        return
    with _lock:
        race_settings_state["ok"] = True
        race_settings_state["snapshot"] = result
        race_settings_state["error"] = None
        race_settings_state["updated"] = time.time()


def playground_race_action(payload: dict, path: str) -> tuple[int, dict]:
    """Proxy manual race settings, enforcing only the active smoke-run lock."""
    if payload.get("action") == "set_model":
        model = payload.get("model")
        active = smoke_manager.snapshot().get("job") or {}
        if (
            active.get("status") == "running"
            and active.get("provider") == "playground"
            and active.get("model") == model
        ):
            return 409, {
                "ok": False,
                "error": "该模型正在运行 Smoke；竞速设置已锁定，结束后再修改。",
                "code": "smoke_run_active",
            }
    status, result = _router_settings_action(payload, path, 10)
    if status == 200 and isinstance(result, dict):
        _cache_race_settings(result)
    return status, result


def _router_settings_action(
    payload: dict | None, path: str, timeout: float,
) -> tuple[int, dict]:
    """Forward one fixed control path without forwarding browser credentials."""
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        f"{ROUTER_BASE}{path}",
        data=data,
        headers={"content-type": "application/json"},
        method="GET" if data is None else "POST",
    )
    open_request = (
        _NETWORK_PROXY_CONTROL_OPENER.open if path == "/control/network-proxy"
        else urllib.request.urlopen
    )
    try:
        with open_request(request, timeout=timeout) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            body = json.loads(exc.read().decode("utf-8"))
        except (ValueError, OSError):
            body = {"error": {"message": f"router HTTP {exc.code}"}}
        return exc.code, body
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return 503, {
            "error": {
                "message": "无法连接本地路由，设置未更改。",
                "type": "server_error",
                "code": "settings_unavailable",
            },
        }


def opencode_go_settings_action(
    payload: dict | None,
    path: str = "/control/opencode-go/settings",
) -> tuple[int, dict]:
    """Forward Go settings and tests to the loopback router only."""
    # Model catalog sync may use the router's 20s upstream timeout.
    return _router_settings_action(payload, path, 30)


NIM_SETTINGS_ROUTES = {
    "/api/nim/settings": ("/control/nim/settings", 45),
    "/api/nim/test": ("/control/nim/test", 300),
    "/api/nim/test-key": ("/control/nim/test-key", 45),
}
NIM_UPSTREAM_TO_PUBLIC = {
    upstream: public for public, (upstream, _) in NIM_SETTINGS_ROUTES.items()
}
PROTECTED_POST_ROUTES = {
    "/api/model-proxy",
    "/api/playground-race/settings",
    "/api/smoke",
    "/api/smoke/cancel",
    "/api/opencode-go/settings",
    "/api/opencode-go/test",
    "/api/network-proxy",
    *NIM_SETTINGS_ROUTES,
}


def nim_settings_action(
    payload: dict | None,
    path: str = "/control/nim/settings",
) -> tuple[int, dict]:
    """Forward NIM controls with a timeout specific to the selected route."""
    public_path = NIM_UPSTREAM_TO_PUBLIC.get(path)
    if public_path is None:
        return 404, {"error": {"message": "unknown NIM control endpoint"}}
    _, timeout = NIM_SETTINGS_ROUTES[public_path]
    return _router_settings_action(payload, path, timeout)


def images_page() -> str:
    """Embed the standalone console without changing its direct-port behavior."""
    from nim_openai.image_dashboard import DASHBOARD_HTML

    return (
        DASHBOARD_HTML
        .replace("__IMAGE_API_PREFIX__", "/images")
        .replace("__IMAGE_EMBEDDED__", "true")
    )


def _image_api_key() -> str:
    key = os.environ.get("NIM_IMAGE_API_KEY", "").strip()
    if key:
        return key
    try:
        key = Path(IMAGE_API_KEY_FILE).read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise RuntimeError("local image API key is unavailable") from exc
    if not key:
        raise RuntimeError("local image API key is unavailable")
    return key


def _image_json(upstream_path: str, timeout: float) -> dict:
    status, content_type, body = _image_upstream(
        upstream_path, timeout=timeout,
    )
    if status != 200:
        raise RuntimeError(f"Images provider HTTP {status}")
    try:
        result = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ValueError("Images provider returned invalid JSON") from exc
    if not isinstance(result, dict):
        raise ValueError("Images provider returned a non-object response")
    return result


def _rewrite_image_urls(result: dict) -> dict:
    """Keep generated URLs on the authenticated dashboard origin."""
    for collection in ("images", "data"):
        items = result.get(collection)
        if not isinstance(items, list):
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            url = item.get("url")
            if not isinstance(url, str):
                continue
            parsed = urllib.parse.urlsplit(url)
            if (
                not parsed.scheme and not parsed.netloc
                and parsed.path.startswith("/v1/images/files/")
            ):
                suffix = (
                    f"?{parsed.query}" if parsed.query else ""
                ) + (f"#{parsed.fragment}" if parsed.fragment else "")
                item["url"] = "/images" + parsed.path + suffix
    return result


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_IMAGE_OPENER = urllib.request.build_opener(_NoRedirect)
_NETWORK_PROXY_CONTROL_OPENER = urllib.request.build_opener(
    urllib.request.ProxyHandler({}), _NoRedirect,
)


def _image_unavailable() -> tuple[int, str, bytes]:
    return 503, "application/json", json.dumps({
        "error": {
            "message": "Images provider unavailable",
            "type": "server_error",
            "code": "images_unavailable",
        },
    }).encode("utf-8")


def _image_upstream(
    upstream_path: str, *, timeout: float, payload: dict | None = None,
) -> tuple[int, str, bytes]:
    """Forward to one fixed Images path, never forwarding browser credentials."""
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {"Authorization": f"Bearer {_image_api_key()}"}
    if data is not None:
        headers["content-type"] = "application/json"
    request = urllib.request.Request(
        IMAGE_URL + upstream_path,
        data=data,
        headers=headers,
        method="POST" if data is not None else "GET",
    )
    try:
        with _IMAGE_OPENER.open(request, timeout=timeout) as response:
            return (
                response.status,
                response.headers.get("content-type", "application/octet-stream"),
                response.read(),
            )
    except urllib.error.HTTPError as exc:
        # A redirect is returned as-is but never followed with our bearer.
        try:
            error_body = exc.read()
        except (HTTPException, OSError):
            return _image_unavailable()
        return (
            exc.code,
            exc.headers.get("content-type", "application/octet-stream"),
            error_body,
        )
    except (urllib.error.URLError, TimeoutError, OSError, HTTPException):
        return _image_unavailable()


def image_get_action(path: str) -> tuple[int, str, bytes]:
    if path.startswith(IMAGE_FILE_PREFIX):
        name = urllib.parse.unquote(path[len(IMAGE_FILE_PREFIX):])
        if (
            not name or not name.isascii()
            or not all(char.isalnum() or char in "._-" for char in name)
            or name != Path(name).name
            or Path(name).suffix not in {".jpg", ".png"}
        ):
            body = json.dumps({
                "error": {"message": "image file not found", "code": "file_not_found"},
            }).encode("utf-8")
            return 404, "application/json", body
        return _image_upstream(f"/v1/images/files/{name}", timeout=20)
    route = IMAGE_GET_ROUTES.get(path)
    if route is None:
        body = json.dumps({"error": {"message": "not found"}}).encode("utf-8")
        return 404, "application/json", body
    upstream_path, timeout = route
    return _image_upstream(upstream_path, timeout=timeout)


def image_post_action(path: str, payload: dict) -> tuple[int, str, bytes]:
    route = IMAGE_POST_ROUTES.get(path)
    if route is None:
        body = json.dumps({"error": {"message": "not found"}}).encode("utf-8")
        return 404, "application/json", body
    upstream_path, timeout = route
    status, content_type, body = _image_upstream(
        upstream_path, timeout=timeout, payload=payload,
    )
    if content_type.split(";", 1)[0].strip().lower() == "application/json":
        try:
            result = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            pass
        else:
            if isinstance(result, dict):
                body = json.dumps(_rewrite_image_urls(result)).encode("utf-8")
    return status, content_type, body


def _same_origin_post(headers) -> tuple[int, dict] | None:
    def forbidden():
        return 403, {
            "error": {
                "message": "cross-site dashboard requests are not allowed",
                "type": "invalid_request_error",
                "code": "cross_site_forbidden",
            },
        }

    fetch_site = headers.get("sec-fetch-site", "").lower()
    host = headers.get("host", "").lower()
    parsed_host = urllib.parse.urlsplit("//" + host)
    try:
        parsed_host.port
    except ValueError:
        return forbidden()
    valid_host = (
        parsed_host.hostname in {"127.0.0.1", "localhost", "::1"}
        and parsed_host.username is None and parsed_host.password is None
        and not parsed_host.path and not parsed_host.query
        and not parsed_host.fragment
    )
    if fetch_site in {"cross-site", "same-site"} or not valid_host:
        return forbidden()
    origin = headers.get("origin")
    if origin:
        parsed = urllib.parse.urlsplit(origin)
        if (
            parsed.scheme != "http" or parsed.netloc.lower() != host
            or parsed.username is not None or parsed.password is not None
            or parsed.path or parsed.query or parsed.fragment
        ):
            return forbidden()
    return None


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 (stdlib API)
        split = urllib.parse.urlsplit(self.path)
        path = split.path
        if path.startswith("/api/context7-cache/"):
            kind = path[len("/api/context7-cache/"):]
            status, result = context7_cache_api(kind, split.query)
            body = json.dumps(result, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("content-type", "application/json; charset=utf-8")
            self.send_header("content-length", str(len(body)))
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        if path == "/api/egress-monitor/export.jsonl":
            if split.query:
                self.send_error(400)
                return
            status, body, ctype = egress_monitor_export()
            self.send_response(status)
            self.send_header("content-type", ctype)
            self.send_header("content-length", str(len(body)))
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        if path.startswith("/api/egress-monitor/"):
            kind = path[len("/api/egress-monitor/"):]
            status, result = egress_monitor_api(kind, split.query)
            self.send_response(status)
            body = json.dumps(result, ensure_ascii=False).encode("utf-8")
            self.send_header("content-type", "application/json; charset=utf-8")
            self.send_header("content-length", str(len(body)))
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        status = 200
        if path == "/images":
            body = images_page().encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif path.startswith("/images/"):
            try:
                status, ctype, body = image_get_action(path)
            except RuntimeError:
                status, ctype, body = 503, "application/json", json.dumps({
                    "error": {
                        "message": "Images provider unavailable",
                        "type": "server_error",
                        "code": "images_unavailable",
                    },
                }).encode("utf-8")
        elif path == "/api/playground-race/settings":
            status, result = _router_settings_action(
                None, "/control/playground-race/settings", 10,
            )
            body = json.dumps(result).encode("utf-8")
            ctype = "application/json"
        elif path == "/api/smoke":
            body = json.dumps(smoke_manager.snapshot()).encode("utf-8")
            ctype = "application/json"
        elif path == "/api/smoke/runs":
            query = urllib.parse.parse_qs(split.query)
            model = (query.get("model") or [""])[0]
            result = {
                "ok": True,
                "model": model,
                "runs": smoke_manager.list_runs(model) if model else [],
            }
            body = json.dumps(result).encode("utf-8")
            ctype = "application/json"
        elif path.startswith("/api/smoke/runs/"):
            parts = path[len("/api/smoke/runs/"):].split("/")
            payload = None
            if len(parts) == 3 and parts[2] == "download":
                model = urllib.parse.unquote(parts[0])
                run_id = urllib.parse.unquote(parts[1])
                payload = smoke_manager.download_payload(model, run_id)
            if payload is None:
                self.send_error(404)
                return
            body = json.dumps(
                payload, ensure_ascii=False, indent=2,
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("content-type", "application/json; charset=utf-8")
            self.send_header(
                "content-disposition",
                f'attachment; filename="smoke-{parts[1]}.json"',
            )
            self.send_header("content-length", str(len(body)))
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        elif path == "/api/network-proxy":
            status, result = _router_settings_action(None, "/control/network-proxy", 12)
            body = json.dumps(result).encode("utf-8")
            ctype = "application/json"
        elif path == "/api/opencode-go/settings":
            status, result = opencode_go_settings_action(None)
            body = json.dumps(result).encode("utf-8")
            ctype = "application/json"
        elif path == "/model-proxy.html":
            body = (NIM_SETTINGS_PAGE.parent / "model-proxy.html").read_bytes()
            ctype = "text/html; charset=utf-8"
        elif path == "/api/model-proxy":
            endpoint = "/control/model-proxy"
            params = urllib.parse.parse_qs(split.query)
            if "window" in params:
                try:
                    window = int(params["window"][0])
                except ValueError:
                    window = 0
                if window not in WINDOW_OPTIONS:
                    self.send_error(400)
                    return
                endpoint += f"?window={window}"
            status, result = _router_settings_action(None, endpoint, 10)
            body = json.dumps(result).encode("utf-8")
            ctype = "application/json"
        elif path == "/api/nim/settings":
            status, result = nim_settings_action(None)
            body = json.dumps(result).encode("utf-8")
            ctype = "application/json"
        elif path == "/api/stats":
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
            try:
                window = int(query.get("window", [DEFAULT_WINDOW_S])[0])
            except ValueError:
                window = DEFAULT_WINDOW_S
            if query.get("view") == ["compact"]:
                body = stats_json(window)
            else:
                body = json.dumps(api_stats(window)).encode("utf-8")
            ctype = "application/json"
        elif path.startswith("/api/instance/"):
            name = urllib.parse.unquote(path[len("/api/instance/"):])
            result = api_instance(name)
            body = json.dumps(result).encode("utf-8")
            ctype = "application/json"
            if not result["ok"]:
                self.send_response(404)
                self.send_header("content-type", ctype)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
        elif path in ("/", "/index.html"):
            body = overview_page().encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif path in ("/egress-monitor", "/egress-monitor.html"):
            body = egress_monitor_page().encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif path == "/egress-monitor/diagnostics":
            body = egress_monitor_diagnostics_page().encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif path == "/egress-monitor/node":
            body = egress_monitor_node_page().encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif path.startswith("/instance/"):
            body = detail_page().encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif path in ("/context7-cache", "/context7-cache.html"):
            if CONTEXT7_CACHE_PAGE.is_file():
                body = CONTEXT7_CACHE_PAGE.read_bytes()
            else:
                body = b"<h1>context7 cache dashboard not found</h1>"
            ctype = "text/html; charset=utf-8"
        elif path == "/opencode-go-settings.html":
            if OPENCODE_GO_SETTINGS_PAGE.is_file():
                body = OPENCODE_GO_SETTINGS_PAGE.read_bytes()
            else:
                body = b"<h1>opencode-go-settings.html not found</h1>"
            ctype = "text/html; charset=utf-8"
        elif path == "/nim-settings.html":
            if NIM_SETTINGS_PAGE.is_file():
                body = NIM_SETTINGS_PAGE.read_bytes()
            else:
                body = b"<h1>nim-settings.html not found</h1>"
            ctype = "text/html; charset=utf-8"
        elif path == "/how-to-connect.html":
            doc = Path(__file__).resolve().parents[1] / "reports" / "router" / "how-to-connect.html"
            if doc.is_file():
                body = doc.read_bytes()
            else:
                body = b"<h1>how-to-connect.html not found</h1>"
            ctype = "text/html; charset=utf-8"
        else:
            self.send_error(404)
            return
        self.send_response(status)
        self.send_header("content-type", ctype)
        self.send_header("content-length", str(len(body)))
        self.send_header("cache-control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802 (stdlib API)
        path = urllib.parse.urlsplit(self.path).path
        if path not in {
            "/api/model-proxy",
            "/api/control/models",
            "/api/playground-race/settings",
            "/api/smoke",
            "/api/smoke/cancel",
            "/api/opencode-go/settings",
            "/api/opencode-go/test",
            *NIM_SETTINGS_ROUTES,
            "/api/network-proxy",
            *IMAGE_POST_ROUTES,
        }:
            self.send_error(404)
            return
        if path in IMAGE_POST_ROUTES or path in PROTECTED_POST_ROUTES:
            rejected = _same_origin_post(self.headers)
            if rejected is not None:
                status, result = rejected
                body = json.dumps(result).encode("utf-8")
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.send_header("cache-control", "no-store")
                self.end_headers()
                self.wfile.write(body)
                return
        try:
            length = int(self.headers.get("content-length", "0"))
        except ValueError:
            length = 0
        if length <= 0 or length > 1_000_000:
            body = json.dumps({"ok": False, "error": "invalid body size"}).encode(
                "utf-8"
            )
            status = 400
        else:
            try:
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                payload = None
            if not isinstance(payload, dict):
                body = json.dumps({"ok": False, "error": "object required"}).encode(
                    "utf-8"
                )
                status = 400
            else:
                if path.startswith("/images/"):
                    try:
                        status, ctype, body = image_post_action(path, payload)
                    except RuntimeError:
                        status, ctype, body = 503, "application/json", json.dumps({
                            "error": {
                                "message": "Images provider unavailable",
                                "type": "server_error",
                                "code": "images_unavailable",
                            },
                        }).encode("utf-8")
                    self.send_response(status)
                    self.send_header("content-type", ctype)
                    self.send_header("content-length", str(len(body)))
                    self.send_header("cache-control", "no-store")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if path == "/api/model-proxy":
                    status, result = _router_settings_action(payload, "/control/model-proxy", 300)
                elif path == "/api/playground-race/settings":
                    status, result = playground_race_action(
                        payload, "/control/playground-race/settings",
                    )
                elif path == "/api/smoke":
                    status, result = smoke_action(payload)
                elif path == "/api/smoke/cancel":
                    status, result = smoke_cancel_action(payload)
                elif path == "/api/network-proxy":
                    status, result = _router_settings_action(payload, "/control/network-proxy", 12)
                elif path == "/api/opencode-go/settings":
                    status, result = opencode_go_settings_action(payload)
                elif path == "/api/opencode-go/test":
                    status, result = opencode_go_settings_action(
                        payload, "/control/opencode-go/test",
                    )
                elif path in NIM_SETTINGS_ROUTES:
                    upstream_path, _ = NIM_SETTINGS_ROUTES[path]
                    status, result = nim_settings_action(payload, upstream_path)
                else:
                    status, result = control_action(payload)
                body = json.dumps(result).encode("utf-8")
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.send_header("cache-control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args) -> None:  # silence request logs
        pass


def main() -> None:
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == "terminal":
        from nim_terminal import run_terminal
        run_terminal()
        return
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    threading.Thread(target=rescan_loop, daemon=True).start()
    threading.Thread(target=router_poll_loop, daemon=True).start()
    threading.Thread(target=control_poll_loop, daemon=True).start()
    threading.Thread(target=race_poll_loop, daemon=True).start()
    threading.Thread(target=nebula_poll_loop, daemon=True).start()
    threading.Thread(target=image_poll_loop, daemon=True).start()
    print(
        f"nim dashboard: http://127.0.0.1:{PORT} "
        f"(scanning {INSTANCES_DIR})",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
