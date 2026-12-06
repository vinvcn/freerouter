"""Focused regressions for dashboard request-event aggregation and polling."""
from __future__ import annotations

from collections import deque
import io
import json
import threading
import time

import pytest

from scripts import nim_dashboard as dash
from tests.test_dashboard import load_dashboard


@pytest.fixture()
def fresh_dash():
    return load_dashboard()


def sample(tokens: int = 100, ttft: float = 2, generation: float = 8) -> dict:
    return dash.request_metric_sample(
        completion_tokens=tokens, duration_s=ttft + generation,
        ttft_s=ttft, stream=True,
    )


def history(*, rows=None, minutes=None, events=(), event_scopes=()):
    return (
        {}, {}, {}, (), (), {}, {}, (), False,
        rows or {}, minutes or {}, events, set(event_scopes),
    )


def clear_request_events() -> None:
    dash._request_metric_events.clear()
    dash._request_metric_event_scopes.clear()


def test_wrapper_events_supersede_counter_and_router_playground_totals() -> None:
    now = 1000.0
    scopes = [
        "playground|model|node-a",
        "playground|model|node-b",
        "playground",  # Router cache/legacy rollup: not a request-event source.
    ]
    events = [
        {"scope": scopes[0], "end_ts": now - 5, **sample(100)},
        {"scope": scopes[1], "end_ts": now - 5, **sample(20, 8, 2)},
    ]
    counters = {
        # Counter polling runs beside raw-event polling; neither may double-add.
        scope: deque([{"ts": now - 5, **sample(1000)}])
        for scope in (*scopes[:2], "playground")
    }
    source = history(
        rows=counters, events=events, event_scopes=set(scopes[:2]),
    )
    result = dash._request_window_totals(scopes, now, 300, source)
    assert result["tokens"] == 120
    assert result["ttft_samples"] == 2
    for scope in scopes[:2]:
        leaf = dash._request_window_totals([scope], now, 300, source)
        assert leaf["tokens"] == (100 if scope.endswith("node-a") else 20)
        assert leaf["ttft_samples"] == 1
    overall = result
    for kind in ("gtps", "tps", "ttft"):
        buckets = dash._request_metric_buckets(scopes, now, 300, kind, source)
        for field in ("tokens", "tps_samples", "ttft_samples"):
            assert sum(bucket[field] for bucket in buckets) == pytest.approx(
                overall[field]
            ), (kind, field)


def test_api_stats_playground_card_uses_wrapper_raw_events_once(fresh_dash) -> None:
    dash = fresh_dash
    name = "node-a"
    model = "playground/moonshotai/kimi-k3.1-pro"
    scope = f"playground|{model}|{name}"
    ended = time.time() - 1
    dash.state[name] = {
        "config": {"name": name, "port": "8000", "model": model},
        "metrics": {"ok": True, "windows": {}},
        "health": {"ok": True}, "history": deque(), "up": True,
        "error": None, "updated": ended, "last_success": ended,
    }
    dash._request_metric_events.append({
        "scope": scope, "end_ts": ended, **sample(),
    })
    dash._request_metric_event_scopes.add(scope)
    # Simulate the independently maintained cumulative/counter sources too.
    dash._record_request_sample(scope, ended, {
        **sample(1000), "ttft_ms_total": 2000, "ttft_samples_total": 1,
    }, baseline=False)
    dash._record_request_sample("playground", ended, {
        **sample(1000), "ttft_ms_total": 2000, "ttft_samples_total": 1,
    }, baseline=False)
    stats = dash.api_stats(window=300)
    provider = next(p for p in stats["providers"] if p["id"] == "playground")
    assert provider["metrics"]["request_metrics"]["tokens"] == 100
    assert provider["models"][0]["metrics"]["request_metrics"]["tokens"] == 100
    assert provider["models"][0]["leaves"][0]["metrics"]["request_metrics"]["tokens"] == 100


def test_raw_and_counter_events_share_the_half_open_window_boundary() -> None:
    now = 1000.0
    raw_scope = "playground|model|raw"
    counter_scope = "playground|model|counter"
    event = sample()
    raw = [
        {"scope": raw_scope, "end_ts": now - 300, **event},
        {"scope": raw_scope, "end_ts": now - 1, **event},
        {"scope": raw_scope, "end_ts": now, **event},
    ]
    counters = {
        counter_scope: deque([
            {"ts": now - 300, **event},
            {"ts": now - 1, **event},
            {"ts": now, **event},
        ]),
    }
    result = dash._request_window_totals(
        [raw_scope, counter_scope], now, 300,
        history(rows=counters, events=raw, event_scopes={raw_scope}),
    )
    assert result["tokens"] == 400
    assert result["ttft_samples"] == 4


def test_incomplete_raw_history_disables_percentiles_without_losing_totals() -> None:
    now = 1000.0
    raw_scope = "playground|model|raw"
    other_scope = "playground|model|other"
    event = sample()
    events = [
        {"scope": raw_scope, "end_ts": now - 5, **event},
        {"scope": other_scope, "end_ts": now - 5, **event},
    ]
    result = dash._request_window_totals(
        [raw_scope, other_scope], now, 300,
        # A cursor reset can leave only some selected scopes with raw events.
        history(events=events, event_scopes={raw_scope}),
    )
    assert result["tokens"] == 200
    assert result["ttft_mean_ms"] == 2000
    assert result["ttft_stddev_ms"] == 0
    assert result["ttft_p30_ms"] is None
    assert result["ttft_p90_ms"] is None
    assert result["ttft_p90_available"] is False


def test_incomplete_raw_bucket_does_not_fabricate_percentiles() -> None:
    now = 1000.0
    raw_scope = "playground|model|raw"
    other_scope = "playground|model|other"
    event = sample()
    buckets = dash._request_metric_buckets(
        [raw_scope, other_scope], now, 300, "ttft",
        history(
            events=[
                {"scope": raw_scope, "end_ts": now - 5, **event},
                {"scope": other_scope, "end_ts": now - 5, **event},
            ],
            event_scopes={raw_scope},
        ),
    )
    populated = next(bucket for bucket in buckets if bucket["ttft_samples"])
    assert populated["ttft_samples"] == 2
    assert populated["ttft_p30_ms"] is None
    assert populated["ttft_p90_ms"] is None
    assert populated["ttft_stddev_ms"] == 0


def test_request_metric_series_matches_legacy_bucket_semantics() -> None:
    now = 1796274000.0
    raw_scope = "playground|model|raw"
    old_scope = "playground|model|old"
    api_scope = "nim|model|account"
    raw = [
        {"scope": raw_scope, "end_ts": now - 86400 + 60, **sample(100, 2, 8)},
        {"scope": raw_scope, "end_ts": now - 3600, **sample(20, 8, 2)},
        {"scope": raw_scope, "end_ts": now - 10, **sample(60, 4, 6)},
    ]
    counters = {old_scope: deque([{"ts": now - 10, **sample(30, 5, 5)}])}
    minutes = {old_scope: deque([
        {"ts": now - 86400 + 60, **sample(40, 3, 7)},
    ])}
    api = ({
        "provider": "nim", "model": "model", "account": "account",
        "status": "ok", "stream": True, "start_ts": now - 20,
        "end_ts": now - 10, "first_token_ts": now - 13,
        "completion_tokens": 50,
    },)
    source = (
        {}, {}, {}, (), (), {}, {}, api, True, counters, minutes, raw, {raw_scope},
    )
    result = dash.request_metric_series(
        [raw_scope, old_scope, api_scope], now, 172800, source,
    )
    assert result["request_metrics"] == dash._request_window_totals(
        [raw_scope, old_scope, api_scope], now, 172800, source,
    )
    for kind in ("gtps", "tps", "ttft"):
        assert result["request_series"][kind] == dash._request_metric_buckets(
            [raw_scope, old_scope, api_scope], now, 172800, kind, source,
        )
    assert result["request_metrics"]["ttft_p90_ms"] is None
    assert result["request_metrics"]["tokens"] == pytest.approx(300)
    for kind, buckets in result["request_series"].items():
        for field in (
            "tokens", "generation_s_total", "duration_s_total",
            "gtps_samples", "tps_samples", "ttft_samples",
        ):
            assert sum(bucket[field] for bucket in buckets) == pytest.approx(
                result["request_metrics"][field]
            ), (kind, field)


def test_mixed_bucket_aggregation_isolates_fallback_from_window_totals() -> None:
    now = 1000.0
    raw_scope = "playground|model|raw"
    counter_scope = "playground|model|counter"
    api_scope = "nim|model|account"
    raw = [
        {"scope": raw_scope, "end_ts": now - 285, **sample(10, 1, 3)},
        {"scope": raw_scope, "end_ts": now - 245, **sample(20, 2, 4)},
        {"scope": raw_scope, "end_ts": now - 180, **sample(30, 2, 5)},
    ]
    counters = {counter_scope: deque([
        {"ts": now - 285, **sample(50, 5, 7)},
        {"ts": now - 230, **sample(60, 6, 8)},
        {"ts": now - 70, **sample(70, 7, 9)},
    ])}
    api = tuple({
        "provider": "nim", "model": "model", "account": "account",
        "status": "ok", "stream": True, "start_ts": ended - duration,
        "end_ts": ended, "first_token_ts": ended - duration + ttft,
        "completion_tokens": tokens,
    } for ended, tokens, ttft, duration in (
        (now - 240, 80, 2, 10),
        (now - 190, 90, 4, 12),
    ))
    source = history(
        rows=counters, events=raw, event_scopes={raw_scope},
    )[:7] + (api, True, counters, {}, raw, {raw_scope})
    scopes = [raw_scope, counter_scope, api_scope]

    buckets = dash._request_metric_buckets(scopes, now, 300, "ttft", source)
    overall = dash._request_window_totals(scopes, now, 300, source)
    populated = [bucket for bucket in buckets if bucket["tokens"]]
    assert [bucket["tokens"] for bucket in populated] == [
        60, 20, 80, 60, 90, 30, 70,
    ]
    assert [bucket["duration_s_total"] for bucket in populated] == [
        16, 6, 10, 14, 12, 7, 16,
    ]
    assert [bucket["generation_s_total"] for bucket in populated] == [
        10, 4, 8, 8, 8, 5, 9,
    ]
    for field in ("gtps_samples", "tps_samples", "ttft_samples"):
        assert [bucket[field] for bucket in populated] == [2, 1, 1, 1, 1, 1, 1]
    assert overall["tokens"] == 410
    for field in (
        "tokens", "generation_s_total", "duration_s_total",
        "gtps_samples", "tps_samples", "ttft_samples",
    ):
        assert sum(bucket[field] for bucket in buckets) == pytest.approx(
            overall[field]
        ), field

    mixed, raw, api, counter, api_later, raw_later, counter_later = populated
    for bucket in (mixed, counter, counter_later):
        # Counter-only TTFT cannot be mixed into an allegedly exact percentile.
        assert bucket["ttft_p30_ms"] is None
        assert bucket["ttft_p90_ms"] is None
        assert bucket["ttft_p90_available"] is False
    # Squared counters retain exact population sigma even when percentiles hide.
    assert mixed["ttft_stddev_ms"] == pytest.approx(2000)
    assert counter["ttft_stddev_ms"] == 0
    assert counter_later["ttft_stddev_ms"] == 0
    # A bucket without counter-only TTFT retains its actual raw distribution.
    for bucket, expected_ms in (
        (raw, 2000), (api, 2000), (api_later, 4000), (raw_later, 2000),
    ):
        assert bucket["ttft_stddev_ms"] is None  # one exact sample has no sigma
        assert bucket["ttft_p30_ms"] == expected_ms
        assert bucket["ttft_p90_ms"] == expected_ms
        assert bucket["ttft_p90_available"] is True


def test_request_series_scans_instrumented_events_once_per_metric() -> None:
    class CountingEvent(dict):
        reads = 0

        def get(self, key, default=None):
            if key in {"end_ts", "scope"}:
                type(self).reads += 1
            return super().get(key, default)

    now = 1796274000.0
    raw_scope = "playground|model|raw"
    old_scope = "playground|model|old"
    event = CountingEvent({
        "scope": raw_scope, "end_ts": now - 10, **sample(),
    })
    # Keep an old-scope fallback with samples so each aggregation also exercises
    # the mixed raw/counter percentile path.
    counters = {old_scope: deque([{"ts": now - 10, **sample(20, 8, 2)}])}
    CountingEvent.reads = 0
    result = dash.request_metric_series(
        [raw_scope, old_scope], now, 172800,
        history(
            rows=counters, events=[event] * 100, event_scopes={raw_scope},
        ),
    )
    assert result["request_metrics"]["ttft_p90_ms"] is None
    # The former implementation read every raw event once for every 30-second
    # bucket. One pass per GTPS/TPS/TTFT shape is independent of bucket count.
    assert CountingEvent.reads < 6000, CountingEvent.reads


def test_idle_cursor_drop_resets_scope_and_restores_raw_distribution(
    monkeypatch,
) -> None:
    scope = "playground|model|idle-drop"
    name = "idle-cursor-drop"
    dash._request_metric_event_cursors.pop(name, None)
    clear_request_events()
    responses = iter([
        {
            "ok": True, "generation": "one", "first_seq": 1, "seq": 1,
            "dropped": 0,
            "events": [{"seq": 1, "end_ts": 900, **sample()}],
        },
        {
            # All retained events expired while idle. No generation change and
            # no new rows are available, but this cursor still lost history.
            "ok": True, "generation": "one", "first_seq": 2, "seq": 1,
            "dropped": 1, "events": [],
        },
        {
            "ok": True, "generation": "one", "first_seq": 2, "seq": 2,
            "dropped": 0,
            "events": [{"seq": 2, "end_ts": 1000, **sample(20, 8, 2)}],
        },
    ])

    def urlopen(url, timeout):
        assert timeout == 1
        return io.BytesIO(json.dumps(next(responses)).encode())

    monkeypatch.setattr(dash.urllib.request, "urlopen", urlopen)
    try:
        assert dash._poll_request_metric_events(name, 21872, scope, 901)
        assert dash._poll_request_metric_events(name, 21872, scope, 902)
        assert list(dash._request_metric_events) == []
        assert scope not in dash._request_metric_event_scopes
        assert dash._poll_request_metric_events(name, 21872, scope, 1001)
        result = dash._request_window_totals([scope], 1002, 300)
        assert result["tokens"] == 20
        assert result["ttft_p90_ms"] == 8000
        assert result["ttft_p90_available"] is True
    finally:
        dash._request_metric_event_cursors.pop(name, None)
        clear_request_events()


def test_poll_loop_does_not_hold_global_lock_during_event_http(monkeypatch) -> None:
    name = "alpha"
    entered_http = threading.Event()
    release_http = threading.Event()

    def event_http(url, timeout):
        assert not dash._lock.locked()
        entered_http.set()
        release_http.wait(2)
        return io.BytesIO(json.dumps({
            "ok": True, "generation": "one", "first_seq": 1, "seq": 0,
            "dropped": 0, "events": [],
        }).encode())

    monkeypatch.setattr(dash, "_fetch_json", lambda url, timeout=2: {"ok": True})
    monkeypatch.setattr(dash.time, "sleep", lambda seconds: (_ for _ in ()).throw(StopIteration))
    monkeypatch.setattr(dash.urllib.request, "urlopen", event_http)
    dash.state[name] = {
        "config": {"name": name, "port": "8000", "model": "model"},
        "metrics": None, "health": None, "history": deque(),
        "up": False, "error": None, "updated": 0, "last_success": 0,
    }
    errors = []

    def poll():
        try:
            dash.poll_loop(dash.state[name]["config"])
        except StopIteration:
            pass
        except Exception as exc:  # pragma: no cover - assertion reports details
            errors.append(exc)

    thread = threading.Thread(target=poll)
    thread.start()
    try:
        assert entered_http.wait(2)
        # Prove the dashboard's global state is still commit-able during HTTP.
        with dash._lock:
            dash.state[name]["updated"] = 123
        release_http.set()
        thread.join(2)
        assert not thread.is_alive()
        assert errors == []
    finally:
        release_http.set()
        thread.join(2)


def test_invalid_event_commit_does_not_corrupt_cursor_or_other_scopes(monkeypatch) -> None:
    name = "invalid-event"
    scope = "playground|model|invalid"
    other_scope = "playground|model|valid"
    dash._request_metric_event_cursors.pop(name, None)
    clear_request_events()
    dash._request_metric_events.append({
        "scope": other_scope, "end_ts": 999, **sample(),
    })
    dash._request_metric_event_scopes.add(other_scope)
    monkeypatch.setattr(dash.urllib.request, "urlopen", lambda url, timeout: io.BytesIO(
        json.dumps({
            "ok": True, "generation": "one", "first_seq": 1, "seq": 1,
            "dropped": 0,
            "events": [{"seq": 1, "end_ts": None, **sample()}],
        }).encode(),
    ))
    try:
        assert dash._poll_request_metric_events(name, 21872, scope, 1000) is False
        assert dash._request_metric_event_cursors[name]["seq"] == 0
        assert dash._request_metric_event_cursors[name]["baseline"] is True
        assert [event["scope"] for event in dash._request_metric_events] == [other_scope]
        assert dash._request_metric_event_scopes == {other_scope}
    finally:
        dash._request_metric_event_cursors.pop(name, None)
        clear_request_events()
