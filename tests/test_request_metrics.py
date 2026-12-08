"""Contract tests for the approved per-request metric definitions."""
from __future__ import annotations

from collections import deque
import io
import json

import pytest

from nim_openai.metrics import Metrics
from nim_openai.request_metrics import (
    RequestMetricEventLog,
    add_request_metrics,
    diff_request_metrics,
    empty_request_metrics,
    percentile,
    request_metric_sample,
    request_metrics_totals,
    summarize_request_metrics,
)
from scripts import nim_dashboard as dash


def sample(tokens: int, ttft: float, generation: float) -> dict:
    return request_metric_sample(
        completion_tokens=tokens, duration_s=ttft + generation,
        ttft_s=ttft, stream=True,
    )


def test_overall_and_per_request_means_use_raw_totals() -> None:
    # A: 100 tokens, wait 2s, write 8s. B: 20 tokens, wait 8s, write 2s.
    totals = empty_request_metrics()
    add_request_metrics(totals, sample(100, 2, 8))
    add_request_metrics(totals, sample(20, 8, 2))
    result = summarize_request_metrics(
        totals, ttft_ms_total=10000, ttft_samples_total=2,
        ttft_samples=[2000, 8000],
    )
    assert result["gtps"] == pytest.approx(12)
    assert result["gtps_avg"] == pytest.approx(11.25)
    assert result["tps"] == pytest.approx(6)
    assert result["tps_avg"] == pytest.approx(6)
    assert result["ttft_total_ms"] == 10000
    assert result["ttft_mean_ms"] == 5000
    assert result["ttft_stddev_ms"] == pytest.approx(3000)
    assert result["ttft_p30_ms"] == pytest.approx(3800)
    assert result["ttft_p90_ms"] == pytest.approx(7400)


def test_p30_and_p90_use_linear_interpolation_and_sigma_needs_two_samples() -> None:
    assert percentile([2, 5, 8, 20], 0.3) == pytest.approx(4.7)
    assert percentile([2, 5, 8, 20], 0.9) == pytest.approx(16.4)
    assert percentile([2, 8], 0.9) == pytest.approx(7.4)
    one = sample(100, 2, 8)
    result = summarize_request_metrics(
        one, ttft_ms_total=2000, ttft_samples_total=1, ttft_samples=[2000],
    )
    assert result["ttft_stddev_ms"] is None
    assert result["ttft_p30_ms"] == 2000
    assert result["ttft_p90_ms"] == 2000


def test_non_stream_only_contributes_tps_and_failed_wrapper_does_not_count() -> None:
    m = Metrics()
    m.record_end(stream=False, status="ok", duration_s=10, completion_tokens=100)
    m.record_end(stream=True, status="error", duration_s=20,
                 completion_tokens=200, ttft_s=5)
    snap = m.snapshot()
    assert snap["request_tps_sum"] == pytest.approx(10)
    assert snap["request_tps_samples"] == 1
    assert snap["request_gtps_samples"] == 0
    assert snap["request_ttft_ms_squares_total"] == 0
    assert snap["ttft_samples_total"] == 0


def test_stream_measured_zero_remains_a_real_zero_tps_sample() -> None:
    m = Metrics()
    m.record_end(
        stream=True, status="ok", duration_s=2, ttft_s=0.5,
        request_completion_tokens=0, usage_known=True,
    )
    snap = m.snapshot()
    assert snap["request_tps_sum"] == 0
    assert snap["request_tps_samples"] == 1
    assert snap["request_gtps_sum"] == 0
    assert snap["request_gtps_samples"] == 1
    assert snap["request_duration_samples"] == 1
    assert snap["request_completion_tokens_total"] == 0
    assert len(m.request_metric_events()["events"]) == 1


def test_stream_uses_final_tokens_without_double_counting_incremental_usage() -> None:
    m = Metrics()
    m.record_tokens(completion_delta=100)
    m.record_end(stream=True, status="ok", duration_s=10, ttft_s=2,
                 completion_tokens=0, request_completion_tokens=100)
    snap = m.snapshot()
    assert snap["completion_tokens_total"] == 100
    assert snap["request_completion_tokens_total"] == 100
    assert snap["request_generation_s_total"] == 8
    assert snap["request_gtps_sum"] == pytest.approx(12.5)
    assert snap["request_tps_sum"] == pytest.approx(10)


def test_burst_generation_is_clamped_to_one_second_at_the_source() -> None:
    # Upstream buffered 28 tokens and delivered them 44.49 ms after TTFT.
    # The declared measurement resolution is one second: 28 / 1s, not 629.
    burst = request_metric_sample(
        completion_tokens=28, duration_s=59.277854839,
        ttft_s=59.233367041, stream=True,
    )
    assert burst["request_generation_s_total"] == pytest.approx(1.0)
    assert burst["request_gtps_sum"] == pytest.approx(28.0)
    assert burst["request_gtps_samples"] == 1
    assert burst["request_gtps_completion_tokens_total"] == 28
    assert burst["request_completion_tokens_total"] == 28
    assert burst["request_tps_sum"] == pytest.approx(28 / 59.277854839)
    assert burst["ttft_ms_total"] == pytest.approx(59233.367041)


def test_generation_clamp_keeps_normal_samples_unchanged() -> None:
    normal = sample(100, 2, 8)
    assert normal["request_generation_s_total"] == pytest.approx(8)
    assert normal["request_gtps_sum"] == pytest.approx(12.5)


def test_zero_and_negative_generation_use_one_second_resolution() -> None:
    for duration, ttft in ((10.0, 10.0), (10.0, 11.0)):
        result = request_metric_sample(
            completion_tokens=5, duration_s=duration, ttft_s=ttft, stream=True,
        )
        assert result["request_generation_s_total"] == pytest.approx(1.0)
        assert result["request_gtps_sum"] == pytest.approx(5.0)
        assert result["request_gtps_samples"] == 1


def test_zero_tokens_with_clamped_generation_is_a_real_zero() -> None:
    result = request_metric_sample(
        completion_tokens=0, duration_s=10, ttft_s=9.95, stream=True,
    )
    assert result["request_generation_s_total"] == pytest.approx(1.0)
    assert result["request_gtps_sum"] == 0
    assert result["request_gtps_samples"] == 1


def test_bucket_and_per_sample_means_use_the_clamped_denominator() -> None:
    now = 1796274000.0
    scope = "playground|playground/moonshotai/kimi-k3.1-pro|ph01"
    burst = request_metric_sample(
        completion_tokens=28, duration_s=59.277854839,
        ttft_s=59.233367041, stream=True,
    )
    totals = empty_request_metrics()
    add_request_metrics(totals, burst)
    summary = summarize_request_metrics(totals)
    assert summary["generation_s_total"] == pytest.approx(1.0)
    assert summary["gtps"] == pytest.approx(28.0)
    assert summary["gtps_avg"] == pytest.approx(28.0)
    assert summary["gtps_avg"] < 100
    rows = {scope: [{"ts": now - 10, **burst}]}
    history = (
        {}, {}, {}, (), (), {}, {}, (), False,
        rows, {}, (), set(),
    )
    result = dash._request_metric_buckets([scope], now, 300, "gtps", history)
    current = next(row for row in result if row["ts"] <= now - 10 < row["end_ts"])
    assert current["generation_s_total"] == pytest.approx(1.0)
    assert current["gtps"] == pytest.approx(28.0)
    assert current["gtps_avg"] == pytest.approx(28.0)


def test_missing_ttft_stream_never_creates_a_gtps_sample() -> None:
    result = request_metric_sample(
        completion_tokens=10, duration_s=10, ttft_s=None, stream=True,
    )
    assert result["request_gtps_samples"] == 0
    assert result["request_gtps_sum"] == 0
    assert result["request_tps_samples"] == 1
    assert result["request_completion_tokens_total"] == 10


def test_raw_event_path_uses_the_clamped_denominator() -> None:
    now = 1796274000.0
    scope = "playground|playground/moonshotai/kimi-k3.1-pro|ph01"
    burst = request_metric_sample(
        completion_tokens=28, duration_s=59.277854839,
        ttft_s=59.233367041, stream=True,
    )
    event = {"seq": 1, "scope": scope, "end_ts": now - 10, **burst}
    history = (
        {}, {}, {}, (), (), {}, {}, (), False,
        {}, {}, (event,), {scope},
    )
    result = dash._request_metric_buckets([scope], now, 300, "gtps", history)
    current = next(row for row in result if row["ts"] <= now - 10 < row["end_ts"])
    assert current["generation_s_total"] == pytest.approx(1.0)
    assert current["gtps"] == pytest.approx(28.0)
    assert current["gtps_avg"] == pytest.approx(28.0)


def test_api_usage_event_path_uses_the_clamped_denominator() -> None:
    now = 1796274000.0
    scope = "nim|nim/z-ai/glm-5.3-flash|account-1"
    started, ended = now - 70, now - 10
    first = ended - 0.044487798
    event = {
        "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "status": "ok", "stream": True,
        "start_ts": started, "end_ts": ended, "first_token_ts": first,
        "completion_tokens": 28,
    }
    history = (
        {}, {}, {}, (), (), {}, {}, (event,), True,
        {}, {}, (), set(),
    )
    summary = dash._request_window_totals([scope], now, 300, history)
    assert summary["generation_s_total"] == pytest.approx(1.0)
    assert summary["gtps"] == pytest.approx(28.0)
    assert summary["gtps_avg"] == pytest.approx(28.0)
    assert summary["ttft_mean_ms"] == pytest.approx(59955.512285232544)


def test_bucket_uses_completion_time_and_sums_before_dividing() -> None:
    now = 1796274000.0
    scope = "playground|playground/moonshotai/kimi-k3.1-pro|ph01"
    rows = {scope: [
        {"ts": now - 10, **sample(100, 2, 8)},
        {"ts": now - 10, **sample(20, 8, 2)},
        {"ts": now - 40, **sample(60, 4, 6)},
    ]}
    history = ({}, {}, {}, (), (), {}, {}, (), False, rows, {})
    result = dash._request_metric_buckets([scope], now, 300, "gtps", history)
    current = next(row for row in result if row["ts"] <= now - 10 < row["end_ts"])
    assert current["gtps"] == pytest.approx(12)
    assert current["gtps_avg"] == pytest.approx(11.25)
    older = next(row for row in result if row["ts"] <= now - 40 < row["end_ts"])
    assert older["gtps"] == pytest.approx(10)
    empty = next(row for row in result if row["ts"] <= now - 20 < row["end_ts"])
    assert empty["gtps"] is None
    assert empty["gtps_samples"] == 0


def test_api_usage_events_produce_exact_ttft_sigma_and_p90() -> None:
    now = 1796274000.0
    scope = "nim|nim/z-ai/glm-5.3-flash|account-1"
    events = tuple({
        "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "status": "ok", "stream": True,
        "start_ts": now - 20, "end_ts": now - 10,
        "first_token_ts": now - 20 + ttft,
        "completion_tokens": tokens,
    } for tokens, ttft in ((100, 2), (20, 8)))
    history = ({}, {}, {}, (), (), {}, {}, events, True, {}, {})
    result = dash._request_window_totals([scope], now, 300, history)
    assert result["gtps"] == pytest.approx(12)
    assert result["gtps_avg"] == pytest.approx(11.25)
    assert result["ttft_mean_ms"] == pytest.approx(5000)
    assert result["ttft_stddev_ms"] == pytest.approx(3000)
    assert result["ttft_p90_ms"] == pytest.approx(7400)
    assert result["ttft_p90_available"] is True


def test_counter_source_never_fabricates_p90() -> None:
    now = 1796274000.0
    scope = "playground|playground/moonshotai/kimi-k3.1-pro|ph01"
    rows = {scope: [{"ts": now - 10, **sample(100, 2, 8)}]}
    history = ({}, {}, {}, (), (), {}, {}, (), False, rows, {})
    result = dash._request_window_totals([scope], now, 300, history)
    assert result["ttft_mean_ms"] == 2000
    assert result["ttft_p30_ms"] is None
    assert result["ttft_p90_ms"] is None
    assert result["ttft_p90_available"] is False


def test_playground_raw_events_support_exact_p90_and_completion_buckets() -> None:
    now = 1796274000.0
    scope = "playground|playground/moonshotai/kimi-k3.1-pro|ph01"
    events = [
        {"scope": scope, "end_ts": now - 86400 + 60, **sample(100, 2, 8)},
        {"scope": scope, "end_ts": now - 3600, **sample(20, 8, 2)},
        {"scope": scope, "end_ts": now - 10, **sample(60, 4, 6)},
    ]
    history = ({}, {}, {}, (), (), {}, {}, (), False, {}, {}, events, {scope})
    result = dash._request_window_totals([scope], now, 172800, history)
    assert result["ttft_mean_ms"] == pytest.approx(14000 / 3)
    assert result["ttft_stddev_ms"] == pytest.approx(2494.4382578492946)
    assert result["ttft_p90_ms"] == pytest.approx(7200)
    buckets = dash._request_metric_buckets([scope], now, 172800, "gtps", history)
    old = next(row for row in buckets if row["ts"] <= now - 86400 + 60 < row["end_ts"])
    assert old["gtps"] == pytest.approx(12.5)
    assert sum(row["gtps_samples"] for row in buckets) == 3


def test_non_stream_tokens_do_not_inflate_gtps_numerator() -> None:
    totals = empty_request_metrics()
    add_request_metrics(totals, sample(100, 2, 8))
    add_request_metrics(totals, request_metric_sample(
        completion_tokens=1000, duration_s=10, ttft_s=None, stream=False,
    ))
    result = summarize_request_metrics(totals, ttft_samples=[2000])
    assert result["tokens"] == 1100
    assert result["gtps_tokens"] == 100
    assert result["gtps"] == pytest.approx(12.5)
    assert result["tps"] == pytest.approx(1100 / 20)


def test_idle_counter_polls_never_duplicate_ttft_or_tokens() -> None:
    scope = "playground|playground/moonshotai/kimi-k3.1-pro|ph01"
    cumulative = {
        **sample(100, 2, 8),
        "request_completion_tokens_total": 100,
    }
    dash._record_request_sample(scope, 1000, cumulative, baseline=True)
    dash._record_request_sample(scope, 1001, cumulative, baseline=True)
    idle = dash._scope_request_rows[scope][-1]
    assert all(idle[field] == 0 for field in dash.FIELDS)
    cumulative = {
        field: cumulative.get(field, 0) + sample(20, 8, 2).get(field, 0)
        for field in dash.FIELDS
    }
    cumulative["request_completion_tokens_total"] = 120
    dash._record_request_sample(scope, 1002, cumulative, baseline=True)
    added = dash._scope_request_rows[scope][-1]
    assert added["ttft_ms_total"] == 8000
    assert added["ttft_samples_total"] == 1
    assert added["request_completion_tokens_total"] == 20


def test_event_cursor_does_not_replay_unchanged_history(monkeypatch) -> None:
    scope = "playground|playground/moonshotai/kimi-k3.1-pro|ph01"
    name = "cursor-test"
    dash._request_metric_event_cursors.pop(name, None)
    dash._request_metric_events.clear()
    dash._request_metric_event_scopes.clear()
    events = [{"seq": 1, "end_ts": 1000, **sample(100, 2, 8)}]
    payloads = iter((0, 1))

    def urlopen(url, timeout):
        assert timeout == 1
        assert f"since={next(payloads)}" in url
        since = int(url.split("since=", 1)[1])
        raw = json.dumps({
            "ok": True, "generation": "one", "first_seq": 1, "seq": 1,
            "dropped": 0,
            "events": [event for event in events if event["seq"] > since],
        }).encode()
        return io.BytesIO(raw)

    monkeypatch.setattr(dash.urllib.request, "urlopen", urlopen)
    assert dash._poll_request_metric_events(name, 21872, scope, 1001)
    assert dash._poll_request_metric_events(name, 21872, scope, 1002)
    assert len(dash._request_metric_events) == 1
    summary = dash._request_window_totals([scope], 1002, 300)
    assert summary["ttft_samples"] == 1
    assert summary["tokens"] == 100
    dash._request_metric_event_cursors.pop(name, None)
    dash._request_metric_events.clear()
    dash._request_metric_event_scopes.clear()


def test_event_generation_restart_replaces_scope_history(monkeypatch) -> None:
    scope = "playground|playground/moonshotai/kimi-k3.1-pro|ph01"
    name = "restart-test"
    dash._request_metric_event_cursors.pop(name, None)
    dash._request_metric_events.clear()
    dash._request_metric_event_scopes.clear()
    payloads = iter(("old", "new"))

    def urlopen(url, timeout):
        generation = next(payloads)
        raw = json.dumps({
            "ok": True, "generation": generation, "first_seq": 1, "seq": 1,
            "dropped": 0,
            "events": [{"seq": 1, "end_ts": 1000, **sample(100, 2, 8)}],
        }).encode()
        return io.BytesIO(raw)

    monkeypatch.setattr(dash.urllib.request, "urlopen", urlopen)
    assert dash._poll_request_metric_events(name, 21872, scope, 1001)
    assert dash._poll_request_metric_events(name, 21872, scope, 1002)
    assert len(dash._request_metric_events) == 1
    assert dash._request_window_totals([scope], 1002, 300)["tokens"] == 100
    dash._request_metric_event_cursors.pop(name, None)
    dash._request_metric_events.clear()
    dash._request_metric_event_scopes.clear()


def test_idle_counter_scope_does_not_hide_raw_p90() -> None:
    now = 1000.0
    raw_scope = "playground|model|new"
    old_scope = "playground|model|old"
    events = [{"scope": raw_scope, "end_ts": now - 5, **sample(100, 2, 8)}]
    history = (
        {}, {}, {}, (), (), {}, {}, (), False,
        {old_scope: deque()}, {}, events, {raw_scope},
    )
    result = dash._request_window_totals(
        [raw_scope, old_scope], now, 300, history,
    )
    assert result["ttft_p90_ms"] == 2000
    assert result["ttft_p90_available"] is True


def test_bounded_event_log_prunes_on_read_and_reports_gap() -> None:
    log = RequestMetricEventLog(
        max_events=2, retention_s=100, clock=lambda: 120.0,
    )
    for seq, ts in enumerate((100, 110, 120), 1):
        log.record(sample(10, 1, 1), end_ts=ts)
    page = log.snapshot(0)
    assert page["seq"] == 3
    assert page["first_seq"] == 2
    assert [event["seq"] for event in page["events"]] == [2, 3]
    assert page["dropped"] == 1
    later = log.snapshot(3)
    assert later["events"] == []
    assert later["dropped"] == 0


def test_legacy_counters_without_squares_leave_sigma_unknown() -> None:
    legacy = {
        "ttft_ms_total": 10000.0,
        "ttft_samples_total": 2.0,
        "request_duration_samples": 2.0,
    }
    current = request_metrics_totals(legacy)
    current.update({field: legacy[field] for field in (
        "ttft_ms_total", "ttft_samples_total",
    )})
    assert current["request_ttft_ms_squares_available"] is False
    delta = diff_request_metrics(current, None)
    totals = empty_request_metrics()
    add_request_metrics(totals, delta)
    result = summarize_request_metrics(totals)
    assert result["ttft_mean_ms"] == 5000
    assert result["ttft_stddev_ms"] is None
    scope = "playground|model|legacy-no-squares"
    dash._record_request_sample(scope, 1000, legacy, baseline=False)
    aggregated = dash._request_window_totals([scope], 1001, 300)
    assert aggregated["ttft_mean_ms"] == 5000
    assert aggregated["ttft_stddev_ms"] is None


def test_known_single_ttft_counter_sample_has_zero_sigma() -> None:
    result = summarize_request_metrics(
        sample(100, 2, 8), ttft_samples=None,
    )
    assert result["ttft_samples"] == 1
    assert result["ttft_stddev_ms"] == 0


def test_idle_fully_expired_cursor_gets_an_explicit_reset() -> None:
    now = [1001.0]
    log = RequestMetricEventLog(retention_s=100, clock=lambda: now[0])
    log.record(sample(10, 1, 1), end_ts=1000)
    first = log.snapshot(0)
    assert first["events"][0]["seq"] == 1
    now[0] = 1101.0
    expired = log.snapshot(1)
    assert expired["events"] == []
    assert expired["reset"] is True
    assert expired["dropped"] == 1
    # A client that has not advanced its cursor still sees the same reset; the
    # poller must advance to ``seq`` after clearing the disconnected generation.
    assert log.snapshot(1)["reset"] is True


def test_expiry_before_new_event_still_resets_caught_up_cursor() -> None:
    now = [1001.0]
    log = RequestMetricEventLog(retention_s=100, clock=lambda: now[0])
    log.record(sample(10, 1, 1), end_ts=1000)
    first_generation = log.snapshot(0)["generation"]
    assert log.snapshot(0)["events"]
    log.record(sample(20, 2, 2), end_ts=2000)
    page = log.snapshot(1)
    assert [event["seq"] for event in page["events"]] == [2]
    assert page["reset"] is True
    assert page["dropped"] == 1
    assert page["generation"] != first_generation
    assert log.snapshot(2)["reset"] is False


def test_non_success_and_zero_duration_never_become_zero_value_samples() -> None:
    m = Metrics()
    m.record_start(stream=True)
    m.record_cancel(stream=True, duration_s=10)
    m.record_end(
        stream=True, status="error", duration_s=20,
        completion_tokens=50, ttft_s=1,
    )
    m.record_end(stream=False, status="ok", duration_s=0, completion_tokens=0)
    snap = m.snapshot()
    assert snap["requests_total"] == 1
    assert snap["errors_total"] == 1
    assert snap["request_duration_samples"] == 0
    assert snap["request_tps_samples"] == 0
    assert snap["request_completion_tokens_total"] == 0
    assert m.request_metric_events()["events"] == []


def test_zero_duration_and_zero_value_api_usage_is_not_a_real_zero_rate() -> None:
    now = 1000.0
    scopes = ["nim|model|zero-duration", "nim|model|zero-tokens"]
    events = (
        {
            "provider": "nim", "model": "model", "account": "zero-duration",
            "status": "ok", "stream": True, "start_ts": now - 5,
            "end_ts": now - 5, "first_token_ts": now - 5,
            "completion_tokens": 0,
        },
        {
            "provider": "nim", "model": "model", "account": "zero-tokens",
            "status": "ok", "stream": True, "start_ts": now - 10,
            "end_ts": now - 5, "first_token_ts": now - 8,
            "completion_tokens": 0,
        },
        {
            "provider": "nim", "model": "model", "account": "zero-tokens",
            "status": "error", "stream": True, "start_ts": now - 10,
            "end_ts": now - 5, "first_token_ts": now - 8,
            "completion_tokens": 100,
        },
    )
    result = dash._request_window_totals(
        scopes, now, 300, history_with_api_usage(events),
    )
    assert result["tps_samples"] == 1  # only real-duration success
    assert result["tps"] == 0  # a measured zero-token success is meaningful
    assert result["gtps_samples"] == 1
    assert result["gtps"] == 0
    assert result["ttft_samples"] == 1
    assert result["ttft_mean_ms"] == 2000


def history_with_api_usage(events: tuple) -> tuple:
    return ({}, {}, {}, (), (), {}, {}, events, True, {}, {}, (), set())


def test_success_without_usage_does_not_create_zero_tps_sample() -> None:
    from nim_openai.nim_pool import NimKeyPool

    pool = NimKeyPool(None, ["test-key"])
    model = "nim/z-ai/glm-5.3-flash"
    pool._commit_usage(
        model, 0, {"prompt_tokens": 10}, started=1.0,
        first_token_s=None, stream=False, status="ok",
    )
    leaf = pool._leaf(model, 0)
    assert leaf.request_metrics["request_tps_samples"] == 0
    assert leaf.request_metrics["request_completion_tokens_total"] == 0
    events = dash._request_window_totals(
        [f"nim|{model}|account-1"], 10, 20,
        history_with_api_usage((
            {
                "provider": "nim", "model": model, "account": "account-1",
                "status": "ok", "stream": False, "start_ts": 1,
                "end_ts": 5, "first_token_ts": None, "completion_tokens": None,
            },
        )),
    )
    assert events["tps_samples"] == 0
    assert events["tps"] is None
    assert events["tokens"] == 0


@pytest.mark.parametrize("kind", ["gtps", "tps", "ttft"])
def test_all_request_cards_share_window_throughput_bucket_grid(kind: str) -> None:
    for window in (1, 10, 60, 300, 600, 1800, 3600, 7200, 21600, 43200, 86400, 172800):
        assert dash.request_metric_bucket_s(window, kind) == dash.chart_bucket_s(window)


def test_ttft_percentiles_never_average_buckets() -> None:
    # Exact overall P90 is calculated from [2, 8, 20], not from bucket P90s.
    values = [2000, 8000, 20000]
    assert percentile(values, 0.9) == pytest.approx(17600)
    totals = empty_request_metrics()
    add_request_metrics(totals, sample(100, 2, 8))
    add_request_metrics(totals, sample(20, 8, 2))
    add_request_metrics(totals, sample(60, 20, 6))
    result = summarize_request_metrics(
        totals, ttft_ms_total=30000, ttft_samples_total=3, ttft_samples=values,
    )
    assert result["ttft_mean_ms"] == pytest.approx(10000)
    assert result["ttft_stddev_ms"] == pytest.approx(7483.314773547883)
    assert result["ttft_p90_ms"] == pytest.approx(17600)
