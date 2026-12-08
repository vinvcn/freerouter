from __future__ import annotations

import pytest

import nim_openai.metrics as metrics_mod
from nim_openai.metrics import Metrics


class FakeClock:
    """Stand-in for the time module inside nim_openai.metrics."""

    def __init__(self) -> None:
        self.now = 1_000_000.0

    def time(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_token_windows_and_pruning(monkeypatch) -> None:
    clock = FakeClock()
    monkeypatch.setattr(metrics_mod, "time", clock)
    m = Metrics(window_seconds=3600)

    m.record_tokens(prompt_delta=10, completion_delta=100, reasoning_delta=5)
    assert m.snapshot()["windows"]["tps_1s"] == 100.0

    clock.advance(5)
    m.record_tokens(completion_delta=50)
    snap = m.snapshot()
    # Only the second event is within the last 1s.
    assert snap["windows"]["tps_1s"] == 50.0
    assert snap["windows"]["tps_10s"] == pytest.approx(150.0 / 10)
    assert snap["windows"]["tps_60s"] == pytest.approx(150.0 / 60, rel=1e-2)
    assert snap["windows"]["tps_60s_rtok"] == pytest.approx(5.0 / 60, rel=1e-2)
    # Token events never count as requests.
    assert snap["windows"]["req_10s"] == 0
    assert snap["prompt_tokens_total"] == 10
    assert snap["completion_tokens_total"] == 150

    # Both events age out of the 60s window (and are pruned).
    clock.advance(120)
    snap = m.snapshot()
    assert snap["windows"]["tps_60s"] == 0.0
    assert snap["windows"]["tps_10s"] == 0.0


def test_request_counters_errors_and_duration(monkeypatch) -> None:
    clock = FakeClock()
    monkeypatch.setattr(metrics_mod, "time", clock)
    m = Metrics()

    m.record_start(stream=False)
    assert m.snapshot()["requests_total"] == 1
    m.record_end(stream=False, status="ok", duration_s=1.5)
    clock.advance(2)
    m.record_start(stream=False)
    m.record_end(
        stream=False,
        status="error",
        duration_s=0.5,
        prompt_tokens=7,
        completion_tokens=3,
        error="boom",
    )
    snap = m.snapshot()
    assert snap["requests_total"] == 2
    assert snap["errors_total"] == 1
    assert snap["windows"]["req_10s"] == 2
    assert snap["windows"]["err_10s"] == 1
    assert snap["windows"]["dur_avg_10s"] == 1.0
    assert snap["windows"]["tps_10s"] == 3.0 / 10  # only the errored req had tokens
    assert snap["last_error"] == "boom"
    assert snap["last_error_age_s"] == 0.0


def test_active_stream_lifecycle() -> None:
    m = Metrics()
    m.record_start(stream=True)
    started = m.snapshot()
    assert started["active_streams"] == 1
    assert started["requests_total"] == 1
    assert started["windows"]["req_60s"] == 1
    m.record_start(stream=False)  # non-stream: no active-stream change
    assert m.snapshot()["active_streams"] == 1
    assert m.snapshot()["requests_total"] == 2
    m.record_end(stream=True, status="ok", duration_s=1.0)
    assert m.snapshot()["active_streams"] == 0
    assert m.snapshot()["requests_total"] == 2
    # Never dips below zero.
    m.record_end(stream=True, status="ok", duration_s=1.0)
    assert m.snapshot()["active_streams"] == 0


def test_stream_tokens_not_double_counted() -> None:
    m = Metrics()
    # Streams record tokens incrementally; record_end then carries none.
    m.record_start(stream=True)
    m.record_tokens(prompt_delta=8, completion_delta=40, reasoning_delta=12)
    m.record_end(
        stream=True,
        status="ok",
        duration_s=2.0,
        prompt_tokens=0,
        completion_tokens=0,
    )
    snap = m.snapshot()
    assert snap["windows"]["tps_60s"] == pytest.approx(40.0 / 60, rel=1e-2)
    assert snap["completion_tokens_total"] == 40
    assert snap["prompt_tokens_total"] == 8
    assert snap["requests_total"] == 1


def test_non_stream_unknown_usage_drains_and_keeps_prompt_without_tps() -> None:
    m = Metrics()
    m.record_start(stream=False)
    m.record_end(
        stream=False, status="ok", duration_s=2.0,
        prompt_tokens=7, usage_known=False,
    )
    snap = m.snapshot()
    assert snap["active_requests"] == 0
    assert snap["prompt_tokens_total"] == 7
    assert snap["completion_tokens_total"] == 0
    assert snap["windows"]["ptok_60s"] == 7
    assert snap["ttft_ms_total"] == 0
    assert snap["ttft_samples_total"] == 0
    assert snap["windows"]["ttft_ms_avg_60s"] is None
    assert snap["request_duration_samples"] == 0
    assert snap["request_tps_samples"] == 0
    assert snap["request_completion_tokens_total"] == 0
    assert m.request_metric_events()["events"] == []


def test_non_stream_known_measured_zero_usage_is_a_real_zero_tps_sample() -> None:
    m = Metrics()
    m.record_start(stream=False)
    m.record_end(
        stream=False, status="ok", duration_s=2.0,
        completion_tokens=0, usage_known=True,
    )
    snap = m.snapshot()
    assert snap["request_tps_sum"] == 0
    assert snap["request_tps_samples"] == 1
    assert snap["request_duration_samples"] == 1
    assert snap["request_duration_s_total"] == 2
    assert snap["request_gtps_samples"] == 0
    assert snap["request_completion_tokens_total"] == 0
    assert len(m.request_metric_events()["events"]) == 1


def test_ttft_is_recorded_at_successful_stream_completion(monkeypatch) -> None:
    clock = FakeClock()
    monkeypatch.setattr(metrics_mod, "time", clock)
    m = Metrics()
    m.record_end(stream=True, status="ok", duration_s=1.0, ttft_s=0.25)
    m.record_end(stream=True, status="ok", duration_s=1.0, ttft_s=0.75)
    snap = m.snapshot()
    assert snap["ttft_ms_total"] == 1000
    assert snap["ttft_samples_total"] == 2
    assert snap["windows"]["ttft_ms_avg_60s"] == 500
    clock.advance(61)
    assert m.snapshot()["windows"]["ttft_ms_avg_60s"] is None


def test_ttft_excludes_non_stream_errors_and_missing_tokens() -> None:
    m = Metrics()
    m.record_end(stream=False, status="ok", duration_s=1.0, ttft_s=0.25)
    m.record_end(stream=True, status="ok", duration_s=1.0)
    m.record_end(stream=True, status="error", duration_s=1.0, ttft_s=0.25)
    snap = m.snapshot()
    assert snap["ttft_ms_total"] == 0
    assert snap["ttft_samples_total"] == 0
    assert snap["windows"]["ttft_ms_avg_60s"] is None


def test_record_tokens_ignores_zero_deltas() -> None:
    m = Metrics()
    m.record_tokens()
    assert m.snapshot()["requests_total"] == 0
    assert m.snapshot()["windows"]["tps_60s"] == 0.0
    assert m.snapshot()["windows"]["ttft_ms_avg_60s"] is None


def test_active_requests_include_non_stream_and_probe_exclusion() -> None:
    m = Metrics()
    m.record_start(stream=False)
    assert m.snapshot()["active_requests"] == 1
    assert m.snapshot()["active_streams"] == 0
    m.record_end(stream=False, status="ok", duration_s=1.0)
    assert m.snapshot()["active_requests"] == 0
    assert m.snapshot()["requests_total"] == 1

    m.record_start(stream=True, counted=False)
    assert m.snapshot()["active_requests"] == 1
    assert m.snapshot()["active_streams"] == 0
    m.record_end(stream=True, status="error", duration_s=1.0,
                 error="probe failure", counted=False)
    snap = m.snapshot()
    assert snap["active_requests"] == 0
    assert snap["active_streams"] == 0
    assert snap["requests_total"] == 1
    assert snap["errors_total"] == 0
    assert snap["last_error"] is None
    assert snap["ttft_samples_total"] == 0
