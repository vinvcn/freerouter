from __future__ import annotations

import json

import nim_openai.attempts as attempts_mod
from nim_openai.attempts import AttemptLedger


class FakeClock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def time(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_empty_snapshot_is_observation_only() -> None:
    snapshot = AttemptLedger().snapshot()
    assert snapshot["mode"] == "observe_only"
    assert snapshot["scope"] == "wrapper_local"
    assert snapshot["raw_attempts_total"] == 0
    assert snapshot["mint_acquire_total"] == 0
    assert snapshot["retry_backoff_total"] == 0
    assert snapshot["window"]["raw_accept_rate"] is None
    assert snapshot["window"]["attempts_per_finished_request"] is None
    assert snapshot["window"]["attempts_per_completed_request"] is None


def test_attempt_sources_outcomes_and_completed_request_cost() -> None:
    ledger = AttemptLedger()
    first = ledger.begin_request(source="business")
    ledger.record_mint(first)
    ledger.record_mint_result(first, outcome="succeeded")
    ledger.record_attempt(
        first,
        attempt_seq=1,
        source="business",
        upstream_ms=12.34,
        upstream_status=400,
        failure_category="captcha",
        error_type="UpstreamHTTPError",
    )
    ledger.record_mint(first)
    ledger.record_mint_result(first, outcome="succeeded")
    ledger.record_attempt(
        first,
        attempt_seq=2,
        source="business",
        upstream_ms=1200,
        upstream_status=200,
        accepted=True,
        outcome="accepted",
    )
    second = ledger.begin_request(source="monitor_probe")
    ledger.record_mint(second)
    ledger.record_mint_result(second, outcome="succeeded")
    ledger.record_attempt(
        second,
        attempt_seq=1,
        source="monitor_probe",
        upstream_ms=-5,
        outcome="transport",
        failure_category="transport",
        error_type="UpstreamProtocolError",
    )
    ledger.finish_request(second, outcome="failed", error_type="UpstreamProtocolError")
    ledger.finish_request(first, outcome="completed")

    snapshot = ledger.snapshot()
    assert snapshot["raw_attempts_total"] == 3
    assert snapshot["raw_attempts_by_status"] == {
        "400": 1, "200": 1, "transport": 1,
    }
    assert snapshot["raw_attempts_by_source"] == {
        "business": 2, "monitor_probe": 1,
    }
    assert snapshot["raw_attempts_by_result"] == {
        "http_error": 1, "accepted": 1, "transport": 1,
    }
    assert snapshot["window"]["raw_accept_rate"] == 0.3333
    assert snapshot["window"]["attempts_per_finished_request"] == 1.5
    # Failed requests stay in the numerator: one success cost three attempts.
    assert snapshot["window"]["attempts_per_completed_request"] == 3.0
    assert snapshot["window"]["completed_wrapper_requests"] == 1
    assert snapshot["active_wrapper_requests"] == 0

    events = list(ledger._events)
    assert events[0]["upstream_ms"] == 12.3
    assert events[2]["upstream_ms"] == 0.0
    serialized = json.dumps(snapshot)
    assert "token" not in serialized
    assert "prompt" not in serialized
    assert "body" not in serialized
    assert "Token is invalid" not in serialized


def test_accepted_headers_can_end_as_failed_or_cancelled() -> None:
    ledger = AttemptLedger()
    for outcome in ("failed", "cancelled", "completed"):
        request_id = ledger.begin_request(source="business")
        ledger.record_attempt(
            request_id,
            attempt_seq=1,
            source="business",
            upstream_ms=100,
            upstream_status=200,
            accepted=True,
            outcome="accepted",
        )
        ledger.finish_request(request_id, outcome=outcome)
        # A duplicate close cannot change the terminal outcome or counters.
        ledger.finish_request(request_id, outcome="completed")
    snapshot = ledger.snapshot()
    assert snapshot["raw_attempts_by_result"] == {"accepted": 3}
    assert snapshot["wrapper_requests_failed_total"] == 1
    assert snapshot["wrapper_requests_cancelled_total"] == 1
    assert snapshot["wrapper_requests_completed_total"] == 1
    assert snapshot["window"]["finished_request_outcomes"] == {
        "failed": 1, "cancelled": 1, "completed": 1,
    }


def test_mint_results_and_backoffs_are_separate() -> None:
    ledger = AttemptLedger()
    request_id = ledger.begin_request(source="business")
    for outcome in ("succeeded", "failed", "cancelled"):
        ledger.record_mint(request_id)
        ledger.record_mint_result(request_id, outcome=outcome)
    ledger.record_backoff()
    ledger.finish_request(request_id, outcome="cancelled")
    snapshot = ledger.snapshot()
    assert snapshot["mint_acquire_total"] == 3
    assert snapshot["mint_succeeded_total"] == 1
    assert snapshot["mint_failed_total"] == 1
    assert snapshot["mint_cancelled_total"] == 1
    assert snapshot["retry_backoff_total"] == 1
    assert snapshot["raw_attempts_total"] == 0


def test_window_prunes_events_and_finished_cost_but_not_lifetime(
    monkeypatch,
) -> None:
    clock = FakeClock()
    monkeypatch.setattr(attempts_mod, "time", clock)
    ledger = AttemptLedger(window_seconds=10, max_events=20)
    request_id = ledger.begin_request(source="business")
    ledger.record_attempt(
        request_id,
        attempt_seq=1,
        source="business",
        upstream_ms=1,
        upstream_status=503,
    )
    ledger.finish_request(request_id, outcome="failed")
    assert ledger.snapshot()["window"]["raw_attempts"] == 1

    clock.advance(11)
    snapshot = ledger.snapshot()
    assert snapshot["window"]["raw_attempts"] == 0
    assert snapshot["window"]["finished_wrapper_requests"] == 0
    assert snapshot["window"]["attempts_per_completed_request"] is None
    assert snapshot["raw_attempts_total"] == 1
    assert snapshot["wrapper_requests_failed_total"] == 1


def test_event_and_active_request_maps_are_bounded() -> None:
    ledger = AttemptLedger(window_seconds=3600, max_events=4)
    for index in range(6):
        request_id = ledger.begin_request(source="business")
        ledger.record_attempt(
            request_id,
            attempt_seq=1,
            source="business",
            upstream_ms=index,
            upstream_status=503,
        )
    snapshot = ledger.snapshot()
    assert len(ledger._events) == 4
    assert snapshot["window"]["raw_attempts"] == 4
    assert snapshot["raw_attempts_total"] == 6
    assert len(ledger._requests) <= 100
    assert not hasattr(ledger, "_request_order")
    assert "secret" not in json.dumps(snapshot)


def test_oldest_active_survives_many_completed_requests_without_id_leak() -> None:
    ledger = AttemptLedger(max_events=200)
    oldest = ledger.begin_request(source="business")
    ledger.record_attempt(
        oldest, attempt_seq=1, source="business", upstream_ms=1,
        upstream_status=503,
    )
    for _ in range(500):
        request_id = ledger.begin_request(source="business")
        ledger.record_attempt(
            request_id, attempt_seq=1, source="business", upstream_ms=1,
            upstream_status=200, accepted=True, outcome="accepted",
        )
        ledger.finish_request(request_id, outcome="completed")
    snapshot = ledger.snapshot()
    assert len(ledger._requests) == 1
    assert snapshot["active_wrapper_requests"] == 1
    assert snapshot["correlation_overflow_requests_total"] == 0
    ledger.record_attempt(
        oldest, attempt_seq=2, source="business", upstream_ms=1,
        upstream_status=200, accepted=True, outcome="accepted",
    )
    ledger.finish_request(oldest, outcome="completed")
    snapshot = ledger.snapshot()
    assert snapshot["wrapper_requests_completed_total"] == 501
    assert snapshot["raw_attempts_total"] == 502


def test_correlation_overflow_preserves_oldest_request_terminal_cost() -> None:
    ledger = AttemptLedger(max_events=200)
    oldest = ledger.begin_request(source="business")
    ledger.record_mint(oldest)
    ledger.record_mint_result(oldest, outcome="succeeded")
    ledger.record_attempt(
        oldest, attempt_seq=1, source="business", upstream_ms=10,
        upstream_status=503,
    )
    others = [ledger.begin_request(source="business") for _ in range(100)]
    snapshot = ledger.snapshot()
    assert snapshot["correlation_overflow_requests_total"] == 1
    assert snapshot["active_wrapper_requests"] == 101
    ledger.finish_request(others[-1], outcome="completed")
    assert ledger.snapshot()["window"]["attempts_per_completed_request"] is None
    ledger.record_attempt(
        oldest, attempt_seq=2, source="business", upstream_ms=20,
        upstream_status=200, accepted=True, outcome="accepted",
    )
    ledger.finish_request(oldest, outcome="completed")
    snapshot = ledger.snapshot()
    assert snapshot["wrapper_requests_completed_total"] == 2
    assert snapshot["raw_attempts_total"] == 2
    assert snapshot["window"]["correlation_overflow_excluded"] is True
    assert snapshot["window"]["cost_window_complete"] is False
    assert snapshot["window"]["attempts_per_completed_request"] is None
    assert snapshot["active_wrapper_requests"] == 99
    assert snapshot["correlation_overflow_active"] == 0
    ledger.finish_request(oldest, outcome="failed")
    assert ledger.snapshot()["wrapper_requests_failed_total"] == 0


def test_multiple_overflow_requests_settle_cost_only_once() -> None:
    ledger = AttemptLedger(max_events=200)
    active = [ledger.begin_request(source="business") for _ in range(102)]
    evicted = active[:2]
    for request_id in evicted:
        ledger.record_attempt(
            request_id, attempt_seq=1, source="business", upstream_ms=1,
            upstream_status=200, accepted=True, outcome="accepted",
        )
    assert ledger.snapshot()["correlation_overflow_active"] == 2
    ledger.finish_request(evicted[0], outcome="completed")
    interim = ledger.snapshot()
    # B is still active: neither overflow request enters the finished queue.
    assert interim["window"]["finished_wrapper_requests"] == 0
    assert interim["window"]["attempts_per_finished_request"] is None
    assert interim["window"]["cost_window_complete"] is False
    assert interim["correlation_overflow_active"] == 1
    ledger.finish_request(evicted[1], outcome="completed")
    snapshot = ledger.snapshot()
    assert snapshot["wrapper_requests_completed_total"] == 2
    assert snapshot["window"]["attempts_per_completed_request"] is None
    assert snapshot["window"]["correlation_overflow_excluded"] is True
    assert snapshot["correlation_overflow_active"] == 0
    assert snapshot["correlation_overflow_requests_total"] == 2


def test_active_overflow_id_survives_unrelated_terminal_tombstone_rotation() -> None:
    ledger = AttemptLedger(max_events=200)
    oldest = ledger.begin_request(source="business")
    for _ in range(100):
        ledger.begin_request(source="business")
    ledger.record_attempt(
        oldest, attempt_seq=1, source="business", upstream_ms=1,
        upstream_status=200, accepted=True, outcome="accepted",
    )
    # Keep the other 100 requests active so no unrelated ID is evicted.
    for request_id in list(ledger._requests)[1:]:
        ledger.finish_request(request_id, outcome="cancelled")
    for _ in range(500):
        request_id = ledger.begin_request(source="business")
        ledger.finish_request(request_id, outcome="cancelled")
    assert oldest not in ledger._terminal_id_set
    ledger.finish_request(oldest, outcome="completed")
    snapshot = ledger.snapshot()
    assert snapshot["wrapper_requests_completed_total"] == 1
    assert snapshot["window"]["attempts_per_completed_request"] is None
    assert snapshot["window"]["cost_window_complete"] is False
    assert snapshot["correlation_overflow_active"] == 0


def test_mass_active_overflow_remains_bounded_and_cost_is_unknown() -> None:
    ledger = AttemptLedger(max_events=200)
    active = [ledger.begin_request(source="business") for _ in range(1000)]
    snapshot = ledger.snapshot()
    assert len(ledger._requests) == 100
    assert len(ledger._terminal_ids) == 0
    assert not hasattr(ledger, "_overflow_ids")
    assert snapshot["active_wrapper_requests"] == 1000
    assert snapshot["correlation_overflow_active"] == 900
    for request_id in active:
        ledger.finish_request(request_id, outcome="cancelled")
    snapshot = ledger.snapshot()
    assert snapshot["active_wrapper_requests"] == 0
    assert snapshot["correlation_overflow_active"] == 0
    assert len(ledger._completions) <= 200
    assert len(ledger._terminal_ids) <= 200
    assert len(ledger._overflow_terminal_ts) <= 200
    assert snapshot["dropped_overflow_timestamps_total"] == 700
    assert snapshot["correlation_overflow_excluded_total"] == 900


def test_old_overflow_does_not_corrupt_later_normal_window(monkeypatch) -> None:
    clock = FakeClock()
    monkeypatch.setattr(attempts_mod, "time", clock)
    ledger = AttemptLedger(window_seconds=10, max_events=200)
    active = [ledger.begin_request(source="business") for _ in range(102)]
    ledger.finish_request(active[0], outcome="completed")
    assert ledger.snapshot()["window"]["cost_window_complete"] is False

    # Finish every old request, then let all completions/overflow generations
    # expire. A later normal request must retain its exact cost.
    for request_id in active[1:]:
        ledger.finish_request(request_id, outcome="cancelled")
    clock.advance(11)
    normal = ledger.begin_request(source="business")
    ledger.record_attempt(
        normal, attempt_seq=1, source="business", upstream_ms=1,
        upstream_status=200, accepted=True, outcome="accepted",
    )
    ledger.finish_request(normal, outcome="completed")
    snapshot = ledger.snapshot()
    assert snapshot["window"]["cost_window_complete"] is True
    assert snapshot["window"]["correlation_overflow_excluded"] is False
    assert snapshot["window"]["attempts_per_completed_request"] == 1.0
    assert snapshot["window"]["finished_wrapper_requests"] == 1
    assert snapshot["correlation_overflow_requests_total"] == 2


def test_capacity_truncated_windows_are_not_reported_as_complete() -> None:
    ledger = AttemptLedger(max_events=2)
    for _ in range(3):
        request_id = ledger.begin_request(source="business")
        ledger.record_attempt(
            request_id, attempt_seq=1, source="business", upstream_ms=1,
            upstream_status=200, accepted=True, outcome="accepted",
        )
        ledger.finish_request(request_id, outcome="completed")
    snapshot = ledger.snapshot()
    assert snapshot["dropped_attempt_events_total"] == 1
    assert snapshot["dropped_completion_events_total"] == 1
    assert snapshot["window"]["attempt_events_truncated"] is True
    assert snapshot["window"]["completion_events_truncated"] is True
    assert snapshot["window"]["raw_accept_rate"] is None
    assert snapshot["window"]["attempts_per_second"] is None
    assert snapshot["window"]["cost_window_complete"] is False
    assert snapshot["window"]["attempts_per_completed_request"] is None


def test_internal_events_do_not_retain_sensitive_payloads() -> None:
    ledger = AttemptLedger()
    request_id = ledger.begin_request(source="business")
    ledger.record_attempt(
        request_id,
        attempt_seq=1,
        source="business",
        upstream_ms=1,
        upstream_status=400,
        failure_category="captcha",
        error_type="UpstreamHTTPError",
    )
    serialized = json.dumps(list(ledger._events))
    for forbidden in ("prompt", "token", "body", "message", "secret"):
        assert forbidden not in serialized
