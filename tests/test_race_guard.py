from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from scripts import race_guard
from scripts.race_guard import (
    MODEL,
    GuardError,
    SettingsConflict,
    SnapshotStore,
    adapt_telemetry,
    disable_racing,
    evaluate_guard,
    main,
    run_once,
    wilson_lower_bound,
)


def metrics(**changes: Any) -> dict[str, Any]:
    model = {
        "requests_total": 0,
        "accepted_total": 0,
        "attempts_total": 0,
        "completed_total": 0,
        "errors_total": 0,
        "active_races": 0,
        "active_lanes": 0,
        "cleanup_failures_total": 0,
        "queue_timeouts_total": 0,
        "error_counts": {"internal_error": 0},
    }
    model.update(changes.pop("model", {}))
    routing: dict[str, Any] = {
        "queued_now": changes.pop("queued_now", 0),
        "queue_timeouts_total": 1000,
        "playground_race": {"models": {MODEL: model}},
    }
    wrapper_queue = changes.pop("wrapper_queue", None)
    if wrapper_queue is not None:
        routing["wrapper_queue_totals"] = wrapper_queue
    return {
        "requests_total": 0,
        "errors_total": 1000,  # Global errors must never be used for this model.
        "routing": routing,
    }


def settings(enabled: bool = True, **changes: Any) -> dict[str, Any]:
    return {"models": {MODEL: {
        "enabled": enabled, "lanes": 3, "admission": "degraded", "scope": "canary", **changes,
    }}}


def current(previous: MappingFixture | None = None, **changes: Any) -> dict[str, Any]:
    return adapt_telemetry(metrics(**changes))


# A typing-only alias keeps the test factory readable without a fixture dependency.
MappingFixture = dict[str, Any]


def snapshot(
    model: dict[str, Any] | None = None,
    *,
    queued_now: int = 0,
    queue_since: float | None = None,
    settings_value: dict[str, Any] | None = None,
    wrapper_queue: dict[str, Any] | None = None,
    wrapper_queue_since: float | None = None,
) -> dict[str, Any]:
    telemetry = adapt_telemetry(metrics(
        model=model or {},
        queued_now=queued_now,
        **({"wrapper_queue": wrapper_queue} if wrapper_queue is not None else {}),
    ))
    return {
        **telemetry,
        "settings": settings_value or settings()["models"][MODEL],
        "evaluation": {
            "queue_since": queue_since,
            "wrapper_queue_since": wrapper_queue_since,
        },
    }


def test_absent_model_after_restart_is_explicit_zero_baseline() -> None:
    raw = metrics()
    raw["routing"]["playground_race"]["models"] = {}
    result = adapt_telemetry(raw)
    assert result["counters"]["completed_total"] == 0
    assert result["counters"]["errors_total"] == 0
    assert result["counters"]["active_races"] == 0
    assert "target_model_counters:not_initialized_zero_baseline" in result["telemetry_gaps"]
    assert "error_counts.internal_error:unavailable" in result["telemetry_gaps"]
    evaluation = evaluate_guard(result, settings()["models"][MODEL], previous=None, now=10)
    assert evaluation["triggers"] == []


def test_disabled_absent_model_has_no_error_rate_sample() -> None:
    raw = metrics()
    raw["routing"]["playground_race"]["models"] = {}
    result = adapt_telemetry(raw)
    config = settings(enabled=False)["models"][MODEL]
    evaluation = evaluate_guard(result, config, previous=result, now=10)
    assert evaluation["deltas"]["completed_total"] == 0
    assert evaluation["deltas"]["errors_total"] == 0
    assert evaluation["triggers"] == []


@pytest.mark.parametrize("value", ["bad", -1, True, float("nan")])
def test_absent_model_handling_does_not_relax_malformed_counters(value: Any) -> None:
    raw = metrics(model={"completed_total": value})
    with pytest.raises(GuardError, match="completed_total"):
        adapt_telemetry(raw)


def test_adapter_reports_unavailable_model_signals_not_global_attribution() -> None:
    raw = metrics()
    raw["routing"]["playground_race"]["models"][MODEL] = {
        "requests_total": 4, "attempts_total": 9,
    }
    result = adapt_telemetry(raw)
    assert "per_model_error_rate:insufficient_signal_global_errors_not_attributable" in result["telemetry_gaps"]
    assert "cleanup_failures_total:unavailable" in result["telemetry_gaps"]
    assert result["counters"]["errors_total"] is None
    evaluation = evaluate_guard(result, settings()["models"][MODEL], previous=None, now=10.0)
    assert evaluation["triggers"] == []


@pytest.mark.parametrize("field", ["cleanup_failures_total", "internal_errors_total"])
def test_internal_and_cleanup_errors_trigger_immediately(field: str) -> None:
    before = current(model={field: 0})
    after = current(model={field: 1} if field != "internal_errors_total" else {"error_counts": {"internal_error": 1}})
    result = evaluate_guard(after, settings()["models"][MODEL], previous=before, now=10.0)
    assert any(trigger["delta"] == 1 for trigger in result["triggers"])


def test_queue_timeouts_use_model_counter_not_global_total() -> None:
    result = evaluate_guard(
        current(model={"queue_timeouts_total": 4}),
        settings()["models"][MODEL],
        previous=current(model={"queue_timeouts_total": 2}),
        now=10.0,
    )
    assert [trigger["rule"] for trigger in result["triggers"]] == ["queue_timeouts"]


def test_queue_requires_sustained_observation_for_sixty_seconds() -> None:
    start = evaluate_guard(current(queued_now=1), settings()["models"][MODEL], previous=None, now=5)
    assert not start["triggers"]
    previous = snapshot(queued_now=1, queue_since=start["queue_since"])
    early = evaluate_guard(current(queued_now=1), settings()["models"][MODEL], previous=previous, now=64.9)
    assert not early["triggers"]
    fired = evaluate_guard(current(queued_now=1), settings()["models"][MODEL], previous=previous, now=65)
    assert [trigger["rule"] for trigger in fired["triggers"]] == ["sustained_queue"]


def test_queue_timer_restarts_after_queue_drains() -> None:
    previous = snapshot(queued_now=0, queue_since=1)
    result = evaluate_guard(current(queued_now=1), settings()["models"][MODEL], previous=previous, now=100)
    assert not result["triggers"]
    assert result["queue_since"] == 100


def test_wrapper_queue_requires_sustained_observation() -> None:
    wrapper = {"in_use": 5, "queued": 2, "nodes": 2, "nodes_queued": 1}
    first = snapshot(wrapper_queue=wrapper)
    assert first["counters"]["wrapper_queued_now"] == 2
    assert first["counters"]["wrapper_in_use"] == 5
    assert "wrapper_queue:unavailable" not in first["telemetry_gaps"]
    evaluation = evaluate_guard(
        first, settings()["models"][MODEL], previous=first, now=100.0,
    )
    assert evaluation["triggers"] == []
    assert evaluation["wrapper_queue_since"] == 100.0
    later = snapshot(
        wrapper_queue=wrapper, wrapper_queue_since=evaluation["wrapper_queue_since"],
    )
    evaluation = evaluate_guard(
        later, settings()["models"][MODEL], previous=later, now=161.0,
    )
    assert evaluation["triggers"] == [{
        "rule": "sustained_wrapper_queue",
        "duration_s": 61.0,
        "threshold_s": 60,
        "queued": 2,
        "nodes_queued": 1,
    }]
    assert evaluation["wrapper_queue_duration_s"] == 61.0


def test_wrapper_queue_timer_restarts_after_drain() -> None:
    wrapper = {"in_use": 5, "queued": 1, "nodes": 1, "nodes_queued": 1}
    queued = snapshot(wrapper_queue=wrapper, wrapper_queue_since=100.0)
    drained = snapshot(wrapper_queue={**wrapper, "queued": 0})
    evaluation = evaluate_guard(
        drained, settings()["models"][MODEL], previous=queued, now=110.0,
    )
    assert evaluation["wrapper_queue_since"] is None
    refilled = snapshot(
        wrapper_queue=wrapper, wrapper_queue_since=evaluation["wrapper_queue_since"],
    )
    evaluation = evaluate_guard(
        refilled, settings()["models"][MODEL], previous=refilled, now=200.0,
    )
    assert evaluation["wrapper_queue_since"] == 200.0
    assert evaluation["triggers"] == []


def test_missing_wrapper_queue_is_unavailable_without_trigger() -> None:
    result = adapt_telemetry(metrics())
    assert result["counters"]["wrapper_queued_now"] is None
    assert "wrapper_queue:unavailable" in result["telemetry_gaps"]
    evaluation = evaluate_guard(
        result, settings()["models"][MODEL], previous=result, now=200.0,
    )
    assert evaluation["triggers"] == []
    assert evaluation["wrapper_queue_since"] is None


def test_old_snapshot_without_wrapper_queue_schema_stays_compatible() -> None:
    legacy = snapshot()
    legacy["evaluation"].pop("wrapper_queue_since")
    legacy["counters"].pop("wrapper_queued_now", None)
    current = snapshot(
        wrapper_queue={"in_use": 5, "queued": 3, "nodes": 2, "nodes_queued": 1},
    )
    evaluation = evaluate_guard(
        current, settings()["models"][MODEL], previous=legacy, now=200.0,
    )
    # The legacy snapshot cannot prove how long the wrapper queue existed, so
    # the timer starts now instead of firing on the first observation.
    assert evaluation["wrapper_queue_since"] == 200.0
    assert evaluation["triggers"] == []


@pytest.mark.parametrize("lanes", [2, 3, 4, 5])
def test_attempt_threshold_scales_with_current_lanes(lanes: int) -> None:
    before = current()
    requests = 50
    attempts = requests * lanes + 20  # Exactly N + 0.4: not a trigger.
    after = current(model={"accepted_total": requests, "attempts_total": attempts})
    config = {"enabled": True, "lanes": lanes, "admission": "degraded", "scope": "canary"}
    assert not evaluate_guard(after, config, previous=before, now=10)["triggers"]
    after["counters"]["attempts_total"] += 1
    result = evaluate_guard(after, config, previous=before, now=10)
    assert [trigger["rule"] for trigger in result["triggers"]] == ["attempt_amplification"]


def test_attempt_threshold_requires_fifty_requests() -> None:
    result = evaluate_guard(
        current(model={"accepted_total": 49, "attempts_total": 1000}),
        settings()["models"][MODEL], previous=current(), now=10,
    )
    assert result["triggers"] == []


def test_legacy_requests_counter_fallback_is_explicit_in_adapter() -> None:
    raw = metrics()
    del raw["routing"]["playground_race"]["models"][MODEL]["accepted_total"]
    result = adapt_telemetry(raw)
    evaluation = evaluate_guard(
        result, settings()["models"][MODEL],
        previous={**result, "counters": {**result["counters"], "requests_total": 0, "attempts_total": 0}},
        now=10,
    )
    assert evaluation["deltas"]["requests_total"] == 0
    assert evaluation["deltas"]["attempts_total"] == 0


def test_error_rate_uses_completed_not_inflight_accepted_denominator() -> None:
    result = evaluate_guard(
        current(model={"accepted_total": 11, "completed_total": 10, "errors_total": 3}),
        settings()["models"][MODEL], previous=current(), now=10,
    )
    assert [trigger["rule"] for trigger in result["triggers"]] == ["error_rate"]
    assert result["triggers"][0]["samples"] == 10
    assert result["triggers"][0]["error_rate"] == pytest.approx(0.3)
    exactly_twenty = evaluate_guard(
        current(model={"accepted_total": 11, "completed_total": 10, "errors_total": 2}),
        settings()["models"][MODEL], previous=current(), now=10,
    )
    assert exactly_twenty["triggers"] == []


def test_completed_denominator_counts_terminal_window_exactly_once() -> None:
    before = current(model={"accepted_total": 100, "completed_total": 90, "errors_total": 10})
    after = current(model={"accepted_total": 111, "completed_total": 100, "errors_total": 12})
    result = evaluate_guard(after, settings()["models"][MODEL], previous=before, now=10)
    assert result["deltas"]["accepted_total"] == 11
    assert result["deltas"]["completed_total"] == 10
    assert result["deltas"]["errors_total"] == 2
    assert result["triggers"] == []
    same = evaluate_guard(after, settings()["models"][MODEL], previous=after, now=11)
    assert same["deltas"]["completed_total"] == 0
    assert same["triggers"] == []


def test_wilson_lower_bound_on_larger_window() -> None:
    assert wilson_lower_bound(20, 200) > 0.05
    result = evaluate_guard(
        current(model={"accepted_total": 210, "completed_total": 200, "errors_total": 20}),
        settings()["models"][MODEL], previous=current(), now=10,
    )
    assert [trigger["rule"] for trigger in result["triggers"]] == ["error_rate_wilson"]


def test_counter_reset_starts_new_baseline_without_trigger() -> None:
    result = evaluate_guard(
        current(model={"accepted_total": 2, "attempts_total": 4, "cleanup_failures_total": 0}),
        settings()["models"][MODEL],
        previous=current(model={"accepted_total": 100, "attempts_total": 1000, "cleanup_failures_total": 1}),
        now=10,
    )
    assert result["counter_reset"] is True
    assert result["triggers"] == []
    assert result["deltas"] == {}


def test_counter_reset_does_not_fabricate_terminal_denominator() -> None:
    result = evaluate_guard(
        current(model={"accepted_total": 1, "completed_total": 1, "errors_total": 1}),
        settings()["models"][MODEL],
        previous=current(model={"accepted_total": 100, "completed_total": 100, "errors_total": 50}),
        now=10,
    )
    assert result["counter_reset"] is True
    assert result["deltas"] == {}
    assert result["triggers"] == []


def test_settings_change_starts_new_window() -> None:
    result = evaluate_guard(
        current(model={"accepted_total": 100, "attempts_total": 500}),
        settings()["models"][MODEL],
        previous={**current(), "settings": {**settings()["models"][MODEL], "lanes": 2}},
        now=10,
    )
    assert result["settings_changed"] is True
    assert result["triggers"] == []


class FakeClient:
    def __init__(self, responses: list[httpx.Response]) -> None:
        self.responses = iter(responses)
        self.posts: list[dict[str, Any]] = []

    @staticmethod
    def _response(response: httpx.Response) -> httpx.Response:
        response.request = httpx.Request("GET" if response.status_code else "GET", "http://isolated.test")
        return response

    def get(self, path: str) -> httpx.Response:
        return self._response(next(self.responses))

    def post(self, path: str, json: dict[str, Any]) -> httpx.Response:
        self.posts.append(json)
        return self._response(next(self.responses))


def test_disable_preserves_lanes_admission_scope_and_verifies() -> None:
    before = settings()
    disabled = settings(
        enabled=False, disabled_by_guard=True,
        guard_disabled_reason="cleanup_failure", guard_disabled_at=123.5,
    )
    client = FakeClient([
        httpx.Response(200, json=before),
        httpx.Response(200, json=disabled),
        httpx.Response(200, json=disabled),
    ])
    result = disable_racing(client, before, reason="cleanup_failure")  # pyright: ignore[reportArgumentType]
    assert result["verified"] is True
    assert client.posts == [{"action": "guard_disable", "model": MODEL, "reason": "cleanup_failure"}]
    assert result["settings"]["guard_disabled_at"] == 123.5


def test_disable_refuses_settings_conflict() -> None:
    client = FakeClient([httpx.Response(200, json=settings(lanes=5))])
    with pytest.raises(SettingsConflict):
        disable_racing(client, settings())  # pyright: ignore[reportArgumentType]
    assert client.posts == []


def test_disable_readback_mismatch_is_loud() -> None:
    client = FakeClient([
        httpx.Response(200, json=settings()),
        httpx.Response(200, json=settings()),  # Still enabled.
    ])
    with pytest.raises(GuardError, match="readback mismatch"):
        disable_racing(client, settings())  # pyright: ignore[reportArgumentType]


def test_never_auto_reenables_disabled_settings() -> None:
    client = FakeClient([])
    result = disable_racing(client, settings(enabled=False))  # pyright: ignore[reportArgumentType]
    assert result["action"] == "already_disabled"
    assert client.posts == []


def test_apply_records_cause_before_disable_and_reads_back(tmp_path: Path) -> None:
    before = settings()
    disabled = settings(
        enabled=False, disabled_by_guard=True,
        guard_disabled_reason="cleanup_failure", guard_disabled_at=11.0,
    )
    client = FakeClient([
        httpx.Response(200, json=before),
        httpx.Response(200, json=metrics(model={"cleanup_failures_total": 1})),
        httpx.Response(200, json=before),
        httpx.Response(200, json=disabled),
        httpx.Response(200, json=disabled),
    ])
    previous = snapshot()
    SnapshotStore(tmp_path / "snapshots.jsonl").append(previous)
    store = SnapshotStore(tmp_path / "snapshots.jsonl")
    result = run_once(client, store, apply=True, now=10)  # pyright: ignore[reportArgumentType]
    assert result["action"]["verified"] is True
    lines = store.path.read_text().splitlines()
    assert len(lines) == 3
    assert json.loads(lines[1])["action"] == {"action": "disable_pending"}
    assert json.loads(lines[2])["settings"]["enabled"] is False


def test_observe_only_never_posts_even_on_trigger(tmp_path: Path) -> None:
    store = SnapshotStore(tmp_path / "snapshots.jsonl")
    client = FakeClient([
        httpx.Response(200, json=settings()),
        httpx.Response(200, json=metrics(queued_now=1)),
    ])
    result = run_once(client, store, apply=False, now=0)
    store.append({**result, "observed_at": 0})
    # A fresh one-shot run resumes the queue timer from durable evidence.
    client = FakeClient([
        httpx.Response(200, json=settings()),
        httpx.Response(200, json=metrics(queued_now=1)),
    ])
    result = run_once(client, store, apply=False, now=60)
    assert result["evaluation"]["triggers"]
    assert result["action"] == {"action": "observe_only"}
    assert client.posts == []


def test_snapshot_write_failure_prevents_apply(tmp_path: Path) -> None:
    store = SnapshotStore(tmp_path / "snapshots.jsonl")
    store.append(snapshot())
    client = FakeClient([
        httpx.Response(200, json=settings()),
        httpx.Response(200, json=metrics(model={"cleanup_failures_total": 1})),
    ])

    def fail(_record: dict[str, Any]) -> None:
        raise OSError("read-only state")

    store.append = fail  # type: ignore[method-assign]
    with pytest.raises(OSError, match="read-only state"):
        run_once(client, store, apply=True, now=10)  # pyright: ignore[reportArgumentType]
    assert client.posts == []


def test_post_failure_is_loud_cli_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    class FailingClient:
        def __init__(self, **kwargs: Any) -> None:
            pass

        def __enter__(self) -> "FailingClient":
            return self

        def __exit__(self, *args: Any) -> None:
            pass

        def get(self, path: str) -> httpx.Response:
            raise httpx.ConnectError("offline")

    monkeypatch.setattr(race_guard.httpx, "Client", FailingClient)
    code = main(["--state-path", str(tmp_path / "state.jsonl"), "--once"])
    assert code == 2
    assert "race guard failed" in capsys.readouterr().err


def test_target_model_is_fixed_and_state_path_required() -> None:
    with pytest.raises(SystemExit):
        race_guard.parse_args(["--model", "playground/other", "--state-path", "x"])
    with pytest.raises(SystemExit):
        race_guard.parse_args([])
