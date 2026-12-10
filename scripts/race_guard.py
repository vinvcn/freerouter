#!/usr/bin/env python3
"""Observe or conservatively disable canary Playground racing on one model."""

from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import sys
import time
from typing import Any
from collections.abc import Mapping

import httpx

MODEL = "playground/moonshotai/kimi-k3.1-pro"
SETTINGS_PATH = "/control/playground-race/settings"
CUMULATIVE_FIELDS = (
    "requests_total",
    "accepted_total",
    "attempts_total",
    "completed_total",
    "errors_total",
    "cleanup_failures_total",
    "internal_errors_total",
    "queue_timeouts_total",
)
OPTIONAL_MODEL_FIELDS = (
    "active_races",
    "active_lanes",
    "accepted_total",
    "completed_total",
    "errors_total",
    "cleanup_failures_total",
    "queue_timeouts_total",
)


class GuardError(RuntimeError):
    pass


class SettingsConflict(GuardError):
    pass


def utc_timestamp(now: float) -> str:
    from datetime import datetime, timezone

    return datetime.fromtimestamp(now, timezone.utc).isoformat()


def _number(container: Mapping[str, Any], key: str, *, required: bool = False) -> float | int | None:
    if key not in container:
        if required:
            raise GuardError(f"metrics missing required numeric field: {key}")
        return None
    value = container[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise GuardError(f"metrics field {key} must be a finite non-negative number")
    return value


def model_settings(settings: Mapping[str, Any], model: str = MODEL) -> dict[str, Any]:
    models = settings.get("models")
    if not isinstance(models, Mapping) or not isinstance(models.get(model), Mapping):
        raise GuardError(f"settings do not contain target model: {model}")
    current = models[model]
    enabled = current.get("enabled")
    lanes = current.get("lanes")
    admission = current.get("admission", "degraded")
    scope = current.get("scope", "canary")
    if not isinstance(enabled, bool):
        raise GuardError("target model enabled setting must be boolean")
    if isinstance(lanes, bool) or not isinstance(lanes, int) or not 2 <= lanes <= 5:
        raise GuardError("target model lanes setting must be an integer from 2 through 5")
    if admission not in {"degraded", "strict"} or scope not in {"canary", "all"}:
        raise GuardError("target model has invalid admission or scope")
    disabled_by_guard = current.get("disabled_by_guard", False)
    guard_disabled_reason = current.get("guard_disabled_reason")
    guard_disabled_at = current.get("guard_disabled_at")
    if not isinstance(disabled_by_guard, bool):
        raise GuardError("disabled_by_guard must be boolean")
    if guard_disabled_reason is not None and not isinstance(guard_disabled_reason, str):
        raise GuardError("guard_disabled_reason must be a string or null")
    if (
        guard_disabled_at is not None
        and (isinstance(guard_disabled_at, bool) or not isinstance(guard_disabled_at, (int, float))
             or not math.isfinite(guard_disabled_at))
    ):
        raise GuardError("guard_disabled_at must be a Unix timestamp or null")
    return {
        "enabled": enabled, "lanes": lanes, "admission": admission, "scope": scope,
        "disabled_by_guard": disabled_by_guard,
        "guard_disabled_reason": guard_disabled_reason,
        "guard_disabled_at": guard_disabled_at,
    }


def adapt_telemetry(metrics: Mapping[str, Any], model: str = MODEL) -> dict[str, Any]:
    """Bind only the core-owned telemetry schema; never infer model errors globally."""
    routing = metrics.get("routing")
    if not isinstance(routing, Mapping):
        raise GuardError("metrics missing routing object")
    race = routing.get("playground_race")
    if not isinstance(race, Mapping):
        raise GuardError("metrics missing routing.playground_race")
    models = race.get("models")
    if not isinstance(models, Mapping):
        raise GuardError("metrics missing routing.playground_race.models")
    raw = models.get(model)
    model_absent = raw is None
    if raw is None:
        # Core materializes a model lazily. A fresh/restarted Router therefore
        # has zero history, not an observation failure.
        raw = {
            "requests_total": 0, "attempts_total": 0,
            "active_races": 0, "active_lanes": 0,
            "accepted_total": 0, "completed_total": 0, "errors_total": 0,
            "cleanup_failures_total": 0, "queue_timeouts_total": 0,
        }
    if not isinstance(raw, Mapping):
        raise GuardError("target model race metrics must be an object")
    error_counts = raw.get("error_counts")
    if error_counts is None:
        error_counts = {}
    if not isinstance(error_counts, Mapping):
        raise GuardError("target model error_counts must be an object")

    wrapper = routing.get("wrapper_queue_totals")
    wrapper_queued = wrapper_in_use = wrapper_nodes = None
    if isinstance(wrapper, Mapping):
        wrapper_queued = _number(wrapper, "queued")
        wrapper_in_use = _number(wrapper, "in_use")
        wrapper_nodes = _number(wrapper, "nodes_queued")

    counters = {
        "requests_total": _number(raw, "requests_total", required=True),
        "attempts_total": _number(raw, "attempts_total", required=True),
        "queued_now": _number(routing, "queued_now", required=True),
        # Optional: routers without the wrapper queue aggregate keep working.
        "wrapper_in_use": wrapper_in_use,
        "wrapper_queued_now": wrapper_queued,
        "wrapper_nodes_queued": wrapper_nodes,
        "active_races": _number(raw, "active_races"),
        "active_lanes": _number(raw, "active_lanes"),
        "accepted_total": _number(raw, "accepted_total"),
        "completed_total": _number(raw, "completed_total"),
        "errors_total": _number(raw, "errors_total"),
        "cleanup_failures_total": _number(raw, "cleanup_failures_total"),
        "queue_timeouts_total": _number(raw, "queue_timeouts_total"),
        "internal_errors_total": _number(error_counts, "internal_error"),
        "error_counts": dict(error_counts),
    }
    gaps = [f"{field}:unavailable" for field in OPTIONAL_MODEL_FIELDS if counters[field] is None]
    if wrapper_queued is None:
        gaps.append("wrapper_queue:unavailable")
    if model_absent:
        gaps.append("target_model_counters:not_initialized_zero_baseline")
    if counters["internal_errors_total"] is None:
        gaps.append("error_counts.internal_error:unavailable")
    if any(counters[field] is None for field in ("accepted_total", "completed_total", "errors_total")):
        gaps.append("per_model_error_rate:insufficient_signal_global_errors_not_attributable")
    return {"counters": counters, "telemetry_gaps": gaps}


def wilson_lower_bound(errors: int, samples: int, z: float = 1.959963984540054) -> float:
    if samples <= 0:
        return 0.0
    proportion = errors / samples
    denominator = 1 + z * z / samples
    center = proportion + z * z / (2 * samples)
    margin = z * math.sqrt(proportion * (1 - proportion) / samples + z * z / (4 * samples * samples))
    return (center - margin) / denominator


def evaluate_guard(
    current: Mapping[str, Any],
    settings: Mapping[str, Any],
    *,
    previous: Mapping[str, Any] | None,
    now: float,
) -> dict[str, Any]:
    """Evaluate one window; the first/reset/changed window is a baseline only."""
    counters = current["counters"]
    previous_counters = previous.get("counters") if previous else None
    routing_keys = ("enabled", "lanes", "admission", "scope")
    previous_settings = (previous or {}).get("settings") or {}
    settings_changed = any(
        key in previous_settings and previous_settings[key] != settings[key] for key in routing_keys
    )
    reset_fields: list[str] = []
    deltas: dict[str, float | int] = {}
    if isinstance(previous_counters, Mapping) and not settings_changed:
        for field in CUMULATIVE_FIELDS:
            after = counters.get(field)
            before = previous_counters.get(field)
            if after is None or before is None:
                continue
            if after < before:
                reset_fields.append(field)
            else:
                deltas[field] = after - before
    counter_reset = bool(reset_fields)
    comparable = isinstance(previous_counters, Mapping) and not settings_changed and not counter_reset

    queued_now = counters["queued_now"]
    previous_since = previous.get("evaluation", {}).get("queue_since") if previous else None
    previous_queued = previous_counters.get("queued_now") if isinstance(previous_counters, Mapping) else 0
    if queued_now > 0:
        queue_since = previous_since if previous_queued and isinstance(previous_since, (int, float)) else now
    else:
        queue_since = None
    queue_duration = max(0.0, now - queue_since) if queue_since is not None else 0.0

    # Wrapper-local queues are separate from the router FIFO: a wrapper can
    # hold waiters while routing.queued_now stays zero. Track the same
    # sustained-pressure signal so racing is disabled before slots are wasted.
    wrapper_queued = counters.get("wrapper_queued_now")
    previous_evaluation = (previous or {}).get("evaluation") or {}
    previous_wrapper_since = previous_evaluation.get("wrapper_queue_since")
    previous_wrapper_queued = (
        previous_counters.get("wrapper_queued_now")
        if isinstance(previous_counters, Mapping) else None
    )
    if (
        isinstance(wrapper_queued, (int, float))
        and not isinstance(wrapper_queued, bool)
        and wrapper_queued > 0
    ):
        wrapper_queue_since = (
            previous_wrapper_since
            if (
                isinstance(previous_wrapper_queued, (int, float))
                and not isinstance(previous_wrapper_queued, bool)
                and previous_wrapper_queued > 0
                and isinstance(previous_wrapper_since, (int, float))
                and not isinstance(previous_wrapper_since, bool)
            )
            else now
        )
    else:
        wrapper_queue_since = None
    wrapper_queue_duration = (
        max(0.0, now - wrapper_queue_since)
        if wrapper_queue_since is not None else 0.0
    )

    triggers: list[dict[str, Any]] = []
    if queued_now > 0 and queue_duration >= 60:
        triggers.append({"rule": "sustained_queue", "duration_s": queue_duration, "threshold_s": 60})
    if wrapper_queue_duration >= 60:
        triggers.append({
            "rule": "sustained_wrapper_queue",
            "duration_s": wrapper_queue_duration,
            "threshold_s": 60,
            "queued": wrapper_queued,
            "nodes_queued": counters.get("wrapper_nodes_queued"),
        })
    if comparable:
        for field, rule in (
            ("cleanup_failures_total", "cleanup_failure"),
            ("internal_errors_total", "internal_error"),
        ):
            if deltas.get(field, 0) >= 1:
                triggers.append({"rule": rule, "delta": deltas[field], "threshold": 1})
        if deltas.get("queue_timeouts_total", 0) >= 2:
            triggers.append({
                "rule": "queue_timeouts", "delta": deltas["queue_timeouts_total"], "threshold": 2,
            })

        requests = deltas.get("accepted_total", deltas.get("requests_total"))
        attempts = deltas.get("attempts_total")
        lanes = settings["lanes"]
        if requests is not None and attempts is not None and requests >= 50:
            ratio = attempts / requests
            if ratio > lanes + 0.4:
                triggers.append({
                    "rule": "attempt_amplification", "attempts_per_request": ratio,
                    "threshold": lanes + 0.4, "samples": requests,
                })

        # Terminal outcomes and errors are emitted in the same core event.
        # accepted_total includes in-flight races and would dilute the rate.
        samples = deltas.get("completed_total")
        errors = deltas.get("errors_total")
        if samples is not None and errors is not None:
            if errors > samples:
                raise GuardError("per-model errors exceed completed terminal outcomes")
            rate = errors / samples if samples else 0.0
            if samples >= 10 and rate > 0.20:
                triggers.append({
                    "rule": "error_rate", "error_rate": rate, "threshold": 0.20, "samples": samples,
                })
            if samples >= 200:
                lower = wilson_lower_bound(int(errors), int(samples))
                if lower > 0.05:
                    triggers.append({
                        "rule": "error_rate_wilson", "wilson_lower_bound": lower,
                        "threshold": 0.05, "samples": samples,
                    })

    return {
        "triggers": triggers,
        "settings_changed": settings_changed,
        "counter_reset": counter_reset,
        "counter_reset_fields": reset_fields,
        "deltas": deltas if comparable else {},
        "queue_since": queue_since,
        "queue_duration_s": queue_duration,
        "wrapper_queue_since": wrapper_queue_since,
        "wrapper_queue_duration_s": wrapper_queue_duration,
    }


def settings_match(raw: Mapping[str, Any], expected: Mapping[str, Any], model: str = MODEL) -> bool:
    try:
        return model_settings(raw, model) == dict(expected)
    except GuardError:
        return False


def disable_racing(
    client: httpx.Client, observed_settings: Mapping[str, Any], model: str = MODEL,
    *, reason: str = "guard_threshold",
) -> dict[str, Any]:
    """Persist a guard disable while preserving routing settings; never enables."""
    expected = model_settings(observed_settings, model)
    if not expected["enabled"]:
        return {"action": "already_disabled", "settings": expected}
    response = client.get(SETTINGS_PATH)
    response.raise_for_status()
    latest = response.json()
    if not settings_match(latest, expected, model):
        raise SettingsConflict("target settings changed before guard disable; refusing to overwrite")
    reason = reason.strip()
    if not reason or len(reason) > 500:
        raise GuardError("guard disable reason must contain 1..500 characters")
    response = client.post(SETTINGS_PATH, json={"action": "guard_disable", "model": model, "reason": reason})
    response.raise_for_status()
    after = response.json()
    disabled = model_settings(after, model)
    routing = {key: disabled[key] for key in ("enabled", "lanes", "admission", "scope")}
    expected_routing = {**{key: expected[key] for key in ("lanes", "admission", "scope")}, "enabled": False}
    if (
        routing != expected_routing or not disabled["disabled_by_guard"]
        or disabled["guard_disabled_reason"] != reason or disabled["guard_disabled_at"] is None
    ):
        raise GuardError("guard disable POST readback mismatch")
    response = client.get(SETTINGS_PATH)
    response.raise_for_status()
    verified = response.json()
    if model_settings(verified, model) != disabled:
        raise GuardError("guard disable GET verification mismatch")
    return {"action": "disabled", "settings": disabled, "verified": True}


class SnapshotStore:
    def __init__(self, path: Path) -> None:
        self.path = path

    def latest(self) -> dict[str, Any] | None:
        if not self.path.exists():
            return None
        lines = self.path.read_text(encoding="utf-8").splitlines()
        if not lines:
            return None
        try:
            value = json.loads(lines[-1])
        except json.JSONDecodeError as exc:
            raise GuardError(f"invalid last guard snapshot: {self.path}") from exc
        if not isinstance(value, dict):
            raise GuardError("last guard snapshot must be an object")
        return value

    def append(self, record: Mapping[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
            stream.flush()
            os.fsync(stream.fileno())


def run_once(
    client: httpx.Client,
    store: SnapshotStore,
    *,
    apply: bool,
    model: str = MODEL,
    now: float | None = None,
) -> dict[str, Any]:
    observed_at = time.time() if now is None else now
    previous = store.latest()
    response = client.get(SETTINGS_PATH)
    response.raise_for_status()
    raw_settings = response.json()
    settings = model_settings(raw_settings, model)
    response = client.get("/metrics")
    response.raise_for_status()
    telemetry = adapt_telemetry(response.json(), model)
    record = {
        "ts": utc_timestamp(observed_at),
        "observed_at": observed_at,
        "model": model,
        "settings": settings,
        **telemetry,
        "evaluation": evaluate_guard(telemetry, settings, previous=previous, now=observed_at),
        "mode": "apply" if apply else "observe",
    }
    triggers = record["evaluation"]["triggers"]
    if not triggers:
        record["action"] = {"action": "none"}
        store.append(record)
        return record
    if not apply:
        record["action"] = {"action": "observe_only"}
        store.append(record)
        return record
    if not settings["enabled"]:
        record["action"] = {"action": "already_disabled"}
        store.append(record)
        return record

    # Durably record the cause before mutating settings. A state-write failure
    # therefore prevents the write path, rather than producing undocumented action.
    record["action"] = {"action": "disable_pending"}
    store.append(record)
    reason = ";".join(trigger["rule"] for trigger in triggers)[:500]
    action = disable_racing(client, raw_settings, model, reason=reason)
    completed = {**record, "settings": action["settings"], "action": action, "completed_at": utc_timestamp(time.time())}
    store.append(completed)
    return completed


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:18011")
    parser.add_argument("--model", default=MODEL, choices=(MODEL,))
    parser.add_argument("--state-path", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="allow POST enabled=false after a verified trigger")
    parser.add_argument("--once", action="store_true", help="take one sample instead of polling")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--timeout", type=float, default=10.0)
    args = parser.parse_args(argv)
    if args.interval <= 0 or args.timeout <= 0:
        parser.error("interval and timeout must be positive")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        with httpx.Client(base_url=args.base_url, timeout=args.timeout, trust_env=False) as client:
            store = SnapshotStore(args.state_path)
            while True:
                record = run_once(client, store, apply=args.apply, model=args.model)
                print(json.dumps(record, ensure_ascii=False), flush=True)
                if args.once:
                    return 0
                time.sleep(args.interval)
    except (GuardError, httpx.HTTPError, OSError, ValueError) as exc:
        print(f"race guard failed: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
