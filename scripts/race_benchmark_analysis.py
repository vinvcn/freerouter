"""Deterministic, offline statistics for the Playground race benchmark.

The input records are observations from one benchmark run.  This module does
not import the server, perform I/O, or make network requests.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
import math
import random
import statistics
from typing import Any

NODE_COUNTER_NAMES = (
    "attempts_total", "wins_total", "cancelled_total", "headers_errors_total",
)
COUNTER_NAMES = (
    "attempts_total",
    "winner_selected_total",
    "losers_cancelled_total",
    "headers_errors_total",
    "routes_total",
    "queue_waits_total",
)
DELTA_NAMES = ("requests_total", "errors_total", "prompt_tokens_total", "completion_tokens_total")
LIMITATIONS = [
    "Requests share production wrappers and upstream capacity; measurements include interference outside the race implementation.",
    "Ramp cells run sequentially, so time-varying load, caches, and upstream health can confound lane comparisons.",
    "Paired lane contrasts are observational estimates, not randomized causal effects; missing pairs use complete pairs only.",
    "Race counters come from cell or phase cost records; concurrent requests do not have attributable per-request counter deltas.",
    "Wrapper token deltas include unrelated production traffic and are observed aggregate upper/context values, not exact lane-token attribution.",
    "Returned-stream usage measures winner tokens; cancelled-loser token usage is not separately observed and remains null.",
    "Bootstrap intervals quantify resampling variability across observed request blocks, not upstream model or workload variability.",
]


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def _integer(value: Any) -> int:
    number = _number(value)
    return max(0, int(number)) if number is not None else 0


def quantile(values: Sequence[float], probability: float) -> float | None:
    """Return a linearly interpolated (type-7) quantile of finite values."""
    if not 0.0 <= probability <= 1.0:
        raise ValueError("probability must be between 0 and 1")
    ordered = sorted(float(value) for value in values if _number(value) is not None)
    if not ordered:
        return None
    position = (len(ordered) - 1) * probability
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def distribution(values: Sequence[float]) -> dict[str, float | int | None]:
    finite = [float(value) for value in values if _number(value) is not None]
    p25 = quantile(finite, 0.25)
    p75 = quantile(finite, 0.75)
    return {
        "count": len(finite),
        "p50": quantile(finite, 0.50),
        "p75": p75,
        "p90": quantile(finite, 0.90),
        "p95": quantile(finite, 0.95),
        "p99": quantile(finite, 0.99),
        "iqr": p75 - p25 if p25 is not None and p75 is not None else None,
        "mean": statistics.fmean(finite) if finite else None,
        "min": min(finite) if finite else None,
        "max": max(finite) if finite else None,
    }


def _positive(value: Any) -> float | None:
    number = _number(value)
    return number if number is not None and number > 0.0 else None


def _successful(record: Mapping[str, Any]) -> bool:
    return (
        record.get("status") == 200
        and record.get("done") is True
        and _number(record.get("ttft_ms")) is not None
        and not record.get("error")
        and not record.get("sse_errors")
    )


def _delta_sums(
    records: Sequence[Mapping[str, Any]], field: str, names: Sequence[str] = DELTA_NAMES
) -> dict[str, int]:
    return {
        name: sum(_integer((record.get(field) or {}).get(name)) for record in records)
        for name in names
    }


def _node_sums(records: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    nodes: dict[str, dict[str, int]] = {}
    for record in records:
        for node, counters in ((record.get("cost_delta") or {}).get("nodes") or {}).items():
            target = nodes.setdefault(str(node), dict.fromkeys(NODE_COUNTER_NAMES, 0))
            for name in NODE_COUNTER_NAMES:
                target[name] += _integer((counters or {}).get(name))
    return {name: nodes[name] for name in sorted(nodes)}


def _active_duration(records: Sequence[Mapping[str, Any]], monotonic: bool) -> float:
    """Sum within-wave active time, excluding scheduling and resume gaps."""
    cells: dict[tuple[Any, ...], list[Mapping[str, Any]]] = defaultdict(list)
    for record in records:
        cell_id = record.get("cell_id")
        key = (cell_id,) if cell_id is not None else (
            record.get("concurrency"), record.get("lanes"),
            record.get("block"), record.get("rep"),
        )
        cells[key].append(record)
    total = 0.0
    for cell in cells.values():
        starts = [
            value for record in cell
            if (value := _number(
                record.get("started_monotonic") if monotonic else record.get("wall_started_ts")
            )) is not None
        ]
        ends = []
        for record in cell:
            if monotonic:
                value = _number(record.get("ended_monotonic"))
            else:
                started = _number(record.get("wall_started_ts"))
                duration = _number(record.get("total_ms"))
                value = started + duration / 1000.0 if started is not None and duration is not None else None
            if value is not None:
                ends.append(value)
        if starts and ends:
            total += max(0.0, max(ends) - min(starts))
    return total


def _external_inflight(record: Mapping[str, Any]) -> float | None:
    end = _number(record.get("external_inflight_end"))
    if end is not None:
        return end
    return _number(record.get("external_inflight_start"))


def _queue_delta(record: Mapping[str, Any]) -> int:
    start = _number(record.get("queue_wait_start"))
    end = _number(record.get("queue_wait_end"))
    if start is None or end is None:
        return 0
    return _integer(end - start)


def _usage_values(
    records: Sequence[Mapping[str, Any]], field: str
) -> list[float]:
    values = []
    for record in records:
        usage = record.get("usage")
        if isinstance(usage, Mapping):
            value = _number(usage.get(field))
            if value is not None:
                values.append(value)
    return values


def _finish_reasons(records: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    counts: Counter[str] = Counter()
    for record in records:
        for reason in record.get("finish_reasons") or []:
            counts[str(reason) if reason is not None else "null"] += 1
    return dict(sorted(counts.items()))


def _group_metrics(
    records: Sequence[Mapping[str, Any]],
    cost_records: Sequence[Mapping[str, Any]],
    snapshots: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    successes = [record for record in records if _successful(record)]
    ttft = [
        value
        for record in records
        if (value := _positive(record.get("ttft_ms"))) is not None
    ]
    totals = [
        value
        for record in records
        if (value := _number(record.get("total_ms"))) is not None and value >= 0.0
    ]
    completion_tokens = _usage_values(records, "completion_tokens")
    starts = [
        value
        for record in records
        if (value := _number(record.get("started_monotonic"))) is not None
    ]
    ends = [
        value
        for record in records
        if (value := _number(record.get("ended_monotonic"))) is not None
    ]
    external = [
        value for record in records if (value := _external_inflight(record)) is not None
    ]
    snapshot_external = [
        value
        for snapshot in snapshots
        if (value := _number(snapshot.get("external_inflight_total"))) is not None
    ]
    queue_samples = [
        value
        for snapshot in snapshots
        if (value := _number(snapshot.get("router_queued_now"))) is not None
    ]
    external_all = external + snapshot_external
    wall_duration = _active_duration(records, monotonic=True)
    wall_clock_duration = _active_duration(records, monotonic=False)
    costs = _delta_sums(cost_records, "cost_delta", COUNTER_NAMES)
    return {
        "request_count": len(records),
        "success_count": len(successes),
        "error_count": len(records) - len(successes),
        "status_counts": dict(
            sorted(Counter(str(record.get("status")) for record in records).items())
        ),
        "ttft_ms": distribution(ttft),
        "total_ms": distribution(totals),
        "headers_ms": distribution([
            value
            for record in records
            if (value := _number(record.get("headers_ms"))) is not None and value >= 0.0
        ]),
        "completion_tokens": distribution(completion_tokens),
        "completion_tokens_total": sum(completion_tokens),
        "usage": {
            field: {
                "count": len(values := _usage_values(records, field)),
                "sum": sum(values),
                "mean": statistics.fmean(values) if values else None,
            }
            for field in ("completion_tokens", "prompt_tokens", "total_tokens")
        },
        "counters": costs,
        "attempts": costs["attempts_total"],
        "winners": costs["winner_selected_total"],
        "cancellations": costs["losers_cancelled_total"],
        "attempts_per_client": costs["attempts_total"] / len(records) if records else None,
        "cost_record_count": len(cost_records),
        "nodes": _node_sums(cost_records),
        "observed_aggregate_deltas": {
            "attribution": "upper/context; includes unrelated shared production traffic and is not exact lane usage",
            "wrapper": _delta_sums(cost_records, "wrapper_delta"),
            "production": _delta_sums(cost_records, "production_delta"),
        },
        "external_inflight": {
            "sample_count": len(external_all),
            "median": statistics.median(external_all) if external_all else None,
            "max": max(external_all) if external_all else None,
        },
        "queue_wait_delta": costs["queue_waits_total"],
        "queue_snapshot_max": max(queue_samples) if queue_samples else None,
        "throughput": {
            "wall_duration_s": wall_duration,
            "wall_clock_duration_s": wall_clock_duration,
            "requests_per_s": len(records) / wall_duration if wall_duration > 0.0 else None,
            "successes_per_s": len(successes) / wall_duration if wall_duration > 0.0 else None,
            "started_monotonic_min": min(starts) if starts else None,
            "ended_monotonic_max": max(ends) if ends else None,
        },
        "finish_reason_counts": _finish_reasons(records),
        "token_accounting": {
            "status": "winner_observed_loser_unavailable",
            "reason": "Returned-stream usage is exact winner usage; aggregate wrapper deltas include shared traffic and do not identify cancelled-loser usage.",
            "winner_completion_tokens": sum(_usage_values(successes, "completion_tokens")),
            "winner_usage_sample_count": len(_usage_values(successes, "completion_tokens")),
            "loser_completion_tokens": None,
            "wrapper_completion_tokens_observed_upper_context": _delta_sums(
                cost_records, "wrapper_delta"
            )["completion_tokens_total"],
            "cancelling_does_not_imply_zero_upstream_tokens": True,
        },
    }


def _group_key(record: Mapping[str, Any]) -> tuple[int, int]:
    return _integer(record.get("concurrency")), _integer(record.get("lanes"))


def _matching_snapshots(
    snapshots: Sequence[Mapping[str, Any]], experiment: str, key: tuple[int, int]
) -> list[Mapping[str, Any]]:
    return [
        snapshot
        for snapshot in snapshots
        if snapshot.get("experiment") == experiment and _group_key(snapshot) == key
    ]


def _paired_sample(
    disabled: Mapping[str, Any], enabled: Mapping[str, Any]
) -> dict[str, float] | None:
    sample: dict[str, float] = {}
    for field, output in (("ttft_ms", "ttft"), ("total_ms", "total")):
        baseline = _positive(disabled.get(field))
        treatment = _positive(enabled.get(field))
        if baseline is not None and treatment is not None:
            sample[f"{output}_log_ratio"] = math.log(treatment) - math.log(baseline)
            sample[f"{output}_delta_ms"] = treatment - baseline
    return sample or None


def _bootstrap_ratio_interval(
    pairs: Sequence[Mapping[str, float]], metric: str, samples: int, rng: random.Random
) -> dict[str, float | int | None]:
    values = [pair[f"{metric}_log_ratio"] for pair in pairs if f"{metric}_log_ratio" in pair]
    if not values:
        return {
            "geometric_mean_ratio": None,
            "ci95_low": None,
            "ci95_high": None,
            "bootstrap_samples": 0,
        }
    mean = statistics.fmean(values)
    if len(values) == 1 or samples <= 0:
        return {
            "geometric_mean_ratio": math.exp(mean),
            "ci95_low": None,
            "ci95_high": None,
            "bootstrap_samples": 0,
        }
    estimates = []
    for _ in range(samples):
        resample = [values[rng.randrange(len(values))] for _ in values]
        estimates.append(math.exp(statistics.fmean(resample)))
    return {
        "geometric_mean_ratio": math.exp(mean),
        "ci95_low": quantile(estimates, 0.025),
        "ci95_high": quantile(estimates, 0.975),
        "bootstrap_samples": samples,
    }


def _paired_contrast(
    disabled: Sequence[Mapping[str, Any]],
    enabled: Sequence[Mapping[str, Any]],
    *,
    samples: int,
    rng: random.Random,
) -> dict[str, Any]:
    def cell_medians(records: Sequence[Mapping[str, Any]], field: str) -> dict[tuple[int, int], float]:
        cells: dict[tuple[int, int], list[float]] = defaultdict(list)
        for record in records:
            value = _positive(record.get(field))
            if value is not None:
                key = (_integer(record.get("block")), _integer(record.get("rep")))
                cells[key].append(value)
        return {key: statistics.median(values) for key, values in cells.items()}

    # Collapse raw timings within each cell before applying the log ratio.
    baseline_ttft = cell_medians(disabled, "ttft_ms")
    treatment_ttft = cell_medians(enabled, "ttft_ms")
    baseline_total = cell_medians(disabled, "total_ms")
    treatment_total = cell_medians(enabled, "total_ms")
    baseline_keys = baseline_ttft.keys() | baseline_total.keys()
    treatment_keys = treatment_ttft.keys() | treatment_total.keys()
    common = sorted(baseline_keys & treatment_keys)
    paired = []
    for key in common:
        sample: dict[str, float] = {}
        if key in baseline_ttft and key in treatment_ttft:
            sample["ttft_log_ratio"] = math.log(treatment_ttft[key] / baseline_ttft[key])
            sample["ttft_delta_ms"] = treatment_ttft[key] - baseline_ttft[key]
        if key in baseline_total and key in treatment_total:
            sample["total_log_ratio"] = math.log(treatment_total[key] / baseline_total[key])
            sample["total_delta_ms"] = treatment_total[key] - baseline_total[key]
        paired.append(sample)
    contrast: dict[str, Any] = {
        "pair_count": len(paired),
        "cell_aggregation": "median raw value per (concurrency, block, rep, lanes), then log ratio",
        "missing_pair_count": max(len(baseline_keys), len(treatment_keys)) - len(common),
        "incomplete_timing_pair_count": len(common) - len(paired),
    }
    for metric in ("ttft", "total"):
        logs = [pair[f"{metric}_log_ratio"] for pair in paired if f"{metric}_log_ratio" in pair]
        deltas = [pair[f"{metric}_delta_ms"] for pair in paired if f"{metric}_delta_ms" in pair]
        contrast[metric] = {
            "pair_count": len(logs),
            **_bootstrap_ratio_interval(paired, metric, samples, rng),
            "median_paired_delta_ms": statistics.median(deltas) if deltas else None,
            "win_fraction": sum(delta < 0.0 for delta in deltas) / len(deltas) if deltas else None,
        }
    return contrast


def _error_category(record: Mapping[str, Any]) -> str | None:
    status = record.get("status")
    error = str(record.get("error") or "").strip().lower()
    if record.get("sse_errors"):
        return "sse_protocol"
    if status == 429 or "429" in error or "rate limit" in error or "too many" in error:
        return "rate_limit"
    if status == 401 or status == 403 or "401" in error or "403" in error or "unauthor" in error or "forbidden" in error:
        return "authentication"
    if status == 408 or status == 504 or "timeout" in error or "timed out" in error:
        return "timeout"
    if "cancel" in error:
        return "cancelled"
    if any(marker in error for marker in ("connection", "connect error", "network", "reset", "broken pipe")):
        return "connection"
    if status is not None and 400 <= _integer(status) < 500:
        return "client_error"
    if status is not None and _integer(status) >= 500:
        return "server_error"
    if error:
        return "other_error"
    if status is not None and status != 200:
        return "non_200"
    if not record.get("done"):
        return "incomplete"
    if _number(record.get("ttft_ms")) is None:
        return "missing_ttft"
    return None


def _snapshot_queue_stats(snapshots: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    series = sorted(
        (
            snapshot
            for snapshot in snapshots
            if _number(snapshot.get("monotonic")) is not None
        ),
        key=lambda snapshot: float(snapshot["monotonic"]),
    )
    queue_values = [
        value
        for snapshot in series
        if (value := _number(snapshot.get("router_queued_now"))) is not None
    ]
    wait_series = [
        value for snapshot in series
        if (value := _number(snapshot.get("wrapper_queue_wait_total"))) is not None
    ]
    wait_delta = sum(
        max(0.0, current - previous)
        for previous, current in zip(wait_series, wait_series[1:])
    ) if wait_series else None
    return {
        "snapshot_count": len(series),
        "router_queued_start": queue_values[0] if queue_values else None,
        "router_queued_end": queue_values[-1] if queue_values else None,
        "router_queued_max": max(queue_values) if queue_values else None,
        "wrapper_queue_wait_delta": wait_delta,
    }


def _saturation(
    records: Sequence[Mapping[str, Any]], snapshots: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    observed_external = [
        value for record in records if (value := _external_inflight(record)) is not None
    ] + [
        value
        for snapshot in snapshots
        if (value := _number(snapshot.get("external_inflight_total"))) is not None
    ]
    max_external = max(observed_external) if observed_external else None
    queue = _snapshot_queue_stats(snapshots)
    queue_growth = bool(
        (queue["router_queued_max"] or 0) > 0
        or (queue["wrapper_queue_wait_delta"] or 0) > 0
        or any(_queue_delta(record) > 0 for record in records)
    )
    non_200 = sum(record.get("status") != 200 for record in records)
    return {
        "external_inflight_threshold": 45,
        "max_external_inflight": max_external,
        "external_inflight_saturated": max_external is not None and max_external >= 45,
        "queue_growth": queue_growth,
        "non_200_count": non_200,
        "non_200": non_200 > 0,
        "queue": queue,
    }


def analyze(
    records: Sequence[Mapping[str, Any]],
    snapshots: Sequence[Mapping[str, Any]],
    *,
    seed: int = 20261206,
    bootstrap_samples: int = 2000,
) -> dict[str, Any]:
    """Analyze request records and metric snapshots without external services.

    Benefit ratios are enabled/disabled.  A ratio below one (and a negative
    paired delta) favors racing.  Cluster bootstrap resamples whole
    ``(concurrency, block, rep)`` pairs with replacement.
    """
    if bootstrap_samples < 0:
        raise ValueError("bootstrap_samples must be non-negative")
    records = list(records)
    snapshots = list(snapshots)
    by_experiment: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    costs_by_experiment: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for record in records:
        experiment = record.get("experiment")
        if experiment not in ("benefit", "stability"):
            continue
        if record.get("record_type") == "cost":
            costs_by_experiment[str(experiment)].append(record)
        elif record.get("record_type") == "request":
            by_experiment[str(experiment)].append(record)

    groups: dict[str, list[dict[str, Any]]] = {}
    grouped_records: dict[str, dict[tuple[int, int], list[Mapping[str, Any]]]] = {}
    for experiment in ("benefit", "stability"):
        buckets: dict[tuple[int, int], list[Mapping[str, Any]]] = defaultdict(list)
        cost_buckets: dict[tuple[int, int], list[Mapping[str, Any]]] = defaultdict(list)
        for record in by_experiment[experiment]:
            buckets[_group_key(record)].append(record)
        for record in costs_by_experiment[experiment]:
            cost_buckets[_group_key(record)].append(record)
        grouped_records[experiment] = buckets
        groups[experiment] = []
        for concurrency, lanes in sorted(buckets.keys() | cost_buckets.keys()):
            group_records = buckets[(concurrency, lanes)]
            matching = _matching_snapshots(snapshots, experiment, (concurrency, lanes))
            groups[experiment].append({
                "concurrency": concurrency,
                "lanes": lanes,
                **_group_metrics(group_records, cost_buckets[(concurrency, lanes)], matching),
                "saturation": _saturation(group_records, matching),
            })

    contrasts = []
    rng = random.Random(seed)
    benefit = grouped_records["benefit"]
    concurrencies = sorted({key[0] for key in benefit})
    for concurrency in concurrencies:
        disabled = benefit.get((concurrency, 1), [])
        enabled_lanes = sorted(
            lanes for current, lanes in benefit if current == concurrency and lanes > 1
        )
        for lanes in enabled_lanes:
            contrasts.append({
                "concurrency": concurrency,
                "lanes": lanes,
                "baseline_lanes": 1,
                "ratio_interpretation": "enabled / disabled; values below 1 favor racing",
                **_paired_contrast(
                    disabled,
                    benefit[(concurrency, lanes)],
                    samples=bootstrap_samples,
                    rng=rng,
                ),
            })

    overall = {}
    for experiment in ("benefit", "stability"):
        experiment_records = by_experiment[experiment]
        experiment_snapshots = [
            snapshot for snapshot in snapshots if snapshot.get("experiment") == experiment
        ]
        overall[experiment] = {
            **_group_metrics(
                experiment_records, costs_by_experiment[experiment], experiment_snapshots
            ),
            "saturation": _saturation(experiment_records, experiment_snapshots),
        }
        if experiment == "stability":
            taxonomy: Counter[str] = Counter()
            for record in experiment_records:
                category = _error_category(record)
                if category is not None:
                    taxonomy[category] += 1
            overall[experiment]["error_taxonomy"] = dict(sorted(taxonomy.items()))

    return {
        "schema_version": 1,
        "seed": seed,
        "bootstrap_samples": bootstrap_samples,
        "groups": groups,
        "benefit_contrasts": contrasts,
        "stability_error_taxonomy": overall["stability"]["error_taxonomy"],
        "overall": overall,
        "limitations": LIMITATIONS.copy(),
    }
