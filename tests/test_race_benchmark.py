from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from scripts.race_benchmark import MODEL, Benchmark, JsonlStore, export_committed, stream_request
from scripts.race_benchmark_analysis import analyze
from scripts.race_benchmark_render import _expected_pressure_cells, _progress_section, _scan_requests, render_report


CELL = {
    "experiment": "benefit", "concurrency": 3, "lanes": 2,
    "block": 1, "rep": 1, "cell_id": "benefit-c3-b01-p1-n2",
}
CELL_FIELDS = ("experiment", "concurrency", "lanes", "block", "rep")


def request_records(cell: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {"record_type": "request", **cell, "sequence": sequence}
        for sequence in range(cell["concurrency"])
    ]


def cost_record(cell: dict[str, Any]) -> dict[str, Any]:
    return {"record_type": "cost", **cell}


def pressure_args(tmp_path: Path, **overrides: Any) -> argparse.Namespace:
    values = {
        "output": str(tmp_path), "base_url": "http://127.0.0.1:18011",
        "production_url": "http://127.0.0.1:8011", "max_tokens": 300,
        "request_timeout": 600.0, "scope": "canary", "canary": True,
        "main_requests": 200, "pressure": False, "pressure_only": True,
        "pressure_requests": 30, "external_limit": 10, "queue_limit": 0,
        "guard_interval": 15.0, "guard_timeout": 3600.0, "metrics_interval": 5.0,
        "export_only": False,
    }
    return argparse.Namespace(**{**values, **overrides})


def test_pressure_only_schedules_195_unique_cells_without_main(tmp_path: Path) -> None:
    benchmark = Benchmark(pressure_args(tmp_path))
    assert benchmark.config["main_requests_per_lane"] == 0
    assert benchmark.config["pressure_requests_per_lane"] == 30
    cells: list[dict[str, Any]] = []

    class Client:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def get(self, path: str) -> Any:
            assert path == "/health"
            return type("Response", (), {"raise_for_status": lambda self: None, "json": lambda self: {}})()

        async def __aenter__(self) -> Any:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

    class Reader:
        def __init__(self, client: Any, production: Any) -> None:
            pass

    original_client, original_reader = httpx.AsyncClient, __import__("scripts.race_benchmark", fromlist=["MetricsReader"]).MetricsReader
    try:
        httpx.AsyncClient = Client
        __import__("scripts.race_benchmark", fromlist=["MetricsReader"]).MetricsReader = Reader
        async def run_phase(client: Any, reader: Any, phase: str, concurrency: int, total: int) -> None:
            assert total == 30
            remaining = total
            while remaining:
                size = min(concurrency, remaining)
                start = total - remaining + 1
                for lanes in (1, 2, 3, 4, 5):
                    cells.append({
                        "experiment": "benefit" if phase == "main" else "stability",
                        "cell_id": f"{phase}-c{concurrency}-n{lanes}-start{start:04d}",
                        "concurrency": concurrency, "lanes": lanes, "request_count": size,
                    })
                remaining -= size
        benchmark.run_phase = run_phase
        async def settings(client: Any, lanes: int) -> dict[str, Any]:
            return {"enabled": False}
        benchmark.settings = settings
        asyncio.run(benchmark.run())
    finally:
        httpx.AsyncClient = original_client
        __import__("scripts.race_benchmark", fromlist=["MetricsReader"]).MetricsReader = original_reader
    assert len(cells) == 195
    assert len({cell["cell_id"] for cell in cells}) == 195
    assert sum(cell["request_count"] for cell in cells) == 450
    assert not any(cell["cell_id"].startswith("main-") for cell in cells)
    assert {cell["cell_id"] for cell in cells} == _expected_pressure_cells(benchmark.config)


@pytest.mark.asyncio
async def test_pressure_only_final_cleanup_disables_even_after_failure(tmp_path: Path) -> None:
    benchmark = Benchmark(pressure_args(tmp_path))
    settings_calls: list[int] = []

    class Client:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def get(self, path: str) -> Any:
            return type("Response", (), {"raise_for_status": lambda self: None, "json": lambda self: {}})()

        async def __aenter__(self) -> Any:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

    class Reader:
        def __init__(self, client: Any, production: Any) -> None:
            pass

    original_client = httpx.AsyncClient
    original_reader = __import__("scripts.race_benchmark", fromlist=["MetricsReader"]).MetricsReader
    try:
        httpx.AsyncClient = Client
        __import__("scripts.race_benchmark", fromlist=["MetricsReader"]).MetricsReader = Reader
        async def run_phase(client: Any, reader: Any, phase: str, concurrency: int, total: int) -> None:
            raise RuntimeError("injected pressure failure")
        benchmark.run_phase = run_phase
        async def settings(client: Any, lanes: int) -> dict[str, Any]:
            settings_calls.append(lanes)
            return {"enabled": False}
        benchmark.settings = settings
        with pytest.raises(RuntimeError, match="injected pressure failure"):
            await benchmark.run()
    finally:
        httpx.AsyncClient = original_client
        __import__("scripts.race_benchmark", fromlist=["MetricsReader"]).MetricsReader = original_reader
    assert settings_calls == [1]


def test_recovery_rejects_partial_requests_with_matching_cost(tmp_path: Path) -> None:
    cell = {**CELL, "attempt_id": "a1"}
    JsonlStore._append(tmp_path / "requests.jsonl", request_records(cell)[:-1])
    JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(cell)])
    with pytest.raises(RuntimeError, match="request sequence"):
        JsonlStore(tmp_path, {})


def test_recovery_uses_only_attempt_with_cost_after_crash(tmp_path: Path) -> None:
    old = {**CELL, "attempt_id": "old"}
    new = {**CELL, "attempt_id": "new"}
    JsonlStore._append(tmp_path / "requests.jsonl", request_records(old) + request_records(new))
    JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(new)])
    JsonlStore._write_json(tmp_path / "checkpoint.json", {"completed_cells": [], "resumed_cells": []})
    recovered = JsonlStore(tmp_path, {})
    assert recovered.committed_attempts == {CELL["cell_id"]: "new"}
    export_committed(tmp_path)
    records = json.loads((tmp_path / "committed-records.json").read_text())
    assert [r for r in records if r["cell_id"] == CELL["cell_id"]] == [
        *request_records(new), cost_record(new),
    ]


def test_recovery_rejects_multiple_recoverable_attempts(tmp_path: Path) -> None:
    old = {**CELL, "attempt_id": "old"}
    new = {**CELL, "attempt_id": "new"}
    JsonlStore._append(tmp_path / "requests.jsonl", request_records(old) + request_records(new))
    JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(old), cost_record(new)])
    with pytest.raises(RuntimeError, match="ambiguous recoverable attempts"):
        JsonlStore(tmp_path, {})


def test_checkpoint_recovers_cost_and_rejects_changed_config(tmp_path: Path) -> None:
    config = {"max_tokens": 300, "stability_reps": 8}
    store = JsonlStore(tmp_path, config)
    cell = {**CELL, "cell_id": "finished", "attempt_id": "a1"}
    asyncio.run(store.append_requests(request_records(cell)))
    asyncio.run(store.append_cost(cost_record(cell)))
    # Simulate a crash between the durable cost append and checkpoint rename.
    JsonlStore._write_json(tmp_path / "checkpoint.json", {
        "schema_version": 1, "completed_cells": [], "resumed_cells": [],
    })
    recovered = JsonlStore(tmp_path, config)
    assert recovered.completed == {"finished"}
    with pytest.raises(RuntimeError, match="configuration differs"):
        JsonlStore(tmp_path, {**config, "stability_reps": 4})


def test_export_excludes_partial_cells_and_empty_race_model(tmp_path: Path) -> None:
    store = JsonlStore(tmp_path, {"max_tokens": 300})
    complete = {**CELL, "cell_id": "complete"}
    asyncio.run(store.append_requests([
        *request_records(complete),
        {"record_type": "request", "cell_id": "partial"},
    ]))
    asyncio.run(store.append_cost(cost_record(complete)))
    asyncio.run(store.commit(complete, resumed=False))
    assert store.resumed_cells == []
    export_committed(tmp_path)
    records = json.loads((tmp_path / "committed-records.json").read_text())
    assert {record["cell_id"] for record in records} == {"complete"}
    assert len(records) == 4


def test_export_independently_rejects_incomplete_cardinality(tmp_path: Path) -> None:
    cell = {**CELL, "cell_id": "cell", "attempt_id": "a1"}
    JsonlStore._append(tmp_path / "requests.jsonl", request_records(cell)[:-1])
    JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(cell)])
    JsonlStore._write_json(tmp_path / "checkpoint.json", {
        "completed_cells": ["cell"], "committed_attempts": {"cell": "a1"},
    })
    with pytest.raises(RuntimeError, match="request sequence"):
        export_committed(tmp_path)


@pytest.mark.parametrize(
    ("sequences", "match"),
    [
        ([0, 0, 2], "request sequence"),
        ([0, 1, 3], "request sequence"),
        ([0, 1], "request sequence"),
        ([0, 1, 2, 3], "request sequence"),
    ],
)
def test_recovery_rejects_invalid_request_sequences(
    tmp_path: Path, sequences: list[int], match: str,
) -> None:
    cell = {**CELL, "attempt_id": "a1"}
    requests = request_records(cell)
    for record, sequence in zip(requests, sequences):
        record["sequence"] = sequence
    if len(sequences) > len(requests):
        requests.append({**requests[-1], "sequence": sequences[-1]})
    JsonlStore._append(tmp_path / "requests.jsonl", requests[:len(sequences)])
    JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(cell)])
    with pytest.raises(RuntimeError, match=match):
        JsonlStore(tmp_path, {})


@pytest.mark.parametrize(
    ("field", "value", "match"),
    [
        ("experiment", "stability", "configuration differs"),
        ("lanes", 4, "configuration differs"),
        ("block", 2, "configuration differs"),
        ("rep", 2, "configuration differs"),
        ("concurrency", 4, "configuration differs"),
        ("concurrency", 0, "positive integer"),
        ("concurrency", 2.5, "positive integer"),
    ],
)
def test_recovery_rejects_inconsistent_request_cost_config(
    tmp_path: Path, field: str, value: Any, match: str,
) -> None:
    cell = {**CELL, "attempt_id": "a1"}
    requests = request_records(cell)
    if field == "concurrency" and (isinstance(value, float) or value <= 0):
        cost = {**cost_record(cell), field: value}
        requests = [{**record, field: value} for record in requests]
    else:
        requests[0][field] = value
        cost = cost_record(cell)
    JsonlStore._append(tmp_path / "requests.jsonl", requests)
    JsonlStore._append(tmp_path / "costs.jsonl", [cost])
    with pytest.raises(RuntimeError, match=match):
        JsonlStore(tmp_path, {})


def test_commit_rejects_requests_from_other_attempt_before_marking_cell(tmp_path: Path) -> None:
    store = JsonlStore(tmp_path, {})
    cell = {**CELL, "cell_id": "cell", "attempt_id": "new"}
    asyncio.run(store.append_requests(request_records(cell)))
    asyncio.run(store.append_cost({**cost_record(cell), "attempt_id": "old"}))
    with pytest.raises(RuntimeError, match="exactly one matching cost"):
        asyncio.run(store.commit(cell, resumed=False))
    assert store.completed == set()
    assert not (tmp_path / "committed-records.json").exists()


def test_commit_rejects_duplicate_cost_without_marking_cell(tmp_path: Path) -> None:
    store = JsonlStore(tmp_path, {})
    asyncio.run(store.append_cost({"record_type": "cost", "cell_id": "cell"}))
    with pytest.raises(RuntimeError, match="cost already committed"):
        asyncio.run(store.append_cost({"record_type": "cost", "cell_id": "cell"}))
    assert store.completed == set()


def test_bare_cost_is_not_recovered_without_requests(tmp_path: Path) -> None:
    JsonlStore._append(tmp_path / "costs.jsonl", [{"record_type": "cost", "cell_id": "cell"}])
    store = JsonlStore(tmp_path, {})
    assert store.completed == set()
    with pytest.raises(RuntimeError, match="cost already committed"):
        asyncio.run(store.append_cost({"record_type": "cost", "cell_id": "cell"}))


def test_export_keeps_only_committed_attempt(tmp_path: Path) -> None:
    store = JsonlStore(tmp_path, {})
    old = {**CELL, "cell_id": "cell", "attempt_id": "old"}
    new = {**old, "attempt_id": "new"}
    for cell in (old, new):
        JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(cell)])
        JsonlStore._append(tmp_path / "snapshots.jsonl", [{"record_type": "snapshot", **cell}])
    JsonlStore._append(tmp_path / "requests.jsonl", request_records(new))
    asyncio.run(store.append_cost(cost_record(old)))
    asyncio.run(store.commit(new, resumed=True))
    export_committed(tmp_path)
    records = json.loads((tmp_path / "committed-records.json").read_text())
    snapshots = json.loads((tmp_path / "committed-snapshots.json").read_text())
    assert [(r["record_type"], r["attempt_id"]) for r in records] == [
        *(("request", "new") for _ in range(3)), ("cost", "new"),
    ]
    assert [r["attempt_id"] for r in snapshots] == ["new"]
    assert store.resumed_cells == ["cell"]


def test_recovery_matches_new_attempt_and_preserves_legacy(tmp_path: Path) -> None:
    JsonlStore(tmp_path, {})
    new_cell = {**CELL, "cell_id": "new", "attempt_id": "a1"}
    legacy_cell = {**CELL, "cell_id": "legacy"}
    JsonlStore._append(tmp_path / "requests.jsonl", request_records(new_cell))
    JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(new_cell)])
    JsonlStore._append(tmp_path / "snapshots.jsonl", [{"record_type": "snapshot", **new_cell}])
    JsonlStore._append(tmp_path / "requests.jsonl", [
        {"record_type": "request", **CELL, "cell_id": "new", "attempt_id": "old", "sequence": 0},
        *request_records(legacy_cell),
    ])
    JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(legacy_cell)])
    JsonlStore._write_json(tmp_path / "checkpoint.json", {"completed_cells": [], "resumed_cells": []})
    recovered = JsonlStore(tmp_path, {})
    assert recovered.committed_attempts == {"new": "a1", "legacy": "legacy"}
    export_committed(tmp_path)
    records = json.loads((tmp_path / "committed-records.json").read_text())
    assert [r for r in records if r["cell_id"] == "new"] == [
        *request_records(new_cell), cost_record(new_cell),
    ]


def test_corrupt_jsonl_tail_is_quarantined_before_append(tmp_path: Path) -> None:
    JsonlStore._append(tmp_path / "requests.jsonl", [{"record_type": "request", "cell_id": "good"}])
    with (tmp_path / "requests.jsonl").open("ab") as stream:
        stream.write(b'{"record_type":"request"')
    store = JsonlStore(tmp_path, {})
    asyncio.run(store.append_requests([{"record_type": "request", "cell_id": "later"}]))
    assert [r["cell_id"] for r in JsonlStore._read_jsonl(tmp_path / "requests.jsonl")] == ["good", "later"]
    assert len(store.corrupt_tail_files) == 1


@pytest.mark.parametrize(("lanes", "enabled"), [(1, False), (2, True), (3, True), (4, True), (5, True)])
def test_canary_race_settings_preserve_degraded_for_all_matrix_lanes(lanes: int, enabled: bool) -> None:
    benchmark = object.__new__(Benchmark)
    benchmark.args = argparse.Namespace(scope="canary")
    posts: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            posts.append(json.loads(request.content))
        current = posts[-1] if posts else {}
        desired = {key: current[key] for key in ("enabled", "lanes", "admission", "scope")} if posts else None
        if desired:
            desired.update(disabled_by_guard=False, guard_disabled_reason=None, guard_disabled_at=None)
        return httpx.Response(200, json={"models": {MODEL: desired} if desired else {}})

    async def run() -> dict[str, Any]:
        async with httpx.AsyncClient(
            base_url="http://isolated.test", transport=httpx.MockTransport(handler)
        ) as client:
            return await benchmark.settings(client, lanes)

    assert asyncio.run(run()) == {
        "enabled": enabled, "lanes": max(2, lanes), "admission": "degraded", "scope": "canary",
    }
    assert posts == [{
        "action": "set_model", "model": MODEL, "enabled": enabled,
        "lanes": max(2, lanes), "admission": "degraded", "scope": "canary",
    }]


def test_analysis_rejects_sse_protocol_errors() -> None:
    record = {
        "record_type": "request", "experiment": "stability", "cell_id": "cell",
        "concurrency": 1, "lanes": 1, "block": 1, "rep": 1, "status": 200,
        "done": True, "ttft_ms": 10, "total_ms": 20, "sse_errors": ["bad event"],
    }
    result = analyze([record], [])
    assert result["overall"]["stability"]["success_count"] == 0
    assert result["overall"]["stability"]["error_count"] == 1
    assert result["stability_error_taxonomy"] == {"sse_protocol": 1}


def test_latency_and_paired_contrasts_exclude_protocol_failures() -> None:
    records = []
    for lanes in (1, 2):
        records.extend([
            {
                "record_type": "request", "experiment": "benefit", "cell_id": f"ok-{lanes}",
                "concurrency": 1, "lanes": lanes, "block": 1, "rep": 1,
                "status": 200, "done": True, "ttft_ms": 100, "total_ms": 200,
                "started_monotonic": 0.0, "ended_monotonic": 0.2,
                "wall_started_ts": 1000.0, "sse_errors": [], "error": None,
            },
            {
                "record_type": "request", "experiment": "benefit", "cell_id": f"fast-{lanes}",
                "concurrency": 1, "lanes": lanes, "block": 1, "rep": 1,
                "status": 503, "done": False, "ttft_ms": None, "total_ms": 1,
                "started_monotonic": 0.0, "ended_monotonic": 0.001,
                "wall_started_ts": 1000.0, "sse_errors": [], "error": None,
            },
            {
                "record_type": "request", "experiment": "benefit", "cell_id": f"partial-{lanes}",
                "concurrency": 1, "lanes": lanes, "block": 1, "rep": 1,
                "status": 200, "done": False, "ttft_ms": 2, "total_ms": 3,
                "started_monotonic": 0.0, "ended_monotonic": 0.003,
                "wall_started_ts": 1000.0, "sse_errors": [], "error": None,
            },
        ])
    result = analyze(records, [], bootstrap_samples=0)
    for lanes in (1, 2):
        group = next(group for group in result["groups"]["benefit"] if group["lanes"] == lanes)
        assert group["success_count"] == 1
        assert group["error_count"] == 2
        assert group["ttft_ms"]["count"] == 1
        assert group["ttft_ms"]["p50"] == 100
        assert group["total_ms"]["count"] == 1
        assert group["total_ms"]["p50"] == 200
        assert group["throughput"]["wall_duration_s"] == pytest.approx(0.204)
        assert group["throughput"]["requests_per_s"] == pytest.approx(3 / 0.204)
    contrast = result["benefit_contrasts"][0]
    assert contrast["ttft"]["pair_count"] == 1
    assert contrast["total"]["pair_count"] == 1
    assert contrast["ttft"]["median_paired_delta_ms"] == 0
    assert contrast["total"]["median_paired_delta_ms"] == 0
    assert result["analysis_metadata"]["latency_distributions"] == "protocol_successful_requests_only"
    assert result["analysis_metadata"]["paired_ratios"] == "protocol_successful_requests_only"


def test_report_filters_attempts_and_stale_analysis(tmp_path: Path) -> None:
    for attempt, status in (("old", 503), ("new", 200)):
        JsonlStore._append(tmp_path / "requests.jsonl", [{
            "record_type": "request", "cell_id": "cell", "attempt_id": attempt,
            "experiment": "stability", "status": status,
            "error_body": '{"error":{"code":"upstream_capacity"}}',
        }])
    counts, failures = _scan_requests(tmp_path / "requests.jsonl", {"cell"}, {"cell": "new"})
    assert counts == {"records": 2, "committed": 1}
    assert not failures
    checkpoint = {
        "completed_cells": ["cell"], "committed_attempts": {"cell": "new"},
        "updated_at": "new",
    }
    analysis = {
        "export": {"checkpoint_updated_at": "old", "committed_attempts": {"cell": "new"}},
        "overall": {"benefit": {}, "stability": {}},
    }
    lines, complete = _progress_section({}, checkpoint, analysis, tmp_path)
    assert not complete
    assert any("STALE_ANALYSIS" in line for line in lines)


def main_matrix_fixture(tmp_path: Path, *, finished: bool) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    config = {
        "schema_version": 2, "model": MODEL, "max_tokens": 300, "request_timeout_s": 600.0,
        "scope": "canary", "admission": "degraded", "canary": True,
        "main_concurrency": 3, "main_requests_per_lane": 4, "lanes": [1, 2, 3, 4, 5],
        "external_limit": 10, "queue_limit": 0,
    }
    committed = []
    attempts = {}
    records = []
    costs = []
    for lane in (1, 2, 3, 4, 5):
        for start, size in ((1, 3), (4, 1)):
            cell_id = f"main-c3-n{lane}-start{start:04d}"
            committed.append(cell_id)
            attempts[cell_id] = "a1"
            for sequence in range(size):
                records.append({
                    "record_type": "request", "experiment": "benefit", "cell_id": cell_id,
                    "attempt_id": "a1", "concurrency": 3, "lanes": lane, "block": 1,
                    "rep": start, "sequence": sequence, "status": 200 if lane > 1 else 503,
                    "done": lane > 1, "ttft_ms": float(lane * 10 + sequence) if lane > 1 else None,
                    "total_ms": float(lane * 100 + sequence), "error": None, "sse_errors": [],
                    "error_body": "" if lane > 1 else '{"error":{"code":"upstream_capacity"}}',
                    "started_monotonic": float(start + sequence),
                    "ended_monotonic": float(start + sequence + 1),
                })
            costs.append({
                "record_type": "cost", "experiment": "benefit", "cell_id": cell_id,
                "attempt_id": "a1", "concurrency": 3, "lanes": lane, "block": 1,
                "rep": start, "request_count": size, "cost_delta": {
                    "attempts_total": size * lane if lane > 1 else 0,
                    "winner_selected_total": size if lane > 1 else 0,
                    "losers_cancelled_total": size * (lane - 1) if lane > 1 else 0,
                },
            })
    JsonlStore._append(tmp_path / "requests.jsonl", records)
    JsonlStore._append(tmp_path / "costs.jsonl", costs)
    JsonlStore._append(tmp_path / "events.jsonl", [{"event": "benchmark_finished" if finished else "cell_finished"}])
    checkpoint = {
        "completed_cells": committed, "committed_attempts": attempts, "updated_at": "now",
    }
    analysis = analyze(records + costs, [], bootstrap_samples=0)
    analysis["export"] = {
        "checkpoint_updated_at": "now", "committed_attempts": attempts,
        "request_records": len(records), "cost_records": len(costs), "snapshots": 0,
    }
    environment = {"base_url": "http://127.0.0.1:18011", "production_metrics_url": "http://127.0.0.1:8011"}
    return config, checkpoint, analysis, environment


def test_schema2_main_report_complete_distribution_taxonomy_and_reproduction(tmp_path: Path) -> None:
    config, checkpoint, analysis, environment = main_matrix_fixture(tmp_path, finished=True)
    report, complete = render_report(tmp_path, config, checkpoint, analysis, environment)
    assert complete is True
    assert "COMPLETE_WITH_ERRORS" in report
    assert "主矩阵（disabled + N2/3/4/5） | 10 / 10" in report
    assert "主矩阵分布（disabled + N2/3/4/5）" in report
    assert "groups.benefit" in report
    assert "| 3 | disabled | 0 / 4 | 0.0% |" in report
    assert "| 3 | 2 | 4 / 4 | 100.0% | 20.5 | 21.9 | 22.0 | 200.5 | 201.8 | 202.0 | 2.000 |" in report
    assert "| 3 | 5 | 4 / 4 | 100.0% | 50.5 | 51.9 | 52.0 | 500.5 | 501.9 | 502.0 | 5.000 |" in report
    assert "upstream_capacity" in report
    assert "scope / admission / canary | canary / degraded / True" in report
    assert "--scope canary --main-requests 4" in report
    assert "--benefit-concurrency" not in report


def test_schema2_main_report_is_running_without_finished_event(tmp_path: Path) -> None:
    config, checkpoint, analysis, environment = main_matrix_fixture(tmp_path, finished=False)
    report, complete = render_report(tmp_path, config, checkpoint, analysis, environment)
    assert complete is False
    assert "RUNNING" in report


def test_pressure_only_report_complete_with_exact_cells_and_reproduction(tmp_path: Path) -> None:
    config, _, _, environment = main_matrix_fixture(tmp_path, finished=True)
    config.update({"main_requests_per_lane": 0, "pressure_only": True, "pressure_concurrencies": [1, 5, 10], "pressure_requests_per_lane": 30})
    expected = _expected_pressure_cells(config)
    assert len(expected) == 195
    attempts = {cell: "pressure" for cell in expected}
    checkpoint = {"completed_cells": sorted(expected), "committed_attempts": attempts, "updated_at": "now"}
    analysis = {
        "export": {"checkpoint_updated_at": "now", "committed_attempts": attempts},
        "overall": {"benefit": {"error_count": 0}, "stability": {"error_count": 0}},
    }
    report, complete = render_report(tmp_path, config, checkpoint, analysis, environment)
    assert complete is True
    assert "**COMPLETE**" in report
    assert "压力切片（C1/C5/C10 × disabled/N2/3/4/5） | 195 / 195" in report
    assert "--pressure-only --pressure-requests 30" in report
    assert "--main-requests" not in report


def test_pressure_only_report_renders_stability_distribution_status_and_reproduction(tmp_path: Path) -> None:
    config = {
        "schema_version": 2, "model": MODEL, "max_tokens": 300, "request_timeout_s": 600.0,
        "scope": "canary", "admission": "degraded", "canary": True,
        "main_concurrency": 3, "main_requests_per_lane": 0, "pressure_only": True,
        "pressure_concurrencies": [1, 5, 10], "pressure_requests_per_lane": 30,
        "lanes": [1, 2, 3, 4, 5], "external_limit": 10, "queue_limit": 0,
        "created_at": "2026-12-08T00:00:00+00:00",
    }
    expected = _expected_pressure_cells(config)
    committed_attempts = {cell: "pressure" for cell in expected}
    checkpoint = {
        "completed_cells": sorted(expected), "committed_attempts": committed_attempts,
        "updated_at": "now",
    }
    records = []
    for concurrency in (1, 5, 10):
        for lanes in (1, 2, 3, 4, 5):
            for start in range(1, 31, concurrency):
                cell_id = f"pressure-c{concurrency}-c{concurrency}-n{lanes}-start{start:04d}"
                for sequence in range(min(concurrency, 31 - start)):
                    failed = lanes == 1 and sequence == 0 and start == 1
                    records.append({
                        "record_type": "request", "experiment": "stability", "cell_id": cell_id,
                        "attempt_id": "pressure", "concurrency": concurrency, "lanes": lanes,
                        "block": 1, "rep": start, "sequence": sequence,
                        "status": 503 if failed else 200, "done": not failed,
                        "ttft_ms": None if failed else float(concurrency * 1000 + lanes * 100 + start + sequence),
                        "total_ms": float(concurrency * 2000 + lanes * 200 + start + sequence),
                        "error": None, "sse_errors": [],
                        "error_body": '{"error":{"code":"upstream_capacity"}}' if failed else "",
                        "started_monotonic": float(start), "ended_monotonic": float(start + 1),
                    })
                records.append({
                    "record_type": "cost", "experiment": "stability", "cell_id": cell_id,
                    "attempt_id": "pressure", "concurrency": concurrency, "lanes": lanes,
                    "block": 1, "rep": start,
                    "cost_delta": {
                        "attempts_total": min(concurrency, 31 - start) * lanes,
                        "winner_selected_total": min(concurrency, 31 - start),
                        "losers_cancelled_total": min(concurrency, 31 - start) * (lanes - 1),
                    },
                })
    JsonlStore._append(tmp_path / "requests.jsonl", records)
    JsonlStore._append(tmp_path / "events.jsonl", [{"event": "benchmark_finished"}])
    analysis = analyze(records, [], bootstrap_samples=0)
    analysis["export"] = {
        "checkpoint_updated_at": "now", "committed_attempts": committed_attempts,
        "request_records": 450, "cost_records": 195, "snapshots": 0,
    }
    environment = {
        "captured_at": "2026-12-08T00:00:00+00:00", "base_url": "http://127.0.0.1:18011",
        "production_metrics_url": "http://127.0.0.1:8011", "health": {},
    }
    report, complete = render_report(tmp_path, config, checkpoint, analysis, environment)
    assert complete is True
    assert "压力切片（C1/C5/C10 × disabled/N2/3/4/5） | 195 / 195" in report
    assert "主矩阵（disabled + N2/3/4/5） | 0 / 0" not in report
    assert "| 配对收益 | — |" not in report
    assert "## 3. 配对收益：压力切片不适用" in report
    assert "不生成收益比值、配对时间差或 bootstrap CI" in report
    assert "## 4. 压力切片分布（C1/C5/C10 × disabled/N2/3/4/5）" in report
    assert "压力切片原始实验名保持 `stability`" in report
    distribution = report.split("## 4.", 1)[1].split("## 5.", 1)[0]
    distribution_rows = [
        line for line in distribution.splitlines()
        if line.startswith("| ") and not line.startswith("| ---")
    ]
    assert len(distribution_rows) == 16  # header + 3 concurrencies × 5 lane configurations
    assert sum(line.startswith("| 1 | disabled | 29 / 30 |") for line in distribution_rows) == 1
    assert any(line.startswith("| 5 | 2 | 30 / 30 | 100.0% | 5215.5 |") for line in distribution_rows)
    assert any(line.startswith("| 10 | 5 | 30 / 30 | 100.0% | 10515.5 |") for line in distribution_rows)
    assert "独立提交 waves：C1=30、C5=6、C10=3" in report
    assert "C10 每 lane 仅 3 个独立 waves" in report
    assert "不是随机对照或 SLA 证明" in report
    assert "| 压力切片 | 200 | 447 |" in report
    assert "| 压力切片 | 503 | 3 |" in report
    assert "### 压力切片错误分类（原始 error_body.code）" in report
    assert "| upstream_capacity | 3 |" in report
    assert "--pressure-only --pressure-requests 30" in report
    assert "--main-requests" not in report
    assert "主矩阵分布" not in report
    assert "配对收益 | 尝试数" not in report


def test_legacy_schema_report_behavior_remains_supported(tmp_path: Path) -> None:
    config = {
        "benefit_concurrency": 3, "benefit_blocks": 1, "stability_reps": 1,
        "concurrencies": [3], "lanes": [1, 2, 3, 4, 5], "max_tokens": 300,
        "request_timeout_s": 600, "external_limit": 10, "queue_limit": 0,
    }
    benefit = {f"benefit-c3-b01-p{phase}-n{lane}" for phase, lane in enumerate((1, 2, 3, 4, 5, 1))}
    stability = {f"stability-c3-n{lane}-r01" for lane in (1, 2, 3, 4, 5)}
    committed = sorted(benefit | stability)
    attempts = {cell: "legacy" for cell in committed}
    checkpoint = {"completed_cells": committed, "committed_attempts": attempts, "updated_at": "now"}
    analysis = {
        "export": {"checkpoint_updated_at": "now", "committed_attempts": attempts},
        "overall": {"benefit": {"error_count": 0}, "stability": {"error_count": 0}},
    }
    report, complete = render_report(tmp_path, config, checkpoint, analysis, {})
    assert complete is True
    assert "**COMPLETE**" in report
    assert "--benefit-concurrency 3 --benefit-blocks 1 --stability-reps 1" in report


class FakeReader:

    async def read(self) -> dict[str, Any]:
        return {"production": {"inflight": {}, "queue_waits_total": 0}, "wrapper": {"queue_waits_total": 0}}

    @staticmethod
    def external_inflight(snapshot: dict[str, Any]) -> int:
        return 0


@pytest.mark.parametrize("final_delimiter", [True, False])
def test_stream_request_detects_split_token_usage_and_done(final_delimiter: bool) -> None:
    role = b'data: {"choices":[{"delta":{"role":"assistant","content":""}}]}\n\n'
    token = b'data: {"choices":[{"delta":{"reasoning_content":"Kimi"},"finish_reason":null}]}\n\n'
    usage = b'data: {"choices":[{"delta":{},"finish_reason":"length"}],"usage":{"prompt_tokens":41,"completion_tokens":300,"total_tokens":341}}\n\n'
    done = b"data: [DONE]\n\n" if final_delimiter else b"data: [DONE]"
    payload = role + token + usage + done
    fragments = [payload[:17], payload[17:93], payload[93:153], payload[153:]]
    captured: list[dict[str, Any]] = []

    class Fragments(httpx.AsyncByteStream):
        async def __aiter__(self):
            for fragment in fragments:
                yield fragment

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append({"body": json.loads(request.content), "headers": dict(request.headers)})
        return httpx.Response(200, stream=Fragments())

    async def run() -> dict[str, Any]:
        async with httpx.AsyncClient(
            base_url="http://isolated.test", transport=httpx.MockTransport(handler)
        ) as client:
            return await stream_request(client, CELL, 0, 300, FakeReader())  # pyright: ignore[reportArgumentType]

    record = asyncio.run(run())
    assert captured[0]["body"]["max_tokens"] == 300
    assert captured[0]["body"]["stream_options"] == {"include_usage": True}
    assert captured[0]["headers"]["x-nim-race-canary"] == "1"
    assert record["canary"] is True
    assert record["error"] is None, record
    assert record["ttft_ms"] is not None
    assert record["done"] is True
    assert record["finish_reasons"] == ["length"]
    assert record["usage"]["completion_tokens"] == 300
    assert record["error"] is None, record


def test_disabled_canary_control_request_has_no_marker() -> None:
    class Empty(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'{"error":{"code":"upstream_capacity"}}'

    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured.update(request.headers)
        return httpx.Response(503, json={"error": {"code": "upstream_capacity"}}, stream=Empty())

    async def run() -> dict[str, Any]:
        async with httpx.AsyncClient(
            base_url="http://isolated.test", transport=httpx.MockTransport(handler)
        ) as client:
            return await stream_request(client, CELL, 0, 300, FakeReader(), canary=False)  # pyright: ignore[reportArgumentType]

    record = asyncio.run(run())
    assert "x-nim-race-canary" not in captured
    assert record["canary"] is False
    assert record["status"] == 503
    assert "upstream_capacity" in record["error_body"]


def test_final_partial_wave_recovers_exact_request_count(tmp_path: Path) -> None:
    cell = {**CELL, "attempt_id": "a1", "request_count": 2}
    JsonlStore._append(tmp_path / "requests.jsonl", request_records(cell)[:2])
    JsonlStore._append(tmp_path / "costs.jsonl", [cost_record(cell)])
    store = JsonlStore(tmp_path, {})
    assert store.completed == {CELL["cell_id"]}


def test_phase_has_disabled_and_n2_to_n5_at_exact_sample_count() -> None:
    benchmark = object.__new__(Benchmark)
    benchmark.args = argparse.Namespace(scope="canary", canary=True)
    calls: list[tuple[int, int]] = []

    async def run_cell(client: Any, reader: Any, cell: dict[str, Any], size: int) -> None:
        calls.append((cell["lanes"], size))

    benchmark.run_cell = run_cell  # type: ignore[method-assign]
    asyncio.run(benchmark.run_phase(None, None, "main", 3, 200))
    assert len(calls) == 335
    for lanes in (1, 2, 3, 4, 5):
        assert sum(size for lane, size in calls if lane == lanes) == 200
    assert {lane for lane, _ in calls} == {1, 2, 3, 4, 5}


def test_stream_request_malformed_json_is_not_analysis_success() -> None:
    payload = (
        b'data: {"choices":[{"delta":{"content":"token"}}]}\n\n'
        b'data: {"choices":[broken}\n\n'
        b'data: [DONE]\n\n'
    )

    class Fragments(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield payload

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=Fragments())

    async def run() -> dict[str, Any]:
        async with httpx.AsyncClient(
            base_url="http://isolated.test", transport=httpx.MockTransport(handler)
        ) as client:
            return await stream_request(client, CELL, 0, 300, FakeReader())  # pyright: ignore[reportArgumentType]

    record = asyncio.run(run())
    assert record["done"] is True
    assert record["ttft_ms"] is not None
    assert any("malformed" in error for error in record["sse_errors"])
    result = analyze([{**record, "experiment": "stability"}], [])
    assert result["overall"]["stability"]["success_count"] == 0
    assert result["overall"]["stability"]["error_count"] == 1
    assert result["stability_error_taxonomy"] == {"sse_protocol": 1}
