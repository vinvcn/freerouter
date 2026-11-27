from __future__ import annotations

import asyncio
import json
import re
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
import pytest

from ttft_monitor.monitor import ContinuousMonitor, select_best_nodes
from ttft_monitor.dashboard import (
    PAGE,
    best_nodes,
    node_detail,
    merged_monitor_state,
    serve_monitor_dashboard,
    without_tokens,
)


class FakeMonitor:
    def __init__(self, lab: Path) -> None:
        self.lab = lab
        self.actions: list[str] = []
        self.live = {
            "service": "continuous-ttft-monitor",
            "status": "running",
            "running": True,
            "paused": False,
            "cycle_id": "live-cycle",
            "cycle_start_ts": 1700000000,
            "cycle_end_ts": 1700001800,
            "planned_node_count": 36,
            "cycle_counts": {
                "pending": 31, "running": 1, "success": 3, "failed": 1,
            },
            "nodes": [{"name": "node-01", "ttft_s": 999}],
            "workers": [{
                "worker": 1, "node": "node-02", "phase": "stream",
                "status": "probing", "started_ts": time.time() - 12,
                "reserve": True,
                "nebula": {
                    "status": "ok", "reason": "Nebula 回调为 0",
                    "chunk": "chunks/known.js", "checked_ts": time.time(),
                    "verified_ts": time.time(), "installed": True,
                    "paused": True, "requests": 6, "callbacks": 0,
                },
            }],
            "events": [{
                "ts": 1700000100, "kind": "worker_start", "worker": 1,
                "reason": "overdue planned slot",
            }],
            "last_error": None,
            "updated_ts": time.time(),
        }

    def state(self) -> dict:
        return self.live

    def pause(self) -> None:
        self.actions.append("pause")
        self.live["paused"] = True

    def resume(self) -> None:
        self.actions.append("resume")
        self.live["paused"] = False

    def request_stop(self) -> None:
        self.actions.append("stop")
        self.live["running"] = False
        self.live["status"] = "stopped"


@pytest.fixture
def monitor(tmp_path: Path) -> FakeMonitor:
    lab = tmp_path / "continuous"
    results = lab / "results" / "2026-11"
    results.mkdir(parents=True)
    nodes = [{
        "name": f"node-{index:02d}", "region": f"region-{index}",
        "region_zh": f"地区{index}",
    } for index in range(1, 37)]
    (lab / "nodes.json").write_text(json.dumps(nodes), encoding="utf-8")
    (lab / "state.json").write_text(json.dumps({
        "status": "idle", "running": False, "cycle_id": "stale-cycle",
        "workers": [], "events": [], "nodes": [{"name": "node-01", "ttft_s": 999}],
    }), encoding="utf-8")
    now = time.time()
    records = [{
        "kind": "measure", "node": "node-01", "attempt_id": "older-success",
        "started_ts": now - 120, "ended_ts": now - 115, "success": True,
        "ttft_ms": 1000, "generation_tps": 20, "end_to_end_tps": 10,
        "completion_tokens": 100, "generation_ms": 5000,
    }, {
        "kind": "measure", "node": "node-01", "attempt_id": "newer-success",
        "started_ts": now - 90, "ended_ts": now - 86, "success": True,
        "ttft_ms": 3000, "generation_tps": 40, "end_to_end_tps": 20,
        "completion_tokens": 160, "generation_ms": 4000, "worker": 2,
        "access_token": "must-never-leave-the-raw-store",
        "nested": {"token": "also-secret", "completion_tokens": 160},
    }, {
        "kind": "measure", "node": "node-01", "attempt_id": "latest-failure",
        "started_ts": now - 40, "ended_ts": now - 30, "success": False,
        "worker": 1, "elapsed_s": 10, "error_phase": "stream",
        "error_type": "timeout", "error_code": "deadline_exceeded",
        "exception_type": "TimeoutError", "request_sent": True,
        "error": "upstream <timed> out", "ttft_ms": 4000,
        "recovery_count": 1, "recovery_ms": 2500,
        "first_failure": {"code": "captcha_unavailable", "phase": "mint"},
        "final_error": {"code": "deadline_exceeded", "phase": "stream"},
        "recoveries": [{"type": "browser_tab_renew", "status": "completed", "elapsed_s": 2.5}],
    }, {
        "kind": "warmup", "node": "node-01", "attempt_id": "not-a-measure",
        "started_ts": now - 10, "success": True, "ttft_ms": 1,
    }, {
        "kind": "measure", "node": "node-02", "attempt_id": "second-node",
        "started_ts": now - 100, "success": True, "ttft_ms": 2000,
        "generation_tps": 10, "end_to_end_tps": 5, "completion_tokens": 80,
    }]
    (results / "2026-11-23.jsonl").write_text(
        "not-json\n" + "".join(
            json.dumps(record, ensure_ascii=False) + "\n" for record in records
        ),
        encoding="utf-8",
    )
    return FakeMonitor(lab)


def test_http_resume_wakes_paused_event_loop(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text("[]")
    monitor = ContinuousMonitor(tmp_path)
    monitor.pause()
    loop = asyncio.new_event_loop()
    runtime: dict[str, object] = {
        "ready": threading.Event(),
        "waiting": threading.Event(),
        "resumed": threading.Event(),
    }

    async def wait_for_resume() -> None:
        runtime["waiting"].set()
        await monitor.pause_event.wait()
        runtime["resumed"].set()

    def run_loop() -> None:
        asyncio.set_event_loop(loop)
        server = serve_monitor_dashboard(monitor, port=0, loop=loop)
        runtime["port"] = server.server_address[1]
        runtime["ready"].set()
        try:
            loop.run_until_complete(wait_for_resume())
        finally:
            server.shutdown()
            server.server_close()
            loop.close()

    thread = threading.Thread(target=run_loop)
    thread.start()
    try:
        assert runtime["ready"].wait(5)
        assert runtime["waiting"].wait(5)
        status, state = get_json(runtime["port"], "/api/state")
        assert status == 200
        assert state["paused"] is True
        request = urllib.request.Request(
            f"http://127.0.0.1:{runtime['port']}/api/resume",
            method="POST", data=b"",
        )
        with urllib.request.urlopen(request) as response:
            assert response.status == 200
        assert runtime["resumed"].wait(1), "HTTP resume did not wake the event loop"
    finally:
        if not runtime["resumed"].is_set():
            loop.call_soon_threadsafe(monitor.resume)
        thread.join(5)
        assert not thread.is_alive()


def get_json(port: int, path: str) -> tuple[int, dict]:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}") as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        return exc.code, json.load(exc)


def test_state_has_36_raw_backed_nodes_and_live_controller_fields(
    monitor: FakeMonitor,
) -> None:
    server = serve_monitor_dashboard(monitor, port=0)
    port = server.server_address[1]
    try:
        status, state = get_json(port, "/api/state")
        assert status == 200
        assert len(state["nodes"]) == 36
        assert state["cycle_id"] == "live-cycle"
        assert state["status"] == "running"
        assert state["cycle_counts"]["pending"] == 31
        assert state["events"][0]["reason"] == "overdue planned slot"
        assert state["workers"][0]["node"] == "node-02"
        assert state["workers"][0]["status"] == "probing"
        assert state["workers"][0]["nebula"]["status"] == "ok"
        assert state["workers"][0]["nebula"]["callbacks"] == 0
        first = next(row for row in state["nodes"] if row["name"] == "node-01")
        assert first["ttft_s"] == 3
        assert first["generation_tps"] == 40
        assert first["end_to_end_tps"] == 20
        assert first["completion_tokens"] == 160
        assert first["latest_error_type"] == "deadline_exceeded"
        assert first["latest_error_code"] == "deadline_exceeded"
        assert first["hour_attempts"] == 3
        assert first["hour_success_rate"] == pytest.approx(2 / 3)
        assert state["nodes"][-1]["ttft_s"] is None
    finally:
        server.shutdown()
        server.server_close()


def test_paused_worker_is_not_reported_as_probing(monitor: FakeMonitor) -> None:
    monitor.live["paused"] = True
    state = merged_monitor_state(monitor)
    assert state["paused"] is True
    assert state["workers"][0]["status"] == "paused"
    assert state["workers"][0]["nebula"]["status"] == "ok"


def test_node_detail_has_window_metrics_buckets_and_last_attempts(
    monitor: FakeMonitor,
) -> None:
    query = urllib.parse.urlencode({
        "name": "node-01", "hours": 1, "tps": "generation",
    })
    detail = node_detail(monitor, query)
    assert detail["node"]["name"] == "node-01"
    assert detail["hours"] == 1
    assert detail["bucket_seconds"] == 300
    assert len(detail["buckets"]) == 12
    assert detail["tps"] == "generation"
    assert detail["metrics"]["requests"] == 3
    assert detail["metrics"]["successes"] == 2
    assert detail["metrics"]["ttft_avg_s"] == pytest.approx(8 / 3)
    assert detail["metrics"]["ttft_p90_s"] == pytest.approx(3.8)
    assert detail["metrics"]["tps_avg"] == 30
    assert detail["metrics"]["tps_p90"] == pytest.approx(38)
    used = [bucket for bucket in detail["buckets"] if bucket["requests"]]
    assert sum(bucket["requests"] for bucket in used) == 3
    assert sum(bucket["successes"] for bucket in used) == 2
    assert any(bucket["requests"] == 0 for bucket in detail["buckets"])
    assert [attempt["attempt_id"] for attempt in detail["attempts"]] == [
        "latest-failure", "newer-success", "older-success",
    ]
    assert len(detail["errors"]) == 1
    error = detail["errors"][0]
    assert error["error_phase"] == "stream"
    assert error["error_type"] == "timeout"
    assert error["error_code"] == "deadline_exceeded"
    assert error["exception_type"] == "TimeoutError"
    assert error["request_sent"] is True
    assert error["first_failure"]["code"] == "captcha_unavailable"
    assert error["final_error"]["code"] == "deadline_exceeded"
    assert error["recoveries"][0]["type"] == "browser_tab_renew"
    assert error["recovery_count"] == 1
    assert error["recovery_ms"] == 2500
    assert error["worker"] == 1
    assert error["wait_s"] == 10
    assert detail["attempts"][1]["wait_s"] == 4
    serialized = json.dumps(detail).lower()
    assert '"token"' not in serialized
    assert "access_token" not in serialized
    assert "must-never-leave-the-raw-store" not in serialized


@pytest.mark.parametrize("hours,bucket_seconds,count", [
    (1, 300, 12), (2, 300, 24), (6, 600, 36), (12, 1200, 36),
])
def test_all_detail_windows_use_expected_buckets(
    monitor: FakeMonitor, hours: int, bucket_seconds: int, count: int,
) -> None:
    query = urllib.parse.urlencode({
        "name": "node-01", "hours": hours, "tps": "end_to_end",
    })
    detail = node_detail(monitor, query)
    assert detail["bucket_seconds"] == bucket_seconds
    assert len(detail["buckets"]) == count
    assert detail["metrics"]["tps_avg"] == 15
    assert detail["metrics"]["tps_p90"] == pytest.approx(19)


@pytest.mark.parametrize("query", [
    "name=unknown&hours=1&tps=generation",
    "name=node-01&hours=3&tps=generation",
    "name=node-01&hours=1&tps=other",
    "name=node-01&hours=&tps=generation",
    "name=node-01&tps=generation",
    "name=node-01&hours=1&hours=2&tps=generation",
])
def test_invalid_detail_parameters_return_400(
    monitor: FakeMonitor, query: str,
) -> None:
    server = serve_monitor_dashboard(monitor, port=0)
    port = server.server_address[1]
    try:
        status, body = get_json(port, "/api/node?" + query)
        assert status == 400
        assert body["error"]
    finally:
        server.shutdown()
        server.server_close()


def test_best_nodes_applies_quality_gates_and_stable_order() -> None:
    now = 1_800_000_000.0
    names = ["fast", "reliable", "few", "stale", "failed", "low", "empty"]
    nodes = [{"name": name, "region": name, "region_zh": name} for name in names]
    records = []

    def successes(name: str, values: list[float], *, tps: float = 20, age: float = 60) -> None:
        for index, ttft in enumerate(values):
            started = now - age - index * 100
            records.append({
                "kind": "measure", "node": name, "success": True,
                "started_ts": started, "ended_ts": started + 50,
                "ttft_ms": ttft * 1000, "generation_tps": tps,
                "end_to_end_tps": tps / 40, "completion_tokens": 60,
            })

    successes("fast", [10, 20, 89], age=80)
    successes("reliable", [25, 35, 45], tps=30, age=50)
    successes("few", [5, 6])
    successes("stale", [5, 6, 7], age=3700)
    successes("failed", [5, 6, 7])
    records.append({
        "kind": "measure", "node": "failed", "success": False,
        "started_ts": now - 10, "ended_ts": now - 5, "error_code": "deadline_exceeded",
    })
    successes("low", [1, 2, 3])
    records.append({
        "kind": "measure", "node": "low", "success": False,
        "started_ts": now - 200, "ended_ts": now - 190, "error_code": "timeout",
    })
    records.append({
        "kind": "measure", "node": "reliable", "success": False,
        "started_ts": now - 10, "ended_ts": now - 5, "error_code": "cancelled",
    })
    records.append({
        "kind": "measure", "node": "reliable", "success": False,
        "started_ts": now - 9, "ended_ts": now - 4, "error_code": "interrupted",
    })
    records.append({
        "kind": "measure", "node": "reliable", "success": True,
        "started_ts": now - 20, "ended_ts": now - 15,
        "ttft_ms": 20000, "generation_tps": 30, "end_to_end_tps": 0.75,
    })
    result = select_best_nodes(records, nodes, count=3, now=now)
    assert [row["name"] for row in result["nodes"]] == ["reliable", "fast"]
    assert result["count"] == 2
    assert result["requested_count"] == 3
    assert result["nodes"][0]["rank"] == 1
    assert result["nodes"][0]["recent"]["attempts"] == 4
    assert result["nodes"][0]["recent"]["successes"] == 4
    assert result["nodes"][0]["recent"]["ttft_median_s"] == 30
    assert result["nodes"][0]["recent"]["ttft_p90_s"] == pytest.approx(42)
    assert result["nodes"][0]["recent"]["generation_tps_median"] == 30
    assert result["nodes"][0]["latest_success"]["ttft_s"] == 20
    assert result["selection"]["read_only"] is True
    assert result["selection"]["profile"] == "interactive"
    assert result["selection"]["statistics_source"] == "rolling_window"
    assert result["primary"] == "reliable"
    assert result["backups"] == ["fast"]
    assert result["watchlist"] == []
    assert {row["name"]: row["exclusion_reason"] for row in result["excluded"]} == {
        "empty": "insufficient_samples", "failed": "latest_attempt_failed",
        "few": "insufficient_samples", "low": "low_success_rate",
        "stale": "stale_success",
    }


def _profile_fixture() -> tuple[float, list[dict], list[dict], list[dict]]:
    now = 1_800_000_000.0
    names = [
        "balanced", "fast-tail", "turbo", "recovering", "interrupted", "incomplete",
    ]
    nodes = [{"name": name} for name in names]
    records = []

    def successes(name: str, values: list[float], *, tps: float) -> None:
        for index, ttft in enumerate(values):
            started = now - (8 - index) * 1800 + 100
            records.append({
                "kind": "measure", "node": name, "success": True,
                "cycle_id": f"cycle-{index}", "started_ts": started,
                "ended_ts": started + 50, "ttft_ms": ttft * 1000,
                "generation_tps": tps, "end_to_end_tps": tps / 40,
            })

    successes("balanced", [30] * 4, tps=30)
    successes("fast-tail", [10, 10, 90, 90], tps=25)
    successes("turbo", [40] * 4, tps=60)
    successes("recovering", [40] * 8, tps=40)
    successes("interrupted", [20] * 7, tps=40)
    successes("incomplete", [1] * 8, tps=99)
    # Two failures fall outside the recent six cycles; one remains inside them.
    for record in records:
        if record["node"] == "recovering" and record["cycle_id"] in {
            "cycle-0", "cycle-1", "cycle-3",
        }:
            record.update({
                "success": False, "ttft_ms": None, "generation_tps": None,
                "end_to_end_tps": None, "error_code": "upstream_timeout",
            })
    records.append({
        "kind": "measure", "node": "interrupted", "success": False,
        "cycle_id": "cycle-3", "started_ts": now - 10,
        "ended_ts": now - 5, "error_code": "upstream_timeout",
    })
    # Missing latest-success metrics must not manufacture a TPS rank.
    records.append({
        "kind": "measure", "node": "incomplete", "success": True,
        "cycle_id": "running", "started_ts": now - 20, "ended_ts": now - 15,
        "ttft_ms": 1000, "generation_tps": None, "end_to_end_tps": None,
    })
    cycles = []
    for index in range(8):
        cycle_id = f"cycle-{index}"
        started = now - (8 - index) * 1800
        cycles.append({
            "cycle_id": cycle_id, "cycle_start_ts": started,
            "completed_ts": started + 1800,
            # Slots deliberately claim every raw failure succeeded; they are not authority.
            "slots": [{"name": name, "status": "success"} for name in names],
        })
    # The running cycle is faster than every completed sample and must be ignored
    # by cycle statistics, while remaining a valid latest/freshness attempt.
    records.append({
        "kind": "measure", "node": "recovering", "success": True,
        "cycle_id": "running", "started_ts": now - 20, "ended_ts": now - 15,
        "ttft_ms": 1000, "generation_tps": 40, "end_to_end_tps": 1,
    })
    cycles.append({
        "cycle_id": "running", "completed_ts": None,
        "slots": [{"name": "recovering", "status": "failed"}],
    })
    return now, nodes, records, cycles


def test_best_profiles_completed_cycle_window_and_fallback() -> None:
    now, nodes, records, all_cycles = _profile_fixture()
    for name in ("balanced", "fast-tail", "turbo"):
        for index in range(4, 8):
            started = now - (8 - index) * 1800 + 100
            records.append({
                "kind": "measure", "node": name, "success": True,
                "cycle_id": f"cycle-{index}", "started_ts": started,
                "ended_ts": started + 50,
                "ttft_ms": 30000 if name == "balanced" else 40000,
                "generation_tps": 60 if name == "turbo" else 30,
                "end_to_end_tps": 1.5 if name == "turbo" else 0.75,
            })
    cycles = all_cycles[:-1]
    interactive = select_best_nodes(
        records, nodes, count=3, now=now, completed_cycles=cycles,
    )
    assert [row["name"] for row in interactive["nodes"]] == [
        "balanced", "turbo", "fast-tail",
    ]
    assert interactive["primary"] == "balanced"
    assert interactive["backups"] == ["turbo", "fast-tail"]
    assert [row["name"] for row in interactive["watchlist"]] == ["recovering"]
    assert interactive["watchlist"][0]["excluded"] is False
    recovering = interactive["watchlist"][0]
    assert recovering["recent"]["completed_cycles"] == 6
    assert recovering["recent"]["cycle_attempts"] == 6
    assert recovering["recent"]["cycle_successes"] == 5
    assert recovering["recent"]["cycle_success_rate"] == pytest.approx(5 / 6)
    assert recovering["recent"]["success_rate"] == pytest.approx(6 / 7)
    assert recovering["confidence"] == "high"
    balanced = next(row for row in interactive["nodes"] if row["name"] == "balanced")
    assert balanced["confidence"] == "high"
    assert balanced["recent"]["cycle_attempts"] == 6
    assert balanced["recent"]["cycle_successes"] == 6
    assert balanced["recent"]["coverage_seconds"] >= 3 * 3600
    interrupted = next(row for row in interactive["excluded"] if row["name"] == "interrupted")
    assert interrupted["exclusion_reason"] == "latest_attempt_failed"
    incomplete = next(row for row in interactive["excluded"] if row["name"] == "incomplete")
    assert incomplete["exclusion_reason"] == "no_complete_success"

    throughput = select_best_nodes(
        records, nodes, count=5, now=now, profile="throughput",
        completed_cycles=cycles,
    )
    assert [row["name"] for row in throughput["nodes"]] == [
        "turbo", "balanced", "fast-tail", "recovering",
    ]
    reliability = select_best_nodes(
        records, nodes, count=5, now=now, profile="reliability",
        completed_cycles=cycles,
    )
    assert reliability["nodes"][0]["name"] == "balanced"
    assert reliability["selection"]["sort"][:3] == [
        "cycle_success_rate_desc", "success_rate_desc", "ttft_p90_asc",
    ]

    fallback = select_best_nodes(records, nodes, count=1, now=now)
    assert fallback["selection"]["statistics_source"] == "rolling_window"
    assert fallback["nodes"][0]["recent"]["cycle_success_rate"] is None
    with pytest.raises(ValueError, match="profile"):
        select_best_nodes(records, nodes, count=1, now=now, profile="fastest")


def test_best_cycle_statistics_ignore_current_cycle_and_slot_status() -> None:
    now, nodes, records, cycles = _profile_fixture()
    current = cycles[-1]
    result = select_best_nodes(
        records, nodes, count=5, now=now, completed_cycles=cycles,
    )
    assert result["selection"]["recent_completed_cycles"] == 6
    assert result["selection"]["available_completed_cycles"] == 8
    recovering = next(row for row in result["nodes"] if row["name"] == "recovering")
    assert recovering["recent"]["completed_cycles"] == 6
    assert recovering["recent"]["cycle_attempts"] == 6
    assert recovering["recent"]["cycle_successes"] == 5
    assert recovering["recent"]["cycle_success_rate"] == pytest.approx(5 / 6)
    assert recovering["recent"]["success_rate"] == pytest.approx(6 / 7)
    assert recovering["confidence"] == "high"
    assert recovering["latest_success"]["cycle_id"] == "running"
    assert recovering["recent"]["statistics_source"] == "completed_cycles"
    assert recovering["recent"]["coverage_seconds"] >= 3 * 3600
    assert current["completed_ts"] is None
    interrupted = next(row for row in result["excluded"] if row["name"] == "interrupted")
    assert interrupted["recent"]["cycle_attempts"] == 6
    assert interrupted["recent"]["cycle_successes"] == 5
    assert interrupted["recent"]["cycle_success_rate"] == pytest.approx(5 / 6)


def test_best_api_and_parameter_validation(monitor: FakeMonitor) -> None:
    assert best_nodes(monitor, "count=2")["selection"]["profile"] == "interactive"
    for query in (
        "count=not-a-number", "count=1&profile=fastest", "count=1&profile=",
        "count=1&profile=interactive&profile=throughput",
    ):
        with pytest.raises(ValueError):
            best_nodes(monitor, query)
    server = serve_monitor_dashboard(monitor, port=0)
    port = server.server_address[1]
    try:
        status, body = get_json(port, "/api/best?count=5")
        assert status == 200
        assert body["requested_count"] == 5
        assert body["count"] == len(body["nodes"]) == 0
        assert body["selection"]["minimum_samples"] == 3
        assert "must-never-leave-the-raw-store" not in json.dumps(body)
        for profile in ("interactive", "throughput", "reliability"):
            status, profile_body = get_json(port, f"/api/best?count=1&profile={profile}")
            assert status == 200
            assert profile_body["selection"]["profile"] == profile
            assert profile_body["primary"] is None
            assert profile_body["excluded"]
        for query in (
            "", "count=", "count=0", "count=37", "count=abc", "count=1&count=2",
            "count=1&profile=fastest", "count=1&profile=",
            "count=1&profile=interactive&profile=throughput",
        ):
            status, error = get_json(port, "/api/best" + ("?" + query if query else ""))
            assert status == 400
            assert error["error"]
    finally:
        server.shutdown()
        server.server_close()


def test_export_is_time_sorted_and_recursively_removes_token_fields(
    monitor: FakeMonitor,
) -> None:
    server = serve_monitor_dashboard(monitor, port=0)
    port = server.server_address[1]
    try:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/api/export.jsonl",
        ) as response:
            assert response.headers["Content-Type"].startswith("application/x-ndjson")
            assert response.headers["Cache-Control"] == "no-store"
            assert response.headers["X-Content-Type-Options"] == "nosniff"
            lines = response.read().decode().splitlines()
        records = [json.loads(line) for line in lines]
        assert len(records) == 5
        assert [record["started_ts"] for record in records] == sorted(
            record["started_ts"] for record in records
        )
        exported = "\n".join(lines)
        assert "must-never-leave-the-raw-store" not in exported
        assert "also-secret" not in exported
        assert "access_token" not in exported
        success = next(
            record for record in records if record["attempt_id"] == "newer-success"
        )
        assert success["completion_tokens"] == 160
        assert success["nested"] == {"completion_tokens": 160}
    finally:
        server.shutdown()
        server.server_close()


def test_only_three_control_endpoints_call_monitor_methods(
    monitor: FakeMonitor,
) -> None:
    server = serve_monitor_dashboard(monitor, port=0)
    port = server.server_address[1]
    try:
        for action in ("pause", "resume", "stop"):
            request = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/{action}", method="POST", data=b"",
            )
            with urllib.request.urlopen(request) as response:
                assert response.status == 200
                assert json.load(response)["action"] == action
        assert monitor.actions == ["pause", "resume", "stop"]
        status, _ = get_json(port, "/api/node?name=node-01&hours=1&tps=generation")
        assert status == 200
        for path in ("/api/nope", "/api/stop?force=1"):
            request = urllib.request.Request(
                f"http://127.0.0.1:{port}{path}", method="POST", data=b"",
            )
            with pytest.raises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(request)
            assert caught.value.code == 404
        assert monitor.actions == ["pause", "resume", "stop"]
    finally:
        server.shutdown()
        server.server_close()


def test_html_exposes_dense_chinese_ui_sort_hooks_and_accessible_details(
    monitor: FakeMonitor,
) -> None:
    server = serve_monitor_dashboard(monitor, port=0)
    port = server.server_address[1]
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/") as response:
            html = response.read().decode()
            assert response.headers["Cache-Control"] == "no-store"
            assert response.headers["X-Content-Type-Options"] == "nosniff"
    finally:
        server.shutdown()
        server.server_close()
    assert html == PAGE
    for hook in (
        'id="node-sort"', 'value="ttft"', 'value="generation_tps"',
        'value="end_to_end_tps"', 'value="latest"', 'value="error_rate"',
        'id="count-success"', 'id="count-failed"', 'id="count-running"',
        'id="count-pending"', 'id="lane-details"', 'aria-expanded',
        "[1,2,6,12]", "setInterval(refresh,2000)", "buildChart('ttft'",
        "buildChart('tps'", "最近 20 次尝试", "最近 20 个错误",
        "成功 / 总请求", "空白不是零", "36 节点持续采样",
        'id="best-count"', 'id="best-refresh"', "/api/best", "最优线路候选",
        'id="best-profile"', 'value="throughput"', 'value="reliability"',
        "watchlist", "exclusion_reason_zh",
    ):
        assert hook in html
    assert "aria-label" in html
    assert "最近成功" in html
    assert "eval(" not in html
    assert "<script src=" not in html
    assert "new Function" not in html
    script = re.search(r"<script>(.*)</script>", html, re.S)
    assert script
    result = subprocess.run(
        ["node", "--check", "-"], input=script.group(1), text=True,
        capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stderr


def test_missing_ttft_is_not_displayed_as_zero(monitor: FakeMonitor) -> None:
    success = next(
        record for record in read_records(monitor.lab)
        if record.get("attempt_id") == "newer-success"
    )
    success["ttft_ms"] = None
    write_records(monitor.lab, [
        record for record in read_records(monitor.lab)
        if record.get("attempt_id") != "newer-success"
    ] + [success])
    detail = node_detail(
        monitor, "name=node-01&hours=1&tps=generation",
    )
    assert detail["node"]["ttft_s"] is None


def read_records(lab: Path) -> list[dict]:
    return [
        json.loads(line)
        for path in (lab / "results").glob("*/*.jsonl")
        for line in path.read_text().splitlines()
        if line.startswith("{")
    ]


def write_records(lab: Path, records: list[dict]) -> None:
    for path in (lab / "results").glob("*/*.jsonl"):
        path.write_text("".join(json.dumps(record) + "\n" for record in records))


def test_controls_return_409_when_monitor_is_not_running(
    monitor: FakeMonitor,
) -> None:
    monitor.live["running"] = False
    server = serve_monitor_dashboard(monitor, port=0)
    port = server.server_address[1]
    try:
        request = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/pause", method="POST", data=b"",
        )
        with pytest.raises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request)
        assert caught.value.code == 409
        assert monitor.actions == []
    finally:
        server.shutdown()
        server.server_close()


def test_token_scrubber_preserves_usage_counts_but_not_credentials() -> None:
    value = {
        "token": "secret", "tokens": ["secret"], "prompt_tokens": 12,
        "completion_tokens": 34, "max_tokens": 150,
        "nested": [{"hcaptcha-token": "secret", "safe": "ok"}],
    }
    assert without_tokens(value) == {
        "completion_tokens": 34, "max_tokens": 150,
        "nested": [{"safe": "ok"}],
    }
