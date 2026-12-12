from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from nim_openai.smoke_job import (
    SmokeJobError,
    SmokeJobManager,
    model_slug,
)

KIMI = "playground/moonshotai/kimi-k3.1-pro"


class FixtureRouter:
    """A loopback router stand-in for smoke-job and dashboard tests."""

    NODES = ("kimi-k3.1-pro-ph01", "kimi-k3.1-pro-hk01")

    def __init__(
        self,
        *,
        settings_enabled: bool = True,
        lanes: int = 3,
        scope: str = "canary",
        disabled_by_guard: bool = False,
        usage: bool = True,
        chunk_delay: float = 0.0,
        tokens: int = 4,
        fail_first: bool = False,
        hang_after_first: bool = False,
        truncate: bool = False,
    ) -> None:
        self.settings_enabled = settings_enabled
        self.lanes = lanes
        self.scope = scope
        self.disabled_by_guard = disabled_by_guard
        self.guard_reason = "fixture guard" if disabled_by_guard else None
        self.usage = usage
        self.chunk_delay = chunk_delay
        self.tokens = tokens
        self.fail_first = fail_first
        self.hang_after_first = hang_after_first
        self.truncate = truncate
        self.lock = threading.Lock()
        self.requests = 0
        self.completed = 0
        self.active = 0
        self.max_active = 0
        self.bodies: list[dict] = []
        self.headers_seen: list[dict[str, str]] = []
        self.race = {
            KIMI: {
                "requests": 0, "attempts": 0, "winners": 0,
                "losers": 0,
                "nodes": {
                    name: {"attempts": 0, "wins": 0} for name in self.NODES
                },
            },
        }
        self.server = None

    @property
    def settings(self) -> dict:
        return {
            "version": 1,
            "persistent": False,
            "models": {
                KIMI: {
                    "enabled": self.settings_enabled,
                    "lanes": self.lanes,
                    "admission": "degraded",
                    "scope": self.scope,
                    "disabled_by_guard": self.disabled_by_guard,
                    "guard_disabled_reason": self.guard_reason,
                    "guard_disabled_at": 1.0 if self.disabled_by_guard else None,
                },
            },
        }

    def metrics(self) -> dict:
        with self.lock:
            state = {
                model: {
                    "requests_total": race["requests"],
                    "attempts_total": race["attempts"],
                    "winner_selected_total": race["winners"],
                    "losers_cancelled_total": race["losers"],
                    "nodes": {
                        name: {
                            "attempts_total": node["attempts"],
                            "wins_total": node["wins"],
                        }
                        for name, node in race["nodes"].items()
                    },
                }
                for model, race in self.race.items()
            }
        return {"routing": {"playground_race": {"models": state}}}

    def contaminate(self, model: str = KIMI) -> None:
        """Simulate one concurrent Playground race request."""
        with self.lock:
            race = self.race[model]
            race["requests"] += 1
            race["attempts"] += self.lanes
            race["winners"] += 1
            node = self.NODES[race["winners"] % len(self.NODES)]
            race["nodes"][node]["attempts"] += self.lanes
            race["nodes"][node]["wins"] += 1

    def _record_race(self, model: str, canary: bool) -> None:
        # Caller holds the lock. Mirrors the router race branch: per-model
        # requests_total only moves for requests actually starting a race.
        race = self.race.get(model)
        if race is None or not self.settings_enabled or self.disabled_by_guard:
            return
        if self.scope != "all" and not canary:
            return
        race["requests"] += 1
        race["attempts"] += self.lanes
        race["winners"] += 1
        node = self.NODES[race["winners"] % len(self.NODES)]
        race["nodes"][node]["attempts"] += self.lanes
        race["nodes"][node]["wins"] += 1

    def start(self) -> str:
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:
                pass

            def _json(self, payload: dict, status: int = 200) -> None:
                body = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/control/playground-race/settings":
                    return self._json(owner.settings)
                if self.path == "/metrics":
                    return self._json(owner.metrics())
                self.send_error(404)

            def do_POST(self) -> None:  # noqa: N802
                if self.path != "/v1/chat/completions":
                    self.send_error(404)
                    return
                length = int(self.headers.get("content-length", "0"))
                body = json.loads(self.rfile.read(length).decode())
                canary = self.headers.get("x-nim-race-canary") == "1"
                include_usage = bool(
                    (body.get("stream_options") or {}).get("include_usage")
                )
                with owner.lock:
                    owner.requests += 1
                    index = owner.requests
                    owner.bodies.append(body)
                    owner.headers_seen.append({key.lower(): value for key, value in self.headers.items()})
                    owner._record_race(str(body.get("model") or ""), canary)
                    owner.active += 1
                    owner.max_active = max(owner.max_active, owner.active)
                try:
                    if owner.fail_first and index == 1:
                        self._json({"error": {"message": "fixture failure"}}, 500)
                        return
                    self.send_response(200)
                    self.send_header("content-type", "text/event-stream")
                    self.send_header("cache-control", "no-cache")
                    self.send_header("connection", "close")
                    self.end_headers()
                    self._event({"choices": [{"index": 0, "delta": {"role": "assistant"}}]})
                    total = 200 if owner.hang_after_first else owner.tokens
                    for token in range(total):
                        if owner.chunk_delay:
                            time.sleep(owner.chunk_delay)
                        self._event({"choices": [{
                            "index": 0,
                            "delta": {"content": f"t{token}"},
                            "finish_reason": None,
                        }]})
                    if owner.truncate:
                        return
                    if owner.usage and include_usage and not owner.hang_after_first:
                        self._event({"choices": [], "usage": {
                            "prompt_tokens": 7,
                            "completion_tokens": owner.tokens,
                            "total_tokens": 7 + owner.tokens,
                        }})
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    with owner.lock:
                        owner.active -= 1
                        owner.completed += 1

            def _event(self, payload: dict) -> None:
                self.wfile.write(
                    b"data: " + json.dumps(payload).encode() + b"\n\n"
                )
                self.wfile.flush()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def stop(self) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()


@pytest.fixture()
def router():
    fixture = FixtureRouter(chunk_delay=0.01)
    fixture.base = fixture.start()
    yield fixture
    fixture.stop()


def manager_for(router: FixtureRouter, tmp_path: Path, **kwargs) -> SmokeJobManager:
    base = getattr(router, "base", None) or (
        f"http://127.0.0.1:{router.server.server_address[1]}"
    )
    return SmokeJobManager(
        runs_dir=tmp_path / "smoke-runs",
        chat_url=f"{base}/v1/chat/completions",
        settings_url=f"{base}/control/playground-race/settings",
        metrics_url=f"{base}/metrics",
        **kwargs,
    )


def test_smoke_job_lifecycle_records_requests_and_race_deltas(
    router, tmp_path,
) -> None:
    manager = manager_for(router, tmp_path)
    started = manager.start(KIMI, "playground")
    assert started["running"] is True
    assert started["job"]["total"] == 20
    manager.wait(30)

    job = manager.snapshot()["job"]
    assert job["status"] == "completed"
    assert job["completed"] == 20
    assert job["succeeded"] == 20
    summary = manager.latest_summary(KIMI)
    assert summary["status"] == "completed"
    assert summary["mode"] == "race"
    assert summary["requests"] == {
        "started": 20, "completed": 20, "succeeded": 20,
        "failed": 0, "cancelled": 0, "target": 20,
    }
    assert summary["completion_tokens"] == 80
    assert summary["usage_samples"] == 20
    assert summary["ttft_ms"]["samples"] == 20
    assert summary["ttft_ms"]["p50"] > 0
    assert summary["duration_ms"]["p95"] > 0
    assert summary["tps"] > 0 and summary["gtps"] > 0
    assert summary["race"]["available"] is True
    assert summary["race"]["attempts"] == 60
    assert summary["race"]["attempts_per_request"] == 3.0
    assert summary["race"]["winner_selected"] == 20
    assert summary["race"]["nodes"]["kimi-k3.1-pro-ph01"]["wins"] == 10
    assert summary["race"]["nodes"]["kimi-k3.1-pro-ph01"]["win_share"] == 0.5
    assert summary["race"]["nodes"]["kimi-k3.1-pro-hk01"]["wins"] == 10

    assert router.requests == 20
    assert router.max_active <= 3
    assert router.max_active >= 2
    assert all(
        body["stream"] is True and body["temperature"] == 0
        and body["max_tokens"] == 32
        and body["stream_options"] == {"include_usage": True}
        for body in router.bodies
    )
    assert all(
        headers.get("x-nim-race-canary") == "1"
        for headers in router.headers_seen
    )
    rows = [
        json.loads(line)
        for line in (tmp_path / "smoke-runs" / model_slug(KIMI)
                     / job["run_id"] / "requests.jsonl").read_text().splitlines()
    ]
    assert len(rows) == 20
    assert all(row["http_status"] == 200 for row in rows)
    assert all(row["status"] == "success" for row in rows)
    assert all(row["saw_done"] or row["saw_finish"] for row in rows)


def test_smoke_job_cancel_marks_cancelled_and_keeps_raw_rows(tmp_path) -> None:
    router = FixtureRouter(hang_after_first=True, chunk_delay=0.02, tokens=200)
    router.start()
    try:
        manager = manager_for(router, tmp_path)
        manager.start(KIMI, "playground")
        deadline = time.time() + 10
        while router.requests < 1 and time.time() < deadline:
            time.sleep(0.01)
        manager.cancel()
        manager.wait(30)
        job = manager.snapshot()["job"]
        assert job["status"] == "cancelled"
        summary = manager.latest_summary(KIMI)
        assert summary["status"] == "cancelled"
        assert summary["requests"]["completed"] < 20
        assert summary["requests"]["cancelled"] >= 1
        assert summary["requests"]["completed"] == (
            summary["requests"]["succeeded"] + summary["requests"]["failed"]
        )
        rows = [
            json.loads(line) for line in (
                tmp_path / "smoke-runs" / model_slug(KIMI) / job["run_id"]
                / "requests.jsonl"
            ).read_text().splitlines()
        ]
        assert any(row["status"] == "cancelled" for row in rows)
        assert len(rows) == summary["requests"]["started"]
        assert all(
            row["status"] != "success" for row in rows
            if row["error_category"] == "cancelled"
        )
    finally:
        router.stop()


def test_smoke_job_failure_is_not_retried_or_reported_as_success(
    router, tmp_path,
) -> None:
    router.fail_first = True
    manager = manager_for(router, tmp_path, total=4, concurrency=2)
    manager.start(KIMI, "playground")
    manager.wait(30)
    summary = manager.latest_summary(KIMI)
    assert summary["requests"]["completed"] == 4
    assert summary["requests"]["succeeded"] == 3
    assert summary["requests"]["failed"] == 1
    assert summary["error_categories"] == {"http_500": 1}
    assert summary["http_status_counts"] == {"200": 3, "500": 1}
    assert router.requests == 4


def test_smoke_job_missing_usage_stays_null(router, tmp_path) -> None:
    router.usage = False
    manager = manager_for(router, tmp_path, total=2, concurrency=2)
    manager.start(KIMI, "playground")
    manager.wait(30)
    summary = manager.latest_summary(KIMI)
    assert summary["requests"]["succeeded"] == 2
    assert summary["completion_tokens"] is None
    assert summary["usage_samples"] == 0
    assert summary["tps"] is None
    assert summary["gtps"] is None


def test_smoke_job_single_route_baseline_when_racing_disabled(
    router, tmp_path,
) -> None:
    router.settings_enabled = False
    manager = manager_for(router, tmp_path, total=2, concurrency=2)
    manager.start(KIMI, "playground")
    manager.wait(30)
    summary = manager.latest_summary(KIMI)
    assert summary["mode"] == "single_route"
    assert summary["baseline_reason"] == "racing disabled"
    assert summary["requests"]["succeeded"] == 2
    assert summary["race"]["available"] is False
    assert summary["race"]["exclusive"] is False
    assert "single-route baseline" in summary["race"]["reason"]
    assert all(
        "x-nim-race-canary" not in headers
        for headers in router.headers_seen
    )


def test_smoke_job_guard_disabled_is_never_overridden(tmp_path) -> None:
    router = FixtureRouter(disabled_by_guard=True, settings_enabled=False)
    router.start()
    try:
        manager = manager_for(router, tmp_path, total=2, concurrency=2)
        manager.start(KIMI, "playground")
        manager.wait(30)
        summary = manager.latest_summary(KIMI)
        assert summary["mode"] == "single_route"
        assert "fixture guard" in summary["baseline_reason"]
        assert summary["race"]["available"] is False
        assert router.settings["models"][KIMI]["enabled"] is False
        assert router.settings["models"][KIMI]["disabled_by_guard"] is True
    finally:
        router.stop()


def test_smoke_job_start_fails_without_settings_source(tmp_path) -> None:
    manager = SmokeJobManager(
        runs_dir=tmp_path / "smoke-runs",
        chat_url="http://127.0.0.1:1/v1/chat/completions",
        settings_url="http://127.0.0.1:1/control/playground-race/settings",
        metrics_url=None,
    )
    with pytest.raises(SmokeJobError) as excinfo:
        manager.start(KIMI, "playground")
    assert excinfo.value.status == 503
    assert manager.snapshot()["job"] is None


def test_smoke_job_rejects_aliases_and_second_start(router, tmp_path) -> None:
    manager = manager_for(router, tmp_path, total=2)
    with pytest.raises(SmokeJobError) as alias:
        manager.start(KIMI + "@node-a", "playground")
    assert alias.value.status == 400
    manager.start(KIMI, "playground")
    try:
        with pytest.raises(SmokeJobError) as conflict:
            manager.start(KIMI, "playground")
        assert conflict.value.status == 409
    finally:
        manager.wait(30)


def test_smoke_job_retains_only_last_runs_per_model(router, tmp_path) -> None:
    manager = manager_for(router, tmp_path, total=2, concurrency=2, keep_runs=2)
    for _ in range(3):
        manager.start(KIMI, "playground")
        manager.wait(30)
    runs = manager.list_runs(KIMI)
    assert len(runs) == 2
    directory = tmp_path / "smoke-runs" / model_slug(KIMI)
    assert len([path for path in directory.iterdir() if path.is_dir()]) == 2
    payload = manager.download_payload(KIMI, runs[0]["run_id"])
    assert payload is not None
    assert len(payload["requests"]) == 2
    assert manager.download_payload(KIMI, "../../etc") is None


def test_smoke_job_resolver_rejects_path_traversal(tmp_path) -> None:
    manager = SmokeJobManager(
        runs_dir=tmp_path / "smoke-runs", chat_url="http://127.0.0.1:1",
    )
    assert manager.run_directory(KIMI, "../../etc") is None
    assert manager.download_payload(KIMI, "../../etc") is None


def test_smoke_job_http_error_reads_message(router, tmp_path) -> None:
    """An upstream JSON error body becomes a category, not a success."""
    router.fail_first = True
    manager = manager_for(router, tmp_path, total=1, concurrency=1)
    manager.start(KIMI, "playground")
    manager.wait(30)
    rows = [
        json.loads(line) for line in (
            tmp_path / "smoke-runs" / model_slug(KIMI)
            / manager.snapshot()["job"]["run_id"] / "requests.jsonl"
        ).read_text().splitlines()
    ]
    assert rows[0]["status"] == "failed"
    assert rows[0]["error_category"] == "http_500"
    assert "fixture failure" in rows[0]["error_message"]


def test_smoke_job_truncated_stream_is_not_a_success(tmp_path) -> None:
    router = FixtureRouter(truncate=True, chunk_delay=0.0)
    router.start()
    try:
        manager = manager_for(router, tmp_path, total=1, concurrency=1)
        manager.start(KIMI, "playground")
        manager.wait(30)
        summary = manager.latest_summary(KIMI)
        assert summary["requests"]["succeeded"] == 0
        assert summary["requests"]["failed"] == 1
        assert summary["error_categories"] == {"stream_truncated": 1}
    finally:
        router.stop()


def test_smoke_job_internal_request_error_is_recorded(router, tmp_path) -> None:
    manager = manager_for(router, tmp_path, total=1, concurrency=1)

    def boom(index):
        raise RuntimeError("fixture worker bug")

    manager._request = boom
    manager.start(KIMI, "playground")
    manager.wait(30)
    summary = manager.latest_summary(KIMI)
    assert summary["requests"]["failed"] == 1
    assert summary["requests"]["succeeded"] == 0
    assert summary["error_categories"] == {"internal_error": 1}


@pytest.mark.parametrize("scope", ["canary", "all"])
def test_smoke_job_uses_canary_header_and_exclusive_attribution(
    tmp_path, scope,
) -> None:
    router = FixtureRouter(scope=scope, chunk_delay=0.0)
    router.start()
    try:
        manager = manager_for(router, tmp_path, total=2, concurrency=2)
        manager.start(KIMI, "playground")
        manager.wait(30)
        summary = manager.latest_summary(KIMI)
        assert summary["mode"] == "race"
        assert summary["race"]["settings"]["scope"] == scope
        assert all(
            headers.get("x-nim-race-canary") == "1"
            for headers in router.headers_seen
        )
        assert summary["race"]["available"] is True
        assert summary["race"]["exclusive"] is True
        assert summary["race"]["requests_delta"] == 2
        assert summary["race"]["winner_delta"] == 2
        assert summary["race"]["attempts"] == 6
        assert summary["race"]["attempts_per_request"] == 3.0
    finally:
        router.stop()


def test_smoke_job_marks_race_unavailable_under_concurrent_traffic(
    tmp_path,
) -> None:
    router = FixtureRouter(chunk_delay=0.02, tokens=10)
    router.start()
    try:
        manager = manager_for(router, tmp_path, total=4, concurrency=1)
        manager.start(KIMI, "playground")
        deadline = time.time() + 10
        while router.requests < 1 and time.time() < deadline:
            time.sleep(0.01)
        router.contaminate(KIMI)
        manager.wait(30)
        summary = manager.latest_summary(KIMI)
        assert summary["requests"]["succeeded"] == 4
        assert summary["race"]["available"] is False
        assert summary["race"]["exclusive"] is False
        assert summary["race"]["requests_delta"] == 5
        assert "concurrent Playground traffic" in summary["race"]["reason"]
        # Core request statistics remain usable even without attribution.
        assert summary["ttft_ms"]["samples"] == 4
        assert summary["completion_tokens"] == 40
    finally:
        router.stop()


def test_smoke_job_detects_settings_change_during_run(tmp_path) -> None:
    router = FixtureRouter(chunk_delay=0.02, tokens=10)
    router.start()
    try:
        manager = manager_for(router, tmp_path, total=2, concurrency=1)
        manager.start(KIMI, "playground")
        deadline = time.time() + 10
        while router.requests < 1 and time.time() < deadline:
            time.sleep(0.01)
        router.lanes = 4
        manager.wait(30)
        summary = manager.latest_summary(KIMI)
        assert summary["race"]["available"] is False
        assert summary["race"]["settings_changed"] is True
        assert summary["race"]["reason"] == "race settings changed during run"
    finally:
        router.stop()


def test_smoke_job_short_generation_gtps_uses_real_interval(tmp_path) -> None:
    router = FixtureRouter(chunk_delay=0.002, tokens=32)
    router.start()
    try:
        manager = manager_for(router, tmp_path, total=1, concurrency=1)
        manager.start(KIMI, "playground")
        manager.wait(30)
        summary = manager.latest_summary(KIMI)
        assert summary["completion_tokens"] == 32
        assert summary["gtps_samples"] == 1
        # The old one-second floor reported ~32 tok/s here. The actual
        # generation interval is tens of milliseconds.
        assert summary["gtps"] > 100
        assert summary["gtps"] >= summary["tps"]
    finally:
        router.stop()


def test_smoke_job_metadata_under_configured_state_dir(router, tmp_path) -> None:
    manager = manager_for(router, tmp_path, total=1, concurrency=1)
    manager.start(KIMI, "playground")
    manager.wait(30)
    run_dir = tmp_path / "smoke-runs" / model_slug(KIMI)
    run_id = manager.snapshot()["job"]["run_id"]
    for name in ("run.json", "requests.jsonl", "summary.json"):
        assert (run_dir / run_id / name).is_file()
    meta = json.loads((run_dir / run_id / "run.json").read_text())
    assert meta["race_settings"]["lanes"] == 3
    assert meta["profile"]["client_retries"] == 0
