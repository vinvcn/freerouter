from __future__ import annotations

import importlib.util
import json
import pathlib
import threading
import time
import urllib.error
import urllib.request

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "nim_dashboard.py"


def load_dashboard():
    spec = importlib.util.spec_from_file_location("nim_dashboard_test", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def seed_instance(mod, tmp_path: pathlib.Path, name: str, env_text: str) -> None:
    inst_dir = tmp_path / "instances" / name
    inst_dir.mkdir(parents=True)
    (inst_dir / "env").write_text(env_text, encoding="utf-8")


def fake_entry(name: str = "alpha", *, up: bool = True) -> dict:
    now = time.time()
    return {
        "config": {
            "name": name,
            "dir": name,
            "port": "8000",
            "proxy": "http://127.0.0.1:17897",
            "node": "PH-01",
            "label": f"{name} | PH01 | port 8000",
        },
        "metrics": {
            "ok": True,
            "uptime_s": 120.5,
            "active_streams": 1,
            "requests_total": 7,
            "errors_total": 1,
            "prompt_tokens_total": 100,
            "completion_tokens_total": 50,
            "last_error": "boom",
            "last_error_age_s": 3.0,
            "windows": {
                "tps_1s": 2.0,
                "tps_10s": 2.5,
                "tps_60s": 2.4,
                "req_10s": 3,
                "err_10s": 1,
                "ptok_10s": 40,
                "dur_avg_10s": 1.25,
                "tps_60s_rtok": 0.5,
            },
        },
        "health": {
            "ok": True,
            "backend": "playground",
            "model": "moonshotai/kimi-k3.1-pro",
            "target_id": "T1",
            "widget_id": "W1",
            "proxy": "http://127.0.0.1:17897",
            "page": {"url": "https://build.nvidia.com/x/playground", "hcaptcha": "object", "widget": True},
        },
        "history": [[now, 2.0, 2.5, 2.4, 1], [now + 1, 3.0, 2.6, 2.4, 0]],
        "up": up,
        "error": None,
        "updated": now,
        "last_success": now,
    }


@pytest.fixture()
def dash(monkeypatch, tmp_path):
    mod = load_dashboard()
    seed_instance(
        mod,
        tmp_path,
        "alpha",
        'NIM_INSTANCE=alpha\nNIM_PORT=8000\nNIM_PH_PROXY=http://127.0.0.1:17897\n'
        'NIM_NODE_LABEL="PH-01"\nNIM_TAB_LABEL="alpha | PH01 | port 8000"\n',
    )
    seed_instance(
        mod,
        tmp_path,
        "beta",
        "NIM_INSTANCE=beta\nNIM_PORT=8001\nNIM_PH_PROXY=http://127.0.0.1:17898\n",
    )
    (tmp_path / "instances" / "empty").mkdir()  # dir without env -> skipped
    monkeypatch.setattr(mod, "INSTANCES_DIR", str(tmp_path / "instances"))
    return mod


def test_parse_env_strips_quotes_and_comments(dash) -> None:
    text = (
        "# comment\n"
        "NIM_PORT=8000\n"
        'NIM_TAB_LABEL="alpha | PH01 | port 8000"\n'
        "\n"
        "NIM_NODE_LABEL='PH-01'\n"
    )
    import tempfile

    with tempfile.NamedTemporaryFile("w", suffix=".env", delete=False) as fh:
        fh.write(text)
        tmp = fh.name
    try:
        env = dash.parse_env(tmp)
    finally:
        pathlib.Path(tmp).unlink(missing_ok=True)
    assert env["NIM_PORT"] == "8000"
    assert env["NIM_TAB_LABEL"] == "alpha | PH01 | port 8000"
    assert env["NIM_NODE_LABEL"] == "PH-01"


def test_discover_reads_instance_envs(dash) -> None:
    found = dash.discover()
    by_name = {c["name"]: c for c in found}
    assert set(by_name) == {"alpha", "beta"}
    assert by_name["alpha"]["port"] == "8000"
    assert by_name["alpha"]["node"] == "PH-01"
    assert by_name["alpha"]["label"] == "alpha | PH01 | port 8000"
    assert by_name["beta"]["node"] == "?"  # env omits NIM_NODE_LABEL


def test_api_instance_found_and_missing(dash) -> None:
    dash.state["alpha"] = fake_entry("alpha")
    result = dash.api_instance("alpha")
    assert result["ok"] is True
    inst = result["instance"]
    assert inst["name"] == "alpha"
    assert inst["up"] is True
    assert inst["metrics"]["windows"]["tps_10s"] == 2.5
    assert inst["health"]["page"]["hcaptcha"] == "object"
    assert len(inst["history"]) == 2

    missing = dash.api_instance("nope")
    assert missing["ok"] is False
    assert "unknown instance" in missing["error"]


def test_api_stats_aggregates(dash) -> None:
    dash.state["alpha"] = fake_entry("alpha", up=True)
    dash.state["beta"] = fake_entry("beta", up=False)
    stats = dash.api_stats()
    assert stats["ok"] is True
    assert stats["totals"]["instances"] == 2
    assert stats["totals"]["instances_up"] == 1
    assert stats["totals"]["tps_10s"] == 5.0
    assert len(stats["global_tps_history"]) == 4
    assert stats["global_tps_history"][-1][1] == 5.2
    names = [i["name"] for i in stats["instances"]]
    assert names == ["alpha", "beta"]


def test_global_tps_history_aligns_samples_and_omits_stale_nodes(dash) -> None:
    alpha = fake_entry("alpha")
    beta = fake_entry("beta")
    now = time.time()
    alpha["history"] = [[now - 10, 1.0, 2.0, 0.0, 0],
                        [now - 1, 3.0, 4.0, 0.0, 0]]
    beta["history"] = [[now - 9.5, 2.0, 5.0, 0.0, 0]]
    alpha = dash._instance_snapshot("alpha", alpha, now)
    beta = dash._instance_snapshot("beta", beta, now)
    history = dash.global_tps_history([alpha, beta], now)
    assert [row[1] for row in history] == [2.0, 7.0, 4.0]


def test_router_history_tracks_rates_and_deltas(dash) -> None:
    dash.router_history.clear()
    dash.router_state["routing"] = None
    dash.record_router_sample({
        "inflight": {"alpha": 1, "beta": 1},
        "prompt_tokens_total": 100,
        "cached_tokens_total": 0,
        "overflow_routes": 1,
    }, 10.0)
    dash.record_router_sample({
        "inflight": {"alpha": 2, "beta": 0},
        "prompt_tokens_total": 300,
        "cached_tokens_total": 150,
        "overflow_routes": 3,
    }, 11.0)
    dash.record_router_sample({
        "inflight": {},
        "prompt_tokens_total": 300,
        "cached_tokens_total": 150,
        "overflow_routes": 3,
    }, 12.0)
    dash.router_state["routing"] = {"overflow_routes": 3}
    stats = dash.api_stats()
    assert stats["router_history"] == [
        [10.0, 2, None, 1],
        [11.0, 2, 75.0, 2],
        [12.0, 0, None, 0],
    ]


def test_router_history_ignores_missing_data_and_counter_reset(dash) -> None:
    dash.router_history.clear()
    dash.router_state["routing"] = None
    dash.record_router_sample(None, 1.0)
    dash.record_router_sample({
        "inflight": {"alpha": 1},
        "prompt_tokens_total": 100,
        "cached_tokens_total": 50,
        "overflow_routes": 0,
    }, 2.0)
    assert dash.router_history[0][1:] == [None, None, None]
    assert dash.router_history[1][1:] == [1, None, 0]


def test_scope_live_windows_cache_and_reset(dash) -> None:
    now = time.time()
    for i in range(30, 0, -1):
        dash.record_scope_sample("nim|m|account-1", now - i, {
            "prompt_tokens": 20 * (31 - i), "completion_tokens": 10 * (31 - i),
            "cached_tokens": 5 * (31 - i), "requests": (31 - i), "errors": 0,
        }, 2)
    live = dash.scope_live(["nim|m|account-1"], now)
    assert abs(live["tps_10s"] - 10.0) < 0.5
    assert live["req_60s"] == 29
    assert abs(live["cache_rate"] - 0.25) < 0.01
    assert live["inflight"] == 2
    # counter reset (router restart) contributes zero, never garbage
    dash.record_scope_sample("nim|m|account-1", now + 1, {
        "prompt_tokens": 5, "completion_tokens": 3, "cached_tokens": 0,
        "requests": 1, "errors": 0,
    }, 0)
    assert dash.scope_live(["nim|m|account-1"], now + 1)["tps_1s"] == 0.0


def test_scope_24h_hours_and_aggregation(dash) -> None:
    now = time.time()
    dash.record_scope_sample("a", now, {
        "prompt_tokens": 100, "completion_tokens": 40,
        "cached_tokens": 10, "requests": 2, "errors": 1}, 1)
    dash.record_scope_sample("a", now + 1, {
        "prompt_tokens": 160, "completion_tokens": 70,
        "cached_tokens": 10, "requests": 4, "errors": 1}, 1)
    dash.record_scope_sample("b", now + 1, {
        "prompt_tokens": 50, "completion_tokens": 30,
        "cached_tokens": 0, "requests": 2, "errors": 0}, 1)
    totals = dash.scope_24h(["a", "b"], now + 2)
    # only deltas count: baseline samples contribute zero
    assert totals["tokens_24h"] == {"input": 60, "output": 30, "cached": 0}
    assert totals["requests_24h"] == 2 and totals["errors_24h"] == 0
    assert totals["tokens_hourly"][-1][1:] == [60, 30]
    series = dash.scope_series(["a", "b"], now + 2)
    assert series["active"][-1][1] == 2  # gauge: newest per scope, summed


def test_scope_windows_expire_old_samples_at_boundaries(dash) -> None:
    hour = int(time.time() // 3600) * 3600
    now = hour + 86400.5
    baseline = {"prompt_tokens": 0, "completion_tokens": 0,
                "cached_tokens": 0, "requests": 0, "errors": 0}
    dash.record_scope_sample("windowed", hour, baseline, 0)
    dash.record_scope_sample("windowed", hour + 1, {
        "prompt_tokens": 100, "completion_tokens": 50,
        "cached_tokens": 0, "requests": 1, "errors": 0}, 0)
    dash.record_scope_sample("windowed", now, {
        "prompt_tokens": 100, "completion_tokens": 50,
        "cached_tokens": 0, "requests": 1, "errors": 0}, 0)

    # A bucket remains relevant until its final second leaves the 24h window.
    assert dash.scope_24h(["windowed"], now)["requests_24h"] == 1
    # The recent chart must not retain a 24-hour-old point as current activity.
    assert all(ts >= now - dash.HISTORY_LEN
               for ts, _ in dash.scope_series(["windowed"], now)["tps"])


def test_api_stats_builds_provider_hierarchy(dash) -> None:
    now = time.time()
    dash.state["alpha"] = fake_entry("alpha")
    models_state = {
        "z-ai/glm-5.3-flash": {
            "inflight": 2, "routes_total": 3, "sticky_routes": 1,
            "accounts": {
                "account-1": {
                    "inflight": 1, "prompt_tokens_total": 120,
                    "completion_tokens_total": 60, "cached_tokens_total": 28,
                    "requests_total": 4, "errors_total": 0,
                    "routes_total": 2, "sticky_routes": 1,
                    "last_error": None, "last_error_age_s": None,
                },
                "account-2": {
                    "inflight": 1, "prompt_tokens_total": 60,
                    "completion_tokens_total": 30, "cached_tokens_total": 0,
                    "requests_total": 2, "errors_total": 1,
                    "routes_total": 1, "sticky_routes": 0,
                    "last_error": "rate limited", "last_error_age_s": 4.0,
                },
            },
        },
        "deepseek-ai/deepseek-v4.1-flash": {
            "inflight": 0, "routes_total": 0, "sticky_routes": 0, "accounts": {},
        },
    }
    dash.router_state["routing"] = {
        "inflight": {}, "overflow_routes": 3,
        "prompt_tokens_total": 10, "cached_tokens_total": 2,
        "routes_total": 5,
        "nim": {
            "configured": True, "accounts": 2,
            "models": ["z-ai/glm-5.3-flash"],
            "routes_total": 3, "sticky_routes": 1,
            "models_state": models_state,
        },
    }
    for i in range(3):
        ts = now - 2 + i
        dash.record_scope_sample("nim|z-ai/glm-5.3-flash|account-1", ts, {
            "prompt_tokens": 100 + 10 * i, "completion_tokens": 50 + 5 * i,
            "cached_tokens": 20 + 4 * i, "requests": 2 + i, "errors": 0,
        }, 1)
        dash.record_scope_sample("nim|z-ai/glm-5.3-flash|account-2", ts, {
            "prompt_tokens": 60, "completion_tokens": 30, "cached_tokens": 0,
            "requests": 1 + i, "errors": 1 if i == 2 else 0,
        }, 1)
        dash.record_scope_sample("playground", ts, {
            "prompt_tokens": 10 + 2 * i, "completion_tokens": 5,
            "cached_tokens": 2 + i, "requests": 5, "errors": 0,
        }, None)
    stats = dash.api_stats()
    providers = {p["id"]: p for p in stats["providers"]}
    assert list(providers) == ["nim", "playground"]
    nim = providers["nim"]
    assert nim["configured"] is True and nim["accounts"] == 2
    glm = nim["models"][0]
    assert glm["id"] == "z-ai/glm-5.3-flash"
    assert [leaf["id"] for leaf in glm["leaves"]] == ["account-1", "account-2"]
    assert glm["metrics"]["inflight"] == 2
    # 24h = summed deltas only (baselines contribute zero)
    assert glm["metrics"]["requests_24h"] == 4  # 2 + 2
    assert glm["metrics"]["tokens_24h"] == {"input": 20, "output": 10, "cached": 8}
    assert glm["metrics"]["errors_24h"] == 1
    assert glm["leaves"][1]["state"]["last_error"] == "rate limited"
    pg = providers["playground"]
    assert pg["models"][0]["leaves"][0]["id"] == "alpha"
    assert abs(pg["metrics"]["cache_rate"] - 0.5) < 0.01  # 2 cached / 4 prompt
    assert stats["metrics"]["overflow_routes"] == 3
    assert stats["totals"]["api_accounts"] == 2
    assert "nim" in stats["router"]


def test_http_routes(dash) -> None:
    dash.state["alpha"] = fake_entry("alpha")
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        # overview page
        with urllib.request.urlopen(base + "/", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            assert resp.status == 200 and "live TPS" in html
            # unified-entry connection info is rendered, no raw placeholders
            assert "http://127.0.0.1:8011/v1" in html
            assert "__ROUTER_V1__" not in html
            assert "model_not_found" in html
            assert "kimi-k3.1-pro-ph01" in html
            # hierarchical dashboard structure
            assert "aggregate-table" in html
            assert "z-ai/glm-5.3-flash" in html
            assert "@account-2" in html
            assert ".aggregate-trends .metrics { grid-template-columns: repeat(2" in html
            assert ".metrics .trend { display: block; width: 100%; height: 140px;" in html
            assert "shortDateTime" in html
            assert ".metrics .trend.is-empty" in html
            assert ".aggregate-panel.is-charts-only > .table-wrap { display: none; }" in html
            assert 'classList.toggle("is-charts-only", state.openTrends)' in html
            # Model metrics are nested but their chart series are top-level.
            assert 'nimCells({...(m.metrics || {}), series: m.series}, "model")' in html
            assert 'pgCells({...(m.metrics || {}), series: m.series}, "model")' in html
            # Single hourly buckets must survive the drawing normalization.
            assert "alwaysVisible: l.alwaysVisible" in html
            assert "const {ctx} = prepare(canvas);" in html
            assert "t0 === t1 ? left + plotW / 2" in html
            assert "shortTime(ts, t1 - t0 <= 180)" in html
            assert "hourly: c.hourly" in html
            assert "const ticks = roundedTicks ? Math.min(4, max) : 4;" in html
            assert "ctx.measureText(label).width" in html
            assert "nearest = {d, point: p, label: l.name}" in html
            assert "nearest.label ? `${nearest.label} · ` " in html
            assert "nearest.color.label" not in html

        # detail page carries the same connection info
        with urllib.request.urlopen(base + "/instance/alpha", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            assert resp.status == 200
            assert "http://127.0.0.1:8011/v1" in html
            assert "curlFor" in html and "copybtn" in html
            assert "__ROUTER_V1__" not in html

        # stats API
        with urllib.request.urlopen(base + "/api/stats", timeout=5) as resp:
            stats = json.load(resp)
            assert stats["totals"]["instances"] == 1
            # NIM provider omitted while no API keys are configured
            assert [p["id"] for p in stats["providers"]] == ["playground"]

        # instance API (found)
        with urllib.request.urlopen(base + "/api/instance/alpha", timeout=5) as resp:
            assert json.load(resp)["instance"]["name"] == "alpha"

        # instance API (missing -> 404 JSON)
        with pytest.raises(urllib.error.HTTPError) as excinfo:
            urllib.request.urlopen(base + "/api/instance/nope", timeout=5)
        assert excinfo.value.code == 404
        assert json.load(excinfo.value)["ok"] is False

        # detail page
        with urllib.request.urlopen(base + "/instance/alpha", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            assert resp.status == 200
            assert "NIM instance detail" in html
            assert "api/instance/" in html

        # unknown path -> 404
        with pytest.raises(urllib.error.HTTPError) as excinfo:
            urllib.request.urlopen(base + "/nope", timeout=5)
        assert excinfo.value.code == 404
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
