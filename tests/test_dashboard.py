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

        # detail page carries the same connection info
        with urllib.request.urlopen(base + "/instance/alpha", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            assert resp.status == 200
            assert "http://127.0.0.1:8011/v1" in html
            assert "curlFor" in html and "copybtn" in html
            assert "__ROUTER_V1__" not in html

        # stats API
        with urllib.request.urlopen(base + "/api/stats", timeout=5) as resp:
            assert json.load(resp)["totals"]["instances"] == 1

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
