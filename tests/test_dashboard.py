from __future__ import annotations

import importlib.util
import json
import pathlib
import shutil
import subprocess
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
            "freeze_enabled": True,
        },
        "metrics": {
            "ok": True,
            "uptime_s": 120.5,
            "active_streams": 1,
            "requests_total": 7,
            "errors_total": 1,
            "prompt_tokens_total": 100,
            "completion_tokens_total": 50,
            "ttft_ms_total": 1250,
            "ttft_samples_total": 5,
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
                "ttft_ms_avg_60s": 250,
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
            "idle_freezer": {
                "enabled": True,
                "state": "frozen",
                "is_keeper": False,
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "heartbeat_age_s": 2.5,
                "takeovers": 1,
                "last_transition_age_s": 14.0,
            },
            "queue": {
                "max_concurrency": 3,
                "in_use": 3,
                "free": 0,
                "queued": 2,
                "queue_waits_total": 5,
                "queue_wait_ms_avg": 8400.0,
            },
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
        'NIM_NODE_LABEL="PH-01"\nNIM_TAB_LABEL="alpha | PH01 | port 8000"\n'
        "NIM_FREEZE_IDLE=1\n",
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


def test_api_registry_models_have_dashboard_labels(dash) -> None:
    from nim_openai.nim_pool import NIM_MODELS
    from nim_openai.opencode_go_settings import OPENCODE_GO_MODEL_LABELS

    assert set(dash.NIM_MODEL_LABELS) == set(NIM_MODELS)
    assert dash.OPENCODE_GO_MODEL_LABELS == OPENCODE_GO_MODEL_LABELS
    assert len(dash.OPENCODE_GO_MODEL_LABELS) == 19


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
    assert by_name["alpha"]["freeze_enabled"] is True
    assert by_name["beta"]["node"] == "?"  # env omits NIM_NODE_LABEL
    # Freezing is enabled by default when the env does not opt out.
    assert by_name["beta"]["freeze_enabled"] is True


def test_managed_wrapper_env_exposes_cdp_port_to_dashboard(
    dash, tmp_path,
) -> None:
    from nim_openai.lifecycle_runtime import LifecycleConfig, ModelSpec, NodeSpec

    root = tmp_path / "expanded"
    node = NodeSpec(
        id="hk01", label="Hong Kong-01", chrome_instance="kimi-k3.1-pro-hk01",
        cdp_port=9337, proxy="http://127.0.0.1:17901",
    )
    model = ModelSpec(
        public_id=dash.DEFAULT_MODEL, instance_slug="kimi-k3.1-pro", label="Kimi",
        page_url="https://example", page_url_substr="example",
        ports={"hk01": 8004}, instance_style="retained",
    )
    config = LifecycleConfig(
        data_root=root, runtime_root=root, repo_root=ROOT, runtime="systemd",
        nodes=(node,), models=(model,),
    )
    from nim_openai.lifecycle_runtime import BaseRuntime

    BaseRuntime(config).write_env(model, node)
    dash.INSTANCES_DIR = str(root / "instances")
    discovered = next(item for item in dash.discover() if item["name"].endswith("hk01"))
    assert discovered["cdp_port"] == "9337"
    assert discovered["chrome_instance"] == node.chrome_instance


def test_discover_honors_explicit_freeze_opt_out(dash) -> None:
    instance = pathlib.Path(dash.INSTANCES_DIR) / "gamma"
    instance.mkdir()
    (instance / "env").write_text(
        "NIM_INSTANCE=gamma\nNIM_PORT=8002\nNIM_FREEZE_IDLE=0\n",
        encoding="utf-8",
    )
    by_name = {item["name"]: item for item in dash.discover()}
    assert by_name["gamma"]["freeze_enabled"] is False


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


def test_api_stats_playground_leaf_probe_inflight(dash) -> None:
    dash.state["alpha"] = fake_entry("alpha")

    def alpha_leaf():
        stats = dash.api_stats()
        playground = next(
            p for p in stats["providers"] if p["id"] == "playground"
        )
        leaves = [leaf for model in playground["models"] for leaf in model["leaves"]]
        return next(leaf for leaf in leaves if leaf["id"] == "alpha")

    # Router reports probe slots for the wrapper: surfaced on the leaf.
    dash.router_state["routing"] = {"probe_inflight": {"alpha": 2, "beta": 1}}
    assert alpha_leaf()["probe_inflight"] == 2
    # Router payload without the key: leaf defaults to 0, no crash.
    dash.router_state["routing"] = {"overflow_routes": 0}
    assert alpha_leaf()["probe_inflight"] == 0
    # Legacy router (no routing payload at all): still safe.
    dash.router_state["routing"] = None
    assert alpha_leaf()["probe_inflight"] == 0


def test_compact_stats_preserves_all_ui_metrics_without_duplicate_payload(dash) -> None:
    dash.state["alpha"] = fake_entry("alpha")
    dash.router_state["routing"] = {
        "probe_history": {"playground/moonshotai/kimi-k3.1-pro": [
            {"checked_ts": time.time() - 1, "tps": 20, "ttft_ms": 400},
        ]},
    }
    dash.record_scope_sample(
        "playground|playground/moonshotai/kimi-k3.1-pro|alpha",
        time.time(), {"prompt_tokens": 10, "completion_tokens": 5}, 1,
    )
    full = dash.api_stats()
    compact = dash.compact_stats(full)
    model = compact["providers"][0]["models"][0]
    leaf = model["leaves"][0]
    assert compact["instances"] == [] and compact["router_history"] == []
    assert "probe_history" not in compact["router"]
    assert "series" not in model and "series" not in leaf
    assert "tps" in model["metrics"]["series"]
    assert "tps" in leaf["metrics"]["series"]
    assert leaf["up"] is True and leaf["config"]["port"] == "8000"
    assert leaf["idle_freezer"]["state"] == "frozen"
    assert leaf["last_error"] == "boom"
    # Wrapper admission state drives the cap and the queue badge.
    assert leaf["active_cap"] == 3
    assert leaf["queue"]["queued"] == 2
    assert leaf["queue"]["queue_wait_ms_avg"] == 8400.0
    # The compatibility API still returns its original payload and references.
    assert full["providers"][0]["models"][0]["series"]
    assert full["router"]["probe_history"]
    assert full["instances"][0]["history"]


def test_leaf_without_queue_metadata_keeps_legacy_cap(dash) -> None:
    entry = fake_entry("beta")
    entry["health"].pop("queue")
    dash.state["beta"] = entry
    stats = dash.api_stats()
    leaf = stats["providers"][0]["models"][0]["leaves"][0]
    assert leaf["active_cap"] == 2
    assert leaf["queue"] is None


def test_stats_json_caches_compact_serialization(dash, monkeypatch) -> None:
    clock = iter([0.0, 0.1, 0.2, 0.3])
    monkeypatch.setattr(dash.time, "monotonic", lambda: next(clock))
    calls = []

    def fake_stats(window):
        calls.append(window)
        return {"providers": [], "router": {}, "instances": [window]}

    monkeypatch.setattr(dash, "api_stats", fake_stats)
    assert json.loads(dash.stats_json(300))["instances"] == []
    assert json.loads(dash.stats_json(300))["instances"] == []
    assert calls == [300]


def test_stats_json_coalesces_concurrent_builds(dash, monkeypatch) -> None:
    from concurrent.futures import ThreadPoolExecutor

    building = threading.Event()
    release = threading.Event()
    calls = []

    def fake_stats(window):
        calls.append(window)
        building.set()
        assert release.wait(2)
        return {"providers": [], "router": {}}

    monkeypatch.setattr(dash, "api_stats", fake_stats)
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(dash.stats_json, 300) for _ in range(3)]
        assert building.wait(2)
        release.set()
        bodies = [future.result(timeout=2) for future in futures]
    assert calls == [300] and bodies[0] == bodies[1] == bodies[2]


def test_window_controls_stick_without_freezing_title(dash) -> None:
    page = dash.PAGE
    assert '.window-sticky { position: sticky; top: 0; z-index: 60; margin: 0 0 14px;' in page
    assert '.dashboard-title-bar { padding-bottom: 12px; }' in page
    assert '.sidebar { z-index: 80; }' in page
    assert 'scroll-margin-top: 72px;' in page
    assert '@media (max-width: 650px)' in page
    assert '.window-sticky { margin: 0 0 12px; padding: 0 12px; }' in page
    assert '.window-sticky .window-controls { justify-content: flex-start; }' in page
    assert 'max-height: min(42vh, 320px); overflow-x: hidden; overflow-y: auto;' in page
    header_end = page.index("</header>")
    sticky_start = page.index('<div class="window-sticky" id="window-sticky">')
    selector_start = page.index('id="window-selector"')
    assert header_end < sticky_start < selector_start
    assert 'id="window-selector"' not in page[:header_end]
    assert page.index('<main>') > selector_start


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_header_clock_runs_while_stats_pending_and_after_failure(dash) -> None:
    html = dash.overview_page()
    header = html.split("<header", 1)[1].split("</header>", 1)[0]
    assert header.index('id="totals"') < header.index('id="local-clock"')
    script = html.split("<script>", 1)[1].rsplit("</script>", 1)[0]
    harness = r"""
import assert from "node:assert/strict";
process.env.TZ = "America/New_York";
let now = Date.parse("2026-01-02T04:59:59Z");
Date.now = () => now;
const clock = {}, totals = {};
const elements = {
  "local-clock": clock, totals,
  "network-proxy-form": {addEventListener() {}},
  "network-proxy-status": {},
  "window-selector": {options: [], addEventListener() {}},
  "dashboard-shell": {classList: {toggle() {}}},
  "sidebar-toggle": {setAttribute() {}},
};
const window = {addEventListener() {}};
const document = {
  getElementById: id => elements[id], addEventListener() {}, querySelectorAll: () => [],
};
const timers = new Map();
function setInterval(fn, ms) { timers.set(ms, fn); }
let requests = 0, rejectPoll;
function fetch(url) {
  if (url === "/api/network-proxy") {
    return Promise.resolve({ok: true, json: async () => ({configured: false, models: []})});
  }
  requests++;
  return new Promise((_, reject) => { rejectPoll = reject; });
}
"""
    checks = r"""
assert.equal(clock.textContent, "23:59:59");
assert.equal(requests, 1);
now += 1000;
timers.get(1000)();
assert.equal(clock.textContent, "00:00:00");
assert.equal(shortTime(now / 1000), "00:00");
rejectPoll(new Error("offline"));
await Promise.resolve();
assert.match(totals.textContent, /读取失败/);
now += 1000;
timers.get(1000)();
assert.equal(clock.textContent, "00:00:01");
assert.equal(requests, 1);
timers.get(2000)();
assert.equal(requests, 2);
now = Date.parse("2026-01-02T12:08:09Z");
timers.get(1000)();
assert.equal(clock.textContent, "07:08:09");
"""
    subprocess.run(
        ["node", "--input-type=module"], input=harness + script + checks,
        text=True, check=True,
    )


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_compact_metrics_feed_every_chart_builder(dash) -> None:
    page = dash.PAGE
    parts = [page[page.index("const GLOBAL_COLOR ="):page.index("function fmtTokens(")]]
    for start, end in (
        ("const seriesOf =", "const state ="),
        ("function legendHTML(", "\nfunction cellHTML("),
        ("function raceEntry(", "\nfunction drawCells("),
        ("function wrapperQueueState(", "\nfunction probeOf("),
    ):
        begin = page.index(start)
        parts.append(page[begin:page.index(end, begin)])
    metrics = {
        "tps_window": 1, "inflight": 2, "cache_rate": .5,
        "tokens_window": {"input": 10, "output": 5},
        "requests_window": 1, "errors_window": 0, "overflow_routes": 1,
        "series": {
            "tps": [[1, 1]], "active": [[1, 2]], "cache": [[1, 50]],
            "ttft": [[1, 200, 1]], "overflow": [[1, 1]],
            "tokens_hourly": [[1, 10, 5]], "requests_hourly": [[1, 1, 0]],
        },
    }
    script = "\n".join(parts) + "\n" + r"""
const DATA={metrics:__METRICS__,window:{label:'5min',seconds:300,bucket_s:4},
  router:{playground_race:{models:{'playground/x':{active_races:2,active_lanes:6}}},
    wrapper_queue_totals:{queued:0,in_use:7}},
  race_settings:{snapshot:{models:{'playground/x':{enabled:true,lanes:3,scope:'canary'}}}}};
function windowLabel() { return DATA.window.label; }
function trendLabel() { return DATA.window.label; }
function fmtTokens(value) { return String(value); }
function successRate(m) { return '100%'; }
const tokSum = m => m.tokens_window.input + m.tokens_window.output;
const metrics=DATA.metrics;
for (const cells of [nimCells(metrics,'account'),nimCells(metrics,'model'),
  pgCells(metrics,'provider'),pgCells(metrics,'model','playground/x')]) {
  for (const cell of cells) {
    if (cell.label.includes('满载转移 ·') && cell.points.length !== 1) {
      throw new Error('compact overflow series missing');
    }
    for (const key of ['points','lines']) {
      if (!cell[key]) continue;
      const values = key === 'points' ? cell[key] : cell[key].flatMap(l => l.values);
      if (!values.length && cell.empty !== '不适用') {
        throw new Error(`${cell.label}: missing ${key}`);
      }
    }
  }
}
""".replace("__METRICS__", json.dumps(metrics))
    subprocess.run(["node", "-e", script], check=True)


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_playground_realtime_split_uses_router_counts_not_streams(dash) -> None:
    page = dash.PAGE
    parts = [page[page.index("const GLOBAL_COLOR ="):page.index("function fmtTokens(")]]
    for start, end in (
        ("const seriesOf =", "const state ="),
        ("function legendHTML(", "\nfunction cellHTML("),
        ("function raceEntry(", "\nfunction drawCells("),
        ("function wrapperQueueState(", "\nfunction probeOf("),
    ):
        begin = page.index(start)
        parts.append(page[begin:page.index(end, begin)])
    script = "\n".join(parts) + "\n" + r"""
const DATA = {
  router: {
    playground_race: {models: {
      'playground/x': {active_races: 2, active_lanes: 6},
    }},
    wrapper_queue_totals: {queued: 0, in_use: 7},
  },
  race_settings: {snapshot: {models: {
    'playground/x': {enabled: true, lanes: 3, scope: 'canary'},
  }}},
  window: {label: '5min', seconds: 300, bucket_s: 4},
};
function windowLabel() { return DATA.window.label; }
function trendLabel() { return DATA.window.label; }
function fmtTokens(value) { return String(value); }
function successRate() { return '100%'; }
const tokSum = m => m.tokens_window.input + m.tokens_window.output;
const metrics = {
  tps_window: 1, inflight: 7, cache_rate: .5,
  tokens_window: {input: 10, output: 5},
  requests_window: 1, errors_window: 0, overflow_routes: 1,
  series: {tps: [[1, 1]], active: [[1, 7]], cache: [[1, 50]],
           ttft: [[1, 200, 1]], overflow: [[1, 1]],
           tokens_hourly: [[1, 10, 5]], requests_hourly: [[1, 1, 0]]},
};
const cells = pgCells(metrics, 'model', 'playground/x');
const byLabel = Object.fromEntries(cells.map(c => [c.label, c]));
function expect(label, value, sub) {
  const cell = byLabel[label];
  if (!cell) throw new Error(`missing ${label}`);
  if (cell.value !== value) throw new Error(`${label}: ${cell.value} != ${value}`);
  if (sub && !String(cell.sub || '').includes(sub)) {
    throw new Error(`${label} sub missing ${sub}: ${cell.sub}`);
  }
}
expect('客户端请求（竞速） · 实时', '2', 'active_races');
expect('客户端请求（竞速） · 实时', '2', 'N=3');
expect('竞速 lane · 实时', '6', 'active_lanes');
expect('上游流 · 实时', '7', 'active_streams');
expect('上游流 · 实时', '7', '非请求数');
if (byLabel['客户端请求（竞速） · 实时'].value === '7') {
  throw new Error('streams must not be presented as requests');
}
const provider = playgroundProviderCounts({models: [{id: 'playground/x'}]});
if (provider.races !== 2 || provider.lanes !== 6) {
  throw new Error(`provider counts ${JSON.stringify(provider)}`);
}
const nim = nimCells(metrics, 'model', 'NIM API');
const busy = nim.find(c => c.label === '正在处理 · 实时');
if (!busy || busy.value !== '7' || !busy.sub.includes('单路上游流')) {
  throw new Error('NIM single-route label/value changed');
}
DATA.router = null;
const unavailable = pgCells(metrics, 'model', 'playground/x');
const unavailableRace = unavailable.find(c => c.label === '客户端请求（竞速） · 实时');
if (!unavailableRace || unavailableRace.value !== '–' ||
    !unavailableRace.sub.includes('不以 wrapper 流代替')) {
  throw new Error('missing router metrics must not use streams');
}
DATA.router = {playground_race: {models: {
  'playground/x': {active_races: 2},
}}};
const incomplete = pgCells(metrics, 'model', 'playground/x');
const incompleteRace = incomplete.find(c => c.label === '客户端请求（竞速） · 实时');
if (!incompleteRace || incompleteRace.value !== '–' ||
    !incompleteRace.sub.includes('字段缺失')) {
  throw new Error('incomplete race fields must not be guessed');
}
"""
    subprocess.run(["node", "-e", script], check=True)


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
        [10.0, 2, None, 0],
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

    dash.record_router_sample({
        "inflight": {"alpha": 1}, "prompt_tokens_total": 100,
        "cached_tokens_total": 50, "overflow_routes": 7,
    }, 3.0)
    dash.record_router_sample({
        "inflight": {"alpha": 1}, "prompt_tokens_total": 100,
        "cached_tokens_total": 50, "overflow_routes": 2,
    }, 4.0)
    dash.record_router_sample({
        "inflight": {"alpha": 1}, "prompt_tokens_total": 100,
        "cached_tokens_total": 50, "overflow_routes": 3,
    }, 5.0)
    assert [dash.router_history[i][-1] for i in (2, 3, 4)] == [7, 0, 1]


def test_api_usage_event_spreads_completion_over_generation_interval(dash) -> None:
    now = 1_002_240.0
    scope = "opencode-go|opencode-go/hy4-flash-free|account-1"
    dash.consume_usage_events({"ok": True, "first_seq": 1, "seq": 1,
                               "dropped": 0, "events": [{
        "seq": 1, "provider": "opencode-go",
        "model": "opencode-go/hy4-flash-free", "account": "account-1",
        "start_ts": now - 140, "first_token_ts": now - 120, "end_ts": now,
        "stream": True, "prompt_tokens": 140, "completion_tokens": 28513,
        "cached_tokens": 0,
    }]})
    result = dash.scope_window([scope], now, 120)
    assert result["tps_window"] == pytest.approx(28513 / 120, abs=0.001)
    assert result["tokens_window"]["output"] == 28513
    assert len(result["series"]["tps"]) == 60
    assert result["series"]["tps"][0][1] == pytest.approx(28513 / 120, abs=0.001)
    partial = dash.scope_window([scope], now, 60)
    assert partial["tokens_window"]["output"] == pytest.approx(28513 / 2, abs=0.5)
    assert partial["tps_window"] == pytest.approx(28513 / 120, abs=0.001)


def test_api_usage_event_supports_minute_history_and_end_to_end_rate(dash) -> None:
    now = 1_008_000.0
    scope = "nim|nim/z-ai/glm-5.3-flash|account-1"
    dash.consume_usage_events({"ok": True, "first_seq": 1, "seq": 1,
                               "dropped": 0, "events": [{
        "seq": 1, "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "start_ts": now - 120,
        "first_token_ts": None, "end_ts": now - 20, "stream": False,
        "prompt_tokens": 10, "completion_tokens": 1200, "cached_tokens": 3,
    }]})
    result = dash.scope_window([scope], now, 3600)
    assert result["tokens_window"]["output"] == 1200
    assert result["tps_window"] == pytest.approx(1200 / 3600, abs=0.001)
    assert len(result["series"]["tps"]) == 3
    assert sum(point[1] * 38 for point in result["series"]["tps"]) == pytest.approx(
        1200, abs=0.01
    )


def test_usage_event_cursor_detects_restart_without_recounting(dash) -> None:
    event = {
        "seq": 1, "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "start_ts": 1000, "first_token_ts": 1001,
        "end_ts": 1011, "stream": True, "completion_tokens": 100,
    }
    dash.consume_usage_events({"ok": True, "first_seq": 1, "seq": 1,
                               "dropped": 0, "events": [event]})
    scope = "nim|nim/z-ai/glm-5.3-flash|account-1"
    assert dash.scope_window([scope], 1011, 60)["tokens_window"]["output"] == 100
    dash.consume_usage_events({"ok": True, "first_seq": 1, "seq": 1,
                               "dropped": 0, "events": []})
    assert dash.scope_window([scope], 1011, 60)["tokens_window"]["output"] == 100
    dash.consume_usage_events({"ok": False})
    assert dash._api_usage_cursor == 1
    restarted = dict(event, seq=1, start_ts=2000, first_token_ts=2001,
                     end_ts=2011, completion_tokens=60)
    dash.consume_usage_events({"ok": True, "first_seq": 1, "seq": 1,
                               "dropped": 0, "events": [restarted]})
    assert dash.usage_event_health() == {"available": True, "seq": 1, "dropped": 1}
    assert dash.scope_window([scope], 2011, 60)["tokens_window"]["output"] == 60
    assert dash.scope_window([scope], 1011, 60)["tokens_window"]["output"] == 0


def test_api_tps_stays_blank_until_usage_endpoint_is_available(dash) -> None:
    now = 2_000_000.0
    scope = "nim|nim/z-ai/glm-5.3-flash|account-1"
    dash.record_scope_sample(scope, now, {
        "prompt_tokens": 10, "completion_tokens": 100,
        "cached_tokens": 0, "requests": 1, "errors": 0,
    }, 0)
    dash.router_state["routing"] = {
        "nim": {"configured": True, "accounts": 1,
                "models": ["nim/z-ai/glm-5.3-flash"], "models_state": {
            "nim/z-ai/glm-5.3-flash": {"accounts": {"account-1": {
                "prompt_tokens_total": 10, "completion_tokens_total": 100,
                "cached_tokens_total": 0, "requests_total": 1,
                "errors_total": 0, "inflight": 0,
            }}},
        }},
    }
    result = dash.api_stats(60)
    nim = next(p for p in result["providers"] if p["id"] == "nim")
    assert nim["metrics"]["tps_window"] is None
    assert nim["metrics"]["tokens_window"]["output"] == 0
    assert result["usage_events"]["available"] is False


def test_usage_window_does_not_assume_completion_order(dash) -> None:
    scope = "nim|nim/z-ai/glm-5.3-flash|account-1"
    events = [{
        "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "start_ts": 1010, "first_token_ts": 1010,
        "end_ts": 1030, "stream": True, "completion_tokens": 200,
    }, {
        "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "start_ts": 1000, "first_token_ts": 1000,
        "end_ts": 1000, "stream": False, "completion_tokens": 100,
    }]
    dash.consume_usage_events({"ok": True, "first_seq": 1, "seq": 2,
                               "dropped": 0, "events": events})
    assert dash.scope_window([scope], 1030, 15)["tokens_window"]["output"] == 150


def test_usage_endpoint_outage_hides_api_tps(dash, monkeypatch) -> None:
    now = 2_000_000.0
    scope = "nim|nim/z-ai/glm-5.3-flash|account-1"
    event = {
        "seq": 1, "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "start_ts": now - 10, "first_token_ts": now - 10,
        "end_ts": now, "stream": True, "completion_tokens": 100,
    }
    dash.consume_usage_events({"ok": True, "generation": "one", "first_seq": 1,
                               "seq": 1, "dropped": 0, "events": [event]})
    assert dash.scope_window([scope], now, 60)["tps_window"] == pytest.approx(
        100 / 60, abs=0.001
    )

    def offline(url, timeout=2.0):
        raise urllib.error.URLError("offline")

    monkeypatch.setattr(dash, "_fetch_json", offline)
    dash.poll_usage_events()
    assert dash.usage_event_health()["available"] is False
    result = dash.scope_window([scope], now, 60)
    assert result["tps_window"] is None
    assert result["tokens_window"]["output"] == 0


def test_totals_include_nim_go_and_playground(dash, monkeypatch) -> None:
    now = float(int(time.time()))
    monkeypatch.setattr(dash.time, "time", lambda: now)
    dash.state["alpha"] = fake_entry("alpha")
    dash.router_state["routing"] = {
        "nim": {
            "configured": True, "accounts": 1,
            "models": ["nim/z-ai/glm-5.3-flash"],
            "models_state": {"nim/z-ai/glm-5.3-flash": {"accounts": {
                "account-1": {"inflight": 0},
            }}},
        },
        "opencode_go": {
            "configured": True, "accounts": 1,
            "models": ["opencode-go/deepseek-v4.1-flash"],
            "models_state": {"opencode-go/deepseek-v4.1-flash": {"accounts": {
                "account-1": {"inflight": 0},
            }}},
        },
    }
    dash.consume_usage_events({"ok": True, "generation": "one", "first_seq": 1,
                               "seq": 2, "dropped": 0, "events": [{
        "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "start_ts": now - 1, "end_ts": now,
        "first_token_ts": now - 1, "stream": True, "completion_tokens": 100,
    }, {
        "provider": "opencode-go", "model": "opencode-go/deepseek-v4.1-flash",
        "account": "account-1", "start_ts": now - 1, "end_ts": now,
        "first_token_ts": now - 1, "stream": True, "completion_tokens": 200,
    }]})
    totals = dash.api_stats(60)["totals"]
    assert totals["tps_10s"] == pytest.approx(2.5 + 100 / 10 + 200 / 10)
    assert totals["tps_60s"] == pytest.approx(2.4 + 100 / 60 + 200 / 60)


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


def test_ttft_is_weighted_by_completed_streams_and_omits_empty_samples(dash) -> None:
    now = 1_000_000.0
    for scope in ("a", "b"):
        dash.record_scope_sample(scope, now, {
            "prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0,
            "requests": 0, "errors": 0, "ttft_ms_total": 0,
            "ttft_samples_total": 0,
        }, 0)
    dash.record_scope_sample("a", now + 1, {
        "prompt_tokens": 10, "completion_tokens": 20, "cached_tokens": 0,
        "requests": 1, "errors": 0, "ttft_ms_total": 400,
        "ttft_samples_total": 2,
    }, 0)
    dash.record_scope_sample("b", now + 2, {
        "prompt_tokens": 10, "completion_tokens": 30, "cached_tokens": 0,
        "requests": 1, "errors": 0, "ttft_ms_total": 900,
        "ttft_samples_total": 1,
    }, 0)
    result = dash.scope_window(["a", "b"], now + 3, 60)
    assert result["ttft_ms"] == pytest.approx(1300 / 3)
    assert result["ttft_samples"] == 3
    assert sum(point[2] for point in result["series"]["ttft"]) == 3
    assert result["series"]["ttft"][-1][1] == 900
    assert dash.scope_window(["a"], now + 3, 60)["ttft_ms"] == 200


def test_ttft_handles_missing_data_reset_and_long_windows(dash) -> None:
    now = 1_000_000.0
    dash.record_scope_sample("a", now, None, None)
    dash.record_scope_sample("a", now + 1, {
        "prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0,
        "requests": 0, "errors": 0, "ttft_ms_total": 1000,
        "ttft_samples_total": 2,
    }, 0)
    dash.record_scope_sample("a", now + 2, {
        "prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0,
        "requests": 0, "errors": 0, "ttft_ms_total": 100,
        "ttft_samples_total": 1,
    }, 0)
    dash.record_scope_sample("a", now + 3, {
        "prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0,
        "requests": 0, "errors": 0, "ttft_ms_total": 600,
        "ttft_samples_total": 2,
    }, 0)
    result = dash.scope_window(["a"], now + 3, 3600)
    # The reset sample (100ms / 1) and the following delta (500ms / 1)
    # both belong to the new process, so neither is discarded.
    assert result["ttft_ms"] == 300
    assert result["ttft_samples"] == 2
    assert result["series"]["ttft"][-1][1:] == [300, 2]
    assert dash.scope_window(["missing"], now, 300)["series"]["ttft"] == []


def test_scope_window_uses_ttft_history_snapshot(dash) -> None:
    now = 1_000_000.0
    dash._scope_ttft_rows["a"] = deque([[now, 900.0, 3]])
    history = (
        {"a": tuple(dash._scope_rows.get("a") or ())},
        {"a": tuple(dash._scope_minutes.get("a") or ())},
        {"a": now - 10}, (), (),
        {"a": ((now, 300.0, 1),)},
        {"a": ((now, 300.0, 1),)},
    )
    result = dash.scope_window(["a"], now, 300, history=history)
    assert result["ttft_ms"] == 300
    assert result["ttft_samples"] == 1
    assert result["series"]["ttft"] == [[now, 300.0, 1]]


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


def test_api_stats_builds_provider_hierarchy(dash, monkeypatch) -> None:
    now = float(int(time.time()))
    monkeypatch.setattr(dash.time, "time", lambda: now)
    dash.state["alpha"] = fake_entry("alpha")
    models_state = {
        "nim/z-ai/glm-5.3-flash": {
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
                    "rate_limit_state": "cooling",
                    "rate_limited_since_ts": now - 240,
                    "rate_limit_age_s": 240.0,
                    "consecutive_rate_limits": 3,
                    "next_recovery_probe_ts": now + 600,
                    "next_recovery_probe_in_s": 600.0,
                    "last_recovery_probe_status": "429",
                },
            },
        },
        "nim/deepseek-ai/deepseek-v4.1-flash": {
            "inflight": 0, "routes_total": 0, "sticky_routes": 0, "accounts": {},
        },
    }
    dash.router_state["routing"] = {
        "inflight": {}, "overflow_routes": 3,
        "prompt_tokens_total": 10, "cached_tokens_total": 2,
        "routes_total": 5,
        "probes": {
            "nim/z-ai/glm-5.3-flash": {
                "status": "healthy", "target": "@account-2",
                "tps": 7.5, "ttft_ms": 420, "checked_age_s": 12,
                "stale": False, "error": None,
            },
            "playground/moonshotai/kimi-k3.1-pro": {
                "status": "unhealthy", "target": "@ph01",
                "tps": None, "ttft_ms": None, "checked_age_s": 18,
                "stale": False, "error": "rate limited",
            },
        },
        "nim": {
            "configured": True, "accounts": 2,
            "models": ["nim/z-ai/glm-5.3-flash"],
            "routes_total": 3, "sticky_routes": 1,
            "models_state": models_state,
        },
    }
    dash.record_router_sample(dash.router_state["routing"], now)
    for i in range(3):
        ts = now - 2 + i
        dash.record_scope_sample("nim|nim/z-ai/glm-5.3-flash|account-1", ts, {
            "prompt_tokens": 100 + 10 * i, "completion_tokens": 50 + 5 * i,
            "cached_tokens": 20 + 4 * i, "requests": 2 + i, "errors": 0,
            "ttft_ms_total": 400 + 400 * i, "ttft_samples_total": 2 + i,
        }, 1)
        dash.record_scope_sample("nim|nim/z-ai/glm-5.3-flash|account-2", ts, {
            "prompt_tokens": 60, "completion_tokens": 30, "cached_tokens": 0,
            "requests": 1 + i, "errors": 1 if i == 2 else 0,
            "ttft_ms_total": 900 + 900 * i, "ttft_samples_total": 1 + i,
        }, 1)
        dash.record_scope_sample("playground", ts, {
            "prompt_tokens": 10 + 2 * i, "completion_tokens": 5,
            "cached_tokens": 2 + i, "requests": 5, "errors": 0,
        }, None)
    dash.consume_usage_events({"ok": True, "generation": "test", "first_seq": 1,
                               "seq": 2, "dropped": 0, "events": [{
        "provider": "nim", "model": "nim/z-ai/glm-5.3-flash",
        "account": "account-1", "start_ts": now - 1, "end_ts": now,
        "stream": True, "first_token_ts": now - 1,
        "completion_tokens": 10,
    }]})
    stats = dash.api_stats(1)
    providers = {p["id"]: p for p in stats["providers"]}
    assert list(providers) == ["nim", "playground"]
    nim = providers["nim"]
    assert nim["configured"] is True and nim["accounts"] == 2
    glm = nim["models"][0]
    assert glm["id"] == "nim/z-ai/glm-5.3-flash"
    assert [leaf["id"] for leaf in glm["leaves"]] == ["account-1", "account-2"]
    assert glm["metrics"]["inflight"] == 2
    # Deltas exclude baselines; compatibility names follow the selected window.
    assert glm["metrics"]["requests_24h"] == 4  # 2 + 2
    assert glm["metrics"]["tokens_24h"] == pytest.approx(
        {"input": 20, "output": 10, "cached": 8}, abs=0.1
    )
    assert glm["metrics"]["errors_24h"] == 1
    assert glm["leaves"][1]["state"]["last_error"] == "rate limited"
    assert glm["leaves"][1]["state"]["rate_limit_state"] == "cooling"
    assert glm["leaves"][1]["state"]["rate_limit_age_s"] == 240.0
    assert glm["leaves"][1]["state"]["next_recovery_probe_in_s"] == 600.0
    # Model-level health rollup: 1 of 2 accounts cooling, pool not exhausted.
    assert glm["health"] == {
        "total_accounts": 2,
        "cooling_accounts": 1,
        "pool_exhausted": False,
        "next_recovery_in_s": 600.0,
        "probe_status": "healthy",
        "probe_error": None,
    }
    assert glm["probe"]["tps"] == 7.5 and glm["probe"]["ttft_ms"] == 420
    assert glm["probe"]["target"] == "@account-2"
    assert glm["metrics"]["ttft_samples"] == 4
    assert glm["metrics"]["ttft_ms"] == 650
    assert sum(p[2] for p in glm["series"]["ttft"]) == 4
    pg = providers["playground"]
    alpha = pg["models"][0]["leaves"][0]
    assert alpha["id"] == "alpha"
    assert alpha["config"]["freeze_enabled"] is True
    assert alpha["idle_freezer"]["state"] == "frozen"
    assert pg["models"][0]["probe"]["status"] == "unhealthy"
    assert pg["models"][0]["probe"]["error"] == "rate limited"
    assert abs(pg["metrics"]["cache_rate"] - 0.5) < 0.01  # 2 cached / 4 prompt
    assert stats["metrics"]["overflow_routes"] == 0  # baseline is not a delta
    assert stats["totals"]["api_accounts"] == 2
    assert "nim" in stats["router"]


def _health_account(state: str, probe_in: float | None) -> dict:
    return {
        "inflight": 0, "prompt_tokens_total": 0, "completion_tokens_total": 0,
        "cached_tokens_total": 0, "requests_total": 0, "errors_total": 0,
        "routes_total": 0, "sticky_routes": 0,
        "rate_limit_state": state,
        "next_recovery_probe_in_s": probe_in,
    }


@pytest.mark.parametrize(
    "accounts,expected",
    [
        # All cooling -> pool exhausted, next probe = soonest across accounts.
        (
            {
                "account-1": _health_account("cooling", 300.0),
                "account-2": _health_account("persistent", 120.0),
            },
            {
                "total_accounts": 2, "cooling_accounts": 2,
                "pool_exhausted": True, "next_recovery_in_s": 120.0,
            },
        ),
        # All available -> healthy, no next probe.
        (
            {
                "account-1": _health_account("available", None),
                "account-2": _health_account("available", None),
            },
            {
                "total_accounts": 2, "cooling_accounts": 0,
                "pool_exhausted": False, "next_recovery_in_s": None,
            },
        ),
        # Zero accounts -> not exhausted (nothing to route, but not "all cooling").
        (
            {},
            {
                "total_accounts": 0, "cooling_accounts": 0,
                "pool_exhausted": False, "next_recovery_in_s": None,
            },
        ),
        # "probing" (cooling + recovery in flight) still counts as cooling,
        # because the account is not eligible for automatic routing.
        (
            {
                "account-1": _health_account("probing", 60.0),
                "account-2": _health_account("probing", 90.0),
            },
            {
                "total_accounts": 2, "cooling_accounts": 2,
                "pool_exhausted": True, "next_recovery_in_s": 60.0,
            },
        ),
        # An available account with a stale next_probe must not skew the
        # soonest-probe figure, which only aggregates cooling accounts.
        (
            {
                "account-1": _health_account("available", 5.0),
                "account-2": _health_account("cooling", 300.0),
            },
            {
                "total_accounts": 2, "cooling_accounts": 1,
                "pool_exhausted": False, "next_recovery_in_s": 300.0,
            },
        ),
    ],
)
def test_nim_model_health_rollup(dash, monkeypatch, accounts, expected) -> None:
    now = float(int(time.time()))
    monkeypatch.setattr(dash.time, "time", lambda: now)
    model = "nim/z-ai/glm-5.3-flash"
    dash.router_state["routing"] = {
        "nim": {
            "configured": True, "accounts": len(accounts),
            "models": [model],
            "models_state": {
                model: {"inflight": 0, "routes_total": 0, "sticky_routes": 0,
                        "accounts": accounts},
            },
        },
    }
    dash.record_router_sample(dash.router_state["routing"], now)
    stats = dash.api_stats(1)
    nim = next(p for p in stats["providers"] if p["id"] == "nim")
    glm = nim["models"][0]
    for key, value in expected.items():
        assert glm["health"][key] == value, key


def test_probe_metrics_hierarchy_is_separate_from_business(dash, monkeypatch) -> None:
    now = 2_000_000.0
    monkeypatch.setattr(dash.time, "time", lambda: now)
    dash.state["alpha"] = fake_entry("alpha")
    step = dash.chart_bucket_s(300)
    origin = dash._bucket_origin(now, 300, step)
    dash.router_state["routing"] = {
        "probe_history": {
            "nim/z-ai/glm-5.3-flash": [
                {"checked_ts": origin + 2, "tps": 10, "ttft_ms": 100},
                {"checked_ts": origin + 3, "tps": 20, "ttft_ms": 300},
            ],
            "playground/moonshotai/kimi-k3.1-pro": [
                {"checked_ts": origin + 2, "tps": 40, "ttft_ms": 900},
            ],
        },
        "nim": {
            "configured": True, "accounts": 0,
            "models": ["nim/z-ai/glm-5.3-flash"], "models_state": {},
        },
    }
    stats = dash.api_stats(300)
    providers = {provider["id"]: provider for provider in stats["providers"]}
    nim = providers["nim"]["models"][0]["probe_metrics"]
    playground = providers["playground"]["models"][0]["probe_metrics"]
    assert nim["tps_window"] == 15
    assert nim["ttft_ms"] == 200 and nim["ttft_samples"] == 2
    assert playground["tps_window"] == 40
    assert playground["ttft_ms"] == 900 and playground["ttft_samples"] == 1
    assert providers["nim"]["probe_metrics"] == nim
    assert providers["playground"]["probe_metrics"] == playground
    # Provider aggregation averages same-bucket TPS, then the global layer
    # repeats that operation over providers. TTFT remains sample-weighted.
    assert stats["probe_metrics"]["tps_window"] == 27.5
    assert stats["probe_metrics"]["ttft_ms"] == pytest.approx(1300 / 3)
    assert stats["probe_metrics"]["ttft_samples"] == 3
    assert stats["probe_metrics"]["series"]["tps"] == [[origin, 27.5]]
    assert stats["probe_metrics"]["series"]["ttft"] == [
        [origin, pytest.approx(1300 / 3), 3]
    ]
    # Probe data never creates or changes business history.
    assert stats["metrics"]["tps_window"] is None
    assert stats["metrics"]["ttft_ms"] is None
    assert stats["metrics"]["series"]["tps"] == []
    assert stats["metrics"]["series"]["ttft"] == []


def test_probe_window_filters_missing_and_out_of_range_samples(dash) -> None:
    now = 2_000_000.0
    samples = [
        {"checked_ts": now - 301, "tps": 999, "ttft_ms": 999},
        {"checked_ts": now + 1, "tps": 999, "ttft_ms": 999},
        {"checked_ts": now - 10, "tps": None, "ttft_ms": None},
        {"checked_ts": now - 9, "tps": float("nan"), "ttft_ms": "bad"},
        {"checked_ts": now - 8, "tps": 0, "ttft_ms": 0},
    ]
    metrics = dash.probe_window(samples, now, 300)
    assert metrics["tps_window"] == 0
    assert metrics["ttft_ms"] == 0 and metrics["ttft_samples"] == 1
    assert dash.probe_window([], now, 300) == {
        "tps_window": None, "ttft_ms": None, "ttft_samples": 0,
        "series": {"tps": [], "ttft": []},
    }


def test_api_stats_aggregates_opencode_go_provider(dash, monkeypatch) -> None:
    now = float(int(time.time()))
    monkeypatch.setattr(dash.time, "time", lambda: now)
    model = "opencode-go/deepseek-v4.1-flash"
    dash.router_state["routing"] = {
        "inflight": {}, "overflow_routes": 0,
        "prompt_tokens_total": 0, "cached_tokens_total": 0,
        "routes_total": 0,
        "probe_history": {
            model: [{"checked_ts": now - 1, "tps": 12.5, "ttft_ms": 310}],
        },
        "probes": {
            model: {
                "status": "healthy", "target": "@account-1",
                "tps": 12.5, "ttft_ms": 310, "checked_age_s": 8,
                "stale": False, "error": None,
            },
        },
        "opencode_go": {
            "configured": True, "accounts": 1,
            "models": [model],
            "labels": {model: "Synced DeepSeek Label"},
            "routes_total": 0, "sticky_routes": 0,
            "models_state": {
                model: {
                    "inflight": 0, "routes_total": 0, "sticky_routes": 0,
                    "accounts": {
                        "account-1": {
                            "inflight": 0, "prompt_tokens_total": 20,
                            "completion_tokens_total": 10,
                            "cached_tokens_total": 2,
                            "requests_total": 1, "errors_total": 0,
                            "routes_total": 0, "sticky_routes": 0,
                            "last_error": None, "last_error_age_s": None,
                        },
                    },
                },
            },
        },
    }
    dash.record_router_sample(dash.router_state["routing"], now)
    scope = f"opencode-go|{model}|account-1"
    dash.record_scope_sample(scope, now - 1, {
        "prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0,
        "requests": 0, "errors": 0,
    }, 0)
    dash.record_scope_sample(scope, now, {
        "prompt_tokens": 20, "completion_tokens": 10, "cached_tokens": 2,
        "requests": 1, "errors": 0,
    }, 0)
    stats = dash.api_stats()
    providers = {p["id"]: p for p in stats["providers"]}
    assert list(providers) == ["opencode-go", "playground"]
    go = providers["opencode-go"]
    assert go["label"] == "OpenCode Go"
    assert go["account_kind"] == "credential"
    assert go["accounts"] == 1
    assert go["models"][0]["id"] == model
    assert go["models"][0]["label"] == "Synced DeepSeek Label"
    assert go["models"][0]["account_kind"] == "credential"
    assert [leaf["id"] for leaf in go["models"][0]["leaves"]] == ["account-1"]
    assert go["models"][0]["probe"]["target"] == "@account-1"
    assert go["probe_metrics"]["tps_window"] == 12.5
    assert go["probe_metrics"]["ttft_ms"] == 310
    assert go["probe_metrics"]["ttft_samples"] == 1
    assert stats["probe_metrics"]["tps_window"] == 12.5
    assert go["metrics"]["requests_window"] == 1
    dash.consume_usage_events({"ok": True, "generation": "test", "first_seq": 1,
                               "seq": 1, "dropped": 0, "events": [{
        "provider": "opencode-go", "model": model, "account": "account-1",
        "start_ts": now - 1, "end_ts": now, "stream": True,
        "first_token_ts": now - 1, "completion_tokens": 10,
    }]})
    stats = dash.api_stats(1)
    go = {p["id"]: p for p in stats["providers"]}["opencode-go"]
    assert go["metrics"]["tokens_window"] == {
        "input": 20, "output": 10, "cached": 2,
    }
    assert stats["totals"]["tps_10s"] == pytest.approx(1.0)
    assert stats["totals"]["api_accounts"] == 1


def test_nim_dynamic_labels_prefer_router_and_keep_builtin_fallback(dash) -> None:
    synced = "nim/z-ai/glm-5.3-flash"
    manual = "nim/vendor/manual-model"
    dash.router_state["routing"] = {
        "nim": {
            "configured": True, "accounts": 0,
            "models": [synced, manual, "nim/moonshotai/kimi-k3.1-pro"],
            "labels": {synced: "上游同步 GLM 名称"},
            "models_state": {},
        },
    }
    nim = next(
        provider for provider in dash.api_stats()["providers"]
        if provider["id"] == "nim"
    )
    assert [model["label"] for model in nim["models"]] == [
        "上游同步 GLM 名称", manual, dash.NIM_MODEL_LABELS[
            "nim/moonshotai/kimi-k3.1-pro"
        ],
    ]


def test_window_options_and_empty_window(dash) -> None:
    assert list(dash.WINDOW_OPTIONS) == [
        1, 10, 60, 300, 600, 1800, 3600, 7200, 21600, 43200, 86400, 172800,
    ]
    assert dash.WINDOW_OPTIONS[300] == "5min"
    assert dash.WINDOW_OPTIONS[600] == "10min"
    assert len(set(dash.WINDOW_OPTIONS.values())) == len(dash.WINDOW_OPTIONS)
    assert dash.DEFAULT_WINDOW_S == 300
    assert dash.chart_bucket_s(172800) == 1800
    empty = dash.scope_window(["missing"], 1000.0, 172800)
    assert empty["tps_window"] is None
    assert empty["requests_window"] == 0
    assert all(not points for points in empty["series"].values())


@pytest.mark.parametrize("window", [1, 60, 300, 1800, 3600, 172800])
def test_chart_buckets_use_stable_time_grid(dash, window: int) -> None:
    now = 2_000_000.25
    step = dash.chart_bucket_s(window)
    origin = dash._bucket_origin(now, window, step)
    assert origin % step == 0
    assert origin <= now - window < origin + step
    assert dash._bucket_origin(now + 0.5, window, step) == origin


@pytest.mark.parametrize("window", [300, 1800])
def test_raw_chart_buckets_do_not_move_between_refreshes(dash, window: int) -> None:
    now = 2_000_000.25
    dash._scope_rows["a"] = deque([
        [now - 60, 10, 20, 5, 1, 0, 0],
        [now - 59, 10, 20, 5, 1, 0, 0],
    ])
    before = dash._scope_buckets(["a"], now, window)
    assert dash._scope_buckets(["a"], now + 0.5, window) == before
    assert dash._scope_buckets(["a"], now + 2.5, window) == before


def test_minute_chart_buckets_do_not_move_between_refreshes(dash) -> None:
    now = 2_000_000.25
    dash._scope_minutes["a"] = deque([
        [int((now - 1800) // 60) * 60, 2, 20, 10, 5, 1, 0],
    ])
    before = dash._scope_buckets(["a"], now, 3600)
    assert dash._scope_buckets(["a"], now + 0.5, 3600) == before
    assert dash._scope_buckets(["a"], now + 2.5, 3600) == before


def test_left_edge_never_merges_real_buckets_or_decays_tps(dash) -> None:
    window = 3600
    now = 2_000_000.25
    dash._scope_started["edge"] = now - window - 120
    for ts in (now - window + 1, now - window + 40):
        dash._scope_minutes.setdefault("edge", deque()).append([
            int(ts // 60) * 60, 0, 20, 10, 0, 1, 0,
        ])
    before = dash.scope_window(["edge"], now, window)
    after = dash.scope_window(["edge"], now + 20, window)
    second_bucket = before["series"]["requests_hourly"][1][0]
    assert {r[0]: r[1:] for r in after["series"]["requests_hourly"]}[second_bucket] == [1, 0]
    assert before["requests_window"] == after["requests_window"] == 2
    for offset in (0, 1, 5, 20):
        result = dash.scope_window(["edge"], now + offset, window)
        tps = dict(result["series"]["tps"])[second_bucket]
        assert tps == round(10 / dash.chart_bucket_s(window), 3)


def test_scope_window_minutes_gauges_and_point_limit(dash) -> None:
    now = 2_000_000.0
    minute = int(now // 60) * 60
    dash._scope_started["a"] = now - 172800
    dash._scope_minutes["a"] = deque(maxlen=dash.MINUTE_HISTORY_LEN)
    dash._scope_minutes["a"].extend(
        [minute - 172800 + i * 60, 7, 2, 3, 1, 1, 0]
        for i in range(2881)
    )
    dash._scope_rows["a"] = deque([[now, 0, 0, 0, 0, 0, 5]])
    result = dash.scope_window("a", now, 172800)
    assert result["tokens_window"] == {"input": 5762, "output": 8643, "cached": 2881}
    assert result["requests_window"] == 2881
    assert result["cache_rate"] == 0.5
    assert result["tps_window"] == 0.05
    assert result["inflight"] == 5  # real-time gauge, not a sum of minute gauges
    assert result["series"]["active"][-1][1] == 7
    assert all(len(points) <= dash.MAX_CHART_POINTS + 1
               for points in result["series"].values())
    # The intersecting edge minute stays whole in its own off-canvas slot;
    # genuine historical buckets retain their original values.
    assert result["series"]["tokens_hourly"][0][1:] == [54, 81]
    assert result["series"]["tokens_hourly"][1][1:] == [60, 90]
    # A refresh inside the same absolute-time bucket changes nothing.
    assert dash.scope_window("a", now + 1, 172800)["series"] == result["series"]


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_chart_clips_stale_edge_without_merging_history(dash) -> None:
    page = dash.PAGE
    begin = page.index("    const bucketS =", page.index("function drawCells("))
    end = page.index("    const enough =", begin)
    script = """
let DATA={now:2000,window:{bucket_s:38}};
function windowSeconds() { return 3600; }
const c={points:[[-2000,54,81],[0,60,90],[38,60,90]],color:"blue"};
""" + page[begin:end] + r"""
const line=lines[0];
if (line.values.length !== 2 || line.values[0][0] !== 0 || line.values[1][0] !== 38) {
  throw new Error(`stale edge was merged instead of clipped: ${JSON.stringify(line.values)}`);
}
"""
    subprocess.run(["node", "-e", script], check=True)


def test_bucket_metric_semantics(dash) -> None:
    now = 2_000_000.0
    dash._scope_started["a"] = now - 300
    dash._scope_rows["a"] = deque([
        [now - 2, 10, 20, 5, 1, 0, 1],
        [now - 1, 30, 60, 15, 2, 1, 3],
    ])
    result = dash.scope_window(["a"], now, 300)
    series = result["series"]
    bucket = int((now - 1) // 4) * 4
    assert series["tps"] == [[bucket, 10.0]]
    assert series["active"] == [[bucket, 3]]
    assert series["cache"] == [[bucket, 25.0]]
    assert series["tokens_hourly"] == [[bucket, 80, 40]]
    assert series["requests_hourly"] == [[bucket, 3, 1]]
    assert result["tokens_window"] == {"input": 80, "output": 40, "cached": 20}
    assert result["requests_window"] == 3 and result["errors_window"] == 1


def test_overflow_buckets_sum_new_routes(dash) -> None:
    now = 2_000_000.0
    dash.router_history.extend([
        [now - 2, 0, None, 2],
        [now - 1, 0, None, 3],
    ])
    assert dash._overflow_series(now, 300) == [[int((now - 1) // 4) * 4, 5]]


def test_scope_window_cache_source_and_gauge_aggregation(dash) -> None:
    now = 7200.0
    dash._scope_started.update({"node": now - 3600, "router": now - 3600})
    dash._scope_minutes["node"] = deque([[7170, 2, 500, 50, 0, 3, 1]])
    dash._scope_minutes["router"] = deque([[3600, None, 100, 20, 20, 1, 0]])
    result = dash.scope_window(["node"], now, 3600, cache_from=["router"])
    # A dedicated cache source must not inherit the node's 500 input tokens.
    assert result["cache_rate"] == 0.2
    assert result["tokens_window"] == {"input": 500, "output": 50, "cached": 0}
    cache = result["series"]["cache"]
    assert len(cache) == 1 and cache[0][0] % dash.chart_bucket_s(3600) == 0
    assert cache[0][1] == 20.0
    assert result["inflight"] is None  # stale raw gauges never leak into realtime

    dash._scope_rows["a"] = deque([
        [now - 1, 10, 20, 5, 1, 0, 1],
        [now, 10, 20, 5, 1, 0, 3],
    ])
    dash._scope_rows["b"] = deque([
        [now - 1, 10, 20, 5, 1, 0, 2],
        [now, 10, 20, 5, 1, 0, 4],
    ])
    raw = dash.scope_window(["a", "b"], now, 60)
    assert raw["inflight"] == 7  # newest sample per account, then sum accounts
    assert raw["series"]["active"][-1][1] == 7
    assert raw["tokens_window"]["input"] == 80


def test_scope_window_counter_reset_and_actual_coverage(dash, monkeypatch) -> None:
    now = 10_000.0
    dash.record_scope_sample("reset", now - 1, {
        "prompt_tokens": 100, "completion_tokens": 50, "cached_tokens": 10,
        "requests": 10, "errors": 2,
    }, 1)
    dash.record_scope_sample("reset", now, {
        "prompt_tokens": 1, "completion_tokens": 1, "cached_tokens": 0,
        "requests": 0, "errors": 0,
    }, 0)
    result = dash.scope_window("reset", now, 60)
    assert result["requests_window"] == 0
    assert result["tokens_window"]["input"] == 0
    assert result["inflight"] == 0
    # A reset discards the old epoch; later samples count only new requests.
    dash.record_scope_sample("reset", now + 1, {
        "prompt_tokens": 2, "completion_tokens": 2, "cached_tokens": 0,
        "requests": 1, "errors": 1,
    }, 0)
    result = dash.scope_window("reset", now + 1, 60)
    assert result["requests_window"] == 1
    assert result["errors_window"] == 1
    # Each field still ignores a partial counter reset, never a negative delta.
    dash.record_scope_sample("reset", now + 2, {
        "prompt_tokens": 3, "completion_tokens": 3, "cached_tokens": 0,
        "requests": 2, "errors": 0,
    }, 0)
    result = dash.scope_window("reset", now + 2, 60)
    assert result["requests_window"] == 2
    assert result["errors_window"] == 1
    monkeypatch.setattr(dash.time, "time", lambda: now + 100)
    stats = dash.api_stats(172800)
    assert stats["window"]["coverage_s"] == 101
    assert stats["window"]["bucket_s"] == 1800
    assert dash.api_stats("not-a-window")["window"]["seconds"] == 300


def test_first_router_snapshot_establishes_counter_epoch(dash) -> None:
    dash.record_scope_sample(
        "opencode-go|opencode-go/deepseek-v4.1-flash|account-1",
        10_000.0,
        {"requests": 2, "ttft_ms_total": 300, "ttft_samples_total": 1},
        0,
        source_uptime=100.0,
        baseline=True,
    )
    assert dash.scope_window(
        ["opencode-go|opencode-go/deepseek-v4.1-flash|account-1"],
        10_000.0,
        60,
    )["requests_window"] == 0


def test_dynamic_api_scope_counts_its_first_observed_business_totals(dash) -> None:
    scope = "opencode-go|opencode-go/deepseek-v4.1-flash|account-1"
    now = 10_000.0
    dash.record_scope_sample(
        "opencode-go|opencode-go/hy4-flash-free|account-1",
        now, {"requests": 2, "ttft_ms_total": 300, "ttft_samples_total": 1},
        0, source_uptime=100.0, baseline=True,
    )
    dash.record_scope_sample(
        scope, now + 1,
        {
            "prompt_tokens": 70, "completion_tokens": 43,
            "requests": 2, "errors": 0,
            "ttft_ms_total": 300, "ttft_samples_total": 1,
        },
        0, source_uptime=101.0, baseline=False,
    )
    dash.consume_usage_events({"ok": True, "first_seq": 1, "seq": 1,
                               "dropped": 0, "events": [{
        "provider": "opencode-go", "model": "opencode-go/deepseek-v4.1-flash",
        "account": "account-1", "start_ts": now, "end_ts": now + 1,
        "stream": True, "first_token_ts": now, "completion_tokens": 43,
    }]})
    result = dash.scope_window([scope], now + 1, 60)
    assert result["requests_window"] == 2
    assert result["errors_window"] == 0
    assert result["tokens_window"] == {"input": 70, "output": 43, "cached": 0}
    assert result["ttft_ms"] == 300
    assert result["ttft_samples"] == 1


def test_dynamic_scope_first_nonzero_totals_are_not_a_second_baseline(dash) -> None:
    scope = "opencode-go|opencode-go/deepseek-v4.1-flash|account-1"
    now = 10_000.0
    dash.record_scope_sample(
        scope, now, {"requests": 0, "ttft_ms_total": 0, "ttft_samples_total": 0},
        0, source_uptime=100.0, baseline=True,
    )
    dash.record_scope_sample(
        scope, now + 1,
        {"requests": 0, "ttft_ms_total": 0, "ttft_samples_total": 0},
        0, source_uptime=101.0, baseline=False,
    )
    dash.record_scope_sample(
        scope, now + 2,
        {
            "prompt_tokens": 70, "completion_tokens": 43,
            "requests": 2, "ttft_ms_total": 300, "ttft_samples_total": 1,
        },
        0, source_uptime=102.0, baseline=False,
    )
    result = dash.scope_window([scope], now + 2, 60)
    assert result["requests_window"] == 2
    assert result["tokens_window"]["input"] == 70
    assert result["ttft_ms"] == 300
    assert result["ttft_samples"] == 1


def test_dynamic_scope_in_new_router_epoch_still_starts_at_zero(dash) -> None:
    scope = "opencode-go|opencode-go/deepseek-v4.1-flash|account-1"
    now = 10_000.0
    dash.record_scope_sample(
        scope, now, {"requests": 2}, 0,
        source_uptime=100.0, baseline=True,
    )
    dash.record_scope_sample(
        scope, now + 1, {"requests": 3}, 0,
        source_uptime=1.0, baseline=True,
    )
    assert dash.scope_window([scope], now + 1, 60)["requests_window"] == 0


def test_scope_window_uptime_reset_starts_new_counter_epoch(dash) -> None:
    now = 10_000.0
    counters = {
        "prompt_tokens": 100, "completion_tokens": 50, "cached_tokens": 10,
        "requests": 10, "errors": 2,
    }
    dash.record_scope_sample("restart", now - 1, counters, 1, source_uptime=100.0)
    dash.record_scope_sample(
        "restart", now, {key: 0 for key in counters}, 0, source_uptime=0.0,
    )
    dash.record_scope_sample("restart", now + 1, {
        "prompt_tokens": 1, "completion_tokens": 1, "cached_tokens": 0,
        "requests": 1, "errors": 1,
    }, 0, source_uptime=1.0)
    result = dash.scope_window("restart", now + 1, 60)
    assert result["requests_window"] == 1
    assert result["errors_window"] == 1
    assert result["tokens_window"]["input"] == 1


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_aggregate_headlines_keep_provider_values_in_label_order(dash) -> None:
    page = dash.PAGE
    parts = []
    for start, end in (
        ("const fmt =", "function successRate("),
        ("const tokSum =", "const inputPoints ="),
        ("function cellHeadline(", "\nfunction renderAggregate("),
    ):
        begin = page.index(start)
        parts.append(page[begin:page.index(end, begin)])
    script = "\n".join(parts) + r"""
const g={requests_window:3,errors_window:1,tps_window:30,inflight:3,cache_rate:0.3,overflow_routes:4,tokens_window:{input:200,output:100}};
const nim={requests_window:1,errors_window:0,tps_window:10,inflight:1,cache_rate:0.1,tokens_window:{input:70,output:30}};
const go={requests_window:1,errors_window:0,tps_window:15,inflight:1,cache_rate:0.15,tokens_window:{input:80,output:40}};
const pg={requests_window:2,errors_window:1,tps_window:20,inflight:2,cache_rate:0.2,tokens_window:{input:130,output:70}};
const providers=[
  {short:"NIM",metrics:nim},
  {short:"Go",metrics:go},
  {short:"Playground",metrics:pg},
];
const expected={
  tps:"30.00 / 10.00 / 15.00 / 20.00",
  active:"3 / 1 / 1 / 2",
  cache:"30.0% / 10.0% / 15.0% / 20.0%",
  tokens:"300 / 100 / 120 / 200",
  requests:"全局 3 / 1 · NIM 1 / 0 · Go 1 / 0 · Playground 2 / 1",
};
for (const [key,want] of Object.entries(expected)) {
  const actual=cellHeadline(key,g,providers);
  if (actual !== want) throw new Error(`${key}: ${actual} !== ${want}`);
}
"""
    subprocess.run(["node", "-e", script], check=True)


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_aggregate_series_colors_match_their_legends(dash) -> None:
    page = dash.PAGE
    parts = []
    for start, end in (
        ("const GLOBAL_COLOR =", "function fmtTokens("),
        ("const seriesOf =", "const state ="),
        ("function legendHTML(", "\nfunction cellHTML("),
    ):
        begin = page.index(start)
        parts.append(page[begin:page.index(end, begin)])
    render = page[page.index("  const tokenLinesAggregate ="):]
    render = render[:render.index("  const cells =")]
    script = "\n".join(parts) + "\nfunction aggregateSeries(providers) {\n" + render + r"""
  return {tokenLinesAggregate, requestLinesAggregate, tokenLegend, requestLegend};
}
const nim={id:"nim",short:"NIM",style:PROVIDER_STYLE.nim,metrics:{series:{tokens_hourly:[[1000,70,30]],requests_hourly:[[1000,1,0]]}}};
const go={id:"opencode-go",short:"Go",style:PROVIDER_STYLE["opencode-go"],metrics:{series:{tokens_hourly:[[1000,80,40]],requests_hourly:[[1000,1,0]]}}};
const pg={id:"playground",short:"Playground",style:PROVIDER_STYLE.playground,metrics:{series:{tokens_hourly:[[1000,130,70]],requests_hourly:[[1000,2,1]]}}};
const providers=[nim,go,pg];
const aggregate = aggregateSeries(providers);
const expectedTokens=[
  ["NIM 输入",INPUT_COLOR],
  ["NIM 输出",OUTPUT_COLOR],
  ["Go 输入",GO_INPUT_COLOR],
  ["Go 输出",GO_OUTPUT_COLOR],
  ["Playground 输入",PG_INPUT_COLOR],
  ["Playground 输出",PG_OUTPUT_COLOR],
];
const expectedRequests=[
  ["NIM 非失败",SUCCESS_COLOR],
  ["NIM 错误",ERR_COLOR],
  ["Go 非失败",GO_SUCCESS_COLOR],
  ["Go 错误",GO_ERR_COLOR],
  ["Playground 非失败",PG_SUCCESS_COLOR],
  ["Playground 错误",PG_ERR_COLOR],
];
for (const [lines,expected,legend] of [
  [aggregate.tokenLinesAggregate(),expectedTokens,aggregate.tokenLegend],
  [aggregate.requestLinesAggregate(),expectedRequests,aggregate.requestLegend],
]) {
  if (lines.length !== expected.length) throw new Error("wrong series count");
  lines.forEach((line,i) => {
    const [name,color]=expected[i];
    if (line.name !== name || line.color !== color) {
      throw new Error(`${line.name}: ${line.color} does not match ${name}/${color}`);
    }
    if (!legend.includes(`background:${color}`) || !legend.includes(name)) {
      throw new Error(`legend does not match ${name}/${color}: ${legend}`);
    }
    if (line.alpha != null && !legend.includes(`background:${color};opacity:${line.alpha}`)) {
      throw new Error(`legend opacity does not match ${name}: ${legend}`);
    }
  });
}
"""
    subprocess.run(["node", "-e", script], check=True)


def test_overflow_uses_selected_window(dash) -> None:
    now = 2_000_000.0
    dash.router_history.extend([[now - 120, 0, None, 2], [now - 1, 0, None, 3]])
    dash.router_minutes.append([int((now - 7200) // 60) * 60, 0, 4])
    assert dash._overflow_series(now, 60) == [[now - 1, 3]]
    dash.router_minutes.append([int((now - 60) // 60) * 60, 0, 3])
    assert sum(v for _, v in dash._overflow_series(now, 7200)) == 7


def test_provider_settings_navigation_is_always_available(dash) -> None:
    html = dash.overview_page()
    assert 'Provider 设置</span>' in html
    assert '<span class="nav-icon" aria-hidden="true">N</span>' in html
    assert '<span class="nav-icon" aria-hidden="true">Go</span>' in html
    assert '<span class="nav-label">OpenCode Go</span>' in html
    assert 'p.id === "nim" ? `<a class="expand provider-settings-link"' in html
    assert 'p.id === "opencode-go" ? `<a class="expand provider-settings-link"' in html
    assert html.count('href="/opencode-go-settings.html"') == 2
    assert html.count('href="/nim-settings.html"') == 2
    go_settings = (ROOT / "reports" / "router" / "opencode-go-settings.html").read_text(
        encoding="utf-8"
    )
    assert 'href="/nim-settings.html" title="NIM API 设置"' in go_settings


def test_opencode_go_settings_is_a_standalone_static_page(dash) -> None:
    page = (ROOT / "reports" / "router" / "opencode-go-settings.html").read_bytes()
    html = page.decode("utf-8")
    assert 'id="api-key" type="password"' in html
    assert 'id="window-selector"' not in html
    assert "prototype" not in html
    assert "nim.apiKey" not in html
    assert 'nim.statsWindow' not in html
    assert '统一统计窗口' not in html
    assert '返回看板生效' not in html
    assert 'id="key-visibility" type="button" aria-pressed="false">显示新 Key</button>' in html
    assert "仅显示正在输入的新 Key；已保存的 Key 无法查看，也不会回显。" in html
    assert 'byId("key-visibility").disabled = state.busy || !byId("api-key").value;' in html
    assert 'byId("api-key").addEventListener("input"' in html
    assert 'id="provider-switch" type="button" role="switch"' in html
    assert 'id="model-select"' in html
    assert 'id="add-model"' in html
    assert 'id="sync-models" type="button" disabled' in html
    assert '>同步最新模型</button>' in html
    assert 'state.busy || !state.loaded || !state.keyConfigured' in html
    assert "请先保存 API Key，再同步账户可用模型" in html
    assert 'data-test-model=' in html
    assert 'data-delete-model=' in html
    assert 'fetch("/api/opencode-go/test"' in html
    assert 'action: "sync_models"' in html
    assert "let CATALOG = [];" in html
    assert '{"id": "deepseek-v4-pro"' not in html
    assert 'fetch("/api/opencode-go/settings"' in html
    assert 'XMLHttpRequest' not in html
    assert 'href="./index.html" data-dashboard-link' in html
    assert 'href="/#section-provider-opencode-go"' in html

    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_address[1]}"
        with urllib.request.urlopen(base + "/opencode-go-settings.html", timeout=5) as resp:
            assert resp.status == 200
            assert resp.headers.get_content_type() == "text/html"
            assert resp.headers["cache-control"] == "no-store"
            assert resp.read() == page
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_dashboard_forwards_only_loopback_go_settings(dash, monkeypatch) -> None:
    requests = []

    class FakeResponse:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b'{"key_configured":true,"models":[]}'

    def fake_urlopen(request, timeout):
        requests.append((request, timeout))
        assert request.full_url.startswith("http://127.0.0.1:8011/")
        assert "Authorization" not in request.headers
        return FakeResponse()

    monkeypatch.setattr(dash.urllib.request, "urlopen", fake_urlopen)
    status, result = dash.opencode_go_settings_action(None)
    assert status == 200 and result["key_configured"] is True
    status, _ = dash.opencode_go_settings_action({
        "action": "save_key", "api_key": "fake-test-key",
    })
    status, _ = dash.opencode_go_settings_action(
        {"model": "opencode-go/deepseek-v4.1-flash"},
        "/control/opencode-go/test",
    )
    assert status == 200
    assert requests[0][0].method == "GET"
    assert requests[1][0].method == "POST"
    assert requests[0][1] == requests[1][1] == requests[2][1] == 30
    assert json.loads(requests[1][0].data) == {
        "action": "save_key", "api_key": "fake-test-key",
    }
    assert requests[2][0].full_url.endswith("/control/opencode-go/test")
    assert json.loads(requests[2][0].data) == {
        "model": "opencode-go/deepseek-v4.1-flash",
    }


def test_dashboard_forwards_nim_routes_with_independent_timeouts(dash, monkeypatch) -> None:
    requests = []

    class FakeResponse:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b'{"managed":true,"keys":[],"models":[],"catalog":[]}'

    def fake_urlopen(request, timeout):
        requests.append((request, timeout))
        assert request.full_url.startswith("http://127.0.0.1:8011/control/nim/")
        assert "Authorization" not in request.headers
        assert request.get_header("Origin") is None
        return FakeResponse()

    monkeypatch.setattr(dash.urllib.request, "urlopen", fake_urlopen)
    status, result = dash.nim_settings_action(None)
    assert status == 200 and result["managed"] is True
    status, _ = dash.nim_settings_action({
        "action": "add_key", "api_key": "fake-test-key",
    })
    status, _ = dash.nim_settings_action({
        "model": "nim/z-ai/glm-5.3-flash", "account": "account-2",
    }, "/control/nim/test")
    status, _ = dash.nim_settings_action(
        {"label": "account-2"}, "/control/nim/test-key",
    )
    assert [request.method for request, _ in requests] == ["GET", "POST", "POST", "POST"]
    assert [timeout for _, timeout in requests] == [45, 45, 300, 45]
    assert [request.full_url for request, _ in requests] == [
        dash.ROUTER_BASE + "/control/nim/settings",
        dash.ROUTER_BASE + "/control/nim/settings",
        dash.ROUTER_BASE + "/control/nim/test",
        dash.ROUTER_BASE + "/control/nim/test-key",
    ]
    assert json.loads(requests[1][0].data) == {
        "action": "add_key", "api_key": "fake-test-key",
    }
    assert json.loads(requests[2][0].data) == {
        "model": "nim/z-ai/glm-5.3-flash", "account": "account-2",
    }
    status, _ = dash.nim_settings_action(None, "/control/nim/unknown")
    assert status == 404 and len(requests) == 4


def test_dashboard_settings_forwards_errors_and_live_status(dash, monkeypatch) -> None:
    seen = []

    def fake_action(payload):
        seen.append(payload)
        if payload is None:
            return 200, {"key_configured": False, "active": False, "models": []}
        return 503, {"error": {"message": "router offline"}}

    monkeypatch.setattr(dash, "opencode_go_settings_action", fake_action)
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/api/opencode-go/settings", timeout=5) as resp:
            assert resp.status == 200
            assert resp.headers["cache-control"] == "no-store"
            assert json.load(resp)["key_configured"] is False
        request = urllib.request.Request(
            base + "/api/opencode-go/settings",
            data=b'{"action":"set_enabled","enabled":false}',
            headers={"content-type": "application/json"},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as exc:
            urllib.request.urlopen(request, timeout=5)
        assert exc.value.code == 503
        assert json.load(exc.value)["error"]["message"] == "router offline"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert seen == [None, {"action": "set_enabled", "enabled": False}]


def test_nim_settings_http_routes_forward_status_and_payload(dash, monkeypatch) -> None:
    seen = []

    def fake_action(payload, path="/control/nim/settings"):
        seen.append((path, payload))
        if payload is not None and payload.get("action") == "sync_models":
            return 409, {"error": {"message": "sync already running"}}
        return 200, {"ok": True}

    monkeypatch.setattr(dash, "nim_settings_action", fake_action)
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/api/nim/settings", timeout=5) as resp:
            assert resp.status == 200 and json.load(resp)["ok"] is True
            assert resp.headers["cache-control"] == "no-store"
        for path, payload in (
            ("/api/nim/settings", {"action": "add_model", "model": "z-ai/glm-5.3-flash"}),
            ("/api/nim/test", {"model": "nim/z-ai/glm-5.3-flash"}),
            ("/api/nim/test-key", {"label": "account-1"}),
        ):
            request = urllib.request.Request(
                base + path, data=json.dumps(payload).encode(),
                headers={"content-type": "application/json"}, method="POST",
            )
            with urllib.request.urlopen(request, timeout=5) as resp:
                assert json.load(resp)["ok"] is True
        request = urllib.request.Request(
            base + "/api/nim/settings", data=b'{"action":"sync_models"}',
            headers={"content-type": "application/json"}, method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request, timeout=5)
        assert caught.value.code == 409
        assert json.load(caught.value)["error"]["message"] == "sync already running"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert seen == [
        ("/control/nim/settings", None),
        ("/control/nim/settings", {"action": "add_model", "model": "z-ai/glm-5.3-flash"}),
        ("/control/nim/test", {"model": "nim/z-ai/glm-5.3-flash"}),
        ("/control/nim/test-key", {"label": "account-1"}),
        ("/control/nim/settings", {"action": "sync_models"}),
    ]


def test_nim_key_rate_limit_status_and_credential_metadata_survive_proxy(
    dash, monkeypatch,
) -> None:
    def fake_action(payload, path="/control/nim/test-key"):
        assert path == "/control/nim/test-key"
        assert payload == {"label": "account-1"}
        return 429, {"error": {
            "message": "NIM API Key was accepted, but the test was rate limited",
            "type": "rate_limit_error", "code": "key_test_rate_limited",
            "credential_valid": True,
        }}

    monkeypatch.setattr(dash, "nim_settings_action", fake_action)
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        request = urllib.request.Request(
            base + "/api/nim/test-key", data=b'{"label":"account-1"}',
            headers={"content-type": "application/json"}, method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request, timeout=5)
        assert caught.value.code == 429
        error = json.load(caught.value)["error"]
        assert error["code"] == "key_test_rate_limited"
        assert error["credential_valid"] is True
        assert "invalid" not in error["message"].lower()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_context7_cache_page_uses_real_api(dash) -> None:
    html = dash.CONTEXT7_CACHE_PAGE.read_text(encoding="utf-8")
    assert 'fetchJson("/api/context7-cache/summary")' in html
    assert 'fetchJson("/api/context7-cache/entries?limit=1000")' in html
    assert 'fetchJson("/api/context7-cache/events?limit=100")' in html
    assert 'params.get("demo") !== "1"' in html
    assert "function simulateRequest" in html
    script = html.split("<script>", 1)[1].split("</script>", 1)[0]
    subprocess.run(["node", "--check"], input=script, text=True, check=True)


def test_context7_cache_http_routes(dash, monkeypatch) -> None:
    seen = []

    def fake_api(kind, query=""):
        seen.append((kind, query))
        if kind == "summary":
            return 200, {"ok": True, "entries": 0}
        return 200, {"ok": True, "items": []}

    monkeypatch.setattr(dash, "context7_cache_api", fake_api)
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/context7-cache.html", timeout=5) as resp:
            assert resp.status == 200
            assert "Context7 文档缓存" in resp.read().decode("utf-8")
        with urllib.request.urlopen(base + "/api/context7-cache/summary", timeout=5) as resp:
            assert resp.status == 200
            assert json.load(resp) == {"ok": True, "entries": 0}
        assert seen == [("summary", "")]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_nim_settings_is_a_standalone_static_page(dash) -> None:
    page = (ROOT / "reports" / "router" / "nim-settings.html").read_bytes()
    html = page.decode("utf-8")
    assert 'id="api-key" type="password"' in html
    assert 'id="key-list"' in html and 'data-test-key=' in html
    assert 'action: "add_key", api_key: input.value' in html
    assert 'action: "delete_key", label' in html
    assert 'action: "clear_keys"' in html
    assert 'action: "add_model", model: id' in html
    assert 'action: "delete_model", model: id' in html
    assert 'action: "sync_models"' in html
    assert "snapshot.sync?.unlisted_models?.length" in html
    assert "snapshot.sync?.removed_models" not in html
    assert 'id="manual-model" type="text"' in html
    assert "nim/... 或上游模型 ID" in html
    assert "后续账号会按顺序重新编号" in html
    assert "@account-N 固定账号的客户端" in html
    assert "操作忙碌（HTTP 409）" in html
    assert 'id="model-select"' in html and "自动选择账号" in html
    assert 'payload.account = account' in html
    assert "上游未列出" in html
    assert 'requestJSON("/api/nim/settings"' in html
    assert 'requestJSON("/api/nim/test"' in html
    assert 'requestJSON("/api/nim/test-key"' in html
    assert "result.model_count == null" in html
    assert "凭证验证通过" in html
    assert "Array.isArray(snapshot.keys)" in html
    assert "Array.isArray(snapshot.models)" in html
    assert "Array.isArray(snapshot.catalog)" in html
    assert "result?.error?.message" in html
    assert "state.busy" in html
    assert "provider-switch" not in html and 'role="switch"' not in html
    assert "nim.apiKey" not in html
    assert 'localStorage.setItem("nim.sidebarCollapsed"' in html
    assert html.count("localStorage.") == 2

    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_address[1]}"
        with urllib.request.urlopen(base + "/nim-settings.html", timeout=5) as resp:
            assert resp.status == 200
            assert resp.headers.get_content_type() == "text/html"
            assert resp.headers["cache-control"] == "no-store"
            assert resp.read() == page
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_provider_settings_scripts_are_valid(dash) -> None:
    for path in (dash.OPENCODE_GO_SETTINGS_PAGE, dash.NIM_SETTINGS_PAGE):
        html = path.read_text(encoding="utf-8")
        script = html.split("<script>", 1)[1].split("</script>", 1)[0]
        subprocess.run(["node", "--check"], input=script, text=True, check=True)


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
            assert "playground/moonshotai/kimi-k3.1-pro@ph01" in html
            # hierarchical dashboard structure
            assert "aggregate-table" in html
            assert "nim/z-ai/glm-5.3-flash" in html
            assert "@account-2" in html
            assert ".aggregate-trends .metrics { grid-template-columns: repeat(2" in html
            assert ".metrics .trend { display: block; width: 100%; height: 140px;" in html
            assert "shortDateTime" in html
            assert ".metrics .trend.is-empty" in html
            assert ".aggregate-panel.is-charts-only > .table-wrap { display: none; }" in html
            assert 'classList.toggle("is-charts-only", state.openTrends)' in html
            assert "function accountNote" in html
            assert "限流中" in html
            # Model metrics are nested but their chart series are top-level.
            assert 'nimCells(m.metrics || {}, "model", p.label)' in html
            assert 'pgCells(m.metrics || {}, "model", m.id)' in html
            assert 'const seriesOf = m => (m && (m.series || (m.metrics && m.metrics.series))) || {};' in html
            assert '(m.series || {})' not in html
            assert 'leaf.series' not in html
            # Single hourly buckets must survive the drawing normalization.
            assert "alwaysVisible: l.alwaysVisible" in html
            assert "const {ctx} = prepare(canvas);" in html
            assert "t0 === t1 ? left + plotW / 2" in html
            assert "shortTime(ts, t1 - t0 <= 180)" in html
            assert "drawStackedBars(cv, lines, opts)" in html
            # Standalone fallbacks remain, while the overview uses shared hover.
            assert html.count("showChartTooltip(canvas, event,") >= 2
            assert "window.redrawUnifiedHover" in html
            assert "unified-chart-overlay" in html
            assert 'canvas.onmouseleave = () => hideChartTooltip(canvas)' in html
            assert 'role", "tooltip"' in html
            assert 'drawTtftSpark(tr.querySelector("canvas.spark"), seriesOf(m).tps, seriesOf(m).ttft, metrics)' in html
            assert "const next = base + part.value" in html
            assert "Math.max(0, r[1] - r[2])" in html
            assert "堆叠柱状图" in html
            assert "const cumulative = Boolean(opts.cumulative);" in html
            assert "right = cumulative ? 52 : 18" in html
            assert "柱：TPS · 紫线：TTFT（按样本数加权，无样本不补零）" in html
            assert "桶末各节点并发之和（非采样累加）" in html
            assert "桶内缓存输入 / 总输入（按 Tokens 加权）" in html
            assert "桶内新增转移次数之和" in html
            assert "柱：桶内输入/输出 Tokens 之和" in html
            assert "柱：桶内接收请求/失败之和" in html
            assert "comboLegend(true)" in html
            assert "comboLegend(false)" in html
            assert "ctx.setLineDash([6, 4])" in html
            assert "ctx.globalAlpha = part.alpha" in html
            assert "Math.floor(availableW * 0.72)" in html
            assert "Math.min(28, Math.max(1" in html
            assert "if (part.value <= 0)" in html
            assert "柱：桶内接收请求/失败之和 · 线：累计（右轴）" in html
            assert "running += row.parts.reduce" in html
            assert 'if (c.chartType === "line") drawLines(cv, lines, opts);' in html
            assert 'fixedMax: 100, chartType: "line"' in html
            assert 'currentFmt: fmtInt, chartType: "line"' in html
            assert "const ticks = roundedTicks ? Math.min(4, max) : 4;" in html
            assert "ctx.measureText(label).width" in html
            assert "nearest = {d, bar}" in html
            assert "part.name ? `${part.name} · ` " in html
            assert "nearest.color.label" not in html
            # Left navigation follows the live provider/model topology.
            assert 'aria-label="看板区域导航"' in html
            assert 'href="#overview"' in html
            assert 'href="#connection-guide"' in html
            assert 'id="provider-nav"' in html
            assert "renderProviderNav(data.providers)" in html
            assert 'id="${sectionId("provider", p.id)}"' in html
            assert 'id="${sectionId("model", m.scope)}"' in html
            assert 'classList.toggle("nav-collapsed", collapsed)' in html
            assert 'classList.toggle("mobile-open", open)' in html
            assert "toggleProvider(provider.dataset.provider)" in html
            # One global selector controls every summary and trend.
            assert 'id="window-selector" aria-label="统一统计窗口"' in html
            window_options = html.split(
                'id="window-selector"', 1
            )[1].split("</select>", 1)[0]
            assert window_options.count("<option value=") == 12
            assert '<option value="300" selected>5min</option>' in html
            assert '<option value="600">10min</option>' in html
            assert '<option value="172800">48h</option>' in html
            assert '已完成请求 / 错误' not in html
            assert '请求 / 错误' in html
            assert '已接收请求 / 其中失败；实时上游流另列' in html
            assert '全局 ${fmtInt(g.requests_window)} / ${fmtInt(g.errors_window)}' in html
            assert 'data-ps="active-races"' in html
            assert 'data-ps="active-lanes"' in html
            assert 'data-ps="active-streams"' in html
            assert '客户端请求（竞速） · 实时' in html
            assert '竞速 lane · 实时' in html
            assert '上游流 · 实时' in html
            assert 'Router 竞速指标不可用；不以 wrapper 流代替' in html
            assert '客户端请求 ${job.completed}/${total}' in html
            assert 'providers.map(p => ` · ${p.short} ${fmtInt(p.metrics.requests_window)} / ${fmtInt(p.metrics.errors_window)}`)' in html
            assert '<option value="900">' not in html
            assert "fetch(`/api/stats?view=compact&window=${selectedWindow}`" in html
            assert 'localStorage.setItem("nim.statsWindow"' in html
            assert "document.hidden || requestController" in html
            assert 'addEventListener("visibilitychange"' in html
            assert "setInterval(tick, 2000)" in html
            assert "未积累部分不计为零" in html
            assert "tps_window" in html and "requests_window" in html
            # Unified-route probes add one fixed row and two columns.
            assert "TPS 检测" in html and "TTFT" in html
            assert "自动路由" in html
            assert "probeRowHTML" in html and "updateProbeRow" in html
            assert "nodeIdlePresentation" in html and "nodeStatusHTML" in html
            assert "queueOf" in html and "queueBadge" in html
            assert "effectiveOccupancy" in html and "probeBadge" in html
            assert "wrapperQueueState" in html and "wrapperQueueBadge" in html
            assert "节点排队" in html
            assert "router 全局排队" in html
            assert "已冻结" in html and "冻结未启用" in html
            assert "冻结功能已停用" in html and "状态未上报" in html
            assert 'class="idle-state ${idle.kind}"' in html
            # Stage timings remain in the raw API, not the dashboard table.
            assert "probeTimingText" not in html and "probe-timings" not in html
            assert "自动路由业务请求聚合" in html and "不含 probe" in html
            assert "业务窗口聚合" in html and "业务 · 样本加权" in html
            assert "Do not leave expanded legends visible until the next polling tick." in html
            assert "__TTFT_CHARTS__" not in html
            assert 'chartType: "ttftCombo"' in html
            assert 'data-right-axis", "TTFT ms / s"' in html
            assert "ttftSeries[0]" in html
            assert 'c.lines || [{name: "TPS"' in html
            assert "drawTtftCombo(cv, lines, c.ttftPoints || [], opts)" in html
            assert "TPS + TTFT 趋势" in html
            assert "TTFT 实测" not in html
            assert 'ttft: NIM_TTFT_COLOR' in html
            assert 'ttft: GO_TTFT_COLOR' in html
            assert 'ttft: PG_TTFT_COLOR' in html
            assert "ttftSamplePoints.length" in html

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

        # The compact UI API preserves the provider/leaf data used to render.
        with urllib.request.urlopen(base + "/api/stats?view=compact", timeout=5) as resp:
            compact = json.load(resp)
            assert compact["instances"] == []
            assert compact["totals"]["instances"] == 1
            leaf = compact["providers"][0]["models"][0]["leaves"][0]
            assert "tps" in leaf["metrics"]["series"]
            assert leaf["config"]["port"] == "8000"
            assert "history" not in leaf and "series" not in leaf

        # The API honors the same window parameter and falls back safely.
        with urllib.request.urlopen(base + "/api/stats?window=172800", timeout=5) as resp:
            assert json.load(resp)["window"]["bucket_s"] == 1800
        with urllib.request.urlopen(base + "/api/stats?window=900", timeout=5) as resp:
            assert json.load(resp)["window"]["seconds"] == 300
        with urllib.request.urlopen(base + "/api/stats?window=invalid", timeout=5) as resp:
            assert json.load(resp)["window"]["seconds"] == 300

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


def test_lifecycle_controls_are_rendered_and_forwarded(dash, monkeypatch) -> None:
    dash.control_state.update({
        "ok": True,
        "error": None,
        "models": [{
            "id": "playground/moonshotai/kimi-k3.1-pro",
            "label": "Kimi K3.1 Pro",
            "enabled": True,
            "phase": "degraded",
            "nodes": [
                {"id": "ph01", "label": "PH-01", "phase": "ready", "error": None},
                {"id": "vietnam01", "label": "VN-01", "phase": "blocked",
                 "error": "captcha stuck"},
            ],
            "operation": None,
        }, {
            "id": "playground/stepfun-ai/step-5-preview",
            "label": "Step 5 Preview",
            "enabled": False,
            "phase": "disabled",
            "nodes": [
                {"id": "ph01", "label": "PH-01", "phase": "disabled", "error": None},
            ],
            "operation": None,
        }],
    })
    seen: list[dict] = []

    def fake_action(payload):
        seen.append(payload)
        return 202, {"ok": True, "operation": {"id": "op-1"}}

    monkeypatch.setattr(dash, "control_action", fake_action)
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/", timeout=5) as resp:
            html = resp.read().decode("utf-8")
        assert 'data-model-lifecycle="${m.scope}"' in html
        assert "modelControlHTML" in html
        assert 'data-control-action="restart"' in html
        assert 'const canRestart = model.enabled && !active' in html
        assert "renderControl(data.control || {})" in html
        assert 'fetch("/api/control/models"' in html
        with urllib.request.urlopen(base + "/api/stats", timeout=5) as resp:
            stats = json.load(resp)
        assert stats["control"]["models"][0]["phase"] == "degraded"
        playground = next(
            p for p in stats["providers"] if p["id"] == "playground"
        )
        models = {m["id"]: m for m in playground["models"]}
        step = models["playground/stepfun-ai/step-5-preview"]
        assert step["leaves"] == []
        assert step["control"]["phase"] == "disabled"
        kimi = models["playground/moonshotai/kimi-k3.1-pro"]
        assert kimi["control"]["phase"] == "degraded"

        request = urllib.request.Request(
            base + "/api/control/models",
            data=json.dumps({"model": "x", "action": "disable"}).encode(),
            headers={"content-type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=5) as resp:
            result = json.load(resp)
            assert resp.status == 202
        assert result["ok"] is True
        assert seen == [{"model": "x", "action": "disable"}]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_node_idle_status_presentation(dash) -> None:
    page = dash.PAGE
    begin = page.index("function nodeIdlePresentation(")
    end = page.index("function nodeStatusHTML(", begin)
    script = page[begin:end] + r"""
const cases = [
  [{idle_freezer: {state: "frozen"}}, "frozen", "已冻结"],
  [{idle_freezer: {state: "active", is_keeper: true}}, "keeper", "活动 · keeper"],
  [{idle_freezer: {state: "active"}}, "active", "活动"],
  [{idle_freezer: {state: "disabled"}}, "off", "冻结功能已停用"],
  [{config: {freeze_enabled: true}}, "unknown", "状态未上报"],
  [{config: {freeze_enabled: false}}, "off", "冻结未启用"],
];
for (const [leaf, kind, label] of cases) {
  const actual = nodeIdlePresentation(leaf);
  if (actual.kind !== kind || actual.label !== label) {
    throw new Error(`${JSON.stringify(leaf)}: ${JSON.stringify(actual)}`);
  }
}
"""
    subprocess.run(["node", "-e", script], check=True)


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_node_status_shows_wrapper_queue(dash) -> None:
    page = dash.PAGE
    begin = page.index("function queueOf(")
    end = page.index("const NEBULA_LABELS", begin)
    script = "const DATA = {};\n" + page[begin:end] + r"""
function esc(s) { return String(s); }
function nodeIdlePresentation() { return {kind: "active", label: "活动", title: ""}; }
if (typeof wrapperQueueState !== "function" || typeof wrapperQueueBadge !== "function") {
  throw new Error("wrapper queue helpers missing");
}
DATA.router = {wrapper_queue_totals: {queued: 3, in_use: 7, nodes_queued: 2}};
if (!wrapperQueueBadge().includes("节点排队 3")) throw new Error(wrapperQueueBadge());
if (wrapperQueueState().nodes !== 2 || wrapperQueueState().inUse !== 7) {
  throw new Error(JSON.stringify(wrapperQueueState()));
}
DATA.router = {wrapper_queue_totals: {queued: 0}};
if (wrapperQueueBadge() !== "") throw new Error(wrapperQueueBadge());
DATA.router = {};
if (wrapperQueueBadge() !== "") throw new Error("missing totals must stay silent");
DATA.router = null;
if (wrapperQueueBadge() !== "") throw new Error("null router must stay silent");
if (typeof effectiveOccupancy !== "function") {
  throw new Error("effectiveOccupancy helper missing");
}
if (effectiveOccupancy({metrics: {inflight: 1}, probe_inflight: 1}) !== 2) {
  throw new Error("effectiveOccupancy must sum business inflight and probe_inflight");
}
if (effectiveOccupancy({metrics: {}}) !== 0 || effectiveOccupancy({}) !== 0) {
  throw new Error("effectiveOccupancy must tolerate missing metrics/probe_inflight");
}
const full = nodeStatusHTML({
  up: true, active_cap: 2, metrics: {inflight: 2}, queue: {queued: 2},
});
if (!full.includes("已满") || !full.includes("排队 2")) throw new Error(full);
const idle = nodeStatusHTML({
  up: true, active_cap: 3, metrics: {inflight: 1}, queue: {queued: 0},
});
if (!idle.includes("可接收") || idle.includes("排队")) throw new Error(idle);
const probed = nodeStatusHTML({
  up: true, active_cap: 2, metrics: {inflight: 1}, probe_inflight: 1,
});
if (!probed.includes("已满") || !probed.includes("检测 1") || probed.includes("排队")) {
  throw new Error(probed);
}
if (!probed.includes("已满 · 检测 1")) {
  throw new Error(`probe badge must follow the load decision: ${probed}`);
}
const probeOnly = nodeStatusHTML({
  up: true, active_cap: 2, metrics: {inflight: 0}, probe_inflight: 1,
});
if (!probeOnly.includes("可接收") || !probeOnly.includes("检测 1")) {
  throw new Error(probeOnly);
}
const legacy = nodeStatusHTML({up: true, metrics: {inflight: 2}});
if (!legacy.includes("已满") || legacy.includes("排队")) throw new Error(legacy);
"""
    subprocess.run(["node", "-e", script], check=True)


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_global_probe_chart_has_only_global_series(dash) -> None:
    page = dash.PAGE
    parts = []
    for start, end in (
        ("const GLOBAL_COLOR =", "function fmtTokens("),
        ("function legendHTML(", "\nfunction cellHTML("),
        ("function windowLabel(", "\nfunction windowSeconds("),
        ("function trendLabel(", "\nfunction formatCoverage("),
        ("function aggRow(", "\nfunction cellHeadline("),
        ("function cellHeadline(", "\nfunction renderAggregate("),
        ("function renderAggregate(", "\nfunction fillProviderSummary("),
        ("function wrapperQueueState(", "\nfunction probeOf("),
    ):
        begin = page.index(start)
        parts.append(page[begin:page.index(end, begin)])
    script = "\n".join(parts) + r"""
const DATA={window:{label:"5min",seconds:300,bucket_s:4}};
const state={openTrends:true};
const document={getElementById() { return {innerHTML:""}; }};
function fmtTokens(n) { return String(n); }
function tokSum(m) { return (m.tokens_window || {}).input + (m.tokens_window || {}).output; }
function overflowPoints() { return []; }
function tokenLines() { return []; }
function requestLines() { return []; }
function comboLegend() { return ""; }
let captured;
function drawCells(_root, cells) { captured=cells; }
const business={series:{},tokens_window:{input:0,output:0}};
const data={
  metrics:business,
  probe_metrics:{tps_window:12,ttft_ms:340,series:{tps:[[1000,12]],ttft:[[1000,340,2]]}},
  providers:[
    {id:"nim",metrics:business,models:[],accounts:0},
    {id:"playground",metrics:business,models:[]},
  ],
  totals:{instances:0},
};
renderAggregate(data);
const probe=captured[1];
if (probe.lines.length !== 1 || probe.lines[0].name !== "全局检测 TPS") {
  throw new Error(`wrong TPS series: ${JSON.stringify(probe.lines)}`);
}
if (probe.ttftPoints.length !== 1 || probe.ttftPoints[0].name !== "全局检测 TTFT") {
  throw new Error(`wrong TTFT series: ${JSON.stringify(probe.ttftPoints)}`);
}
if (JSON.stringify(probe).includes("NIM 检测") || JSON.stringify(probe).includes("Playground 检测")) {
  throw new Error("provider probe series leaked into the global chart");
}
"""
    subprocess.run(["node", "-e", script], check=True)


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_node_rows_use_business_windows_not_probe_samples(dash) -> None:
    page = dash.PAGE
    parts = []
    for start, end in (
        ("const fmt =", "function successRate("),
        ("const tokSum =", "const inputPoints ="),
        ("function legendHTML(", "\nfunction cellHTML("),
    ):
        begin = page.index(start)
        parts.append(page[begin:page.index(end, begin)])
    begin = page.index("const ROW_COL =")
    end = page.index("function leafRow(", begin)
    script = "\n".join(parts) + page[begin:end] + r"""
function drawTtftSpark() {}
const metrics={tps_window:8.5,ttft_ms:1250,inflight:1,requests_window:2,
  errors_window:0,tokens_window:{input:30,output:20}};
const model={scope:"playground|model",metrics,series:{tps:[[1,8.5]],ttft:[[1,1250,1]]},
  probe:{target:"@secret-node",status:"unhealthy",error:"probe must not leak",
    timings:{wake_ms:12,captcha_ms:34}}};
const html=probeRowHTML(model);
if (!html.includes("自动路由业务请求聚合") || !html.includes("不含 probe")) {
  throw new Error(`missing business-row semantics: ${html}`);
}
if (!html.includes("8.50") || !html.includes("1.25 s")) {
  throw new Error(`business TPS/TTFT missing: ${html}`);
}
for (const forbidden of ["@secret-node", "probe must not leak", "唤醒", "CAPTCHA"]) {
  if (html.includes(forbidden)) throw new Error(`probe data leaked: ${forbidden}`);
}
const leaf={id:"node-a",kind:"node",scope:"playground|model|node-a",up:true,
  config:{},active_cap:2,metrics,series:model.series};
const cells=rowCellsHTML(leaf,true);
if (!cells.includes('class="probe-tps">8.50</td>') ||
    !cells.includes('class="probe-ttft">1.25 s</td>')) {
  throw new Error(`real node lacks its business TPS/TTFT: ${cells}`);
}
const probedCells=rowCellsHTML({...leaf,probe_inflight:1},true);
if (!probedCells.includes('<td class="active">1 / 2 条')) {
  throw new Error(`active cell must keep the business count: ${probedCells}`);
}
if (probedCells.includes('2 / 2')) {
  throw new Error(`probe slots must not inflate the business count: ${probedCells}`);
}
if (!probedCells.includes('<td class="active">1 / 2 条 · 检测 1</td>')) {
  throw new Error(`probe badge must render after the 条 count in the active cell: ${probedCells}`);
}
const empty=rowCellsHTML({...leaf,metrics:{}},true);
if (!empty.includes('class="probe-tps">–</td>') ||
    !empty.includes('class="probe-ttft">–</td>')) {
  throw new Error(`missing samples must stay blank: ${empty}`);
}
"""
    subprocess.run(["node", "-e", script], check=True)


def test_account_aria_tracks_detail_after_rows_rebuild(dash) -> None:
    page = dash.overview_page()
    begin = page.index("function detailId(")
    row_begin = page.index("function updateRowCells(", begin)
    row_end = page.index("function rowCellsHTML(", row_begin)
    assert "aria-expanded" not in page[row_begin:row_end]
    leaf_begin = page.index("function leafRow(", row_end)
    leaf_end = page.index("function accountCells(", leaf_begin)
    leaf = page[leaf_begin:leaf_end]
    assert '${open ? ` aria-controls="${detailId(leaf.scope)}"` : ""}' in leaf
    assert 'aria-expanded="${open}"' in leaf
    fill_begin = page.index("function fillAccountsTable(")
    fill_end = page.index("function update(data)", fill_begin)
    fill = page[fill_begin:fill_end]
    assert "body.innerHTML = probeRowHTML(m)" in fill
    assert "tr.setAttribute(\"aria-expanded\", String(open));" in fill
    assert "if (open) tr.setAttribute(\"aria-controls\", detailId(leaf.scope));" in fill
    assert "else tr.removeAttribute(\"aria-controls\");" in fill
    assert fill.index("body.innerHTML = probeRowHTML(m)") < fill.index(
        "tr.setAttribute(\"aria-expanded\", String(open));"
    )
    assert fill.index("tr.setAttribute(\"aria-expanded\", String(open));") < fill.index(
        "updateRowCells(tr, leaf, isNode);"
    )
    toggle_begin = page.index("function toggleLeaf(")
    toggle_end = page.index("document.addEventListener(\"click\"", toggle_begin)
    toggle = page[toggle_begin:toggle_end]
    assert "if (DATA) update(DATA);" in toggle
    assert "const row = document.querySelector(" in toggle
    assert "CSS.escape(scope)" in toggle
    assert toggle.index("if (DATA) update(DATA);") < toggle.index(
        "row.setAttribute(\"aria-expanded\", String(open));"
    )
    assert "if (open) row.setAttribute(\"aria-controls\", detailId(scope));" in toggle
    assert "else row.removeAttribute(\"aria-controls\");" in toggle


def test_nebula_status_classifies_controller_and_unknown_chunk(dash) -> None:
    assert dash.classify_nebula({
        "installed": True, "paused": True, "nebulaCallbacks": 0,
        "nebulaRequests": 4, "chunkSource": "chunks/2byb0u2k1gvgd.js",
    })["status"] == "ok"
    assert dash.classify_nebula({
        "installed": True, "paused": True, "nebulaCallbacks": 0,
        "nebulaRequests": 4, "chunkSource": "chunks/1-6pvhbnk6lq-.js",
    }) == {"status": "ok", "reason": "Nebula 回调为 0",
           "chunk": "chunks/1-6pvhbnk6lq-.js"}
    assert dash.classify_nebula({
        "installed": True, "paused": True, "nebulaCallbacks": 0,
        "nebulaRequests": 4, "chunkSource": "chunks/42fbteaand2v2.js",
    }) == {"status": "ok", "reason": "Nebula 回调为 0",
           "chunk": "chunks/42fbteaand2v2.js"}
    assert dash.classify_nebula({
        "installed": False, "chunkEvidence": "chunks/unknown.js",
    })["status"] == "unknown_chunk"
    assert dash.classify_nebula({"installed": False})["status"] == "missing"
    assert dash.classify_nebula({
        "installed": True, "paused": False, "nebulaCallbacks": 61,
    })["status"] == "resumed"
    assert dash.classify_nebula({
        "installed": True, "paused": True, "nebulaCallbacks": 2,
    })["status"] == "callbacks"
    assert dash.classify_nebula({
        "installed": True, "paused": True, "nebulaCallbacks": 0,
        "nebulaRequests": 0,
    })["status"] == "unverified"


def test_nebula_frozen_uses_last_verified_without_cdp(dash, monkeypatch) -> None:
    key = ("alpha", dash.DEFAULT_MODEL)
    dash.nebula_state[key] = {
        "status": "ok", "checked_ts": 100.0, "verified_ts": 99.0,
        "reason": "Nebula 回调为 0",
    }
    dash.nebula_state[("frozen-new", dash.DEFAULT_MODEL)] = {
        "status": "unverified", "checked_ts": 100.0, "verified_ts": None,
    }
    monkeypatch.setattr(dash, "read_nebula_state", lambda *_: (_ for _ in ()).throw(
        AssertionError("frozen pages must not open CDP")
    ))
    for name, verified in (("alpha", 99.0), ("frozen-new", None)):
        cfg = {"name": name, "model": dash.DEFAULT_MODEL, "cdp_port": "9333"}
        result = dash.check_nebula(cfg, {"idle_freezer": {"state": "frozen"}})
        assert result["frozen"] is True
        assert result["verified_ts"] == verified
    assert dash.check_nebula(cfg, {})["status"] == "unverified"


def test_nebula_failure_does_not_block_other_nodes(dash, monkeypatch) -> None:
    def fake_read(cfg, model, *, deadline=None):
        if cfg["name"] == "alpha":
            raise OSError("CDP unavailable")
        return {"installed": True, "paused": True, "nebulaCallbacks": 0,
                "nebulaRequests": 2}
    monkeypatch.setattr(dash, "read_nebula_state", fake_read)
    dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    assert dash.nebula_state[("alpha", dash.DEFAULT_MODEL)]["status"] == "unverified"
    dash.check_nebula({"name": "beta", "model": dash.DEFAULT_MODEL}, {})
    assert dash.nebula_state[("beta", dash.DEFAULT_MODEL)]["status"] == "ok"


def test_nebula_read_does_not_requeue_to_polling_pool(dash, monkeypatch) -> None:
    expected = {"installed": True, "paused": True}
    monkeypatch.setattr(dash, "_read_nebula_state", lambda cfg, model, **kwargs: expected)
    monkeypatch.setattr(dash._nebula_executor, "submit", lambda *_: (_ for _ in ()).throw(
        AssertionError("poller work must not be submitted to its own pool")
    ))
    assert dash.read_nebula_state({}, dash.DEFAULT_MODEL) is expected


def test_nebula_event_flood_cannot_exceed_total_deadline(dash, monkeypatch) -> None:
    class FloodingSocket:
        def __init__(self):
            self.timeouts = []
        def settimeout(self, timeout):
            self.timeouts.append(timeout)
        @property
        def sock(self):
            return self
        def send(self, _message):
            pass
        def recv(self):
            time.sleep(0.005)
            return json.dumps({"method": "Runtime.consoleAPICalled", "params": {}})

    socket = FloodingSocket()
    monkeypatch.setattr(dash.websocket, "create_connection", lambda *args, **kwargs: socket)
    cdp = dash.NebulaPageCDP("ws://isolated", deadline=time.monotonic() + 0.02)
    started = time.monotonic()
    with pytest.raises(TimeoutError, match="total deadline"):
        cdp.call("Runtime.evaluate")
    assert time.monotonic() - started < 0.2
    assert len(socket.timeouts) > 1


def test_nebula_read_timeout_preserves_last_verified_state(dash, monkeypatch) -> None:
    key = ("alpha", dash.DEFAULT_MODEL)
    verified_ts = time.time()
    dash.nebula_state[key] = {
        "status": "ok", "reason": "Nebula 回调为 0",
        "chunk": "chunks/known.js", "verified_ts": verified_ts,
    }
    monkeypatch.setattr(dash, "_read_nebula_state", lambda *_args, **_kwargs: (_ for _ in ()).throw(
        TimeoutError("CDP read timed out")
    ))
    result = dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    assert result["status"] == "ok"
    assert result["chunk"] == "chunks/known.js"
    assert result["verified_ts"] == verified_ts
    assert "TimeoutError" in result["reason"]

    dash.nebula_state[key]["status"] = "unknown_chunk"
    dash.nebula_state[key]["reason"] = "站点更新，优化未生效"
    result = dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    assert result["status"] == "unknown_chunk"


def test_nebula_recovery_refreshes_timestamp_and_reports_actual_error(
    dash, monkeypatch,
) -> None:
    key = ("alpha", dash.DEFAULT_MODEL)
    dash.nebula_state[key] = {"status": "missing", "reason": "控制器丢失"}
    monkeypatch.setattr(dash, "read_nebula_state", lambda *_args, **_kwargs: {
        "installed": True, "paused": True, "nebulaCallbacks": 0,
        "nebulaRequests": 1,
    })
    result = dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    assert result["status"] == "ok"
    assert result["verified_ts"] is not None

    monkeypatch.setattr(dash, "read_nebula_state", lambda *_args, **_kwargs: (_ for _ in ()).throw(
        ConnectionRefusedError("connection refused")
    ))
    result = dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    assert result["status"] == "ok"
    assert "ConnectionRefusedError" in result["reason"]
    assert "超时" not in result["reason"]

    monkeypatch.setattr(dash, "_read_nebula_state", lambda *_args, **_kwargs: (_ for _ in ()).throw(
        TimeoutError("read timed out")
    ))
    first = dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    second = dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    assert first["reason"] == second["reason"]
    assert second["reason"].count("本轮只读检测失败") == 1


def test_nebula_non_ok_evidence_also_expires(dash, monkeypatch) -> None:
    key = ("alpha", dash.DEFAULT_MODEL)
    dash.nebula_state[key] = {
        "status": "missing", "reason": "控制器丢失",
        "observed_ts": time.time() - dash.NEBULA_VERIFIED_MAX_AGE_S - 1,
    }
    monkeypatch.setattr(dash, "read_nebula_state", lambda *_args, **_kwargs: (_ for _ in ()).throw(
        TimeoutError("read timed out")
    ))
    result = dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    assert result["status"] == "unverified"
    assert "已过期" in result["reason"]


def test_nebula_stale_evidence_becomes_unverified(dash, monkeypatch) -> None:
    key = ("alpha", dash.DEFAULT_MODEL)
    now = time.time()
    dash.nebula_state[key] = {
        "status": "ok", "reason": "Nebula 回调为 0",
        "verified_ts": now - dash.NEBULA_VERIFIED_MAX_AGE_S - 1,
    }
    monkeypatch.setattr(dash, "read_nebula_state", lambda *_args, **_kwargs: (_ for _ in ()).throw(
        TimeoutError("read timed out")
    ))
    result = dash.check_nebula({"name": "alpha", "model": dash.DEFAULT_MODEL}, {})
    assert result["status"] == "unverified"
    assert "已过期" in result["reason"]
    assert "verified_ts" not in result


def test_nebula_poll_cycle_shares_one_deadline(dash, monkeypatch) -> None:
    configs = [
        {"name": f"node-{index}", "model": dash.DEFAULT_MODEL, "cdp_port": str(9333 + index)}
        for index in range(18)
    ]
    monkeypatch.setattr(dash, "discover", lambda: configs)
    monkeypatch.setattr(dash, "NEBULA_POLL_INTERVAL_S", 0.02)
    deadlines = []
    def stalled(cfg, health, *, deadline):
        deadlines.append(deadline)
        time.sleep(0.05)
        raise TimeoutError("cycle deadline")
    monkeypatch.setattr(dash, "check_nebula", stalled)
    started = time.monotonic()
    dash.nebula_poll_once()
    assert time.monotonic() - started < 0.2
    assert len(set(deadlines)) == 1
    assert deadlines[0] - started <= 0.03


def test_nebula_opt_out_and_stepfun_have_independent_status(dash) -> None:
    step = "playground/stepfun-ai/step-5-preview"
    assert dash.nebula_enabled({"nebula_pause": False}, step) is False
    assert dash.nebula_enabled({"nebula_pause": True}, step) is True
    assert dash.nebula_enabled(
        {"nebula_pause_models": [dash.DEFAULT_MODEL]}, step,
    ) is False
    dash.nebula_state[("alpha", dash.DEFAULT_MODEL)] = {"status": "missing"}
    dash.nebula_state[("alpha", step)] = {"status": "ok"}
    dash.state["alpha"] = fake_entry("alpha")
    stats = dash.compact_stats(dash.api_stats())
    leaf = stats["providers"][0]["models"][0]["leaves"][0]
    assert leaf["nebula"]["status"] == "missing"
    assert dash.nebula_state[("alpha", step)]["status"] == "ok"


def test_nebula_read_recognizes_hk05_chunk_and_keeps_unknown_diagnostic(dash, monkeypatch) -> None:
    dash._nebula_cdp_ports["kimi-k3.1-pro-hk05"] = 9341
    evidence = iter([
        "chunks/1-6pvhbnk6lq-.js", "chunks/42fbteaand2v2.js",
        "chunks/27ux9loe0rq5z.js", "chunks/future-unknown.js", None,
    ])
    sources = iter([
        "chunks/1-6pvhbnk6lq-.js", "chunks/42fbteaand2v2.js",
        "chunks/27ux9loe0rq5z.js", "chunks/future-unknown.js",
        "chunks/42fbteaand2v2.js",
    ])

    class FakePageCDP:
        chunk_evidence = dash.NebulaPageCDP.chunk_evidence

        def __init__(self, url, *, deadline=None):
            assert deadline is not None
            chunk = next(evidence)
            self.scripts = {
                "1": f"https://build.nvidia.com/_next/static/{chunk}" if chunk else "",
            }

        def evaluate(self, expression, *, by_value=True):
            if expression != dash.NEBULA_RAF_STATE_JS:
                assert by_value is False
                return {"objectId": "nebula-element"}
            return {"value": {"installed": True, "paused": True,
                              "nebulaCallbacks": 0, "nebulaRequests": 2,
                              "chunkSource": next(sources)}}

        def call(self, method, params=None):
            if method == "Debugger.enable":
                return {}
            object_id = (params or {})["objectId"]
            if object_id == "nebula-element":
                return {"result": [{"name": "__reactFiber$test", "value": {
                    "type": "object", "objectId": "nebula-fiber",
                }}]}
            if object_id == "nebula-fiber":
                return {"result": [{"name": "type", "value": {
                    "type": "function", "objectId": "nebula-component",
                }}]}
            assert object_id == "nebula-component"
            return {"internalProperties": [{"name": "[[FunctionLocation]]", "value": {
                "value": {"scriptId": 1},
            }}]}

        def close(self):
            pass

    monkeypatch.setattr(dash, "NebulaPageCDP", FakePageCDP)
    monkeypatch.setattr(dash, "_fetch_json", lambda url, timeout=2.0: [
        {"type": "page", "url": dash.model_by_public_id(dash.DEFAULT_MODEL).page_url_substr,
         "webSocketDebuggerUrl": "ws://127.0.0.1:9341/devtools/page/hk05"},
    ])
    cfg = {"name": "kimi-k3.1-pro-hk05", "port": "8008"}
    result = dash.read_nebula_state(cfg, dash.DEFAULT_MODEL)
    assert result["chunkSource"] == "chunks/1-6pvhbnk6lq-.js"
    assert "chunkEvidence" not in result
    assert dash.classify_nebula(result)["status"] == "ok"

    result = dash.read_nebula_state(cfg, dash.DEFAULT_MODEL)
    assert result["chunkSource"] == "chunks/42fbteaand2v2.js"
    assert "chunkEvidence" not in result
    assert dash.classify_nebula(result)["status"] == "ok"

    result = dash.read_nebula_state(cfg, dash.DEFAULT_MODEL)
    assert result["chunkSource"] == "chunks/27ux9loe0rq5z.js"
    assert "chunkEvidence" not in result
    assert dash.classify_nebula(result)["status"] == "ok"

    result = dash.read_nebula_state(cfg, dash.DEFAULT_MODEL)
    assert result["chunkEvidence"] == "chunks/future-unknown.js"
    assert dash.classify_nebula(result)["status"] == "unknown_chunk"

    result = dash.read_nebula_state(cfg, dash.DEFAULT_MODEL)
    assert "chunkEvidence" not in result
    assert dash.classify_nebula(result)["status"] == "ok"


def test_nebula_read_uses_shared_chrome_page_endpoint(dash, monkeypatch) -> None:
    step = "playground/stepfun-ai/step-5-preview"
    dash._nebula_cdp_ports["kimi-k3.1-pro-ph01"] = 9333
    calls = []

    class FakePageCDP:
        def __init__(self, url, *, deadline=None):
            assert deadline is not None
            calls.append(url)
        def evaluate(self, expression):
            assert expression == dash.NEBULA_RAF_STATE_JS
            return {"value": {"installed": True, "paused": True,
                              "nebulaCallbacks": 0, "nebulaRequests": 2}}
        def chunk_evidence(self):
            return None
        def close(self):
            calls.append("closed")

    monkeypatch.setattr(dash, "NebulaPageCDP", FakePageCDP)
    monkeypatch.setattr(dash, "_fetch_json", lambda url, timeout=2.0: [
        {"type": "page", "url": "https://build.nvidia.com/stepfun-ai/step-5-preview/playground",
         "webSocketDebuggerUrl": "ws://127.0.0.1:9333/devtools/page/step"},
    ])
    result = dash.read_nebula_state({
        "name": "ph01__step-5-preview", "port": "7911",
        "chrome_instance": "kimi-k3.1-pro-ph01",
    }, step)
    assert result["paused"] is True
    assert calls == ["ws://127.0.0.1:9333/devtools/page/step", "closed"]


def test_nebula_page_is_scoped_to_playground_model_and_node(dash) -> None:
    page = dash.overview_page()
    assert "function nebulaStatusHTML(" in page
    assert "function nebulaAlertHTML(" in page
    assert "leaf.nebula" in page
    assert "m.leaves.filter(leaf => leaf.nebula)" in page
    assert "Nebula 优化异常" in page
    assert "colspan=\"11\"" in page
    assert 'p.id !== "playground"' in page or "playground|" in page


def test_first_chart_paint_before_data_assignment_is_safe(dash) -> None:
    assert 'typeof DATA !== "undefined" && DATA && DATA.window' in dash.TTFT_CHARTS


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_nebula_status_and_alert_presentation(dash) -> None:
    page = dash.overview_page()
    begin = page.index("const NEBULA_LABELS =")
    end = page.index("function updateRowCells(", begin)
    script = "const esc = value => String(value);\n" + page[begin:end] + r"""
const leaves = [
  {id:"a",scope:"a",config:{node:"A"},nebula:{status:"ok",frozen:true,verified_ts:10}},
  {id:"b",scope:"b",config:{node:"B"},nebula:{status:"unknown_chunk",reason:"站点更新",chunk:"chunks/unknown.js"}},
  {id:"c",scope:"c",config:{node:"C"},nebula:{status:"resumed",reason:"意外恢复"}},
  {id:"d",scope:"d",config:{node:"D"},nebula:{status:"unverified",reason:"CDP 失败"}},
];
for (const [leaf, expected] of leaves.map((leaf, i) => [leaf, ["ok", "bad", "bad", "warn"][i]])) {
  const html = nebulaStatusHTML(leaf);
  if (!html.includes(`nebula-state ${expected}`)) throw new Error(html);
  if (!nebulaDetailHTML(leaf).includes('colspan="11"')) throw new Error("detail colspan");
}
if (!nebulaStatusHTML(leaves[0]).includes("冻结前")) throw new Error("frozen marker missing");
const alert = nebulaAlertHTML({leaves});
if (!alert.includes("2 个节点失效") || !alert.includes("1 个未确认") ||
    alert.includes("chunks/unknown.js")) throw new Error(alert);
if (nebulaAlertHTML({leaves:[{nebula:{status:"disabled"}}]}) !== "") {
  throw new Error("disabled model must not alert");
}
if (nebulaAlertHTML({leaves:[{nebula:{status:"ok"}}]}) !== "") {
  throw new Error("healthy model must not alert");
}
"""
    subprocess.run(["node", "-e", script], check=True)


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_overview_page_javascript_parses(dash, tmp_path) -> None:
    html = dash.overview_page()
    script = html.split("<script>", 1)[1].rsplit("</script>", 1)[0]
    target = tmp_path / "dashboard.js"
    target.write_text(script, encoding="utf-8")
    result = subprocess.run(
        ["node", "--check", str(target)],
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


# -- independent Images provider ------------------------------------------


class FakeImageResponse:
    def __init__(self, body, *, status=200, content_type="application/json"):
        self.body = body
        self.status = status
        self.headers = {"content-type": content_type}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self.body


def fake_image_opener(monkeypatch, dash, responses):
    calls = []

    class Opener:
        def open(self, request, timeout):
            calls.append((request, timeout))
            response = responses[request.full_url]
            if isinstance(response, Exception):
                raise response
            return response

    monkeypatch.setattr(dash, "_IMAGE_OPENER", Opener())
    return calls


def test_image_poll_uses_only_passive_cached_endpoints(dash, monkeypatch) -> None:
    state = {"provider": "playground-image", "models": [], "pages": [], "workers": []}
    metrics = {"requests_total": 2, "successes_total": 2}
    resources = {"cpu_percent": 0.5, "rss_mb": 100}
    responses = {
        dash.IMAGE_URL + path: FakeImageResponse(json.dumps(payload).encode())
        for path, payload in (
            ("/api/state", state), ("/metrics", metrics),
            ("/api/resources", resources),
        )
    }
    calls = fake_image_opener(monkeypatch, dash, responses)
    monkeypatch.setenv("NIM_IMAGE_API_KEY", "secret-image-key")
    monkeypatch.setattr(dash.time, "sleep", lambda seconds: (_ for _ in ()).throw(
        KeyboardInterrupt(seconds),
    ))
    with pytest.raises(KeyboardInterrupt):
        dash.image_poll_loop()

    assert [request.full_url for request, _ in calls] == [
        dash.IMAGE_URL + "/api/state",
        dash.IMAGE_URL + "/metrics",
        dash.IMAGE_URL + "/api/resources",
    ]
    assert all(request.headers["Authorization"] == "Bearer secret-image-key"
               for request, _ in calls)
    assert all(request.method == "GET" for request, _ in calls)
    assert dash.image_state["ok"] is True
    assert dash.image_state["state"] == state
    assert dash.image_state["metrics"] == metrics
    stats = dash.api_stats()
    assert stats["images"]["state"] == state
    assert stats["images"]["metrics"] == metrics
    assert [provider["id"] for provider in stats["providers"]] == ["playground"]
    assert "secret-image-key" not in json.dumps(stats)


def test_image_api_key_file_fallback_and_missing_key_is_sanitized(dash, monkeypatch, tmp_path) -> None:
    monkeypatch.delenv("NIM_IMAGE_API_KEY", raising=False)
    key_file = tmp_path / "image-api-key"
    key_file.write_text("file-image-key\n", encoding="utf-8")
    monkeypatch.setattr(dash, "IMAGE_API_KEY_FILE", str(key_file))
    calls = fake_image_opener(monkeypatch, dash, {
        dash.IMAGE_URL + "/api/state": FakeImageResponse(b'{"models":[]}'),
    })
    status, _, body = dash.image_get_action("/images/api/state")
    assert status == 200 and json.loads(body)["models"] == []
    assert calls[0][0].headers["Authorization"] == "Bearer file-image-key"

    monkeypatch.setattr(dash, "IMAGE_API_KEY_FILE", str(tmp_path / "missing"))
    with pytest.raises(RuntimeError, match="unavailable"):
        dash.image_get_action("/images/api/state")


def test_image_proxy_allowlist_files_and_binary_passthrough(dash, monkeypatch) -> None:
    monkeypatch.setenv("NIM_IMAGE_API_KEY", "secret-image-key")
    calls = fake_image_opener(monkeypatch, dash, {
        dash.IMAGE_URL + "/v1/images/files/generated-1.jpg": FakeImageResponse(
            b"jpeg-bytes", content_type="image/jpeg",
        ),
    })
    status, content_type, body = dash.image_get_action(
        "/images/v1/images/files/generated-1.jpg",
    )
    assert status == 200 and content_type == "image/jpeg" and body == b"jpeg-bytes"
    request, timeout = calls[-1]
    assert request.full_url == dash.IMAGE_URL + "/v1/images/files/generated-1.jpg"
    assert timeout == 20 and request.method == "GET"

    for path in (
        "/images/health", "/images/api/session", "/images/v1/images/files/a.txt",
        "/images/v1/images/files/a.jpg/ignored",
        "/images/v1/images/files/a%2Fb.jpg", "/images/v1/images/files/a b.jpg",
        "/images/v1/images/files/a.jpg?next=.png",
    ):
        before = len(calls)
        status, _, _ = dash.image_get_action(path)
        assert status == 404 and len(calls) == before


def test_image_post_forwards_fixed_json_routes_and_rewrites_urls(dash, monkeypatch) -> None:
    monkeypatch.setenv("NIM_IMAGE_API_KEY", "secret-image-key")
    calls = fake_image_opener(monkeypatch, dash, {
        dash.IMAGE_URL + "/v1/images/generations": FakeImageResponse(json.dumps({
            "images": [{"url": "/v1/images/files/generated-1.jpg"}],
            "data": [{"url": "/v1/images/files/generated-1.jpg?v=2#preview"}],
        }).encode(), content_type="application/json; charset=utf-8"),
    })
    payload = {"model": "image-model", "prompt": "fox", "response_format": "url"}
    status, _, body = dash.image_post_action(
        "/images/v1/images/generations", payload,
    )
    assert status == 200
    result = json.loads(body)
    assert result["images"][0]["url"] == "/images/v1/images/files/generated-1.jpg"
    assert result["data"][0]["url"] == (
        "/images/v1/images/files/generated-1.jpg?v=2#preview"
    )
    request, timeout = calls[0]
    assert request.method == "POST" and timeout == 330
    assert request.full_url == dash.IMAGE_URL + "/v1/images/generations"
    assert json.loads(request.data) == payload
    assert request.headers["Authorization"] == "Bearer secret-image-key"
    assert request.get_header("Cookie") is None
    assert request.get_header("Origin") is None
    assert request.get_header("Sec-fetch-site") is None
    assert "secret-image-key" not in body.decode()


def test_image_proxy_truncated_response_becomes_unavailable(dash, monkeypatch) -> None:
    from http.client import IncompleteRead

    monkeypatch.setenv("NIM_IMAGE_API_KEY", "secret-image-key")

    class Truncated(FakeImageResponse):
        def read(self):
            raise IncompleteRead(b"partial", 10)

    class Opener:
        def open(self, request, timeout):
            return Truncated(b"partial")

    monkeypatch.setattr(dash, "_IMAGE_OPENER", Opener())
    status, _, body = dash.image_get_action("/images/api/state")
    assert status == 503
    assert json.loads(body)["error"]["code"] == "images_unavailable"


def test_image_upstream_errors_do_not_follow_redirects(dash, monkeypatch) -> None:
    monkeypatch.setenv("NIM_IMAGE_API_KEY", "secret-image-key")
    error = urllib.error.HTTPError(
        dash.IMAGE_URL + "/api/state", 302, "redirect",
        {"content-type": "text/plain", "location": "http://attacker.invalid/"},
        __import__("io").BytesIO(b"not followed"),
    )
    calls = fake_image_opener(monkeypatch, dash, {
        dash.IMAGE_URL + "/api/state": error,
    })
    status, _, body = dash.image_get_action("/images/api/state")
    assert status == 302 and body == b"not followed" and len(calls) == 1


def test_image_page_uses_shared_template_with_dashboard_placeholders(dash, monkeypatch) -> None:
    import nim_openai.image_dashboard as template

    original = template.DASHBOARD_HTML
    monkeypatch.setattr(template, "DASHBOARD_HTML", (
        "<!doctype html><html><body><script>"
        "const prefix='__IMAGE_API_PREFIX__';const embedded=__IMAGE_EMBEDDED__;"
        "</script></body></html>"
    ))
    try:
        html = dash.images_page()
        assert "const prefix='/images'" in html
        assert "const embedded=true" in html
        assert "__IMAGE_API_PREFIX__" not in html
        assert "__IMAGE_EMBEDDED__" not in html
        assert original  # Standalone module content was not rewritten on disk.
    finally:
        monkeypatch.setattr(template, "DASHBOARD_HTML", original)


def test_shared_image_page_has_constrained_responsive_tracks() -> None:
    from nim_openai.image_dashboard import DASHBOARD_HTML

    assert ".stack{display:grid;grid-template-columns:minmax(0,1fr)" in DASHBOARD_HTML
    assert ".panel{min-width:0;padding:20px}" in DASHBOARD_HTML
    assert ".preview .hint{overflow-wrap:anywhere}" in DASHBOARD_HTML
    assert ".row{display:grid;grid-template-columns:repeat(2,minmax(0,1fr))" in DASHBOARD_HTML
    assert "m.id.includes('flux-3-')?'model-flux3':'model-flux2'" in DASHBOARD_HTML


def test_shared_image_page_includes_copyable_api_examples() -> None:
    from nim_openai.image_dashboard import DASHBOARD_HTML

    assert 'id="api-guide"' in DASHBOARD_HTML
    assert 'data-example="curl"' in DASHBOARD_HTML
    assert 'data-example="python"' in DASHBOARD_HTML
    assert 'data-example="openai"' in DASHBOARD_HTML
    assert 'id="copy-example"' in DASHBOARD_HTML
    assert "location.origin+API_PREFIX+'/v1'" in DASHBOARD_HTML
    assert "NIM_IMAGE_API_KEY" in DASHBOARD_HTML
    assert "navigator.clipboard.writeText" in DASHBOARD_HTML
    assert "client.images.generate" in DASHBOARD_HTML


def test_overview_images_summary_is_separate_from_text_providers(dash) -> None:
    dash.image_state.update({
        "ok": True,
        "state": {
            "node": "Hongkong-02",
            "models": [{"id": "image-model", "label": "Image Model", "capabilities": {
                "available": True, "predefined_images": 4,
            }}],
            "pages": [{"model": "image-model", "enabled": True, "frozen": True}],
        },
        "metrics": {
            "requests_total": 3, "successes_total": 2, "images_total": 2,
            "active_requests": 0, "queued_total": 1, "mean_s": 4.2, "p90_s": 5.1,
        },
        "resources": {"cpu_percent": 0.5, "rss_mb": 100, "processes": 2},
    })
    stats = dash.api_stats()
    assert stats["images"]["metrics"]["images_total"] == 2
    assert stats["metrics"]["requests_window"] == 0
    assert [provider["id"] for provider in stats["providers"]] == ["playground"]
    html = dash.overview_page()
    assert 'href="/images"' in html
    assert "renderImages(data.images || {})" in html
    assert "不折算为文本 TPS" in html


def test_images_same_origin_guard_does_not_change_legacy_post_routes(
    dash, monkeypatch
) -> None:
    calls = []

    def fake_control(payload):
        calls.append(("control", payload))
        return 200, {"ok": True}

    monkeypatch.setattr(dash, "control_action", fake_control)
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        # The legacy lifecycle route is unchanged; provider management is guarded.
        request = urllib.request.Request(
            base + "/api/control/models", data=b'{"model":"x"}',
            headers={
                "content-type": "application/json",
                "host": "attacker.invalid",
                "sec-fetch-site": "same-site",
            }, method="POST",
        )
        with urllib.request.urlopen(request, timeout=5) as resp:
            assert resp.status == 200 and json.load(resp)["ok"] is True
        assert calls == [("control", {"model": "x"})]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_provider_management_same_origin_guard_rejects_without_forwarding(
    dash, monkeypatch,
) -> None:
    calls = []

    def fake_go_settings(payload, path="/control/opencode-go/settings"):
        calls.append((path, payload))
        return 200, {"ok": True}

    monkeypatch.setattr(dash, "opencode_go_settings_action", fake_go_settings)
    monkeypatch.setattr(dash, "nim_settings_action", fake_go_settings)
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    paths = (
        "/api/opencode-go/settings",
        "/api/opencode-go/test",
        "/api/nim/settings",
        "/api/nim/test",
        "/api/nim/test-key",
    )
    malicious_headers = (
        {"origin": "https://attacker.invalid"},
        {"origin": "null"},
        {"sec-fetch-site": "cross-site"},
        {"sec-fetch-site": "same-site"},
        {"host": "attacker.invalid"},
        {"host": "127.0.0.1:bad-port"},
    )
    try:
        for path in paths:
            for headers in malicious_headers:
                before = len(calls)
                request = urllib.request.Request(
                    base + path, data=b'{"model":"x"}',
                    headers={"content-type": "application/json", **headers},
                    method="POST",
                )
                with pytest.raises(urllib.error.HTTPError) as caught:
                    urllib.request.urlopen(request, timeout=5)
                assert caught.value.code == 403
                assert json.load(caught.value)["error"]["code"] == "cross_site_forbidden"
                assert len(calls) == before
        for path in paths:
            request = urllib.request.Request(
                base + path, data=b'{"model":"x"}',
                headers={
                    "content-type": "application/json", "origin": base,
                    "sec-fetch-site": "same-origin",
                }, method="POST",
            )
            with urllib.request.urlopen(request, timeout=5) as resp:
                assert json.load(resp)["ok"] is True
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert [call[0] for call in calls] == [
        "/control/opencode-go/settings",
        "/control/opencode-go/test",
        "/control/nim/settings",
        "/control/nim/test",
        "/control/nim/test-key",
    ]


def test_image_http_security_and_management_routes(dash, monkeypatch) -> None:
    monkeypatch.setattr(dash, "images_page", lambda: "<html>embedded images</html>")
    upstream_calls = []

    def fake_get(path):
        upstream_calls.append(("GET", path))
        return 200, "application/json", b'{"ok":true}'

    def fake_post(path, payload):
        upstream_calls.append(("POST", path, payload))
        return 200, "application/json", json.dumps({"ok": True}).encode()

    monkeypatch.setattr(dash, "image_get_action", fake_get)
    monkeypatch.setattr(dash, "image_post_action", fake_post)
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/images", timeout=5) as resp:
            assert resp.read() == b"<html>embedded images</html>"
            assert resp.headers["cache-control"] == "no-store"
        with urllib.request.urlopen(base + "/images/api/state", timeout=5) as resp:
            assert json.load(resp)["ok"] is True

        payload = json.dumps({"model": "image-model", "prompt": "fox"}).encode()
        request = urllib.request.Request(
            base + "/images/v1/images/generations", data=payload,
            headers={
                "content-type": "application/json", "origin": base,
                "sec-fetch-site": "same-origin", "cookie": "do-not-forward=1",
                "authorization": "Bearer browser-must-not-pass",
            }, method="POST",
        )
        with urllib.request.urlopen(request, timeout=5) as resp:
            assert json.load(resp)["ok"] is True
        assert upstream_calls[-1] == (
            "POST", "/images/v1/images/generations",
            {"model": "image-model", "prompt": "fox"},
        )

        for headers in (
            {"origin": "https://attacker.invalid"},
            {"origin": "null"},
            {"origin": base, "sec-fetch-site": "cross-site"},
            {"origin": base, "sec-fetch-site": "same-site"},
            {"origin": base + "/path"},
        ):
            before = len(upstream_calls)
            request = urllib.request.Request(
                base + "/images/api/models/action",
                data=b'{"model":"image-model","action":"disable"}',
                headers={"content-type": "application/json", **headers}, method="POST",
            )
            with pytest.raises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(request, timeout=5)
            assert caught.value.code == 403
            assert json.load(caught.value)["error"]["code"] == "cross_site_forbidden"
            assert len(upstream_calls) == before

        before = len(upstream_calls)
        request = urllib.request.Request(
            base + "/images/api/models/action", data=b'{"model":"x","action":"disable"}',
            headers={"content-type": "application/json", "host": "attacker.invalid"},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request, timeout=5)
        assert caught.value.code == 403 and len(upstream_calls) == before

        before = len(upstream_calls)
        request = urllib.request.Request(
            base + "/images/v1/images/generations", data=b"x" * 1_000_001,
            headers={"content-type": "application/json"}, method="POST",
        )
        # The server rejects by Content-Length without consuming the body;
        # urllib can observe the closed socket instead of the already-sent 400.
        with pytest.raises((urllib.error.HTTPError, urllib.error.URLError)) as caught:
            urllib.request.urlopen(request, timeout=5)
        if isinstance(caught.value, urllib.error.HTTPError):
            assert caught.value.code == 400
        assert len(upstream_calls) == before
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_model_proxy_dashboard_navigation(dash):
    html = dash.overview_page()
    assert 'href="/model-proxy.html" title="模型代理"' in html
    assert 'id="section-proxied"' in html
    assert 'id="proxy-rows"' in html
    assert "proxy-aggregate" not in html
    assert "全局聚合仅统计直连请求" in html
    assert 'fetch("/api/model-proxy?window="+seconds' in html
    assert "目标命中占比" in html and "尝试放大倍数" in html
    assert '"/model-proxy.html?model=" + encodeURIComponent(config.id)' in html
    page = (dash.NIM_SETTINGS_PAGE.parent / "model-proxy.html").read_text()
    assert 'href="/#section-proxied"' in page
    assert "new URLSearchParams(location.search).get('model')" in page


@pytest.mark.parametrize("window", [300, 172800])
def test_global_aggregate_excludes_proxy_attempts(dash, monkeypatch, window):
    now = 600001.0
    monkeypatch.setattr(dash.time, "time", lambda: now)
    model = "nim/test"
    scope = f"nim|{model}|account-1"
    dash.router_state["routing"] = {
        "nim": {
            "configured": True, "models": [model],
            "models_state": {model: {"accounts": {"account-1": {}}}},
        },
    }
    dash.record_traffic(scope, now - 5, {"direct": {"ttft_ms_total": 0}}, 10)
    raw = {
        "requests_total": 3, "errors_total": 2, "inflight": 1,
        "prompt_tokens_total": 30, "cached_tokens_total": 20,
        "ttft_ms_total": 123, "ttft_samples_total": 1, "direct": {},
    }
    dash.record_traffic(scope, now - 3, raw, 12)
    event = {
        "provider": "nim", "account": "account-1", "model": model,
        "start_ts": now - 4, "end_ts": now - 3, "first_token_ts": now - 3.9,
        "status": "ok", "stream": True, "completion_tokens": 10,
    }
    dash.set_usage_events_available(True)
    dash.record_usage_event({**event, "proxied": True})
    data = dash.api_stats(window)
    assert data["providers"][0]["metrics"]["requests_window"] == 3
    for metrics in (data["metrics"], data["providers"][0]["direct_metrics"]):
        assert metrics["requests_window"] == metrics["errors_window"] == 0
        assert metrics["inflight"] == metrics["ttft_samples"] == 0
        assert metrics["cache_rate"] is None and not metrics["series"]["ttft"]
        assert metrics["tokens_window"] == {"input": 0, "output": 0, "cached": 0}
    direct = {
        "requests_total": 1, "prompt_tokens_total": 6, "cached_tokens_total": 3,
        "ttft_ms_total": 100, "ttft_samples_total": 1,
    }
    dash.record_traffic(scope, now - 1, {**raw, "direct": direct}, 14)
    dash.record_usage_event({**event, "completion_tokens": 4})
    data = dash.api_stats(window)
    assert data["totals"]["tps_10s"] == 0.4
    for metrics in (data["metrics"], data["providers"][0]["direct_metrics"]):
        assert metrics["requests_window"] == metrics["ttft_samples"] == 1
        assert metrics["ttft_ms"] == 100
        assert metrics["cache_rate"] == 0.5
        assert metrics["tokens_window"] == {"input": 6, "output": 4, "cached": 3}


def test_split_router_excludes_unclassified_wrappers_from_overview(dash):
    dash.state.update(alpha=fake_entry("alpha"), beta=fake_entry("beta"))
    dash.router_state["routing"] = {"direct": {}}
    now = time.time()
    for name, inst in dash.state.items():
        model = inst["config"].get("model", dash.DEFAULT_MODEL)
        dash.record_traffic(
            f"playground|{model}|{name}", now - 1,
            {"requests_total": 3, "active_streams": 2, "completion_tokens_total": 9},
            10, wrapper=True, baseline=False,
        )
    data = dash.api_stats(300)
    assert data["window"]["unclassified_nodes"] == 2
    assert data["totals"]["active_streams"] == data["totals"]["tps_10s"] == 0
    assert data["metrics"]["requests_window"] == 0
    assert data["providers"][-1]["metrics"]["requests_window"] == 6
    assert data["providers"][-1]["direct_metrics"]["requests_window"] == 0


def test_proxy_control_ignores_inherited_http_proxy(dash, monkeypatch):
    class LocalRouter(BaseHTTPRequestHandler):
        def do_POST(self):
            received = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.path == "/control/network-proxy"
            assert received == {"action": "save", "url": "http://test:password@localhost:7890"}
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"configured":true}')

    with ThreadingHTTPServer(("127.0.0.1", 0), LocalRouter) as router:
        monkeypatch.setattr(dash, "ROUTER_BASE", f"http://127.0.0.1:{router.server_port}")
        monkeypatch.setattr(urllib.request, "_opener", None)
        monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
        monkeypatch.setenv("no_proxy", "")
        thread = threading.Thread(target=router.serve_forever, daemon=True)
        thread.start()
        try:
            status, result = dash._router_settings_action(
                {"action": "save", "url": "http://test:password@localhost:7890"},
                "/control/network-proxy", 1,
            )
            assert (status, result) == (200, {"configured": True})
        finally:
            router.shutdown()
            thread.join()
