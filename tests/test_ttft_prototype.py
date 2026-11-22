from __future__ import annotations

import importlib.util
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "build_ttft_prototype.py"
SPEC = importlib.util.spec_from_file_location("ttft_prototype", SCRIPT)
prototype = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(prototype)


@pytest.fixture(scope="module")
def page() -> str:
    reference = ROOT / "reports" / "ttft-prototype"
    html = (reference / "dashboard-reference.html").read_text()
    stats = json.loads((reference / "dashboard-reference.json").read_text())
    return prototype.build(html, stats)


def test_weighted_mock_aggregation(page: str) -> None:
    assert prototype.metrics([100, 300], 300) == {
        "ttft_ms": 200, "ttft_samples": 2, "ttft_is_mock": True,
    }
    assert prototype.combine([[100], [300, 500]], 300)["ttft_ms"] == 300
    assert prototype.metrics([], 300)["ttft_ms"] is None
    match = re.search(r"const mockWindows = (\{.*?\});\nconst state", page, re.S)
    assert match
    data = json.loads(match.group(1))["300"]
    by_id = {provider["id"]: provider for provider in data["providers"]}
    nim = by_id["nim"]["models"][0]
    assert nim["metrics"]["ttft_samples"] == 12
    assert nim["metrics"]["ttft_ms"] == round(
        sum(map(sum, prototype.NIM_LEAF_SAMPLES)) / 12
    )
    assert nim["leaves"][2]["metrics"]["ttft_ms"] is None
    assert nim["leaves"][2]["metrics"]["ttft_samples"] == 0
    assert data["metrics"]["ttft_samples"] == 20
    expected = (
        sum(map(sum, prototype.NIM_LEAF_SAMPLES))
        + sum(map(sum, prototype.PG_LEAF_SAMPLES))
    ) / 20
    assert data["metrics"]["ttft_ms"] == round(expected)


def test_ttft_time_series_is_weighted_and_omits_empty_samples(page: str) -> None:
    assert prototype.ttft_series([], [100, 104], 300) == []
    points = prototype.combine_series([
        [[100, 500, 1]], [[100, 1000, 3], [104, 800, 2]],
    ])
    assert points == [[100, 875, 4], [104, 800, 2]]
    match = re.search(r"const mockWindows = (\{.*?\});\nconst state", page, re.S)
    assert match
    data = json.loads(match.group(1))["300"]
    by_id = {provider["id"]: provider for provider in data["providers"]}
    empty = by_id["nim"]["models"][0]["leaves"][2]
    assert empty["series"]["ttft"] == []
    global_series = data["metrics"]["series"]["ttft"]
    assert sum(point[2] for point in global_series) == 20
    mean = sum(point[1] * point[2] for point in global_series) / 20
    assert round(mean) == data["metrics"]["ttft_ms"]
    assert len(global_series) < len(data["metrics"]["series"]["tps"])
    assert all(point[2] > 0 for point in global_series)
    tps = data["metrics"]["series"]["tps"]
    assert any(point[1] > 0 for point in tps)
    assert data["metrics"]["tps_window"] == round(
        sum(point[1] for point in tps) / len(tps), 3
    )
    nim_model = by_id["nim"]["models"][0]
    assert nim_model["metrics"]["tps_window"] > 0


def test_prototype_is_offline_and_preserves_table_shape(page: str) -> None:
    assert "fetch(" not in page
    assert "setInterval(" not in page
    assert "prototype-banner" in page
    assert "紫色折线 = TTFT（右轴 ms / s）" in page
    assert page.count("TTFT 检测") >= 1
    assert "TTFT 实测" not in page
    assert 'colspan="11"' in page
    assert 'colspan="12"' not in page
    assert "setText(cells[11], values[11])" not in page
    assert 'drawTtftSpark(cells[9].querySelector("canvas.spark")' in page
    assert 'data-right-axis", "TTFT ms / s"' in page
    assert 'chartType: "ttftCombo"' in page
    assert 'c.lines || [{name: "TPS"' in page
    assert 'p[1] != null && p[0] >= chartStart' in page
    assert "drawTtftCombo(cv, lines, c.ttftPoints || [], opts)" in page
    assert "每秒自动刷新 · 点击账号行" not in page
    script = re.search(r"<script>(.*)</script>", page, re.S)
    assert script
    result = subprocess.run(
        ["node", "--check", "-"], input=script.group(1), text=True,
        capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_ttft_combo_compact_empty_state_and_fonts(page: str) -> None:
    charts = (ROOT / "scripts" / "ttft_charts.js").read_text()
    primitives = re.search(
        r"(function prepare\(canvas\) \{.*?\n\})\nfunction drawEmpty", page, re.S,
    )
    assert primitives
    dashboard_spec = importlib.util.spec_from_file_location(
        "ttft_dashboard", ROOT / "scripts" / "nim_dashboard.py",
    )
    dashboard = importlib.util.module_from_spec(dashboard_spec)
    assert dashboard_spec.loader is not None
    dashboard_spec.loader.exec_module(dashboard)
    formatter = re.search(
        r"(function fmtTtftMs\(ms\) \{.*?\n\})", dashboard.PAGE, re.S,
    )
    assert formatter
    script = r"""
const assert = require("node:assert/strict");
const DATA = {window: {bucket_s: 1}};
const BLUE = "#58a6ff";
function getComputedStyle() { return {height: "48px"}; }
let tooltipText = "";
function hideChartTooltip(canvas) { canvas.title = ""; }
function showChartTooltip(canvas, event, text) {
  canvas.title = text;
  tooltipText = text;
}
function shortTime(ts) { return String(ts); }
function shortDateTime(ts) { return String(ts); }
let pointer = {x: 76, y: 24};
function chartPoint() { return pointer; }
function makeCanvas() {
  const calls = [];
  const ctx = {font: "", textAlign: "", textBaseline: "", fillStyle: "",
    strokeStyle: "", lineWidth: 1, globalAlpha: 1};
  for (const name of ["clearRect", "beginPath", "moveTo", "lineTo",
    "stroke", "fillRect", "setLineDash"]) {
    ctx[name] = (...args) => calls.push({name, args});
  }
  ctx.fillText = (...args) => calls.push({name: "fillText", args,
    font: ctx.font, align: ctx.textAlign, baseline: ctx.textBaseline});
  ctx.measureText = text => ({width: String(text).length * 5});
  const dataset = {};
  const canvas = {width: 190, height: 48, clientWidth: 190,
    clientHeight: 48, title: "", calls, ctx,
    setAttribute(key, value) {
      const dataKey = key.slice(5).replace(/-([a-z])/g,
        (_, char) => char.toUpperCase());
      dataset[dataKey] = value;
    },
    getContext() { return ctx; }};
  Object.defineProperty(canvas, "dataset", {value: dataset});
  return canvas;
}
function draw(tps, ttft, width = 190) {
  const canvas = makeCanvas();
  canvas.width = canvas.clientWidth = width;
  drawTtftCombo(canvas, [{name: "TPS", values: tps, color: BLUE}],
    [{name: "TTFT", values: ttft, color: "#d2a8ff"}],
    {windowStart: 100, windowEnd: 110});
  return canvas;
}
function texts(canvas) { return canvas.calls.filter(c => c.name === "fillText"); }
function assertEmpty(canvas) {
  assert.deepEqual(texts(canvas).map(c => c.args), [["无数据", 95, 24]]);
  assert.equal(texts(canvas)[0].font, "10px sans-serif");
  assert.equal(texts(canvas)[0].align, "center");
  assert.equal(texts(canvas)[0].baseline, "middle");
  assert.equal(canvas.calls.filter(c => c.name === "stroke").length, 0);
  assert.equal(canvas.calls.filter(c => c.name === "fillRect").length, 0);
  assert.equal(canvas.onmousemove, null);
  assert.equal(canvas.title, "");
}
""" + primitives.group(1) + formatter.group(1) + charts + r"""
assert.equal(fmtTtftMs(null), "–");
assert.equal(fmtTtftMs(999), "999 ms");
assert.equal(fmtTtftMs(1000), "1.00 s");
assert.equal(fmtTtftMs(1250), "1.25 s");
assert.equal(fmtTtftMs(31520), "31.5 s");
const noSamples = draw([], []);
assertEmpty(noSamples);
assert.equal(noSamples.dataset.ttftPoints, "0");

const zeroOnly = draw([[100, 0], [105, 0]], []);
assertEmpty(zeroOnly);
assert.equal(zeroOnly.dataset.tpsNonzero, "0");

const zeroWithTtft = draw([[100, 0], [105, 0]], [[104, 250, 1], [110, 500, 2]]);
const zeroTtftTexts = texts(zeroWithTtft);
assert(zeroTtftTexts.some(c => c.args[0] === "TPS 0"));
assert(zeroTtftTexts.every(c => c.font === "9px sans-serif"));
assert(zeroTtftTexts.every(c => !String(c.args[0]).includes("窗口内无输出")));
assert.equal(zeroWithTtft.dataset.ttftPoints, "2");
assert(zeroWithTtft.calls.some(c => c.name === "stroke"));
pointer = {x: 34 + (104 - 100) / 10 * (190 - 76), y: 18};
zeroWithTtft.onmousemove({});
assert.match(zeroWithTtft.title, /TTFT · 250 ms · 1 条样本/);
assert.equal(tooltipText, zeroWithTtft.title);
const seconds = draw([[100, 0]], [[104, 1250, 1]]);
assert(texts(seconds).some(c => c.args[0] === "TTFT · s"));
assert(texts(seconds).some(c => c.args[0] === "1.25"));
pointer = {x: 34 + (104 - 100) / 10 * (190 - 76), y: 18};
seconds.onmousemove({});
assert.match(seconds.title, /TTFT · 1.25 s · 1 条样本/);

const normal = draw([[100, 2], [105, 4]], [[100, 250, 1], [105, 500, 2]]);
assert(texts(normal).every(c => c.font === "9px sans-serif"));
assert.equal(normal.dataset.tpsBars, "2");
assert.equal(normal.dataset.ttftPoints, "2");
pointer = {x: 34 + (105 - 100) / 10 * (190 - 76), y: 18};
normal.onmousemove({});
assert.match(normal.title, /TPS · 4.00 tokens\/s/);
normal.onmouseleave();
assert.equal(normal.title, "");

const expanded = draw([[100, 2]], [[100, 250, 1]], 600);
assert(texts(expanded).some(c => c.font === "11px sans-serif"));
assert(texts(expanded).some(c => c.font === "10px sans-serif"));
"""
    result = subprocess.run(
        ["node", "-e", script], text=True, capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
