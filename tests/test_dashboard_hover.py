from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = ROOT / "scripts" / "nim_dashboard.py"


def unified_hover_script() -> str:
    page = DASHBOARD.read_text(encoding="utf-8")
    start = page.index("// Shared hover layer for every old and new trend chart.")
    end = page.index("// -- cell builders", start)
    return page[start:end]


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_unified_hover_script_syntax() -> None:
    result = subprocess.run(
        ["node", "--check"], input=unified_hover_script(), text=True,
        capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_unified_hover_has_independent_positioned_tooltips_and_cleans_up() -> None:
    script = r"""
const assert = require("node:assert/strict");

class FakeElement {
  constructor(tagName) {
    this.tagName = tagName;
    this.children = [];
    this.parentElement = null;
    this.className = "";
    this.style = {};
    this.dataset = {};
    this.attributes = {};
    this.hidden = false;
    this.textContent = "";
    this.title = "";
    this.width = 200;
    this.height = 100;
    this.offsetWidth = 80;
    this.offsetHeight = 40;
    this.offsetLeft = 0;
    this.offsetTop = 0;
    this.rect = {left: 0, top: 0, width: 200, height: 100,
      right: 200, bottom: 100};
    this.classList = {
      contains: name => this.className.split(/\s+/).includes(name),
    };
  }
  append(...nodes) {
    for (const node of nodes) {
      if (node.parentElement) {
        const siblings = node.parentElement.children;
        const index = siblings.indexOf(node);
        if (index >= 0) siblings.splice(index, 1);
      }
      node.parentElement = this;
      this.children.push(node);
    }
  }
  replaceChildren(...nodes) {
    for (const child of this.children) child.parentElement = null;
    this.children = [];
    this.append(...nodes);
  }
  after(node) {
    assert(this.parentElement, "after() needs a parent");
    const siblings = this.parentElement.children;
    const index = siblings.indexOf(this);
    node.parentElement = this.parentElement;
    siblings.splice(index + 1, 0, node);
  }
  remove() {
    if (!this.parentElement) return;
    const siblings = this.parentElement.children;
    const index = siblings.indexOf(this);
    if (index >= 0) siblings.splice(index, 1);
    this.parentElement = null;
  }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  getAttribute(name) { return this.attributes[name] ?? null; }
  closest(selector) {
    if (selector === ".metrics > div") return null;
    for (let node = this; node; node = node.parentElement) {
      if (selector === "canvas" && node.tagName === "canvas") return node;
      if (selector.startsWith(".")) {
        const classes = selector.slice(1).split(".");
        if (classes.every(name => node.classList.contains(name))) return node;
      }
    }
    return null;
  }
  matches(selector) {
    if (selector === ":scope > .request-metric-grid") {
      return this.classList.contains("request-metric-grid") &&
        this.parentElement?.classList.contains("metrics");
    }
    if (selector === ":scope > div") return this.tagName === "div";
    if (selector === ":scope > .unified-chart-overlay") {
      return this.classList.contains("unified-chart-overlay");
    }
    const metricMatch = selector.match(
      /^\.request-metric-card\[data-metric-kind="([^"]+)"\] > canvas\.trend$/);
    if (metricMatch) {
      return this.tagName === "canvas" && this.classList.contains("trend") &&
        this.parentElement?.classList.contains("request-metric-card") &&
        this.parentElement.dataset.metricKind === metricMatch[1];
    }
    if (selector === ".unified-chart-tooltip:not([hidden])") {
      return this.classList.contains("unified-chart-tooltip") && !this.hidden;
    }
    if (selector === "canvas") return this.tagName === "canvas";
    if (selector === "canvas.trend") {
      return this.tagName === "canvas" && this.classList.contains("trend");
    }
    if (selector === "canvas:not(.unified-chart-overlay)") {
      return this.tagName === "canvas" &&
        !this.classList.contains("unified-chart-overlay");
    }
    if (selector.startsWith(".")) {
      return selector.slice(1).split(".")
        .every(name => this.classList.contains(name));
    }
    return this.tagName === selector;
  }
  querySelectorAll(selector) {
    const selectors = selector.split(",").map(item => item.trim());
    const matches = [];
    const visit = node => {
      for (const child of node.children) {
        if (selectors.some(item => child.matches(item))) matches.push(child);
        visit(child);
      }
    };
    visit(this);
    return matches;
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
  contains(node) {
    for (let current = node; current; current = current.parentElement) {
      if (current === this) return true;
    }
    return false;
  }
  getBoundingClientRect() { return this.rect; }
  get isConnected() { return document.body.contains(this); }
  getContext(kind) {
    assert.equal(kind, "2d");
    if (!this.context) {
      const calls = [];
      const record = name => (...args) => calls.push({name, args});
      this.context = {
        calls,
        clearRect: record("clearRect"), beginPath: record("beginPath"),
        moveTo: record("moveTo"), lineTo: record("lineTo"),
        stroke: record("stroke"), setLineDash: record("setLineDash"),
      };
    }
    return this.context;
  }
}

const document = {
  body: new FakeElement("body"),
  listeners: new Map(),
  createElement(tagName) { return new FakeElement(tagName); },
  querySelectorAll(selector) { return this.body.querySelectorAll(selector); },
  querySelector(selector) { return this.body.querySelector(selector); },
  addEventListener(type, listener, capture) {
    assert.equal(capture, true);
    const listeners = this.listeners.get(type) || [];
    listeners.push(listener);
    this.listeners.set(type, listeners);
  },
  dispatch(type, event) {
    for (const listener of this.listeners.get(type) || []) listener(event);
  },
};
const window = {};
const innerWidth = 1200, innerHeight = 700;
const shortDateTime = timestamp => `time:${timestamp}`;
const bucketReads = [];
function requestMetricBucketLines(bucket, kind) {
  bucketReads.push({bucket, kind});
  return [`${kind}-only:${bucket.value}`];
}
""" + unified_hover_script() + r"""
assert.equal(window.nimUnifiedChartHover, true);

const panel = new FakeElement("div");
panel.className = "metrics";
document.body.append(panel);
const metricGrid = new FakeElement("div");
metricGrid.className = "request-metric-grid";
panel.append(metricGrid);
const legacy = ["chart-tooltip", "request-metric-tooltip"].map(className => {
  const tip = new FakeElement("div");
  tip.className = className;
  document.body.append(tip);
  return tip;
});

const specs = [
  {kind: "gtps", label: "GTPS label", value: "gtps-only", left: 0, top: 100},
  {kind: "tps", label: "TPS label", value: "tps-only", left: 300, top: 220},
  {kind: "ttft", label: "TTFT label", value: "draw-only", left: 600, top: 340},
];
const charts = specs.map((spec, index) => {
  const card = new FakeElement("div");
  card.className = `request-metric-card ${spec.kind}`;
  card.dataset.metricKind = spec.kind;
  const label = new FakeElement("span");
  label.className = "label";
  label.textContent = spec.label;
  const canvas = new FakeElement("canvas");
  canvas.className = "trend";
  canvas._hoverSourceKey = `metrics:${spec.kind}`;
  canvas.rect = {left: spec.left, top: spec.top, width: 200, height: 100,
    right: spec.left + 200, bottom: spec.top + 100};
  canvas.offsetLeft = 10 + index;
  canvas.offsetTop = 20 + index;
  card.append(label, canvas);
  metricGrid.append(card);
  const values = [];
  if (index < 2) {
    canvas._chartHover = {
      t0: 100, t1: 200, left: 20, right: 20, top: 10, bottom: 10,
      values(timestamp) { values.push(timestamp); return [spec.value]; },
    };
  } else {
    canvas._drawState = {
      points: [{bucket: {ts: 100, end_ts: 200, value: "bucket-value"}}],
      t0: 100, t1: 200,
      margin: {left: 20, right: 20, top: 10}, innerH: 80,
      width: 200, height: 100, hoverY: null,
    };
  }
  return {canvas, card, spec, values};
});
const canvases = charts.map(chart => chart.canvas);
const overlays = () => panel.querySelectorAll(".unified-chart-overlay");
const tooltips = () => document.querySelectorAll(".unified-chart-tooltip");
const visibleTips = () => tooltips().filter(tip => !tip.hidden);
const move = (canvas, clientX, clientY) =>
  document.dispatch("mousemove", {target: canvas, clientX, clientY});
const calls = (overlay, name) =>
  overlay.getContext("2d").calls.filter(call => call.name === name);
const clearCounts = () => overlays().map(overlay => calls(overlay, "clearRect").length);

move(canvases[0], 100, 140);
assert.equal(overlays().length, 3, "one overlay per chart");
assert.equal(tooltips().length, 3, "one tooltip per chart");
assert.equal(visibleTips().length, 3, "tooltips must not collapse into one");
assert(legacy.every(tip => tip.hidden), "legacy tooltips are suppressed");
assert.deepEqual(charts.map(chart => chart.values), [[150], [150], []]);
assert.deepEqual(bucketReads, [{bucket: canvases[2]._drawState.points[0].bucket,
  kind: "ttft"}]);

const firstOverlays = [...overlays()];
const firstTips = [...tooltips()];
for (let index = 0; index < charts.length; index++) {
  const {canvas, spec} = charts[index];
  const overlay = firstOverlays[index];
  const tip = firstTips[index];
  assert.equal(tip._chart, canvas);
  assert.equal(tip.getAttribute("role"), "tooltip");
  assert.equal(tip.parentElement, document.body);
  assert.equal(canvas.dataset.crosshairTime, "150");
  assert.equal(tip.dataset.crosshairTime, "150");
  assert.equal(tip.children[0].textContent, spec.label);
  assert.equal(tip.children[1].textContent, "time:150");
  const ownValues = index === 2 ? ["ttft-only:bucket-value"] : [spec.value];
  assert.deepEqual(tip.children.slice(2).map(line => line.textContent), ownValues,
    "a chart tooltip must contain only its own values");
  assert.deepEqual(calls(overlay, "moveTo")[0].args, [100, 10]);
  assert.deepEqual(calls(overlay, "lineTo")[0].args, [100, 90]);
  assert.equal(overlay.style.width, "200px");
  assert.equal(overlay.style.height, "100px");
}

// Each tooltip follows its own cross, not the source pointer. The peer
// horizontal crosses are at y=50; the source cross follows pointer y=40.
assert.deepEqual(firstTips.map(tip => tip.style.left),
  ["112px", "412px", "712px"]);
assert.deepEqual(firstTips.map(tip => tip.style.top),
  ["120px", "250px", "370px"]);

move(canvases[0], 108, 150);
assert.equal(overlays().length, 3, "repeat hover reuses overlays");
assert.equal(tooltips().length, 3, "repeat hover reuses tooltips");
assert.deepEqual(overlays(), firstOverlays);
assert.deepEqual(tooltips(), firstTips);
const repeatTimestamps = canvases.map(canvas => canvas.dataset.crosshairTime);
assert.equal(new Set(repeatTimestamps).size, 1, "repeat hover stays synchronized");
assert.notEqual(repeatTimestamps[0], "150");
assert.equal(repeatTimestamps[0], String(charts[0].values.at(-1)));
assert.deepEqual(charts[1].values.at(-1), charts[0].values.at(-1));

// A chart in another panel shares the same absolute timestamp and gets its
// own tooltip too; synchronization is dashboard-wide, not panel-local.
const otherPanel = new FakeElement("div");
otherPanel.className = "metrics";
otherPanel.dataset.metrics = "other-model";
document.body.append(otherPanel);
const otherCard = new FakeElement("div");
otherCard.className = "request-metric-card other";
otherCard.dataset.metricKind = "other";
const otherLabel = new FakeElement("span");
otherLabel.className = "label";
otherLabel.textContent = "Other model";
const otherCanvas = new FakeElement("canvas");
otherCanvas.className = "trend";
otherCanvas.rect = {left: 900, top: 460, width: 200, height: 100,
  right: 1100, bottom: 560};
otherCanvas._chartHover = {
  t0: 100, t1: 200, left: 20, right: 20, top: 10, bottom: 10,
  values: timestamp => [`other:${timestamp}`],
};
otherCard.append(otherLabel, otherCanvas);
otherPanel.append(otherCard);
move(canvases[0], 100, 140);
assert.equal(visibleTips().length, 4, "all visible dashboard charts synchronize");
assert(otherCanvas.dataset.crosshairTime === "150");
assert(visibleTips().some(tip => tip._chart === otherCanvas &&
  tip.children[2].textContent === "other:150"));

// Request metric rendering replaces its canvases. Re-hovering must not be
// necessary: the refresh hook resolves the replacement and reads new values.
const oldSource = canvases[0];
const replacement = new FakeElement("canvas");
replacement.className = "trend";
replacement._hoverSourceKey = "metrics:gtps";
replacement.rect = oldSource.rect;
replacement._chartHover = {
  t0: 100, t1: 200, left: 20, right: 20, top: 10, bottom: 10,
  values: timestamp => [`new-data:${timestamp}`],
};
charts[0].card.replaceChildren(charts[0].card.children[0], replacement);
charts[0].canvas = replacement;
canvases[0] = replacement;
window.redrawUnifiedHover();
assert.equal(visibleTips().length, 4, "tooltips survive a data refresh");
const refreshedTip = visibleTips().find(tip => tip._chart === replacement);
assert(refreshedTip, "the replacement source canvas owns a live tooltip");
assert.equal(refreshedTip.children[2].textContent, "new-data:150");
assert.equal(replacement.dataset.crosshairTime, "150");
assert(otherCanvas.dataset.crosshairTime === "150");

function assertCleared(previousClearCounts, clearTimestamps = true) {
  assert.equal(visibleTips().length, 0);
  if (clearTimestamps) {
    assert(canvases.every(canvas => canvas.dataset.crosshairTime === undefined));
  }
  assert.deepEqual(clearCounts(), previousClearCounts.map(count => count + 1));
  assert(legacy.every(tip => tip.hidden));
}

let beforeClear = clearCounts();
document.dispatch("mouseout", {relatedTarget: null});
assertCleared(beforeClear);

move(canvases[0], 100, 140);
assert.equal(visibleTips().length, 4);
beforeClear = clearCounts();
document.dispatch("scroll", {});
assertCleared(beforeClear);

move(canvases[0], 100, 140);
legacy.forEach(tip => { tip.hidden = false; });
beforeClear = clearCounts();
window.redrawUnifiedHover();
assert.equal(visibleTips().length, 4, "a second refresh also keeps readings");
assert(legacy.every(tip => tip.hidden));

// Expanded cards keep only the hovered chart visible. Its tooltip is hosted
// by the card, but fixed-position coordinates remain viewport-based.
charts[1].card.className += " is-expanded";
move(canvases[1], 400, 260);
assert.equal(visibleTips().length, 1);
assert.equal(visibleTips()[0]._chart, canvases[1]);
assert.equal(visibleTips()[0].parentElement, charts[1].card);
assert.equal(visibleTips()[0].style.left, "412px");
assert.equal(visibleTips()[0].style.top, "240px");
assert.equal(charts[1].card.querySelectorAll(".unified-chart-tooltip").length, 1);
assert(canvases[0].dataset.crosshairTime === undefined);
assert(canvases[2].dataset.crosshairTime === undefined);
assert.equal(canvases[1].dataset.crosshairTime, "150");
"""
    result = subprocess.run(
        ["node", "-e", script], text=True, capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


REQUEST_CHART_ENV = r"""
const fs = require("node:fs");
const vm = require("node:vm");
const assert = require("node:assert/strict");

class ClassList {
  constructor(owner) { this.owner = owner; }
  values() { return this.owner.className.split(/\s+/).filter(Boolean); }
  contains(name) { return this.values().includes(name); }
  add(name) { if (!this.contains(name)) this.owner.className += ` ${name}`; }
  remove(name) {
    this.owner.className = this.values().filter(value => value !== name).join(" ");
  }
  toggle(name, force) {
    const enabled = force === undefined ? !this.contains(name) : force;
    if (enabled) this.add(name); else this.remove(name);
    return enabled;
  }
}

class FakeElement {
  constructor(tagName) {
    this.tagName = tagName;
    this.children = [];
    this.parentElement = null;
    this.className = "";
    this.classList = new ClassList(this);
    this.style = {};
    this.dataset = {};
    this.attributes = {};
    this.listeners = new Map();
    this.rect = {left: 0, top: 0, width: 300, height: 170,
      right: 300, bottom: 170};
    this.width = 300;
    this.height = 170;
    this.offsetWidth = 80;
    this.offsetHeight = 40;
    this.offsetLeft = 0;
    this.offsetTop = 0;
    this.hidden = false;
    this.focused = false;
  }
  append(...nodes) {
    for (const node of nodes) {
      node.parentElement = this;
      this.children.push(node);
    }
  }
  remove() {
    if (!this.parentElement) return;
    const siblings = this.parentElement.children;
    siblings.splice(siblings.indexOf(this), 1);
    this.parentElement = null;
  }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  focus() { this.focused = true; }
  matches(selector) {
    if (selector === "canvas") return this.tagName === "canvas";
    if (selector.startsWith(".")) {
      return selector.slice(1).split(".").every(name => this.classList.contains(name));
    }
    return this.tagName === selector;
  }
  closest(selector) {
    for (let node = this; node; node = node.parentElement) {
      if (node.matches(selector)) return node;
    }
    return null;
  }
  querySelectorAll(selector) {
    const matches = [];
    const visit = node => {
      for (const child of node.children) {
        if (child.matches(selector)) matches.push(child);
        visit(child);
      }
    };
    visit(this);
    return matches;
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
  getBoundingClientRect() { return this.rect; }
  get isConnected() { return document.body.contains(this); }
  contains(node) {
    for (let current = node; current; current = current.parentElement) {
      if (current === this) return true;
    }
    return false;
  }
  addEventListener(type, listener) { this.listeners.set(type, listener); }
  dispatch(type, event = {}) { this.listeners.get(type)?.(event); }
  getContext(kind) {
    assert.equal(kind, "2d");
    if (!this.context) {
      const calls = [];
      const record = name => (...args) => calls.push({name, args});
      this.context = {
        calls,
        clearRect: record("clearRect"), fillText: record("fillText"),
        fillRect: record("fillRect"), beginPath: record("beginPath"),
        moveTo: record("moveTo"), lineTo: record("lineTo"),
        stroke: record("stroke"), arc: record("arc"), fill: record("fill"),
        save: record("save"), restore: record("restore"),
        translate: record("translate"), rotate: record("rotate"),
        setLineDash: record("setLineDash"),
        getImageData: () => ({width: this.width, height: this.height}),
        putImageData: record("putImageData"),
      };
    }
    return this.context;
  }
}

const document = {
  body: new FakeElement("body"),
  listeners: new Map(),
  createElement(tagName) { return new FakeElement(tagName); },
  querySelectorAll(selector) { return this.body.querySelectorAll(selector); },
  querySelector(selector) { return this.body.querySelector(selector); },
  addEventListener(type, listener) { this.listeners.set(type, listener); },
  dispatch(type, event = {}) { this.listeners.get(type)?.(event); },
};
const window = new FakeElement("window");
const localStorage = {getItem: () => null, setItem: () => {}};
const innerWidth = 390, innerHeight = 844;
const animationFrames = [];
const requestAnimationFrame = callback => animationFrames.push(callback);
const flushAnimationFrames = () => animationFrames.splice(0).forEach(callback => callback());
const DATA = {now: 7260, window: {seconds: 7200, bucket_s: 60, label: "2h"}};
function windowSeconds() { return DATA.window.seconds; }
function windowLabel() { return DATA.window.label; }
const redrawCalls = [];
function redrawUnifiedHover() {
  redrawCalls.push([...document.querySelectorAll("canvas")]
    .map(canvas => canvas._drawState?.width || null));
}

function card(kind = "gtps", width = 300) {
  const element = new FakeElement("div");
  element.className = `request-metric-card ${kind}`;
  element.dataset.metricKind = kind;
  const button = new FakeElement("button");
  button.className = "request-metric-expand";
  const canvas = new FakeElement("canvas");
  canvas.className = "trend";
  canvas.rect = {left: 0, top: 0, width, height: 170, right: width, bottom: 170};
  canvas.width = width;
  element.append(button, canvas);
  document.body.append(element);
  return {element, button, canvas};
}
function gtpsBucket(ts, samples, value = 20) {
  return {ts, end_ts: ts + 60, gtps: samples ? value : null,
    gtps_avg: samples ? value : null, gtps_samples: samples,
    gtps_tokens: samples ? 100 : 0, generation_s_total: samples ? 5 : 0};
}
function requestBucket(kind, ts, bucketS, samples = 1) {
  const bucket = gtpsBucket(ts, samples);
  bucket.end_ts = ts + bucketS;
  Object.assign(bucket, {
    tps: samples ? 20 : null, tps_avg: samples ? 20 : null,
    tps_samples: samples, tokens: samples ? 100 : 0,
    duration_s_total: samples ? 5 : 0,
    ttft_samples: samples, ttft_total_ms: samples ? 2000 : 0,
    ttft_mean_ms: samples ? 1000 : null, ttft_stddev_ms: null,
    ttft_p30_ms: samples ? 900 : null, ttft_p90_ms: samples ? 1100 : null,
  });
  return bucket;
}
const source = fs.readFileSync("scripts/request_metric_charts.js", "utf8");
vm.runInNewContext(source, {document, window, localStorage, innerWidth, innerHeight,
  requestAnimationFrame, DATA, windowSeconds, windowLabel, redrawUnifiedHover,
  Date, Math, Number, String, Object, Array, Set, Map, JSON, console});
"""


def run_request_chart_script(body: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["node", "-e", REQUEST_CHART_ENV + body], text=True,
        cwd=ROOT, capture_output=True, check=False,
    )


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_request_chart_syntax() -> None:
    result = subprocess.run(
        ["node", "--check", "scripts/request_metric_charts.js"],
        cwd=ROOT, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_request_chart_shared_bucket_width_and_dynamic_copy() -> None:
    result = run_request_chart_script(r"""
const windows = [[60, 1], [300, 4], [1800, 19], [7200, 75], [21600, 225]];
for (const [windowS, bucketS] of windows) {
  DATA.now = windowS + bucketS + 0.5;
  DATA.window.seconds = windowS;
  DATA.window.bucket_s = bucketS;
  DATA.window.label = `${windowS}s`;
  const origin = Math.floor((DATA.now - windowS) / bucketS) * bucketS;
  const rows = Array.from({length: Math.ceil((DATA.now - origin) / bucketS)}, (_, index) =>
    requestBucket("gtps", origin + index * bucketS, bucketS,
      index === 2 || index === Math.ceil((DATA.now - origin) / bucketS) - 1 ? 1 : 0));
  const latest = rows.at(-1);
  assert(latest.ts < DATA.now && latest.end_ts > DATA.now, `${windowS}s live bucket`);
  for (const kind of ["gtps", "tps", "ttft"]) {
    const {element, canvas} = card(kind, 600);
    const metrics = {
      gtps: 20, gtps_avg: 19, gtps_samples: 3,
      gtps_tokens: 300, generation_s_total: 15,
      tps: 10, tps_avg: 9, tps_samples: 3,
      tokens: 300, duration_s_total: 30,
      ttft_mean_ms: 1000, ttft_stddev_ms: 100, ttft_samples: 3,
      ttft_total_ms: 3000, ttft_p30_ms: 900, ttft_p90_ms: 1200,
    };
    const html = window.requestMetricCell(kind, metrics, [], "测试");
    assert(html.includes(`${bucketS} 秒桶`), `${kind} ${windowS}s label`);
    if (kind === "gtps") {
      assert(html.includes("max(1s, 书写时间（不含 TTFT）)"));
      assert(html.includes("因 1 秒下限，GTPS 可能低于 TPS"));
      assert(html.includes("总书写时间（每条至少 1s）"));
    }
    window.drawRequestMetricCell(element, kind, rows);
    const state = canvas._drawState;
    assert.equal(state.bucketS, bucketS);
    assert.equal(state.t0, origin, `${kind} ${windowS}s grid origin`);
    assert.equal(state.t1, latest.end_ts, `${kind} ${windowS}s complete live bucket`);
    assert(state.t1 > DATA.now && state.t1 > state.t0);
    assert.equal(state.points.length, 2, `${kind} empty buckets stay null`);
    const point = state.points.at(-1);
    assert.equal(point.bucket, latest);
    const expectedWidth = (latest.end_ts - latest.ts) / (state.t1 - state.t0) * state.innerW;
    assert(Math.abs(point.right - point.left - expectedWidth) < 1e-9);
    assert(Math.abs(point.right - state.margin.left - state.innerW) < 1e-9);
    assert(Number.isFinite(point.center));
    canvas.onmousemove({clientX: canvas.width - state.margin.right, clientY: 50});
    assert.equal(Number(canvas.dataset.crosshairTime), latest.ts);
    assert(canvas.attributes["aria-label"].includes(`${bucketS} 秒桶`));
    // Overall card values come from window metrics, not from buckets.
    assert(html.includes("<strong>20.00</strong>") === (kind === "gtps"));
    assert(html.includes("<strong>10.00</strong>") === (kind === "tps"));
    assert(html.includes("总等待 3.00s") === (kind === "ttft"));
  }
}
""")
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_request_chart_live_domain_covers_complete_latest_bucket() -> None:
    result = run_request_chart_script(r"""
DATA.now = 1911;
DATA.window.seconds = 1800;
DATA.window.bucket_s = 19;
const origin = Math.floor((DATA.now - DATA.window.seconds) / DATA.window.bucket_s) *
  DATA.window.bucket_s;
const count = Math.ceil((DATA.now - origin) / DATA.window.bucket_s);
const rows = Array.from({length: count}, (_, index) =>
  requestBucket("gtps", origin + index * DATA.window.bucket_s, DATA.window.bucket_s,
    index === 2 || index === count - 1 ? 1 : 0));
assert.equal(origin, 95);
assert.equal(rows.at(-1).ts, 1900);
assert.equal(rows.at(-1).end_ts, 1919);
const {element, canvas} = card("gtps", 600);
window.drawRequestMetricCell(element, "gtps", rows);
const state = canvas._drawState;
assert.equal(state.t0, 95);
assert.equal(state.t1, 1919, "cover now and the backend's complete final bucket");
assert(state.t1 > DATA.now && state.t1 > state.t0);
assert.equal(state.points.length, 2, "empty buckets must not become zero");
const latest = state.points.at(-1);
assert.equal(latest.bucket, rows.at(-1));
assert(Math.abs(latest.right - state.margin.left - state.innerW) < 1e-9);
assert(latest.left >= state.margin.left && Number.isFinite(latest.center));
canvas.onmousemove({clientX: canvas.width - state.margin.right, clientY: 50});
assert.equal(Number(canvas.dataset.crosshairTime), 1900);
""")
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_request_chart_domain_uses_all_finite_bucket_edges() -> None:
    result = run_request_chart_script(r"""
DATA.now = 1796536940;
DATA.window.seconds = 300;
DATA.window.bucket_s = 4;
const start = 1796536640;
const rows = Array.from({length: 76}, (_, index) =>
  requestBucket("gtps", start + index * 4, 4, index === 75 ? 1 : 0));
assert.equal(rows.at(-1).end_ts, 1796536944);
const {element, canvas} = card("gtps", 600);
window.drawRequestMetricCell(element, "gtps", rows);
assert.equal(canvas._drawState.t0, start);
assert.equal(canvas._drawState.t1, 1796536944);
assert(canvas._drawState.t1 >= rows.at(-1).end_ts);
canvas.onmousemove({clientX: canvas.width - canvas._drawState.margin.right, clientY: 50});
assert.equal(Number(canvas.dataset.crosshairTime), DATA.now);

// The DOM series and DATA can come from different refresh snapshots. Do not
// assume array order, or let a stale final array entry hide a newer bucket.
const rotated = card("gtps", 600);
const rotatedRows = [rows.at(-1), ...rows.slice(0, -1)];
window.drawRequestMetricCell(rotated.element, "gtps", rotatedRows);
assert.equal(rotated.canvas._drawState.t0, start);
assert.equal(rotated.canvas._drawState.t1, 1796536944);
assert(rotated.canvas._drawState.points[0].right <=
  rotated.canvas.width - rotated.canvas._drawState.margin.right);

// Non-finite or inverted buckets are not real time ranges: ignore them for
// both the domain and drawing instead of producing an infinite x scale.
const guarded = card("gtps", 600);
const guardedRows = [requestBucket("gtps", start, 4),
  requestBucket("gtps", DATA.now, 4), requestBucket("gtps", start + 4, 4)];
guardedRows[1].end_ts = Infinity;
guardedRows[2].end_ts = guardedRows[2].ts - 4;
window.drawRequestMetricCell(guarded.element, "gtps", guardedRows);
assert.equal(guarded.canvas._drawState.t0, start);
assert.equal(guarded.canvas._drawState.t1, DATA.now);
assert.equal(guarded.canvas._drawState.points.length, 1);
assert(Number.isFinite(guarded.canvas._drawState.t0));
assert(Number.isFinite(guarded.canvas._drawState.t1));
""")
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_request_chart_full_domain_mobile_resize_and_hover() -> None:
    result = run_request_chart_script(r"""
const {element, canvas} = card("gtps", 495.5);
const rows = Array.from({length: 120}, (_, index) =>
  gtpsBucket(60 + index * 60, index === 20 || index === 90 ? 2 : 0));
element._requestBuckets = rows;
window.drawRequestMetricCell(element, "gtps", rows);
assert.equal(canvas._drawState.t0, 60);
assert.equal(canvas._drawState.t1, 7260);
assert.equal(canvas._drawState.points.length, 2, "empty buckets must not become zero");
assert.equal(canvas._drawState.points[0].bucket, rows[20]);
assert.equal(canvas._drawState.points[1].bucket, rows[90]);
assert(canvas._drawState.points[0].left >= canvas._drawState.margin.left);
assert(canvas._drawState.points[1].right <= canvas.width - canvas._drawState.margin.right);
assert.equal(canvas._drawState.ticks.at(0).ts, 60);
assert.equal(canvas._drawState.ticks.at(-1).ts, 7260);
assert(canvas._drawState.ticks.length <= 5, "2h ticks must remain readable");

// Standalone hover follows the absolute full-window coordinates after a
// refresh redraw too; the document-level unified layer disables this handler.
canvas.onmousemove({clientX: canvas._drawState.points[0].center,
  clientY: 50});
assert.equal(Number(canvas.dataset.crosshairTime), rows[20].ts);

// Simulate a live refresh that replaces the card with the expanded class.
window.toggleRequestMetricFullscreen(element);
flushAnimationFrames();
assert(element.classList.contains("is-expanded"));
assert(document.body.classList.contains("request-metric-modal-open"));
const replacement = card("gtps", 198);
replacement.element.classList.add("is-expanded");
element.remove();
replacement.element._requestBuckets = rows;
window.drawRequestMetricCell(replacement.element, "gtps", rows);
assert(replacement.button.attributes["aria-expanded"] === "true");
document.dispatch("keydown", {key: "Escape"});
flushAnimationFrames();
assert(!replacement.element.classList.contains("is-expanded"));
assert(!document.body.classList.contains("request-metric-modal-open"));
assert(replacement.button.attributes["aria-expanded"] === "false");

// Resize must use the real narrow CSS box, redraw before unified hover, and
// keep hover attached to the same (now resized) canvas.
redrawCalls.length = 0;
const overlay = new FakeElement("canvas");
overlay.className = "unified-chart-overlay";
overlay._chart = replacement.canvas;
overlay.style.width = "495.5px";
replacement.element.append(overlay);
replacement.canvas.rect.width = 180;
replacement.canvas.rect.right = 180;
window.dispatch("resize");
assert.equal(replacement.canvas.width, 180);
assert.equal(replacement.canvas._drawState.width, 180);
assert.equal(replacement.canvas._drawState.t0, 60);
assert.equal(replacement.canvas._drawState.t1, 7260);
assert.equal(overlay.style.width, "180px");
assert.equal(overlay.style.height, "170px");
assert.equal(redrawCalls.length, 1);
assert.equal(redrawCalls[0][0], 180, "hover redraw follows chart redraw");
replacement.canvas.onmousemove({
  clientX: replacement.canvas._drawState.points[0].center, clientY: 40});
assert.equal(Number(replacement.canvas.dataset.crosshairTime), rows[20].ts);
replacement.canvas.onmouseleave();
assert.equal(replacement.canvas.dataset.crosshairTime, undefined);

// Empty-series redraw cannot leave a stale hover state or intrinsic width.
window.drawRequestMetricCell(replacement.element, "gtps", []);
assert.equal(replacement.canvas.width, 180);
assert.equal(replacement.canvas._drawState, null);
assert.equal(replacement.canvas.onmousemove, null);
assert.equal(replacement.canvas.dataset.crosshairTime, undefined);
""")
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js not installed")
def test_request_chart_30min_domain_and_standalone_fallback() -> None:
    result = run_request_chart_script(r"""
DATA.now = 1800;
DATA.window.seconds = 1800;
DATA.window.bucket_s = 20;
const {element, canvas} = card("gtps", 240);
// Keep an aligned edge to isolate the real-time max(now, last.end_ts) rule.
const rows = Array.from({length: 90}, (_, index) =>
  requestBucket("gtps", index * 20, 20, index === 45 ? 1 : 0));
window.drawRequestMetricCell(element, "gtps", rows);
assert.equal(canvas._drawState.t0, 0);
assert.equal(canvas._drawState.t1, 1800);
assert.equal(canvas._drawState.ticks.map(tick => tick.ts).join(","), "0,900,1800");
assert.equal(canvas._drawState.points.length, 1);
assert.equal(canvas._drawState.points[0].bucket, rows[45]);

// Layout is based on each bucket's actual [ts, end_ts), not on a nominal
// global step. This also keeps a final partial bucket correctly sized.
DATA.now = 190;
DATA.window.seconds = 190;
DATA.window.bucket_s = 19;
const actual = card("gtps", 240);
const actualRows = [requestBucket("gtps", 0, 40), requestBucket("gtps", 40, 19),
  requestBucket("gtps", 171, 19)];
window.drawRequestMetricCell(actual.element, "gtps", actualRows);
const actualPoints = actual.canvas._drawState.points;
const actualX = ts => actual.canvas._drawState.margin.left +
  ts / 190 * actual.canvas._drawState.innerW;
actualPoints.forEach((point, index) => {
  assert(Math.abs(point.left - actualX(actualRows[index].ts)) < 1e-9);
  assert(Math.abs(point.right - actualX(actualRows[index].end_ts)) < 1e-9);
  assert(Math.abs(point.center - (point.left + point.right) / 2) < 1e-9);
});
actual.canvas.onmousemove({clientX: (actualPoints[0].left + actualPoints[0].right) / 2,
  clientY: 50});
assert.equal(Number(actual.canvas.dataset.crosshairTime), 0);

// Use a separate realm without DATA/windowSeconds to exercise the standalone
// fallback rather than accidentally depending on dashboard globals.
vm.runInNewContext(source, {document, window, localStorage, innerWidth, innerHeight,
  requestAnimationFrame, windowLabel, redrawUnifiedHover,
  Date, Math, Number, String, Object, Array, Set, Map, JSON, console});
const fallback = card("gtps", 200);
const fallbackRows = [gtpsBucket(100, 1), gtpsBucket(160, 0), gtpsBucket(220, 1)];
fallbackRows.forEach(row => { row.end_ts = row.ts + 60; });
window.drawRequestMetricCell(fallback.element, "gtps", fallbackRows);
assert.equal(fallback.canvas._drawState.t0, 100);
assert.equal(fallback.canvas._drawState.t1, 280);
assert.equal(fallback.canvas._drawState.points.length, 2);
""")
    assert result.returncode == 0, result.stdout + result.stderr
