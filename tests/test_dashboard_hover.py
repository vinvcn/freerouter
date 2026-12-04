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
