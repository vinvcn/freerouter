#!/usr/bin/env python3
"""Aggregated live dashboard for all nim_openai wrapper instances.

Scans ~/.local/share/nim-openai/instances/*/env, polls each wrapper's
/health and /metrics endpoints once per second (one thread per
instance), and serves a realtime HTML panel plus /api/stats JSON on
NIM_DASHBOARD_PORT (default 8010). Stdlib only.

Run ``scripts/nim_dashboard.py terminal`` for a terminal client of the
same data, including selectable instance detail views. It adds no
wrapper traffic and can run while the web dashboard remains in systemd.
"""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

INSTANCES_DIR = os.path.expanduser("~/.local/share/nim-openai/instances")
PORT = int(os.environ.get("NIM_DASHBOARD_PORT", "8010"))
POLL_INTERVAL_S = 1.0
RESCAN_INTERVAL_S = 15.0
HISTORY_LEN = 180  # ~3 minutes of per-second samples

# Unified router (nim-router.service): what clients get told to call.
ROUTER_PORT = int(os.environ.get("NIM_ROUTER_PORT", "8011"))
ROUTER_V1 = f"http://127.0.0.1:{ROUTER_PORT}/v1"
DEFAULT_MODEL = os.environ.get("NIM_ROUTER_DEFAULT", "kimi-k3.1-pro")
DEFAULT_INSTANCE = os.environ.get(
    "NIM_ROUTER_DEFAULT_INSTANCE", "kimi-k3.1-pro-ph01"
)

_lock = threading.Lock()
# name -> {"config": {...}, "metrics": dict|None, "health": dict|None,
#          "history": deque, "up": bool, "error": str|None,
#          "updated": float, "last_success": float}
state: dict[str, dict] = {}
_pollers: dict[str, threading.Thread] = {}
# Router metrics are stored separately from instance state to avoid
# api_stats treating the router entry as a wrapper instance.
router_state: dict = {"routing": None, "updated": 0.0}
router_history: deque = deque(maxlen=HISTORY_LEN)


def record_router_sample(routing: dict | None, now: float) -> None:
    """Record current values and counter deltas for the overview charts."""
    if routing is None:
        router_history.append([now, None, None, None])
        return
    previous = router_state.get("routing") or {}
    inflight = routing.get("inflight") or {}
    active = sum(int(value or 0) for value in inflight.values())
    prompt = int(routing.get("prompt_tokens_total") or 0)
    cached = int(routing.get("cached_tokens_total") or 0)
    old_prompt = int(previous.get("prompt_tokens_total") or 0)
    old_cached = int(previous.get("cached_tokens_total") or 0)
    prompt_delta = prompt - old_prompt
    cached_delta = cached - old_cached
    cache_rate = (
        cached_delta / prompt_delta * 100
        if previous and prompt_delta > 0 and cached_delta >= 0
        else None
    )
    old_overflow = int(previous.get("overflow_routes") or 0)
    current_overflow = int(routing.get("overflow_routes") or 0)
    overflow = (
        max(0, current_overflow - old_overflow)
        if current_overflow >= old_overflow else 0
    )
    router_history.append([now, active, cache_rate, overflow])
    router_state["routing"] = routing


def router_poll_loop() -> None:
    """Poll only /metrics: never wake a Playground tab for the dashboard."""
    url = f"http://127.0.0.1:{ROUTER_PORT}/metrics"
    while True:
        routing = None
        try:
            metrics = _fetch_json(url)
            routing = metrics.get("routing")
        except (urllib.error.URLError, OSError, ValueError):
            routing = None
        with _lock:
            now = time.time()
            record_router_sample(routing, now)
            router_state["routing"] = routing
            router_state["updated"] = now
        time.sleep(POLL_INTERVAL_S)


# -- discovery ----------------------------------------------------------

def parse_env(path: str) -> dict[str, str]:
    out: dict[str, str] = {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            out[key.strip()] = value
    return out


def discover() -> list[dict[str, str]]:
    found: list[dict[str, str]] = []
    try:
        names = sorted(os.listdir(INSTANCES_DIR))
    except OSError:
        return found
    for name in names:
        env_path = os.path.join(INSTANCES_DIR, name, "env")
        if not os.path.isfile(env_path):
            continue
        env = parse_env(env_path)
        if "NIM_PORT" not in env:
            continue
        found.append(
            {
                "name": env.get("NIM_INSTANCE", name),
                "dir": name,
                "port": env["NIM_PORT"].strip(),
                "proxy": env.get("NIM_PH_PROXY", "?"),
                "node": env.get("NIM_NODE_LABEL", "?"),
                "label": env.get("NIM_TAB_LABEL", name),
            }
        )
    return found


# -- polling ------------------------------------------------------------

def _fetch_json(url: str, timeout: float = 2.0) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def poll_loop(cfg: dict[str, str]) -> None:
    name = cfg["name"]
    base = f"http://127.0.0.1:{cfg['port']}"
    while name in state:
        metrics = None
        health = None
        error = None
        try:
            metrics = _fetch_json(f"{base}/metrics")
            health = _fetch_json(f"{base}/health")
        except (urllib.error.URLError, OSError, ValueError) as exc:
            error = f"{type(exc).__name__}: {exc}"
        now = time.time()
        with _lock:
            entry = state.get(name)
            if entry is None:
                return
            entry["up"] = (
                error is None
                and bool(metrics and metrics.get("ok"))
                and bool(health and health.get("ok"))
            )
            entry["error"] = error
            entry["updated"] = now
            if health:
                entry["health"] = health
            if metrics and metrics.get("ok"):
                entry["metrics"] = metrics
                entry["last_success"] = now
                wins = metrics.get("windows") or {}
                entry["history"].append(
                    [
                        now,
                        float(wins.get("tps_1s") or 0.0),
                        float(wins.get("tps_10s") or 0.0),
                        float(wins.get("tps_60s") or 0.0),
                        int(metrics.get("active_streams") or 0),
                    ]
                )
        time.sleep(POLL_INTERVAL_S)


def ensure_poller(cfg: dict[str, str]) -> None:
    name = cfg["name"]
    with _lock:
        entry = state.get(name)
        if entry is not None:
            entry["config"] = cfg
        if name in _pollers and _pollers[name].is_alive():
            return
        if entry is None:
            entry = {
                "config": cfg,
                "metrics": None,
                "health": None,
                "history": deque(maxlen=HISTORY_LEN),
                "up": False,
                "error": "waiting for first poll",
                "updated": 0.0,
                "last_success": 0.0,
            }
            state[name] = entry
    thread = threading.Thread(target=poll_loop, args=(cfg,), daemon=True)
    _pollers[name] = thread
    thread.start()


def rescan_loop() -> None:
    while True:
        for cfg in discover():
            ensure_poller(cfg)
        time.sleep(RESCAN_INTERVAL_S)


# -- reporting ----------------------------------------------------------

def _instance_snapshot(name: str, entry: dict, now: float) -> dict:
    """Copy one instance's state while the collection lock is held."""
    return {
        "name": name,
        "config": dict(entry["config"]),
        "up": entry["up"],
        "error": entry["error"],
        "age_s": round(now - entry["updated"], 1) if entry["updated"] else None,
        "last_success_age_s": (
            round(now - entry["last_success"], 1)
            if entry["last_success"]
            else None
        ),
        "metrics": entry["metrics"],
        "health": entry["health"],
        "history": list(entry["history"]),
    }


def api_instance(name: str) -> dict:
    """Detailed snapshot of one instance (no extra wrapper traffic)."""
    with _lock:
        entry = state.get(name)
        if entry is None:
            return {"ok": False, "error": "unknown instance"}
        return {
            "ok": True,
            "now": time.time(),
            "instance": _instance_snapshot(name, entry, time.time()),
        }


def global_tps_history(instances: list[dict], now: float) -> list[list[float]]:
    """Sum TPS 10s across nodes, aligning their independently polled clocks.

    A missing node sample means no data at that instant, not zero throughput.
    Only sum nodes with a sample at most two seconds older than the newest one.
    """
    points = sorted(
        (float(row[0]), float(row[2]))
        for inst in instances
        for row in inst["history"]
        if now - float(row[0]) <= HISTORY_LEN
    )
    timeline: list[list[float]] = []
    latest_by_node: dict[str, tuple[float, float]] = {}
    positions = {inst["config"]["name"]: 0 for inst in instances}
    for ts in sorted({ts for ts, _ in points}):
        for inst in instances:
            history = inst["history"]
            index = positions[inst["name"]]
            while index < len(history) and float(history[index][0]) <= ts:
                latest_by_node[inst["name"]] = (
                    float(history[index][0]), float(history[index][2])
                )
                index += 1
            positions[inst["name"]] = index
        total = sum(
            value for sample_ts, value in latest_by_node.values()
            if ts - sample_ts <= POLL_INTERVAL_S * 2
        )
        timeline.append([ts, round(total, 3)])
    return timeline


def api_stats() -> dict:
    now = time.time()
    with _lock:
        instances = [
            _instance_snapshot(name, entry, now)
            for name, entry in sorted(state.items())
        ]
    total_tps_10s = 0.0
    total_tps_60s = 0.0
    total_active = 0
    for inst in instances:
        wins = (inst["metrics"] or {}).get("windows") or {}
        total_tps_10s += float(wins.get("tps_10s") or 0.0)
        total_tps_60s += float(wins.get("tps_60s") or 0.0)
        total_active += int((inst["metrics"] or {}).get("active_streams") or 0)
    return {
        "ok": True,
        "now": now,
        "totals": {
            "tps_10s": round(total_tps_10s, 3),
            "tps_60s": round(total_tps_60s, 3),
            "active_streams": total_active,
            "instances": len(instances),
            "instances_up": sum(1 for i in instances if i["up"]),
        },
        "instances": instances,
        "global_tps_history": global_tps_history(instances, now),
        "router": router_state.get("routing"),
        "router_history": list(router_history),
    }


PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NIM instances — live TPS</title>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body { margin: 0; background: #0d1117; color: #c9d1d9;
         font: 16px/1.6 -apple-system, "Segoe UI", "Noto Sans CJK SC", sans-serif; }
  header { max-width: 1400px; margin: auto; padding: 24px 20px 14px;
           display: flex; justify-content: space-between; gap: 16px; flex-wrap: wrap; }
  h1 { font-size: 24px; margin: 0; color: #e6edf3; }
  h2 { font-size: 19px; margin: 28px 0 10px; color: #e6edf3; }
  .totals { color: #8b949e; align-self: center; }
  main { max-width: 1400px; margin: auto; padding: 0 20px 30px; }
  .summary { display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; }
  .summary > div { background: #10161f; border: 1px solid #30363d;
                   border-radius: 8px; padding: 18px; }
  .summary .label { display: block; color: #8b949e; }
  .summary strong { display: block; color: #58a6ff; font-size: 38px; line-height: 1.3; }
  .summary span:last-child { color: #8b949e; font-size: 13px; }
  .hint { color: #8b949e; font-size: 14px; }
  .trend { display: block; width: 100%; height: 70px; margin-top: 14px; }
  .summary .chart-label { display: block; color: #8b949e; font-size: 12px; }
  table { border-collapse: collapse; width: 100%; background: #10161f; font-size: 14px; }
  th, td { padding: 10px 12px; border-bottom: 1px solid #21262d; text-align: left;
           vertical-align: middle; }
  th { color: #8b949e; font-size: 12px; white-space: nowrap; }
  .tps { color: #58a6ff; font-weight: 700; }
  .err { color: #f85149; font-size: 12px; max-width: 200px;
         overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  footer { max-width: 1400px; margin: auto; color: #8b949e; font-size: 13px; padding: 0 20px 20px; }
  .dot { display: inline-block; width: 10px; height: 10px; border-radius: 50%;
         margin-right: 8px; background: #484f58; }
  .dot.ok { background: #3fb950; }
  .dot.down { background: #f85149; }
  .name { color: #e6edf3; text-decoration: none; }
  .name:hover { color: #58a6ff; text-decoration: underline; }
  .sub { color: #8b949e; font-size: 13px; }
  .active { font-size: 20px; font-weight: 600; }
  .api { margin-top: 22px; color: #8b949e; font-size: 14px; line-height: 2; }
  code { background: #161b22; color: #79c0ff; padding: 2px 6px; border-radius: 4px; }
  @media (max-width: 1000px) { .summary { grid-template-columns: repeat(2, 1fr); } }
  @media (max-width: 650px) {
    th, td { padding: 8px 6px; font-size: 12px; }
  }
</style>
</head>
<body>
<header><h1>NIM 自动路由</h1><span class="totals" id="totals">读取中…</span></header>
<main>
  <div class="summary">
    <div><span class="label">全局 TPS</span><strong id="global-tps">–</strong><span>tokens / 秒（10 秒平均）</span>
      <canvas id="global-tps-trend" class="trend" tabindex="0"
              title="最近 3 分钟所有节点的 TPS 10s 之和"></canvas>
      <span class="chart-label">最近 3 分钟 · 所有节点输出速度之和</span></div>
    <div><span class="label">正在处理</span><strong id="active">–</strong><span>条请求</span>
      <canvas id="active-trend" class="trend" title="最近 3 分钟并发请求数"></canvas>
      <span class="chart-label">最近 3 分钟 · 并发请求数</span></div>
    <div><span class="label">缓存命中率</span><strong id="cache">–</strong><span>越高越好</span>
      <canvas id="cache-trend" class="trend" title="最近 3 分钟每批请求的缓存命中率"></canvas>
      <span class="chart-label">最近 3 分钟 · 0–100%</span></div>
    <div><span class="label">满载转移</span><strong id="overflow">–</strong><span>次（累计）</span>
      <canvas id="overflow-trend" class="trend" title="最近 3 分钟每秒新增转移次数"></canvas>
      <span class="chart-label">最近 3 分钟 · 每秒新增次数</span></div>
  </div>
  <p class="hint">同一会话尽量走同一节点；节点满 2 条就转去空闲节点；空闲 5 分钟后忘掉粘连。</p>
  <h2>节点详情</h2>
  <table>
    <thead><tr>
      <th>节点</th><th>状态</th><th>正在处理</th><th>TPS 1s</th><th>TPS 10s</th>
      <th>TPS 60s</th><th>请求 60s</th><th>错误 60s</th>
      <th>Tokens（输入/输出）</th><th>TPS 10s · 最近 3 分钟</th><th>最近错误</th>
    </tr></thead>
    <tbody id="rows"></tbody>
  </table>
  <div class="api">
    <h2>如何连接和使用？</h2>
    <p>所有请求都发送到同一个地址：<code>__ROUTER_V1__/chat/completions</code></p>
    <p>
      <a href="__ROUTER_V1__/models" target="_blank">查看模型列表</a> ·
      <a href="__ROUTER_BASE__/health" target="_blank">健康检查</a> ·
      <a href="/how-to-connect.html" target="_blank">连接与使用说明（curl / Python / OpenCode）</a>
    </p>
    <p class="sub">Base URL：<code>__ROUTER_V1__</code> · API Key 填 <code>dummy</code> ·
      默认模型 <code>__DEFAULT_MODEL__</code> 自动选节点；完整节点名（如
      <code>__DEFAULT_INSTANCE__</code>）固定节点；未知名称返回 <code>model_not_found</code>。</p>
  </div>
</main>
<footer>每秒自动刷新 · 点击节点名称可查看技术详情</footer>
<script>
async function tick() {
  let data;
  try { data = await (await fetch("/api/stats")).json(); }
  catch {
    document.getElementById("totals").textContent = "读取失败，请检查看板服务";
    return;
  }
  const t = data.totals;
  document.getElementById("global-tps").textContent = fmt(t.tps_10s);
  const routing = data.router || {};
  const inflight = routing.inflight || {};
  document.getElementById("totals").textContent =
    `${t.instances_up} / ${t.instances} 个节点正常`;
  document.getElementById("active").textContent =
    data.router ? Object.values(inflight).reduce((a, b) => a + Number(b || 0), 0) : "–";
  document.getElementById("cache").textContent = data.router
    ? `${(100 * (routing.cache_hit_rate || 0)).toFixed(1)}%` : "–";
  document.getElementById("overflow").textContent = data.router
    ? routing.overflow_routes || 0 : "–";
  drawTrend("global-tps-trend", data.global_tps_history || [], 1, "#58a6ff",
    v => `${v.toFixed(2)} tokens/s`);
  const history = data.router_history || [];
  drawTrend("active-trend", history, 1, "#58a6ff", v => `${v} 条`);
  drawTrend("cache-trend", history, 2, "#3fb950", v => `${v.toFixed(1)}%`, 100);
  drawTrend("overflow-trend", history, 3, "#d29922", v => `${v} 次`);
  const rows = document.getElementById("rows");
  rows.innerHTML = "";
  for (const inst of data.instances || []) {
    const m = inst.metrics || {};
    const w = m.windows || {};
    const active = Number(m.active_streams || 0);
    const tr = document.createElement("tr");
    if (!inst.up) tr.style.opacity = ".55";
    tr.innerHTML = `
      <td><a class="name" href="/instance/${encodeURIComponent(inst.name)}">${inst.name}</a><br>
          <span class="sub">${inst.config.node} · 端口 ${inst.config.port} · ${inst.config.proxy}</span></td>
      <td><span class="dot ${inst.up ? "ok" : "down"}"></span>${inst.up ? "正常" : "异常"}<br>
          <span class="sub">${active >= 2 ? "已满" : "可接收"}</span></td>
      <td class="active">${active} / 2 条</td>
      <td>${fmt(w.tps_1s)}</td>
      <td class="tps">${fmt(w.tps_10s)}</td>
      <td>${fmt(w.tps_60s)}</td>
      <td>${w.req_60s ?? "–"}</td>
      <td class="${w.err_60s ? "err" : ""}">${w.err_60s ?? "–"}</td>
      <td class="sub">${m.prompt_tokens_total ?? "–"} / ${m.completion_tokens_total ?? "–"}</td>
      <td><canvas width="140" height="34"></canvas></td>
      <td class="err errcell">–</td>`;
    const errText = String(m.last_error || inst.error || "–");
    const errCell = tr.querySelector(".errcell");
    errCell.textContent = errText;
    if (errText !== "–") errCell.title = errText;
    rows.appendChild(tr);
    sparkline(tr.querySelector("canvas"), inst.history || []);
  }
}
function fmt(v) { return v == null ? "–" : Number(v).toFixed(2); }
function drawTrend(id, history, column, color, formatValue, fixedMax) {
  const canvas = document.getElementById(id);
  const ctx = canvas.getContext("2d");
  const w = canvas.width = canvas.clientWidth || 300;
  const h = canvas.height = 70;
  ctx.clearRect(0, 0, w, h);
  const samples = history.map(r => ({ts: r[0], value: r[column]}))
    .filter(r => r.value != null);
  if (!samples.length) {
    ctx.fillStyle = "#8b949e"; ctx.font = "12px sans-serif";
    ctx.fillText("暂无趋势数据", 4, 18);
    return;
  }
  const max = fixedMax || Math.max(1, ...samples.map(r => r.value));
  const latest = samples[samples.length - 1].value;
  ctx.fillStyle = "#8b949e"; ctx.font = "11px sans-serif";
  ctx.fillText(formatValue(max), 3, 11);
  ctx.textAlign = "right";
  ctx.fillText("当前 " + formatValue(latest), w - 3, 11);
  ctx.textAlign = "left";
  if (samples.length > 1) {
    ctx.beginPath();
    samples.forEach((r, i) => {
      const x = (i / (samples.length - 1)) * (w - 4) + 2;
      const y = h - 5 - (r.value / max) * (h - 25);
      i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
    });
    ctx.strokeStyle = color; ctx.lineWidth = 1.8; ctx.stroke();
  }
  canvas.onmousemove = event => {
    const rect = canvas.getBoundingClientRect();
    const index = Math.min(samples.length - 1, Math.max(0,
      Math.round((event.clientX - rect.left) / rect.width * (samples.length - 1))));
    const sample = samples[index];
    const age = Math.max(0, Math.round(history[history.length - 1][0] - sample.ts));
    canvas.title = `${formatValue(sample.value)} · ${age} 秒前`;
  };
}
function sparkline(canvas, history) {
  if (!history || history.length < 2) return;
  const ctx = canvas.getContext("2d");
  const w = canvas.width, h = canvas.height;
  const vals = history.map(r => r[2]);
  const max = Math.max(1, ...vals);
  ctx.beginPath();
  history.forEach((r, i) => {
    const x = (i / (history.length - 1)) * (w - 2) + 1;
    const y = h - 2 - (vals[i] / max) * (h - 6);
    i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
  });
  ctx.strokeStyle = "#58a6ff"; ctx.lineWidth = 1.5; ctx.stroke();
}
tick();
setInterval(tick, 1000);
</script>
</body>
</html>
"""


DETAIL_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>instance — NIM detail</title>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body { margin: 0; background: #0d1117; color: #c9d1d9;
         font: 14px/1.45 -apple-system, "Segoe UI", Roboto, sans-serif; }
  a { color: #58a6ff; text-decoration: none; }
  a:hover { text-decoration: underline; }
  header { padding: 14px 20px 10px; border-bottom: 1px solid #21262d;
           display: flex; gap: 18px; align-items: baseline; flex-wrap: wrap; }
  header h1 { font-size: 17px; margin: 0; color: #e6edf3; }
  header .back { color: #8b949e; font-size: 13px; }
  .status { font-size: 13px; color: #8b949e; }
  nav.links { margin-left: auto; font-size: 12px; display: flex; gap: 14px; }
  main { padding: 16px 20px 30px; max-width: 1100px; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
           gap: 12px; margin-bottom: 16px; }
  .card { background: #10161f; border: 1px solid #21262d; border-radius: 8px;
          padding: 12px 14px; }
  .card .k { color: #8b949e; font-size: 11px; text-transform: uppercase;
             letter-spacing: .05em; margin-bottom: 6px; }
  .card .v { color: #e6edf3; font-size: 22px; font-weight: 700;
             font-variant-numeric: tabular-nums; }
  .card.blue .v { color: #58a6ff; }
  .card.amber .v { color: #d29922; }
  .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%;
         margin-right: 7px; background: #484f58; }
  .dot.ok { background: #3fb950; box-shadow: 0 0 6px #3fb95088; }
  .dot.down { background: #f85149; box-shadow: 0 0 6px #f8514988; }
  .grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
  @media (max-width: 900px) { .grid2 { grid-template-columns: 1fr; } }
  h2 { font-size: 13px; color: #8b949e; text-transform: uppercase;
       letter-spacing: .05em; margin: 0 0 8px; }
  table { border-collapse: collapse; width: 100%; }
  td, th { padding: 6px 8px; border-bottom: 1px solid #161b22;
           text-align: left; vertical-align: top; }
  th { color: #8b949e; font-weight: 600; font-size: 12px; white-space: nowrap; }
  td { font-variant-numeric: tabular-nums; }
  .sub { color: #8b949e; font-size: 12px; word-break: break-all; }
  .errbox { border: 1px solid #f8514955; background: #f8514911; color: #f85149;
            border-radius: 8px; padding: 10px 14px; margin-top: 16px;
            font-size: 13px; white-space: pre-wrap; word-break: break-word; }
  .hidden { display: none; }
  canvas { width: 100%; height: 64px; background: #0d1117; display: block; }
  .chart { margin-bottom: 12px; }
  .chart .k { color: #8b949e; font-size: 11px; text-transform: uppercase;
              letter-spacing: .05em; margin-bottom: 4px; }
  .code { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
          background: #161b22; border-radius: 4px; padding: 1px 6px;
          color: #79c0ff; font-size: 12.5px; word-break: break-all; }
  pre.curl { background: #161b22; border-radius: 6px; padding: 10px 12px;
             margin: 6px 0 0; font-size: 12.5px; overflow-x: auto;
             font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }
  button.copy { margin-top: 6px; background: #161b22; border: 1px solid #30363d;
                border-radius: 5px; color: #79c0ff; font-size: 11px; padding: 3px 10px;
                cursor: pointer; }
  button.copy:hover { border-color: #58a6ff; color: #58a6ff; }
</style>
  <h1 id="title">…</h1>
  <span class="status" id="status"><span class="dot"></span>loading…</span>
  <nav class="links" id="links"></nav>
</header>
<main>
  <div class="cards" id="cards"></div>
  <div class="grid2">
    <div class="card"><h2>Instance</h2><table id="info"></table></div>
    <div class="card"><h2>Windows</h2><table id="wins"></table></div>
    <div class="card"><h2>Cumulative</h2><table id="totals"></table></div>
    <div class="card"><h2>Playground health</h2><table id="health"></table></div>
  </div>
  <div class="card" style="margin-top:16px">
    <h2>Trends · last 3 min (1s samples)</h2>
    <div class="grid2">
      <div class="chart"><div class="k">TPS 1s</div><canvas id="c1"></canvas></div>
      <div class="chart"><div class="k">TPS 10s</div><canvas id="c10"></canvas></div>
      <div class="chart"><div class="k">TPS 60s</div><canvas id="c60"></canvas></div>
      <div class="chart"><div class="k">Active streams</div><canvas id="ca"></canvas></div>
    </div>
  </div>
  <div class="card" id="connect" style="margin-top:16px">
    <h2>Call this node · via the unified API</h2>
    <table id="conn"></table>
    <pre class="curl" id="curlbox"></pre>
    <button class="copy" id="copybtn" type="button">copy curl</button>
  </div>
  <div id="lasterr" class="errbox hidden"></div>
</main>
<footer>auto-refreshes every 1s · data from the dashboard poller (no extra wrapper traffic)</footer>
<script>
const NAME = decodeURIComponent(location.pathname.split("/").pop() || "");
const ROUTER_V1 = "__ROUTER_V1__";
const DEFAULT_MODEL = "__DEFAULT_MODEL__";
const DEFAULT_INSTANCE = "__DEFAULT_INSTANCE__";
const fmt = (v, d=1) => (v==null ? "–" : Number(v).toFixed(d));
function curlFor(model) {
  return "curl " + ROUTER_V1 + "/chat/completions \\\n" +
    "  -H 'content-type: application/json' \\\n" +
    "  -d " + JSON.stringify(JSON.stringify({
      model: model,
      messages: [{role: "user", content: "你好"}],
    }));
}
document.getElementById("copybtn").addEventListener("click", async () => {
  const btn = document.getElementById("copybtn");
  try {
    await navigator.clipboard.writeText(document.getElementById("curlbox").textContent);
    btn.textContent = "copied ✓";
  } catch {
    btn.textContent = "select & copy manually";
  }
  setTimeout(() => { btn.textContent = "copy curl"; }, 1500);
});
function row(k, v) { return "<tr><th>" + k + "</th><td>" + v + "</td></tr>"; }
function cardHTML(cls, k, v) {
  return "<div class='card " + cls + "'><div class='k'>" + k +
         "</div><div class='v'>" + v + "</div></div>";
}
function drawSeries(canvas, values, color) {
  const ctx = canvas.getContext("2d");
  const w = canvas.width = canvas.clientWidth || 500;
  const h = canvas.height = 64;
  ctx.clearRect(0, 0, w, h);
  if (!values || values.length < 2) return;
  const max = Math.max(1, ...values);
  ctx.beginPath();
  values.forEach((v, i) => {
    const x = (i / (values.length - 1)) * (w - 2) + 1;
    const y = h - 4 - (v / max) * (h - 10);
    i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
  });
  ctx.strokeStyle = color; ctx.lineWidth = 1.6; ctx.stroke();
  ctx.lineTo(w - 1, h); ctx.lineTo(1, h); ctx.closePath();
  ctx.fillStyle = color + "22"; ctx.fill();
}
async function tick() {
  let data;
  try {
    data = await (await fetch("/api/instance/" + encodeURIComponent(NAME))).json();
  } catch { return; }
  if (!data.ok) {
    document.title = NAME + " · NIM instance detail";
    document.getElementById("title").textContent = NAME;
    document.getElementById("status").innerHTML =
      "<span class='dot down'></span>unknown instance";
    return;
  }
  const inst = data.instance;
  const cfg = inst.config || {};
  const m = inst.metrics || {};
  const w = m.windows || {};
  const h = inst.health || {};
  const pg = h.page || {};
  document.title = NAME + " · NIM instance detail";
  document.getElementById("title").textContent = NAME;
  const age = inst.age_s == null ? "" : " · polled " + fmt(inst.age_s, 0) + "s ago";
  document.getElementById("status").innerHTML =
    "<span class='dot " + (inst.up ? "ok" : "down") + "'></span>" +
    (inst.up ? "up" : "down") + age;

  const base = "http://127.0.0.1:" + cfg.port;
  const links = document.getElementById("links");
  links.innerHTML = "";
  [["/health", "wrapper health"], ["/metrics", "raw metrics"], ["/docs", "api docs"]]
    .forEach(([p, label]) => {
      const a = document.createElement("a");
      a.href = base + p; a.textContent = label; a.target = "_blank";
      links.appendChild(a);
    });

  document.getElementById("cards").innerHTML =
    cardHTML(inst.up ? "blue" : "", "Status", inst.up ? "up" : "down") +
    cardHTML("amber", "Active streams", fmt(m.active_streams, 0)) +
    cardHTML("blue", "TPS 1s", fmt(w.tps_1s, 2)) +
    cardHTML("blue", "TPS 10s", fmt(w.tps_10s, 2)) +
    cardHTML("blue", "TPS 60s", fmt(w.tps_60s, 2));

  document.getElementById("info").innerHTML =
    row("Port", cfg.port ?? "–") +
    row("Proxy", cfg.proxy ?? "–") +
    row("Node", cfg.node ?? "–") +
    row("Tab label", cfg.label ?? "–") +
    row("Wrapper uptime",
        m.uptime_s == null ? "–" : fmt(m.uptime_s, 0) + "s") +
    row("Last poll",
        inst.age_s == null ? "–" : fmt(inst.age_s, 0) + "s ago") +
    row("Last success",
        inst.last_success_age_s == null ? "never" : fmt(inst.last_success_age_s, 0) + "s ago");

  document.getElementById("conn").innerHTML =
    row("Base URL", "<span class='code'>" + ROUTER_V1 + "</span>") +
    row("Model", "<span class='code'>" + NAME + "</span>") +
    row("Route", ROUTER_V1 + "/chat/completions") +
    row("Direct wrapper", "<span class='code'>" + base + "/v1</span>") +
    (NAME === DEFAULT_INSTANCE
      ? row("Default", "<span class='sub'>" + DEFAULT_MODEL +
            " (no -ph01 suffix) routes here too</span>") : "")
    + row("Wrong model", "unknown model → <span class='code'>model_not_found</span> · no failover");
  const curlBox = document.getElementById("curlbox");
  curlBox.textContent = curlFor(NAME);

  const winRow = (label, s) =>
    "<tr><th>" + label + "</th>" +
    "<td class='num'>" + fmt(w["tps_" + s], 2) + "</td>" +
    "<td class='num'>" + fmt(w["req_" + s], 0) + "</td>" +
    "<td class='num'>" + fmt(w["err_" + s], 0) + "</td>" +
    "<td class='num'>" + fmt(w["ptok_" + s], 0) + "</td>" +
    "<td class='num'>" + fmt(w["dur_avg_" + s], 2) + "</td></tr>";
  document.getElementById("wins").innerHTML =
    "<tr><th></th><th>TPS</th><th>reqs</th><th>errs</th><th>ptok</th><th>avg dur (s)</th></tr>" +
    winRow("1s", "1s") + winRow("10s", "10s") + winRow("60s", "60s") +
    "<tr><th>reasoning</th><td class='num' colspan='5'>" +
    fmt(w.tps_60s_rtok, 2) + " tok/s (60s)</td></tr>";

  document.getElementById("totals").innerHTML =
    row("Requests", fmt(m.requests_total, 0)) +
    row("Errors", fmt(m.errors_total, 0)) +
    row("Prompt tokens", fmt(m.prompt_tokens_total, 0)) +
    row("Completion tokens", fmt(m.completion_tokens_total, 0));

  document.getElementById("health").innerHTML =
    row("ok", String(h.ok ?? "–")) +
    row("Backend", h.backend ?? "–") +
    row("Model", h.model ?? "–") +
    row("Page URL", "<span class='sub'>" + (pg.url ?? "–") + "</span>") +
    row("hCaptcha", pg.hcaptcha ?? "–") +
    row("Widget", String(pg.widget ?? "–") + (h.widget_id ? " · " + h.widget_id : "")) +
    row("CDP target", h.target_id ?? "–") +
    row("Proxy", h.proxy ?? "–");

  const hist = inst.history || [];
  drawSeries(document.getElementById("c1"), hist.map(r => r[1]), "#58a6ff");
  drawSeries(document.getElementById("c10"), hist.map(r => r[2]), "#58a6ff");
  drawSeries(document.getElementById("c60"), hist.map(r => r[3]), "#58a6ff");
  drawSeries(document.getElementById("ca"), hist.map(r => r[4]), "#d29922");

  const box = document.getElementById("lasterr");
  const errText = m.last_error
    ? "last request error (" + fmt(m.last_error_age_s, 0) + "s ago): " + m.last_error
    : (inst.error ? "poll error: " + inst.error : "");
  if (errText) { box.textContent = errText; box.classList.remove("hidden"); }
  else { box.classList.add("hidden"); }
}
tick();
setInterval(tick, 1000);
</script>
</body>
</html>
"""


def overview_page() -> str:
    return (
        PAGE.replace("__ROUTER_V1__", ROUTER_V1)
        .replace("__ROUTER_BASE__", f"http://127.0.0.1:{ROUTER_PORT}")
        .replace("__DEFAULT_MODEL__", DEFAULT_MODEL)
        .replace("__DEFAULT_INSTANCE__", DEFAULT_INSTANCE)
    )


def detail_page() -> str:
    return (
        DETAIL_PAGE.replace("__ROUTER_V1__", ROUTER_V1)
        .replace("__DEFAULT_MODEL__", DEFAULT_MODEL)
        .replace("__DEFAULT_INSTANCE__", DEFAULT_INSTANCE)
    )


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 (stdlib API)
        path = urllib.parse.urlsplit(self.path).path
        if path == "/api/stats":
            body = json.dumps(api_stats()).encode("utf-8")
            ctype = "application/json"
        elif path.startswith("/api/instance/"):
            name = urllib.parse.unquote(path[len("/api/instance/"):])
            result = api_instance(name)
            body = json.dumps(result).encode("utf-8")
            ctype = "application/json"
            if not result["ok"]:
                self.send_response(404)
                self.send_header("content-type", ctype)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
        elif path in ("/", "/index.html"):
            body = overview_page().encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif path.startswith("/instance/"):
            body = detail_page().encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif path == "/how-to-connect.html":
            doc = Path(__file__).resolve().parents[1] / "reports" / "router" / "how-to-connect.html"
            if doc.is_file():
                body = doc.read_bytes()
            else:
                body = b"<h1>how-to-connect.html not found</h1>"
            ctype = "text/html; charset=utf-8"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("content-type", ctype)
        self.send_header("content-length", str(len(body)))
        self.send_header("cache-control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args) -> None:  # silence request logs
        pass


def main() -> None:
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == "terminal":
        from nim_terminal import run_terminal
        run_terminal()
        return
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    threading.Thread(target=rescan_loop, daemon=True).start()
    threading.Thread(target=router_poll_loop, daemon=True).start()
    print(
        f"nim dashboard: http://127.0.0.1:{PORT} "
        f"(scanning {INSTANCES_DIR})",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
