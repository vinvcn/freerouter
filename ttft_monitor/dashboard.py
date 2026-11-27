#!/usr/bin/env python3
"""Loopback-only operations dashboard for the continuous TTFT monitor."""

from __future__ import annotations

import asyncio
import json
import statistics
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import parse_qs

from ttft_monitor.monitor import (
    DASHBOARD_PORT,
    LAB,
    bucket_samples,
    load_monitor_state,
    read_jsonl,
    select_best_nodes,
    sort_nodes,
)
from ttft_monitor.monitor import node_latest as raw_node_latest

HOURS = {1, 2, 6, 12}
TPS_KINDS = {"generation", "end_to_end"}
SAFE_TOKEN_METRICS = {"completion_tokens", "max_tokens"}


class MonitorControl(Protocol):
    lab: Path

    def state(self) -> dict[str, Any]: ...
    def pause(self) -> None: ...
    def resume(self) -> None: ...
    def request_stop(self) -> None: ...


def without_tokens(value: Any) -> Any:
    """Copy JSON-shaped data while removing credentials and bearer material."""
    if isinstance(value, dict):
        cleaned = {}
        for key, item in value.items():
            normalized = str(key).lower().replace("-", "_")
            sensitive = normalized in {
                "token", "tokens", "authorization", "cookie", "cookies",
                "hcaptcha_token", "captcha_token", "access_token", "refresh_token",
                "id_token", "token_value", "token_usage", "lease",
            }
            if (
                normalized not in SAFE_TOKEN_METRICS
                and (sensitive or normalized.endswith(("_token", "_tokens")))
            ):
                continue
            cleaned[str(key)] = without_tokens(item)
        return cleaned
    if isinstance(value, (list, tuple)):
        return [without_tokens(item) for item in value]
    return value


def read_result_records(lab: Path = LAB) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for path in sorted((lab / "results").glob("*/*.jsonl")):
        records.extend(read_jsonl(path))
    return records


def merged_monitor_state(monitor: MonitorControl) -> dict[str, Any]:
    """Keep node metrics raw-backed, but never show stale controller status."""
    try:
        state = load_monitor_state(monitor.lab)
    except (OSError, ValueError, TypeError, KeyError):
        state = {}
    if not isinstance(state, dict):
        state = {}
    try:
        live = monitor.state()
    except Exception as exc:  # noqa: BLE001 - a broken controller must not kill the page
        live = {
            "running": False, "status": "unavailable",
            "last_error": f"控制器状态不可用：{exc}",
        }
    raw_nodes = state.get("nodes")
    state.update({key: value for key, value in live.items() if key != "nodes"})
    if not isinstance(raw_nodes, list):
        raw_nodes = live.get("nodes") if isinstance(live.get("nodes"), list) else []
    try:
        state["nodes"] = sort_nodes(raw_nodes, "ttft")
    except (KeyError, TypeError, ValueError):
        state["nodes"] = raw_nodes
    now = time.time()
    workers = []
    for worker in state.get("workers") or []:
        if not isinstance(worker, dict):
            continue
        current = dict(worker)
        if state.get("paused") and current.get("status") in {"starting", "probing"}:
            current["status"] = "paused"
        try:
            current["elapsed_s"] = round(
                max(0.0, now - float(current.get("started_ts") or now)), 1,
            )
        except (TypeError, ValueError):
            current["elapsed_s"] = None
        workers.append(current)
    state["workers"] = workers
    return without_tokens(state)


def _timestamp(record: dict[str, Any]) -> float:
    try:
        return float(record.get("started_ts") or 0)
    except (TypeError, ValueError):
        return 0.0


def _recent_attempt(record: dict[str, Any]) -> dict[str, Any]:
    attempt = without_tokens(record)
    if attempt.get("elapsed_s") is None:
        try:
            attempt["wait_s"] = round(
                float(attempt["ended_ts"]) - float(attempt["started_ts"]), 3,
            )
        except (KeyError, TypeError, ValueError):
            attempt["wait_s"] = None
    else:
        attempt["wait_s"] = attempt["elapsed_s"]
    return attempt


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    position = (len(values) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


def _window_metrics(samples: list[dict[str, Any]], tps: str) -> dict[str, Any]:
    samples = [
        sample for sample in samples
        if sample.get("error_code", sample.get("error_type")) not in {"cancelled", "interrupted"}
    ]
    key = "generation_tps" if tps == "generation" else "end_to_end_tps"
    ttft = [
        float(sample["ttft_ms"]) / 1000 for sample in samples
        if sample.get("ttft_ms") is not None
    ]
    rates = [
        float(sample[key]) for sample in samples
        if sample.get("success") is True and sample.get(key) is not None
    ]
    return {
        "requests": len(samples),
        "successes": sum(sample.get("success") is True for sample in samples),
        "ttft_avg_s": statistics.fmean(ttft) if ttft else None,
        "ttft_p90_s": _percentile(ttft, 0.9),
        "tps": tps,
        "tps_avg": statistics.fmean(rates) if rates else None,
        "tps_p90": _percentile(rates, 0.9),
    }


def _one_query_value(query: dict[str, list[str]], key: str) -> str:
    values = query.get(key)
    if values is None or len(values) != 1 or not values[0]:
        raise ValueError(f"invalid or missing {key}")
    return values[0]


def best_nodes(monitor: MonitorControl, query_string: str) -> dict[str, Any]:
    query = parse_qs(query_string, keep_blank_values=True)
    raw_count = _one_query_value(query, "count")
    try:
        count = int(raw_count)
    except ValueError as exc:
        raise ValueError("count must be an integer between 1 and 36") from exc
    profile = _one_query_value(query, "profile") if "profile" in query else "interactive"
    metadata = json.loads((monitor.lab / "nodes.json").read_text())
    completed_cycles = []
    for path in (monitor.lab / "cycles").glob("*.json"):
        try:
            cycle = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(cycle.get("completed_ts"), (int, float)):
            completed_cycles.append(cycle)
    completed_cycles.sort(key=lambda cycle: float(cycle["completed_ts"]))
    return without_tokens(select_best_nodes(
        read_result_records(monitor.lab), metadata, count=count, now=time.time(),
        profile=profile, completed_cycles=completed_cycles,
    ))


def node_detail(monitor: MonitorControl, query_string: str) -> dict[str, Any]:
    query = parse_qs(query_string, keep_blank_values=True)
    name = _one_query_value(query, "name")
    raw_hours = _one_query_value(query, "hours")
    tps = _one_query_value(query, "tps")
    if raw_hours not in {str(value) for value in HOURS}:
        raise ValueError("hours must be one of 1, 2, 6, 12")
    if tps not in TPS_KINDS:
        raise ValueError("tps must be generation or end_to_end")
    hours = int(raw_hours)
    state = merged_monitor_state(monitor)
    metadata = next(
        (row for row in state["nodes"] if row.get("name") == name), None,
    )
    if metadata is None:
        raise ValueError("unknown node")

    records = read_result_records(monitor.lab)
    attempts = sorted(
        (
            record for record in records
            if record.get("kind") == "measure" and record.get("node") == name
        ),
        key=_timestamp,
    )
    now = time.time()
    chart = bucket_samples(
        records, node=name, now=now, hours=hours, generation=tps == "generation",
    )
    buckets = chart["buckets"]
    start = buckets[0]["start_ts"]
    end = buckets[-1]["end_ts"]
    window = [record for record in attempts if start <= _timestamp(record) < end]
    latest = raw_node_latest([
        {
            **record,
            **({"ttft_ms": 0} if (
                record.get("success") is True and record.get("ttft_ms") is None
            ) else {}),
        }
        for record in records
    ], metadata, now)
    successful = [
        record for record in attempts if record.get("success") is True
    ]
    if successful:
        newest = successful[-1]
        latest["ttft_s"] = (
            float(newest["ttft_ms"]) / 1000
            if newest.get("ttft_ms") is not None else None
        )
        latest["generation_s"] = (
            float(newest["generation_ms"]) / 1000
            if newest.get("generation_ms") is not None else None
        )
    else:
        latest["ttft_s"] = None
        latest["generation_s"] = None
    errors = [record for record in attempts if record.get("success") is not True]
    return without_tokens({
        "node": latest,
        "tps": tps,
        "now": now,
        **chart,
        "metrics": _window_metrics(window, tps),
        "attempts": [_recent_attempt(record) for record in attempts[-20:]][::-1],
        "errors": [_recent_attempt(record) for record in errors[-20:]][::-1],
    })


PAGE = r'''<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>NVIDIA 36 节点持续监测</title>
<style>
:root{color-scheme:dark;--bg:#0d1519;--panel:#111d22;--ink:#dce7e8;--muted:#8da1a6;--line:#2a3b41;--cyan:#71d3df;--amber:#e3b76b;--red:#ef8c83;--green:#8ac9a5;--focus:#b4f4ff}*{box-sizing:border-box}[hidden]{display:none!important}body{margin:0;background:var(--bg);color:var(--ink);font:13px/1.5 "Noto Sans CJK SC","Microsoft YaHei",system-ui,sans-serif;font-variant-numeric:tabular-nums}button,select{font:inherit}button,select,a{touch-action:manipulation}button{cursor:pointer}button:disabled{cursor:not-allowed;opacity:.42}button:focus-visible,select:focus-visible,a:focus-visible,summary:focus-visible,[tabindex]:focus-visible{outline:2px solid var(--focus);outline-offset:3px}.shell{max-width:1680px;margin:auto;padding:0 22px 36px}.masthead{display:flex;align-items:center;justify-content:space-between;gap:18px;padding:20px 0 16px;border-bottom:1px solid var(--line)}.identity{display:flex;align-items:center;gap:13px}.sigil{width:9px;height:42px;background:var(--cyan);box-shadow:5px 0 0 #284e55;flex:none}h1{font-size:23px;line-height:1.2;letter-spacing:.02em;margin:0;font-weight:650}.subtitle{margin:4px 0 0;color:var(--muted);font-size:12px}.service{display:flex;align-items:center;gap:8px;white-space:nowrap;font-weight:600}.service:before{content:"";width:8px;height:8px;border-radius:50%;background:var(--green);box-shadow:0 0 0 3px #8ac9a51b}.service[data-state=paused]:before{background:var(--amber)}.service[data-state=stopped]:before,.service[data-state=error]:before{background:var(--red)}.toolbar{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.btn,select,.download{border:1px solid #40545b;background:#152329;color:var(--ink);border-radius:3px;min-height:34px;padding:6px 11px}.btn:hover:not(:disabled),.download:hover{border-color:var(--cyan);background:#1a2c32}.download{color:var(--cyan);text-decoration:none;display:inline-flex;align-items:center}.btn.danger{color:var(--red)}.cycle-strip{display:grid;grid-template-columns:minmax(240px,1.8fr) repeat(4,minmax(85px,.55fr)) minmax(150px,1fr);border-bottom:1px solid var(--line);background:var(--panel)}.cycle-cell{padding:12px 16px;border-right:1px solid var(--line);min-width:0}.cycle-cell:last-child{border:0}.label{display:block;color:var(--muted);font-size:11px;margin-bottom:3px}.cycle-cell strong{font:600 14px/1.4 ui-monospace,SFMono-Regular,Consolas,monospace;overflow-wrap:anywhere}.cycle-cell small{display:block;color:var(--muted);margin-top:2px}.count-success{color:var(--green)!important}.count-failed{color:var(--red)!important}.count-running{color:var(--cyan)!important}.logline{display:flex;justify-content:space-between;gap:14px;padding:8px 2px;color:var(--muted);border-bottom:1px solid var(--line);font:11px/1.5 ui-monospace,SFMono-Regular,Consolas,monospace}.alert{margin:12px 0 0;padding:9px 12px;border-left:3px solid var(--red);background:#2a1c1d;color:#ffc1ba;overflow-wrap:anywhere}.operations{display:flex;align-items:end;justify-content:space-between;gap:12px;flex-wrap:wrap;padding:17px 0 10px}.operations h2{font-size:15px;margin:0;font-weight:600}.operations p{margin:2px 0 0;color:var(--muted);font-size:12px}.sort-control{display:flex;align-items:center;gap:8px}.sort-control label{color:var(--muted)}.table-wrap{overflow:auto;border:1px solid var(--line);background:#0f191d}table{border-collapse:collapse;width:100%}th,td{text-align:left;border-bottom:1px solid #233339;padding:7px 10px;vertical-align:middle}th{position:sticky;top:0;z-index:2;background:#162228;color:#a9b9bd;font-size:11px;font-weight:500;white-space:nowrap}td.num,th.num{text-align:right;font-family:ui-monospace,SFMono-Regular,Consolas,monospace;white-space:nowrap}.node-table{min-width:1120px}.node-table tbody tr.node-row:hover{background:#142228}.node-table tbody tr.node-row.is-open{background:#172a30}.node-table tbody tr:last-child td{border-bottom:0}.node-cell{min-width:245px}.node-button{width:28px;height:28px;padding:0;margin-right:8px;border:1px solid #45616a;background:transparent;color:var(--cyan);border-radius:2px;font-size:17px;vertical-align:middle}.node-button:hover{background:#20383f}.node-name{font-weight:600;overflow-wrap:anywhere}.region{display:block;color:var(--muted);font-size:11px;margin-left:39px}.muted{color:var(--muted)}.good{color:var(--green)}.bad{color:var(--red)}.error-cell{max-width:260px;color:var(--red)}.error-text{display:block;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.rate{display:inline-block;min-width:45px}.rate-note{display:block;color:var(--muted);font-size:10px}.empty{padding:30px;text-align:center;color:var(--muted)}.detail-cell{padding:0;background:#101c21;border-left:2px solid var(--cyan)}.detail{padding:16px 18px 18px}.detail-head{display:flex;justify-content:space-between;align-items:start;gap:12px}.detail-head h3{margin:0;font-size:16px}.detail-head p{margin:2px 0 0;color:var(--muted)}.detail-controls{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;margin:13px 0;padding:8px 0;border-top:1px solid var(--line);border-bottom:1px solid var(--line)}.tabs{display:flex;gap:3px;flex-wrap:wrap}.tab{min-width:48px;border:1px solid transparent;background:transparent;color:var(--muted);padding:5px 9px;border-radius:2px}.tab[aria-pressed=true]{border-color:#4b7780;background:#1c3339;color:var(--cyan)}.tps-choice{display:flex;align-items:center;gap:8px;color:var(--muted)}.metric-ledger{display:flex;gap:8px 22px;flex-wrap:wrap;margin:0 0 13px;color:var(--muted);font-size:12px}.metric-ledger strong{color:var(--ink);font-family:ui-monospace,SFMono-Regular,Consolas,monospace;font-weight:500}.charts{display:grid;grid-template-columns:1fr 1fr;gap:18px}.chart{min-width:0;border-top:2px solid #35515a;padding-top:8px}.chart.ttft{border-color:var(--cyan)}.chart.tps{border-color:var(--amber)}.chart-head{display:flex;justify-content:space-between;align-items:baseline;gap:8px}.chart h4{margin:0;font-size:13px}.scale{font:10px ui-monospace,SFMono-Regular,Consolas,monospace;color:var(--muted);white-space:nowrap}.legend{display:flex;gap:13px;color:var(--muted);font-size:10px;margin:4px 0 8px}.legend i{display:inline-block;width:8px;height:8px;margin-right:4px;background:var(--cyan)}.legend .p90 i{background:var(--amber)}.chart.ttft .legend .p90 i{background:#a892e0}.plot{display:flex;align-items:stretch;gap:2px;min-height:166px;overflow-x:auto;padding:6px 3px 0;background:repeating-linear-gradient(to bottom,transparent 0,transparent 38px,#26373d 39px);border-bottom:1px solid #496068}.bucket{flex:1 0 31px;min-width:31px;max-width:54px;display:grid;grid-template-rows:126px 20px 18px;text-align:center;outline-offset:-1px!important}.bars{height:126px;display:grid;grid-template-columns:1fr 1fr;align-items:end;gap:2px;padding:0 3px}.bar-slot{height:100%;display:flex;align-items:end;justify-content:center}.bar{display:block;width:100%;min-height:0;background:var(--cyan)}.bar.p90{background:#a892e0}.tps .bar{background:var(--amber)}.tps .bar.p90{background:#d57f67}.bucket-count{font:9px/20px ui-monospace,SFMono-Regular,Consolas,monospace;color:#b1c0c4;border-top:1px solid #26373d}.bucket-time{font:9px/18px ui-monospace,SFMono-Regular,Consolas,monospace;color:var(--muted);white-space:nowrap;transform:rotate(-25deg);transform-origin:center top}.chart-note{margin:20px 0 0;color:var(--muted);font-size:10px}.history-grid{display:grid;grid-template-columns:1fr 1fr;gap:18px;margin-top:22px}.history{min-width:0}.history h4{font-size:12px;margin:0 0 7px}.history .table-wrap{max-height:360px}.history table{min-width:680px;font-size:11px}.history th,.history td{padding:5px 7px}.history td:last-child{max-width:220px;overflow-wrap:anywhere}.lane-panel{margin-top:16px;border-top:1px solid var(--line);border-bottom:1px solid var(--line)}.lane-panel summary{cursor:pointer;padding:10px 2px;color:var(--muted)}.lane-panel summary:hover{color:var(--ink)}.lane-content{display:grid;grid-template-columns:minmax(240px,.8fr) 2fr;gap:22px;padding:2px 0 13px}.lane-content h3{font-size:12px;margin:0 0 7px}.plain-list{list-style:none;padding:0;margin:0}.plain-list li{padding:6px 8px;border-left:1px solid var(--line);margin-bottom:4px;background:#111c20;overflow-wrap:anywhere}.event-kind{color:var(--cyan);margin-right:8px}.event-time{color:var(--muted);font-family:ui-monospace,SFMono-Regular,Consolas,monospace;margin-right:9px}.event-reason{display:block;color:var(--muted);margin-left:4px}.footer{color:var(--muted);font-size:11px;margin-top:14px}.loading{padding:24px 0;color:var(--cyan)}@media(max-width:1050px){.cycle-strip{grid-template-columns:repeat(4,1fr)}.cycle-cell:first-child{grid-column:span 3}.cycle-cell:nth-child(4){border-right:0}.charts,.history-grid{grid-template-columns:1fr}.lane-content{grid-template-columns:1fr}}@media(max-width:650px){.shell{padding:0 10px 24px}.masthead{align-items:flex-start;flex-direction:column}.identity{align-items:flex-start}.toolbar{width:100%}.toolbar .btn{flex:1}.cycle-strip{grid-template-columns:repeat(2,1fr)}.cycle-cell:first-child{grid-column:span 2}.cycle-cell{border-bottom:1px solid var(--line)}.cycle-cell:nth-child(even){border-right:0}.logline{flex-direction:column;gap:2px}.operations{align-items:flex-start}.sort-control{width:100%}.sort-control select{flex:1}.detail{padding:12px 9px}.detail-controls{align-items:flex-start}.tps-choice{width:100%}.tps-choice select{flex:1}.metric-ledger{display:grid;grid-template-columns:1fr 1fr}.bucket{flex-basis:36px}.footer{padding-bottom:10px}}@media(prefers-reduced-motion:reduce){*{scroll-behavior:auto!important;transition:none!important}}
</style>
</head>
<body>
<div class="shell">
<header class="masthead"><div class="identity"><span class="sigil" aria-hidden="true"></span><div><h1>NVIDIA 出口监测台</h1><p class="subtitle">36 节点持续采样 · TTFT / 生成 TPS / 端到端 TPS</p></div></div><div class="toolbar"><span id="service-status" class="service" data-state="stopped" role="status">正在连接</span><button id="pause" class="btn" type="button" disabled>暂停</button><button id="resume" class="btn" type="button" disabled>继续</button><button id="stop" class="btn danger" type="button" disabled>停止采样</button></div></header>
<section class="cycle-strip" aria-label="当前周期"><div class="cycle-cell"><span class="label">当前周期</span><strong id="cycle-id">等待周期数据</strong><small id="cycle-time">—</small></div><div class="cycle-cell"><span class="label">成功</span><strong id="count-success" class="count-success">—</strong></div><div class="cycle-cell"><span class="label">失败</span><strong id="count-failed" class="count-failed">—</strong></div><div class="cycle-cell"><span class="label">运行中</span><strong id="count-running" class="count-running">—</strong></div><div class="cycle-cell"><span class="label">待测</span><strong id="count-pending">—</strong></div><div class="cycle-cell"><span class="label">原始数据导出</span><a class="download" href="/api/export.jsonl" download="ttft-continuous.jsonl">下载 JSONL</a><small>不含凭据或令牌</small></div></section>
<div class="logline"><span id="node-coverage">节点清单读取中</span><span id="updated-at">每 2 秒读取运行状态；图表仅按需读取</span></div>
<div id="monitor-error" class="alert" role="alert" hidden></div>
<details id="best-panel" class="lane-panel"><summary>最优线路候选 <span id="best-summary">按当前质量规则排序，不自动切换生产路由</span></summary><div class="lane-content"><div class="toolbar"><label for="best-profile">使用场景</label><select id="best-profile"><option value="interactive">交互优先</option><option value="throughput">生成吞吐优先</option><option value="reliability">稳定优先</option></select><label for="best-count">节点数量</label><input id="best-count" type="number" min="1" max="36" step="1" value="5" inputmode="numeric"><button id="best-refresh" class="btn" type="button">生成候选</button><button id="best-copy" class="btn" type="button" disabled>复制列表</button></div><div id="best-error" class="alert" role="alert" hidden></div><div id="best-results" class="table-wrap" aria-live="polite"><p class="muted">近3小时至少3个有效样本、成功率≥80%、最新尝试成功且最后成功不超过1小时。交互模式优先看TTFT p90，吞吐模式优先看生成TPS，稳定模式优先看成功率、TTFT p90与新鲜度。结果含主备、观察与排除原因，不自动修改生产路由。</p></div></div></details>
<section aria-labelledby="nodes-heading"><div class="operations"><div><h2 id="nodes-heading">节点运行日志</h2><p>最新成功测量参与排名；无数据项显示为 —，不记作零。</p></div><div class="sort-control"><label for="node-sort">排序</label><select id="node-sort"><option value="ttft">TTFT 从低到高</option><option value="generation_tps">生成 TPS 从高到低</option><option value="end_to_end_tps">端到端 TPS 从高到低</option><option value="latest">最近尝试优先</option><option value="error_rate">1 小时错误率优先</option></select></div></div><div class="table-wrap"><table class="node-table"><thead><tr><th scope="col">节点 / 地区</th><th scope="col" class="num">最新成功 TTFT</th><th scope="col" class="num">生成 TPS</th><th scope="col" class="num">端到端 TPS</th><th scope="col" class="num">完成 tokens</th><th scope="col">最近尝试</th><th scope="col">最近错误</th><th scope="col" class="num">1h 成功率</th></tr></thead><tbody id="nodes"><tr><td colspan="8" class="empty">正在读取节点…</td></tr></tbody></table></div></section>
<details id="lane-details" class="lane-panel"><summary>通道状态与启停原因 <span id="lane-summary"></span></summary><div class="lane-content"><section><h3>当前通道</h3><ul id="lanes" class="plain-list"></ul></section><section><h3>运行事件（新到旧）</h3><ol id="events" class="plain-list"></ol></section></div></details>
<footer class="footer">左轴为 TTFT 秒数，右轴为所选 TPS；两图独立缩放。每格标注成功数 / 总请求数，空白格表示没有可用成功样本。<br>本页仅绑定 127.0.0.1。暂停与停止只作用于持续监测服务，不更改生产路由。</footer>
</div>
<script>
'use strict';
const $=id=>document.getElementById(id);
let latestState=null,sortKey='ttft',openName=null,selectedHours=1,selectedTps='generation';
let detailData=null,detailLoading=false,detailError='',detailSerial=0,controlBusy=false,connectionLost=false;
let bestData=null,bestBusy=false;
function el(tag,className,text){const node=document.createElement(tag);if(className)node.className=className;if(text!==undefined)node.textContent=String(text);return node;}
function present(value){return value!==null&&value!==undefined&&value!==''&&Number.isFinite(Number(value));}
function fixed(value,digits=2){return present(value)?Number(value).toFixed(digits):'—';}
function seconds(value){return present(value)?fixed(value)+' s':'—';}
function rate(value){return present(value)?fixed(value,1):'—';}
function percent(value){return present(value)?fixed(Number(value)*100,Number(value)===1?0:1)+'%':'—';}
function age(value){if(!present(value))return '无成功';const seconds=Number(value);if(seconds<60)return '刚刚';if(seconds<3600)return Math.floor(seconds/60)+' 分钟前';if(seconds<86400)return fixed(seconds/3600,1)+' 小时前';return fixed(seconds/86400,1)+' 天前';}
function dateTime(value){if(!present(value))return '—';const date=new Date(Number(value)*1000);return Number.isNaN(date.getTime())?'—':date.toLocaleString('zh-CN',{hour12:false});}
function clock(value){if(!present(value))return '—';const date=new Date(Number(value)*1000);return Number.isNaN(date.getTime())?'—':date.toLocaleTimeString('zh-CN',{hour12:false,hour:'2-digit',minute:'2-digit',second:'2-digit'});}
function text(parent,tag,className,value){const child=el(tag,className,value);parent.append(child);return child;}
function sortRows(rows){const config={ttft:['ttft_s',false],generation_tps:['generation_tps',true],end_to_end_tps:['end_to_end_tps',true],latest:['latest_attempt_ts',true],error_rate:['hour_success_rate',false]}[sortKey];return rows.sort((a,b)=>{const av=a[config[0]],bv=b[config[0]],aMissing=!present(av),bMissing=!present(bv);if(aMissing||bMissing)return aMissing===bMissing?String(a.name||'').localeCompare(String(b.name||''),'zh-CN'):(aMissing?1:-1);const difference=Number(av)-Number(bv);return (config[1]?-difference:difference)||String(a.name||'').localeCompare(String(b.name||''),'zh-CN');});}
function updateButtons(){const running=!!(latestState&&latestState.running);$('pause').disabled=controlBusy||connectionLost||!running||!!latestState.paused;$('resume').disabled=controlBusy||connectionLost||!running||!latestState.paused;$('stop').disabled=controlBusy||connectionLost||!running;}
function setCount(id,counts,key){$(id).textContent=counts&&present(counts[key])?String(counts[key]):'—';}
function render(state){latestState=state;connectionLost=false;const running=state.running===true;const status=$('service-status');status.dataset.state=!running?'stopped':state.paused?'paused':'running';status.textContent=!running?'服务未运行':state.paused?'已暂停':({running:'监测运行中',starting:'正在启动',waiting_next_cycle:'等待下一周期',idle:'等待启动'}[state.status]||state.status||'运行状态未知');$('cycle-id').textContent=state.cycle_id||'尚未开始周期';const span=present(state.cycle_start_ts)?dateTime(state.cycle_start_ts)+(present(state.cycle_end_ts)?' 至 '+clock(state.cycle_end_ts):''):'—';$('cycle-time').textContent=span+(state.partial?' · 部分周期':'');const counts=state.cycle_counts||{};setCount('count-success',counts,'success');setCount('count-failed',counts,'failed');setCount('count-running',counts,'running');setCount('count-pending',counts,'pending');const nodes=Array.isArray(state.nodes)?state.nodes:[];$('node-coverage').textContent='已配置 '+nodes.length+' / '+(state.planned_node_count??'—')+' 节点';$('updated-at').textContent='状态时间 '+dateTime(state.updated_ts)+' · 每 2 秒刷新';$('monitor-error').hidden=!state.last_error;$('monitor-error').textContent=state.last_error?'最近服务错误：'+state.last_error:'';updateButtons();renderNodes();renderWorkers();}
function bestText(){return bestData?bestData.nodes.map(node=>`${node.rank}. ${node.name} · 近3h成功率 ${percent(node.recent.success_rate)} · 统计成功率 ${percent(node.recent.cycle_success_rate??node.recent.success_rate)} · TTFT中位数/p90 ${fixed(node.recent.ttft_median_s)}/${fixed(node.recent.ttft_p90_s)}s · 生成TPS中位数 ${fixed(node.recent.generation_tps_median,1)} · 最近成功 ${dateTime(node.latest_success.ended_ts)}`).join('\n'):'';}
function bestStats(node){const recent=node.recent;if(recent.statistics_source==='completed_cycles')return `近6周期 ${recent.cycle_successes}/${recent.cycle_attempts} (${percent(recent.cycle_success_rate)})`;return `滚动3h ${recent.successes}/${recent.attempts} (${percent(recent.success_rate)})`;}
function appendBestList(container,title,nodes,excluded){if(!nodes.length)return;const detail=el('details');detail.append(el('summary','',title+'（'+nodes.length+'）'));const list=el('ul','plain-list');nodes.forEach(node=>{const reason=excluded?node.exclusion_reason+' · '+node.exclusion_reason_zh:'排名 '+node.rank+' · '+bestStats(node)+' · '+(node.confidence==='high'?'高置信度':'中等置信度');list.append(el('li','',node.name+' · '+reason));});detail.append(list);container.append(detail);}
function renderBest(){const container=$('best-results');container.replaceChildren();$('best-copy').disabled=!bestData||!bestData.nodes.length;if(!bestData){container.append(el('p','muted','点击“生成候选”读取最新质量数据。'));return;}const selection=bestData.selection||{},source=selection.statistics_source==='completed_cycles'?'近6个完成周期':'近3小时滚动窗口';$('best-summary').textContent=`已选 ${bestData.count} 个 · ${dateTime(bestData.as_of_ts)} · 只读候选，不自动切换生产路由`;container.append(el('p','',bestData.primary?'主线路：'+bestData.primary+' · 备用：'+(bestData.backups.join('、')||'无'):'当前没有满足门槛的主线路。'));container.append(el('p','muted','统计来源：'+source+'；高置信度需至少6个近3小时有效样本及足够时间覆盖。'));if(bestData.nodes.length){const table=el('table','node-table'),head=el('thead'),headRow=el('tr');['主备 / 节点 / 置信度','近3h门槛 / 排序统计','TTFT 中位数 / p90','生成 TPS 中位数','端到端 TPS 中位数','最近成功','入选理由'].forEach(label=>headRow.append(el('th','',label)));head.append(headRow);table.append(head);const body=el('tbody');bestData.nodes.forEach(node=>{const row=el('tr'),role=node.rank===1?'主':'备',confidence=node.confidence==='high'?'高':'中';row.append(el('td','',`${role} ${node.rank}. ${node.name} · ${confidence}置信度`));row.append(el('td','num',`${node.recent.successes}/${node.recent.attempts} (${percent(node.recent.success_rate)}) · ${bestStats(node)}`));row.append(el('td','num',seconds(node.recent.ttft_median_s)+' / '+seconds(node.recent.ttft_p90_s)));row.append(el('td','num',rate(node.recent.generation_tps_median)));row.append(el('td','num',rate(node.recent.end_to_end_tps_median)));row.append(el('td','',dateTime(node.latest_success.ended_ts)+' · '+age(node.freshness_seconds)));row.append(el('td','',node.reason));body.append(row);});table.append(body);container.append(table);}else{container.append(el('p','empty','当前没有节点满足全部质量门槛，请检查下方排除原因。'));}appendBestList(container,'观察节点（合格但因数量限制未入选）',bestData.watchlist||[],false);appendBestList(container,'排除节点（机器码 / 中文原因）',bestData.excluded||[],true);}
async function loadBest(){if(bestBusy)return;bestBusy=true;$('best-refresh').disabled=true;$('best-error').hidden=true;try{const count=$('best-count').value,profile=$('best-profile').value;const response=await fetch('/api/best?'+new URLSearchParams({count,profile}),{cache:'no-store'});const data=await response.json();if(!response.ok)throw new Error(data.error||`HTTP ${response.status}`);bestData=data;renderBest();}catch(error){$('best-error').textContent='候选读取失败：'+(error.message||String(error));$('best-error').hidden=false;}finally{bestBusy=false;$('best-refresh').disabled=false;}}
function nodeCell(row,node){const toggle=el('button','node-button',openName===node.name?'−':'+');toggle.type='button';toggle.setAttribute('aria-expanded',String(openName===node.name));toggle.setAttribute('aria-controls','node-detail');toggle.setAttribute('aria-label',(openName===node.name?'收起 ':'展开 ')+node.name+' 测量详情');toggle.addEventListener('click',()=>toggleNode(node.name));row.append(toggle);const name=el('span','node-name',node.name||'未命名节点');row.append(name);row.append(el('span','region',(node.region_zh||node.region||'地区未知')+(node.latest_success_ts?' · 最近成功 '+clock(node.latest_success_ts):'')));}
function appendNumber(row,value,unit=''){const td=el('td','num',present(value)?fixed(value)+(unit?' '+unit:''):'—');row.append(td);}
function renderNodes(){const body=$('nodes');body.replaceChildren();const rows=sortRows([...((latestState&&latestState.nodes)||[])]);if(!rows.length){const tr=el('tr'),td=el('td','empty','暂无节点配置或测量数据。');td.colSpan=8;tr.append(td);body.append(tr);return;}rows.forEach(node=>{const tr=el('tr','node-row'+(openName===node.name?' is-open':''));const first=el('td','node-cell');nodeCell(first,node);tr.append(first);appendNumber(tr,node.ttft_s,'s');appendNumber(tr,node.generation_tps);appendNumber(tr,node.end_to_end_tps);const tokens=el('td','num',present(node.completion_tokens)?String(node.completion_tokens):'—');tr.append(tokens);const attempt=el('td',present(node.latest_attempt_ts)?'':'muted');attempt.textContent=present(node.latest_attempt_ts)?clock(node.latest_attempt_ts):'尚无尝试';attempt.title=dateTime(node.latest_attempt_ts);tr.append(attempt);const error=el('td','error-cell');const errorMessage=[node.latest_error_code||node.latest_error_type,node.latest_error].filter(Boolean).join(' · ');error.append(el('span','error-text',errorMessage||'—'));if(!errorMessage)error.classList.add('muted');error.title=node.latest_error||'';tr.append(error);const success=el('td','num');success.append(el('span','rate',percent(node.hour_success_rate)));success.append(el('span','rate-note',present(node.hour_attempts)?String(node.hour_attempts)+' 次':'无请求'));tr.append(success);body.append(tr);if(openName===node.name)body.append(detailRow(node));});}
function detailRow(node){const tr=el('tr','detail-row'),td=el('td','detail-cell');td.colSpan=8;td.id='node-detail';const detail=el('div','detail');detail.id='detail-content';td.append(detail);tr.append(td);fillDetail(detail,node);return tr;}
function detailControls(parent){const controls=el('div','detail-controls'),tabs=el('div','tabs');tabs.setAttribute('role','group');tabs.setAttribute('aria-label','图表时间窗口');[1,2,6,12].forEach(hours=>{const button=el('button','tab',hours+' 小时');button.type='button';button.dataset.hours=String(hours);button.setAttribute('aria-pressed',String(selectedHours===hours));button.addEventListener('click',()=>{selectedHours=hours;detailData=null;loadDetail();});tabs.append(button);});controls.append(tabs);const choice=el('label','tps-choice');choice.append(el('span','','右侧 TPS 口径'));const select=el('select','tps-select');select.id='detail-tps';select.setAttribute('aria-label','右侧 TPS 口径');[['generation','生成 TPS'],['end_to_end','端到端 TPS']].forEach(([value,label])=>{const option=el('option','',label);option.value=value;option.selected=selectedTps===value;select.append(option);});select.addEventListener('change',()=>{selectedTps=select.value;detailData=null;loadDetail();});choice.append(select);controls.append(choice);parent.append(controls);}
function fillDetail(container,node){container.replaceChildren();const head=el('div','detail-head'),title=el('div');title.append(el('h3','',node.name||openName));title.append(el('p','',(node.region_zh||node.region||'地区未知')+' · 最近成功 '+dateTime(node.latest_success_ts)+'（'+age(node.data_age_s)+'） · 最近尝试 '+dateTime(node.latest_attempt_ts)));head.append(title);const close=el('button','btn','收起详情');close.type='button';close.addEventListener('click',()=>toggleNode(openName));head.append(close);container.append(head);detailControls(container);if(detailLoading){container.append(el('div','loading','正在读取 '+openName+' 的 '+selectedHours+' 小时测量…'));return;}if(detailError){const error=el('div','alert','详情读取失败：'+detailError);error.removeAttribute('hidden');container.append(error);const retry=el('button','btn','重试');retry.type='button';retry.addEventListener('click',loadDetail);container.append(retry);return;}if(!detailData){container.append(el('div','empty','尚未读取详情。'));return;}const metrics=detailData.metrics||{},tpsLabel=selectedTps==='generation'?'生成 TPS':'端到端 TPS';const ledger=el('div','metric-ledger');[['窗口成功 / 请求',(metrics.successes??'—')+' / '+(metrics.requests??'—')],['TTFT 平均',seconds(metrics.ttft_avg_s)],['TTFT p90',seconds(metrics.ttft_p90_s)],[tpsLabel+' 平均',rate(metrics.tps_avg)],[tpsLabel+' p90',rate(metrics.tps_p90)]].forEach(([label,value])=>{const item=el('span','',label+' ');item.append(el('strong','',value));ledger.append(item);});container.append(ledger);const charts=el('div','charts');charts.append(buildChart('ttft','左 · TTFT（秒）',['ttft_avg_s','ttft_p90_s']));charts.append(buildChart('tps','右 · '+tpsLabel+'（tokens/s）',['tps_avg','tps_p90']));container.append(charts);const histories=el('div','history-grid');histories.append(attemptTable('最近 20 次尝试',detailData.attempts||[],true));histories.append(attemptTable('最近 20 个错误',detailData.errors||[],false));container.append(histories);}
function buildChart(kind,title,fields){const section=el('section','chart '+kind),buckets=(detailData&&detailData.buckets)||[];const values=buckets.flatMap(bucket=>fields.map(field=>bucket[field]).filter(present).map(Number));const maximum=values.length?Math.max(...values):null;const head=el('div','chart-head');head.append(el('h4','',title));head.append(el('span','scale',maximum===null?'无成功样本':'独立轴 0 – '+fixed(maximum)+' '+(kind==='ttft'?'s':'TPS')));section.append(head);const legend=el('div','legend');legend.append(el('span','avg','平均'));const p90=el('span','p90','p90');legend.append(p90);section.append(legend);if(!buckets.length){section.append(el('div','empty','此窗口没有分桶数据。'));return section;}const plot=el('div','plot');plot.setAttribute('role','group');plot.setAttribute('aria-label',title+'分桶柱状图');buckets.forEach((bucket,index)=>{const cell=el('div','bucket'),successes=present(bucket.successes)?bucket.successes:0,requests=present(bucket.requests)?bucket.requests:0;const avg=present(bucket[fields[0]])?Number(bucket[fields[0]]):null,p90Value=present(bucket[fields[1]])?Number(bucket[fields[1]]):null;const description=clock(bucket.start_ts)+' – '+clock(bucket.end_ts)+'\n成功 / 总请求：'+successes+' / '+requests+'\n平均：'+(avg===null?'无数据':fixed(avg))+'\np90：'+(p90Value===null?'无数据':fixed(p90Value));cell.title=description;cell.setAttribute('aria-label',description.replaceAll('\n','，'));const bars=el('div','bars');[avg,p90Value].forEach((value,barIndex)=>{const slot=el('span','bar-slot');if(value!==null&&maximum>0){const bar=el('span','bar'+(barIndex?' p90':''));bar.style.height=Math.max(1.5,100*value/maximum)+'%';slot.append(bar);}bars.append(slot);});cell.append(bars);cell.append(el('span','bucket-count',successes+'/'+requests));cell.append(el('span','bucket-time',index%2===0||buckets.length<=12?clock(bucket.start_ts).slice(0,5):''));plot.append(cell);});section.append(plot);section.append(el('p','chart-note',requestsTotal(buckets)?'悬停查看时间范围、均值、p90 与请求数。':'此窗口尚无测量记录；空白不是零。'));return section;}
function requestsTotal(buckets){return buckets.some(bucket=>present(bucket.requests)&&Number(bucket.requests)>0);}
function recoverySummary(record){const recoveries=Array.isArray(record.recoveries)?record.recoveries:[];return recoveries.length?recoveries.map(item=>String(item.type||'恢复')+'/'+(item.status||'fallback')+' '+fixed(item.elapsed_s,1)+'s').join('；'):'无';}
function attemptTable(title,records,showResult){const section=el('section','history');section.append(el('h4','',title));if(!records.length){section.append(el('div','empty',showResult?'尚无尝试记录。':'暂无错误记录。'));return section;}const wrap=el('div','table-wrap'),table=el('table'),thead=el('thead'),head=el('tr');['时间',...(showResult?['结果']:[]),'阶段','错误码 / 异常','等待 / 耗时','通道','NVIDIA 请求','恢复','错误'].forEach(label=>head.append(el('th','',label)));thead.append(head);table.append(thead);const body=el('tbody');records.forEach(record=>{const row=el('tr');row.append(el('td','',clock(record.started_ts)));if(showResult)row.append(el('td',record.success===true?'good':'bad',record.success===true?'成功':'失败'));row.append(el('td','',record.error_phase||record.phase||'—'));row.append(el('td','',(record.error_code||record.error_type||'—')+(record.exception_type?' · '+record.exception_type:'')));row.append(el('td','',present(record.wait_s)?fixed(record.wait_s,1)+' s':present(record.elapsed_s)?fixed(record.elapsed_s,1)+' s':'—'));row.append(el('td','',present(record.worker)?'lane '+record.worker:'—'));row.append(el('td','',record.request_sent===true?'已发出':record.request_sent===false?'未发出':'历史未知'));const recovery=el('td','',recoverySummary(record));recovery.title=recoverySummary(record);row.append(recovery);const error=el('td','',record.error||'—');error.title=record.error||'';row.append(error);body.append(row);});table.append(body);wrap.append(table);section.append(wrap);return section;}
function toggleNode(name){if(openName===name){openName=null;detailData=null;detailError='';detailLoading=false;detailSerial+=1;renderNodes();return;}openName=name;detailData=null;detailError='';loadDetail();}
async function loadDetail(){if(!openName)return;const name=openName,hours=selectedHours,tps=selectedTps,serial=++detailSerial;detailLoading=true;detailError='';renderNodes();try{const query=new URLSearchParams({name,hours:String(hours),tps});const response=await fetch('/api/node?'+query,{cache:'no-store'});if(!response.ok){let message='HTTP '+response.status;try{message=(await response.json()).error||message;}catch{}throw new Error(message);}const data=await response.json();if(serial!==detailSerial||openName!==name||selectedHours!==hours||selectedTps!==tps)return;detailData=data;detailLoading=false;renderNodes();}catch(error){if(serial!==detailSerial)return;detailLoading=false;detailError=error.message||String(error);renderNodes();}}
function renderWorkers(){const workers=(latestState&&latestState.workers)||[],events=(latestState&&latestState.events)||[];$('lane-summary').textContent='（'+workers.length+' 个活动通道，'+events.length+' 条事件）';const lanes=$('lanes');lanes.replaceChildren();if(!workers.length)lanes.append(el('li','muted','当前没有活动通道；备用通道只在追赶逾期槽位时启动。'));workers.forEach(worker=>{const item=el('li');item.append(el('strong','','通道 '+String(worker.worker??'—')+(worker.reserve?' · 备用':' · 基础')));item.append(document.createTextNode(' · '+String(worker.node||'等待节点')+' · '+String(worker.phase||'阶段未知')));item.append(el('span','muted',' · 已运行 '+(present(worker.elapsed_s)?fixed(worker.elapsed_s,1)+' s':'—')));lanes.append(item);});const list=$('events');list.replaceChildren();if(!events.length)list.append(el('li','muted','暂无通道启动、停止或周期事件。'));const labels={worker_start:'通道启动',reserve_stop:'备用通道停止',worker_error:'通道错误',cycle_start:'周期开始'};events.slice(-30).reverse().forEach(event=>{const item=el('li');item.append(el('span','event-time',clock(event.ts)));item.append(el('span','event-kind',labels[event.kind]||String(event.kind||'事件')));item.append(document.createTextNode(present(event.worker)?'通道 '+event.worker:String(event.cycle_id||'')));if(event.reason)item.append(el('span','event-reason','原因：'+event.reason));if(event.error)item.append(el('span','event-reason','错误：'+event.error));list.append(item);});}
async function refresh(){try{const response=await fetch('/api/state',{cache:'no-store'});if(!response.ok)throw new Error('HTTP '+response.status);render(await response.json());}catch(error){connectionLost=true;const status=$('service-status');status.dataset.state='error';status.textContent='看板连接中断';$('monitor-error').hidden=false;$('monitor-error').textContent='状态读取失败：'+(error.message||String(error));updateButtons();}}
async function control(action){if(controlBusy)return;if(action==='stop'&&!window.confirm('停止后续采样？原始结果与看板会保留。'))return;controlBusy=true;updateButtons();try{const response=await fetch('/api/'+action,{method:'POST',cache:'no-store'});if(!response.ok)throw new Error('HTTP '+response.status);}catch(error){$('monitor-error').hidden=false;$('monitor-error').textContent='控制失败：'+(error.message||String(error));}finally{controlBusy=false;await refresh();}}
$('node-sort').addEventListener('change',event=>{sortKey=event.target.value;renderNodes();});$('best-refresh').addEventListener('click',loadBest);$('best-profile').addEventListener('change',loadBest);$('best-copy').addEventListener('click',async()=>{try{await navigator.clipboard.writeText(bestText());$('best-copy').textContent='已复制';}catch{$('best-error').textContent='复制失败，请使用 /api/best?count=N 获取列表。';$('best-error').hidden=false;}});$('pause').addEventListener('click',()=>control('pause'));$('resume').addEventListener('click',()=>control('resume'));$('stop').addEventListener('click',()=>control('stop'));refresh();setInterval(refresh,2000);
</script>
</body>
</html>'''


def serve_monitor_dashboard(
    monitor: MonitorControl, *, port: int = DASHBOARD_PORT,
    loop: asyncio.AbstractEventLoop | None = None,
) -> ThreadingHTTPServer:
    """Serve the monitor on loopback and run its HTTP loop in a daemon thread."""

    class Handler(BaseHTTPRequestHandler):
        def send_data(self, status: int, data: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; script-src 'unsafe-inline'; "
                "style-src 'unsafe-inline'; connect-src 'self'; img-src 'none'; "
                "base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
            )
            self.end_headers()
            self.wfile.write(data)

        def send_json(self, value: Any, status: int = 200) -> None:
            data = json.dumps(
                without_tokens(value), ensure_ascii=False, separators=(",", ":"),
            ).encode("utf-8")
            self.send_data(status, data, "application/json; charset=utf-8")

        def do_GET(self) -> None:  # noqa: N802 - stdlib handler API
            path, _, query = self.path.partition("?")
            if path == "/":
                self.send_data(200, PAGE.encode("utf-8"), "text/html; charset=utf-8")
            elif path == "/api/state":
                self.send_json(merged_monitor_state(monitor))
            elif path == "/api/best":
                try:
                    best = best_nodes(monitor, query)
                except ValueError as exc:
                    self.send_json({"error": str(exc)}, 400)
                else:
                    self.send_json(best)
            elif path == "/api/node":
                try:
                    detail = node_detail(monitor, query)
                except ValueError as exc:
                    self.send_json({"error": str(exc)}, 400)
                else:
                    self.send_json(detail)
            elif path == "/api/export.jsonl":
                records = sorted(
                    read_result_records(monitor.lab),
                    key=lambda record: (
                        _timestamp(record), str(record.get("node") or ""),
                        str(record.get("attempt_id") or ""),
                    ),
                )
                data = b"".join(
                    (json.dumps(
                        without_tokens(record), ensure_ascii=False,
                        separators=(",", ":"),
                    ) + "\n").encode("utf-8")
                    for record in records
                )
                self.send_data(200, data, "application/x-ndjson; charset=utf-8")
            else:
                self.send_json({"error": "not found"}, 404)

        def do_POST(self) -> None:  # noqa: N802 - stdlib handler API
            actions = {
                "/api/pause": monitor.pause,
                "/api/resume": monitor.resume,
                "/api/stop": monitor.request_stop,
            }
            method = actions.get(self.path)
            if method is None:
                self.send_json({"error": "not found"}, 404)
                return
            if monitor.state().get("running") is not True:
                self.send_json({"error": "monitor service is not running"}, 409)
                return
            if loop is not None:
                # asyncio.Event is not thread-safe; wake its owning loop explicitly.
                loop.call_soon_threadsafe(method)
            else:
                method()
            self.send_json({"ok": True, "action": self.path.rsplit("/", 1)[-1]})

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.daemon_threads = True
    thread = threading.Thread(
        target=server.serve_forever, daemon=True, name="ttft-continuous-dashboard",
    )
    thread.start()
    return server
