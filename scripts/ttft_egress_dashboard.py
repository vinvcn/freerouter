#!/usr/bin/env python3
"""Local-only live dashboard for the serial TTFT egress experiment."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import parse_qs

from scripts.ttft_egress import load_dashboard_state, read_jsonl, summarize

BATCH_FILES = {
    "first": ("首批 · 01 节点", "egress.jsonl"),
    "second": ("第二批 · 02–05 节点", "egress-second.jsonl"),
}


def combined_records(batch_paths: dict[str, Path]) -> list[dict[str, Any]]:
    records = [
        {**record, "batch": batch}
        for batch, path in batch_paths.items()
        for record in read_jsonl(path)
    ]
    return sorted(records, key=lambda record: record.get("started_ts") or 0)


def load_combined_state(
    lab: Path, batch_paths: dict[str, Path],
) -> dict[str, Any]:
    """Present disjoint batches together without rewriting their raw JSONL."""
    try:
        state = json.loads((lab / "state.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        state = {}
    nodes: list[dict[str, Any]] = []
    batches = []
    seen: set[str] = set()
    for batch, path in batch_paths.items():
        records = read_jsonl(path)
        batch_nodes: dict[str, dict[str, Any]] = {}
        for record in records:
            if record.get("kind") != "measure" or not record.get("node"):
                continue
            name = str(record["node"])
            if name not in batch_nodes:
                if name in seen:
                    raise ValueError(f"duplicate node across batches: {name}")
                seen.add(name)
            batch_nodes[name] = {
                "name": name, "region": record.get("region"),
                "region_zh": record.get("region_zh"), "batch": batch,
            }
        selected_nodes = list(batch_nodes.values())
        nodes.extend(selected_nodes)
        batches.append({
            "id": batch, "label": BATCH_FILES[batch][0],
            "result_name": path.name, "node_count": len(selected_nodes),
            "summary": summarize(records, selected_nodes),
        })
    records = combined_records(batch_paths)
    state.update({
        "status": "read-only", "running": False, "paused": False,
        "read_only": True, "current": None, "samples_per_node": 3,
        "planned_node_count": len(nodes), "result_name": "all-batches.jsonl",
        "summary": summarize(records, nodes), "batches": batches,
        "last_error": None,
    })
    return state


class RunnerControl(Protocol):
    lab: Path
    results_path: Path
    read_only: bool

    def pause(self) -> None: ...
    def resume(self) -> None: ...
    def stop(self) -> None: ...


PAGE = r'''<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TTFT 出口实验台</title>
<style>
:root{--paper:#f5f7f4;--ink:#172c28;--muted:#68766f;--line:#d8dfd8;--green:#16765a;--amber:#a86419;--red:#b84036;--white:#fff;--blue:#35699a}*{box-sizing:border-box}body{margin:0;background:var(--paper);color:var(--ink);font:14px/1.5 system-ui,-apple-system,"Noto Sans CJK SC",sans-serif;font-variant-numeric:tabular-nums}button,a{font:inherit}button{cursor:pointer}a{color:inherit}select{font:inherit;padding:7px;border:1px solid #bac7bd;background:transparent;border-radius:5px}header{padding:25px max(24px,calc((100vw - 1440px)/2));border-bottom:1px solid var(--line);background:#eef2ec}.topline{display:flex;justify-content:space-between;gap:18px;align-items:center;flex-wrap:wrap}h1{font-size:25px;font-weight:650;letter-spacing:-.6px;margin:0 0 4px}.subtitle,.note{color:var(--muted);margin:0}.status{display:inline-flex;align-items:center;gap:7px;font-weight:600}.status:before{content:"";width:8px;height:8px;border-radius:50%;background:var(--green)}.status.idle:before,.status.completed:before,.status.stopped:before{background:var(--muted)}.status.error:before{background:var(--red)}.status.pausing:before,.status.paused:before{background:var(--amber)}main{max-width:1440px;margin:auto;padding:24px}.controls{display:flex;gap:8px;align-items:center}.controls button,.download{border:1px solid #bac7bd;background:transparent;padding:7px 15px;border-radius:5px;text-decoration:none}.controls button:hover,.download:hover{background:#fff}.controls button:disabled{opacity:.45;cursor:default}.controls button:focus-visible,a:focus-visible,summary:focus-visible{outline:3px solid #75a4ce;outline-offset:3px}.hero{display:grid;grid-template-columns:minmax(270px,1.1fr) minmax(270px,1fr) 1.1fr;gap:28px;padding:4px 0 25px;border-bottom:1px solid var(--line)}.eyebrow{font-size:13px;color:var(--muted);margin:0 0 7px}.node-name{font-size:23px;line-height:1.3;font-weight:600;overflow-wrap:anywhere}.phase{margin-top:12px;color:var(--green)}.timer{font-family:Georgia,"Times New Roman",serif;font-size:65px;line-height:1;font-weight:400;letter-spacing:-3px;margin:9px 0}.timer small{font:16px system-ui,sans-serif;letter-spacing:0;color:var(--muted);margin-left:7px}.latest{color:var(--muted)}.stats{display:grid;grid-template-columns:1fr 1fr;gap:13px 25px;margin:0}.stats div{border-left:2px solid var(--line);padding-left:12px}.stats dt{font-size:13px;color:var(--muted)}.stats dd{font-size:23px;margin:2px 0 0}.progress{height:4px;background:var(--line);margin:14px 0 4px}.progress i{height:100%;display:block;background:var(--green);transition:width .25s}.progress-label{font-size:13px;color:var(--muted)}.error-box{background:#fff1ed;border-left:3px solid var(--red);padding:12px 16px;margin:18px 0;display:none;overflow-wrap:anywhere}.section-head{display:flex;justify-content:space-between;align-items:baseline;gap:15px;margin:28px 0 13px;flex-wrap:wrap}h2{font-size:18px;margin:0;font-weight:650}h2 span{font-size:13px;font-weight:400;color:var(--muted);margin-left:10px}.hint{color:var(--muted);font-size:13px;margin:0}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(205px,1fr));gap:1px;background:var(--line);border:1px solid var(--line)}.tile{background:var(--paper);padding:15px;min-height:137px}.tile-top{display:flex;justify-content:space-between;gap:8px}.region-name{font-weight:600}.rank{color:var(--muted);font-size:12px}.tile-median{font-size:28px;margin-top:10px}.tile-median small{font-size:12px;color:var(--muted)}.tile-foot{color:var(--muted);font-size:12px;margin-top:6px}.dots{display:flex;gap:7px;align-items:center;height:17px;margin-top:8px}.dot{width:8px;height:8px;border-radius:50%;background:var(--green)}.dot.fail{background:var(--red)}.dot.empty{border:1px solid #aab7ae;background:transparent}.table-wrap{overflow-x:auto;border-top:1px solid var(--line)}table{width:100%;border-collapse:collapse;text-align:right;white-space:nowrap}th{font-size:12px;font-weight:500;color:var(--muted);padding:12px 10px;border-bottom:1px solid var(--line)}td{padding:11px 10px;border-bottom:1px solid var(--line)}th:first-child,td:first-child{text-align:left;padding-left:0}th:last-child,td:last-child{padding-right:0}.node-cell{max-width:330px;overflow:hidden;text-overflow:ellipsis}.success{color:var(--green)}.failure{color:var(--red)}.muted{color:var(--muted)}details{margin-top:24px;border-top:1px solid var(--line);padding-top:14px}summary{cursor:pointer;font-weight:600;width:max-content}pre{background:#e9eee8;padding:16px;overflow:auto;max-height:520px;font-size:12px;white-space:pre-wrap;overflow-wrap:anywhere}footer{padding:28px 0 10px;color:var(--muted);font-size:12px}.tabs{display:flex;gap:16px}.tabs button{border:0;border-bottom:2px solid transparent;background:none;padding:4px 0;color:var(--muted)}.tabs button.active{color:var(--ink);border-color:var(--green)}@media(max-width:850px){.hero{grid-template-columns:1fr 1fr}.stats{grid-column:1/-1;grid-template-columns:repeat(4,1fr)}main{padding:18px}.timer{font-size:55px}}@media(max-width:520px){.hero{grid-template-columns:1fr}.stats{grid-template-columns:1fr 1fr}.stats div:nth-child(n+3){margin-top:8px}h1{font-size:22px}.grid{grid-template-columns:1fr 1fr}.tile{padding:12px}.tile-median{font-size:24px}}@media(prefers-reduced-motion:reduce){*{transition:none!important}}
</style>
</head>
<body>
<header><div class="topline"><div><h1>TTFT 出口实验台</h1><p class="subtitle">playground/moonshotai/kimi-k3.1-pro · 单浏览器 · 严格串行</p></div><div class="controls"><span id="status" class="status idle">读取中</span><span id="batchControls" hidden><select id="batch" aria-label="查看批次"><option value="">两批全部</option><option value="first">首批 · 01 节点</option><option value="second">第二批 · 02–05 节点</option></select><a class="download" href="/api/export.jsonl?batch=first" download="ttft-first.jsonl">首批导出</a><a class="download" href="/api/export.jsonl?batch=second" download="ttft-second.jsonl">第二批导出</a></span><button id="pause" type="button">暂停</button><button id="resume" type="button">继续</button><button id="stop" type="button">停止采样</button></div></div></header>
<main>
<section class="hero" aria-label="当前测量"><div><p class="eyebrow">当前出口</p><div id="node" class="node-name">等待实验启动</div><div id="phase" class="phase">独立 runtime · 不影响生产配置</div><div id="ip" class="latest"></div></div><div><p class="eyebrow">本阶段实时耗时</p><div class="timer"><span id="elapsed">0.0</span><small>秒</small></div><div id="latest" class="latest">尚无正式样本</div></div><dl class="stats"><div><dt>最新 TTFT</dt><dd id="latestValue">—</dd></div><div><dt>总体中位数</dt><dd id="median">—</dd></div><div><dt>总体 p90</dt><dd id="p90">—</dd></div><div><dt>请求成功率</dt><dd id="success">—</dd></div></dl></section>
<div class="progress"><i id="progress" style="width:0"></i></div><div class="progress-label"><span id="progressText">0 / 0</span> 正式请求（不含预热） · <span id="warmups">0</span> 次预热 · 每 2 秒刷新</div>
<div id="error" class="error-box" role="alert"></div>
<section><div class="section-head"><h2>地区观察<span id="sampleNote"></span></h2><p class="hint">圆点从左到右为各轮中位数，红色表示该轮有失败。中位数仅作小样本观察。</p></div><div id="regions" class="grid"></div></section>
<section><div class="section-head"><div><h2>节点排名<span>按成功率、中位数排序</span></h2></div><div class="tabs"><button id="ranked" class="active" type="button">有样本</button><button id="all" type="button">全部节点</button><a class="download" href="/api/export.jsonl" download="ttft-egress.jsonl">导出 JSONL</a></div></div><div class="table-wrap"><table><thead><tr><th>节点 / 地区</th><th>排名</th><th>最新</th><th>中位数</th><th>p90</th><th>样本 / 尝试</th><th>成功率</th></tr></thead><tbody id="nodes"></tbody></table></div></section>
<details><summary>最近原始样本</summary><p class="hint">时间均为客户端毫秒数；mint 与首 token 分开记录。导出文件包含全部原始字段。</p><pre id="raw">暂无样本</pre></details>
<footer>短 prompt · max_tokens=64 · reasoning_effort=low · 每节点预热 1 次 · 批次交错 / 反向排序<br>TTFT = hCaptcha mint + BuildAPI 首 token；首轮位置不能完全消除 NVIDIA 上游队列波动。本页不会自动更改生产路由。</footer>
</main>
<script>
const $=id=>document.getElementById(id);let last=null,received=Date.now(),showAll=false,controlled=false,selectedBatch='';
const seconds=v=>v==null?'—':Number(v).toFixed(2)+' s';const percent=v=>v==null?'—':(100*v).toFixed(v===1?0:1)+'%';const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function render(state){last=state;received=Date.now();const s=state.summary||{},o=s.overall||{},c=state.current;const status=state.paused?'paused':(state.status||'idle');$('batchControls').hidden=!state.batches;$('status').className='status '+status;$('status').textContent={running:'正在串行测量',pausing:'将在请求边界暂停',paused:'已暂停',completed:'批次完成',stopped:'已停止',error:'实验错误',idle:'等待启动','read-only':'只读历史结果'}[status]||status;$('pause').disabled=!!state.read_only||!state.running||state.paused;$('resume').disabled=!!state.read_only||!state.running||!state.paused;$('stop').disabled=!!state.read_only||!state.running||state.stop_requested;
$('node').textContent=c?(c.region_zh||'')+' · '+(c.node||''):'没有进行中的请求';$('phase').textContent=c?(c.phase||'')+(c.round?' · 第 '+c.round+' 轮':''):(state.last_error?'请查看错误信息':'实验已结束或等待启动');$('ip').textContent=c&&c.ip?'出口 IP '+c.ip:'';$('elapsed').textContent=c?Number(c.elapsed_s||0).toFixed(1):'0.0';$('latestValue').textContent=seconds(o.latest_s);$('median').textContent=seconds(o.median_s);$('p90').textContent=seconds(o.p90_s);$('success').textContent=percent(o.success_rate);$('latest').textContent=o.samples?`最近 ${o.samples} 个成功样本 / ${o.attempts} 次尝试`:'尚无正式样本';const target=(state.samples_per_node||0)*(state.planned_node_count||(s.nodes||[]).length),completed=Math.min(o.attempts||0,target);$('progress').style.width=(target?100*completed/target:0)+'%';$('progressText').textContent=`${completed} / ${target}`;$('warmups').textContent=s.warmups||0;$('sampleNote').textContent=`${s.nodes?.filter(n=>n.samples).length||0} 个地区已有样本`;$('error').style.display=state.last_error?'block':'none';$('error').textContent=state.last_error?'最近错误：'+state.last_error:'';
const regions=s.regions||[];$('regions').innerHTML=regions.map((r,i)=>`<article class="tile"><div class="tile-top"><span class="region-name">${esc(r.region)}</span><span class="rank">${r.samples?'观察值':'待测'}</span></div><div class="tile-median">${seconds(r.median_s)}</div><div class="dots">${Array.from({length:state.samples_per_node||3},(_,j)=>{const point=(r.rounds||[]).find(p=>p.round===j+1);return `<span title="第 ${j+1} 轮 ${point?(point.median_s!=null?seconds(point.median_s):esc(point.last_error||'失败')):'待测'}" class="dot ${point?(point.samples===point.attempts?'':'fail'):'empty'}"></span>`}).join('')}</div><div class="tile-foot">p90 ${seconds(r.p90_s)} · ${r.samples}/${r.attempts} 成功</div></article>`).join('');
const nodes=(s.nodes||[]).filter(n=>showAll||n.attempts).sort((a,b)=>(a.rank??1e6)-(b.rank??1e6)||String(a.name).localeCompare(String(b.name)));$('nodes').innerHTML=nodes.length?nodes.map(n=>`<tr><td class="node-cell" title="${esc(n.name)}">${esc(n.name)}${n.batch?` <span class="rank">${n.batch==='first'?'首批':'第二批'}</span>`:''}${n.last_error?` <span class="failure" title="${esc(n.last_error)}">⚠</span>`:''}</td><td>${n.rank||'—'}</td><td>${seconds(n.latest_s)}</td><td><strong>${seconds(n.median_s)}</strong></td><td>${seconds(n.p90_s)}</td><td>${n.samples} / ${n.attempts}</td><td class="${n.success_rate===1?'success':n.success_rate===0&&n.attempts?'failure':''}">${percent(n.success_rate)}</td></tr>`).join(''):'<tr><td colspan="7" class="muted">暂无正式样本；预热不会进入排名。</td></tr>';
}
async function refresh(){try{const response=await fetch('/api/state'+(selectedBatch?'?batch='+selectedBatch:''),{cache:'no-store'});if(!response.ok)throw Error(String(response.status));render(await response.json());const samples=await fetch('/api/samples?limit=12'+(selectedBatch?'&batch='+selectedBatch:''),{cache:'no-store'});const data=await samples.json();$('raw').textContent=data.samples.length?data.samples.map(r=>JSON.stringify(r)).join('\n'):'暂无样本';}catch(e){$('status').textContent='看板连接中断';$('status').className='status error';}}
async function control(action){if(controlled)return;controlled=true;try{const response=await fetch('/api/'+action,{method:'POST'});if(!response.ok)throw Error(await response.text());await refresh();}catch(e){$('error').style.display='block';$('error').textContent='控制失败：'+e.message;}finally{controlled=false;}}
$('batch').onchange=()=>{selectedBatch=$('batch').value;document.querySelector('a.download[href^="/api/export.jsonl"]').href='/api/export.jsonl'+(selectedBatch?'?batch='+selectedBatch:'');refresh();};$('pause').onclick=()=>control('pause');$('resume').onclick=()=>control('resume');$('stop').onclick=()=>{if(confirm('在当前请求结束后停止采样？看板和原始结果会保留。'))control('stop');};$('ranked').onclick=()=>{showAll=false;$('ranked').className='active';$('all').className='';if(last)render(last);};$('all').onclick=()=>{showAll=true;$('all').className='active';$('ranked').className='';if(last)render(last);};refresh();setInterval(refresh,2000);setInterval(()=>{if(last?.current&&last.running&&!last.paused&&!last.read_only){last.current.elapsed_s=Number(last.current.elapsed_s||0)+(Date.now()-received)/1000;received=Date.now();$('elapsed').textContent=last.current.elapsed_s.toFixed(1);}},200);
</script>
</body></html>'''


def serve_dashboard(runner: RunnerControl, *, port: int) -> ThreadingHTTPServer:
    """Start the loopback dashboard in a daemon thread; never expose it on LAN."""

    class Handler(BaseHTTPRequestHandler):
        def send_data(self, status: int, data: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(data)

        def send_json(self, value: Any, status: int = 200) -> None:
            data = json.dumps(value, ensure_ascii=False).encode()
            self.send_data(status, data, "application/json; charset=utf-8")

        def do_GET(self) -> None:  # noqa: N802 - stdlib handler API
            path, _, query = self.path.partition("?")
            batch_paths = getattr(runner, "batch_paths", None)
            selected_batch = parse_qs(query).get("batch", [""])[0]
            if batch_paths and selected_batch:
                if selected_batch not in batch_paths:
                    self.send_json({"error": "unknown batch"}, 400)
                    return
                result_path = batch_paths[selected_batch]
                state = load_dashboard_state(
                    runner.lab, result_path, read_only=True,
                )
                node_names = {
                    record.get("node") for record in read_jsonl(result_path)
                    if record.get("kind") == "measure"
                }
                state["summary"] = summarize(read_jsonl(result_path), [
                    node for node in load_combined_state(runner.lab, batch_paths)["summary"]["nodes"]
                    if node["name"] in node_names
                ])
            else:
                result_path = runner.results_path
                state = load_combined_state(runner.lab, batch_paths) if batch_paths else load_dashboard_state(
                    runner.lab, runner.results_path,
                    read_only=getattr(runner, "read_only", False),
                )
            if path == "/":
                self.send_data(200, PAGE.encode(), "text/html; charset=utf-8")
            elif path == "/api/state":
                self.send_json(state)
            elif path == "/api/samples":
                try:
                    raw = parse_qs(query).get("limit", [""])[0]
                    limit = min(500, max(1, int(raw))) if raw else 100
                except ValueError:
                    self.send_json({"error": "limit must be an integer"}, 400)
                    return
                records = combined_records(batch_paths) if batch_paths and not selected_batch else read_jsonl(result_path)
                self.send_json({"samples": records[-limit:]})
            elif path == "/api/export.jsonl":
                if batch_paths and not selected_batch:
                    data = b"".join(
                        (json.dumps(record, ensure_ascii=False) + "\n").encode()
                        for record in combined_records(batch_paths)
                    )
                else:
                    data = result_path.read_bytes() if result_path.exists() else b""
                self.send_data(200, data, "application/x-ndjson; charset=utf-8")
            else:
                self.send_json({"error": "not found"}, 404)

        def do_POST(self) -> None:  # noqa: N802 - stdlib handler API
            if getattr(runner, "read_only", False):
                self.send_json({"error": "this dashboard is read-only"}, 409)
                return
            if self.path not in ("/api/pause", "/api/resume", "/api/stop"):
                self.send_json({"error": "not found"}, 404)
                return
            action = self.path.rsplit("/", 1)[-1]
            getattr(runner, action)()
            self.send_json({"ok": True, "action": action})

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True, name="ttft-dashboard")
    thread.start()
    return server
