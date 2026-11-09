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
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

INSTANCES_DIR = os.path.expanduser("~/.local/share/nim-openai/instances")
PORT = int(os.environ.get("NIM_DASHBOARD_PORT", "8010"))
POLL_INTERVAL_S = 1.0
RESCAN_INTERVAL_S = 15.0
HISTORY_LEN = 180  # ~3 minutes of per-second samples

_lock = threading.Lock()
# name -> {"config": {...}, "metrics": dict|None, "health": dict|None,
#          "history": deque, "up": bool, "error": str|None,
#          "updated": float, "last_success": float}
state: dict[str, dict] = {}
_pollers: dict[str, threading.Thread] = {}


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
         font: 14px/1.45 -apple-system, "Segoe UI", Roboto, sans-serif; }
  header { padding: 14px 20px 10px; border-bottom: 1px solid #21262d;
           display: flex; gap: 24px; align-items: baseline; flex-wrap: wrap; }
  header h1 { font-size: 17px; margin: 0; color: #e6edf3; }
  .totals { color: #8b949e; font-size: 13px; }
  .totals b { color: #58a6ff; font-size: 15px; }
  main { padding: 14px 20px 30px; }
  table { border-collapse: collapse; width: 100%; }
  th { text-align: left; color: #8b949e; font-weight: 600; font-size: 12px;
       text-transform: uppercase; letter-spacing: .04em;
       padding: 6px 10px; border-bottom: 1px solid #21262d; }
  td { padding: 9px 10px; border-bottom: 1px solid #161b22; vertical-align: middle; }
  tr:hover td { background: #10161f; }
  .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%;
         margin-right: 7px; background: #484f58; }
  .dot.ok { background: #3fb950; box-shadow: 0 0 6px #3fb95088; }
  .dot.down { background: #f85149; box-shadow: 0 0 6px #f8514988; }
  .name { color: #e6edf3; font-weight: 600; }
  .sub { color: #8b949e; font-size: 12px; }
  .num { font-variant-numeric: tabular-nums; }
  .tps { color: #58a6ff; font-weight: 700; font-size: 15px; }
  .active { color: #d29922; font-weight: 600; }
  .err { color: #f85149; font-size: 12px; max-width: 260px;
         overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  canvas { background: #0d1117; }
  .stale { opacity: .55; }
  footer { color: #484f58; font-size: 12px; padding: 8px 20px; }
</style>
</head>
<body>
<header>
  <h1>NIM instances — live TPS</h1>
  <span class="totals" id="totals">loading…</span>
</header>
<main>
<table>
  <thead><tr>
    <th>Instance</th><th>Health</th><th>TPS 1s</th><th>TPS 10s</th>
    <th>TPS 60s</th><th>Active</th><th>req 60s</th><th>err 60s</th>
    <th>Tokens (in/out)</th><th>TPS 10s · last 3 min</th><th>Last error</th>
  </tr></thead>
  <tbody id="rows"></tbody>
</table>
</main>
<footer>dashboard polls each wrapper's /metrics every 1s · panel refreshes every 1s</footer>
<script>
const fmt = (v, d=1) => (v==null ? "–" : Number(v).toFixed(d));
function sparkline(canvas, history) {
  const ctx = canvas.getContext("2d");
  const w = canvas.width = 180, h = canvas.height = 34;
  ctx.clearRect(0, 0, w, h);
  if (!history || history.length < 2) return;
  const vals = history.map(r => r[2]);  // tps_10s
  const max = Math.max(1, ...vals);
  ctx.beginPath();
  history.forEach((r, i) => {
    const x = (i / (history.length - 1)) * (w - 2) + 1;
    const y = h - 2 - (vals[i] / max) * (h - 6);
    i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
  });
  ctx.strokeStyle = "#58a6ff"; ctx.lineWidth = 1.5; ctx.stroke();
  ctx.lineTo(w - 1, h); ctx.lineTo(1, h); ctx.closePath();
  ctx.fillStyle = "#58a6ff22"; ctx.fill();
}
async function tick() {
  let data;
  try { data = await (await fetch("/api/stats")).json(); } catch { return; }
  const t = data.totals;
  document.getElementById("totals").innerHTML =
    `instances <b>${t.instances_up}/${t.instances}</b> up · ` +
    `total TPS <b>${fmt(t.tps_10s)}</b> (10s) · ` +
    `<b>${fmt(t.tps_60s)}</b> (60s) · ` +
    `active streams <b>${t.active_streams}</b>`;
  const rows = document.getElementById("rows");
  rows.innerHTML = "";
  for (const inst of data.instances) {
    const m = inst.metrics || {};
    const wins = m.windows || {};
    const tr = document.createElement("tr");
    if (!inst.up) tr.className = "stale";
    const hist = inst.history || [];
    const age = inst.age_s == null ? "" :
      ` <span class="sub">(${fmt(inst.age_s, 0)}s ago)</span>`;
    tr.innerHTML = `
      <td><span class="name">${inst.name}</span><br>
          <span class="sub">port ${inst.config.port} · ${inst.config.proxy} · ${inst.config.node}</span></td>
      <td><span class="dot ${inst.up ? "ok" : "down"}"></span>${inst.up ? "ok" : "down"}${age}</td>
      <td class="num">${fmt(wins.tps_1s, 2)}</td>
      <td class="num tps">${fmt(wins.tps_10s, 2)}</td>
      <td class="num">${fmt(wins.tps_60s, 2)}</td>
      <td class="num active">${m.active_streams ?? "–"}</td>
      <td class="num">${wins.req_60s ?? "–"}</td>
      <td class="num ${wins.err_60s ? "err" : ""}">${wins.err_60s ?? "–"}</td>
      <td class="num sub">${m.prompt_tokens_total ?? "–"} / ${m.completion_tokens_total ?? "–"}</td>
      <td><canvas></canvas></td>
      <td class="err errcell">–</td>`;
    const errText = String(m.last_error || inst.error || "–");
    const errCell = tr.querySelector(".errcell");
    errCell.textContent = errText;
    if (m.last_error || inst.error) errCell.title = errText;
    rows.appendChild(tr);
    sparkline(tr.querySelector("canvas"), hist);
  }
}
tick();
setInterval(tick, 1000);
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 (stdlib API)
        if self.path == "/api/stats":
            body = json.dumps(api_stats()).encode("utf-8")
            ctype = "application/json"
        elif self.path.startswith("/api/instance/"):
            name = self.path[len("/api/instance/"):]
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
        elif self.path in ("/", "/index.html"):
            body = PAGE.encode("utf-8")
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
