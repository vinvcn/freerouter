from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler
from pathlib import Path

import pytest

from tests.test_dashboard import load_dashboard


@pytest.fixture()
def monitor_upstream():
    calls = []

    class MonitorHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append(self.path)
            if self.path == "/api/state":
                status, body = 200, {
                    "running": True, "paused": False, "status": "running",
                    "cycle_id": "cycle-one", "planned_node_count": 36,
                    "cycle_counts": {"success": 30, "failed": 2, "running": 1, "pending": 3},
                    "nodes": [{"name": "node-01", "ttft_s": 2.5}],
                    "workers": [{
                        "worker": 0, "node": "node-01", "phase": "probe",
                        "status": "probing",
                        "nebula": {
                            "status": "ok", "reason": "Nebula 回调为 0",
                            "chunk": "chunks/known.js", "installed": True,
                            "paused": True, "requests": 6, "callbacks": 0,
                        },
                    }],
                }
            elif self.path == "/api/best?count=3&profile=throughput":
                status, body = 200, {
                    "count": 1, "primary": "node-01", "backups": [],
                    "nodes": [{"name": "node-01", "confidence": "high"}],
                    "watchlist": [], "excluded": [],
                    "selection": {"profile": "throughput", "read_only": True},
                }
            elif self.path == "/api/node?name=node-01&hours=1&tps=generation":
                status, body = 200, {
                    "node": {"name": "node-01"}, "hours": 1, "tps": "generation",
                    "buckets": [], "metrics": {}, "attempts": [], "errors": [],
                }
            elif self.path == "/api/best?count=1&profile=interactive":
                self.send_response(400)
                self.send_header("content-type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"error":"upstream rejection"}')
                return
            elif self.path == "/api/export.jsonl":
                data = b'{"node":"node-01","completion_tokens":20}\n'
                self.send_response(200)
                self.send_header("content-type", "application/x-ndjson")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            else:
                status, body = 404, {"error": "unexpected route"}
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = load_dashboard().ThreadingHTTPServer(("127.0.0.1", 0), MonitorHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", calls
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_monitor_proxy_only_forwards_valid_read_requests(monitor_upstream) -> None:
    dash = load_dashboard()
    dash.EGRESS_MONITOR_URL, calls = monitor_upstream
    status, body = dash.egress_monitor_api("state")
    assert status == 200 and body["planned_node_count"] == 36
    assert body["workers"][0]["status"] == "probing"
    assert body["workers"][0]["nebula"]["status"] == "ok"
    status, body = dash.egress_monitor_api(
        "best", "count=3&profile=throughput&ignored=stop",
    )
    assert status == 400 and "only count and profile" in body["error"]
    status, body = dash.egress_monitor_api("best", "count=3&profile=throughput")
    assert status == 200 and body["selection"]["profile"] == "throughput"
    for query in ("", "count=0", "count=37", "count=abc", "count=1&count=2",
                  "count=1&profile=invalid", "count=1&profile=throughput&profile=interactive"):
        status, _ = dash.egress_monitor_api("best", query)
        assert status == 400, query
    assert dash.egress_monitor_api("state", "anything=1")[0] == 400
    assert dash.egress_monitor_api("pause")[0] == 404
    assert dash.egress_monitor_api("stop")[0] == 404
    status, body = dash.egress_monitor_api("node", "name=node-01&hours=1&tps=generation")
    assert status == 200 and body["node"]["name"] == "node-01"
    for query in (
        "", "name=node-01&hours=1", "name=node-01&hours=3&tps=generation",
        "name=node-01&hours=1&tps=other", "name=node-01&name=node-02&hours=1&tps=generation",
        "name=node-01&hours=1&tps=generation&export=1",
    ):
        assert dash.egress_monitor_api("node", query)[0] == 400, query
    assert calls == [
        "/api/state", "/api/best?count=3&profile=throughput",
        "/api/node?name=node-01&hours=1&tps=generation",
    ]


def test_monitor_proxy_http_error_does_not_expose_internal_body(monitor_upstream) -> None:
    dash = load_dashboard()
    dash.EGRESS_MONITOR_URL, _ = monitor_upstream
    status, body = dash.egress_monitor_api("best", "count=1")
    assert status == 502
    assert body == {"ok": False, "error": "monitor upstream HTTP 400"}


def test_monitor_proxy_unreachable_is_a_localized_503() -> None:
    dash = load_dashboard()
    dash.EGRESS_MONITOR_URL = "http://127.0.0.1:1"
    status, body = dash.egress_monitor_api("state")
    assert status == 503 and body["ok"] is False
    assert "线路检测服务不可用" in body["error"]


def test_export_is_on_demand_and_monitor_controls_stay_blocked(monitor_upstream) -> None:
    dash = load_dashboard()
    dash.EGRESS_MONITOR_URL, calls = monitor_upstream
    assert calls == []
    status, body, ctype = dash.egress_monitor_export()
    assert status == 200
    assert ctype == "application/x-ndjson; charset=utf-8"
    assert json.loads(body)["completion_tokens"] == 20
    assert calls == ["/api/export.jsonl"]


def test_overview_does_not_render_or_fetch_monitor_data() -> None:
    dash = load_dashboard()
    html = dash.overview_page()
    assert 'href="/egress-monitor"' in html
    assert "__EGRESS_MONITOR" not in html
    assert 'id="monitor-nodes"' not in html
    assert "monitorFetch(" not in html
    assert dash.overview_page().count("egress-monitor") == 1


def test_separate_monitor_page_and_http_proxy_preserve_main_routes(monitor_upstream) -> None:
    dash = load_dashboard()
    dash.EGRESS_MONITOR_URL, calls = monitor_upstream
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/", timeout=5) as response:
            html = response.read().decode()
        assert 'href="/egress-monitor"' in html
        assert "id=\"egress-monitor-title\"" not in html
        for forbidden in (
            "EGRESS_MONITOR", "monitorFetch(", 'id="monitor-nodes"',
            "/api/egress-monitor/state", "/api/egress-monitor/best",
        ):
            assert forbidden not in html, forbidden
        with urllib.request.urlopen(base + "/egress-monitor", timeout=5) as response:
            html = response.read().decode()
        for text in (
            'href="/">← 返回主看板', 'id="egress-monitor-title">线路检测',
            'id="monitor-profile"', 'value="throughput"', 'value="reliability"',
            'id="monitor-count"', 'id="monitor-nodes"', 'id="monitor-watchlist"',
            'id="monitor-excluded"', 'id="monitor-lanes"', 'id="monitor-detail-link"',
            'class="monitor-worker-table"', "function monitorNebulaBadge(",
            "Nebula 已暂停", "Worker 状态",
            'monitorFetch("/api/egress-monitor/state")',
            'monitorFetch(`/api/egress-monitor/best?${query}`)',
            "只读展示，不修改生产路由",
        ):
            assert text in html, text
        assert "__EGRESS_MONITOR_URL__" not in html
        assert "__EGRESS_MONITOR_PAGE__" not in html
        assert "21043" not in html
        for forbidden in (
            'fetch("/api/egress-monitor/pause"', 'fetch("/api/egress-monitor/stop"',
            'id="monitor-stop"', 'id="monitor-switch"', "一键切换", "/api/stats",
        ):
            assert forbidden not in html, forbidden
        with urllib.request.urlopen(base + "/egress-monitor/diagnostics", timeout=5) as response:
            diagnostics = response.read().decode()
        for text in (
            'href="/egress-monitor"', 'href="/api/egress-monitor/export.jsonl"',
            'id="nodes"', 'id="node-sort"', 'id="lanes"', 'id="events"',
            'monitorFetch("/api/egress-monitor/state")', "/egress-monitor/node?name=",
        ):
            assert text in diagnostics, text
        for forbidden in (
            "__EGRESS_MONITOR_DIAGNOSTICS__", "/api/stats", "21043",
            "/api/egress-monitor/node?hours", 'method: "POST"',
            "/api/egress-monitor/pause", "/api/egress-monitor/stop",
        ):
            assert forbidden not in diagnostics, forbidden
        with urllib.request.urlopen(base + "/egress-monitor/node?name=node-01", timeout=5) as response:
            node_page = response.read().decode()
        for text in (
            'id="detail-title"', 'data-hours="1"', 'data-hours="2"',
            'data-hours="6"', 'data-hours="12"', 'id="detail-tps"',
            "fetch(`/api/egress-monitor/node?${query}`", "最近 20 次尝试",
        ):
            assert text in node_page, text
        for forbidden in (
            "__EGRESS_MONITOR_NODE__", "/api/stats", "21043", "/api/egress-monitor/state",
        ):
            assert forbidden not in node_page, forbidden
        with urllib.request.urlopen(
            base + "/api/egress-monitor/export.jsonl", timeout=5,
        ) as response:
            assert response.headers["content-type"] == "application/x-ndjson; charset=utf-8"
            assert response.headers["cache-control"] == "no-store"
            assert json.loads(response.read())["completion_tokens"] == 20
        with pytest.raises(urllib.error.HTTPError) as error:
            urllib.request.urlopen(base + "/api/egress-monitor/export.jsonl?all=1", timeout=5)
        assert error.value.code == 400
        with urllib.request.urlopen(base + "/api/egress-monitor/state", timeout=5) as response:
            assert response.headers["cache-control"] == "no-store"
            assert json.load(response)["planned_node_count"] == 36
        with urllib.request.urlopen(
            base + "/api/egress-monitor/best?count=3&profile=throughput", timeout=5,
        ) as response:
            assert json.load(response)["primary"] == "node-01"
        with urllib.request.urlopen(base + "/api/stats", timeout=5) as response:
            assert response.status == 200
            assert "providers" in json.load(response)
        with pytest.raises(urllib.error.HTTPError) as error:
            urllib.request.urlopen(base + "/api/egress-monitor/stop", timeout=5)
        assert error.value.code == 404
        with pytest.raises(urllib.error.HTTPError) as error:
            urllib.request.urlopen(base + "/api/egress-monitor/best?count=0", timeout=5)
        assert error.value.code == 400
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_monitor_page_javascript_parses(tmp_path: Path) -> None:
    dash = load_dashboard()
    html = dash.egress_monitor_page()
    script = html.split("<script>", 1)[1].rsplit("</script>", 1)[0]
    target = tmp_path / "egress-monitor.js"
    target.write_text(script)
    import subprocess
    subprocess.run(["node", "--check", str(target)], check=True)


def test_worker_status_helpers_use_dashboard_vocabulary() -> None:
    import subprocess

    dash = load_dashboard()
    source = dash.EGRESS_MONITOR_SCRIPT
    begin = source.index("const monitorWorkerStates =")
    end = source.index("function renderMonitorState", begin)
    script = "const esc = value => String(value);\n" + source[begin:end] + r"""
const lanes = monitorWorkerLanes([
  {worker: 0, status: "probing", node: "node-01", phase: "probe",
   elapsed_s: 1.2, nebula: {status: "ok"}},
  {worker: 2, status: "idle", nebula: {status: "not_running"}},
]);
if (lanes.length !== 3) throw new Error("expected three lanes");
if (lanes[1].status !== "idle") throw new Error("missing idle lane");
if (!monitorNebulaBadge({status: "ok"}).includes("monitor-nebula-badge ok")) {
  throw new Error("healthy badge style missing");
}
if (!monitorNebulaBadge({status: "missing"}).includes("控制器丢失")) {
  throw new Error("missing controller label absent");
}
if (!monitorNebulaBadge({status: "unverified"}).includes("Nebula 未确认")) {
  throw new Error("unverified label absent");
}
if (monitorWorkerState({status: "paused"}).label !== "已暂停") {
  throw new Error("paused worker must not be shown as probing");
}
"""
    subprocess.run(["node", "-e", script], check=True)


def test_diagnostic_and_node_page_javascript_parse(tmp_path: Path) -> None:
    dash = load_dashboard()
    import subprocess
    for name, html in (
        ("diagnostics", dash.egress_monitor_diagnostics_page()),
        ("node", dash.egress_monitor_node_page()),
    ):
        script = html.split("<script>", 1)[1].rsplit("</script>", 1)[0]
        target = tmp_path / f"egress-monitor-{name}.js"
        target.write_text(script)
        subprocess.run(["node", "--check", str(target)], check=True)
