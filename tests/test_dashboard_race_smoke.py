from __future__ import annotations

import importlib.util
import json
import pathlib
import subprocess
import threading
import urllib.error
import urllib.parse
import urllib.request

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "nim_dashboard.py"
KIMI = "playground/moonshotai/kimi-k3.1-pro"


def load_dashboard():
    spec = importlib.util.spec_from_file_location("nim_dashboard_race_test", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def dash(monkeypatch, tmp_path):
    monkeypatch.setenv("NIM_SMOKE_RUNS_DIR", str(tmp_path / "smoke-runs"))
    mod = load_dashboard()
    mod.race_settings_state.update({
        "ok": True,
        "error": None,
        "updated": 1.0,
        "snapshot": {
            "version": 1, "persistent": False,
            "models": {
                KIMI: {
                    "enabled": True, "lanes": 3,
                    "admission": "degraded", "scope": "canary",
                    "disabled_by_guard": False,
                    "guard_disabled_reason": None,
                    "guard_disabled_at": None,
                },
            },
        },
    })
    mod.router_state["routing"] = {
        "nim": {"configured": True, "models": ["nim/z-ai/glm-5.3-flash"]},
        "opencode_go": {
            "configured": True,
            "models": ["opencode-go/deepseek-v4.1-flash"],
        },
    }
    return mod


def test_overview_page_exposes_race_and_smoke_controls(dash) -> None:
    html = dash.overview_page()
    assert 'data-model-race="${esc(m.id)}"' in html
    assert 'data-model-smoke="${esc(m.id)}"' in html
    assert 'data-race-enabled="${esc(model)}"' in html
    assert 'data-race-lanes="${esc(model)}"' in html
    assert 'data-smoke-start="${esc(model)}"' in html
    assert 'data-smoke-cancel="${job.run_id}"' in html
    assert 'fetch("/api/playground-race/settings"' in html
    assert 'fetch("/api/smoke"' in html
    assert 'fetch("/api/smoke/cancel"' in html
    assert "固定参数：20 个请求" in html
    assert "单路基线（竞速未启用" in html
    assert "Guard 已禁用竞速" in html
    assert "x-nim-race-canary: 1" in html
    assert "scope=canary" in html
    assert "scope ${race.settings.scope}" in html
    script = html.split("<script>", 1)[1].split("</script>", 1)[0]
    subprocess.run(["node", "--check"], input=script, text=True, check=True)


def test_provider_for_model_requires_base_chat_ids(dash) -> None:
    assert dash.provider_for_model(KIMI) == "playground"
    assert dash.provider_for_model("nim/z-ai/glm-5.3-flash") == "nim"
    assert dash.provider_for_model("opencode-go/deepseek-v4.1-flash") == (
        "opencode-go"
    )
    assert dash.provider_for_model(KIMI + "@kimi-k3.1-pro-ph01") is None
    assert dash.provider_for_model("nim/z-ai/glm-5.3-flash@account-1") is None
    assert dash.provider_for_model("playground/unknown/model") is None
    assert dash.provider_for_model("") is None


def test_smoke_action_validates_models_and_reports_manager_errors(
    dash, monkeypatch,
) -> None:
    calls = []

    def fake_start(model, provider):
        calls.append((model, provider))
        if model == "nim/z-ai/glm-5.3-flash":
            raise dash.SmokeJobError("busy", 409, "smoke_already_running")
        return {"ok": True, "running": True, "job": {"model": model}}

    monkeypatch.setattr(dash.smoke_manager, "start", fake_start)
    status, result = dash.smoke_action({"model": KIMI})
    assert status == 202 and result["running"] is True
    status, result = dash.smoke_action({"model": KIMI + "@node"})
    assert status == 404 and result["code"] == "model_not_found"
    status, result = dash.smoke_action({"model": "nim/z-ai/glm-5.3-flash"})
    assert status == 409 and result["code"] == "smoke_already_running"
    assert calls == [(KIMI, "playground"), ("nim/z-ai/glm-5.3-flash", "nim")]


def test_playground_race_action_locks_target_during_smoke(dash, monkeypatch) -> None:
    forwarded = []

    def fake_forward(payload, path, timeout):
        forwarded.append((payload, path, timeout))
        return 200, {"models": {KIMI: {"enabled": False, "lanes": 2}}}

    monkeypatch.setattr(dash, "_router_settings_action", fake_forward)

    class Running:
        def snapshot(self):
            return {
                "ok": True, "running": True,
                "job": {"status": "running", "provider": "playground", "model": KIMI},
            }

    monkeypatch.setattr(dash, "smoke_manager", Running())
    status, result = dash.playground_race_action(
        {"action": "set_model", "model": KIMI, "enabled": False, "lanes": 2},
        "/control/playground-race/settings",
    )
    assert status == 409 and result["code"] == "smoke_run_active"
    assert forwarded == []

    status, result = dash.playground_race_action(
        {"action": "set_model", "model": "playground/z-ai/glm-5-3-flash",
         "enabled": False, "lanes": 2},
        "/control/playground-race/settings",
    )
    assert status == 200
    assert forwarded[0][0]["model"] == "playground/z-ai/glm-5-3-flash"
    assert forwarded[0][2] == 10
    assert dash.race_settings_state["snapshot"]["models"][KIMI]["lanes"] == 2


def test_playground_race_action_refuses_enabling_guard_disabled_model(
    dash, monkeypatch,
) -> None:
    live = {
        "version": 1,
        "persistent": False,
        "models": {
            KIMI: {
                "enabled": False, "lanes": 3,
                "admission": "degraded", "scope": "canary",
                "disabled_by_guard": True,
                "guard_disabled_reason": "live guard reason",
                "guard_disabled_at": 1.0,
            },
        },
    }
    calls = []

    def fake_forward(payload, path, timeout):
        calls.append(payload)
        if payload is None:
            return 200, live
        return 200, {"models": {KIMI: {"enabled": True, "lanes": 3}}}

    monkeypatch.setattr(dash, "_router_settings_action", fake_forward)
    status, result = dash.playground_race_action(
        {"action": "set_model", "model": KIMI, "enabled": True, "lanes": 3},
        "/control/playground-race/settings",
    )
    assert status == 409
    assert result["code"] == "guard_disabled"
    assert "live guard reason" in result["error"]
    assert calls == [None]
    assert dash.race_settings_state["snapshot"] is live

    status, result = dash.playground_race_action(
        {"action": "set_model", "model": KIMI, "enabled": False, "lanes": 3},
        "/control/playground-race/settings",
    )
    assert status == 200
    assert calls == [None, {
        "action": "set_model", "model": KIMI, "enabled": False, "lanes": 3,
    }]

    # A successful human enable is still allowed when the live guard is clear.
    live["models"][KIMI]["disabled_by_guard"] = False
    live["models"][KIMI]["guard_disabled_reason"] = None
    status, result = dash.playground_race_action(
        {"action": "set_model", "model": KIMI, "enabled": True, "lanes": 3},
        "/control/playground-race/settings",
    )
    assert status == 200
    assert calls[-2] is None
    assert calls[-1]["enabled"] is True


def test_playground_race_action_refuses_enable_without_live_settings(
    dash, monkeypatch,
) -> None:
    calls = []

    def fake_forward(payload, path, timeout):
        calls.append(payload)
        return 503, {"error": {"message": "router offline"}}

    monkeypatch.setattr(dash, "_router_settings_action", fake_forward)
    status, result = dash.playground_race_action(
        {"action": "set_model", "model": KIMI, "enabled": True, "lanes": 3},
        "/control/playground-race/settings",
    )
    assert status == 503
    assert result["code"] == "settings_unavailable"
    assert calls == [None]


def test_race_settings_get_proxies_loopback_only(dash, monkeypatch) -> None:
    seen = []

    class FakeResponse:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b'{"version":1,"persistent":false,"models":{}}'

    def fake_urlopen(request, timeout):
        seen.append((request, timeout))
        return FakeResponse()

    monkeypatch.setattr(dash.urllib.request, "urlopen", fake_urlopen)
    status, result = dash._router_settings_action(
        None, "/control/playground-race/settings", 10,
    )
    assert status == 200 and result["version"] == 1
    assert seen[0][0].method == "GET"
    assert seen[0][0].full_url.startswith("http://127.0.0.1:8011/")
    assert "Authorization" not in seen[0][0].headers


def test_smoke_http_routes_snapshot_start_cancel_and_download(
    dash, monkeypatch,
) -> None:
    calls = []

    class FakeManager:
        def snapshot(self):
            return {"ok": True, "running": False, "job": None, "latest": {}}

        def start(self, model, provider):
            calls.append(("start", model, provider))
            return {"ok": True, "running": True, "job": {"model": model}}

        def cancel(self):
            calls.append(("cancel",))
            return {"ok": True, "running": False, "job": None}

        def list_runs(self, model):
            return [{"run_id": "20260101T000000000000-abcdef", "status": "completed"}]

        def download_payload(self, model, run_id):
            if run_id != "20260101T000000000000-abcdef":
                return None
            return {"run": {"model": model}, "summary": None, "requests": []}

    monkeypatch.setattr(dash, "smoke_manager", FakeManager())
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/api/smoke", timeout=5) as resp:
            assert json.load(resp) == {
                "ok": True, "running": False, "job": None, "latest": {},
            }
        with urllib.request.urlopen(
            base + "/api/smoke/runs?model=" + urllib.parse.quote(KIMI, safe=""),
            timeout=5,
        ) as resp:
            assert json.load(resp)["runs"][0]["status"] == "completed"
        with urllib.request.urlopen(
            base + "/api/smoke/runs/"
            + urllib.parse.quote(KIMI, safe="")
            + "/20260101T000000000000-abcdef/download",
            timeout=5,
        ) as resp:
            assert resp.headers["content-disposition"].startswith("attachment")
            assert json.load(resp)["run"]["model"] == KIMI
        with pytest.raises(urllib.error.HTTPError) as missing:
            urllib.request.urlopen(
                base + "/api/smoke/runs/" + urllib.parse.quote(KIMI, safe="")
                + "/20260101T000000000000-fedcba/download",
                timeout=5,
            )
        assert missing.value.code == 404

        def post(path: str, payload: dict):
            request = urllib.request.Request(
                base + path, data=json.dumps(payload).encode(),
                headers={"content-type": "application/json"}, method="POST",
            )
            with urllib.request.urlopen(request, timeout=5) as resp:
                return resp.status, json.load(resp)

        status, result = post("/api/smoke", {"model": KIMI})
        assert status == 202 and result["running"] is True
        status, result = post("/api/smoke/cancel", {"run_id": "x"})
        assert status == 200 and result["running"] is False
        assert calls == [("start", KIMI, "playground"), ("cancel",)]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_smoke_post_rejects_cross_origin(dash, monkeypatch) -> None:
    class FakeManager:
        def start(self, model, provider):
            raise AssertionError("cross-origin request must not start a job")

    monkeypatch.setattr(dash, "smoke_manager", FakeManager())
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        request = urllib.request.Request(
            base + "/api/smoke", data=b'{"model":"' + KIMI.encode() + b'"}',
            headers={
                "content-type": "application/json",
                "sec-fetch-site": "cross-site",
                "origin": "http://evil.example",
            },
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as rejected:
            urllib.request.urlopen(request, timeout=5)
        assert rejected.value.code == 403
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_stats_include_race_settings_and_smoke_state(dash) -> None:
    stats = dash.api_stats(60)
    assert stats["race_settings"]["snapshot"]["models"][KIMI]["lanes"] == 3
    assert "smoke" in stats
    assert stats["smoke"]["running"] is False
