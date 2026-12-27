from __future__ import annotations

import importlib.util
import json
import pathlib
import threading
import time
import urllib.error
import urllib.request

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "nim_dashboard.py"


def load_dashboard():
    spec = importlib.util.spec_from_file_location("nim_dashboard_openai_test", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def dash():
    return load_dashboard()


def test_openai_settings_page_and_dashboard_nav_expose_required_controls(dash) -> None:
    page = (ROOT / "reports" / "router" / "openai-settings.html").read_text(
        encoding="utf-8",
    )
    for marker in (
        'id="provider-switch"',
        'id="oauth-login"',
        'id="oauth-logout"',
        'id="oauth-complete"',
        'id="callback-url"',
        'id="sync-models"',
        'id="test-model"',
        'id="run-test"',
        'id="save-limits"',
        'id="alias-name"',
        'id="alias-target"',
        'id="add-alias"',
        'fetch("/api/openai/settings"',
        'fetch("/api/openai/test"',
        'fetch("/api/openai/oauth/start"',
        'fetch("/api/openai/oauth/complete"',
        'fetch("/api/openai/oauth/logout"',
        'action: "sync_models"',
        'action: "update_limits"',
        'action: "add_alias"',
        'action: "set_model_capabilities"',
        'data-capability-key',
        "该测试会向 OpenAI 发送一次真实请求，可能消耗你的 ChatGPT Plus/Pro 额度。",
        "官方额度未知",
        'href="/#section-provider-openai"',
        'href="/opencode-go-settings.html"',
        'href="/nim-settings.html"',
    ):
        assert marker in page, marker
    assert "XMLHttpRequest" not in page

    html = dash.overview_page()
    assert 'href="/openai-settings.html"' in html
    assert '<span class="nav-label">OpenAI</span>' in html
    assert 'p.id === "openai" ? `<a class="expand provider-settings-link" href="/openai-settings.html">Provider 设置</a>`' in html
    assert 'providerId === "openai" ? ""' in html
    assert "openai: {color: OPENAI_COLOR" in html
    assert "待回填 ${(p.usage || {}).pending ?? 0} · 延迟事件" in html


def test_api_stats_aggregates_openai_provider(dash, monkeypatch) -> None:
    now = float(int(time.time()))
    monkeypatch.setattr(dash.time, "time", lambda: now)
    model = "openai/gpt-test"
    dash.router_state["routing"] = {
        "inflight": {model: 0}, "overflow_routes": 0,
        "prompt_tokens_total": 0, "cached_tokens_total": 0, "routes_total": 0,
        "probes": {}, "probe_history": {},
        "openai": {
            "configured": True, "enabled": True, "accounts": 1,
            "models": [model],
            "labels": {model: "GPT Test"},
            "routes_total": 0, "sticky_routes": 0,
            "account": {
                "status": "ok", "signed_in": True,
                "email": "u***@example.com", "account_id": "***5678",
                "plan": "plus",
            },
            "limits": {
                "max_concurrency": 2, "queue_max": 64, "queue_wait_s": 300.0,
                "rpm": 60, "tpm": 0,
                "proxy_url": "http://127.0.0.1:7897",
            },
            "usage": {
                "pending": 0, "delayed_events_total": 1,
                "backfilled_events_total": 2, "missing_usage_total": 0,
                "errors_by_category": {"rate_limit": 1},
                "test_requests_total": 1, "test_errors_total": 0,
            },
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
                            "errors_by_category": {"rate_limit": 1},
                            "usage_pending": 0,
                        },
                    },
                },
            },
        },
    }
    dash.record_router_sample(dash.router_state["routing"], now)
    scope = f"openai|{model}|account-1"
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
    assert list(providers) == ["openai", "playground"]
    openai = providers["openai"]
    assert openai["label"] == "OpenAI"
    assert openai["account_kind"] == "credential"
    assert openai["accounts"] == 1
    assert openai["models"][0]["id"] == model
    assert openai["models"][0]["label"] == "GPT Test"
    assert openai["models"][0]["account_kind"] == "credential"
    assert [leaf["id"] for leaf in openai["models"][0]["leaves"]] == ["account-1"]
    leaf_state = openai["models"][0]["leaves"][0]["state"]
    assert leaf_state["errors_by_category"] == {"rate_limit": 1}
    assert openai["usage"]["delayed_events_total"] == 1
    assert openai["limits"]["proxy_url"] == "http://127.0.0.1:7897"
    assert openai["metrics"]["requests_window"] == 1
    assert stats["totals"]["api_accounts"] == 1

    dash.consume_usage_events({"ok": True, "generation": "test", "first_seq": 1,
                               "seq": 1, "dropped": 0, "events": [{
        "provider": "openai", "model": model, "account": "account-1",
        "start_ts": now - 1, "end_ts": now, "stream": True,
        "first_token_ts": now - 1, "completion_tokens": 10,
        "usage_delayed": True,
    }]})
    stats = dash.api_stats(1)
    openai = {p["id"]: p for p in stats["providers"]}["openai"]
    assert openai["metrics"]["tokens_window"] == {
        "input": 20, "output": 10, "cached": 2,
    }
    assert stats["totals"]["tps_10s"] == pytest.approx(1.0)
    assert dash.provider_for_model(model) is None


def test_openai_http_routes_same_origin_and_forwarding(dash, monkeypatch) -> None:
    calls: list[tuple[dict | None, str]] = []

    def fake_action(payload, path="/control/openai/settings"):
        calls.append((payload, path))
        return 200, {"ok": True, "path": path}

    monkeypatch.setattr(dash, "openai_settings_action", fake_action)
    monkeypatch.setattr(
        dash, "OPENAI_SETTINGS_PAGE",
        ROOT / "reports" / "router" / "openai-settings.html",
    )
    server = dash.ThreadingHTTPServer(("127.0.0.1", 0), dash.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    routes = {
        "/api/openai/settings": "/control/openai/settings",
        "/api/openai/test": "/control/openai/test",
        "/api/openai/oauth/start": "/control/openai/oauth/start",
        "/api/openai/oauth/complete": "/control/openai/oauth/complete",
        "/api/openai/oauth/logout": "/control/openai/oauth/logout",
    }
    try:
        with urllib.request.urlopen(base + "/openai-settings.html", timeout=5) as resp:
            assert resp.status == 200
            page = resp.read().decode("utf-8")
        assert 'id="provider-switch"' in page
        with urllib.request.urlopen(base + "/api/openai/settings", timeout=5) as resp:
            assert json.load(resp) == {
                "ok": True, "path": "/control/openai/settings",
            }
        assert calls == [(None, "/control/openai/settings")]

        for path in routes:
            request = urllib.request.Request(
                base + path, data=b'{"model":"openai/gpt-test"}',
                headers={"origin": "https://attacker.invalid"},
                method="POST",
            )
            with pytest.raises(urllib.error.HTTPError) as exc:
                urllib.request.urlopen(request, timeout=5)
            assert exc.value.code == 403
            assert json.load(exc.value)["error"]["code"] == "cross_site_forbidden"
        assert len(calls) == 1
        for path, control in routes.items():
            request = urllib.request.Request(
                base + path, data=b'{"model":"openai/gpt-test"}',
                headers={
                    "content-type": "application/json", "origin": base,
                    "sec-fetch-site": "same-origin",
                }, method="POST",
            )
            with urllib.request.urlopen(request, timeout=5) as resp:
                assert json.load(resp)["path"] == control
        assert [call[1] for call in calls[1:]] == list(routes.values())
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
