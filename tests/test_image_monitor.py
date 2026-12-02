from __future__ import annotations

from scripts.image_monitor import check


def test_healthy_stack_returns_ok(monkeypatch):
    monkeypatch.setattr("scripts.image_monitor.unit_state", lambda unit: "active")
    monkeypatch.setattr("scripts.image_monitor.listener_alive", lambda port: True)

    class FakeClient:
        def __init__(self, **kwargs):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def get(self, path):
            class R:
                def json(self):
                    if path == "/api/state":
                        return {"parallelism": 2, "pages": [{}] * 4, "workers": [{"error": None}] * 2}
                    if path == "/metrics":
                        return {"active_requests": 0}
                    return {"complete": True}
            return R()

    monkeypatch.setattr("scripts.image_monitor.httpx.Client", FakeClient)
    report = check("http://127.0.0.1:21240", "secret")
    assert report["healthy"] is True
    assert report["severity"] == "ok"
    assert report["exit_code"] == 0
    assert report["findings"] == []


def test_missing_proxy_listener_is_degraded(monkeypatch):
    monkeypatch.setattr("scripts.image_monitor.unit_state", lambda unit: "active")

    def fake_listener(port):
        return port != 21242  # worker-1 proxy down

    monkeypatch.setattr("scripts.image_monitor.listener_alive", fake_listener)

    class FakeClient:
        def __init__(self, **kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def get(self, path):
            class R:
                def json(self):
                    if path == "/api/state":
                        return {"parallelism": 2, "pages": [{}] * 4, "workers": [{"error": None}] * 2}
                    if path == "/metrics":
                        return {}
                    return {"complete": True}
            return R()

    monkeypatch.setattr("scripts.image_monitor.httpx.Client", FakeClient)
    report = check("http://127.0.0.1:21240", "secret")
    assert report["healthy"] is False
    assert report["severity"] == "degraded"
    assert report["exit_code"] == 1
    assert any("listener_down:worker-1-proxy" in f for f in report["findings"])


def test_api_unreachable_is_critical(monkeypatch):
    monkeypatch.setattr("scripts.image_monitor.unit_state", lambda unit: "active")
    monkeypatch.setattr("scripts.image_monitor.listener_alive", lambda port: True)
    monkeypatch.setattr(
        "scripts.image_monitor.httpx.Client",
        lambda **kwargs: (_ for _ in ()).throw(ConnectionError("refused")),
    )
    report = check("http://127.0.0.1:21240", "secret")
    assert report["healthy"] is False
    assert report["severity"] == "critical"
    assert report["exit_code"] == 2
    assert any("api_unreachable" in f for f in report["findings"])


def test_frontend_unit_inactive_is_critical(monkeypatch):
    monkeypatch.setattr(
        "scripts.image_monitor.unit_state",
        lambda unit: "inactive" if "frontend" in unit else "active",
    )
    monkeypatch.setattr("scripts.image_monitor.listener_alive", lambda port: True)

    class FakeClient:
        def __init__(self, **kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def get(self, path):
            class R:
                def json(self):
                    if path == "/api/state":
                        return {"parallelism": 2, "pages": [{}] * 4, "workers": [{"error": None}] * 2}
                    if path == "/metrics":
                        return {}
                    return {"complete": True}
            return R()

    monkeypatch.setattr("scripts.image_monitor.httpx.Client", FakeClient)
    report = check("http://127.0.0.1:21240", "secret")
    assert report["healthy"] is False
    assert report["severity"] == "critical"
    assert report["exit_code"] == 2


def test_incomplete_resource_snapshot_is_degraded(monkeypatch):
    monkeypatch.setattr("scripts.image_monitor.unit_state", lambda unit: "active")
    monkeypatch.setattr("scripts.image_monitor.listener_alive", lambda port: True)

    class FakeClient:
        def __init__(self, **kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def get(self, path):
            class R:
                def json(self):
                    if path == "/api/state":
                        return {"parallelism": 2, "pages": [{}] * 4, "workers": [{"error": None}] * 2}
                    if path == "/metrics":
                        return {}
                    return {"complete": False, "errors": {"chrome": "missing"}}
            return R()

    monkeypatch.setattr("scripts.image_monitor.httpx.Client", FakeClient)
    report = check("http://127.0.0.1:21240", "secret")
    assert report["healthy"] is False
    assert report["severity"] == "degraded"
    assert report["exit_code"] == 1
    assert "resource_snapshot_incomplete" in report["findings"]
