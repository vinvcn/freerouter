from __future__ import annotations

import asyncio
import json
import math
import os
import threading
from pathlib import Path

import httpx
import pytest

from nim_openai import probe
from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai.maintenance import MaintenanceState
from nim_openai.metrics import Metrics
from nim_openai.probe import valid_probe_header
from nim_openai.server import create_app

from test_router import FakeClient, FakeStreamResponse, make_instance, make_router_app
from test_server import FakeBackend


def test_disabled_by_default_when_file_is_absent(tmp_path):
    state = MaintenanceState(str(tmp_path / "maintenance.json"))
    assert state.snapshot()["enabled"] is False


def test_persists_enabled_and_disabled_across_restarts(tmp_path):
    path = tmp_path / "nested" / "maintenance.json"
    state = MaintenanceState(str(path))
    enabled = state.set_enabled(True)
    assert enabled["enabled"] is True
    assert enabled["since_ts"] is not None
    first_since = enabled["since_ts"]
    assert json.loads(path.read_text())["enabled"] is True
    assert path.stat().st_mode & 0o777 == 0o600

    state.close()
    restarted = MaintenanceState(str(path))
    assert restarted.enabled is True
    assert restarted.snapshot()["since_ts"] == first_since
    idempotent = restarted.set_enabled(True)
    assert idempotent["since_ts"] == first_since

    disabled = restarted.set_enabled(False)
    assert disabled["enabled"] is False
    assert disabled["since_ts"] is None
    restarted.close()
    final = MaintenanceState(str(path))
    assert final.enabled is False
    final.close()


def test_unreadable_state_fails_closed(tmp_path):
    path = tmp_path / "maintenance.json"
    path.write_text("{not-json")
    state = MaintenanceState(str(path))
    assert state.enabled is True
    assert state.snapshot()["updated_by"] == "recovered-from-unreadable-state"
    assert state.snapshot()["degraded"] is True


def test_read_os_error_fails_closed(tmp_path, monkeypatch):
    path = tmp_path / "maintenance.json"
    path.write_text('{"enabled": false}\n')

    def fail_read(self, **kwargs):
        if self == path:
            raise OSError("injected read failure")
        return Path.read_text(self, **kwargs)

    monkeypatch.setattr(Path, "read_text", fail_read)
    state = MaintenanceState(str(path))
    assert state.enabled is True
    assert state.snapshot()["degraded"] is True


def test_persistence_failure_does_not_open_or_change_traffic(tmp_path, monkeypatch):
    path = tmp_path / "maintenance.json"
    state = MaintenanceState(str(path))

    def fail_replace(src, dst):
        raise OSError("injected replace failure")

    monkeypatch.setattr(os, "replace", fail_replace)
    with pytest.raises(OpenAIError, match="fence remains enabled") as exc:
        state.set_enabled(False)
    assert exc.value.code == "maintenance_persistence_failed"
    assert state.enabled is True
    assert state.snapshot()["degraded"] is True


def test_directory_fsync_failure_closes_persisted_state(tmp_path, monkeypatch):
    path = tmp_path / "maintenance.json"
    state = MaintenanceState(str(path))
    real_fsync = os.fsync

    def fail_directory_fsync(fd):
        try:
            is_directory = os.path.isdir(f"/proc/self/fd/{fd}")
        except OSError:
            is_directory = False
        if is_directory:
            raise OSError("injected directory fsync failure")
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fail_directory_fsync)
    with pytest.raises(OpenAIError):
        state.set_enabled(False)
    assert state.enabled is True
    # The durable off intent survives even when the main snapshot was never
    # created; recovery follows the journal rather than the missing snapshot.
    state.close()
    monkeypatch.undo()
    restarted = MaintenanceState(str(path))
    assert restarted.enabled is False and restarted.snapshot()["degraded"] is False
    restarted.close()


def test_second_process_cannot_share_state(tmp_path):
    first = MaintenanceState(str(tmp_path / "maintenance.json"))
    with pytest.raises(RuntimeError, match="another Router process"):
        MaintenanceState(str(tmp_path / "maintenance.json"))
    first.close()
    second = MaintenanceState(str(tmp_path / "maintenance.json"))
    second.close()


def test_primary_and_recovery_write_failure_stays_closed_after_restart(tmp_path, monkeypatch):
    path = tmp_path / "maintenance.json"
    state = MaintenanceState(str(path))
    monkeypatch.setattr(os, "replace", lambda *args: (_ for _ in ()).throw(OSError("disk")))
    with pytest.raises(OpenAIError):
        state.set_enabled(False)
    assert state.enabled is True and state.snapshot()["degraded"] is True
    state.close()
    monkeypatch.undo()
    restarted = MaintenanceState(str(path))
    # The off intent was fsynced before the snapshot replace failed. Recovery
    # must honour that committed request; this is not an ambiguous crash.
    assert restarted.enabled is False and restarted.snapshot()["degraded"] is False
    restarted.close()


def test_intent_append_failure_closes_running_process(tmp_path, monkeypatch):
    path = tmp_path / "maintenance.json"
    state = MaintenanceState(str(path))
    monkeypatch.setattr(os, "fsync", lambda fd: (_ for _ in ()).throw(OSError("disk")))
    with pytest.raises(OpenAIError):
        state.set_enabled(False)
    assert state.enabled is True and state.snapshot()["degraded"] is True
    assert state.admit(Metrics(), stream=False) is False
    state.close()
    # A total storage failure that leaves no durable trace cannot be reconstructed
    # by any restart protocol; degraded status tells the operator not to restart.


def test_truncated_intent_journal_fails_closed(tmp_path):
    path = tmp_path / "maintenance.json"
    path.with_name(path.name + ".journal").write_text('{"enabled":false')
    state = MaintenanceState(str(path))
    assert state.enabled is True and state.snapshot()["degraded"] is True
    state.close()


def test_fresh_state_and_ordinary_restart_stay_open(tmp_path):
    path = tmp_path / "maintenance.json"
    first = MaintenanceState(str(path))
    first.close()
    second = MaintenanceState(str(path))
    assert second.enabled is False and second.snapshot()["degraded"] is False
    second.close()


def test_durable_off_intent_wins_over_stale_on_snapshot(tmp_path):
    path = tmp_path / "maintenance.json"
    path.write_text('{"enabled":true,"since_ts":1,"updated_by":"old"}\n')
    path.with_name(path.name + ".journal").write_text(
        '{"enabled":false,"since_ts":null,"updated_by":"maintenance-control"}\n'
    )
    state = MaintenanceState(str(path))
    assert state.enabled is False and state.snapshot()["degraded"] is False
    state.close()


def test_state_directory_oserror_degrades_closed(tmp_path, monkeypatch):
    path = tmp_path / "maintenance.json"
    monkeypatch.setattr(Path, "mkdir", lambda *a, **k: (_ for _ in ()).throw(PermissionError("denied")))
    state = MaintenanceState(str(path))
    assert state.enabled is True and state.snapshot()["degraded"] is True


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity"])
def test_non_finite_timestamp_fails_closed(tmp_path, value):
    path = tmp_path / "maintenance.json"
    path.with_name(path.name + ".journal").write_text(
        f'{{"enabled":false,"updated_ts":{value},"updated_by":"test"}}\n'
    )
    state = MaintenanceState(str(path))
    assert state.enabled is True and state.snapshot()["degraded"] is True
    assert math.isfinite(state.snapshot()["updated_ts"] or 0)
    state.close()


def test_huge_integer_timestamp_fails_closed_not_crash(tmp_path):
    path = tmp_path / "maintenance.json"
    huge = "1" + "0" * 400
    path.with_name(path.name + ".journal").write_text(
        f'{{"enabled":false,"updated_ts":{huge},"updated_by":"test"}}\n'
    )
    state = MaintenanceState(str(path))
    assert state.enabled is True and state.snapshot()["degraded"] is True
    state.close()


def test_degraded_journal_cannot_be_appended_or_reported_healthy(tmp_path):
    path = tmp_path / "maintenance.json"
    journal = path.with_name(path.name + ".journal")
    journal.write_text("{broken}\n")
    state = MaintenanceState(str(path))
    assert state.enabled is True and state.snapshot()["degraded"] is True
    for enabled in (False, True):
        with pytest.raises(OpenAIError) as exc:
            state.set_enabled(enabled)
        assert exc.value.code == "maintenance_recovery_required"
        assert state.enabled is True and state.snapshot()["degraded"] is True
    assert journal.read_text() == "{broken}\n"
    state.close()


def test_lock_initialization_failure_never_allows_unlocked_off(tmp_path, monkeypatch):
    path = tmp_path / "maintenance.json"
    monkeypatch.setattr(Path, "mkdir", lambda *a, **k: (_ for _ in ()).throw(PermissionError("denied")))
    state = MaintenanceState(str(path))
    assert state._lock_handle is None and state.enabled is True
    with pytest.raises(OpenAIError) as exc:
        state.set_enabled(False)
    assert exc.value.code == "maintenance_recovery_required"
    assert state.admit(Metrics(), stream=False) is False


def test_empty_journal_with_legacy_on_snapshot_is_conflict_not_off(tmp_path):
    path = tmp_path / "maintenance.json"
    path.write_text('{"enabled":true,"since_ts":1,"updated_by":"old"}\n')
    path.with_name(path.name + ".journal").write_text("")
    state = MaintenanceState(str(path))
    assert state.enabled is True and state.snapshot()["degraded"] is True
    state.close()


def test_new_format_snapshot_without_journal_fails_closed(tmp_path):
    path = tmp_path / "maintenance.json"
    state = MaintenanceState(str(path))
    state.set_enabled(False)
    state.close()
    path.with_name(path.name + ".journal").unlink()
    restarted = MaintenanceState(str(path))
    assert restarted.enabled is True and restarted.snapshot()["degraded"] is True
    restarted.close()


def test_non_contention_flock_error_degrades_closed(tmp_path, monkeypatch):
    import errno
    import fcntl

    path = tmp_path / "maintenance.json"
    monkeypatch.setattr(
        fcntl, "flock", lambda *args: (_ for _ in ()).throw(OSError(errno.ENOLCK, "no locks")),
    )
    state = MaintenanceState(str(path))
    assert state.enabled is True and state.snapshot()["degraded"] is True


@pytest.mark.asyncio
async def test_router_close_error_still_releases_maintenance_lock(tmp_path):
    from nim_openai.router import RouterBackend

    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
        router_maintenance_state=str(tmp_path / "maintenance.json"),
    )
    backend = RouterBackend(cfg)

    class BadClient:
        async def aclose(self):
            raise RuntimeError("injected close failure")

    backend._client = BadClient()
    with pytest.raises(RuntimeError, match="injected close failure"):
        await backend.close()
    restarted = RouterBackend(cfg)
    assert restarted.maintenance._lock_handle is not None
    await restarted.close()


def test_uvicorn_disables_proxy_headers_for_loopback_control(monkeypatch):
    import nim_openai.__main__ as main_module

    seen = {}
    monkeypatch.setattr(main_module.uvicorn, "run", lambda app, **kwargs: seen.update(kwargs))
    monkeypatch.setattr(main_module, "create_app", lambda cfg: object())
    import sys

    monkeypatch.setattr(
        sys, "argv",
        ["nim-openai", "--backend", "router", "--router-instances-dir", "/tmp/no-instances"],
    )
    main_module.main()
    assert seen["proxy_headers"] is False


def test_admission_and_on_transition_are_serialized():
    state = MaintenanceState()
    metrics = Metrics()
    assert state.admit(metrics, stream=True) is True
    state.set_enabled(True)
    assert state.admit(metrics, stream=True) is False
    snapshot = metrics.snapshot()
    assert snapshot["active_requests"] == 1
    assert snapshot["active_streams"] == 1
    assert snapshot["requests_total"] == 1
    metrics.record_end(stream=True, status="ok", duration_s=1)
    assert metrics.snapshot()["active_requests"] == 0


def test_concurrent_admission_either_finishes_before_on_or_is_rejected():
    """Force the old pre-check/record_start interleaving to regress loudly."""
    state = MaintenanceState()
    metrics = Metrics()
    admission_started = threading.Event()
    allow_record_start = threading.Event()
    original = metrics.record_start

    def paused_record_start(*, stream):
        admission_started.set()
        assert allow_record_start.wait(timeout=2)
        original(stream=stream)

    metrics.record_start = paused_record_start
    admitted = []
    admission = threading.Thread(target=lambda: admitted.append(state.admit(metrics, stream=False)))
    admission.start()
    assert admission_started.wait(timeout=2)
    enabled = []
    transition_done = threading.Event()

    def enable():
        enabled.append(state.set_enabled(True))
        transition_done.set()

    transition = threading.Thread(target=enable)
    transition.start()
    # The admitted request holds the state lock inside record_start, so ``on``
    # cannot have completed yet. Release only after proving that ordering.
    assert not transition_done.wait(timeout=0.1), "on completed before admission was counted"
    allow_record_start.set()
    admission.join(timeout=2)
    transition.join(timeout=2)
    assert not admission.is_alive() and not transition.is_alive()
    assert enabled and enabled[0]["enabled"] is True
    assert admitted == [True]
    assert metrics.snapshot()["requests_total"] == 1
    assert state.admit(metrics, stream=False) is False
    assert metrics.snapshot()["requests_total"] == 1
    assert state.admit(metrics, stream=False) is False


@pytest.mark.asyncio
async def test_control_rejects_cross_site_text_plain_and_rebinding(tmp_path, monkeypatch):
    backend, _, _ = make_router_app(tmp_path, monkeypatch, {})
    app = create_app(Config(), backend=backend)
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 12345))
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        attacks = [
            ({"origin": "https://attacker.example"}, "application/json"),
            ({"origin": "http://localhost.attacker.example"}, "application/json"),
            ({"origin": "http://127.0.0.1.attacker.example"}, "application/json"),
            ({"origin": "http://[::1].attacker.example"}, "application/json"),
            ({"origin": "http://localhost@attacker.example"}, "application/json"),
            ({"sec-fetch-site": "cross-site"}, "application/json"),
            ({"sec-fetch-site": "same-site"}, "application/json"),
            ({"sec-fetch-mode": "no-cors"}, "application/json"),
            ({}, "text/plain"),
            ({"host": "attacker.example"}, "application/json"),
            ({"host": "localhost.evil.example"}, "application/json"),
        ]
        for headers, content_type in attacks:
            response = await client.post(
                "/control/maintenance", content=b'{"enabled":true}',
                headers={**headers, "content-type": content_type},
            )
            assert response.status_code == 403, (headers, content_type)
            assert backend.maintenance.enabled is False
        forwarded = await client.post(
            "/control/maintenance", json={"enabled": True},
            headers={"x-forwarded-for": "127.0.0.1"},
        )
        # Direct loopback remains allowed; forwarding headers are simply ignored.
        assert forwarded.status_code == 200
    await backend.close()


@pytest.mark.asyncio
async def test_maintenance_endpoint_is_loopback_router_only(tmp_path, monkeypatch):
    backend, _, _ = make_router_app(tmp_path, monkeypatch, {})
    remote_transport = httpx.ASGITransport(app=create_app(Config(), backend=backend), client=("192.0.2.1", 12345))
    async with httpx.AsyncClient(transport=remote_transport, base_url="http://127.0.0.1") as client:
        response = await client.get("/control/maintenance")
        assert response.status_code == 403
        response = await client.post("/control/maintenance", json={"enabled": True})
        assert response.status_code == 403
    await backend.close()

    # No real Chrome/CDP discovery: this verifies only Router-only control.
    wrapper = create_app(Config(), backend=FakeBackend())
    transport = httpx.ASGITransport(
        app=wrapper, client=("127.0.0.1", 12345),
    )
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        assert (await client.get("/control/maintenance")).status_code == 400
    await wrapper.state.backend.close()


@pytest.mark.asyncio
async def test_maintenance_endpoint_validation_and_persistence(tmp_path, monkeypatch):
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {})
    backend.maintenance = MaintenanceState(str(tmp_path / "state" / "maintenance.json"))
    transport = httpx.ASGITransport(app=create_app(Config(), backend=backend), client=("127.0.0.1", 12345))
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as local:
        for payload in ([], {}, {"enabled": "yes"}, {"enabled": True, "x": 1}):
            response = await local.post("/control/maintenance", json=payload)
            assert response.status_code == 400
        assert (await local.get("/control/maintenance")).json()["enabled"] is False
        enabled = await local.post("/control/maintenance", json={"enabled": True})
        assert enabled.status_code == 200
        assert enabled.json()["enabled"] is True
        assert enabled.headers["cache-control"] == "no-store"
        repeated_on = await local.post("/control/maintenance", json={"enabled": True})
        assert repeated_on.status_code == 200
        assert repeated_on.json()["since_ts"] == enabled.json()["since_ts"]
        disabled = await local.post("/control/maintenance", json={"enabled": False})
        assert disabled.status_code == 200
        assert disabled.json()["enabled"] is False
        repeated_off = await local.post("/control/maintenance", json={"enabled": False})
        assert repeated_off.status_code == 200
        assert repeated_off.json()["enabled"] is False
    await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("requested", [False, True])
async def test_http_persistence_failure_closes_fence_without_business_metrics(
    tmp_path, monkeypatch, requested,
):
    backend, _, fake = make_router_app(tmp_path, monkeypatch, {})
    backend.maintenance = MaintenanceState(str(tmp_path / "maintenance.json"))
    app = create_app(Config(), backend=backend)
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 12345))
    monkeypatch.setattr(os, "replace", lambda *args: (_ for _ in ()).throw(OSError("disk")))
    body = {"model": "playground/moonshotai/kimi-k3.1-pro", "messages": []}
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        failed = await client.post("/control/maintenance", json={"enabled": requested})
        assert failed.status_code == 500
        assert failed.json()["error"]["code"] == "maintenance_persistence_failed"
        state = (await client.get("/control/maintenance")).json()
        assert state["enabled"] is True and state["degraded"] is True
        rejected = await client.post("/v1/chat/completions", json=body)
        assert rejected.status_code == 503
        assert rejected.json()["error"]["code"] == "router_maintenance"
        metrics = (await client.get("/metrics")).json()
        assert metrics["requests_total"] == metrics["errors_total"] == 0
        assert fake.stream_calls == []
    await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
async def test_rejected_business_requests_do_not_pollute_metrics(
    tmp_path, monkeypatch, stream,
):
    backend, client, fake = make_router_app(tmp_path, monkeypatch, {})
    backend.maintenance.set_enabled(True)
    before = backend.routing_metrics()
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": stream,
    }
    async with client:
        response = await client.post(
            "/v1/chat/completions", content=b"{not-json",
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 503
        response = await client.post("/v1/chat/completions", json=body)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "router_maintenance"
        assert response.headers["Retry-After"] == "5"
        assert (await client.get("/health")).status_code in {200, 503}
        metrics = (await client.get("/metrics")).json()
    assert fake.stream_calls == []
    assert metrics["requests_total"] == 0
    assert metrics["errors_total"] == 0
    assert metrics["active_requests"] == 0
    assert metrics["active_streams"] == 0
    assert metrics["request_duration_samples"] == 0
    assert metrics["completion_tokens_total"] == 0
    assert metrics["windows"]["req_60s"] == 0
    assert metrics["windows"]["err_60s"] == 0
    assert metrics["windows"]["tps_60s"] == 0
    assert metrics["maintenance"]["enabled"] is True
    assert backend.routing_metrics()["routes_total"] == before["routes_total"]
    assert sum(backend.routing_metrics()["inflight"].values()) == 0
    await backend.close()


@pytest.mark.asyncio
async def test_on_waits_for_admitted_work_and_rejects_concurrent_new_work(
    tmp_path, monkeypatch,
):
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    (tmp_path / "instances" / "kimi-k3.1-pro-ph01" / "env").write_text(
        (tmp_path / "instances" / "kimi-k3.1-pro-ph01" / "env").read_text()
        + "NIM_MONITOR_PROBE_KEY=test-probe-key\n"
    )
    fake = FakeClient({})
    from nim_openai.router import RouterBackend
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
        router_maintenance_state=str(tmp_path / "maintenance.json"),
    )
    backend = RouterBackend(cfg)
    app = create_app(cfg, backend=backend)
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 12345))
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro@ph01",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }

    # Keep an admitted stream open while maintenance is enabled and another
    # request arrives. The old stream must complete, the new one must not count.
    entered = asyncio.Event()
    release = asyncio.Event()

    class BlockingResponse(FakeStreamResponse):
        def __init__(self):
            super().__init__(200, headers={"content-type": "text/event-stream"})

        async def aiter_bytes(self):
            entered.set()
            await release.wait()
            yield b'data: {"choices":[{"delta":{"content":"done"}}]}\n\n'
            yield b'data: {"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1}}\n\n'
            yield b"data: [DONE]\n\n"

        async def aread(self):
            return b""

    fake.responses["http://127.0.0.1:8000/v1/chat/completions"] = BlockingResponse()
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        first = asyncio.create_task(client.post("/v1/chat/completions", json=body))
        await asyncio.wait_for(entered.wait(), timeout=2)
        enabled = await client.post("/control/maintenance", json={"enabled": True})
        assert enabled.status_code == 200
        metrics = (await client.get("/metrics")).json()
        assert metrics["active_requests"] == 1
        assert metrics["requests_total"] == 1
        rejected = await client.post("/v1/chat/completions", json=body)
        assert rejected.status_code == 503
        release.set()
        completed = await first
        assert completed.status_code == 200
        metrics = (await client.get("/metrics")).json()
        assert metrics["active_requests"] == 0
        assert metrics["requests_total"] == 1
        assert metrics["errors_total"] == 0
        assert metrics["request_duration_samples"] == 1
    # Close before constructing the replacement, exactly as systemd restart does.
    await backend.close()
    restarted = RouterBackend(cfg)
    assert restarted.maintenance.enabled is True
    assert restarted.maintenance.snapshot()["since_ts"] == enabled.json()["since_ts"]
    await restarted.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "model",
    [
        "playground/moonshotai/kimi-k3.1-pro@ph01",
        "playground/moonshotai/kimi-k3.1-pro",
        "nim/z-ai/glm-5.3-flash",
    ],
)
async def test_node_probe_key_never_bypasses_router_fence_or_business_metrics(
    tmp_path, monkeypatch, model,
):
    """A per-node key must not authorise arbitrary cross-provider HTTP work."""
    from test_router import FakeHTTPResponse, OK_SSE, URL

    backend, client, fake = make_router_app(
        tmp_path, monkeypatch,
        {URL: FakeStreamResponse(200, OK_SSE), "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True})},
        api_keys="paid-account-key",
    )
    backend.maintenance.set_enabled(True)
    body = {
        "model": model,
        "messages": [{"role": "user", "content": "arbitrary business content"}],
        "stream": True, "max_tokens": 12345,
    }
    credential = probe.probe_headers("test-probe-key", "not-a-router-bypass", timeout=5)
    async with client:
        rejected = await client.post("/v1/chat/completions", json=body, headers=credential)
        assert rejected.status_code == 503
        assert rejected.json()["error"]["code"] == "router_maintenance"
        metrics = (await client.get("/metrics")).json()
        usage = (await client.get("/usage-events")).json()
        assert metrics["requests_total"] == metrics["errors_total"] == 0
        assert metrics["request_duration_samples"] == 0
        assert usage["events"] == []
    assert fake.stream_calls == []
    await backend.close()


@pytest.mark.asyncio
async def test_probe_and_lifecycle_remain_available_while_fenced(
    tmp_path, monkeypatch,
):
    from test_router import FakeHTTPResponse

    backend, client, _ = make_router_app(
        tmp_path, monkeypatch,
        {"http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True})},
        api_keys="test-nim-key",
    )
    backend.maintenance.set_enabled(True)
    measurements = []

    async def fake_measure(*args, **kwargs):
        measurements.append((args, kwargs))
        return {
            "ok": True, "http_status": 200, "ttft_ms": 10,
            "completion_tokens": 2, "elapsed_ms": 20, "tps": 100,
            "error": None,
        }

    monkeypatch.setattr("nim_openai.router.measure_stream", fake_measure)
    monkeypatch.setattr(probe, "measure_stream", fake_measure)
    await backend.probe_models()
    assert measurements
    from test_router import NIM_URL, URL

    playground = next(call for call in measurements if call[1]["url"] == URL)
    assert valid_probe_header(
        playground[1]["headers"]["x-nim-monitor-probe"], "test-probe-key",
    )
    assert any(call[1]["url"] == NIM_URL for call in measurements)
    routing = backend.routing_metrics()
    assert routing["routes_total"] == 0
    assert routing["nim"]["routes_total"] == 0
    assert routing["opencode_go"]["routes_total"] == 0
    assert sum(routing["inflight"].values()) == 0
    async with client:
        lifecycle = await client.post("/control/lifecycle", json={"models": {}})
        assert lifecycle.status_code == 200
        events = await client.get("/request-metric-events")
        usage = await client.get("/usage-events")
        assert events.status_code == usage.status_code == 200
        metrics = (await client.get("/metrics")).json()
        assert metrics["requests_total"] == 0
        assert metrics["errors_total"] == 0
    await backend.close()
