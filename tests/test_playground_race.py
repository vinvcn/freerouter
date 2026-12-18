from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
from starlette.responses import StreamingResponse

from nim_openai.config import Config
from nim_openai.playground_race import Lane, race_playground
from nim_openai.router import RouterBackend, session_key
from nim_openai.server import create_app


KIMI = "playground/moonshotai/kimi-k3.1-pro"
SETTINGS = "/control/playground-race/settings"
CHAT = "/v1/chat/completions"
NAMES = (
    "kimi-k3.1-pro-ph01",
    "kimi-k3.1-pro-vietnam01",
    "kimi-k3.1-pro-thailand01",
    "kimi-k3.1-pro-malaysia01",
    "kimi-k3.1-pro-hk01",
    "kimi-k3.1-pro-hk02",
    "kimi-k3.1-pro-hk03",
    "kimi-k3.1-pro-hk04",
    "kimi-k3.1-pro-hk05",
    "kimi-k3.1-pro-jp01",
)


def event(delta: dict[str, Any] | None = None, **extra: Any) -> bytes:
    payload: dict[str, Any] = {"id": "chatcmpl-race", "choices": []}
    if delta is not None:
        payload["choices"] = [{"index": 0, "delta": delta, "finish_reason": None}]
    payload.update(extra)
    return b"data: " + json.dumps(
        payload, ensure_ascii=False, separators=(",", ":")
    ).encode() + b"\n\n"


def content(text: str) -> bytes:
    return event({"role": "assistant", "content": text})


DONE = b"data: [DONE]\n\n"
USAGE = event(usage={"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13})
ROLE = event({"role": "assistant", "content": ""})
FINISH = event({}, finish_reason="stop")


@dataclass
class LanePlan:
    label: str
    events: list[bytes] = field(default_factory=list)
    status: int = 200
    error: dict[str, Any] | None = None
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    # Optional gate between the first and second upstream chunk, so a test can
    # observe the race while the winning stream is still being delivered.
    hold: asyncio.Event | None = None
    cancelled: asyncio.Event = field(default_factory=asyncio.Event)
    read_index: int = 0
    crash: BaseException | None = None
    prefix_complete: asyncio.Event = field(default_factory=asyncio.Event)
    finished: asyncio.Event = field(default_factory=asyncio.Event)
    context: FakeContext | None = None


class FakeUpstream:
    def __init__(self, plan: LanePlan) -> None:
        self.plan = plan
        self.status_code = plan.status
        self.headers: dict[str, str] = {}

    async def aiter_bytes(self):
        if self.plan.context is not None and self.plan.context.read_started:
            raise httpx.StreamConsumed()
        if self.plan.context is not None:
            self.plan.context.read_started = True
        if self.plan.crash is not None:
            raise self.plan.crash
        if self.status_code >= 400:
            return
        while self.plan.read_index < len(self.plan.events):
            raw = self.plan.events[self.plan.read_index]
            if self.plan.hold is not None and self.plan.read_index > 0:
                try:
                    await self.plan.hold.wait()
                except asyncio.CancelledError:
                    self.plan.cancelled.set()
                    raise
            if not self.plan.release.is_set():
                try:
                    await self.plan.release.wait()
                except asyncio.CancelledError:
                    self.plan.cancelled.set()
                    raise
            self.plan.read_index += 1
            yield raw
        if not self.plan.release.is_set():
            try:
                await self.plan.release.wait()
            except asyncio.CancelledError:
                self.plan.cancelled.set()
                raise
        self.plan.finished.set()

    async def aread(self) -> bytes:
        return json.dumps(self.plan.error or {"error": {"message": self.plan.label}}).encode()


class FakeContext:
    close_error: Exception | None = None

    def __init__(self, plan: LanePlan) -> None:
        self.plan = plan
        self.closed = 0
        self.read_started = False
        self.upstream = FakeUpstream(plan)

    async def __aenter__(self) -> FakeUpstream:
        self.plan.entered.set()
        return self.upstream

    async def __aexit__(self, *exc: Any) -> bool:
        self.closed += 1
        if self.close_error is not None:
            raise self.close_error
        return False


class LaneTransport:
    """Independent upstream requests with byte gates and observable cancellation."""

    def __init__(self, *, close_error: Exception | None = None) -> None:
        self.plans: list[LanePlan] = []
        self.calls: list[tuple[str, dict[str, Any], LanePlan]] = []
        self.headers: list[dict[str, Any] | None] = []
        self.health: dict[str, bool] = {}
        self.close_error = close_error

    def add(self, plan: LanePlan) -> LanePlan:
        self.plans.append(plan)
        return plan

    def stream(self, method: str, url: str, json: dict[str, Any], **kwargs: Any):
        plan = self.plans[len(self.calls)]
        self.calls.append((url, json, plan))
        self.headers.append(kwargs.get("headers"))
        context = FakeContext(plan)
        if len(self.calls) == 1 and self.close_error is not None:
            context.close_error = self.close_error
        plan.context = context
        return context

    async def get(self, url: str, **kwargs: Any):
        ok = self.health.get(url, True)
        return httpx.Response(
            200 if ok else 503,
            json={"ok": ok, "queue": {"max_concurrency": 2}},
        )

    def payload(self, label: str) -> bytes:
        return b"".join(self.plan(label).events)

    def plan(self, label: str) -> LanePlan:
        return next(plan for _, _, plan in self.calls if plan.label == label)

    def contexts(self) -> list[FakeContext]:
        return [plan.context for plan in self.plans if plan.context is not None]


class RaceApp:
    def __init__(self, backend: RouterBackend, transport: LaneTransport, client: httpx.AsyncClient) -> None:
        self.backend = backend
        self.transport = transport
        self.client = client

    async def close(self) -> None:
        await self.client.aclose()
        await self.backend.close()

    async def enable(
        self, lanes: int = 2, enabled: bool = True,
        admission: str | None = None, scope: str | None = None,
    ):
        payload = {
            "action": "set_model", "model": KIMI, "enabled": enabled, "lanes": lanes,
        }
        if admission is not None:
            payload["admission"] = admission
        if scope is not None:
            payload["scope"] = scope
        return await self.client.post(SETTINGS, json=payload)

    async def request(
        self, *, model: str = KIMI, stream: bool = True, marker: str = "one",
        canary: str | None = None,
    ):
        return await self.client.post(
            CHAT,
            headers={"x-nim-race-canary": canary} if canary is not None else None,
            json={
                "model": model,
                "messages": [{"role": "user", "content": marker}],
                "stream": stream,
            },
        )

    def stream_request(
        self, *, model: str = KIMI, marker: str = "one", canary: str | None = None,
    ):
        return self.client.stream(
            "POST", CHAT,
            headers={"x-nim-race-canary": canary} if canary is not None else None,
            json={
                "model": model,
                "messages": [{"role": "user", "content": marker}],
                "stream": True,
            },
        )

    async def metrics(self) -> dict[str, Any]:
        return (await self.client.get("/metrics")).json()


async def eventually(check, *, timeout: float = 1.0) -> None:
    async with asyncio.timeout(timeout):
        while not check():
            await asyncio.sleep(0)


async def make_race_app(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    transport: LaneTransport,
    *,
    nodes: int = 2,
    healthy: int | None = None,
) -> RaceApp:
    transport.health = {
        f"http://127.0.0.1:{8000 + index}/health": index < (
            nodes if healthy is None else healthy
        )
        for index in range(nodes)
    }
    root = tmp_path / "instances"
    for index, name in enumerate(NAMES[:nodes]):
        directory = root / name
        directory.mkdir(parents=True)
        node_id = name.removeprefix("kimi-k3.1-pro-")
        (directory / "env").write_text(
            f"NIM_INSTANCE={name}\nNIM_PORT={8000 + index}\nNIM_NODE_LABEL={node_id}\n"
        )
    cfg = Config(
        backend="router",
        router_instances_dir=str(root),
        router_api_keys_file=str(tmp_path / "missing-keys.env"),
        playground_race_settings_file=str(tmp_path / "race-settings.json"),
        router_queue_timeout_s=1.0,
    )
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: transport)
    backend = RouterBackend(cfg)
    healthy = nodes if healthy is None else healthy
    backend._health_cache = {
        name: (index < healthy, time.monotonic())
        for index, name in enumerate(backend.instances)
    }
    backend._instance_states = {
        name: {"queue": {"max_concurrency": 2}}
        for name in backend.instances
    }
    app = create_app(cfg, backend=backend)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    return RaceApp(backend, transport, client)


@pytest.mark.asyncio
async def test_settings_defaults_set_get_persist_and_reload(tmp_path, monkeypatch) -> None:
    app = await make_race_app(tmp_path, monkeypatch, LaneTransport())
    try:
        initial = (await app.client.get(SETTINGS)).json()
        assert initial["version"] == 1
        assert initial["persistent"] is True
        assert initial["models"][KIMI] == {
            "enabled": False, "lanes": 2, "admission": "degraded", "scope": "canary",
        }
        assert all(not item["enabled"] for item in initial["models"].values())
        saves = 0
        original_save = app.backend.playground_race_settings.save
        def counted_save() -> None:
            nonlocal saves
            saves += 1
            original_save()
        monkeypatch.setattr(app.backend.playground_race_settings, "save", counted_save)
        response = await app.enable(lanes=3, admission="strict")
        assert response.status_code == 200
        assert saves == 1
        assert response.headers["cache-control"] == "no-store"
        assert response.json()["models"][KIMI] == {
            "enabled": True, "lanes": 3, "admission": "strict", "scope": "canary",
        }
        assert (await app.client.get(SETTINGS)).json() == response.json()
        path = tmp_path / "race-settings.json"
        assert path.stat().st_mode & 0o777 == 0o600
        saved = json.loads(path.read_text())
        assert saved["version"] == 1
        assert saved["models"][KIMI] == {
            "enabled": True, "lanes": 3, "admission": "strict", "scope": "canary",
        }
        restarted = RouterBackend(app.backend.cfg)
        try:
            assert restarted.playground_race_settings.admission_for(KIMI) == (3, "strict", "canary")
            assert restarted.playground_race_settings_snapshot()["models"][KIMI] == {
                "enabled": True, "lanes": 3, "admission": "strict", "scope": "canary",
            }
        finally:
            await restarted.close()
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_legacy_persisted_enabled_model_loads_as_canary(tmp_path, monkeypatch) -> None:
    path = tmp_path / "race-settings.json"
    path.write_text(json.dumps({
        "version": 1,
        "models": {KIMI: {"enabled": True, "lanes": 3, "admission": "strict"}},
    }))
    app = await make_race_app(tmp_path, monkeypatch, LaneTransport(), nodes=3)
    try:
        assert (await app.client.get(SETTINGS)).json()["models"][KIMI] == {
            "enabled": True, "lanes": 3, "admission": "strict", "scope": "canary",
        }
        assert json.loads(path.read_text())["models"][KIMI] == {
            "enabled": True, "lanes": 3, "admission": "strict",
        }
    finally:
        await app.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("changes, status", [
    ({"lanes": True}, 400),
    ({"lanes": False}, 400),
    ({"lanes": 1}, 400),
    ({"lanes": 6}, 400),
    ({"lanes": 2.0}, 400),
    ({"enabled": 1}, 400),
    ({"scope": "everyone"}, 400),
    ({"scope": 1}, 400),
    ({"model": f"{KIMI}@ph01"}, 404),
    ({"model": "moonshotai/kimi-k3.1-pro"}, 404),
    ({"model": "not/a-model"}, 404),
])
async def test_settings_reject_invalid_lanes_bools_and_model(
    tmp_path, monkeypatch, changes: dict[str, Any], status: int,
) -> None:
    app = await make_race_app(tmp_path, monkeypatch, LaneTransport())
    try:
        await app.enable()
        before = (await app.client.get(SETTINGS)).json()
        payload = {"action": "set_model", "model": KIMI, "enabled": False, "lanes": 4}
        payload.update(changes)
        response = await app.client.post(SETTINGS, json=payload)
        assert response.status_code == status
        assert (await app.client.get(SETTINGS)).json() == before
        assert app.backend.playground_race_settings.admission_for(KIMI) == (2, "degraded", "canary")
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_settings_failed_disk_update_rolls_back_memory_and_http(tmp_path, monkeypatch) -> None:
    app = await make_race_app(tmp_path, monkeypatch, LaneTransport())
    try:
        await app.enable(lanes=2)
        path = tmp_path / "race-settings.json"
        before_file = path.read_bytes()
        before = app.backend.playground_race_settings.state_snapshot()
        monkeypatch.setattr(
            app.backend.playground_race_settings,
            "save", lambda: (_ for _ in ()).throw(OSError("disk full")),
        )
        response = await app.enable(lanes=5)
        assert response.status_code == 500
        assert response.json()["error"]["code"] == "settings_persistence_failed"
        assert app.backend.playground_race_settings.state_snapshot() == before
        assert app.backend.playground_race_settings.admission_for(KIMI) == (2, "degraded", "canary")
        assert path.read_bytes() == before_file
        assert (await app.client.get(SETTINGS)).json()["models"][KIMI] == {
            "enabled": True, "lanes": 2, "admission": "degraded", "scope": "canary",
        }
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_guard_disable_action_is_removed_and_settings_unchanged(
    tmp_path, monkeypatch,
) -> None:
    app = await make_race_app(tmp_path, monkeypatch, LaneTransport())
    try:
        await app.enable(lanes=4, admission="strict")
        before = (await app.client.get(SETTINGS)).json()
        response = await app.client.post(SETTINGS, json={
            "action": "guard_disable", "model": KIMI,
            "reason": " queue_timeouts:2 ",
        })
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "action_removed"
        assert (await app.client.get(SETTINGS)).json() == before
        assert app.backend.playground_race_settings.admission_for(KIMI) == (
            4, "strict", "canary",
        )
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_legacy_guard_fields_are_ignored_and_cleared_by_manual_control(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "race-settings.json"
    path.write_text(json.dumps({
        "version": 1,
        "models": {
            KIMI: {
                "enabled": False, "lanes": 3,
                "admission": "degraded", "scope": "all",
                "disabled_by_guard": True,
                "guard_disabled_reason": "error_rate",
                "guard_disabled_at": 1797064974.905681,
            },
        },
    }))
    app = await make_race_app(tmp_path, monkeypatch, LaneTransport(), nodes=3)
    try:
        snapshot = (await app.client.get(SETTINGS)).json()
        assert snapshot["models"][KIMI] == {
            "enabled": False, "lanes": 3,
            "admission": "degraded", "scope": "all",
        }
        # The legacy guard marker must not block a human enable.
        response = await app.enable(lanes=3, scope="all")
        assert response.status_code == 200
        assert response.json()["models"][KIMI] == {
            "enabled": True, "lanes": 3,
            "admission": "degraded", "scope": "all",
        }
        saved = json.loads(path.read_text())
        assert saved["models"][KIMI] == {
            "enabled": True, "lanes": 3,
            "admission": "degraded", "scope": "all",
        }
        restarted = RouterBackend(app.backend.cfg)
        try:
            assert restarted.playground_race_settings_snapshot()["models"][KIMI] == {
                "enabled": True, "lanes": 3,
                "admission": "degraded", "scope": "all",
            }
        finally:
            await restarted.close()
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_manual_disable_preserves_lanes_and_enable_reuses_them(
    tmp_path, monkeypatch,
) -> None:
    app = await make_race_app(tmp_path, monkeypatch, LaneTransport())
    try:
        await app.enable(lanes=5, admission="strict", scope="all")
        disabled = await app.enable(enabled=False, lanes=5, admission="strict", scope="all")
        assert disabled.status_code == 200
        assert disabled.json()["models"][KIMI] == {
            "enabled": False, "lanes": 5,
            "admission": "strict", "scope": "all",
        }
        assert app.backend.playground_race_settings.admission_for(KIMI) == (
            1, "strict", "all",
        )
        enabled = await app.enable(lanes=5, admission="strict", scope="all")
        assert enabled.status_code == 200
        assert enabled.json()["models"][KIMI] == {
            "enabled": True, "lanes": 5,
            "admission": "strict", "scope": "all",
        }
        assert app.backend.playground_race_settings.admission_for(KIMI) == (
            5, "strict", "all",
        )
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_enabled_without_canary_header_remains_single_lane(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    plan = transport.add(LanePlan("ordinary", [content("ordinary"), USAGE, DONE]))
    plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(stream=False)
        assert response.status_code == 200
        assert response.json()["choices"][0]["message"]["content"] == "ordinary"
        assert len(transport.calls) == 1
        assert (await app.metrics())["routing"]["playground_race"] == {
            "requests_total": 0,
            "attempts_total": 0,
            "winner_selected_total": 0,
            "losers_cancelled_total": 0,
            "all_failed_total": 0,
            "client_cancelled_total": 0,
            "winner_ttft_ms_total": 0.0,
            "winner_ttft_samples_total": 0,
            "models": {},
        }
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_enabled_canary_header_races_n_lanes(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    loser = transport.add(LanePlan("loser", [content("loser")]))
    winner = transport.add(LanePlan("winner", [content("winner"), USAGE, DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(stream=False, canary="1")
        assert response.status_code == 200
        assert response.json()["choices"][0]["message"]["content"] == "winner"
        assert len(transport.calls) == 2
        race = (await app.metrics())["routing"]["playground_race"]
        assert race["requests_total"] == 1
        assert race["attempts_total"] == 2
        model_metrics = race["models"][KIMI]
        assert model_metrics["requests_total"] == 1
        assert model_metrics["attempts_total"] == 2
        assert model_metrics["accepted_total"] == 1
        assert model_metrics["completed_total"] == 1
        assert model_metrics["errors_total"] == 0
        assert model_metrics["active_races"] == 0
        assert model_metrics["active_lanes"] == 0
        assert model_metrics["cleanup_failures_total"] == 0
        assert loser.cancelled.is_set()
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_race_telemetry_covers_stream_delivery_and_client_cancel(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("loser", [content("loser")]))
    winner = transport.add(LanePlan("winner", [content("winner"), DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        task = asyncio.create_task(app.request(canary="1"))
        await eventually(lambda: len(transport.calls) == 2)
        metrics = (await app.metrics())["routing"]["playground_race"]["models"][KIMI]
        assert metrics["active_races"] == 1
        assert metrics["active_lanes"] == 2
        assert metrics["accepted_total"] == 1
        assert metrics["completed_total"] == 0
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await eventually(lambda: (
            app.backend.playground_race_metrics()["models"][KIMI]["active_races"] == 0
        ))
        metrics = app.backend.playground_race_metrics()["models"][KIMI]
        assert metrics["active_lanes"] == 0
        assert metrics["completed_total"] == 1
        assert metrics["errors_total"] == 1
        assert metrics["error_counts"]["client_cancelled"] == 1
        assert metrics["client_cancelled_total"] == 1
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_disabled_and_pinned_requests_remain_single_lane(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    for label in ("disabled", "pinned"):
        plan = transport.add(LanePlan(label, [content(label), DONE]))
        plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        disabled = await app.request(stream=False, canary="1")
        assert disabled.status_code == 200
        assert disabled.json()["choices"][0]["message"]["content"] == "disabled"
        assert len(transport.calls) == 1
        await app.enable(lanes=3)
        pinned = await app.request(model=f"{KIMI}@ph01", stream=False, canary="1")
        assert pinned.status_code == 200
        assert pinned.json()["model"] == f"{KIMI}@ph01"
        assert pinned.json()["choices"][0]["message"]["content"] == "pinned"
        assert len(transport.calls) == 2
        metrics = (await app.metrics())["routing"]
        assert metrics["playground_race"]["requests_total"] == 0
        assert metrics["routes_total"] == 1
    finally:
        await app.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("selector", [None, "true", "01", "1 "])
async def test_only_exact_canary_selector_races(tmp_path, monkeypatch, selector) -> None:
    transport = LaneTransport()
    plan = transport.add(LanePlan("ordinary", [content("ordinary"), DONE]))
    plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(stream=False, canary=selector)
        assert response.status_code == 200
        assert len(transport.calls) == 1
        assert (await app.metrics())["routing"]["playground_race"]["attempts_total"] == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_explicit_all_scope_retains_automatic_race_behavior(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("loser", [content("loser")]))
    winner = transport.add(LanePlan("winner", [content("winner"), DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable(scope="all")
        response = await app.request(stream=False)
        assert response.status_code == 200
        assert len(transport.calls) == 2
        assert (await app.metrics())["routing"]["playground_race"]["attempts_total"] == 2
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_non_loopback_host_rejects_enabled_canary(tmp_path, monkeypatch) -> None:
    path = tmp_path / "race-settings.json"
    path.write_text(json.dumps({
        "version": 1,
        "models": {KIMI: {"enabled": True, "lanes": 2}},
    }))
    cfg = Config(
        backend="router", host="0.0.0.0",
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "missing-keys.env"),
        playground_race_settings_file=str(path),
    )
    with pytest.raises(RuntimeError, match="loopback"):
        RouterBackend(cfg)


@pytest.mark.asyncio
async def test_non_loopback_host_rejects_new_canary_enable(tmp_path, monkeypatch) -> None:
    app = await make_race_app(tmp_path, monkeypatch, LaneTransport())
    app.backend.cfg.host = "::"
    try:
        response = await app.enable()
        assert response.status_code == 400
        assert "loopback" in response.json()["error"]["message"]
        assert (await app.client.get(SETTINGS)).json()["models"][KIMI]["enabled"] is False
        assert not (tmp_path / "race-settings.json").exists()
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_monitor_probe_bypasses_enabled_canary(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    plan = transport.add(LanePlan("probe", [content("probe"), DONE]))
    plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.backend.proxy_chat({
            "model": KIMI, "messages": [{"role": "user", "content": "probe"}],
            "stream": False,
        }, started=time.perf_counter(), race_canary=None)
        assert response.status_code == 200
        assert len(transport.calls) == 1
        assert (await app.metrics())["routing"]["playground_race"]["attempts_total"] == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_strict_race_requires_n_healthy_nodes_even_when_node_capacity_is_free(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    app = await make_race_app(tmp_path, monkeypatch, transport, healthy=1)
    try:
        await app.enable(admission="strict")
        response = await app.request(canary="1")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "race_nodes_unavailable"
        assert transport.calls == []
        assert all(value == 0 for value in app.backend._inflight.values())
        assert (await app.metrics())["routing"]["affinity_entries"] == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_degraded_race_admits_one_healthy_lane_for_configured_two(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    winner = transport.add(LanePlan("degraded-one", [content("degraded-one"), USAGE, DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport, healthy=1)
    try:
        await app.enable(lanes=2)
        response = await app.request(stream=False, canary="1")
        assert response.status_code == 200
        assert response.json()["choices"][0]["message"]["content"] == "degraded-one"
        assert len(transport.calls) == 1
        race = app.backend.routing_metrics()["playground_race"]
        assert race["attempts_total"] == 1
        assert race["winner_selected_total"] == 1
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_degraded_race_admits_two_of_three_healthy_nodes(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("degraded-loser", [content("degraded-loser")]))
    winner = transport.add(LanePlan("degraded-two", [content("degraded-two"), DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport, nodes=3, healthy=2)
    try:
        unhealthy = NAMES[2]
        app.backend._health_cache.pop(unhealthy, None)
        app.backend._instance_states.pop(unhealthy, None)
        await app.enable(lanes=3)
        response = await app.request(canary="1")
        assert response.status_code == 200
        assert response.content == content("degraded-two") + DONE
        assert len(transport.calls) == 2
        race = app.backend.routing_metrics()["playground_race"]
        assert race["attempts_total"] == 2
        assert race["winner_selected_total"] == 1
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_degraded_race_without_healthy_nodes_returns_normal_health_error(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    app = await make_race_app(tmp_path, monkeypatch, transport, healthy=0)
    try:
        await app.enable(lanes=3)
        response = await app.request(canary="1")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "no_healthy_instances"
        assert transport.calls == []
        assert all(value == 0 for value in app.backend._inflight.values())
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_degraded_race_uses_the_distinct_lanes_available(
    tmp_path, monkeypatch,
) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("slow", [content("slow")]))
    winner = transport.add(LanePlan("winner", [content("winner"), DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport, nodes=3)
    try:
        await app.enable(lanes=3)
        # Only two distinct nodes have a free slot: degraded admission races
        # exactly those two instead of stacking a third lane on a wrapper or
        # queueing for the configured N.
        app.backend._inflight[NAMES[2]] = 2
        response = await app.request(marker="distinct", canary="1")
        assert response.status_code == 200
        assert b"winner" in response.content
        targets = [url for url, _, _ in transport.calls]
        assert len(targets) == 2
        assert len(set(targets)) == 2
        race = app.backend.routing_metrics()["playground_race"]
        assert race["attempts_total"] == 2
        assert app.backend._queued_now == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_strict_race_waits_for_all_n_distinct_nodes(
    tmp_path, monkeypatch,
) -> None:
    transport = LaneTransport()
    for index in range(3):
        plan = transport.add(LanePlan(f"lane-{index}", [content(f"lane-{index}")]))
        if index == 0:
            plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport, nodes=3)
    try:
        await app.enable(lanes=3, admission="strict")
        app.backend._inflight[NAMES[2]] = 2
        task = asyncio.create_task(app.request(marker="strict", canary="1"))
        await eventually(lambda: app.backend._queued_now == 1)
        assert not task.done()
        assert transport.calls == []
        app.backend._release(NAMES[2])
        response = await asyncio.wait_for(task, 1)
        assert response.status_code == 200
        targets = [url for url, _, _ in transport.calls]
        assert len(targets) == 3
        assert len(set(targets)) == 3
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await app.close()


@pytest.mark.asyncio
async def test_race_places_each_lane_on_a_distinct_node(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    for index in range(3):
        plan = transport.add(LanePlan(f"lane-{index}", [content(f"lane-{index}")]))
        if index == 0:
            plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport, nodes=10)
    try:
        await app.enable(lanes=3)
        # One active keeper and nine frozen healthy wrappers: the race uses the
        # active node first and then distinct frozen nodes instead of stacking.
        for name in app.backend.instances:
            app.backend._instance_states[name] = {
                "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
                "idle_freezer": {
                    "state": "active" if name == NAMES[0] else "frozen",
                },
            }
        response = await app.request(canary="1")
        assert response.status_code == 200
        targets = [url for url, _, _ in transport.calls]
        assert len(targets) == 3
        assert len(set(targets)) == 3
        assert "http://127.0.0.1:8000/v1/chat/completions" in targets
        await eventually(
            lambda: sum(app.backend._inflight.values()) == 0
        )
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_streaming_winner_releases_losing_lanes_before_delivery_ends(
    tmp_path, monkeypatch,
) -> None:
    transport = LaneTransport()
    loser = transport.add(LanePlan("loser", [content("loser")]))
    winner = transport.add(
        LanePlan("winner", [content("winner"), content("tail"), DONE])
    )
    winner.release.set()
    winner.hold = asyncio.Event()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        body = {
            "model": KIMI,
            "messages": [{"role": "user", "content": "streaming"}],
            "stream": True,
        }
        selected = await app.backend._select_race_lanes(
            body, 2, admission="degraded",
        )
        response = await race_playground(
            app.backend, body, selected, started=None,
        )
        assert isinstance(response, StreamingResponse)
        iterator = response.body_iterator
        first = await anext(iterator)
        assert b"winner" in first
        # The losing lane is closed at winner selection, not when the winning
        # stream ends: its HTTP context and router slot are gone while the
        # winner is still being delivered.
        await eventually(lambda: transport.contexts()[0].closed == 1)
        assert loser.cancelled.is_set()
        assert transport.contexts()[1].closed == 0
        assert sum(app.backend._inflight.values()) == 1
        winner.hold.set()
        rest = b"".join([chunk async for chunk in iterator])
        assert b"tail" in rest and rest.endswith(DONE)
        assert b"loser" not in first + rest
        await eventually(lambda: transport.contexts()[1].closed == 1)
        assert sum(app.backend._inflight.values()) == 0
        metrics = app.backend.playground_race_metrics()
        assert metrics["losers_cancelled_total"] == 1
        assert metrics["models"][KIMI]["active_lanes"] == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_race_avoids_a_wrapper_that_reports_itself_full(
    tmp_path, monkeypatch,
) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("loser", [content("loser")]))
    winner = transport.add(LanePlan("winner", [content("winner"), DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport, nodes=3)
    try:
        await app.enable(lanes=2)
        app.backend._instance_states[NAMES[0]] = {
            "queue": {"max_concurrency": 2, "in_use": 2, "queued": 0},
        }
        response = await app.request(canary="1")
        assert response.status_code == 200
        targets = [url for url, _, _ in transport.calls]
        assert len(targets) == 2
        assert set(targets) == {
            "http://127.0.0.1:8001/v1/chat/completions",
            "http://127.0.0.1:8002/v1/chat/completions",
        }
        assert app.backend._queued_now == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_atomic_race_admission_queues_until_all_n_slots_are_free(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan(NAMES[0]))
    transport.add(LanePlan(NAMES[1]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable(lanes=2, admission="strict")
        app.backend._inflight["kimi-k3.1-pro-ph01"] = 2
        app.backend._inflight["kimi-k3.1-pro-vietnam01"] = 2
        task = asyncio.create_task(app.request(marker="atomic", canary="1"))
        await eventually(lambda: app.backend._queued_now == 1)
        assert not task.done()
        assert transport.calls == []
        # Strict admission keeps the all-or-nothing two-lane contract: one
        # freed slot must not start a partial race.
        app.backend._release("kimi-k3.1-pro-ph01")
        await asyncio.sleep(0.02)
        assert not task.done()
        assert transport.calls == []
        app.backend._release("kimi-k3.1-pro-ph01")
        app.backend._release("kimi-k3.1-pro-vietnam01")
        app.backend._release("kimi-k3.1-pro-vietnam01")
        await eventually(lambda: len(transport.calls) == 2)
        assert len(transport.calls) == 2
        assert sum(app.backend._inflight.values()) == 2
        for plan in transport.plans:
            plan.events.extend([content(plan.label), DONE])
            plan.release.set()
        response = await asyncio.wait_for(task, 1)
        assert response.status_code == 200
        await eventually(lambda: sum(app.backend._inflight.values()) == 0)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await app.close()


@pytest.mark.asyncio
async def test_degraded_race_uses_one_lane_when_only_one_is_free(
    tmp_path, monkeypatch,
) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("only", [content("only"), DONE]))
    app = await make_race_app(tmp_path, monkeypatch, transport, nodes=3, healthy=2)
    try:
        app.backend._health_cache = {
            name: (name != NAMES[2], time.monotonic())
            for name in app.backend.instances
        }
        app.backend._instance_states.pop(NAMES[2], None)
        await app.enable(lanes=3)
        app.backend._inflight[NAMES[0]] = 2
        app.backend._inflight[NAMES[1]] = 2
        task = asyncio.create_task(app.request(marker="degraded", canary="1"))
        await eventually(lambda: app.backend._queued_now == 1)
        assert not task.done()
        assert transport.calls == []
        # One freed slot is a usable distinct lane: degraded races k=1 rather
        # than waiting for all three configured lanes.
        app.backend._release(NAMES[0])
        await eventually(lambda: len(transport.calls) == 1)
        assert app.backend._queued_now == 0
        assert app.backend._inflight[NAMES[0]] == 2
        transport.plans[0].release.set()
        response = await asyncio.wait_for(task, 1)
        assert response.status_code == 200
        assert response.content == content("only") + DONE
        race = app.backend.routing_metrics()["playground_race"]
        assert race["attempts_total"] == 1
        await eventually(lambda: app.backend._inflight[NAMES[0]] == 1)
        assert app.backend._inflight[NAMES[1]] == 2
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await app.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("token_delta", [
    {"role": "assistant", "content": "winner"},
    {"reasoning_content": "winner"},
    {"reasoning": "winner"},
    {"tool_calls": [{"index": 0, "id": "call-1", "type": "function", "function": {"name": "lookup", "arguments": ""}}]},
])
async def test_first_token_type_wins_and_loser_bytes_never_mix(tmp_path, monkeypatch, token_delta) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("loser", [content("LOSER"), DONE]))
    winner = transport.add(LanePlan("winner", [event(token_delta), content("-tail"), DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        async with app.stream_request(canary="1") as response:
            raw = await response.aread()
        assert response.status_code == 200
        assert raw.startswith(event(token_delta))
        assert raw.endswith(DONE)
        assert raw == event(token_delta) + content("-tail") + DONE
        assert b"LOSER" not in raw
        await eventually(lambda: all(context.closed == 1 for context in transport.contexts()))
        assert app.backend.routing_metrics()["playground_race"]["losers_cancelled_total"] == 1
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_batched_completions_use_token_detection_time_not_lane_index(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    slow = transport.add(LanePlan("slow-index-zero", [content("slow")]))
    fast = transport.add(LanePlan("fast-index-one", [content("fast"), DONE]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        task = asyncio.create_task(app.request(canary="1"))
        await eventually(lambda: len(transport.calls) == 2)
        fast.release.set()
        await eventually(lambda: fast.read_index == 1)
        slow.release.set()
        response = await asyncio.wait_for(task, 1)
        assert response.status_code == 200
        assert response.content == content("fast") + DONE
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_role_usage_heartbeat_finish_and_done_do_not_win(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    non_tokens = [ROLE, USAGE, b": heartbeat\n\n", FINISH, DONE]
    first = transport.add(LanePlan("non-token", non_tokens))
    first.release.set()
    winner = transport.add(LanePlan("real-token", [content("real"), DONE]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        task = asyncio.create_task(app.request(canary="1"))
        await eventually(lambda: first.finished.is_set())
        assert not task.done()
        winner.release.set()
        response = await asyncio.wait_for(task, 1)
        assert b"data: " + json.dumps({"id": "chatcmpl-race", "choices": []}, separators=(",", ":")).encode() not in response.content
        assert b"real" in response.content
        assert b"heartbeat" not in response.content
        assert response.content == winner.events[0] + winner.events[1]
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_split_sse_and_utf8_prefix_is_retained_byte_for_byte(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    whole = content("héllo")
    cuts = [1, 6, 17, whole.index("é".encode()) + 1, len(whole) - 2]
    chunks: list[bytes] = []
    start = 0
    for cut in cuts:
        chunks.append(whole[start:cut])
        start = cut
    chunks.append(whole[start:])
    winner = transport.add(LanePlan("split", chunks + [DONE]))
    transport.add(LanePlan("loser", [content("loser")]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 200
        assert response.content == b"".join(chunks) + DONE
        assert response.content.startswith(whole)
        assert "héllo" in response.text
        assert b"loser" not in response.content
        assert app.transport.contexts()[0].closed == 1
        assert app.transport.contexts()[1].closed == 1
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_downstream_cancellation_closes_every_lane_and_releases_slots(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("slow", [content("slow"), DONE]))
    winner = transport.add(LanePlan("winner", [content("winner"), content("tail"), DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        async with app.stream_request(canary="1") as response:
            iterator = response.aiter_raw()
            await anext(iterator)
            await response.aclose()
        await eventually(lambda: all(context.closed == 1 for context in transport.contexts()))
        assert sum(app.backend._inflight.values()) == 0
        assert app.backend.routing_metrics()["playground_race"]["losers_cancelled_total"] == 1
        metrics = await app.metrics()
        assert metrics["active_streams"] == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_genuine_lane_failure_lets_sibling_win_without_double_usage(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("bad", status=500, error={"error": {"message": "lane failed", "code": "bad_lane"}}))
    winner = transport.add(LanePlan("winner", [content("winner"), USAGE, DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(stream=False, canary="1")
        assert response.status_code == 200
        assert response.json()["choices"][0]["message"]["content"] == "winner"
        routing = (await app.metrics())["routing"]
        race = routing["playground_race"]
        assert race["requests_total"] == 1
        assert race["attempts_total"] == 2
        assert race["winner_selected_total"] == 1
        assert race["models"][KIMI]["nodes"]["kimi-k3.1-pro-ph01"]["headers_errors_total"] == 1
        assert routing["prompt_tokens_total"] == 11
        assert routing["completion_tokens_total"] == 2
        assert (await app.metrics())["requests_total"] == 1
    finally:
        await app.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal", [
    event(error={"message": "terminal broken", "code": "broken_lane"}) + USAGE + DONE,
    b"data: {not-json}\n\n" + DONE,
], ids=["sse-error", "malformed-sse"])
async def test_complete_no_token_failure_is_not_a_cancelled_loser(
    tmp_path, monkeypatch, terminal,
) -> None:
    transport = LaneTransport()
    failed = transport.add(LanePlan("failed", [terminal]))
    winner = transport.add(LanePlan("winner", [content("winner"), USAGE, DONE]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        task = asyncio.create_task(app.request(canary="1"))
        await eventually(lambda: len(transport.calls) == 2)
        failed.release.set()
        await eventually(failed.finished.is_set)
        assert not task.done()
        winner.release.set()
        response = await asyncio.wait_for(task, 1)
        assert response.status_code == 200
        assert response.content == content("winner") + USAGE + DONE
        assert b"broken" not in response.content
        race = app.backend.routing_metrics()["playground_race"]
        assert race["losers_cancelled_total"] == 0
        assert race["models"][KIMI]["nodes"][NAMES[0]]["cancelled_total"] == 0
        failure = app.backend._failure_state[NAMES[0]]
        assert failure["consecutive"] == 1
        assert "broken" in failure["detail"] or "malformed complete SSE JSON" in failure["detail"]
        assert app.backend._routes_total == 1
        routing = (await app.metrics())["routing"]
        assert routing["prompt_tokens_total"] == 11
        assert routing["completion_tokens_total"] == 2
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_all_fail_prefers_capacity_over_last_real_error(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("bad", status=500, error={"error": {"message": "last real error", "code": "bad_lane"}}))
    transport.add(LanePlan("capacity", status=503, error={"error": {"message": "upstream HTTP 529: capacity", "code": "upstream_capacity"}}))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "upstream_capacity"
        race = app.backend.routing_metrics()["playground_race"]
        assert race["all_failed_total"] == 1
        metrics = race["models"][KIMI]
        assert metrics["accepted_total"] == 1
        assert metrics["completed_total"] == 1
        assert metrics["errors_total"] == 1
        assert metrics["error_counts"] == {
            "internal_error": 0, "upstream_capacity": 1,
        }
        assert metrics["active_races"] == 0
        assert metrics["active_lanes"] == 0
        assert sum(app.backend._inflight.values()) == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_all_fail_returns_last_real_error_when_no_capacity(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("first", status=500, error={"error": {"message": "first", "code": "first_error"}}))
    transport.add(LanePlan("last", status=400, error={"error": {"message": "last", "code": "last_error"}}))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "last_error"
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_non_streaming_cancels_loser_before_winner_finishes(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    winner = transport.add(LanePlan("winner", [content("winner"), USAGE, DONE]))
    loser = transport.add(LanePlan("loser", [content("loser")]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(stream=False, canary="1")
        assert response.status_code == 200
        assert response.json()["choices"][0]["message"]["content"] == "winner"
        await eventually(loser.cancelled.is_set)
        assert loser.context is not None and loser.context.closed == 1
        assert sum(app.backend._inflight.values()) == 0
    finally:
        await app.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
async def test_complete_winner_survives_close_failure(tmp_path, monkeypatch, stream, caplog) -> None:
    transport = LaneTransport(close_error=RuntimeError("winner close failed"))
    transport.add(LanePlan("winner", [content("winner"), USAGE, DONE]))
    transport.add(LanePlan("loser", [content("loser")]))
    for plan in transport.plans:
        plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        with caplog.at_level("ERROR", logger="nim_openai.playground_race"):
            response = await app.request(stream=stream, canary="1")
        assert response.status_code == 200
        if stream:
            assert response.content == content("winner") + USAGE + DONE
        else:
            assert response.json()["choices"][0]["message"]["content"] == "winner"
        assert "winner close failed" in caplog.text
        metrics = app.backend.playground_race_metrics()["models"][KIMI]
        assert metrics["cleanup_failures_total"] == 1
        assert metrics["active_races"] == 0
        assert metrics["active_lanes"] == 0
        assert sum(app.backend._inflight.values()) == 0
    finally:
        await app.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("split", [len(USAGE) // 2, len(USAGE) - 1])
async def test_streaming_winner_records_usage_split_across_transport_chunks(tmp_path, monkeypatch, split) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("winner", [content("winner"), USAGE[:split], USAGE[split:], DONE]))
    transport.add(LanePlan("loser", [content("loser"), USAGE, DONE]))
    for plan in transport.plans:
        plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 200
        assert response.content == content("winner") + USAGE + DONE
        routing = (await app.metrics())["routing"]
        assert routing["prompt_tokens_total"] == 11
        assert routing["completion_tokens_total"] == 2
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_streaming_winner_records_multiline_sse_usage_and_error(tmp_path, monkeypatch) -> None:
    usage = b'data: {"usage":\ndata: {"prompt_tokens":11,"completion_tokens":2}}\n\n'
    failure = b'data: {"error":\ndata: {"message":"terminal broken"}}\n\n'
    transport = LaneTransport()
    transport.add(LanePlan("winner", [content("winner"), usage, failure, DONE]))
    transport.add(LanePlan("loser", [content("loser")]))
    for plan in transport.plans:
        plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 200
        assert response.content == content("winner") + usage + failure + DONE
        metrics = await app.metrics()
        assert metrics["routing"]["prompt_tokens_total"] == 11
        assert metrics["routing"]["completion_tokens_total"] == 2
        winner_name = app.backend._affinity[(KIMI, session_key({
            "model": KIMI, "messages": [{"role": "user", "content": "one"}],
        }))][0]
        assert "terminal broken" in app.backend._failure_state[winner_name]["detail"]
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_empty_completion_survives_sibling_failure(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    empty = transport.add(LanePlan("empty", [ROLE, USAGE, DONE]))
    empty.release.set()
    failed = transport.add(LanePlan("failed", [event({"error": {"message": "broken"}}), DONE]))
    failed.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 200
        assert response.content == b"".join(empty.events)
        assert sum(app.backend._inflight.values()) == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_lane_releases_capacity_when_transport_close_fails() -> None:
    class BrokenContext(FakeContext):
        async def __aexit__(self, *exc: Any) -> bool:
            raise RuntimeError("close failed")

    plan = LanePlan("broken")
    context = BrokenContext(plan)
    plan.context = context
    calls: list[str] = []
    backend = type("Backend", (), {"_release": lambda self, name: calls.append(name)})()
    lane = Lane(NAMES[0], {}, KIMI, backend, {}, 0)
    lane.cm = context
    with pytest.raises(RuntimeError, match="close failed"):
        await lane.close_http()
    assert lane.closed and not lane.reserved
    assert calls == [NAMES[0]]
    await lane.close_http()


@pytest.mark.asyncio
async def test_empty_stream_never_wins_while_sibling_can_supply_token(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    empty = transport.add(LanePlan("empty", [ROLE, USAGE, DONE]))
    empty.release.set()
    winner = transport.add(LanePlan("winner", [content("not-empty"), DONE]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        task = asyncio.create_task(app.request(canary="1"))
        await eventually(lambda: empty.finished.is_set())
        assert not task.done()
        winner.release.set()
        response = await asyncio.wait_for(task, 1)
        assert b"not-empty" in response.content
        assert b"prompt_tokens" not in response.content
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_all_empty_returns_first_completed_raw_stream(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    second = transport.add(LanePlan("second", [content(""), USAGE, DONE]))
    first = transport.add(LanePlan("first", [ROLE, event(usage={"prompt_tokens": 99}), DONE]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        task = asyncio.create_task(app.request(canary="1"))
        await eventually(lambda: len(transport.calls) == 2)
        second.release.set()
        await asyncio.sleep(0)
        first.release.set()
        response = await asyncio.wait_for(task, 1)
        assert response.status_code == 200
        assert response.content == b"".join(second.events)
        assert response.content != b"".join(first.events)
        race = app.backend.routing_metrics()["playground_race"]
        assert race["winner_selected_total"] == 1
        assert race["winner_ttft_samples_total"] == 0
        assert sum(app.backend._inflight.values()) == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_hot_config_applies_only_to_new_requests(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    old_loser = transport.add(LanePlan("old-loser", [content("old-loser")]))
    old_winner = transport.add(LanePlan("old-winner", [content("old-winner"), DONE]))
    old_winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport, nodes=3)
    try:
        await app.enable(lanes=2)
        old_task = asyncio.create_task(app.request(marker="old", canary="1"))
        await eventually(lambda: len(transport.calls) == 2)
        # Configuration is immutable for this in-flight two-lane request.
        await app.enable(lanes=3)
        for label in ("new-loser-1", "new-loser-2"):
            transport.add(LanePlan(label, [content(label)]))
        new_winner = transport.add(LanePlan("new-winner", [content("new-winner"), DONE]))
        new_winner.release.set()
        new_task = asyncio.create_task(app.request(marker="new", canary="1"))
        await eventually(lambda: len(transport.calls) == 5)
        old = await asyncio.wait_for(old_task, 1)
        new = await asyncio.wait_for(new_task, 1)
        assert b"old-winner" in old.content and b"old-loser" not in old.content
        assert b"new-winner" in new.content and b"new-loser" not in new.content
        assert len(transport.calls) == 5
        race = app.backend.routing_metrics()["playground_race"]
        assert race["requests_total"] == 2
        assert race["attempts_total"] == 5
    finally:
        old_loser.cancelled.set()
        await app.close()


@pytest.mark.asyncio
async def test_winner_only_affinity_normal_routes_and_isolated_race_metrics(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    loser = transport.add(LanePlan("loser", [content("loser"), USAGE, DONE]))
    winner = transport.add(LanePlan("winner", [content("winner"), USAGE, DONE]))
    winner.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(stream=False, canary="1")
        assert response.status_code == 200
        routing = (await app.metrics())["routing"]
        assert routing["routes_total"] == 1
        assert routing["affinity_entries"] == 1
        affinity = app.backend._affinity[(KIMI, session_key({
            "model": KIMI, "messages": [{"role": "user", "content": "one"}],
        }))]
        assert affinity[0] in NAMES[:2]
        wins = routing["playground_race"]["models"][KIMI]["nodes"]
        assert wins[affinity[0]]["wins_total"] == 1
        assert routing["prompt_tokens_total"] == 11
        assert routing["completion_tokens_total"] == 2
        assert routing["playground_race"]["attempts_total"] == 2
        assert routing["playground_race"]["winner_selected_total"] == 1
        await eventually(lambda: app.backend.routing_metrics()["playground_race"]["losers_cancelled_total"] == 1)
        assert loser.context is not None and loser.context.closed == 1
        assert sum(app.backend._inflight.values()) == 0
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_race_lanes_forward_the_router_request_id(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    winner = transport.add(LanePlan("winner", [content("winner"), USAGE, DONE]))
    winner.release.set()
    transport.add(LanePlan("loser", [content("loser")]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.backend.proxy_chat(
            {
                "model": KIMI,
                "messages": [{"role": "user", "content": "one"}],
                "stream": False,
            },
            race_canary=True,
            request_id="req-abcdef123456",
        )
        assert response.status_code == 200
        assert len(transport.headers) == len(transport.calls) == 2
        assert all(
            headers == {"x-request-id": "req-abcdef123456"}
            for headers in transport.headers
        )
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_unexpected_lane_fault_increments_internal_error(tmp_path, monkeypatch) -> None:
    transport = LaneTransport()
    transport.add(LanePlan("first", crash=RuntimeError("race bug")))
    transport.add(LanePlan("second", crash=RuntimeError("race bug")))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 502
        metrics = app.backend.playground_race_metrics()["models"][KIMI]
        assert metrics["error_counts"]["internal_error"] == 2
        assert metrics["completed_total"] == 1
        await eventually(lambda: sum(app.backend._inflight.values()) == 0)
    finally:
        await app.close()


@pytest.mark.asyncio
async def test_malformed_upstream_sse_is_not_internal_error(tmp_path, monkeypatch) -> None:
    malformed = b'data: {"choices":\n\n'
    transport = LaneTransport()
    for label in ("first", "second"):
        plan = transport.add(LanePlan(label, [malformed, DONE]))
        plan.release.set()
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 502
        metrics = app.backend.playground_race_metrics()["models"][KIMI]
        assert metrics["error_counts"].get("internal_error", 0) == 0
        assert metrics["error_counts"]["upstream_error"] == 1
    finally:
        await app.close()


def bad_usage(completion_tokens: Any) -> bytes:
    return event(usage={
        "prompt_tokens": 1,
        "completion_tokens": completion_tokens,
        "total_tokens": 2,
    })


BAD_COMPLETION_TOKENS = [
    pytest.param("bad", id="string"),
    pytest.param(float("inf"), id="non-finite"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("completion_tokens", BAD_COMPLETION_TOKENS)
async def test_streaming_malformed_usage_is_not_internal_error(
    tmp_path, monkeypatch, completion_tokens,
) -> None:
    usage = bad_usage(completion_tokens)
    transport = LaneTransport()
    winner = transport.add(LanePlan("winner", [content("winner"), usage, DONE]))
    winner.release.set()
    transport.add(LanePlan("loser", [content("loser")]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(canary="1")
        assert response.status_code == 200
        assert response.content == content("winner") + usage + DONE
        metrics = app.backend.playground_race_metrics()["models"][KIMI]
        assert metrics["error_counts"].get("internal_error", 0) == 0
        assert metrics["completed_total"] == 1
        routing = (await app.metrics())["routing"]
        assert routing["prompt_tokens_total"] == 1
        assert routing["completion_tokens_total"] == 0
    finally:
        await app.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("completion_tokens", BAD_COMPLETION_TOKENS)
async def test_non_stream_malformed_usage_is_not_internal_error(
    tmp_path, monkeypatch, completion_tokens,
) -> None:
    usage = bad_usage(completion_tokens)
    transport = LaneTransport()
    winner = transport.add(LanePlan("winner", [content("winner"), usage, DONE]))
    winner.release.set()
    transport.add(LanePlan("loser", [content("loser")]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        await app.enable()
        response = await app.request(stream=False, canary="1")
        assert response.status_code == 200
        assert response.json()["choices"][0]["message"]["content"] == "winner"
        if isinstance(completion_tokens, float):
            # JSON cannot serialize infinity (allow_nan=False); sanitized to 0.
            assert response.json()["usage"]["completion_tokens"] == 0
        metrics = app.backend.playground_race_metrics()["models"][KIMI]
        assert metrics["error_counts"].get("internal_error", 0) == 0
        assert metrics["completed_total"] == 1
        routing = (await app.metrics())["routing"]
        assert routing["prompt_tokens_total"] == 1
        assert routing["completion_tokens_total"] == 0
    finally:
        await app.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("race", [True, False])
async def test_proxy_done_closes_wrapper_as_success(tmp_path, monkeypatch, race):
    from nim_openai.model_proxy import ModelProxy

    transport = LaneTransport()
    winner = transport.add(LanePlan("winner", [content("winner"), DONE]))
    winner.release.set()
    if race:
        transport.add(LanePlan("loser", [content("loser")]))
    app = await make_race_app(tmp_path, monkeypatch, transport)
    try:
        if race:
            await app.enable()
        proxy = ModelProxy(app.backend)
        name = "proxied/check"
        await proxy.control({"action": "save", "config": {
            "id": name, "targets": [{"model": KIMI}],
        }})
        response = await proxy.chat({
            "model": name, "messages": [{"role": "user", "content": "check"}],
        }, race_canary=True)
        assert json.loads(response.body)["choices"][0]["message"]["content"] == "winner"
        assert any(row["last_success_ts"] for row in app.backend._failure_state.values())
        assert not any(app.backend._inflight.values())
        if race:
            stats = app.backend.playground_race_metrics()["models"][KIMI]
            assert stats["completed_total"] == 1
            assert stats["errors_total"] == stats["client_cancelled_total"] == 0
    finally:
        await app.close()
