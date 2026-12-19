from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from nim_openai import lifecycle
from nim_openai.config import Config
from nim_openai.lifecycle import LifecycleManager
from nim_openai.router import RouterBackend
from nim_openai.server import create_app
from test_lifecycle import KIMI, FakeRuntime, make_config
from test_router import (
    FakeClient,
    FakeStreamResponse,
    make_instance,
)


@pytest.mark.parametrize("restore_timeout", [False, True])
@pytest.mark.asyncio
async def test_partial_recovery_restores_models_and_pinned_routing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_timeout: bool,
) -> None:
    """Real lifecycle publication must restore the real router data plane."""
    config = make_config(tmp_path)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    spec = manager.models[KIMI]
    for node in config.nodes:
        make_instance(
            config.runtime_root,
            config.instance_name(spec, node),
            spec.ports[node.id],
        )

    backend = RouterBackend(Config(
        router_instances_dir=str(config.instances_dir),
        router_api_keys_file=str(tmp_path / "empty-keys.env"),
    ))
    thailand_url = "http://127.0.0.1:25003/v1/chat/completions"
    fake = FakeClient({
        thailand_url: FakeStreamResponse(200, (
            b'data: {"id":"recovered","created":1,'
            b'"model":"moonshotai/kimi-k3.1-pro","choices":[{"index":0,'
            b'"delta":{"content":"answer"},"finish_reason":"stop"}]}\n\n',
            b'data: {"choices":[],"usage":{"prompt_tokens":5,'
            b'"completion_tokens":2}}\n\n',
            b"data: [DONE]\n\n",
        )),
    })
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)

    def publish_to_router(url, *, method="GET", payload=None, timeout=5.0):
        assert url == config.router_url + "/control/lifecycle"
        assert method == "POST"
        backend.apply_lifecycle(payload)
        return {"ok": True}

    monkeypatch.setattr(lifecycle, "http_json", publish_to_router)
    app = create_app(backend.cfg, backend=backend)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    body = {
        "model": f"{KIMI}@thailand01",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    try:
        with manager.store.lock:
            state = manager.store.models[KIMI]
            state["desired"] = True
            state["ever_ready"] = True
            for node in config.nodes:
                state["nodes"][node.id]["phase"] = "retry_wait"
        manager._refresh_model_phase(KIMI)
        assert backend.lifecycle_snapshot()[KIMI]["state"] == "unavailable"
        assert (await client.get("/v1/models")).json()["data"] == []
        rejected = await client.post("/v1/chat/completions", json=body)
        assert rejected.status_code == 503
        assert rejected.json()["error"]["code"] == "model_unavailable"
        assert fake.stream_calls == []

        if restore_timeout:
            for node in config.nodes:
                manager._set_node(KIMI, node.id, phase="blocked", category="timeout")
            manager.runtime.wrappers.add("kimi-k3.1-pro-thailand01")
            manager.runtime.tabs.add("kimi-k3.1-pro-thailand01")
            manager._reconcile_enabled(KIMI)
            assert not manager.runtime.validation_calls
        else:
            manager._set_node(KIMI, "thailand01", phase="ready")
            manager._refresh_model_phase(KIMI)

        control = backend.lifecycle_snapshot()[KIMI]
        assert control["state"] == "degraded"
        assert control["nodes"] == {
            "kimi-k3.1-pro-ph01": False,
            "kimi-k3.1-pro-vietnam01": False,
            "kimi-k3.1-pro-malaysia01": False,
            "kimi-k3.1-pro-thailand01": True,
        }
        saved = json.loads(
            (config.state_dir / "router-state.json").read_text(encoding="utf-8"),
        )
        saved_control = saved["models"][KIMI]
        assert saved_control["state"] == "degraded"
        assert saved_control["nodes"] == {
            "kimi-k3.1-pro-ph01": "unavailable",
            "kimi-k3.1-pro-vietnam01": "unavailable",
            "kimi-k3.1-pro-malaysia01": "unavailable",
            "kimi-k3.1-pro-thailand01": "ready",
        }
        listed = await client.get("/v1/models")
        assert listed.status_code == 200
        assert [entry["id"] for entry in listed.json()["data"]] == [
            KIMI,
            f"{KIMI}@thailand01",
        ]

        recovered = await client.post("/v1/chat/completions", json=body)
        assert recovered.status_code == 200
        assert f'"model":"{KIMI}@thailand01"' in recovered.text
        assert b'"content":"answer"' in recovered.content
        assert len(fake.stream_calls) == 1
        model, upstream_body, _ = fake.stream_calls[0]
        assert model == KIMI
        assert upstream_body["stream"] is True
        assert backend.routing_metrics()["inflight"]["kimi-k3.1-pro-thailand01"] == 0
    finally:
        await client.aclose()
        await backend.close()
