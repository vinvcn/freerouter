from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

import asyncio
import time

from nim_openai import opencode_go
from nim_openai.config import Config
from nim_openai.nim_pool import NimKeyPool
from nim_openai.opencode_go import (
    OPENCODE_GO_UPSTREAM,
    OPENCODE_GO_USER_AGENT,
    OpenCodeGoBackend,
    session_id,
)
from nim_openai.opencode_go_settings import (
    OPENCODE_GO_CATALOG_URL,
    OPENCODE_GO_MODEL_CATALOG,
    OpenCodeGoSettings,
    catalog_from_upstream,
    public_model,
)
from nim_openai.router import RouterBackend
from nim_openai.server import create_app

GO_MODEL = public_model("deepseek-v4.1-flash")
GO_UPSTREAM_MODEL = "deepseek-v4.1-flash"


class FakeHTTPResponse:
    def __init__(
        self,
        status_code: int = 200,
        payload: Any = None,
        *,
        text: str = "",
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = text
        self.headers = headers or {}

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("not json")
        return self._payload


class FakeStreamResponse:
    def __init__(
        self,
        status_code: int = 200,
        chunks: tuple[bytes, ...] = (),
        payload: Any = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._chunks = chunks
        self._payload = payload
        self.headers = headers or {}

    async def __aenter__(self) -> FakeStreamResponse:
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        return False

    async def aiter_bytes(self):
        for chunk in self._chunks:
            yield chunk

    async def aread(self) -> bytes:
        return json.dumps(self._payload).encode()

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("not json")
        return self._payload


class BlockingStream(FakeStreamResponse):
    def __init__(self, entered: asyncio.Event, release: asyncio.Event) -> None:
        super().__init__(200)
        self.entered = entered
        self.release = release
        self.closed = False

    async def __aexit__(self, *exc: Any) -> bool:
        self.closed = True
        return False

    async def aiter_bytes(self):
        yield b'data: {"model":"deepseek-v4.1-flash","choices":[{"delta":{"content":"first"}}]}\n\n'
        self.entered.set()
        await self.release.wait()
        yield b'data: {"usage":{"prompt_tokens":3,"completion_tokens":2}}\n\n'
        yield b"data: [DONE]\n\n"


class FakeClient:
    def __init__(self, responses: dict[str, Any]) -> None:
        self.responses = responses
        self.stream_calls: list[tuple[str, dict[str, Any], dict[str, str]]] = []
        self.post_calls: list[tuple[str, dict[str, Any], dict[str, str]]] = []
        self.get_calls: list[
            tuple[str, dict[str, str], float | None]
        ] = []
        self.post_timeouts: list[float | None] = []
        self.post_timeout_supplied: list[bool] = []

    async def get(
        self, url: str, headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> FakeHTTPResponse:
        self.get_calls.append((url, headers or {}, timeout))
        return self.responses[url]

    def stream(
        self,
        method: str,
        url: str,
        json: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> FakeStreamResponse:
        assert method == "POST"
        self.stream_calls.append((url, json or {}, headers or {}))
        return self.responses[url]

    async def post(
        self,
        url: str,
        json: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> FakeHTTPResponse:
        self.post_calls.append((url, json or {}, headers or {}))
        self.post_timeouts.append(timeout)
        self.post_timeout_supplied.append(timeout is not None)
        return self.responses[url]


async def make_app(
    tmp_path,
    monkeypatch,
    responses: dict[str, Any],
    *,
    key: str | None = "go-secret",
    nim_keys: str = "",
) -> tuple[RouterBackend, httpx.AsyncClient, FakeClient]:
    key_file = tmp_path / "keys.env"
    lines = [f"NIM_API_KEYS={nim_keys}"]
    if key is not None:
        # A legacy Go env entry must not become a credential source.
        lines.append("OPENCODE_GO_API_KEY=legacy-env-must-be-ignored")
    key_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    settings_file = tmp_path / "opencode-go-settings.json"
    if key is not None:
        OpenCodeGoSettings(str(settings_file)).update({
            "action": "save_key", "api_key": key,
        })
    fake = FakeClient(responses)
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    monkeypatch.setattr(OpenCodeGoBackend, "_get_client", lambda self: fake)
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(key_file),
        opencode_go_settings_file=str(settings_file),
    )
    backend = RouterBackend(cfg)
    if key is not None:
        await backend.update_opencode_go_settings({
            "action": "add_model", "model": GO_UPSTREAM_MODEL,
        })
        await backend.update_opencode_go_settings({
            "action": "set_enabled", "enabled": True,
        })
    app = create_app(cfg, backend=backend)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    return backend, client, fake


@pytest.mark.asyncio
async def test_settings_api_persists_models_toggle_and_never_returns_key(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = await make_app(tmp_path, monkeypatch, {}, key=None)
    path = tmp_path / "opencode-go-settings.json"
    async def mutate(payload):
        response = await client.post("/control/opencode-go/settings", json=payload)
        assert response.status_code == 200, response.text
        assert "go-secret" not in response.text
        assert "api_key" not in response.json()
        return response.json()

    initial = (await client.get("/control/opencode-go/settings")).json()
    assert initial["key_configured"] is False
    assert initial["active"] is False
    assert len(initial["catalog"]) == 19
    await mutate({"action": "save_key", "api_key": "go-secret"})
    await mutate({"action": "add_model", "model": GO_UPSTREAM_MODEL})
    await mutate({"action": "add_model", "model": "kimi-k3.1-pro"})
    enabled = await mutate({"action": "set_enabled", "enabled": True})
    assert enabled["enabled"] is True and enabled["active"] is True
    assert [m["public_id"] for m in enabled["models"]] == [
        GO_MODEL, "opencode-go/kimi-k3.1-pro",
    ]
    assert [m["id"] for m in (await client.get("/v1/models")).json()["data"]] == [
        GO_MODEL, "opencode-go/kimi-k3.1-pro",
    ]
    assert path.stat().st_mode & 0o777 == 0o600
    saved = json.loads(path.read_text())
    assert saved["version"] == 2
    assert saved["api_key"] == "go-secret" and saved["enabled"] is True
    assert saved["models"] == [GO_UPSTREAM_MODEL, "kimi-k3.1-pro"]
    assert [entry["id"] for entry in saved["catalog"]] == list(
        OPENCODE_GO_MODEL_CATALOG
    )
    restarted = RouterBackend(backend.cfg)
    assert restarted.opencode_go_settings.snapshot()["active"] is True
    assert restarted.opencode_go_settings.models == [
        GO_UPSTREAM_MODEL, "kimi-k3.1-pro",
    ]
    assert len(await restarted.models()) == 2
    await restarted.close()

    backend._probes[GO_MODEL] = {"status": "healthy"}
    from collections import deque
    backend._probe_history[GO_MODEL] = deque([{"tps": 20}])
    disabled = await mutate({"action": "set_enabled", "enabled": False})
    assert disabled["key_configured"] is True
    assert disabled["enabled"] is False
    assert [m["id"] for m in disabled["models"]] == [
        GO_UPSTREAM_MODEL, "kimi-k3.1-pro",
    ]
    assert (await client.get("/v1/models")).json()["data"] == []
    assert backend.routing_metrics()["opencode_go"]["models"] == []
    assert backend.routing_metrics()["probes"] == {}
    assert GO_MODEL not in backend.routing_metrics()["inflight"]
    rejected = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL, "messages": [{"role": "user", "content": "hi"}],
    })
    assert rejected.status_code == 404
    await mutate({"action": "set_enabled", "enabled": True})
    await mutate({"action": "delete_model", "model": GO_UPSTREAM_MODEL})
    assert [m["id"] for m in (await client.get("/v1/models")).json()["data"]] == [
        "opencode-go/kimi-k3.1-pro",
    ]
    cleared = await mutate({"action": "clear_key"})
    assert cleared["key_configured"] is False
    assert cleared["enabled"] is False
    assert cleared["models"]
    last = await mutate({"action": "delete_model", "model": "kimi-k3.1-pro"})
    assert last["models"] == []
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_settings_validation_and_failed_save_leave_configuration_unchanged(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    settings_path = tmp_path / "opencode-go-settings.json"
    original = settings_path.read_bytes()
    for payload, status in [
        ({"action": "save_key", "api_key": "has whitespace"}, 400),
        ({"action": "set_enabled", "enabled": "yes"}, 400),
        ({"action": "add_model", "model": "not-a-catalog-model"}, 404),
        ({"action": "delete_model", "model": "kimi-k3.1-pro"}, 404),
        ({"action": "unknown"}, 400),
    ]:
        response = await client.post("/control/opencode-go/settings", json=payload)
        assert response.status_code == status
        assert "go-secret" not in response.text
        assert settings_path.read_bytes() == original
    invalid = await client.post(
        "/control/opencode-go/settings",
        content=b"not-json", headers={"content-type": "application/json"},
    )
    assert invalid.status_code == 400
    monkeypatch.setattr(
        backend.opencode_go_settings, "save",
        lambda: (_ for _ in ()).throw(OSError("disk full")),
    )
    failed = await client.post(
        "/control/opencode-go/settings",
        json={"action": "add_model", "model": "kimi-k3.1-pro"},
    )
    assert failed.status_code == 500
    assert failed.json()["error"]["code"] == "settings_persistence_failed"
    assert backend.opencode_go_settings.models == [GO_UPSTREAM_MODEL]
    assert backend.opencode_go_settings.enabled is True
    assert settings_path.read_bytes() == original
    await client.aclose()
    await backend.close()


def _sync_payload(*models: tuple[str, str]) -> dict[str, Any]:
    return {
        "object": "list",
        "data": [
            {
                "id": model_id,
                "object": "model",
                "type": "chat",
                "name": name,
                "limit": {"context": 64000, "output": 32000},
                "api": {"chat-completions": {"base_url": "https://example.test"}},
            }
            for model_id, name in models
        ] + [{
            "id": "responses-only",
            "object": "model",
            "type": "chat",
            "name": "Responses Only",
            "limit": {"context": 64000, "output": 32000},
            "api": {"responses": {"base_url": "https://example.test"}},
        }, {
            "id": "decision-only",
            "object": "model",
            "type": "decision",
            "name": "Decision Only",
            "limit": {"context": 64000, "output": 32000},
            "api": {"systemone": {"base_url": "https://example.test"}},
        }],
    }


def test_catalog_from_upstream_keeps_all_go_text_models() -> None:
    catalog = catalog_from_upstream(_sync_payload(
        ("new-chat", "New Chat"), ("deepseek-v4.1-flash", "DeepSeek New"),
    ))
    assert list(catalog) == [
        "new-chat", "deepseek-v4.1-flash", "responses-only",
    ]
    assert catalog["new-chat"] == ("New Chat", 64000, 32000)
    assert "decision-only" not in catalog


@pytest.mark.asyncio
async def test_model_connectivity_test_uses_selected_go_model(
    tmp_path, monkeypatch,
) -> None:
    upstream_response = FakeHTTPResponse(200, {
        "model": GO_UPSTREAM_MODEL,
        "choices": [{"message": {"content": "OK"}}],
        "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6},
    })
    backend, client, fake = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: upstream_response},
    )
    response = await client.post(
        "/control/opencode-go/test", json={"model": GO_MODEL},
    )
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["ok"] is True and result["model"] == GO_MODEL
    assert result["latency_ms"] >= 0
    assert result["usage"]["total_tokens"] == 6
    assert "go-secret" not in response.text and "content" not in result
    assert len(fake.post_calls) == 1
    url, payload, headers = fake.post_calls[0]
    assert url == OPENCODE_GO_UPSTREAM
    assert payload["model"] == GO_UPSTREAM_MODEL
    assert payload["max_tokens"] == 32 and not payload.get("stream")
    assert headers["authorization"] == "Bearer go-secret"
    assert fake.post_timeouts == [20]
    account = backend.opencode_go.snapshot()["models_state"][GO_MODEL][
        "accounts"]["account-1"
    ]
    assert account["requests_total"] == 1 and account["errors_total"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_model_connectivity_test_sanitizes_upstream_error(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: FakeHTTPResponse(
            403, {"error": {"message": "denied for go-secret"}},
        )},
    )
    response = await client.post(
        "/control/opencode-go/test", json={"model": GO_MODEL},
    )
    assert response.status_code == 502
    assert response.json()["error"]["code"] == "model_test_failed"
    assert "go-secret" not in response.text
    assert "denied" not in response.text
    account = backend.opencode_go.snapshot()["models_state"][GO_MODEL][
        "accounts"]["account-1"
    ]
    assert "go-secret" not in json.dumps(account)
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_model_connectivity_test_handles_transport_failure(
    tmp_path, monkeypatch,
) -> None:
    class FailingClient(FakeClient):
        async def post(self, *args, **kwargs):
            self.post_timeouts.append(kwargs.get("timeout"))
            raise httpx.ReadTimeout("go-secret must not escape")

    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    monkeypatch.setattr(
        backend.opencode_go, "_get_client", lambda: FailingClient({}),
    )
    response = await client.post(
        "/control/opencode-go/test", json={"model": GO_MODEL},
    )
    assert response.status_code == 504
    assert response.json()["error"]["code"] == "model_test_timeout"
    assert "go-secret" not in response.text
    account = backend.opencode_go.snapshot()["models_state"][GO_MODEL][
        "accounts"]["account-1"
    ]
    assert account["errors_total"] == 1 and account["inflight"] == 0
    assert "go-secret" not in json.dumps(account)
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_model_connectivity_test_handles_network_failure(
    tmp_path, monkeypatch,
) -> None:
    class FailingClient(FakeClient):
        async def post(self, *args, **kwargs):
            self.post_timeouts.append(kwargs.get("timeout"))
            raise httpx.ConnectError("go-secret must not escape")

    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    failing_client = FailingClient({})
    monkeypatch.setattr(
        backend.opencode_go, "_get_client", lambda: failing_client,
    )
    response = await client.post(
        "/control/opencode-go/test", json={"model": GO_MODEL},
    )
    assert response.status_code == 502
    assert response.json()["error"]["code"] == "model_test_failed"
    assert failing_client.post_timeouts == [20]
    assert "go-secret" not in response.text
    assert "go-secret" not in json.dumps(backend.opencode_go.snapshot())
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_model_connectivity_test_requires_enabled_provider(
    tmp_path, monkeypatch,
) -> None:
    backend, client, fake = await make_app(tmp_path, monkeypatch, {})
    disabled = await client.post(
        "/control/opencode-go/settings",
        json={"action": "set_enabled", "enabled": False},
    )
    assert disabled.status_code == 200
    response = await client.post(
        "/control/opencode-go/test", json={"model": GO_MODEL},
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "provider_disabled"
    assert fake.post_calls == []
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_sync_models_requires_a_saved_key(
    tmp_path, monkeypatch,
) -> None:
    backend, client, fake = await make_app(
        tmp_path, monkeypatch, {}, key=None,
    )
    response = await client.post(
        "/control/opencode-go/settings", json={"action": "sync_models"},
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "api_key_required"
    assert fake.get_calls == []
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_sync_models_persists_key_scoped_latest_catalog(
    tmp_path, monkeypatch,
) -> None:
    payload = _sync_payload(("new-chat", "New Chat"))
    backend, client, fake = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_CATALOG_URL: FakeHTTPResponse(
            200, payload,
        )}, key=None,
    )
    saved_key = await client.post(
        "/control/opencode-go/settings",
        json={"action": "save_key", "api_key": "sync-secret"},
    )
    assert saved_key.status_code == 200
    response = await client.post(
        "/control/opencode-go/settings", json={"action": "sync_models"},
    )
    assert response.status_code == 200, response.text
    snapshot = response.json()
    assert "api_key" not in snapshot and "sync-secret" not in response.text
    assert snapshot["key_configured"] is True
    assert [model["id"] for model in snapshot["catalog"]] == [
        "new-chat", "responses-only",
    ]
    assert snapshot["sync"] == {"catalog_count": 2, "removed_models": []}
    assert fake.get_calls == [(
        OPENCODE_GO_CATALOG_URL,
        {"authorization": "Bearer sync-secret"},
        20,
    )]

    path = tmp_path / "opencode-go-settings.json"
    saved = json.loads(path.read_text())
    assert saved["version"] == 2 and saved["models"] == []
    assert saved["api_key"] == "sync-secret"
    assert [entry["id"] for entry in saved["catalog"]] == [
        "new-chat", "responses-only",
    ]
    assert saved["catalog"][0] == {
        "id": "new-chat", "name": "New Chat", "context": 64000, "output": 32000,
    }
    assert path.stat().st_mode & 0o777 == 0o600
    restarted = OpenCodeGoSettings(str(path))
    assert [model["id"] for model in restarted.snapshot()["catalog"]] == [
        "new-chat", "responses-only",
    ]
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_sync_models_drops_delisted_selected_models(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_CATALOG_URL: FakeHTTPResponse(
            200, _sync_payload(("new-chat", "New Chat")),
        )},
    )
    await client.post("/control/opencode-go/settings", json={
        "action": "add_model", "model": "kimi-k3.1-pro",
    })
    response = await client.post(
        "/control/opencode-go/settings", json={"action": "sync_models"},
    )
    assert response.status_code == 200, response.text
    snapshot = response.json()
    assert snapshot["models"] == [] and snapshot["active"] is False
    assert snapshot["key_configured"] is True
    assert snapshot["sync"]["removed_models"] == [
        GO_MODEL, "opencode-go/kimi-k3.1-pro",
    ]
    assert backend.opencode_go_settings.models == []
    assert (await client.get("/v1/models")).json()["data"] == []
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_sync_models_failure_leaves_catalog_and_configuration_unchanged(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_CATALOG_URL: FakeHTTPResponse(
            503, {"error": {"message": "unavailable"}},
        )},
    )
    path = tmp_path / "opencode-go-settings.json"
    original = path.read_bytes()
    before = (await client.get("/control/opencode-go/settings")).json()
    response = await client.post(
        "/control/opencode-go/settings", json={"action": "sync_models"},
    )
    assert response.status_code == 502
    assert response.json()["error"]["code"] == "catalog_sync_failed"
    assert path.read_bytes() == original
    after = (await client.get("/control/opencode-go/settings")).json()
    assert after["catalog"] == before["catalog"]
    assert after["models"] == before["models"]
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_sync_activation_failure_restores_settings_and_probes(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_CATALOG_URL: FakeHTTPResponse(
            200, _sync_payload(("new-chat", "New Chat")),
        )},
    )
    path = tmp_path / "opencode-go-settings.json"
    original = path.read_bytes()
    backend._probes[GO_MODEL] = {"status": "healthy", "checked_ts": 123}
    before = backend.opencode_go_settings.snapshot()

    def fail_activation() -> None:
        raise RuntimeError("activation failed")

    monkeypatch.setattr(backend.opencode_go, "ensure_models", fail_activation)
    with pytest.raises(RuntimeError, match="activation failed"):
        await backend.update_opencode_go_settings({"action": "sync_models"})
    assert path.read_bytes() == original
    assert backend.opencode_go_settings.snapshot() == before
    assert GO_MODEL in backend.routing_metrics()["probes"]
    await client.aclose()
    await backend.close()


def test_version_one_settings_load_with_the_bundled_catalog(tmp_path) -> None:
    path = tmp_path / "settings.json"
    path.write_text(json.dumps({
        "version": 1,
        "api_key": "fake-test-key",
        "enabled": True,
        "models": ["deepseek-v4.1-flash"],
    }))
    settings = OpenCodeGoSettings(str(path))
    assert settings.models == ["deepseek-v4.1-flash"]
    assert settings.catalog == OPENCODE_GO_MODEL_CATALOG
    assert settings.snapshot()["active"] is True


def test_settings_corrupt_file_fails_closed(tmp_path) -> None:
    path = tmp_path / "settings.json"
    path.write_text('{"api_key":"fake-test-key","models":["missing"]}')
    with pytest.raises(RuntimeError, match="cannot load OpenCode Go settings"):
        OpenCodeGoSettings(str(path))


@pytest.mark.asyncio
async def test_key_rotation_and_disable_do_not_close_active_stream(
    tmp_path, monkeypatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    blocking = BlockingStream(entered, release)
    backend, client, fake = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: blocking},
    )
    stream = await backend.proxy_chat({
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    })
    async def consume():
        return b"".join([chunk async for chunk in stream.body_iterator])

    consuming = asyncio.create_task(consume())
    await asyncio.wait_for(entered.wait(), timeout=2)
    client_before_rotation = backend.opencode_go._client
    rotated = await client.post(
        "/control/opencode-go/settings",
        json={"action": "save_key", "api_key": "new-fake-test-key"},
    )
    assert rotated.status_code == 200
    assert "new-fake-test-key" not in rotated.text
    assert backend.opencode_go._client is client_before_rotation
    assert not blocking.closed
    assert backend.opencode_go._leaves[GO_MODEL].inflight == 1
    assert backend.routing_metrics()["inflight"][GO_MODEL] == 1
    disabled = await client.post(
        "/control/opencode-go/settings",
        json={"action": "set_enabled", "enabled": False},
    )
    assert disabled.status_code == 200
    assert not blocking.closed
    assert GO_MODEL not in backend.routing_metrics()["inflight"]
    rejected = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL, "messages": [{"role": "user", "content": "hi"}],
    })
    assert rejected.status_code == 404
    release.set()
    body = await asyncio.wait_for(consuming, timeout=2)
    assert b"data: [DONE]" in body
    assert blocking.closed
    assert backend.opencode_go._leaves[GO_MODEL].inflight == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stale_probe_cannot_reappear_after_settings_change(
    tmp_path, monkeypatch,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def blocked_probe(*args, **kwargs):
        started.set()
        await release.wait()
        return "account-1", {"ok": True, "tps": 20, "ttft_ms": 20}

    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    monkeypatch.setattr(backend.opencode_go, "probe_model", blocked_probe)
    attempt = asyncio.create_task(backend._probe_model_once("opencode_go", GO_MODEL))
    await asyncio.wait_for(started.wait(), timeout=2)
    await client.post(
        "/control/opencode-go/settings",
        json={"action": "set_enabled", "enabled": False},
    )
    release.set()
    await asyncio.wait_for(attempt, timeout=2)
    assert GO_MODEL not in backend.routing_metrics()["probes"]
    assert GO_MODEL not in backend.routing_metrics()["probe_history"]
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_settings_cancellation_does_not_stop_probe_cycle(
    tmp_path, monkeypatch,
) -> None:
    started = asyncio.Event()

    async def blocked_probe(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()

    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    monkeypatch.setattr(backend.opencode_go, "probe_model", blocked_probe)
    cycle = asyncio.create_task(backend.probe_models())
    await asyncio.wait_for(started.wait(), timeout=2)
    await client.post(
        "/control/opencode-go/settings",
        json={"action": "set_enabled", "enabled": False},
    )
    await asyncio.wait_for(cycle, timeout=2)
    assert not cycle.cancelled()
    assert backend.routing_metrics()["probes"] == {}
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_cancel_suppressing_probe_cannot_restore_disabled_results(
    tmp_path, monkeypatch,
) -> None:
    started = asyncio.Event()

    async def cancel_suppressing_probe(*args, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            # Simulate a buggy upstream that converts cancellation to success.
            return "account-1", {"ok": True, "tps": 20, "ttft_ms": 20}
        raise AssertionError("settings did not cancel the attempt")

    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    monkeypatch.setattr(backend.opencode_go, "probe_model", cancel_suppressing_probe)
    cycle = asyncio.create_task(backend.probe_models())
    await asyncio.wait_for(started.wait(), timeout=2)
    await client.post(
        "/control/opencode-go/settings",
        json={"action": "set_enabled", "enabled": False},
    )
    await asyncio.wait_for(cycle, timeout=2)
    assert not cycle.cancelled()
    assert backend.routing_metrics()["probes"] == {}
    assert backend.routing_metrics()["probe_history"] == {}
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_close_owns_parent_and_child_probe_cancellation(
    tmp_path, monkeypatch,
) -> None:
    started = asyncio.Event()
    cleaned = asyncio.Event()

    async def blocked_probe(*args, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            cleaned.set()

    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    monkeypatch.setattr(backend.opencode_go, "probe_model", blocked_probe)
    await backend.startup()
    await asyncio.wait_for(started.wait(), timeout=2)
    assert backend._probe_attempts
    await asyncio.wait_for(backend.close(), timeout=2)
    assert cleaned.is_set()
    assert backend._probe_task is None
    assert not backend._probe_attempts
    assert all(task.done() for task in asyncio.all_tasks() if task is not asyncio.current_task())
    await client.aclose()


def test_env_file_is_not_a_go_key_source(tmp_path) -> None:
    path = tmp_path / "router.env"
    path.write_text("NIM_API_KEYS=one,two\nOPENCODE_GO_API_KEY=legacy-secret\n")
    assert not hasattr(opencode_go, "load_api_key")
    settings = OpenCodeGoSettings(str(tmp_path / "settings.json"))
    assert settings.api_key is None
    assert not settings.configured
    assert "api_key" not in settings.snapshot()
    assert "legacy-secret" not in json.dumps(settings.snapshot())


def test_session_id_prefers_valid_client_value_and_hashes_fallback() -> None:
    body = {"messages": [{"role": "user", "content": "private prompt"}]}
    assert session_id("ses_client_123", body) == "ses_client_123"
    fallback = session_id(None, body)
    assert fallback.startswith("ses_")
    assert fallback == session_id(None, body)
    assert fallback != session_id(None, {
        "messages": [{"role": "user", "content": "another prompt"}],
    })
    assert session_id("x" * 201, body) == fallback
    assert session_id("bad\nvalue", body) == fallback


@pytest.mark.asyncio
async def test_models_hides_go_without_a_key(tmp_path, monkeypatch) -> None:
    backend, client, _ = await make_app(tmp_path, monkeypatch, {}, key=None)
    response = await client.get("/v1/models")
    assert response.status_code == 200
    assert [model["id"] for model in response.json()["data"]] == []
    chat = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert chat.status_code == 404
    assert chat.json()["error"]["code"] == "model_not_found"
    health = (await client.get("/health")).json()
    assert health["opencode_go"] == {
        "configured": False,
        "accounts": 0,
        "models": [],
        "last_error": None,
        "last_error_age_s": None,
    }
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_forwards_headers_and_restores_public_model(
    tmp_path, monkeypatch,
) -> None:
    response = FakeStreamResponse(200, (
        b'data: {"id":"go-1","created":1,"model":"deepseek-v4.1-flash",'
        b'"choices":[{"index":0,"delta":{"role":"assistant",'
        b'"reasoning_content":"think","content":"answer"},'
        b'"finish_reason":"stop"}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":11,'
        b'"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":3}}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, fake = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: response},
    )
    tools = [{
        "type": "function",
        "function": {
            "name": "get_weather",
            "parameters": {"type": "object", "properties": {}},
        },
    }]
    body = {
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
        "temperature": 0.2,
        "max_tokens": 123,
        "reasoning_effort": "high",
        "tools": tools,
        "tool_choice": "auto",
    }
    result = await client.post(
        "/v1/chat/completions",
        json=body,
        headers={
            "authorization": "Bearer local-dummy",
            "x-opencode-session": "ses_client_123",
        },
    )
    assert result.status_code == 200
    assert result.json()["model"] == GO_MODEL
    choice = result.json()["choices"][0]
    assert choice["message"] == {
        "role": "assistant", "content": "answer", "reasoning_content": "think",
    }
    assert choice["finish_reason"] == "stop"
    assert result.json()["usage"]["completion_tokens"] == 4
    url, payload, headers = fake.stream_calls[0]
    assert fake.post_calls == []
    assert payload["stream"] is True
    assert payload["stream_options"]["include_usage"] is True
    assert url == OPENCODE_GO_UPSTREAM
    assert payload["model"] == GO_UPSTREAM_MODEL
    assert payload["reasoning_effort"] == "high"
    assert payload["max_tokens"] == 123
    assert payload["temperature"] == 0.2
    assert payload["tools"] == tools
    assert payload["tool_choice"] == "auto"
    assert headers["authorization"] == "Bearer go-secret"
    assert headers["user-agent"] == OPENCODE_GO_USER_AGENT
    assert headers["x-opencode-session"] == "ses_client_123"
    assert "local-dummy" not in json.dumps(headers)
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.requests == 1 and leaf.errors == 0 and leaf.inflight == 0
    assert leaf.ttft_samples == 0
    assert (leaf.prompt, leaf.completion, leaf.cached) == (11, 4, 3)
    assert "go-secret" not in (await client.get("/metrics")).text
    event = (await client.get("/usage-events")).json()["events"][0]
    assert event["stream"] is False
    assert event["first_token_ts"] is not None
    assert event["start_ts"] <= event["end_ts"]
    assert event["status"] == "ok"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_records_usage_and_ttft_and_derives_stable_session(
    tmp_path, monkeypatch,
) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"model":"deepseek-v4.1-flash","choices":[{"delta":{"content":"hi"',
        b'}}]}\n\n',
        b'data: {"usage":{"prompt_tokens":7,"completion_tokens":4}}\n\n',
        b'data: {"usage":{"prompt_tokens":7,"comp',
        b'letion_tokens":9}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, fake = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: stream},
    )
    body = {
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    first = await client.post("/v1/chat/completions", json=body)
    assert first.status_code == 200
    assert f'"model":"{GO_MODEL}"' in first.text
    assert "data: [DONE]" in first.text
    follow_up = {
        **body,
        "messages": [
            *body["messages"],
            {"role": "assistant", "content": "hi"},
            {"role": "user", "content": "follow up"},
        ],
    }
    await client.post("/v1/chat/completions", json=follow_up)
    sessions = [call[2]["x-opencode-session"] for call in fake.stream_calls]
    assert len(set(sessions)) == 1
    assert sessions[0].startswith("ses_")
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.requests == 2 and leaf.errors == 0 and leaf.inflight == 0
    assert (leaf.prompt, leaf.completion) == (14, 18)
    assert leaf.ttft_samples == 2
    assert leaf.ttft_ms_total >= 0
    first_events = (await client.get("/usage-events")).json()
    assert first_events["ok"] is True
    assert first_events["dropped"] == 0
    assert len(first_events["events"]) == 2
    event = first_events["events"][0]
    assert event["provider"] == "opencode-go"
    assert event["model"] == GO_MODEL
    assert event["account"] == "account-1"
    assert event["stream"] is True
    assert event["prompt_tokens"] == 7
    assert event["completion_tokens"] == 9
    assert event["cached_tokens"] == 0
    assert event["start_ts"] <= event["first_token_ts"] <= event["end_ts"]
    assert event["first_token_ts"] <= time.time()
    assert first_events["events"][1]["end_ts"] >= event["end_ts"]
    assert (await client.get("/usage-events?since=2")).json()["events"] == []
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_cancellation_marks_partial_usage_as_cancelled(
    tmp_path, monkeypatch,
) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n',
        b'data: {"usage":{"prompt_tokens":7,"completion_tokens":9}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: stream},
    )
    response = await backend.proxy_chat({
        "model": GO_MODEL, "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }, session="ses_cancel")
    async for chunk in response.body_iterator:
        if b'"usage"' in chunk:
            break
    await response.body_iterator.aclose()
    events = (await client.get("/usage-events")).json()["events"]
    assert len(events) == 1
    assert events[0]["completion_tokens"] == 9
    assert events[0]["status"] == "cancelled"
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.completion == 9 and leaf.errors == 0 and leaf.inflight == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_sse_error_is_not_overwritten_by_normal_eof(
    tmp_path, monkeypatch,
) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n',
        b'data: {"usage":{"prompt_tokens":7,"completion_tokens":9}}\n\n',
        b'data: {"error":{"message":"upstream generation failed"}}\n\n',
    ))
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: stream},
    )
    response = await backend.proxy_chat({
        "model": GO_MODEL, "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    })
    body = b"".join([chunk async for chunk in response.body_iterator])
    assert b"upstream generation failed" in body
    event = (await client.get("/usage-events")).json()["events"][0]
    assert event["status"] == "error"
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.request_metrics["request_duration_samples"] == 0
    assert leaf.request_metrics["request_gtps_samples"] == 0
    assert leaf.errors == 1
    assert leaf.last_error is not None
    assert "upstream generation failed" in leaf.last_error
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_sse_error_remains_error_when_client_closes(
    tmp_path, monkeypatch,
) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"usage":{"prompt_tokens":7,"completion_tokens":9}}\n\n',
        b'data: {"error":{"message":"upstream generation failed"}}\n\n',
    ))
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: stream},
    )
    response = await backend.proxy_chat({
        "model": GO_MODEL, "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    })
    iterator = response.body_iterator
    assert (await iterator.__anext__()).find(b'"usage"') >= 0
    assert b"upstream generation failed" in await iterator.__anext__()
    await iterator.aclose()
    event = (await client.get("/usage-events")).json()["events"][0]
    assert event["status"] == "error"
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.request_metrics["request_duration_samples"] == 0
    assert leaf.errors == 1
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_records_ttft_when_client_stops_after_done(
    tmp_path, monkeypatch,
) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: stream},
    )
    response = await backend.proxy_chat(
        {
            "model": GO_MODEL,
            "messages": [{"role": "user", "content": "hi"}],
            "stream": True,
        },
        session="ses_client_done",
    )
    iterator = response.body_iterator
    async for chunk in iterator:
        if b"data: [DONE]" in chunk:
            break
    await iterator.aclose()
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.requests == 1 and leaf.errors == 0 and leaf.inflight == 0
    assert leaf.ttft_samples == 1
    assert leaf.ttft_ms_total >= 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("status,message", [
    (401, "invalid key"),
    (403, "subscription required"),
    (429, "rate limited"),
])
async def test_upstream_errors_are_forwarded_without_retry_or_failover(
    tmp_path, monkeypatch, stream: bool, status: int, message: str,
) -> None:
    payload = {"error": {"message": message}}
    response: FakeHTTPResponse | FakeStreamResponse
    response = FakeStreamResponse(
        status, payload=payload, headers={"retry-after": "7"},
    )
    backend, client, fake = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: response},
    )
    result = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
        "stream": stream,
    })
    assert result.status_code == status
    assert result.json()["error"]["message"] == message
    assert result.headers["retry-after"] == "7"
    assert len(fake.stream_calls) == 1
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.errors == 1 and leaf.inflight == 0
    assert leaf.last_error == message
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_models_and_metrics_carry_go_provider_without_secret(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = await make_app(
        tmp_path,
        monkeypatch,
        {OPENCODE_GO_UPSTREAM: FakeHTTPResponse(200, {"model": GO_UPSTREAM_MODEL})},
    )
    models = (await client.get("/v1/models")).json()["data"]
    assert [model["id"] for model in models] == [GO_MODEL]
    assert models[0]["owned_by"] == "opencode-go"
    metrics = await client.get("/metrics")
    routing = metrics.json()["routing"]
    state = routing["opencode_go"]
    assert state["configured"] is True
    assert state["accounts"] == 1
    assert state["models"] == [GO_MODEL]
    assert set(state["models_state"]) == {GO_MODEL}
    assert set(state["models_state"][GO_MODEL]["accounts"]) == {"account-1"}
    assert "go-secret" not in metrics.text
    assert "go-secret" not in (await client.get("/v1/models")).text
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_probe_uses_go_session_without_business_counters(
    tmp_path, monkeypatch,
) -> None:
    probe_stream = FakeStreamResponse(200, (
        b'data: {"choices":[{"delta":{"content":"one"}}]}\n\n',
        b'data: {"usage":{"prompt_tokens":5,"completion_tokens":2}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, fake = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: probe_stream},
    )
    await backend.probe_models()
    probes = backend.routing_metrics()["probes"]
    assert probes[GO_MODEL]["status"] == "healthy"
    assert probes[GO_MODEL]["target"] == "@account-1"
    assert len(fake.stream_calls) == 1
    _, payload, headers = fake.stream_calls[0]
    assert payload["model"] == GO_UPSTREAM_MODEL
    assert payload["stream"] is True
    assert payload["max_tokens"] == backend.cfg.nim_probe_max_tokens
    assert headers["authorization"] == "Bearer go-secret"
    assert headers["x-opencode-session"].startswith("ses_probe_")
    state = backend.routing_metrics()["opencode_go"]["models_state"][GO_MODEL]
    assert state["inflight"] == 0
    assert state["accounts"]["account-1"]["requests_total"] == 0
    assert backend.opencode_go._probe_inflight == 0
    history = backend.routing_metrics()["probe_history"]
    assert len(history[GO_MODEL]) == 1
    assert history[GO_MODEL][0]["provider"] == "opencode_go"
    assert history[GO_MODEL][0]["target"] == "@account-1"
    assert history[GO_MODEL][0]["completion_tokens"] == 2
    await client.aclose()
    await backend.close()


def test_go_catalog_contains_only_reviewed_chat_completions_models() -> None:
    assert len(OPENCODE_GO_MODEL_CATALOG) == 19
    assert GO_UPSTREAM_MODEL in OPENCODE_GO_MODEL_CATALOG
    assert "grok-4.7" not in OPENCODE_GO_MODEL_CATALOG
    assert not hasattr(opencode_go, "OPENCODE_GO_MODELS")
    assert not hasattr(opencode_go, "OPENCODE_GO_UPSTREAM_MODELS")


@pytest.mark.asyncio
async def test_chat_non_stream_read_timeout_returns_504(
    tmp_path, monkeypatch,
) -> None:
    class TimeoutClient(FakeClient):
        def stream(self, *args, **kwargs):
            raise httpx.ReadTimeout("go-secret must not escape")

    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    monkeypatch.setattr(
        backend.opencode_go, "_get_client", lambda: TimeoutClient({}),
    )
    response = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 504
    error = response.json()["error"]
    assert error["code"] == "upstream_timeout"
    assert error["type"] == "timeout_error"
    assert "upstream read timeout after 300s" in error["message"]
    assert "ReadTimeout('')" not in response.text
    assert "go-secret" not in response.text
    assert "go-secret" not in json.dumps(backend.opencode_go.snapshot())
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.inflight == 0 and leaf.errors == 1
    assert leaf.last_error == (
        "upstream read timeout after 300s (waiting for response headers)"
    )
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_chat_stream_connect_timeout_returns_504(
    tmp_path, monkeypatch,
) -> None:
    class TimeoutClient(FakeClient):
        def stream(self, *args, **kwargs):
            raise httpx.ReadTimeout("go-secret must not escape")

    backend, client, _ = await make_app(tmp_path, monkeypatch, {})
    monkeypatch.setattr(
        backend.opencode_go, "_get_client", lambda: TimeoutClient({}),
    )
    response = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    })
    assert response.status_code == 504
    error = response.json()["error"]
    assert error["code"] == "upstream_timeout"
    assert "waiting for response headers" in error["message"]
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.inflight == 0 and leaf.errors == 1
    assert "ReadTimeout" not in (leaf.last_error or "")
    assert "go-secret" not in response.text
    assert "go-secret" not in json.dumps(backend.opencode_go.snapshot())
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_aggregates_tool_calls(tmp_path, monkeypatch) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"id":"go-tools","created":1,"model":"deepseek-v4.1-flash",'
        b'"choices":[{"index":0,"delta":{"role":"assistant","tool_calls":'
        b'[{"index":0,"id":"call_1","type":"function","function":'
        b'{"name":"lookup","arguments":"{\\"city\\":"}}]}}]}\n\n',
        b'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,'
        b'"function":{"arguments":"\\"Paris\\"}"}}]},'
        b'"finish_reason":"tool_calls"}]}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: stream},
    )
    response = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "weather"}],
    })
    assert response.status_code == 200, response.text
    choice = response.json()["choices"][0]
    assert choice["finish_reason"] == "tool_calls"
    assert choice["message"]["content"] is None
    call = choice["message"]["tool_calls"][0]
    assert call["id"] == "call_1"
    assert json.loads(call["function"]["arguments"]) == {"city": "Paris"}
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_slow_chunked_completion_has_no_total_deadline(
    tmp_path, monkeypatch,
) -> None:
    class SlowStream(FakeStreamResponse):
        async def aiter_bytes(self):
            for index in range(4):
                yield (
                    f'data: {{"choices":[{{"index":0,"delta":'
                    f'{{"content":"part-{index}"}}}}]}}\n\n'.encode()
                )
            yield b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
            yield b"data: [DONE]\n\n"

    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: SlowStream(200)},
    )
    clock = [0.0]
    monkeypatch.setattr(opencode_go.time, "perf_counter", lambda: clock[0])

    async def advance_clock():
        await asyncio.sleep(0)
        for _ in range(5):
            clock[0] += 100.0
            await asyncio.sleep(0)

    advance = asyncio.create_task(advance_clock())
    response = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "long answer"}],
    })
    await advance
    assert clock[0] > 300.0
    assert response.status_code == 200, response.text
    assert response.json()["choices"][0]["message"]["content"] == (
        "part-0part-1part-2part-3"
    )
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("events", [
    (b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n',),
    (b'data: {"error":{"message":"go-secret must not escape"}}\n\n',),
    (b'data: {not-json}\n\n',),
])
async def test_non_stream_rejects_incomplete_or_invalid_upstream(
    tmp_path, monkeypatch, events,
) -> None:
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: FakeStreamResponse(200, events)},
    )
    response = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 502
    assert response.json()["error"]["code"] in {
        "upstream_protocol_error", "upstream_stream_error",
    }
    assert "partial" not in response.text
    assert "go-secret" not in response.text
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.errors == 1 and leaf.inflight == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_malformed_usage_is_not_counted_as_success(
    tmp_path, monkeypatch,
) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"choices":[{"index":0,"delta":{"content":"ok"},'
        b'"finish_reason":"stop"}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":"bad",'
        b'"completion_tokens":1}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: stream},
    )
    response = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 500
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.errors == 1 and leaf.inflight == 0
    assert leaf.prompt == 0 and leaf.completion == 0 and leaf.cached == 0
    assert leaf.ttft_samples == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_non_object_usage_is_rejected(
    tmp_path, monkeypatch,
) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"choices":[{"index":0,"delta":{"content":"ok"},'
        b'"finish_reason":"stop"}]}\n\n',
        b'data: {"choices":[],"usage":"bad"}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: stream},
    )
    response = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 502
    assert response.json()["error"]["code"] == "upstream_protocol_error"
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.errors == 1 and leaf.inflight == 0
    assert leaf.prompt == 0 and leaf.completion == 0 and leaf.cached == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_chat_error_body_read_timeout_returns_504(
    tmp_path, monkeypatch,
) -> None:
    class TimeoutBody(FakeStreamResponse):
        async def aread(self) -> bytes:
            raise httpx.ReadTimeout("go-secret must not escape")

    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: TimeoutBody(500)},
    )
    response = await client.post("/v1/chat/completions", json={
        "model": GO_MODEL,
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 504
    assert response.json()["error"]["code"] == "upstream_timeout"
    assert "reading error response" in response.text
    assert "go-secret must not escape" not in response.text
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.errors == 1 and leaf.inflight == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_proxied_go_stream_retains_only_provider_usage(tmp_path, monkeypatch):
    response = FakeStreamResponse(200, (
        b'data: {"choices":[{"index":0,"delta":{"content":"ok"}}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":2}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, _ = await make_app(
        tmp_path, monkeypatch, {OPENCODE_GO_UPSTREAM: response},
    )
    try:
        alias = "proxied/go"
        save = await client.post("http://localhost/control/model-proxy", json={
            "action": "save", "config": {"id": alias, "targets": [{"model": GO_MODEL}]},
        })
        assert save.status_code == 200
        result = await client.post("/v1/chat/completions", json={
            "model": alias, "messages": [{"role": "user", "content": "hi"}],
            "stream": True,
        })
        assert result.status_code == 200 and "[DONE]" in result.text
        state = backend.opencode_go.snapshot()["models_state"][GO_MODEL]
        leaf = next(iter(state["accounts"].values()))
        assert leaf["requests_total"] == 1 and leaf["completion_tokens_total"] == 2
        assert not any(leaf["direct"].values())
        assert backend.usage_events.snapshot()["events"][0]["proxied"]
    finally:
        await client.aclose()
        await backend.close()
