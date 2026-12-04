from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from nim_openai import probe
from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai.nim_pool import NIM_MODELS
from nim_openai.nim_provider_settings import NimProviderSettings
from nim_openai.router import RouterBackend
from nim_openai.server import create_app

MODEL = "nim/z-ai/glm-5.3-flash"
EXTRA = "nim/publisher/new-model"


def make_app(tmp_path: Path, keys: str = "first-secret,second-secret"):
    key_file = tmp_path / "keys.env"
    key_file.write_text(f"NIM_API_KEYS={keys}\n")
    settings_file = tmp_path / "nim-provider-settings.json"
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(key_file),
        nim_provider_settings_file=str(settings_file),
    )
    backend = RouterBackend(cfg)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(cfg, backend)),
        base_url="http://test",
    )
    return backend, client, settings_file


@pytest.mark.asyncio
async def test_env_seed_then_atomic_private_migration_and_restart(tmp_path) -> None:
    backend, client, path = make_app(tmp_path)
    initial = (await client.get("/control/nim/settings")).json()
    assert initial["managed"] is False
    assert initial["persistent"] is True
    assert initial["keys"] == [
        {"label": "account-1", "hint": "…cret"},
        {"label": "account-2", "hint": "…cret"},
    ]
    assert not path.exists()
    assert len(initial["models"]) == len(NIM_MODELS)

    response = await client.post("/control/nim/settings", json={
        "action": "add_key", "key": "third-secret",
    })
    assert response.status_code == 200, response.text
    snapshot = response.json()
    assert snapshot["managed"] is True
    assert [key["label"] for key in snapshot["keys"]] == [
        "account-1", "account-2", "account-3",
    ]
    assert all(set(key) == {"label", "hint"} for key in snapshot["keys"])
    assert "secret" not in response.text
    assert path.stat().st_mode & 0o777 == 0o600
    assert not list(path.parent.glob(f".{path.name}.*"))

    # Once managed, changing the legacy env cannot silently replace accounts.
    (tmp_path / "keys.env").write_text("NIM_API_KEYS=must-not-be-loaded\n")
    restarted = RouterBackend(backend.cfg)
    assert restarted.nim_pool.keys == ["first-secret", "second-secret", "third-secret"]
    assert restarted.nim_settings.snapshot()["managed"] is True
    assert len(await restarted.models()) == len(NIM_MODELS) * 4
    await restarted.close()
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_add_delete_clear_keys_and_add_delete_manual_model(tmp_path) -> None:
    backend, client, path = make_app(tmp_path, keys="one,two")
    added = await client.post("/control/nim/settings", json={
        "action": "add_model", "model": EXTRA.removeprefix("nim/"),
    })
    assert added.status_code == 200
    assert added.json()["models"][-1] == {
        "id": "publisher/new-model", "public_id": EXTRA,
        "name": "publisher/new-model", "listed": False, "available": False,
    }
    assert "context" not in json.dumps(added.json())
    assert backend.nim_pool.resolve(EXTRA) == (EXTRA, None)
    await client.post("/control/nim/settings", json={
        "action": "delete_key", "label": "account-1",
    })
    assert backend.nim_pool.keys == ["two"]
    assert not backend.nim_pool._affinity
    duplicate = await client.post("/control/nim/settings", json={
        "action": "add_key", "key": "two",
    })
    assert duplicate.status_code == 409
    deleted = await client.post("/control/nim/settings", json={
        "action": "delete_model", "model": EXTRA,
    })
    assert deleted.status_code == 200
    assert EXTRA not in backend.nim_pool.models
    cleared = await client.post("/control/nim/settings", json={"action": "clear_keys"})
    assert cleared.status_code == 200
    assert cleared.json()["keys"] == [] and cleared.json()["active"] is False
    assert (await client.get("/v1/models")).json()["data"] == []
    saved = json.loads(path.read_text())
    assert saved["keys"] == [] and EXTRA not in saved["models"]
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_corrupt_settings_fail_fast_instead_of_using_env(tmp_path) -> None:
    path = tmp_path / "broken.json"
    path.write_text("{not json")
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "missing.env"),
        nim_provider_settings_file=str(path),
    )
    with pytest.raises(RuntimeError, match="cannot load NIM provider settings"):
        RouterBackend(cfg)


class FakeResponse:
    def __init__(self, status: int, payload: Any, *, fail_read: bool = False) -> None:
        self.status_code = status
        self.payload = payload
        self.headers = {}
        self.fail_read = fail_read

    def json(self) -> Any:
        return self.payload

    async def aread(self) -> bytes:
        if self.fail_read:
            raise httpx.ReadError("upstream body must not be read for a key test")
        return json.dumps(self.payload).encode()

    async def aiter_bytes(self):
        if self.fail_read:
            raise AssertionError("upstream body must not be read for a key test")
        for chunk in self.payload if isinstance(self.payload, tuple) else ():
            yield chunk

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class FakeClient:
    def __init__(self, responses: list[FakeResponse | Exception]) -> None:
        self.responses = responses
        self.get_calls = []
        self.stream_calls = []

    async def get(self, url, headers=None, timeout=None):
        self.get_calls.append((url, headers, timeout))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    def stream(self, method, url, json=None, headers=None, timeout=None):
        self.stream_calls.append((method, url, json, headers, timeout))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    async def aclose(self):
        pass


OK_STREAM = FakeResponse(200, (
    b'data: {"choices":[{"delta":{"content":"OK"}}]}\n\n',
    b"data: [DONE]\n\n",
))


@pytest.mark.asyncio
async def test_non_destructive_sync_uses_public_catalog_once(tmp_path) -> None:
    backend, client, path = make_app(tmp_path)
    await client.post("/control/nim/settings", json={
        "action": "add_model", "model": EXTRA,
    })
    fake = FakeClient([
        FakeResponse(200, {"data": [
            {"id": "z-ai/glm-5.3-flash", "object": "model", "created": 1},
            {"id": "another/model", "object": "model", "owned_by": "nim"},
        ]}),
    ])
    backend.nim_pool._client = fake
    before = path.read_bytes()
    response = await client.post(
        "/control/nim/settings", json={"action": "sync_models"},
    )
    assert response.status_code == 200, response.text
    result = response.json()
    assert len(fake.get_calls) == 1
    assert fake.get_calls[0][1] is None
    assert fake.get_calls[0][2] == 15
    assert result["sync"]["catalog_count"] >= len(NIM_MODELS)
    assert EXTRA in result["sync"]["unlisted_models"]
    assert [model for model in result["models"] if model["public_id"] == EXTRA][0][
        "listed"
    ] is False
    assert EXTRA in backend.nim_pool.models
    assert result["catalog_synced_ts"] is not None
    assert path.read_bytes() != before
    restarted = NimProviderSettings(str(path))
    assert restarted.listed[EXTRA] is False
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_sync_failure_and_persistence_failure_keep_config(tmp_path) -> None:
    backend, client, path = make_app(tmp_path)
    before = backend.nim_settings.state_snapshot()
    backend.nim_pool._client = FakeClient([FakeResponse(503, {})])
    response = await client.post(
        "/control/nim/settings", json={"action": "sync_models"},
    )
    assert response.status_code == 502
    assert backend.nim_settings.state_snapshot() == before
    assert not path.exists()

    await client.post("/control/nim/settings", json={
        "action": "add_key", "key": "persisted-secret",
    })
    original = path.read_bytes()
    before = backend.nim_settings.state_snapshot()
    backend.nim_settings.save = lambda: (_ for _ in ()).throw(OSError("disk full"))
    failed = await client.post("/control/nim/settings", json={
        "action": "add_model", "model": EXTRA,
    })
    assert failed.status_code == 500
    assert failed.json()["error"]["code"] == "settings_persistence_failed"
    assert backend.nim_settings.state_snapshot() == before
    assert path.read_bytes() == original
    assert EXTRA not in backend.nim_pool.models
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_key_validation_is_write_free_and_sanitized(tmp_path) -> None:
    backend, client, path = make_app(tmp_path)
    fake = FakeClient([
        OK_STREAM,
        FakeResponse(200, {"data": [{"id": "a/b"}, {"id": "c/d"}]}),
    ])
    backend.nim_pool._client = fake
    before = backend.nim_pool.snapshot()
    usage_before = backend.usage_events.snapshot()
    valid = await client.post("/control/nim/test-key", json={"label": "account-1"})
    assert valid.status_code == 200, valid.text
    assert valid.json() == {
        "ok": True, "label": "account-1", "model": MODEL,
        "latency_ms": valid.json()["latency_ms"], "model_count": 2,
    }
    assert len(fake.get_calls) == 1
    assert fake.get_calls[0][1] is None
    method, url, body, headers, timeout = fake.stream_calls[0]
    assert method == "POST"
    assert url.endswith("/v1/chat/completions")
    assert body == {
        "model": MODEL.removeprefix("nim/"),
        "messages": [{"role": "user", "content": "Reply with OK."}],
        "stream": True, "max_tokens": 1,
    }
    assert not any(key.startswith("_nim_") for key in body)
    assert headers == {"authorization": "Bearer first-secret"}
    assert 20 <= timeout <= 30
    assert backend.nim_pool.snapshot() == before
    assert backend.usage_events.snapshot() == usage_before
    assert "secret" not in valid.text
    assert not path.exists()
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "code"),
    [(401, "key_test_unauthorized"), (403, "key_test_unauthorized")],
)
async def test_public_catalog_success_does_not_hide_chat_credential_failure(
    tmp_path, status, code,
) -> None:
    backend, client, path = make_app(tmp_path)
    # This public 200 is only catalog metadata, never a credential test.
    fake = FakeClient([
        FakeResponse(
            status, {"error": {"message": "secret first-secret"}}, fail_read=True,
        ),
        FakeResponse(200, {"data": [{"id": "a/b"}]}),
    ])
    backend.nim_pool._client = fake
    before = backend.nim_pool.snapshot()
    response = await client.post("/control/nim/test-key", json={"label": "account-1"})
    assert response.status_code == status
    assert response.json() == {"error": {
        "message": "NIM API Key was rejected (HTTP 401/403)",
        "type": "authentication_error", "code": code,
    }}
    assert fake.get_calls == []
    assert len(fake.stream_calls) == 1
    assert backend.nim_pool.snapshot() == before
    assert backend.usage_events.snapshot()["events"] == []
    assert "secret" not in response.text
    assert not path.exists()
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_key_rate_limit_is_non_success_without_cooldown_or_stats(tmp_path) -> None:
    backend, client, path = make_app(tmp_path)
    fake = FakeClient([
        FakeResponse(
            429, {"error": {"message": "limited first-secret"}}, fail_read=True,
        ),
        FakeResponse(200, {"data": [{"id": "a/b"}]}),
    ])
    backend.nim_pool._client = fake
    before = backend.nim_pool.snapshot()
    response = await client.post("/control/nim/test-key", json={"label": "account-1"})
    assert response.status_code == 429
    assert response.json()["error"] == {
        "message": "NIM API Key was accepted, but the test was rate limited",
        "type": "rate_limit_error", "code": "key_test_rate_limited",
        "credential_valid": True,
    }
    assert backend.nim_pool.snapshot() == before
    assert backend.usage_events.snapshot()["events"] == []
    assert "secret" not in response.text
    assert not path.exists()
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("upstream", "expected_status", "expected_code"),
    [
        (httpx.ConnectError("offline first-secret"), 502, "key_test_unreachable"),
        (httpx.ReadTimeout("slow first-secret"), 504, "key_test_timeout"),
    ],
)
async def test_key_transport_failure_is_sanitized_and_write_free(
    tmp_path, upstream, expected_status, expected_code,
) -> None:
    backend, client, path = make_app(tmp_path)
    backend.nim_pool._client = FakeClient([
        upstream, FakeResponse(200, {"data": [{"id": "a/b"}]}),
    ])
    before = backend.nim_pool.snapshot()
    response = await client.post("/control/nim/test-key", json={"label": "account-1"})
    assert response.status_code == expected_status
    assert response.json()["error"]["code"] == expected_code
    assert backend.nim_pool.snapshot() == before
    assert backend.usage_events.snapshot()["events"] == []
    assert "secret" not in response.text
    assert not path.exists()
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_model_test_is_32_token_probe_without_health_or_business_stats(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = make_app(tmp_path)
    captured = {}

    async def measure(client, **kwargs):
        captured.update(kwargs)
        return {
            "ok": True, "http_status": 200, "ttft_ms": 12, "elapsed_ms": 120,
            "completion_tokens": 2,
            "usage": {"prompt_tokens": 5, "completion_tokens": 2},
        }

    monkeypatch.setattr(probe, "measure_stream", measure)
    before = backend.nim_pool.snapshot()
    response = await client.post("/control/nim/test", json={
        "model": MODEL, "account": "account-2",
    })
    assert response.status_code == 200, response.text
    assert response.json() == {
        "ok": True, "model": MODEL, "account": "account-2",
        "latency_ms": 120.0, "ttft_ms": 12,
        "usage": {"prompt_tokens": 5, "completion_tokens": 2},
        "completion_tokens": 2,
    }
    assert captured["payload"]["max_tokens"] == 32
    assert captured["payload"]["stream"] is True
    assert captured["timeout"] == backend.cfg.nim_probe_timeout_s == 250
    assert backend.nim_pool.snapshot() == before
    assert "content" not in response.text and "secret" not in response.text
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_delete_key_is_busy_until_stable_request_finishes(tmp_path) -> None:
    backend, client, _ = make_app(tmp_path)
    leaf = backend.nim_pool._leaf(MODEL, 0)
    leaf.inflight = 1
    response = await client.post("/control/nim/settings", json={
        "action": "delete_key", "label": "account-1",
    })
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "configuration_busy"
    assert backend.nim_pool.keys == ["first-secret", "second-secret"]
    backend.nim_pool._release(MODEL, 0, leaf=leaf)
    response = await client.post("/control/nim/settings", json={
        "action": "delete_key", "label": "account-1",
    })
    assert response.status_code == 200
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_active_stream_delete_key_returns_409_and_release_uses_old_leaf(
    tmp_path,
) -> None:
    backend, client, _ = make_app(tmp_path)
    entered = asyncio.Event()
    release = asyncio.Event()

    class BlockingResponse:
        status_code = 200
        headers = {}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def aiter_bytes(self):
            yield b'data: {"choices":[{"delta":{"content":"private"}}]}\n\n'
            await release.wait()
            yield b"data: [DONE]\n\n"

    backend.nim_pool._client = type("Client", (), {
        "stream": lambda self, *args, **kwargs: BlockingResponse(),
        "aclose": lambda self: asyncio.sleep(0),
    })()
    response = await backend.nim_pool.forward({
        "model": MODEL, "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }, MODEL, None)
    body = response.body_iterator
    assert "private" in (await anext(body)).decode()
    entered.set()  # the first content chunk is already being consumed
    busy = await client.post("/control/nim/settings", json={
        "action": "delete_key", "label": "account-1",
    })
    assert busy.status_code == 409
    assert busy.json()["error"]["code"] == "configuration_busy"
    release.set()
    assert b"data: [DONE]" in await anext(body)
    with pytest.raises(StopAsyncIteration):
        await anext(body)
    assert backend.nim_pool._leaf(MODEL, 0).inflight == 0
    await body.aclose()
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_recovery_probe_blocks_key_mutation_and_stale_429_does_not_pollute(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = make_app(tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()

    async def measure(client, **kwargs):
        started.set()
        await release.wait()
        return {"ok": False, "http_status": 429, "error": "limited"}

    monkeypatch.setattr(probe, "measure_stream", measure)
    leaf = backend.nim_pool._leaf(MODEL, 0)
    leaf.rate_limit_state = "cooling"
    leaf.rate_limited_since_ts = time.time() - 10
    leaf.next_recovery_probe_ts = time.time() - 1
    task = asyncio.create_task(backend.nim_pool._recover_pair(MODEL, 0))
    await asyncio.wait_for(started.wait(), 1)
    busy = await client.post("/control/nim/settings", json={"action": "clear_keys"})
    assert busy.status_code == 409
    release.set()
    await task
    assert backend.nim_pool.keys == ["first-secret", "second-secret"]
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_delete_model_discards_old_probe_result(tmp_path, monkeypatch) -> None:
    backend, client, _ = make_app(tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()

    async def measure(client, **kwargs):
        started.set()
        await release.wait()
        return {
            "ok": True, "http_status": 200, "ttft_ms": 1, "elapsed_ms": 2,
            "completion_tokens": 1, "usage": {"completion_tokens": 1},
        }

    monkeypatch.setattr(probe, "measure_stream", measure)
    task = asyncio.create_task(backend._probe_model_once("nim", MODEL))
    await asyncio.wait_for(started.wait(), 1)
    response = await client.post("/control/nim/settings", json={
        "action": "delete_model", "model": MODEL,
    })
    assert response.status_code == 200, response.text
    assert MODEL not in backend.nim_pool.models
    release.set()
    # A deleted generation is consumed as a discarded result, never published.
    # The wrapper _probe_model still shields its parent polling cycle.
    await task
    assert MODEL not in backend._probes

    # Re-adding is a new generation too; an old success cannot restore health.
    await client.post("/control/nim/settings", json={
        "action": "add_model", "model": MODEL,
    })
    assert MODEL not in backend._probes
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_ordinary_monitor_probe_does_not_block_delete_key(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = make_app(tmp_path)
    assert backend.nim_pool._leaves == {}
    started = asyncio.Event()
    release = asyncio.Event()

    async def measure(client, **kwargs):
        started.set()
        await release.wait()
        return {"ok": False, "http_status": 429, "error": "limited"}

    monkeypatch.setattr(probe, "measure_stream", measure)
    task = asyncio.create_task(backend.nim_pool.probe_model(
        MODEL, {"messages": []}, session="monitor", timeout=10, max_tokens=32,
        account_test=False,
    ))
    try:
        await asyncio.wait_for(started.wait(), 1)
        # Automatic selection inspects every account but creates no idle leaves.
        assert set(backend.nim_pool._leaves) == {(MODEL, 0)}
        assert backend.nim_pool._leaves[MODEL, 0].inflight == 0
        response = await client.post("/control/nim/settings", json={
            "action": "delete_key", "label": "account-1",
        })
        assert response.status_code == 200, response.text
        assert backend.nim_pool.keys == ["second-secret"]
        assert backend.nim_pool._leaves == {}
    finally:
        release.set()
        outcome = await asyncio.wait_for(
            asyncio.gather(task, return_exceptions=True), 1,
        )
    assert outcome == [None] or isinstance(outcome[0], asyncio.CancelledError)
    assert all(
        leaf.rate_limit_state == "available"
        for leaf in backend.nim_pool._leaves.values()
    )
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_initial_health_probe_does_not_block_delete_model(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = make_app(tmp_path)

    async def measure(client, **kwargs):
        return {
            "ok": True, "http_status": 200, "ttft_ms": 1, "elapsed_ms": 2,
            "completion_tokens": 1, "usage": {"completion_tokens": 1},
        }

    monkeypatch.setattr(probe, "measure_stream", measure)
    await backend._probe_model_once("nim", MODEL)
    assert backend._probes[MODEL]["status"] == "healthy"
    assert set(backend.nim_pool._leaves) == {(MODEL, 0)}
    response = await client.post("/control/nim/settings", json={
        "action": "delete_model", "model": MODEL,
    })
    assert response.status_code == 200, response.text
    assert MODEL not in backend.nim_pool.models
    assert MODEL not in backend._probes
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_delete_key_only_checks_deleted_and_later_accounts(tmp_path) -> None:
    backend, client, _ = make_app(tmp_path, keys="one,two,three")
    earlier = backend.nim_pool._leaf(MODEL, 0)
    earlier.inflight = 1
    deleted = await client.post("/control/nim/settings", json={
        "action": "delete_key", "label": "account-2",
    })
    assert deleted.status_code == 200, deleted.text
    assert backend.nim_pool.keys == ["one", "three"]
    # Stable earlier state survives; shifted state follows its credential.
    assert backend.nim_pool._leaves[MODEL, 0] is earlier
    assert earlier.inflight == 1
    backend.nim_pool._release(MODEL, 0, leaf=earlier)

    later = backend.nim_pool._leaf(MODEL, 1)
    later.inflight = 1
    busy = await client.post("/control/nim/settings", json={
        "action": "delete_key", "label": "account-1",
    })
    assert busy.status_code == 409
    assert busy.json()["error"]["code"] == "configuration_busy"
    assert backend.nim_pool.keys == ["one", "three"]
    backend.nim_pool._release(MODEL, 1, leaf=later)
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_shifted_monitor_cancellation_clears_old_registry(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = make_app(tmp_path, keys="one,two,three")
    started = asyncio.Event()

    async def measure(client, **kwargs):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(probe, "measure_stream", measure)
    task = asyncio.create_task(backend.nim_pool.probe_model(
        MODEL, {"messages": []}, session="shifted-monitor", timeout=10,
        max_tokens=32, pinned=2,
    ))
    await asyncio.wait_for(started.wait(), 1)
    assert backend.nim_pool._probe_inflight == {(MODEL, 2): 1}
    response = await client.post("/control/nim/settings", json={
        "action": "delete_key", "label": "account-1",
    })
    assert response.status_code == 200, response.text
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 1)
    assert backend.nim_pool._probe_inflight == {}
    assert backend.nim_pool._probe_tasks == {}
    assert backend.nim_pool._account_test_inflight == {}
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_delete_key_remaps_cooldown_and_recovery_to_new_alias(tmp_path) -> None:
    backend, client, _ = make_app(tmp_path, keys="one,two,three")
    earlier = backend.nim_pool._leaf(MODEL, 0)
    earlier.rate_limit_state = "cooling"
    shifted = backend.nim_pool._leaf(MODEL, 2)
    shifted.rate_limit_state = "persistent"
    shifted.rate_limited_since_ts = time.time() - 50000
    shifted.next_recovery_probe_ts = time.time() + 600
    removed = backend.nim_pool._leaf(MODEL, 1)
    removed.rate_limit_state = "cooling"

    response = await client.post("/control/nim/settings", json={
        "action": "delete_key", "label": "account-2",
    })
    assert response.status_code == 200, response.text
    assert backend.nim_pool.keys == ["one", "three"]
    assert backend.nim_pool._leaves == {
        (MODEL, 0): earlier,
        (MODEL, 1): shifted,
    }
    assert shifted.rate_limit_state == "persistent"
    state = backend.nim_pool.snapshot()["models_state"][MODEL]["accounts"]
    assert state["account-1"]["rate_limit_state"] == "cooling"
    assert state["account-2"]["rate_limit_state"] == "persistent"
    assert "account-3" not in state
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_settings_cancellation_and_parent_cancellation_remain_distinct(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = make_app(tmp_path)
    started = asyncio.Event()

    async def blocked_probe(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(backend.nim_pool, "probe_model", blocked_probe)
    configured_cycle = asyncio.create_task(backend._probe_model("nim", MODEL))
    await asyncio.wait_for(started.wait(), 1)
    response = await client.post("/control/nim/settings", json={
        "action": "delete_model", "model": MODEL,
    })
    assert response.status_code == 200, response.text
    await asyncio.wait_for(configured_cycle, 1)
    assert not configured_cycle.cancelled()
    assert MODEL not in backend._probes

    started.clear()
    closing_cycle = asyncio.create_task(backend._probe_model("nim", MODEL))
    await asyncio.wait_for(started.wait(), 1)
    closing_cycle.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing_cycle
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_old_429_cannot_pollute_replacement_key(tmp_path, monkeypatch) -> None:
    backend, client, _ = make_app(tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()

    async def measure(client, **kwargs):
        started.set()
        await release.wait()
        return {"ok": False, "http_status": 429, "error": "limited"}

    monkeypatch.setattr(probe, "measure_stream", measure)
    task = asyncio.create_task(backend.nim_pool.probe_model(
        MODEL, {"messages": []}, session="test", timeout=10, max_tokens=32,
    ))
    await asyncio.wait_for(started.wait(), 1)
    # Append is safe while an older account probe is active; its 429 is stale.
    response = await client.post("/control/nim/settings", json={
        "action": "add_key", "key": "replacement-secret",
    })
    assert response.status_code == 200
    release.set()
    await task
    assert all(
        leaf.rate_limit_state == "available"
        for leaf in backend.nim_pool._leaves.values()
    )
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["clear_keys", "delete_model"])
async def test_waiting_probe_rechecks_configuration_after_delete(
    tmp_path, monkeypatch, action,
) -> None:
    """A probe that has not registered yet cannot slip past a deletion."""
    backend, client, _ = make_app(tmp_path)
    calls = []

    async def measure(client, **kwargs):
        calls.append(kwargs)
        return {"ok": True, "http_status": 200}

    monkeypatch.setattr(probe, "measure_stream", measure)
    lock_acquired = asyncio.Event()
    release_lock = asyncio.Event()
    original_lock = backend.nim_pool._config_lock

    class PausedLock:
        calls = 0

        def locked(self):
            return original_lock.locked()

        async def __aenter__(self):
            type(self).calls += 1
            if type(self).calls == 1:
                lock_acquired.set()
                await release_lock.wait()
            return await original_lock.__aenter__()

        async def __aexit__(self, *args):
            return await original_lock.__aexit__(*args)

    monkeypatch.setattr(backend.nim_pool, "_config_lock", PausedLock())
    task = asyncio.create_task(backend.nim_pool.probe_model(
        MODEL, {"messages": []}, session="waiting", timeout=10, max_tokens=32,
    ))
    await asyncio.wait_for(lock_acquired.wait(), 1)
    assert not task.done()
    payload = {"action": action}
    if action == "delete_model":
        payload["model"] = MODEL
    delete_task = asyncio.create_task(backend.update_nim_settings(payload))
    snapshot = await asyncio.wait_for(delete_task, 1)
    release_lock.set()
    assert snapshot["managed"] is True
    _, result = await asyncio.wait_for(task, 1)
    assert calls == []
    assert result["ok"] is False
    assert result["error"] == "NIM API account or model is not configured"
    await backend.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_waiting_pinned_forward_rechecks_cleared_accounts(
    tmp_path, monkeypatch,
) -> None:
    """A pinned request waiting for the config lock cannot use a stale index."""
    backend, client, _ = make_app(tmp_path)
    lock_acquired = asyncio.Event()
    release_lock = asyncio.Event()
    original_lock = backend.nim_pool._config_lock

    class PausedLock:
        calls = 0

        def locked(self):
            return original_lock.locked()

        async def __aenter__(self):
            type(self).calls += 1
            if type(self).calls == 1:
                lock_acquired.set()
                await release_lock.wait()
            return await original_lock.__aenter__()

        async def __aexit__(self, *args):
            return await original_lock.__aexit__(*args)

    monkeypatch.setattr(backend.nim_pool, "_config_lock", PausedLock())
    task = asyncio.create_task(backend.nim_pool.forward({
        "model": f"{MODEL}@account-2", "messages": [], "stream": True,
    }, MODEL, 1))
    await asyncio.wait_for(lock_acquired.wait(), 1)
    assert not task.done()
    delete_task = asyncio.create_task(
        backend.update_nim_settings({"action": "clear_keys"}),
    )
    snapshot = await asyncio.wait_for(delete_task, 1)
    release_lock.set()
    assert snapshot["keys"] == []
    with pytest.raises(OpenAIError) as exc:
        await asyncio.wait_for(task, 1)
    assert exc.value.status_code == 404
    assert exc.value.code == "model_not_found"
    await backend.close()
    await client.aclose()
