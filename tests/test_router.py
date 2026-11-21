from __future__ import annotations

import json
import time
from typing import Any

import httpx
import pytest

from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai import nim_pool
from nim_openai.nim_pool import NimKeyPool, load_api_keys, parse_api_keys
from nim_openai.router import RouterBackend, discover_instances, session_key
from nim_openai.server import create_app


def make_instance(root: Any, name: str, port: int) -> None:
    d = root / "instances" / name
    d.mkdir(parents=True, exist_ok=True)
    (d / "env").write_text(
        f"NIM_INSTANCE={name}\nNIM_PORT={port}\n"
        f"NIM_NODE_LABEL=\"{name}\"\n",
        encoding="utf-8",
    )


def test_discover_instances(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    result = discover_instances(str(tmp_path / "instances"))
    assert result["kimi-k3.1-pro-ph01"]["port"] == "8000"
    assert result["kimi-k3.1-pro-ph01"]["node"] == "kimi-k3.1-pro-ph01"
    assert result["kimi-k3.1-pro-ph01"]["node_id"] == "ph01"
    assert result["kimi-k3.1-pro-ph01"]["model"] == "playground/moonshotai/kimi-k3.1-pro"
    assert result["kimi-k3.1-pro-ph01"]["url"] == "http://127.0.0.1:8000"


def test_discover_new_model_directory(tmp_path) -> None:
    make_instance(tmp_path, "ph01__glm-5-3-flash", 7901)
    entry = discover_instances(str(tmp_path / "instances"))["ph01__glm-5-3-flash"]
    assert entry["node_id"] == "ph01"
    assert entry["model"] == "playground/z-ai/glm-5-3-flash"


def test_discover_instances_missing_dir(tmp_path) -> None:
    assert discover_instances(str(tmp_path / "nope")) == {}


@pytest.mark.asyncio
async def test_models_route_independently_and_pinned_sse_keeps_name(tmp_path) -> None:
    for node, port in (("ph01", 7901), ("vietnam01", 7902)):
        make_instance(tmp_path, f"{node}__step-5-preview", port)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    router._health_cache = {
        name: (True, time.monotonic()) for name in router.instances
    }
    first, _ = await router._select({
        "model": "playground/stepfun-ai/step-5-preview",
        "messages": [{"role": "user", "content": "one"}],
    })
    second, _ = await router._select({
        "model": "playground/stepfun-ai/step-5-preview",
        "messages": [{"role": "user", "content": "two"}],
    })
    assert {first, second} == {"ph01__step-5-preview", "vietnam01__step-5-preview"}
    assert sum(router._inflight.values()) == 2
    pinned, entry = await router._select({
        "model": "playground/stepfun-ai/step-5-preview@ph01",
        "messages": [{"role": "user", "content": "one"}],
    })
    assert pinned == "ph01__step-5-preview" and entry["port"] == "7901"
    assert router._inflight[pinned] == 1  # selection-only check; proxy counts pinned traffic
    assert 'data: {"model":"playground/stepfun-ai/step-5-preview@ph01"}\n' in router_module_bytes(
        b'data: {"model":"stepfun-ai/step-5-preview"}\n\n',
        "playground/stepfun-ai/step-5-preview@ph01",
    )


def router_module_bytes(chunk: bytes, model: str) -> str:
    from nim_openai.router import _restore_stream_model

    return _restore_stream_model(chunk, model).decode()


@pytest.mark.asyncio
async def test_missing_model_returns_503_without_cross_model_failover(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    with pytest.raises(OpenAIError) as exc:
        await router._select({
            "model": "playground/stepfun-ai/step-5-preview",
            "messages": [{"role": "user", "content": "one"}],
        })
    assert exc.value.status_code == 503
    assert exc.value.code == "no_instances"


@pytest.mark.asyncio
async def test_full_model_group_round_robins_and_releases(tmp_path) -> None:
    make_instance(tmp_path, "ph01__step-5-preview", 7911)
    make_instance(tmp_path, "vietnam01__step-5-preview", 7912)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    router._health_cache = {
        name: (True, time.monotonic()) for name in router.instances
    }
    body = {
        "model": "playground/stepfun-ai/step-5-preview",
        "messages": [{"role": "user", "content": "one"}],
    }
    chosen = []
    for _ in range(5):
        name, _ = await router._select(body)
        chosen.append(name)
        router._affinity.clear()
    assert chosen[-1] in chosen[:2]
    assert sum(router._inflight.values()) == 5
    for name in set(chosen):
        while router._inflight[name]:
            router._release(name)
    assert sum(router._inflight.values()) == 0


def test_default_and_unknown_routing(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    assert router._route("playground/moonshotai/kimi-k3.1-pro")[0] == "kimi-k3.1-pro-ph01"
    assert router._route("playground/moonshotai/kimi-k3.1-pro@ph01")[0] == "kimi-k3.1-pro-ph01"
    with pytest.raises(OpenAIError) as exc:
        router._route("playground/moonshotai/kimi-k3.1-pro@mars01")
    assert exc.value.status_code == 404
    assert "model_not_found" in exc.value.to_dict()["error"]["code"]


def test_router_client_has_wrapper_timeouts(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
        connect_timeout=15.0,
        read_timeout=300.0,
    )
    router = RouterBackend(cfg)
    client = router._get_client()
    assert client.timeout.read == 300.0
    assert client.timeout.connect == 15.0


class FakeHTTPResponse:
    def __init__(self, status_code: int = 200, payload: Any = None, text: str = "") -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = text

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("not json")
        return self._payload


class FakeStreamResponse:
    def __init__(self, status_code: int = 200, chunks: tuple[bytes, ...] = (), payload: Any = None) -> None:
        self.status_code = status_code
        self._chunks = chunks
        self._payload = payload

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


class FakeClient:
    """Mimics the slice of httpx.AsyncClient the router uses."""

    def __init__(self, responses: dict[str, Any]) -> None:
        self.responses = responses
        self.stream_calls: list[tuple[str, Any, dict | None]] = []
        self.post_calls: list[tuple[str, Any, dict | None]] = []
        self.get_calls: list[str] = []

    def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None) -> FakeStreamResponse:
        self.stream_calls.append(
            (json.get("model") if isinstance(json, dict) else json, json, headers)
        )
        return self.responses[url]

    async def post(self, url: str, json: Any = None, headers: dict | None = None) -> FakeHTTPResponse:
        self.post_calls.append((url, json, headers))
        return self.responses[url]

    async def get(self, url: str, timeout: float | None = None) -> FakeHTTPResponse:
        self.get_calls.append(url)
        result = self.responses[url]
        if isinstance(result, Exception):
            raise result
        return result


URL = "http://127.0.0.1:8000/v1/chat/completions"
NIM_URL = "https://integrate.api.nvidia.com/v1/chat/completions"


def make_router_app(
    tmp_path, monkeypatch, responses: dict[str, Any], api_keys: str = ""
) -> tuple[RouterBackend, httpx.AsyncClient, FakeClient]:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    keys_file = tmp_path / "keys.env"
    keys_file.write_text(f"NIM_API_KEYS={api_keys}\n", encoding="utf-8")
    fake = FakeClient(responses)
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(keys_file),
    )
    backend = RouterBackend(cfg)
    app = create_app(cfg, backend=backend)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    return backend, client, fake


@pytest.mark.asyncio
async def test_models_lists_instances(tmp_path, monkeypatch) -> None:
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {})
    r = await client.get("/v1/models")
    assert r.status_code == 200
    data = r.json()["data"]
    assert [m["id"] for m in data] == ["playground/moonshotai/kimi-k3.1-pro", "playground/moonshotai/kimi-k3.1-pro@ph01"]
    assert data[0]["owned_by"] == "playground"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_unknown_model_is_openai_error(tmp_path, monkeypatch) -> None:
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {})
    body = {"model": "playground/moonshotai/kimi-k3.1-pro@mars01", "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 404
    err = r.json()["error"]
    assert err["code"] == "model_not_found"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_forwarded_without_rewrite(tmp_path, monkeypatch) -> None:
    ok = FakeHTTPResponse(200, {"id": "1", "object": "chat.completion", "usage": {"total_tokens": 7}})
    backend, client, fake = make_router_app(tmp_path, monkeypatch, {
        URL: ok, "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
    })
    # default name must reach the wrapper byte-for-byte: no rewrite
    body = {"model": "playground/moonshotai/kimi-k3.1-pro", "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    assert fake.post_calls[0][0] == URL
    assert fake.post_calls[0][1]["model"] == "playground/moonshotai/kimi-k3.1-pro"
    assert backend.routing_metrics()["inflight"]["kimi-k3.1-pro-ph01"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_passthrough(tmp_path, monkeypatch) -> None:
    sse = FakeStreamResponse(200, (b"data: {\"delta\":\"a\"}\n\n", b"data: [DONE]\n\n"))
    backend, client, fake = make_router_app(tmp_path, monkeypatch, {URL: sse})
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro@ph01",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")
    assert b"data: [DONE]\n\n" in r.content
    assert fake.stream_calls[0][0] == "playground/moonshotai/kimi-k3.1-pro"
    assert backend.routing_metrics()["inflight"]["kimi-k3.1-pro-ph01"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_upstream_error_forwarded(tmp_path, monkeypatch) -> None:
    err = FakeStreamResponse(429, (b"", ), {"error": {"message": "capacity"}})
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {URL: err})
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro@ph01",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 429
    assert r.json()["error"]["message"] == "capacity"
    await client.aclose()
    await backend.close()


# -- NIM API-key pool ------------------------------------------------------


def test_parse_api_keys_dedupes_and_strips() -> None:
    assert parse_api_keys(' a , b ,a,  , "c" ') == ["a", "b", "c"]
    assert parse_api_keys("") == []
    assert parse_api_keys('"k1,k2"') == ["k1", "k2"]


def test_load_api_keys_reads_env_file(tmp_path) -> None:
    env = tmp_path / ".env"
    env.write_text('# comment\nOTHER=1\nNIM_API_KEYS="k1, k2,k1"\n', encoding="utf-8")
    assert load_api_keys(env) == ["k1", "k2"]
    assert load_api_keys(tmp_path / "missing.env") == []


def test_pool_resolve_routes_and_pins(tmp_path) -> None:
    cfg = Config()
    pool = NimKeyPool(cfg, ["k1", "k2", "k3"])
    assert pool.resolve("nim/z-ai/glm-5.3-flash") == ("nim/z-ai/glm-5.3-flash", None)
    assert pool.resolve("nim/z-ai/glm-5.3-flash@account-2") == ("nim/z-ai/glm-5.3-flash", 1)
    assert pool.resolve("playground/moonshotai/kimi-k3.1-pro") is None
    # removed upstream models belong to no pool and fall through
    assert pool.resolve("nim/deepseek-ai/deepseek-v4.1-flash") is None
    with pytest.raises(OpenAIError):
        pool.resolve("nim/z-ai/glm-5.3-flash@account-9")
    with pytest.raises(OpenAIError):
        pool.resolve("nim/z-ai/glm-5.3-flash@nope")
    empty = NimKeyPool(cfg, [])
    with pytest.raises(OpenAIError) as exc:
        empty.resolve("nim/z-ai/glm-5.3-flash")
    assert exc.value.status_code == 404
    assert "model_not_found" in exc.value.to_dict()["error"]["code"]


@pytest.mark.asyncio
async def test_pool_auto_select_least_loaded_then_sticky(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(nim_pool, "NIM_MODELS", (
        "nim/z-ai/glm-5.3-flash", "nim/deepseek-ai/deepseek-v4.1-flash",
    ))
    pool = NimKeyPool(Config(router_affinity_ttl_s=300), ["k1", "k2"])
    assert await pool._auto_select("nim/z-ai/glm-5.3-flash", "sess-1") == 0
    # the same session sticks even when its account is busy
    pool._leaf("nim/z-ai/glm-5.3-flash", 0).inflight = 5
    assert await pool._auto_select("nim/z-ai/glm-5.3-flash", "sess-1") == 0
    # a fresh session picks the least-loaded account
    assert await pool._auto_select("nim/z-ai/glm-5.3-flash", "sess-2") == 1
    # stickiness is tracked per model with the same session hash
    assert await pool._auto_select("nim/deepseek-ai/deepseek-v4.1-flash", "sess-1") == 0
    await pool.close()


@pytest.mark.asyncio
async def test_pool_sticky_expires_after_affinity_ttl(monkeypatch) -> None:
    clock = [100.0]
    monkeypatch.setattr(nim_pool.time, "monotonic", lambda: clock[0])
    pool = NimKeyPool(Config(router_affinity_ttl_s=300), ["k1", "k2"])
    assert await pool._auto_select("nim/z-ai/glm-5.3-flash", "sess-1") == 0
    clock[0] = 399.0
    assert await pool._auto_select("nim/z-ai/glm-5.3-flash", "sess-1") == 0
    pool._leaf("nim/z-ai/glm-5.3-flash", 0).inflight = 2
    pool._leaf("nim/z-ai/glm-5.3-flash", 1).inflight = 1
    clock[0] = 401.0
    assert await pool._auto_select("nim/z-ai/glm-5.3-flash", "sess-1") == 1
    assert pool._leaf("nim/z-ai/glm-5.3-flash", 0).routes == 1
    assert pool._leaf("nim/z-ai/glm-5.3-flash", 0).sticky == 1
    assert pool._leaf("nim/z-ai/glm-5.3-flash", 1).routes == 1
    await pool.close()


@pytest.mark.asyncio
async def test_router_forwards_to_nim_api_with_key(tmp_path, monkeypatch) -> None:
    ok = FakeHTTPResponse(200, {
        "id": "1", "object": "chat.completion",
        "usage": {"prompt_tokens": 10, "completion_tokens": 5,
                  "prompt_tokens_details": {"cached_tokens": 4}},
    })
    backend, client, fake = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: ok}, api_keys="k1,k2"
    )
    body = {
        "model": "nim/z-ai/glm-5.3-flash@account-2",
        "messages": [{"role": "user", "content": "hi"}],
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    url, payload, headers = fake.post_calls[0]
    assert url == NIM_URL
    assert payload["model"] == "z-ai/glm-5.3-flash"  # public provider prefix stripped
    assert headers["authorization"] == "Bearer k2"
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 1)
    assert leaf.requests == 1 and leaf.errors == 0
    assert leaf.prompt == 10 and leaf.completion == 5 and leaf.cached == 4
    assert leaf.inflight == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_router_streams_nim_api_and_counts_usage(tmp_path, monkeypatch) -> None:
    sse = FakeStreamResponse(200, (
        b'data: {"usage": {"prompt_tokens": 7, "completion_tokens": 9}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, fake = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: sse}, api_keys="k1"
    )
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")
    assert b"data: [DONE]\n\n" in r.content
    _, payload, headers = fake.stream_calls[0]
    assert payload["model"] == "z-ai/glm-5.3-flash"
    assert headers["authorization"] == "Bearer k1"
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.completion == 9 and leaf.prompt == 7
    assert leaf.requests == 1 and leaf.errors == 0 and leaf.inflight == 0
    assert leaf.routes == 1
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_stream_error_forwarded_without_failover(tmp_path, monkeypatch) -> None:
    err = FakeStreamResponse(429, (b"",), {"error": {"message": "rate limited"}})
    backend, client, fake = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: err}, api_keys="k1,k2"
    )
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 429
    assert r.json()["error"]["message"] == "rate limited"
    assert len(fake.stream_calls) == 1  # never retried on another account
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.requests == 1 and leaf.errors == 1 and leaf.inflight == 0
    assert leaf.last_error == "rate limited"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_non_stream_error_forwarded(tmp_path, monkeypatch) -> None:
    err = FakeHTTPResponse(402, {"error": {"message": "insufficient credits"}})
    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: err}, api_keys="k1"
    )
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 402
    assert r.json()["error"]["message"] == "insufficient credits"
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.errors == 1
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_pinned_error_never_tries_another_account(tmp_path, monkeypatch) -> None:
    err = FakeHTTPResponse(500, {"error": {"message": "upstream unavailable"}})
    backend, client, fake = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: err}, api_keys="k1,k2"
    )
    r = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash@account-2",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert r.status_code == 500
    assert r.json()["error"]["message"] == "upstream unavailable"
    assert len(fake.post_calls) == 1
    assert fake.post_calls[0][2]["authorization"] == "Bearer k2"
    state = backend.nim_pool.snapshot()["models_state"]["nim/z-ai/glm-5.3-flash"]["accounts"]
    assert state["account-2"]["requests_total"] == 1
    assert state["account-2"]["errors_total"] == 1
    assert state["account-1"]["requests_total"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_unknown_nim_account_is_model_not_found(tmp_path, monkeypatch) -> None:
    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {}, api_keys="k1"
    )
    body = {
        "model": "nim/z-ai/glm-5.3-flash@account-5",
        "messages": [{"role": "user", "content": "hi"}],
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "model_not_found"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_models_and_health_include_nim_pool(tmp_path, monkeypatch) -> None:
    ok = FakeHTTPResponse(200, {"ok": True})
    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {"http://127.0.0.1:8000/health": ok},
        api_keys="k1,k2",
    )
    r = await client.get("/v1/models")
    ids = [m["id"] for m in r.json()["data"]]
    assert ids[0] == "playground/moonshotai/kimi-k3.1-pro"
    assert "nim/z-ai/glm-5.3-flash" in ids
    assert "nim/z-ai/glm-5.3-flash@account-2" in ids
    assert len(ids) == 1 + 1 + 1 * 3  # instance + generic + 1 model x (1 + 2 pins)
    r = await client.get("/health")
    nim = r.json()["nim"]
    assert nim["configured"] is True and nim["accounts"] == 2
    assert nim["models"] == ["nim/z-ai/glm-5.3-flash"]
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_metrics_expose_nim_accounts_without_keys(tmp_path, monkeypatch) -> None:
    ok = FakeHTTPResponse(200, {
        "id": "1", "object": "chat.completion",
        "usage": {"prompt_tokens": 3, "completion_tokens": 2},
    })
    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: ok}, api_keys="secret-a,secret-b"
    )
    await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    })
    r = await client.get("/metrics")
    data = r.json()["routing"]["nim"]
    assert data["configured"] is True and data["accounts"] == 2
    st = data["models_state"]["nim/z-ai/glm-5.3-flash"]["accounts"]["account-1"]
    assert st["requests_total"] == 1 and st["inflight"] == 0
    assert "secret-a" not in r.text and "secret-b" not in r.text
    await client.aclose()
    await backend.close()


def healthy_router(tmp_path, monkeypatch, responses: dict[str, Any]) -> RouterBackend:
    for name, port in (("kimi-k3.1-pro-ph01", 8000), ("kimi-k3.1-pro-vietnam01", 8001)):
        make_instance(tmp_path, name, port)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    fake = FakeClient(responses)
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    return router


@pytest.mark.asyncio
async def test_auto_route_skips_unhealthy_instances_and_stale_affinity(tmp_path, monkeypatch) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(503, {"ok": False}),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    router._affinity[(model, session_key({"messages": [{"role": "user", "content": "one"}]}))] = (
        "kimi-k3.1-pro-ph01", time.monotonic(),
    )
    chosen, _ = await router._select({
        "model": model, "messages": [{"role": "user", "content": "one"}],
    })
    assert chosen == "kimi-k3.1-pro-vietnam01"
    assert router._inflight == {"kimi-k3.1-pro-ph01": 0, "kimi-k3.1-pro-vietnam01": 1}


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [
    FakeHTTPResponse(503, {"ok": False}),
    ConnectionError("connect refused"),
])
async def test_auto_route_returns_503_when_every_instance_is_unhealthy(
    tmp_path, monkeypatch, response,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": response,
        "http://127.0.0.1:8001/health": ConnectionError("connect refused"),
    })
    with pytest.raises(OpenAIError) as exc:
        await router._select({
            "model": "playground/moonshotai/kimi-k3.1-pro",
            "messages": [{"role": "user", "content": "one"}],
        })
    assert exc.value.status_code == 503
    assert exc.value.code == "no_healthy_instances"
    assert sum(router._inflight.values()) == 0
    # A failure is never cached: a wrapper that becomes healthy is visible
    # on the next request rather than after a recovery delay.
    router._get_client().responses["http://127.0.0.1:8000/health"] = FakeHTTPResponse(200, {"ok": True})
    router._get_client().responses["http://127.0.0.1:8001/health"] = FakeHTTPResponse(200, {"ok": True})
    chosen, _ = await router._select({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "one"}],
    })
    assert chosen in router.instances


@pytest.mark.asyncio
async def test_auto_route_recovers_after_health_probe_and_uses_cache(tmp_path, monkeypatch) -> None:
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "one"}],
    }
    first, _ = await router._select(body)
    second, _ = await router._select(body)
    assert first == second == "kimi-k3.1-pro-ph01"
    fake = router._get_client()
    router.instances["kimi-k3.1-pro-vietnam01"]["url"] = "http://127.0.0.1:9999"
    await router._select(body)  # both probes still hit the five-second cache
    assert len(fake.get_calls) == 2


@pytest.mark.asyncio
async def test_expired_health_success_is_removed_when_probe_fails(tmp_path, monkeypatch) -> None:
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    router._health_cache = {
        "kimi-k3.1-pro-ph01": (True, time.monotonic() - 6),
        "kimi-k3.1-pro-vietnam01": (True, time.monotonic() - 6),
    }
    fake = router._get_client()
    fake.responses["http://127.0.0.1:8000/health"] = ConnectionError("connect refused")
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "one"}],
    }
    chosen, _ = await router._select(body)
    assert chosen == "kimi-k3.1-pro-vietnam01"
    assert "kimi-k3.1-pro-ph01" not in router._health_cache


@pytest.mark.asyncio
async def test_lifecycle_control_hides_and_rejects_models(tmp_path, monkeypatch) -> None:
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {})
    disabled = {
        "models": {
            "playground/moonshotai/kimi-k3.1-pro": {
                "state": "disabled",
                "nodes": {"kimi-k3.1-pro-ph01": "unavailable"},
            }
        }
    }
    response = await client.post("/control/lifecycle", json=disabled)
    assert response.status_code == 200
    models = await client.get("/v1/models")
    assert models.json()["data"] == []
    call = await client.post(
        "/v1/chat/completions",
        json={
            "model": "playground/moonshotai/kimi-k3.1-pro",
            "messages": [{"role": "user", "content": "hi"}],
        },
    )
    assert call.status_code == 503
    assert call.json()["error"]["code"] == "model_disabled"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_lifecycle_ready_only_exposes_ready_nodes(tmp_path, monkeypatch) -> None:
    make_instance(tmp_path, "ph01__step-5-preview", 7911)
    make_instance(tmp_path, "vietnam01__step-5-preview", 7912)
    keys = tmp_path / "keys.env"
    keys.write_text("NIM_API_KEYS=\n", encoding="utf-8")
    backend = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(keys),
    ))
    backend._health_cache = {
        name: (True, time.monotonic()) for name in backend.instances
    }
    payload = {
        "models": {
            "playground/stepfun-ai/step-5-preview": {
                "state": "ready",
                "nodes": {
                    "ph01__step-5-preview": "ready",
                    "vietnam01__step-5-preview": "unavailable",
                },
            }
        }
    }
    backend.apply_lifecycle(payload)
    chosen, _ = await backend._select({
        "model": "playground/stepfun-ai/step-5-preview",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert chosen == "ph01__step-5-preview"
    with pytest.raises(OpenAIError) as exc:
        await backend._select({
            "model": "playground/stepfun-ai/step-5-preview@vietnam01",
            "messages": [{"role": "user", "content": "hi"}],
        })
    assert exc.value.code == "no_healthy_instances"
    entry_ids = [m["id"] for m in await backend.models()]
    assert "playground/stepfun-ai/step-5-preview@vietnam01" not in entry_ids
    await backend.close()


def test_failure_signature_counts_same_error_and_resets_on_success(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    name = "kimi-k3.1-pro-ph01"
    for _ in range(3):
        router._note_route_result(
            name, False, status_code=502, error="could not mint hCaptcha token",
        )
    failure = router.routing_metrics()["instance_failures"][name]
    assert failure["consecutive"] == 3
    assert failure["category"] == "captcha"
    assert failure["signature"] == "captcha"
    router._note_route_result(name, True)
    failure = router.routing_metrics()["instance_failures"][name]
    assert failure["consecutive"] == 0
    assert failure["last_success_age_s"] is not None


@pytest.mark.asyncio
async def test_router_loads_last_lifecycle_state_file(tmp_path) -> None:
    make_instance(tmp_path, "ph01__step-5-preview", 7911)
    state_file = tmp_path / "router-state.json"
    state_file.write_text(json.dumps({
        "models": {
            "playground/stepfun-ai/step-5-preview": {
                "state": "disabled",
                "nodes": {"ph01__step-5-preview": "unavailable"},
            }
        }
    }), encoding="utf-8")
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
        router_lifecycle_state=str(state_file),
    ))
    assert await router.models() == []
    with pytest.raises(OpenAIError) as exc:
        await router._select({
            "model": "playground/stepfun-ai/step-5-preview",
            "messages": [{"role": "user", "content": "hi"}],
        })
    assert exc.value.code == "model_disabled"
    await router.close()


@pytest.mark.asyncio
async def test_draining_model_returns_draining_code(tmp_path, monkeypatch) -> None:
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {})
    backend.apply_lifecycle({
        "models": {
            "playground/moonshotai/kimi-k3.1-pro": {
                "state": "draining",
                "nodes": {"kimi-k3.1-pro-ph01": "unavailable"},
            }
        }
    })
    r = await client.post("/v1/chat/completions", json={
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "model_draining"
    await client.aclose()
    await backend.close()


def test_failure_window_expires_even_when_signature_is_unchanged(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    name = "kimi-k3.1-pro-ph01"
    router._failure_state[name] = {
        "signature": "captcha",
        "category": "captcha",
        "detail": "old",
        "consecutive": 2,
        "failure_started_ts": time.time() - 700,
        "last_failure_ts": time.time() - 650,
        "last_success_ts": None,
    }
    router._note_route_result(
        name, False, status_code=502, error="could not mint hCaptcha token",
    )
    failure = router.routing_metrics()["instance_failures"][name]
    assert failure["consecutive"] == 1
    assert failure["failure_age_s"] < 5


def test_sse_error_is_exposed_as_failure_text(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    chunk = b'data: {"error":{"message":"captcha required"}}\n\n'
    assert "captcha required" in (router._observe_sse(chunk) or "")


@pytest.mark.asyncio
async def test_published_managed_state_fails_closed_for_absent_model(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    state_file = tmp_path / "router-state.json"
    state_file.write_text(json.dumps({"version": 1, "models": {}}), encoding="utf-8")
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
        router_lifecycle_state=str(state_file),
    ))
    assert await router.models() == []
    with pytest.raises(OpenAIError) as exc:
        await router._select({
            "model": "playground/moonshotai/kimi-k3.1-pro",
            "messages": [{"role": "user", "content": "hi"}],
        })
    assert exc.value.code == "model_disabled"
    await router.close()


def test_failure_signature_is_stable_across_request_stages(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    name = "kimi-k3.1-pro-ph01"
    for stage in ("request", "stream", "stream_request"):
        router._note_route_result(
            name, False, status_code=502,
            error="could not mint hCaptcha token", stage=stage,
        )
    failure = router._failure_state[name]
    assert failure["signature"] == "captcha"
    assert failure["consecutive"] == 3
    router._note_route_result(name, True)
    assert router._failure_state[name]["consecutive"] == 0
