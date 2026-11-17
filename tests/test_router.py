from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai import nim_pool
from nim_openai.nim_pool import NimKeyPool, load_api_keys, parse_api_keys
from nim_openai.router import RouterBackend, discover_instances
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
    assert result["kimi-k3.1-pro-ph01"]["url"] == "http://127.0.0.1:8000"


def test_discover_instances_missing_dir(tmp_path) -> None:
    assert discover_instances(str(tmp_path / "nope")) == {}


def test_default_and_unknown_routing(tmp_path) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    assert router._route("kimi-k3.1-pro")[0] == "kimi-k3.1-pro-ph01"
    assert router._route("kimi-k3.1-pro-ph01")[0] == "kimi-k3.1-pro-ph01"
    with pytest.raises(OpenAIError) as exc:
        router._route("kimi-k3.1-pro-mars01")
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

    def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None) -> FakeStreamResponse:
        self.stream_calls.append(
            (json.get("model") if isinstance(json, dict) else json, json, headers)
        )
        return self.responses[url]

    async def post(self, url: str, json: Any = None, headers: dict | None = None) -> FakeHTTPResponse:
        self.post_calls.append((url, json, headers))
        return self.responses[url]

    async def get(self, url: str) -> FakeHTTPResponse:
        return self.responses[url]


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
    assert [m["id"] for m in data] == ["kimi-k3.1-pro", "kimi-k3.1-pro-ph01"]
    assert data[0]["owned_by"] == "auto"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_unknown_model_is_openai_error(tmp_path, monkeypatch) -> None:
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {})
    body = {"model": "kimi-k3.1-pro-mars01", "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 404
    err = r.json()["error"]
    assert err["code"] == "model_not_found"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_forwarded_without_rewrite(tmp_path, monkeypatch) -> None:
    ok = FakeHTTPResponse(200, {"id": "1", "object": "chat.completion", "usage": {"total_tokens": 7}})
    backend, client, fake = make_router_app(tmp_path, monkeypatch, {URL: ok})
    # default name must reach the wrapper byte-for-byte: no rewrite
    body = {"model": "kimi-k3.1-pro", "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    assert fake.post_calls[0][0] == URL
    assert fake.post_calls[0][1]["model"] == "kimi-k3.1-pro"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_passthrough(tmp_path, monkeypatch) -> None:
    sse = FakeStreamResponse(200, (b"data: {\"delta\":\"a\"}\n\n", b"data: [DONE]\n\n"))
    backend, client, fake = make_router_app(tmp_path, monkeypatch, {URL: sse})
    body = {
        "model": "kimi-k3.1-pro-ph01",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")
    assert b"data: [DONE]\n\n" in r.content
    assert fake.stream_calls[0][0] == "kimi-k3.1-pro-ph01"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_upstream_error_forwarded(tmp_path, monkeypatch) -> None:
    err = FakeStreamResponse(429, (b"", ), {"error": {"message": "capacity"}})
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {URL: err})
    body = {
        "model": "kimi-k3.1-pro-ph01",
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
    assert pool.resolve("z-ai/glm-5.3-flash") == ("z-ai/glm-5.3-flash", None)
    assert pool.resolve("z-ai/glm-5.3-flash@account-2") == ("z-ai/glm-5.3-flash", 1)
    assert pool.resolve("kimi-k3.1-pro") is None
    # removed upstream models belong to no pool and fall through
    assert pool.resolve("deepseek-ai/deepseek-v4.1-flash") is None
    with pytest.raises(OpenAIError):
        pool.resolve("z-ai/glm-5.3-flash@account-9")
    with pytest.raises(OpenAIError):
        pool.resolve("z-ai/glm-5.3-flash@nope")
    empty = NimKeyPool(cfg, [])
    with pytest.raises(OpenAIError) as exc:
        empty.resolve("z-ai/glm-5.3-flash")
    assert exc.value.status_code == 404
    assert "model_not_found" in exc.value.to_dict()["error"]["code"]


@pytest.mark.asyncio
async def test_pool_auto_select_least_loaded_then_sticky(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(nim_pool, "NIM_MODELS", (
        "z-ai/glm-5.3-flash", "deepseek-ai/deepseek-v4.1-flash",
    ))
    pool = NimKeyPool(Config(router_affinity_ttl_s=300), ["k1", "k2"])
    assert await pool._auto_select("z-ai/glm-5.3-flash", "sess-1") == 0
    # the same session sticks even when its account is busy
    pool._leaf("z-ai/glm-5.3-flash", 0).inflight = 5
    assert await pool._auto_select("z-ai/glm-5.3-flash", "sess-1") == 0
    # a fresh session picks the least-loaded account
    assert await pool._auto_select("z-ai/glm-5.3-flash", "sess-2") == 1
    # stickiness is tracked per model with the same session hash
    assert await pool._auto_select("deepseek-ai/deepseek-v4.1-flash", "sess-1") == 0
    await pool.close()


@pytest.mark.asyncio
async def test_pool_sticky_expires_after_affinity_ttl(monkeypatch) -> None:
    clock = [100.0]
    monkeypatch.setattr(nim_pool.time, "monotonic", lambda: clock[0])
    pool = NimKeyPool(Config(router_affinity_ttl_s=300), ["k1", "k2"])
    assert await pool._auto_select("z-ai/glm-5.3-flash", "sess-1") == 0
    clock[0] = 399.0
    assert await pool._auto_select("z-ai/glm-5.3-flash", "sess-1") == 0
    pool._leaf("z-ai/glm-5.3-flash", 0).inflight = 2
    pool._leaf("z-ai/glm-5.3-flash", 1).inflight = 1
    clock[0] = 401.0
    assert await pool._auto_select("z-ai/glm-5.3-flash", "sess-1") == 1
    assert pool._leaf("z-ai/glm-5.3-flash", 0).routes == 1
    assert pool._leaf("z-ai/glm-5.3-flash", 0).sticky == 1
    assert pool._leaf("z-ai/glm-5.3-flash", 1).routes == 1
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
        "model": "z-ai/glm-5.3-flash@account-2",
        "messages": [{"role": "user", "content": "hi"}],
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    url, payload, headers = fake.post_calls[0]
    assert url == NIM_URL
    assert payload["model"] == "z-ai/glm-5.3-flash"  # pinned alias stripped
    assert headers["authorization"] == "Bearer k2"
    leaf = backend.nim_pool._leaf("z-ai/glm-5.3-flash", 1)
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
        "model": "z-ai/glm-5.3-flash",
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
    leaf = backend.nim_pool._leaf("z-ai/glm-5.3-flash", 0)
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
        "model": "z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 429
    assert r.json()["error"]["message"] == "rate limited"
    assert len(fake.stream_calls) == 1  # never retried on another account
    leaf = backend.nim_pool._leaf("z-ai/glm-5.3-flash", 0)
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
        "model": "z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 402
    assert r.json()["error"]["message"] == "insufficient credits"
    leaf = backend.nim_pool._leaf("z-ai/glm-5.3-flash", 0)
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
        "model": "z-ai/glm-5.3-flash@account-2",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert r.status_code == 500
    assert r.json()["error"]["message"] == "upstream unavailable"
    assert len(fake.post_calls) == 1
    assert fake.post_calls[0][2]["authorization"] == "Bearer k2"
    state = backend.nim_pool.snapshot()["models_state"]["z-ai/glm-5.3-flash"]["accounts"]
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
        "model": "z-ai/glm-5.3-flash@account-5",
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
    assert ids[0] == "kimi-k3.1-pro"
    assert "z-ai/glm-5.3-flash" in ids
    assert "z-ai/glm-5.3-flash@account-2" in ids
    assert len(ids) == 1 + 1 + 1 * 3  # instance + generic + 1 model x (1 + 2 pins)
    r = await client.get("/health")
    nim = r.json()["nim"]
    assert nim["configured"] is True and nim["accounts"] == 2
    assert nim["models"] == ["z-ai/glm-5.3-flash"]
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
        "model": "z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    })
    r = await client.get("/metrics")
    data = r.json()["routing"]["nim"]
    assert data["configured"] is True and data["accounts"] == 2
    st = data["models_state"]["z-ai/glm-5.3-flash"]["accounts"]["account-1"]
    assert st["requests_total"] == 1 and st["inflight"] == 0
    assert "secret-a" not in r.text and "secret-b" not in r.text
    await client.aclose()
    await backend.close()
