from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import httpx
import pytest

from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai import nim_pool, probe
from nim_openai.nim_pool import NimKeyPool, load_api_keys, parse_api_keys
from nim_openai.probe import valid_probe_header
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
    for _ in range(4):
        name, _ = await router._select(body)
        chosen.append(name)
        router._affinity.clear()
    # Four slots across two wrappers fill before anything queues.
    assert sorted(chosen) == [
        "ph01__step-5-preview", "ph01__step-5-preview",
        "vietnam01__step-5-preview", "vietnam01__step-5-preview",
    ]
    assert sum(router._inflight.values()) == 4
    # The fifth request waits at the router, not inside a wrapper semaphore.
    task = asyncio.create_task(router._select({
        **body, "messages": [{"role": "user", "content": "five"}],
    }))
    await _wait_until_queued(router, 1)
    assert not task.done()
    router._release(chosen[0])
    name, _ = await asyncio.wait_for(task, timeout=1)
    assert name == chosen[0]
    assert router._queued_now == 0
    assert sum(router._inflight.values()) == 4
    for instance in set(chosen):
        while router._inflight[instance]:
            router._release(instance)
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
    def __init__(self, status_code: int = 200, chunks: tuple[bytes, ...] = (), payload: Any = None, headers: dict[str, str] | None = None) -> None:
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
        if self._payload == "stream error":
            raise RuntimeError("incomplete upstream stream")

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

    def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None) -> FakeStreamResponse:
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
URL2 = "http://127.0.0.1:8001/v1/chat/completions"
NIM_URL = "https://integrate.api.nvidia.com/v1/chat/completions"

KIMI = "playground/moonshotai/kimi-k3.1-pro"
CAPACITY_529 = {
    "error": {
        "message": "upstream HTTP 529: Unknown status code [529]",
        "type": "server_error",
        "code": "upstream_capacity",
    }
}
OK_SSE = (
    b'data: {"id":"1","created":1,"model":"moonshotai/kimi-k3.1-pro",'
    b'"choices":[{"index":0,"delta":{"content":"answer"},'
    b'"finish_reason":"stop"}]}\n\n',
    b'data: {"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":2}}\n\n',
    b"data: [DONE]\n\n",
)


def make_two_node_router(tmp_path, monkeypatch, responses):
    """Two healthy Kimi wrappers sharing one router."""
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    make_instance(tmp_path, "kimi-k3.1-pro-vietnam01", 8001)
    fake = FakeClient(responses)
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    )
    backend = RouterBackend(cfg)
    backend._health_cache = {
        name: (True, time.monotonic()) for name in backend.instances
    }
    app = create_app(cfg, backend=backend)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    return backend, client, fake


def make_router_app(
    tmp_path, monkeypatch, responses: dict[str, Any], api_keys: str = ""
) -> tuple[RouterBackend, httpx.AsyncClient, FakeClient]:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    (tmp_path / "instances" / "kimi-k3.1-pro-ph01" / "env").write_text(
        (tmp_path / "instances" / "kimi-k3.1-pro-ph01" / "env").read_text()
        + "NIM_MONITOR_PROBE_KEY=test-probe-key\n"
    )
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
async def test_non_stream_aggregates_wrapper_stream(tmp_path, monkeypatch) -> None:
    ok = FakeStreamResponse(200, (
        b'data: {"id":"1","created":1,"model":"moonshotai/kimi-k3.1-pro",'
        b'"choices":[{"index":0,"delta":{"content":"answer"},'
        b'"finish_reason":"stop"}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":2}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, fake = make_router_app(tmp_path, monkeypatch, {
        URL: ok, "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
    })
    body = {"model": "playground/moonshotai/kimi-k3.1-pro", "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    assert fake.post_calls == []
    _, payload, _ = fake.stream_calls[0]
    assert payload["model"] == "playground/moonshotai/kimi-k3.1-pro"
    assert payload["stream"] is True
    assert payload["stream_options"]["include_usage"] is True
    assert r.json()["choices"][0]["message"]["content"] == "answer"
    assert backend.routing_metrics()["inflight"]["kimi-k3.1-pro-ph01"] == 0
    assert backend.routing_metrics()["completion_tokens_total"] == 2
    metrics = (await client.get("/metrics")).json()
    assert metrics["requests_total"] == 1
    assert metrics["errors_total"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
async def test_upstream_http_error_counts_one_request_and_one_error(
    tmp_path, monkeypatch, stream: bool,
) -> None:
    payload = {"error": {"message": "capacity"}}
    err = FakeStreamResponse(429, payload=payload)
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {URL: err})
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro@ph01",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": stream,
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 429
    assert r.json()["error"]["message"] == "capacity"
    metrics = (await client.get("/metrics")).json()
    assert metrics["requests_total"] == 1
    assert metrics["errors_total"] == 1
    assert metrics["active_streams"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
async def test_capacity_error_fails_over_to_another_node(
    tmp_path, monkeypatch, stream: bool,
) -> None:
    """A pre-stream 529 is retried once on a different node, not returned."""
    backend, client, fake = make_two_node_router(tmp_path, monkeypatch, {
        URL: FakeStreamResponse(503, payload=CAPACITY_529),
        URL2: FakeStreamResponse(200, OK_SSE),
    })
    body = {
        "model": KIMI,
        "messages": [{"role": "user", "content": "hi"}],
        "stream": stream,
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    assert len(fake.stream_calls) == 2
    # The second call went to the other wrapper, never the failed one again.
    assert fake.stream_calls[0][0] == KIMI
    inflight = backend.routing_metrics()["inflight"]
    assert all(value == 0 for value in inflight.values())
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_capacity_failover_is_bounded_to_one_retry(
    tmp_path, monkeypatch,
) -> None:
    """Two overloaded nodes surface the upstream error instead of looping."""
    backend, client, fake = make_two_node_router(tmp_path, monkeypatch, {
        URL: FakeStreamResponse(503, payload=CAPACITY_529),
        URL2: FakeStreamResponse(503, payload=CAPACITY_529),
    })
    body = {"model": KIMI, "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "upstream_capacity"
    assert len(fake.stream_calls) == 2
    assert all(
        value == 0 for value in backend.routing_metrics()["inflight"].values()
    )
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_pinned_node_never_fails_over_on_capacity(
    tmp_path, monkeypatch,
) -> None:
    """``@node`` pins keep their explicit no-failover contract."""
    backend, client, fake = make_two_node_router(tmp_path, monkeypatch, {
        URL: FakeStreamResponse(503, payload=CAPACITY_529),
        URL2: FakeStreamResponse(200, OK_SSE),
    })
    body = {
        "model": f"{KIMI}@ph01",
        "messages": [{"role": "user", "content": "hi"}],
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 503
    assert len(fake.stream_calls) == 1
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_capacity_failover_drops_sticky_affinity(
    tmp_path, monkeypatch,
) -> None:
    """The next turn must not stick back onto the node that returned 529."""
    backend, client, fake = make_two_node_router(tmp_path, monkeypatch, {
        URL: FakeStreamResponse(503, payload=CAPACITY_529),
        URL2: FakeStreamResponse(200, OK_SSE),
    })
    body = {"model": KIMI, "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    # Affinity now points at the surviving node, not the failed one.
    survivors = {
        entry[0] for (model, _), entry in backend._affinity.items()
        if model == KIMI
    }
    assert survivors == {"kimi-k3.1-pro-vietnam01"}
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_capacity_error_does_not_fail_over(
    tmp_path, monkeypatch,
) -> None:
    """A bad request is the caller's problem; another node cannot fix it."""
    backend, client, fake = make_two_node_router(tmp_path, monkeypatch, {
        URL: FakeStreamResponse(
            400, payload={"error": {"message": "invalid request"}},
        ),
        URL2: FakeStreamResponse(200, OK_SSE),
    })
    body = {"model": KIMI, "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 400
    assert len(fake.stream_calls) == 1
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_capacity_retry_does_not_wait_in_the_admission_queue(
    tmp_path, monkeypatch,
) -> None:
    """Failover must not sit behind requests already queued for a slot."""
    backend, client, fake = make_two_node_router(tmp_path, monkeypatch, {
        URL: FakeStreamResponse(503, payload=CAPACITY_529),
        URL2: FakeStreamResponse(200, OK_SSE),
    })
    # The surviving node is already full; a retry that queued would hang.
    backend._inflight["kimi-k3.1-pro-vietnam01"] = 2
    body = {"model": KIMI, "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    # No spare slot: the original upstream capacity error is returned
    # immediately rather than waiting for a queue slot.
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "upstream_capacity"
    assert backend._queued_now == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_capacity_with_a_single_node_returns_the_original_error(
    tmp_path, monkeypatch,
) -> None:
    """No failover target: the upstream error is returned as-is, once."""
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    fake = FakeClient({URL: FakeStreamResponse(503, payload=CAPACITY_529)})
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    )
    backend = RouterBackend(cfg)
    backend._health_cache = {
        name: (True, time.monotonic()) for name in backend.instances
    }
    app = create_app(cfg, backend=backend)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    body = {"model": KIMI, "messages": [{"role": "user", "content": "hi"}]}
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "upstream_capacity"
    assert len(fake.stream_calls) == 1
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
    metrics = await client.get("/metrics")
    assert metrics.json()["requests_total"] == 1
    assert metrics.json()["errors_total"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_failure_counts_one_request_and_one_error(tmp_path, monkeypatch) -> None:
    sse = FakeStreamResponse(200, payload="stream error")
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {URL: sse})
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro@ph01",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    with pytest.raises(RuntimeError, match="incomplete upstream stream"):
        await client.post("/v1/chat/completions", json=body)
    metrics = (await client.get("/metrics")).json()
    assert metrics["requests_total"] == 1
    assert metrics["errors_total"] == 1
    assert metrics["active_streams"] == 0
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
    assert pool.resolve("nim/moonshotai/kimi-k3.1-pro") == (
        "nim/moonshotai/kimi-k3.1-pro", None,
    )
    assert pool.resolve("nim/moonshotai/kimi-k3.1-pro@account-3") == (
        "nim/moonshotai/kimi-k3.1-pro", 2,
    )
    for model in nim_pool.NIM_MODELS:
        assert pool.resolve(model) == (model, None)
        assert pool.resolve(f"{model}@account-3") == (model, 2)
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


def test_nim_model_registry_maps_public_ids_to_upstream() -> None:
    expected = {
        "nim/nvidia/nemotron-3.5-super-vl-120b-a12b",
        "nim/nvidia/nemotron-3.5-lightning-30b-a3b",
        "nim/nvidia/nemotron-3-ultra-550b-a55b",
        "nim/nvidia/nemotron-3-nano-omni-30b-a3b-reasoning",
        "nim/google/gemma-4-31b-it",
        "nim/minimaxai/minimax-m3.1-flash",
        "nim/mistralai/mistral-large-4-1t-a52b",
        "nim/thinkingmachines/inkling-2-small",
    }
    assert expected <= set(nim_pool.NIM_MODELS)
    assert set(nim_pool.NIM_UPSTREAM_MODELS) == set(nim_pool.NIM_MODELS)
    for model in nim_pool.NIM_MODELS:
        assert nim_pool.NIM_UPSTREAM_MODELS[model] == model.removeprefix("nim/")
    assert set(nim_pool.NIM_MODEL_LABELS) == set(nim_pool.NIM_MODELS)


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
async def test_nim_monitor_selection_does_not_advance_business_round_robin(
    monkeypatch,
) -> None:
    pool = NimKeyPool(Config(), ["k1", "k2"])
    model = "nim/z-ai/glm-5.3-flash"
    assert await pool._auto_select(model, "probe", count=False) == 0
    assert not pool._affinity
    assert await pool._auto_select(model, "business") == 0
    await pool.close()


@pytest.mark.asyncio
async def test_pool_sticky_expires_after_affinity_ttl(monkeypatch) -> None:
    """The TTL slides on every hit: only idling past it releases affinity."""
    clock = [100.0]
    monkeypatch.setattr(nim_pool.time, "monotonic", lambda: clock[0])
    model = "nim/z-ai/glm-5.3-flash"
    pool = NimKeyPool(Config(router_affinity_ttl_s=300), ["k1", "k2"])
    assert await pool._auto_select(model, "sess-1") == 0
    clock[0] = 399.0
    assert await pool._auto_select(model, "sess-1") == 0
    # 401 > first selection (100) + 300, but the hit at 399 renewed the
    # affinity, so the still-active session must keep its account.
    pool._leaf(model, 0).inflight = 2
    pool._leaf(model, 1).inflight = 1
    clock[0] = 401.0
    assert await pool._auto_select(model, "sess-1") == 0
    # Every hit renews: repeated activity keeps the session sticky even
    # long after the first selection.
    clock[0] = 700.0
    assert await pool._auto_select(model, "sess-1") == 0
    # Now let the session go idle past the TTL since the last hit (700).
    clock[0] = 1001.0
    assert await pool._auto_select(model, "sess-1") == 1
    assert pool._leaf(model, 0).routes == 1
    assert pool._leaf(model, 0).sticky == 3
    assert pool._leaf(model, 1).routes == 1
    await pool.close()


@pytest.mark.asyncio
async def test_nim_monitor_probe_does_not_refresh_affinity(monkeypatch) -> None:
    """Monitor probes must not extend a business session's affinity."""
    clock = [100.0]
    monkeypatch.setattr(nim_pool.time, "monotonic", lambda: clock[0])
    model = "nim/z-ai/glm-5.3-flash"
    pool = NimKeyPool(Config(router_affinity_ttl_s=300), ["k1", "k2"])
    assert await pool._auto_select(model, "sess-1") == 0
    clock[0] = 350.0
    # A probe uses its own session and never touches affinity.
    assert await pool._auto_select(model, "probe", count=False) == 0
    assert pool._affinity[f"{model}|sess-1"][1] == 100.0
    pool._leaf(model, 0).inflight = 2
    pool._leaf(model, 1).inflight = 0
    # Idle past the TTL since the only business hit: the affinity expires
    # even though a probe ran in the meantime.
    clock[0] = 401.0
    assert await pool._auto_select(model, "sess-1") == 1
    await pool.close()


@pytest.mark.asyncio
async def test_router_forwards_to_nim_api_with_key(tmp_path, monkeypatch) -> None:
    ok = FakeStreamResponse(200, (
        b'data: {"id":"1","created":1,"model":"z-ai/glm-5.3-flash",'
        b'"choices":[{"index":0,"delta":{"content":"answer"},'
        b'"finish_reason":"stop"}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,'
        b'"prompt_tokens_details":{"cached_tokens":4}}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, fake = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: ok}, api_keys="k1,k2"
    )
    body = {
        "model": "nim/z-ai/glm-5.3-flash@account-2",
        "messages": [{"role": "user", "content": "hi"}],
    }
    r = await client.post("/v1/chat/completions", json=body)
    assert r.status_code == 200
    _, payload, headers = fake.stream_calls[0]
    assert fake.post_calls == []
    assert payload["stream"] is True
    assert payload["stream_options"]["include_usage"] is True
    assert payload["model"] == "z-ai/glm-5.3-flash"  # public provider prefix stripped
    assert headers["authorization"] == "Bearer k2"
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 1)
    assert leaf.requests == 1 and leaf.errors == 0
    assert leaf.prompt == 10 and leaf.completion == 5 and leaf.cached == 4
    assert leaf.inflight == 0
    assert leaf.ttft_samples == 0  # non-stream requests stay out of TTFT
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_router_streams_nim_api_and_counts_usage(tmp_path, monkeypatch) -> None:
    sse = FakeStreamResponse(200, (
        b'data: {"usage": {"prompt_tokens": 7, "completion_tokens": 9}}\r\n\r\n',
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
    assert leaf.ttft_samples == 0  # usage-only chunks are not tokens
    assert leaf.prompt == 7 and leaf.completion == 9  # CRLF usage is parsed


@pytest.mark.asyncio
async def test_nim_cumulative_stream_usage_commits_only_final_event(
    tmp_path, monkeypatch,
) -> None:
    token = b'data: {"choices":[{"delta":{"content":"a"}}]}\n\n'
    sse = FakeStreamResponse(200, (
        token + b'data: {"usage":{"prompt_tokens":7,"completion_tokens":1}}\n\n'
        + b'data: {"usage":{"prompt_tokens":7,"comp',
        b'letion_tokens":4,"prompt_tokens_details":{"cached_tokens":3}}}\n\n'
        + b'data: {"usage":{"prompt_tokens":7,"completion_tokens":9,'
        b'"prompt_tokens_details":{"cached_tokens":3}}}\n\n'
        + b'data: [DONE]\n\n',
    ))
    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: sse}, api_keys="k1"
    )
    response = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}], "stream": True,
    })
    assert response.status_code == 200
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert (leaf.prompt, leaf.completion, leaf.cached) == (7, 9, 3)
    payload = (await client.get("/usage-events")).json()
    assert len(payload["events"]) == 1
    event = payload["events"][0]
    assert event["provider"] == "nim"
    assert event["model"] == "nim/z-ai/glm-5.3-flash"
    assert event["account"] == "account-1"
    assert event["completion_tokens"] == 9
    assert event["cached_tokens"] == 3
    assert event["start_ts"] <= event["first_token_ts"] <= event["end_ts"]
    assert (await client.get("/usage-events?since=1")).json()["events"] == []


@pytest.mark.asyncio
async def test_nim_ttft_records_first_token_once_after_normal_completion(
    tmp_path, monkeypatch
) -> None:
    prefix = b'data: {"choices":[{"delta":{"role":"assistant"}}]}\r\n\r\n'
    token = b'data: {"choices":[{"delta":{"content":"\xe4\xbd\xa0"}}]}\n\n'
    sse = FakeStreamResponse(200, (
        prefix + token[:20], token[20:] + b"data: [DONE]\n\n",
    ))
    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: sse}, api_keys="k1"
    )
    r = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}], "stream": True,
    })
    assert r.status_code == 200
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.ttft_samples == 1
    assert 0 <= leaf.ttft_ms_total < 1000
    state = backend.nim_pool._leaf_state("nim/z-ai/glm-5.3-flash", 0)
    assert state["ttft_samples_total"] == 1
    assert state["ttft_ms_total"] == round(leaf.ttft_ms_total, 3)
    assert state["ttft_ms_avg"] == round(leaf.ttft_ms_total, 3)
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_stream_records_completion_when_client_stops_after_done(
    tmp_path, monkeypatch,
) -> None:
    sse = FakeStreamResponse(200, (
        b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\n',
        b'data: {"usage":{"prompt_tokens":7,"completion_tokens":9}}\n\n'
        + b'data: [DONE]\n\n',
    ))
    backend, _, _ = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: sse}, api_keys="k1"
    )
    result = await backend.nim_pool.forward({
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}], "stream": True,
    }, "nim/z-ai/glm-5.3-flash", None)
    async for chunk in result.body_iterator:
        if b"data: [DONE]" in chunk:
            break
    await result.body_iterator.aclose()
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.ttft_samples == 1
    assert leaf.errors == 0
    assert leaf.completion == 9
    assert len(backend.usage_events.snapshot()["events"]) == 1
    await backend.close()


@pytest.mark.asyncio
async def test_nim_ttft_excludes_client_cancellation(tmp_path, monkeypatch) -> None:
    started = False

    async def chunks():
        nonlocal started
        started = True
        yield b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\n'
        yield b'data: {"usage":{"prompt_tokens":7,"completion_tokens":9}}\n\n'
        raise RuntimeError("client cancelled")

    response = FakeStreamResponse(200)
    response.aiter_bytes = chunks
    backend, _, _ = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: response}, api_keys="k1"
    )
    result = await backend.nim_pool.forward({
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}], "stream": True,
    }, "nim/z-ai/glm-5.3-flash", None)
    with pytest.raises(RuntimeError, match="client cancelled"):
        async for _ in result.body_iterator:
            pass
    assert started
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.requests == 1 and leaf.ttft_samples == 0
    assert leaf.inflight == 0
    assert leaf.errors == 0  # Preserve the pool's pre-existing stream accounting.
    events = backend.usage_events.snapshot()["events"]
    assert len(events) == 1
    assert events[0]["completion_tokens"] == 9
    assert events[0]["status"] == "error"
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
async def test_nim_429_cools_account_and_next_request_uses_another(
    tmp_path, monkeypatch,
) -> None:
    class SequentialNimClient:
        def __init__(self) -> None:
            self.calls: list[tuple[Any, dict[str, str] | None]] = []

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            self.calls.append((json, headers))
            if len(self.calls) == 1:
                return FakeStreamResponse(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            return FakeStreamResponse(200, (
                b'data: {"id":"1","created":1,"model":"z-ai/glm-5.3-flash",'
                b'"choices":[{"index":0,"delta":{"content":"ok"},'
                b'"finish_reason":"stop"}]}\n\n',
                b'data: {"choices":[],"usage":{"prompt_tokens":1,'
                b'"completion_tokens":1}}\n\n',
                b"data: [DONE]\n\n",
            ))

    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {}, api_keys="k1,k2",
    )
    fake = SequentialNimClient()
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }

    first = await client.post("/v1/chat/completions", json=body)
    assert first.status_code == 429
    assert len(fake.calls) == 1  # no inline retry or account failover
    assert fake.calls[0][1]["authorization"] == "Bearer k1"

    second = await client.post("/v1/chat/completions", json=body)
    assert second.status_code == 200
    assert second.json()["choices"][0]["message"]["content"] == "ok"
    assert len(fake.calls) == 2
    assert fake.calls[1][1]["authorization"] == "Bearer k2"

    state = backend.nim_pool.snapshot()["models_state"][
        "nim/z-ai/glm-5.3-flash"
    ]["accounts"]
    assert state["account-1"]["rate_limit_state"] == "cooling"
    assert state["account-1"]["consecutive_rate_limits"] == 1
    assert state["account-1"]["next_recovery_probe_in_s"] > 0
    assert state["account-2"]["rate_limit_state"] == "available"
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_429_body_read_failure_still_cools_account(
    tmp_path, monkeypatch,
) -> None:
    class BodyReadTimeout(FakeStreamResponse):
        async def aread(self) -> bytes:
            raise httpx.ReadTimeout("body read failed")

    class TimeoutBodyClient:
        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            return BodyReadTimeout(
                429,
                payload={"status": 429, "title": "Too Many Requests"},
                headers={"retry-after": "7"},
            )

    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {}, api_keys="k1",
    )
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: TimeoutBodyClient())
    response = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 429
    assert response.json()["error"]["code"] == "rate_limit_exceeded"
    assert response.headers["retry-after"] == "7"
    state = backend.nim_pool.snapshot()["models_state"][
        "nim/z-ai/glm-5.3-flash"
    ]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["consecutive_rate_limits"] == 1
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_pinned_429_while_cooling_never_fails_over(
    tmp_path, monkeypatch,
) -> None:
    class PinnedClient:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            key = headers["authorization"]
            self.calls.append(key)
            if key == "Bearer k1":
                return FakeStreamResponse(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            return FakeStreamResponse(200, (
                b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n',
                b"data: [DONE]\n\n",
            ))

    fake = PinnedClient()
    pool = NimKeyPool(Config(), ["k1", "k2"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, None)).status_code == 429
    assert (await pool.forward(body, base, 0)).status_code == 429
    assert fake.calls == ["Bearer k1", "Bearer k1"]
    assert (await pool.forward(body, base, None)).status_code == 200
    assert fake.calls[-1] == "Bearer k2"
    state = pool.snapshot()["models_state"][base]["accounts"]
    assert state["account-1"]["consecutive_rate_limits"] == 2
    assert state["account-2"]["rate_limit_state"] == "available"
    await pool.close()


@pytest.mark.asyncio
async def test_nim_all_accounts_cooling_fails_before_upstream(
    tmp_path, monkeypatch,
) -> None:
    err = FakeStreamResponse(
        429, payload={"status": 429, "title": "Too Many Requests"},
    )
    backend, client, fake = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: err}, api_keys="k1",
    )
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    first = await client.post("/v1/chat/completions", json=body)
    assert first.status_code == 429
    assert len(fake.stream_calls) == 1

    second = await client.post("/v1/chat/completions", json=body)
    assert second.status_code == 429
    assert second.json()["error"]["code"] == "account_pool_exhausted"
    assert int(second.headers["retry-after"]) > 0
    assert len(fake.stream_calls) == 1  # no upstream call while the pool is cooling
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_error_preserves_safe_rate_limit_headers(
    tmp_path, monkeypatch,
) -> None:
    err = FakeStreamResponse(
        429,
        payload={"status": 429, "title": "Too Many Requests"},
        headers={
            "retry-after": "7",
            "x-ratelimit-remaining-requests": "0",
            "x-request-id": "upstream-request",
            "authorization": "must-not-leak",
        },
    )
    backend, client, fake = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: err}, api_keys="k1",
    )
    response = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 429
    assert response.headers["retry-after"] == "7"
    assert response.headers["x-ratelimit-remaining-requests"] == "0"
    assert response.headers["x-request-id"] == "upstream-request"
    assert "authorization" not in response.headers
    assert len(fake.stream_calls) == 1
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_recovery_probe_clears_cooldown_on_200(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class RecoveryClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )
            self.calls = 0

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            self.calls += 1
            return self.response

    fake = RecoveryClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    response = await pool.forward(body, base, None)
    assert response.status_code == 429
    assert fake.calls == 1

    clock[0] += 300
    fake.response = FakeStreamResponse(200, (
        b'data: {"id":"1","created":1,"model":"z-ai/glm-5.3-flash",'
        b'"choices":[{"index":0,"delta":{"content":"ok"},'
        b'"finish_reason":"stop"}]}\n\n',
        b"data: [DONE]\n\n",
    ))
    await pool.recover_due()

    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "available"
    assert state["consecutive_rate_limits"] == 0
    assert state["next_recovery_probe_ts"] is None
    assert state["last_recovery_probe_status"] == "200"
    assert state["last_success_ts"] == clock[0]
    assert fake.calls == 2
    await pool.close()


@pytest.mark.asyncio
async def test_nim_sse_error_before_done_does_not_clear_cooldown(
    tmp_path, monkeypatch,
) -> None:
    class ErrorThenDoneClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            return self.response

    fake = ErrorThenDoneClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, 0)).status_code == 429

    fake.response = FakeStreamResponse(200, (
        b'data: {"error":{"message":"still limited"}}\n\n',
        b"data: [DONE]\n\n",
    ))
    response = await pool.forward(body, base, 0)
    async for _ in response.body_iterator:
        pass
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["consecutive_rate_limits"] == 1
    await pool.close()


@pytest.mark.asyncio
async def test_nim_recovery_probe_sse_error_before_done_does_not_clear_cooldown(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class RecoveryClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            return self.response

    fake = RecoveryClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, None)).status_code == 429

    clock[0] = 1300.0
    fake.response = FakeStreamResponse(200, (
        b'data: {"error":{"message":"still limited"}}\n\n',
        b"data: [DONE]\n\n",
    ))
    await pool.recover_due()
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["last_recovery_probe_status"] == "http_200"
    assert state["next_recovery_probe_ts"] == 1900.0
    await pool.close()


@pytest.mark.asyncio
async def test_nim_recovery_probe_200_body_failure_does_not_clear_cooldown(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class BrokenBody(FakeStreamResponse):
        async def aiter_bytes(self):
            yield b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
            raise httpx.ReadError("body read failed")

    class RecoveryClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            return self.response

    fake = RecoveryClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, None)).status_code == 429

    clock[0] = 1300.0
    fake.response = BrokenBody(200)
    await pool.recover_due()
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["last_recovery_probe_status"] == "http_200"
    assert state["next_recovery_probe_ts"] == 1900.0
    await pool.close()


@pytest.mark.asyncio
async def test_nim_older_inflight_200_cannot_erase_newer_429(
    tmp_path, monkeypatch,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    class BlockingSuccess(FakeStreamResponse):
        async def aiter_bytes(self):
            started.set()
            await release.wait()
            yield b'data: {"choices":[{"delta":{"content":"ok"},'
            yield b'"finish_reason":"stop"}]}\n\n'
            yield b"data: [DONE]\n\n"

    class ConcurrentClient:
        def __init__(self) -> None:
            self.mode = "limited"

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            if self.mode == "limited":
                return FakeStreamResponse(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            return BlockingSuccess(200)

    fake = ConcurrentClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, 0)).status_code == 429

    fake.mode = "success"
    older = asyncio.create_task(pool.forward(body, base, 0))
    await asyncio.wait_for(started.wait(), timeout=1)
    fake.mode = "limited"
    assert (await pool.forward(body, base, 0)).status_code == 429
    release.set()
    assert (await older).status_code == 200

    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["consecutive_rate_limits"] == 2
    await pool.close()


@pytest.mark.asyncio
async def test_nim_ordinary_200_does_not_swallow_concurrent_429(
    tmp_path, monkeypatch,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    class Blocking429(FakeStreamResponse):
        async def __aenter__(self):
            started.set()
            await release.wait()
            return self

    class ConcurrentClient:
        def __init__(self) -> None:
            self.mode = "delayed429"

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            if self.mode == "delayed429":
                return Blocking429(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            return FakeStreamResponse(200, (
                b'data: {"choices":[{"delta":{"content":"ok"},'
                b'"finish_reason":"stop"}]}\n\n',
                b"data: [DONE]\n\n",
            ))

    fake = ConcurrentClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    delayed = asyncio.create_task(pool.forward(body, base, 0))
    await asyncio.wait_for(started.wait(), timeout=1)

    fake.mode = "success"
    assert (await pool.forward(body, base, 0)).status_code == 200
    release.set()
    assert (await delayed).status_code == 429
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["consecutive_rate_limits"] == 1
    await pool.close()


@pytest.mark.asyncio
async def test_nim_older_inflight_429_cannot_undo_newer_recovery(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])
    started = asyncio.Event()
    release = asyncio.Event()

    class Blocking429(FakeStreamResponse):
        async def __aenter__(self):
            started.set()
            await release.wait()
            return self

    class ConcurrentClient:
        def __init__(self) -> None:
            self.mode = "limited"

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            if self.mode == "stale429":
                return Blocking429(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            if self.mode == "limited":
                return FakeStreamResponse(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            return FakeStreamResponse(200, (
                b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n',
                b"data: [DONE]\n\n",
            ))

    fake = ConcurrentClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, 0)).status_code == 429

    clock[0] = 1300.0
    fake.mode = "stale429"
    older = asyncio.create_task(pool.forward(body, base, 0))
    await asyncio.wait_for(started.wait(), timeout=1)
    fake.mode = "recovered"
    await pool.recover_due()
    assert pool.snapshot()["models_state"][base]["accounts"]["account-1"][
        "rate_limit_state"
    ] == "available"

    release.set()
    assert (await older).status_code == 429
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "available"
    assert state["consecutive_rate_limits"] == 0
    await pool.close()


@pytest.mark.asyncio
async def test_nim_pinned_200_body_failure_does_not_clear_cooldown(
    tmp_path, monkeypatch,
) -> None:
    class BrokenBody(FakeStreamResponse):
        async def aiter_bytes(self):
            yield b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
            raise httpx.ReadError("body read failed")

    class PinnedClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            return self.response

    fake = PinnedClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, None)).status_code == 429

    fake.response = BrokenBody(200)
    with pytest.raises(httpx.ReadError):
        await pool.forward(body, base, 0)
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["consecutive_rate_limits"] == 1
    await pool.close()


@pytest.mark.asyncio
async def test_nim_recovery_probe_transport_error_does_not_clear_cooldown(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class RecoveryClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            if isinstance(self.response, Exception):
                raise self.response
            return self.response

    fake = RecoveryClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, None)).status_code == 429

    clock[0] = 1300.0
    fake.response = httpx.ConnectError("offline")
    await pool.recover_due()
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["consecutive_rate_limits"] == 1
    assert state["last_recovery_probe_status"] == "transport_error"
    assert state["next_recovery_probe_ts"] == 1900.0
    await pool.close()


@pytest.mark.asyncio
async def test_nim_recovery_revalidates_pairs_after_earlier_probe(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])
    started_count = 0
    both_started = asyncio.Event()
    release = asyncio.Event()

    class BlockingResponse(FakeStreamResponse):
        async def __aenter__(self):
            nonlocal started_count
            started_count += 1
            if started_count == 2:
                both_started.set()
            await release.wait()
            return self

    class RecoveryClient:
        def __init__(self) -> None:
            self.mode = "limited"
            self.calls: list[str] = []

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            key = headers["authorization"]
            self.calls.append(key)
            if self.mode == "limited":
                return FakeStreamResponse(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            if key in {"Bearer k1", "Bearer k2"}:
                return BlockingResponse(200, (
                    b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n',
                    b"data: [DONE]\n\n",
                ))
            return FakeStreamResponse(200, (
                b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n',
                b"data: [DONE]\n\n",
            ))

    fake = RecoveryClient()
    pool = NimKeyPool(Config(), ["k1", "k2", "k3"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, 0)).status_code == 429
    assert (await pool.forward(body, base, 1)).status_code == 429
    assert (await pool.forward(body, base, 2)).status_code == 429

    clock[0] = 1300.0
    fake.mode = "recover"
    fake.calls.clear()
    task = asyncio.create_task(pool.recover_due())
    await asyncio.wait_for(both_started.wait(), timeout=1)
    # Pinned traffic proves account-3 recovered while the first two probes wait.
    assert (await pool.forward(body, base, 2)).status_code == 200
    release.set()
    await task

    assert fake.calls.count("Bearer k3") == 1  # pinned request only, no stale probe
    await pool.close()


@pytest.mark.asyncio
async def test_nim_persistent_recovery_503_keeps_six_hour_cadence(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class RecoveryClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            return self.response

    fake = RecoveryClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, None)).status_code == 429

    clock[0] = 44200.0
    fake.response = FakeStreamResponse(503, payload={"error": "offline"})
    await pool.recover_due()
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "persistent"
    assert state["consecutive_rate_limits"] == 1
    assert state["last_recovery_probe_status"] == "http_503"
    assert state["next_recovery_probe_ts"] == 65800.0
    await pool.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("checked_at,expected_state,expected_next", [
    (1300.0, "cooling", 1900.0),
    (1900.0, "cooling", 2800.0),
    (2800.0, "cooling", 4600.0),
    (4600.0, "cooling", 8200.0),
    (8200.0, "cooling", 15400.0),
    (15400.0, "cooling", 29800.0),
    (29800.0, "cooling", 44200.0),
    (44200.0, "persistent", 65800.0),
])
async def test_nim_recovery_probe_429_follows_checkpoint_schedule(
    tmp_path, monkeypatch, checked_at, expected_state, expected_next,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class AlwaysLimitedClient:
        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            return FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: AlwaysLimitedClient())
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, None)).status_code == 429

    clock[0] = checked_at
    await pool.recover_due()
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == expected_state
    assert state["consecutive_rate_limits"] == 2
    assert state["next_recovery_probe_ts"] == expected_next
    assert state["requests_total"] == 1
    assert state["errors_total"] == 1

    if expected_state == "persistent":
        clock[0] = expected_next
        await pool.recover_due()
        state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
        assert state["next_recovery_probe_ts"] == expected_next + 21600
    await pool.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("model,expected_timeout", [
    ("nim/moonshotai/kimi-k3.1-pro", 120.0),
    ("nim/z-ai/glm-5.3-flash", 10.0),
])
async def test_nim_recovery_probe_timeout_matches_model_latency(
    monkeypatch, model, expected_timeout,
) -> None:
    """A slow model must get a recovery window longer than its own TTFT."""
    pool = NimKeyPool(Config(), ["k1"])
    assert pool.recovery_timeout(model) == expected_timeout
    await pool.close()


@pytest.mark.asyncio
async def test_nim_slow_model_recovery_probe_uses_longer_timeout(
    monkeypatch,
) -> None:
    """Regression: the 10 s probe kept Kimi accounts limited for hours."""
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])
    timeouts: list[float | None] = []

    class RecoveryClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            timeouts.append(timeout)
            return self.response

    fake = RecoveryClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    base = "nim/moonshotai/kimi-k3.1-pro"
    body = {"model": base, "messages": [{"role": "user", "content": "hi"}]}
    assert (await pool.forward(body, base, None)).status_code == 429

    clock[0] += 300
    fake.response = FakeStreamResponse(200, (
        b'data: {"id":"1","created":1,"model":"moonshotai/kimi-k3.1-pro",'
        b'"choices":[{"index":0,"delta":{"content":"ok"},'
        b'"finish_reason":"stop"}]}\n\n',
        b"data: [DONE]\n\n",
    ))
    await pool.recover_due()

    # The business request passes no timeout; only the recovery probe does.
    assert timeouts[-1] == 120.0
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "available"
    await pool.close()


@pytest.mark.asyncio
async def test_nim_recovery_backoff_cap_retests_within_the_cap(
    monkeypatch,
) -> None:
    """An opted-in cap bounds how long an account can stay limited."""
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class AlwaysLimitedClient:
        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            return FakeStreamResponse(
                429, payload={"status": 429, "title": "Too Many Requests"},
            )

    pool = NimKeyPool(Config(nim_recovery_probe_max_interval_s=900.0), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: AlwaysLimitedClient())
    base = "nim/z-ai/glm-5.3-flash"
    body = {"model": base, "messages": [{"role": "user", "content": "hi"}]}
    assert (await pool.forward(body, base, None)).status_code == 429

    # Far past every historical checkpoint, the probe still runs at cap pace.
    clock[0] = 100000.0
    await pool.recover_due()
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["next_recovery_probe_ts"] - clock[0] <= 900.0

    clock[0] = state["next_recovery_probe_ts"]
    await pool.recover_due()
    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["next_recovery_probe_ts"] - clock[0] <= 900.0
    await pool.close()


@pytest.mark.asyncio
async def test_nim_rate_limit_state_survives_restart_without_keys(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])
    state_file = tmp_path / "nim-rate-limit-state.json"
    cfg = Config(nim_rate_limit_state_file=str(state_file))
    err = FakeStreamResponse(
        429, payload={"status": 429, "title": "Too Many Requests"},
    )
    fake = FakeClient({NIM_URL: err})
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"

    first = NimKeyPool(cfg, ["secret-key"])
    response = await first.forward(body, base, None)
    assert response.status_code == 429
    await first.close()
    assert state_file.exists()
    assert "secret-key" not in state_file.read_text()

    restarted = NimKeyPool(cfg, ["secret-key"])
    state = restarted.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["rate_limited_since_ts"] == 1000.0
    assert state["next_recovery_probe_ts"] == 1300.0
    clock[0] = 1300.0
    await restarted.recover_due()
    await restarted.close()

    recovered_restart = NimKeyPool(cfg, ["secret-key"])
    state = recovered_restart.snapshot()["models_state"][base]["accounts"][
        "account-1"
    ]
    assert state["rate_limit_state"] == "cooling"
    assert state["consecutive_rate_limits"] == 2
    assert state["next_recovery_probe_ts"] == 1900.0
    await recovered_restart.close()


def test_nim_corrupt_rate_limit_ledger_entries_are_ignored(tmp_path) -> None:
    state_file = tmp_path / "nim-rate-limit-state.json"
    state_file.write_text(json.dumps({
        "version": 1,
        "entries": [
            "not-an-object",
            {
                "model": "nim/z-ai/glm-5.3-flash",
                "account": "account-3",
                "state": [],
                "rate_limited_since_ts": 1000.0,
                "next_recovery_probe_ts": 1300.0,
            },
            {
                "model": "nim/z-ai/glm-5.3-flash",
                "account": "account-1",
                "state": "cooling",
                "rate_limited_since_ts": 10**400,
                "next_recovery_probe_ts": 1300.0,
            },
            {
                "model": "nim/z-ai/glm-5.3-flash",
                "account": "account-2",
                "state": "persistent",
                "rate_limited_since_ts": 1000.0,
                "next_recovery_probe_ts": 1300.0,
                "consecutive_rate_limits": float("inf"),
            },
            {
                "model": "nim/z-ai/glm-5.3-flash",
                "account": "account-3",
                "state": "cooling",
                "rate_limited_since_ts": 1000.0,
                "next_recovery_probe_ts": 1300.0,
            },
        ],
    }), encoding="utf-8")
    pool = NimKeyPool(
        Config(nim_rate_limit_state_file=str(state_file)), ["k1", "k2", "k3"],
    )
    accounts = pool.snapshot()["models_state"][
        "nim/z-ai/glm-5.3-flash"
    ]["accounts"]
    assert accounts["account-1"]["rate_limit_state"] == "available"
    assert accounts["account-2"]["rate_limit_state"] == "persistent"
    assert accounts["account-2"]["consecutive_rate_limits"] == 0
    assert accounts["account-3"]["rate_limit_state"] == "cooling"
    assert accounts["account-3"]["next_recovery_probe_ts"] == 1300.0


@pytest.mark.asyncio
async def test_nim_non_stream_error_forwarded(tmp_path, monkeypatch) -> None:
    err = FakeStreamResponse(402, payload={"error": {"message": "insufficient credits"}})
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
    err = FakeStreamResponse(500, payload={"error": {"message": "upstream unavailable"}})
    backend, client, fake = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: err}, api_keys="k1,k2"
    )
    r = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash@account-2",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert r.status_code == 500
    assert r.json()["error"]["message"] == "upstream unavailable"
    assert len(fake.stream_calls) == 1
    assert fake.stream_calls[0][2]["authorization"] == "Bearer k2"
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
    assert "nim/moonshotai/kimi-k3.1-pro" in ids
    assert "nim/moonshotai/kimi-k3.1-pro@account-2" in ids
    for model in nim_pool.NIM_MODELS:
        assert model in ids
        assert f"{model}@account-2" in ids
    # One instance + its generic alias + models x (base + two pinned aliases).
    assert len(ids) == 1 + 1 + len(nim_pool.NIM_MODELS) * 3
    r = await client.get("/health")
    nim = r.json()["nim"]
    assert nim["configured"] is True and nim["accounts"] == 2
    assert nim["models"] == list(nim_pool.NIM_MODELS)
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
        (tmp_path / "instances" / name / "env").write_text(
            (tmp_path / "instances" / name / "env").read_text()
            + "NIM_MONITOR_PROBE_KEY=test-probe-key\n"
        )
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    fake = FakeClient(responses)
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    return router


@pytest.mark.asyncio
async def test_active_nodes_are_preferred_until_they_are_full(tmp_path, monkeypatch) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {
            "ok": True, "idle_freezer": {"state": "frozen"},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True, "idle_freezer": {"state": "active"},
        }),
    })
    body = {"model": model, "messages": [{"role": "user", "content": "one"}]}
    chosen, _ = await router._select(body)
    assert chosen == "kimi-k3.1-pro-vietnam01"
    probe_choice, _ = await router._select(body, monitor_probe=True)
    assert probe_choice == chosen
    router._release_probe(probe_choice)
    router._inflight[chosen] = 2
    awakened, _ = await router._select({
        **body, "messages": [{"role": "user", "content": "next"}],
    })
    assert awakened == "kimi-k3.1-pro-ph01"
    router._inflight[awakened] = 2
    # All-full now waits at the router instead of queueing in a wrapper. The
    # first freed slot serves the waiter, whichever node it belongs to.
    waiting = asyncio.create_task(router._select({
        **body, "messages": [{"role": "user", "content": "third"}],
    }))
    await _wait_until_queued(router, 1)
    assert not waiting.done()
    router._release("kimi-k3.1-pro-vietnam01")
    overloaded, _ = await asyncio.wait_for(waiting, timeout=1)
    assert overloaded == "kimi-k3.1-pro-vietnam01"
    assert router._queued_now == 0


def _full_router(tmp_path, monkeypatch) -> RouterBackend:
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    router._health_cache = {
        name: (True, time.monotonic()) for name in router.instances
    }
    for name in router.instances:
        router._inflight[name] = 2
    return router


async def _wait_until_queued(router: RouterBackend, count: int) -> None:
    deadline = time.monotonic() + 1.0
    while router._queued_now != count:
        assert time.monotonic() < deadline, (
            f"queued_now={router._queued_now}, want {count}"
        )
        await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_admission_queue_timeout_releases_waiter(tmp_path, monkeypatch) -> None:
    router = _full_router(tmp_path, monkeypatch)
    router.cfg.router_queue_timeout_s = 0.05
    with pytest.raises(OpenAIError) as exc:
        await router._select({
            "model": "playground/moonshotai/kimi-k3.1-pro",
            "messages": [{"role": "user", "content": "timeout"}],
        })
    assert exc.value.code == "queue_timeout"
    assert exc.value.status_code == 503
    assert router._queued_now == 0
    assert router._queue_timeouts_total == 1
    metrics = router.routing_metrics()
    assert metrics["queue_timeouts_total"] == 1
    assert metrics["queue_waits_total"] == 1
    assert metrics["queue_wait_samples_total"] == 1
    assert metrics["queued_now"] == 0
    assert not router._waiters


@pytest.mark.asyncio
async def test_admission_queue_max_rejects_and_cancel_cleans_up(
    tmp_path, monkeypatch,
) -> None:
    router = _full_router(tmp_path, monkeypatch)
    router.cfg.router_queue_max = 1
    router.cfg.router_queue_timeout_s = 30
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "first"}],
    }
    waiting = asyncio.create_task(router._select(body))
    await _wait_until_queued(router, 1)
    with pytest.raises(OpenAIError) as exc:
        await router._select({
            **body, "messages": [{"role": "user", "content": "second"}],
        })
    assert exc.value.code == "router_busy"
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert router._queued_now == 0
    assert router._queue_waits_total == 1
    assert not router._waiters


@pytest.mark.asyncio
async def test_newcomer_cannot_steal_a_released_slot(tmp_path, monkeypatch) -> None:
    router = _full_router(tmp_path, monkeypatch)
    router.cfg.router_queue_timeout_s = 30
    waiting = asyncio.create_task(router._select({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "old"}],
    }))
    await _wait_until_queued(router, 1)
    router._release("kimi-k3.1-pro-ph01")
    # No yield before the newcomer: this was the original race reproduction.
    newcomer = asyncio.create_task(router._select({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "new"}],
    }))
    chosen, _ = await asyncio.wait_for(waiting, 1)
    assert chosen == "kimi-k3.1-pro-ph01"
    await _wait_until_queued(router, 1)
    assert not newcomer.done()
    newcomer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await newcomer
    assert router._queued_now == 0


@pytest.mark.asyncio
async def test_later_waiter_cannot_reserve_while_head_checks_health(
    tmp_path, monkeypatch,
) -> None:
    router = _full_router(tmp_path, monkeypatch)
    router.cfg.router_queue_timeout_s = 30
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "one"}],
    }
    first = asyncio.create_task(router._select(body))
    second = asyncio.create_task(router._select({
        **body, "messages": [{"role": "user", "content": "two"}],
    }))
    await _wait_until_queued(router, 2)
    original_health = router._healthy_instances
    health_calls = 0
    first_health_started = asyncio.Event()
    release_first_health = asyncio.Event()

    async def delayed_health(names):
        nonlocal health_calls
        health_calls += 1
        if health_calls == 1:
            first_health_started.set()
            await release_first_health.wait()
        return await original_health(names)

    monkeypatch.setattr(router, "_healthy_instances", delayed_health)
    router._wake_waiter("playground/moonshotai/kimi-k3.1-pro")
    await asyncio.wait_for(first_health_started.wait(), 1)
    router._release("kimi-k3.1-pro-ph01")
    await asyncio.sleep(0)
    assert not second.done()  # the second cannot bypass the blocked head
    release_first_health.set()
    chosen, _ = await asyncio.wait_for(first, 1)
    assert not second.done()
    assert chosen == "kimi-k3.1-pro-ph01"
    second.cancel()
    with pytest.raises(asyncio.CancelledError):
        await second


@pytest.mark.asyncio
async def test_slow_health_does_not_consume_queue_timeout(tmp_path, monkeypatch) -> None:
    router = _full_router(tmp_path, monkeypatch)
    router.cfg.router_queue_timeout_s = 0.05
    async def slow_health(names):
        await asyncio.sleep(0.08)
        return set(names)
    monkeypatch.setattr(router, "_healthy_instances", slow_health)
    started = time.monotonic()
    with pytest.raises(OpenAIError) as exc:
        await router._select({
            "model": "playground/moonshotai/kimi-k3.1-pro",
            "messages": [{"role": "user", "content": "timeout"}],
        })
    assert exc.value.code == "queue_timeout"
    # 80 ms pre-admission health work must be followed by ~50 ms queue wait.
    assert time.monotonic() - started >= 0.12
    assert router._queue_waits_total == 1


@pytest.mark.asyncio
async def test_cancelled_head_wakes_next_waiter_for_free_slot(tmp_path, monkeypatch) -> None:
    router = _full_router(tmp_path, monkeypatch)
    router.cfg.router_queue_timeout_s = 30
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "one"}],
    }
    first = asyncio.create_task(router._select(body))
    second = asyncio.create_task(router._select({
        **body, "messages": [{"role": "user", "content": "two"}],
    }))
    await _wait_until_queued(router, 2)
    router._release("kimi-k3.1-pro-ph01")
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    second_name, _ = await asyncio.wait_for(second, 1)
    assert second_name == "kimi-k3.1-pro-ph01"
    assert router._inflight["kimi-k3.1-pro-ph01"] == 2
    assert not router._waiters


@pytest.mark.asyncio
async def test_unsuccessful_wake_rearms_instead_of_busy_loop(tmp_path, monkeypatch) -> None:
    router = _full_router(tmp_path, monkeypatch)
    router.cfg.router_queue_timeout_s = 30
    waiting = asyncio.create_task(router._select({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "one"}],
    }))
    await _wait_until_queued(router, 1)
    calls = 0
    async def cached_health(names):
        nonlocal calls
        calls += 1
        return set(names)
    monkeypatch.setattr(router, "_healthy_instances", cached_health)
    for _ in range(5):
        router._wake_waiter("playground/moonshotai/kimi-k3.1-pro")
    await asyncio.sleep(0.02)
    assert not waiting.done()
    assert calls <= 2
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting


@pytest.mark.asyncio
async def test_two_waiters_take_distinct_freed_slots(tmp_path, monkeypatch) -> None:
    router = _full_router(tmp_path, monkeypatch)
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "one"}],
    }
    first = asyncio.create_task(router._select(body))
    second = asyncio.create_task(router._select({
        **body, "messages": [{"role": "user", "content": "two"}],
    }))
    await _wait_until_queued(router, 2)
    router._release("kimi-k3.1-pro-ph01")
    router._release("kimi-k3.1-pro-vietnam01")
    chosen = await asyncio.wait_for(
        asyncio.gather(first, second), timeout=1
    )
    names = sorted(name for name, _ in chosen)
    assert names == ["kimi-k3.1-pro-ph01", "kimi-k3.1-pro-vietnam01"]
    assert router._queued_now == 0
    assert all(value <= 2 for value in router._inflight.values())


@pytest.mark.asyncio
async def test_queue_recheck_notices_capacity_without_release(
    tmp_path, monkeypatch,
) -> None:
    router = _full_router(tmp_path, monkeypatch)
    router._queue_recheck_s = 0.05
    router.cfg.router_queue_timeout_s = 5
    waiting = asyncio.create_task(router._select({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "recheck"}],
    }))
    await _wait_until_queued(router, 1)
    # Capacity can appear without a business release: a newly discovered node,
    # a recovered health probe or a lifecycle transition. The bounded recheck
    # must pick it up without an explicit wake.
    router._inflight["kimi-k3.1-pro-ph01"] = 1
    name, _ = await asyncio.wait_for(waiting, timeout=1)
    assert name == "kimi-k3.1-pro-ph01"
    assert router._queued_now == 0


@pytest.mark.asyncio
async def test_pinned_and_probe_never_wait_for_a_slot(tmp_path, monkeypatch) -> None:
    router = _full_router(tmp_path, monkeypatch)
    pinned, _ = await asyncio.wait_for(
        router._select({
            "model": "playground/moonshotai/kimi-k3.1-pro@ph01",
            "messages": [{"role": "user", "content": "pinned"}],
        }),
        timeout=0.5,
    )
    assert pinned == "kimi-k3.1-pro-ph01"
    probe, _ = await asyncio.wait_for(
        router._select({
            "model": "playground/moonshotai/kimi-k3.1-pro",
            "messages": [{"role": "user", "content": "probe"}],
        }, monitor_probe=True),
        timeout=0.5,
    )
    assert probe in router.instances
    assert router._queued_now == 0
    router._release_probe(probe)


@pytest.mark.asyncio
async def test_probe_release_wakes_waiting_business_request(tmp_path, monkeypatch) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    for name in router.instances:
        router._inflight[name] = 2
    probe, _ = await router._select({
        "model": model, "messages": [{"role": "user", "content": "probe"}],
    }, monitor_probe=True)
    waiting = asyncio.create_task(router._select({
        "model": model, "messages": [{"role": "user", "content": "business"}],
    }))
    await _wait_until_queued(router, 1)
    # A probe reservation counts toward wrapper capacity, so a fresh business
    # request queues instead of overfilling it. Its completion still wakes
    # waiters so they can re-check the slot it freed.
    router._release(probe)
    router._release_probe(probe)
    chosen, _ = await asyncio.wait_for(waiting, 0.5)
    assert chosen == probe
    assert router._probe_inflight[probe] == 0


@pytest.mark.asyncio
async def test_frozen_pin_and_missing_idle_metadata_keep_their_semantics(tmp_path, monkeypatch) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {
            "ok": True, "idle_freezer": {"state": "frozen"},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    pinned, _ = await router._select({
        "model": model + "@ph01", "messages": [{"role": "user", "content": "one"}],
    })
    assert pinned == "kimi-k3.1-pro-ph01"
    automatic, _ = await router._select({
        "model": model, "messages": [{"role": "user", "content": "one"}],
    })
    assert automatic == "kimi-k3.1-pro-vietnam01"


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
async def test_wrapper_in_use_blocks_admission_without_double_counting(
    tmp_path, monkeypatch,
) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    responses = {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 4, "queued": 0},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
        }),
    }
    router = healthy_router(tmp_path, monkeypatch, responses)
    body = {"model": model, "messages": [{"role": "user", "content": "one"}]}
    first, _ = await router._select(body)
    assert first == "kimi-k3.1-pro-ph01"
    # The wrapper already runs four requests; our reservation is the fifth.
    # Four of them are not ours, and our one is not counted twice.
    assert router._load("kimi-k3.1-pro-ph01") == 5
    assert router._inflight["kimi-k3.1-pro-ph01"] == 1
    second, _ = await router._select({
        **body, "messages": [{"role": "user", "content": "two"}],
    })
    assert second == "kimi-k3.1-pro-vietnam01"


@pytest.mark.asyncio
async def test_released_reservations_never_lower_observed_wrapper_use(
    tmp_path, monkeypatch,
) -> None:
    ph01 = "http://127.0.0.1:8000/health"
    responses = {
        ph01: FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 5, "queued": 0},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
        }),
    }
    router = healthy_router(tmp_path, monkeypatch, responses)
    node = "kimi-k3.1-pro-ph01"
    router._instance_states = {
        name: {"queue": {"max_concurrency": 5, "in_use": 0, "queued": 0}}
        for name in router.instances
    }
    for index in range(5):
        assert router._choose_free(
            [node], (KIMI, f"released-{index}"), time.monotonic(),
        ) == node
    router._health_cache = {}
    await router._healthy_instances(sorted(router.instances))
    assert router._sample_mark[node] == 5
    assert router._load(node) == 5
    for _ in range(5):
        router._release("kimi-k3.1-pro-ph01")
    assert router._inflight[node] == 0
    # No fresh sample has arrived: the wrapper may still hold those slots, so
    # a local release must not lower the observed occupancy.
    assert router._load(node) == 5
    assert not router._slot_free(node)
    # A fresh sample that reports empty clears it.
    responses[ph01] = FakeHTTPResponse(200, {
        "ok": True,
        "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
    })
    router._health_cache = {}
    await router._healthy_instances(sorted(router.instances))
    assert router._load(node) == 0
    assert router._slot_free(node)


@pytest.mark.asyncio
async def test_slow_sibling_probe_does_not_hide_new_reservations(
    tmp_path, monkeypatch,
) -> None:
    ph01 = "http://127.0.0.1:8000/health"
    vietnam = "http://127.0.0.1:8001/health"
    responses = {
        ph01: FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 4, "queued": 0},
        }),
        vietnam: FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
        }),
    }
    router = healthy_router(tmp_path, monkeypatch, responses)
    entered = asyncio.Event()
    release = asyncio.Event()

    class SlowSibling(FakeClient):
        async def get(self, url, timeout=None):
            if url == vietnam:
                entered.set()
                await release.wait()
            return await super().get(url, timeout=timeout)

    client = SlowSibling(responses)
    router._get_client = lambda: client
    task = asyncio.create_task(
        router._healthy_instances(sorted(router.instances))
    )
    await entered.wait()  # probe dispatched, per-node marks snapshotted
    # A real reservation lands while the sibling probe is still in flight.
    # The wrapper answered 4 before it, so the new lane makes five.
    node = "kimi-k3.1-pro-ph01"
    assert router._choose_free(
        [node], (KIMI, "sibling"), time.monotonic(),
    ) == node
    release.set()
    await task
    assert router._sample_mark[node] == 0
    assert router._load(node) == 5
    assert not router._slot_free(node)


@pytest.mark.asyncio
async def test_stale_health_gather_cannot_overwrite_a_newer_sample(
    tmp_path, monkeypatch,
) -> None:
    ph01 = "http://127.0.0.1:8000/health"
    vietnam = "http://127.0.0.1:8001/health"
    old = FakeHTTPResponse(200, {
        "ok": True,
        "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
    })
    new = FakeHTTPResponse(200, {
        "ok": True,
        "queue": {"max_concurrency": 5, "in_use": 5, "queued": 0},
    })
    responses = {
        vietnam: FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
        }),
        ph01: old,
    }
    router = healthy_router(tmp_path, monkeypatch, responses)
    gates = [asyncio.Event(), asyncio.Event()]
    payloads = [old, new]

    class Sequenced(FakeClient):
        def __init__(self) -> None:
            super().__init__(responses)
            self.ph01_calls = 0

        async def get(self, url, timeout=None):
            if url == ph01:
                index = self.ph01_calls
                self.ph01_calls += 1
                await gates[index].wait()
                self.get_calls.append(url)
                return payloads[index]
            return await super().get(url, timeout=timeout)

    client = Sequenced()
    router._get_client = lambda: client
    first = asyncio.create_task(
        router._healthy_instances(sorted(router.instances))
    )
    deadline = time.monotonic() + 1.0
    while client.ph01_calls < 1:
        assert time.monotonic() < deadline
        await asyncio.sleep(0)
    node = "kimi-k3.1-pro-ph01"
    router._instance_states[node] = {
        "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0}
    }
    for index in range(5):
        assert router._choose_free(
            [node], (KIMI, f"stale-{index}"), time.monotonic(),
        ) == node
    assert router._reserve_seq[node] == 5
    second = asyncio.create_task(
        router._healthy_instances(sorted(router.instances))
    )
    while client.ph01_calls < 2:
        assert time.monotonic() < deadline
        await asyncio.sleep(0)
    gates[1].set()
    await second
    gates[0].set()
    await first
    # The late, older answer must not replace the newer sample or its
    # baseline: after the reservations drain, the last wrapper report stands.
    for _ in range(5):
        router._release(node)
    assert router._sample_mark[node] == 5
    assert router._instance_states[node]["queue"]["in_use"] == 5
    assert router._load(node) == 5
    assert not router._slot_free(node)


@pytest.mark.asyncio
async def test_released_lanes_keep_counting_until_a_fresh_sample(
    tmp_path, monkeypatch,
) -> None:
    """Regression for the 21:16 incident: 2 in use, 2 released, 1 new lane."""
    ph01 = "http://127.0.0.1:8000/health"
    responses = {
        ph01: FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 2, "queued": 0},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
        }),
    }
    router = healthy_router(tmp_path, monkeypatch, responses)
    node = "kimi-k3.1-pro-ph01"
    # Two lanes accepted before the sample (the wrapper runs them).
    for index in range(2):
        assert router._choose_free(
            [node], (KIMI, f"pre-{index}"), time.monotonic(),
        ) == node
    await router._healthy_instances(sorted(router.instances))
    assert router._sample_mark[node] == 2
    assert router._load(node) == 2
    # Their races win: the router releases both, the wrapper still holds them.
    router._release(node)
    router._release(node)
    assert router._reserve_seq[node] == 2
    assert router._load(node) == 2
    # One post-sample lane stays live (the 13.556 race in the incident).
    assert router._choose_free(
        [node], (KIMI, "post"), time.monotonic(),
    ) == node
    assert router._load(node) == 3
    # A 5-slot wrapper already holds 2 released + 1 live: only two more fit.
    admitted = 0
    while router._choose_free(
        [node], (KIMI, f"new-{admitted}"), time.monotonic(),
    ) is not None:
        admitted += 1
    assert admitted == 2
    assert 2 + 1 + admitted == 5
    assert router._load(node) == 5
    assert not router._slot_free(node)
    # A fresh sample that covers the drained wrapper clears the debt.
    responses[ph01] = FakeHTTPResponse(200, {
        "ok": True,
        "queue": {"max_concurrency": 5, "in_use": 3, "queued": 0},
    })
    router._health_cache = {}
    await router._healthy_instances(sorted(router.instances))
    assert router._load(node) == 3
    assert router._slot_free(node)


@pytest.mark.asyncio
async def test_probe_reservation_advances_the_reservation_sequence(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    body = {"model": KIMI, "messages": [{"role": "user", "content": "probe"}]}
    chosen, _ = await router._select(body, monitor_probe=True)
    assert chosen == "kimi-k3.1-pro-ph01"
    assert router._reserve_seq[chosen] == 1
    assert router._probe_inflight[chosen] == 1
    router._release_probe(chosen)
    assert router._reserve_seq[chosen] == 1


@pytest.mark.asyncio
async def test_pinned_request_advances_the_reservation_sequence(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _fake = make_two_node_router(tmp_path, monkeypatch, {
        URL: FakeStreamResponse(200, OK_SSE),
        URL2: FakeStreamResponse(200, OK_SSE),
    })
    body = {
        "model": f"{KIMI}@ph01",
        "messages": [{"role": "user", "content": "hi"}],
    }
    response = await client.post("/v1/chat/completions", json=body)
    assert response.status_code == 200
    node = "kimi-k3.1-pro-ph01"
    assert backend._reserve_seq[node] == 1
    assert backend._inflight[node] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_race_rollback_does_not_advance_the_reservation_sequence(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    node = "kimi-k3.1-pro-ph01"
    assert router._choose_free(
        [node], (KIMI, "tentative"), time.monotonic(),
    ) == node
    assert router._reserve_seq[node] == 1
    before = (
        dict(router._affinity), router._routes_total,
        router._sticky_routes, router._overflow_routes,
    )
    router._race_rollback_selection(before, [node])
    assert router._inflight[node] == 0
    assert router._reserve_seq[node] == 0


@pytest.mark.asyncio
async def test_wrapper_queueing_is_treated_as_saturated(
    tmp_path, monkeypatch,
) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 1, "queued": 1},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
        }),
    })
    chosen, _ = await router._select({
        "model": model, "messages": [{"role": "user", "content": "one"}],
    })
    assert chosen == "kimi-k3.1-pro-vietnam01"
    # The skipped wrapper is still reported, not silently dropped.
    assert router.routing_metrics()["wrapper_queue"][
        "kimi-k3.1-pro-ph01"
    ]["queued"] == 1


@pytest.mark.asyncio
async def test_missing_wrapper_queue_keeps_router_counters(
    tmp_path, monkeypatch,
) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {"ok": True}),
    })
    now = time.monotonic()
    router._health_cache = {
        name: (True, now) for name in router.instances
    }
    router._inflight["kimi-k3.1-pro-ph01"] = 1
    assert router._load("kimi-k3.1-pro-ph01") == 1
    # Older wrappers keep the historical default capacity of two.
    router._inflight["kimi-k3.1-pro-ph01"] = 2
    chosen, _ = await router._select({
        "model": model, "messages": [{"role": "user", "content": "two"}],
    })
    assert chosen == "kimi-k3.1-pro-vietnam01"


@pytest.mark.asyncio
async def test_expired_wrapper_sample_is_refreshed_by_the_next_probe(
    tmp_path, monkeypatch,
) -> None:
    responses = {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 5, "queued": 0},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {"max_concurrency": 5, "in_use": 0, "queued": 0},
        }),
    }
    router = healthy_router(tmp_path, monkeypatch, responses)
    router._health_cache = {name: (True, 0.0) for name in router.instances}
    assert await router._healthy_instances(sorted(router.instances)) == set(
        router.instances
    )
    assert router._load("kimi-k3.1-pro-ph01") == 5
    response = responses["http://127.0.0.1:8000/health"]
    response._payload = {
        "ok": True,
        "queue": {"max_concurrency": 5, "in_use": 1, "queued": 0},
    }
    router._health_cache = {name: (True, 0.0) for name in router.instances}
    await router._healthy_instances(sorted(router.instances))
    assert router._load("kimi-k3.1-pro-ph01") == 1


@pytest.mark.asyncio
async def test_routing_metrics_expose_wrapper_queue_state(
    tmp_path, monkeypatch,
) -> None:
    responses = {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {
                "max_concurrency": 5, "in_use": 3, "queued": 2,
                "queue_waits_total": 7, "queue_wait_ms_avg": 12.5,
                "releases_total": 4, "slot_hold_samples_total": 3,
                "slot_hold_ms_avg": 12.5,
            },
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True,
            "queue": {
                "max_concurrency": 5, "in_use": 0, "queued": 0,
                "releases_total": 2, "slot_hold_samples_total": 2,
                "slot_hold_ms_avg": 5.0,
            },
        }),
    }
    router = healthy_router(tmp_path, monkeypatch, responses)
    assert router.routing_metrics()["wrapper_queue"] == {}
    assert router.routing_metrics()["wrapper_queue_totals"] == {
        "in_use": 0, "queued": 0, "nodes": 0, "nodes_queued": 0,
        "queue_waits_total": 0, "releases_total": 0,
        "slot_hold_samples_total": 0, "slot_hold_ms_avg": 0.0,
    }
    router._health_cache = {name: (True, 0.0) for name in router.instances}
    await router._healthy_instances(sorted(router.instances))
    metrics = router.routing_metrics()
    assert metrics["wrapper_queue"]["kimi-k3.1-pro-ph01"] == {
        "in_use": 3, "queued": 2, "max_concurrency": 5,
        "queue_waits_total": 7, "queue_wait_ms_avg": 12.5,
        "releases_total": 4, "slot_hold_samples_total": 3,
        "slot_hold_ms_avg": 12.5,
    }
    assert metrics["wrapper_queue"]["kimi-k3.1-pro-vietnam01"]["queued"] == 0
    assert metrics["wrapper_queue"]["kimi-k3.1-pro-vietnam01"][
        "slot_hold_samples_total"
    ] == 2
    assert metrics["wrapper_queue_totals"] == {
        "in_use": 3, "queued": 2, "nodes": 2, "nodes_queued": 1,
        "queue_waits_total": 7, "releases_total": 6,
        "slot_hold_samples_total": 5,
        # Sample-weighted: (12.5 * 3 + 5.0 * 2) / 5.
        "slot_hold_ms_avg": 9.5,
    }


@pytest.mark.asyncio
async def test_probe_uses_wrapper_reported_capacity(tmp_path, monkeypatch) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {
            "ok": True, "queue": {"max_concurrency": 1},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True, "queue": {"max_concurrency": 3},
        }),
    })
    body = {"model": model, "messages": [{"role": "user", "content": "one"}]}
    first, _ = await router._select(body)
    assert first == "kimi-k3.1-pro-ph01"
    probe, _ = await router._select(body, monitor_probe=True)
    assert probe == "kimi-k3.1-pro-vietnam01"
    assert router._load("kimi-k3.1-pro-ph01") == 1


@pytest.mark.asyncio
async def test_admission_uses_wrapper_reported_capacity(tmp_path, monkeypatch) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {
            "ok": True, "queue": {"max_concurrency": 1},
        }),
        "http://127.0.0.1:8001/health": FakeHTTPResponse(200, {
            "ok": True, "queue": {"max_concurrency": 3},
        }),
    })
    body = {"model": model, "messages": [{"role": "user", "content": "one"}]}
    first, _ = await router._select(body)
    assert first == "kimi-k3.1-pro-ph01"
    second, _ = await router._select({
        **body, "messages": [{"role": "user", "content": "two"}],
    })
    assert second == "kimi-k3.1-pro-vietnam01"
    third, _ = await router._select({
        **body, "messages": [{"role": "user", "content": "three"}],
    })
    assert third == "kimi-k3.1-pro-vietnam01"
    # Raising the cap published by a running wrapper frees router capacity.
    router._instance_states["kimi-k3.1-pro-ph01"] = {
        "queue": {"max_concurrency": 2},
    }
    fourth, _ = await router._select({
        **body, "messages": [{"role": "user", "content": "four"}],
    })
    assert fourth == "kimi-k3.1-pro-ph01"
    fifth, _ = await router._select({
        **body, "messages": [{"role": "user", "content": "five"}],
    })
    assert fifth == "kimi-k3.1-pro-vietnam01"
    waiting = asyncio.create_task(router._select({
        **body, "messages": [{"role": "user", "content": "six"}],
    }))
    await _wait_until_queued(router, 1)
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting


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
async def test_probes_use_unified_models_without_business_counters(
    tmp_path, monkeypatch,
) -> None:
    ok = FakeHTTPResponse(200, {"ok": True})
    backend, client, _ = make_router_app(
        tmp_path,
        monkeypatch,
        {"http://127.0.0.1:8000/health": ok},
        api_keys="k1,k2",
    )
    calls = []
    nim_selections = []
    capacity_samples = []

    async def select_nim(model, session, *, count=True):
        nim_selections.append((model, session, count))
        return 0

    monkeypatch.setattr(backend.nim_pool, "_auto_select", select_nim)

    async def fake_measure(
        _, *, url, payload, headers, timeout, skip_error_body=False, outer_deadline=False,
    ):
        capacity_samples.append((
            sum(backend._probe_inflight.values()),
            sum(backend.nim_pool._probe_inflight.values()),
        ))
        calls.append({
            "url": url, "payload": payload, "headers": headers, "timeout": timeout,
        })
        return {
            "ok": True,
            "http_status": 200,
            "ttft_ms": 320,
            "completion_tokens": 80,
            "elapsed_ms": 2000,
            "tps": 40.0,
            "error": None,
        }

    monkeypatch.setattr("nim_openai.router.measure_stream", fake_measure)
    monkeypatch.setattr(probe, "measure_stream", fake_measure)
    await backend.probe_models()

    probes = backend.routing_metrics()["probes"]
    assert set(probes) == {
        "playground/moonshotai/kimi-k3.1-pro",
        *nim_pool.NIM_MODELS,
    }
    pg = probes["playground/moonshotai/kimi-k3.1-pro"]
    nim = probes["nim/z-ai/glm-5.3-flash"]
    kimi = probes["nim/moonshotai/kimi-k3.1-pro"]
    assert pg["status"] == "healthy" and pg["target"] == "@ph01"
    assert nim["status"] == "healthy" and nim["target"] == "@account-1"
    assert kimi["status"] == "healthy" and kimi["target"] == "@account-1"
    assert pg["tps"] == nim["tps"] == kimi["tps"] == 40.0
    assert pg["ttft_ms"] == nim["ttft_ms"] == kimi["ttft_ms"] == 320
    history = backend.routing_metrics()["probe_history"]
    assert len(history) == len(probes)
    assert history[pg["model"]][0]["completion_tokens"] == 80
    assert history[pg["model"]][0]["ttft_ms"] == 320
    nim_models = {
        call["payload"]["model"] for call in calls if call["url"] == NIM_URL
    }
    assert nim_models == set(nim_pool.NIM_UPSTREAM_MODELS.values())
    assert all(call["payload"]["stream"] is True for call in calls)
    assert all(call["payload"]["max_tokens"] == 100 for call in calls)
    assert all(
        call["payload"]["stream_options"] == {"include_usage": True}
        for call in calls
    )
    pg_call = next(call for call in calls if call["url"] == URL)
    credential = pg_call["headers"]["x-nim-monitor-probe"]
    assert valid_probe_header(credential, "test-probe-key")
    assert not valid_probe_header("1", "test-probe-key")
    assert pg_call["timeout"] == 250
    assert all(
        not any(key.startswith("_nim_") for key in call["payload"])
        for call in calls
    )
    assert all(
        call["payload"]["messages"][0]["content"].startswith("Count from 1 to 100")
        for call in calls
    )
    assert all(
        "probe" not in call["payload"]["messages"][0]["content"]
        for call in calls
    )
    assert len(nim_selections) == len(nim_pool.NIM_MODELS)
    assert all(selected[2] is False and selected[1] for selected in nim_selections)
    assert all("authorization" not in call["headers"] or call["url"] == NIM_URL
               for call in calls)
    assert all(pg_load or nim_load for pg_load, nim_load in capacity_samples)
    assert not backend.nim_pool._affinity

    routing = backend.routing_metrics()
    assert routing["routes_total"] == 0
    assert routing["sticky_routes"] == 0
    assert sum(routing["inflight"].values()) == 0
    models_state = backend.nim_pool.snapshot()["models_state"]
    assert set(models_state) == set(nim_pool.NIM_MODELS)
    for nim_state in models_state.values():
        assert nim_state["routes_total"] == 0
        assert nim_state["sticky_routes"] == 0
        assert nim_state["inflight"] == 0
        assert all(
            account["requests_total"] == 0 and account["errors_total"] == 0
            for account in nim_state["accounts"].values()
        )
    assert sum(backend.nim_pool._probe_inflight.values()) == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_failed_and_stale_probes_hide_measurements(tmp_path, monkeypatch) -> None:
    ok = FakeHTTPResponse(200, {"ok": True})
    backend, client, _ = make_router_app(
        tmp_path,
        monkeypatch,
        {"http://127.0.0.1:8000/health": ok},
        api_keys="k1",
    )

    async def failing_measure(*args, **kwargs):
        return {
            "ok": False,
            "http_status": 503,
            "ttft_ms": 100,
            "completion_tokens": 20,
            "elapsed_ms": 500,
            "tps": 40.0,
            "error": "upstream unavailable",
        }

    monkeypatch.setattr("nim_openai.router.measure_stream", failing_measure)
    monkeypatch.setattr(probe, "measure_stream", failing_measure)
    await backend.probe_models()
    probes = backend.routing_metrics()["probes"]
    failed = probes["playground/moonshotai/kimi-k3.1-pro"]
    assert failed["status"] == "unhealthy"
    assert failed["error"] == "upstream unavailable"
    assert failed["tps"] is None and failed["ttft_ms"] is None
    assert backend.routing_metrics()["probe_history"] == {}

    backend._probes["playground/moonshotai/kimi-k3.1-pro"].update({
        "status": "healthy",
        "checked_ts": time.time() - 1000,
        "tps": 12.0,
        "ttft_ms": 200,
        "error": None,
    })
    stale = backend.routing_metrics()["probes"]["playground/moonshotai/kimi-k3.1-pro"]
    assert stale["status"] == "unknown" and stale["stale"] is True
    assert stale["tps"] is None and stale["ttft_ms"] is None
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_probe_models_does_not_dispatch_recovered_nim_model(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {}, api_keys="k1",
    )
    calls = []

    async def fake_probe_model(provider, model):
        calls.append((provider, model))

    monkeypatch.setattr(backend, "_probe_model", fake_probe_model)
    recovered = {"nim/z-ai/glm-5.3-flash"}
    await backend.probe_models(skip_nim_models=recovered)
    assert ("nim", "nim/z-ai/glm-5.3-flash") not in calls
    assert ("nim", "nim/moonshotai/kimi-k3.1-pro") in calls
    assert ("playground", "playground/moonshotai/kimi-k3.1-pro") in calls
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_probe_cycle_drains_more_than_one_recovery_batch(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class RecoveryClient:
        def __init__(self) -> None:
            self.mode = "limited"
            self.calls: list[str] = []

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            key = headers["authorization"]
            self.calls.append(key)
            if self.mode == "limited":
                return FakeStreamResponse(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            return FakeStreamResponse(200, (
                b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n',
                b"data: [DONE]\n\n",
            ))

    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {}, api_keys="k1,k2,k3",
    )
    fake = RecoveryClient()
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    for index in range(3):
        assert (await backend.nim_pool.forward(body, base, index)).status_code == 429

    clock[0] = 1300.0
    fake.mode = "recover"
    fake.calls.clear()

    async def fake_probe_models(*, skip_nim_models=None):
        assert base in skip_nim_models

    monkeypatch.setattr(backend, "probe_models", fake_probe_models)
    await backend._probe_cycle()
    assert set(fake.calls) == {"Bearer k1", "Bearer k2", "Bearer k3"}
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_blocked_recovery_batch_does_not_stall_regular_probes(
    tmp_path, monkeypatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(nim_pool.time, "time", lambda: clock[0])

    class BlockingResponse(FakeStreamResponse):
        async def aiter_bytes(self):
            await asyncio.Future()
            yield b""

    class RecoveryClient:
        def __init__(self) -> None:
            self.mode = "limited"
            self.calls: list[str] = []

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None, timeout: float | None = None):
            key = headers["authorization"]
            self.calls.append(key)
            if self.mode == "limited":
                return FakeStreamResponse(
                    429, payload={"status": 429, "title": "Too Many Requests"},
                )
            if key in {"Bearer k1", "Bearer k2"}:
                return BlockingResponse(200)
            return FakeStreamResponse(200, (
                b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n',
                b"data: [DONE]\n\n",
            ))

    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {}, api_keys="k1,k2,k3",
    )
    backend.cfg.nim_probe_timeout_s = 0.02
    fake = RecoveryClient()
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    for index in range(3):
        assert (await backend.nim_pool.forward(body, base, index)).status_code == 429

    clock[0] = 1300.0
    fake.mode = "recover"
    fake.calls.clear()
    probed = asyncio.Event()
    calls_before_probe: list[str] = []

    async def fake_probe_models(*, skip_nim_models=None):
        calls_before_probe.extend(fake.calls)
        probed.set()

    monkeypatch.setattr(backend, "probe_models", fake_probe_models)
    started = time.monotonic()
    await backend._probe_cycle()
    assert time.monotonic() - started < 0.5
    assert probed.is_set()
    assert calls_before_probe == []  # regular probes run before recovery
    assert "Bearer k3" in fake.calls  # later batches drain without a 5m wait
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_probe_cycle_skips_regular_probe_after_recovery(
    tmp_path, monkeypatch,
) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    recovered = {"nim/z-ai/glm-5.3-flash"}
    seen = {}
    due = iter([recovered, set()])

    async def fake_recover_due():
        return set()

    async def fake_probe_models(*, skip_nim_models=None):
        seen["skip"] = skip_nim_models

    monkeypatch.setattr(
        router.nim_pool, "due_recovery_models", lambda: next(due, set()),
    )
    monkeypatch.setattr(router.nim_pool, "recover_due", fake_recover_due)
    monkeypatch.setattr(router, "probe_models", fake_probe_models)
    await router._probe_cycle()
    assert seen["skip"] == recovered
    await router.close()


@pytest.mark.asyncio
async def test_router_startup_runs_probe_loop_and_close_cancels(tmp_path, monkeypatch) -> None:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    started = asyncio.Event()

    async def fake_probe_models(*, skip_nim_models=None):
        started.set()

    monkeypatch.setattr(router, "probe_models", fake_probe_models)
    await router.startup()
    await asyncio.wait_for(started.wait(), timeout=1)
    assert router._probe_task is not None and not router._probe_task.done()
    await router.close()
    assert router._probe_task is None


@pytest.mark.asyncio
async def test_probe_occupancy_counts_toward_business_capacity(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    now = time.monotonic()
    router._health_cache = {
        name: (True, now) for name in router.instances
    }
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "probe"}],
    }

    async def cached_health(names):
        assert names == list(router.instances)
        return set(names)

    monkeypatch.setattr(router, "_healthy_instances", cached_health)
    name, _ = await router._select(body, monitor_probe=True)
    assert name == "kimi-k3.1-pro-ph01"
    assert router._probe_inflight[name] == 1
    assert router._inflight.get(name, 0) == 0
    assert router._routes_total == 0 and not router._affinity
    assert router.routing_metrics()["probe_inflight"] == {name: 1}
    router._inflight[name] = 1
    assert sum(router._inflight.values()) == 1
    # The wrapper semaphore is shared: the running probe now owns the second
    # slot, so a second business request must not stack on top of it.
    business = {
        **body, "messages": [{"role": "user", "content": "business"}],
    }
    router._affinity[(body["model"], session_key(business))] = (name, now)
    other, _ = await router._select(business)
    assert other == "kimi-k3.1-pro-vietnam01"
    assert router._inflight[name] == 1
    assert router._inflight[other] == 1
    assert router._overflow_routes == 1
    router._release(other)
    router._release_probe(name)
    assert router._probe_inflight[name] == 0
    assert router._inflight[name] == 1
    assert router.routing_metrics()["probe_inflight"] == {}


@pytest.mark.asyncio
async def test_business_never_overfills_a_probe_busy_wrapper(
    tmp_path, monkeypatch,
) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {})
    now = time.monotonic()
    router._health_cache = {
        name: (True, now) for name in router.instances
    }

    async def cached_health(names):
        return set(names)

    monkeypatch.setattr(router, "_healthy_instances", cached_health)
    # Every wrapper already runs one probe and one business request: the two
    # shared slots are full even though business inflight is only one.
    for name in router.instances:
        router._inflight[name] = 1
        router._probe_inflight[name] = 1

    waiting = asyncio.create_task(router._select({
        "model": model,
        "messages": [{"role": "user", "content": "business"}],
    }))
    await _wait_until_queued(router, 1)
    assert all(value == 1 for value in router._inflight.values())

    # Releasing the probe frees the slot it held. The oldest waiter takes that
    # exact slot, so the wrapper never receives a third concurrent request.
    router._release_probe("kimi-k3.1-pro-ph01")
    chosen, _ = await asyncio.wait_for(waiting, timeout=1)
    assert chosen == "kimi-k3.1-pro-ph01"
    assert router._inflight[chosen] == 2
    assert router._probe_inflight[chosen] == 0
    assert router._queued_now == 0


@pytest.mark.asyncio
async def test_business_routing_prefers_lower_business_load_with_probe_elsewhere(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    now = time.monotonic()
    router._health_cache = {
        name: (True, now) for name in router.instances
    }

    async def cached_health(names):
        return set(names)

    monkeypatch.setattr(router, "_healthy_instances", cached_health)
    # ph01 carries a probe reservation but no business; vietnam01 carries one
    # business request and no probe. Both nodes are free (load 1 < capacity 2).
    router._probe_inflight["kimi-k3.1-pro-ph01"] = 1
    router._inflight["kimi-k3.1-pro-vietnam01"] = 1
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "business a"}],
    }
    chosen, _ = await router._select(body)
    # Ordering ignores probe reservations: ph01 has the lower business load,
    # so that is where the request lands.
    assert chosen == "kimi-k3.1-pro-ph01"
    assert router._inflight[chosen] == 1
    # Swap the roles: with the probe on vietnam01 and ph01 ahead only by
    # name, business ordering must still prefer the node with less business.
    router._probe_inflight["kimi-k3.1-pro-ph01"] = 0
    router._probe_inflight["kimi-k3.1-pro-vietnam01"] = 1
    router._inflight["kimi-k3.1-pro-ph01"] = 1
    router._inflight["kimi-k3.1-pro-vietnam01"] = 0
    swapped = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "business b"}],
    }
    chosen, _ = await router._select(swapped)
    assert chosen == "kimi-k3.1-pro-vietnam01"
    assert router._inflight[chosen] == 1


@pytest.mark.asyncio
async def test_sticky_session_moves_when_sticky_node_is_probe_full(
    tmp_path, monkeypatch,
) -> None:
    model = "playground/moonshotai/kimi-k3.1-pro"
    router = healthy_router(tmp_path, monkeypatch, {})
    now = time.monotonic()
    router._health_cache = {
        name: (True, now) for name in router.instances
    }

    async def cached_health(names):
        return set(names)

    monkeypatch.setattr(router, "_healthy_instances", cached_health)
    body = {
        "model": model,
        "messages": [{"role": "user", "content": "sticky"}],
    }
    key = (model, session_key(body))
    router._affinity[key] = ("kimi-k3.1-pro-ph01", now)
    # ph01 runs one business request and one probe: load 2, at capacity.
    # vietnam01 is free, so the sticky session must overflow onto it.
    router._inflight["kimi-k3.1-pro-ph01"] = 1
    router._probe_inflight["kimi-k3.1-pro-ph01"] = 1
    chosen, _ = await router._select(body)
    assert chosen == "kimi-k3.1-pro-vietnam01"
    assert router._overflow_routes == 1
    assert router._affinity[key][0] == "kimi-k3.1-pro-vietnam01"


@pytest.mark.asyncio
async def test_playground_probe_releases_capacity_on_success_error_and_cancel(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    router._health_cache = {
        name: (True, time.monotonic()) for name in router.instances
    }
    started = asyncio.Event()

    async def blocked(*args, **kwargs):
        started.set()
        await asyncio.Future()

    monkeypatch.setattr("nim_openai.router.measure_stream", blocked)
    task = asyncio.create_task(router._probe_model(
        "playground", "playground/moonshotai/kimi-k3.1-pro",
    ))
    await asyncio.wait_for(started.wait(), timeout=1)
    assert sum(router._probe_inflight.values()) == 1
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert sum(router._probe_inflight.values()) == 0
    assert not router._probe_dispatch


@pytest.mark.asyncio
async def test_probe_snapshot_expires_while_measurement_is_hung(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    model = "playground/moonshotai/kimi-k3.1-pro"
    router._probes[model] = router._empty_probe_state("playground", model)
    router._probe_dispatch[model] = time.time() - 851
    snapshot = router.routing_metrics()["probes"][model]
    assert snapshot["status"] == "unknown"
    assert snapshot["stale"] is True
    assert snapshot["tps"] is None and snapshot["ttft_ms"] is None


@pytest.mark.asyncio
async def test_new_dispatch_does_not_refresh_previous_result_age(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    model = "playground/moonshotai/kimi-k3.1-pro"
    state = router._empty_probe_state("playground", model, status="healthy")
    state.update({
        "checked_ts": time.time() - 851,
        "tps": 20.0,
        "ttft_ms": 400,
    })
    router._probes[model] = state
    router._probe_dispatch[model] = time.time()
    snapshot = router.routing_metrics()["probes"][model]
    assert snapshot["status"] == "unknown"
    assert snapshot["stale"] is True
    assert snapshot["tps"] is None and snapshot["ttft_ms"] is None


@pytest.mark.asyncio
async def test_probe_health_uses_normal_checks_but_not_business_affinity(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    calls = []

    async def healthy(names):
        calls.append(list(names))
        return set(names)

    monkeypatch.setattr(router, "_healthy_instances", healthy)

    timings = {
        "wake_ms": 12.0, "captcha_ms": 950.0,
        "upstream_headers_ms": 40000.0, "first_token_ms": 1800.0,
    }

    async def successful(*args, **kwargs):
        return {
            "ok": True, "tps": 20.0, "ttft_ms": 400, "timings": timings,
        }

    monkeypatch.setattr("nim_openai.router.measure_stream", successful)
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "same"}],
    }
    await router._probe_model("playground", body["model"])
    assert calls and calls[-1] == list(router.instances)
    assert router._routes_total == 0 and not router._affinity
    assert router._probe_snapshot()[body["model"]]["timings"] == timings


def test_disabled_step_model_is_not_probed(tmp_path, monkeypatch) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    make_instance(tmp_path, "ph01__step-5-preview", 7900)
    router.instances = discover_instances(str(tmp_path / "instances"))
    assert router._probe_targets() == [
        ("playground", "playground/moonshotai/kimi-k3.1-pro")
    ]


@pytest.mark.asyncio
async def test_concurrent_cycles_share_each_model_attempt(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    router._health_cache = {
        name: (True, time.monotonic()) for name in router.instances
    }
    started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def blocked(*args, **kwargs):
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()
        return {"ok": True, "tps": 20.0, "ttft_ms": 400}

    monkeypatch.setattr("nim_openai.router.measure_stream", blocked)
    first = asyncio.create_task(router.probe_models())
    await asyncio.wait_for(started.wait(), timeout=1)
    await asyncio.gather(*(router.probe_models() for _ in range(5)))
    assert not first.done()
    assert calls == 1
    assert sum(router._probe_inflight.values()) == 1
    release.set()
    await first
    assert calls == 1
    assert not router._probe_attempts
    assert sum(router._probe_inflight.values()) == 0


@pytest.mark.asyncio
async def test_total_probe_deadline_includes_selection(
    tmp_path, monkeypatch,
) -> None:
    router = healthy_router(tmp_path, monkeypatch, {})
    router.cfg.nim_probe_timeout_s = 0.02
    selected = asyncio.Event()

    async def blocked_selection(*args, **kwargs):
        selected.set()
        await asyncio.Future()

    monkeypatch.setattr(router, "_select", blocked_selection)
    model = "playground/moonshotai/kimi-k3.1-pro"
    started = time.monotonic()
    await router._probe_model("playground", model)
    elapsed = time.monotonic() - started
    assert selected.is_set()
    assert elapsed < 0.5
    state = router.routing_metrics()["probes"][model]
    assert state["status"] == "unhealthy"
    assert "total timeout" in state["error"]
    assert state["tps"] is None and state["ttft_ms"] is None
    assert not router._probe_attempts
    assert not router._probe_dispatch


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
async def test_health_excludes_disabled_nodes_but_keeps_them_visible(
    tmp_path, monkeypatch,
) -> None:
    make_instance(tmp_path, "ph01__step-5-preview", 7911)
    env = tmp_path / "instances" / "ph01__step-5-preview" / "env"
    env.write_text(
        env.read_text() + "NIM_PUBLIC_MODEL=playground/stepfun-ai/step-5-preview\n",
        encoding="utf-8",
    )
    backend, client, _ = make_router_app(tmp_path, monkeypatch, {})
    backend.instances = discover_instances(backend.cfg.router_instances_dir)
    backend.apply_lifecycle({
        "models": {
            "playground/moonshotai/kimi-k3.1-pro": {
                "state": "ready",
                "nodes": {"kimi-k3.1-pro-ph01": "ready"},
            },
            "playground/stepfun-ai/step-5-preview": {
                "state": "disabled",
                "nodes": {"ph01__step-5-preview": "unavailable"},
            },
        },
    })
    await backend.refresh()
    backend._health_cache = {}

    async def unexpected_health(names):
        assert names == ["kimi-k3.1-pro-ph01"]
        return set(names)

    monkeypatch.setattr(backend, "_healthy_instances", unexpected_health)
    response = await client.get("/health")
    assert response.status_code == 200
    health = response.json()
    assert health["ok"] is True
    assert health["instance_count"] == 1
    assert health["inactive_instance_count"] == 1
    assert health["instances"] == [{"name": "kimi-k3.1-pro-ph01", "ok": True}]
    assert health["inactive_instances"] == [{
        "name": "ph01__step-5-preview", "enabled": False,
    }]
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


def test_ready_lifecycle_step_is_probed_despite_registry_default(
    tmp_path,
) -> None:
    make_instance(tmp_path, "ph01__step-5-preview", 7911)
    router = RouterBackend(Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(tmp_path / "no-keys.env"),
    ))
    # The registry keeps Step disabled by default; lifecycle readiness is an
    # explicit runtime override and must still enable the unified TPS probe.
    assert router._probe_targets() == []
    router.apply_lifecycle({
        "version": 1,
        "models": {
            "playground/stepfun-ai/step-5-preview": {
                "state": "ready",
                "nodes": {"ph01__step-5-preview": "ready"},
            }
        },
    })
    assert ("playground", "playground/stepfun-ai/step-5-preview") in (
        router._probe_targets()
    )


@pytest.mark.asyncio
async def test_nim_non_stream_timeout_returns_504(tmp_path, monkeypatch) -> None:
    class TimeoutClient(FakeClient):
        def stream(self, *args, **kwargs):
            raise httpx.ReadTimeout("k1 must not escape")

    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {}, api_keys="k1",
    )
    monkeypatch.setattr(
        NimKeyPool, "_get_client", lambda self: TimeoutClient({}),
    )
    r = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert r.status_code == 504
    assert r.json()["error"]["code"] == "upstream_timeout"
    assert "upstream read timeout after 300s" in r.text
    assert "ReadTimeout('')" not in r.text
    assert "k1 must not escape" not in r.text
    assert "k1 must not escape" not in json.dumps(backend.nim_pool.snapshot())
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.errors == 1 and leaf.inflight == 0
    assert leaf.last_error == (
        "upstream read timeout after 300s (waiting for response headers)"
    )
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_playground_non_stream_timeout_returns_504(
    tmp_path, monkeypatch,
) -> None:
    class TimeoutClient(FakeClient):
        def stream(self, *args, **kwargs):
            raise httpx.ReadTimeout("wrapper-secret must not escape")

    responses = {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
    }
    backend, client, _ = make_router_app(tmp_path, monkeypatch, responses)
    monkeypatch.setattr(
        RouterBackend, "_get_client", lambda self: TimeoutClient(responses),
    )
    r = await client.post("/v1/chat/completions", json={
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert r.status_code == 504
    assert r.json()["error"]["code"] == "upstream_timeout"
    assert "upstream read timeout after 300s" in r.text
    assert "wrapper-secret" not in r.text
    assert backend._inflight["kimi-k3.1-pro-ph01"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["nim", "playground"])
async def test_stream_connect_timeout_returns_504_for_other_providers(
    tmp_path, monkeypatch, provider,
) -> None:
    class TimeoutClient(FakeClient):
        def stream(self, *args, **kwargs):
            raise httpx.ReadTimeout("")

    responses = {
        "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
    }
    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, responses, api_keys="k1",
    )
    if provider == "nim":
        monkeypatch.setattr(
            NimKeyPool, "_get_client", lambda self: TimeoutClient({}),
        )
        model = "nim/z-ai/glm-5.3-flash"
    else:
        monkeypatch.setattr(
            RouterBackend, "_get_client", lambda self: TimeoutClient(responses),
        )
        model = "playground/moonshotai/kimi-k3.1-pro"
    response = await client.post("/v1/chat/completions", json={
        "model": model,
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    })
    assert response.status_code == 504
    assert response.json()["error"]["code"] == "upstream_timeout"
    assert "waiting for response headers" in response.text
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_read_timeout_during_aggregation_returns_504(
    tmp_path, monkeypatch,
) -> None:
    class TimeoutStream(FakeStreamResponse):
        async def aiter_bytes(self):
            yield b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
            raise httpx.ReadTimeout("k1 must not escape")

    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: TimeoutStream(200)}, api_keys="k1",
    )
    response = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 504
    assert response.json()["error"]["code"] == "upstream_timeout"
    assert "non-streaming response" in response.text
    assert "partial" not in response.text
    assert "k1 must not escape" not in response.text
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.errors == 1 and leaf.inflight == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_malformed_aggregated_usage_does_not_clear_cooldown(
    tmp_path, monkeypatch,
) -> None:
    class SequentialClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"error": {"message": "rate limited"}},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            return self.response

    fake = SequentialClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, 0)).status_code == 429

    fake.response = FakeStreamResponse(200, (
        b'data: {"choices":[{"index":0,"delta":{"content":"ok"},'
        b'"finish_reason":"stop"}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":"bad",'
        b'"completion_tokens":1}}\n\n',
        b"data: [DONE]\n\n",
    ))
    with pytest.raises(ValueError):
        await pool.forward(body, base, 0)

    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["errors_total"] == 2
    assert state["prompt_tokens_total"] == 0
    assert state["completion_tokens_total"] == 0
    assert state["last_success_ts"] is None
    await pool.close()


@pytest.mark.asyncio
async def test_nim_non_object_usage_does_not_clear_cooldown(
    tmp_path, monkeypatch,
) -> None:
    class SequentialClient:
        def __init__(self) -> None:
            self.response = FakeStreamResponse(
                429, payload={"error": {"message": "rate limited"}},
            )

        def stream(self, method: str, url: str, json: Any = None, headers: dict | None = None):
            return self.response

    fake = SequentialClient()
    pool = NimKeyPool(Config(), ["k1"])
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    body = {
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base = "nim/z-ai/glm-5.3-flash"
    assert (await pool.forward(body, base, 0)).status_code == 429

    fake.response = FakeStreamResponse(200, (
        b'data: {"choices":[{"index":0,"delta":{"content":"ok"},'
        b'"finish_reason":"stop"}]}\n\n',
        b'data: {"choices":[],"usage":"bad"}\n\n',
        b"data: [DONE]\n\n",
    ))
    with pytest.raises(OpenAIError) as exc:
        await pool.forward(body, base, 0)
    assert exc.value.code == "upstream_protocol_error"

    state = pool.snapshot()["models_state"][base]["accounts"]["account-1"]
    assert state["rate_limit_state"] == "cooling"
    assert state["errors_total"] == 2
    assert state["last_success_ts"] is None
    await pool.close()


@pytest.mark.asyncio
async def test_nim_error_body_read_timeout_returns_504(
    tmp_path, monkeypatch,
) -> None:
    class TimeoutBody(FakeStreamResponse):
        async def aread(self) -> bytes:
            raise httpx.ReadTimeout("k1 must not escape")

    backend, client, _ = make_router_app(
        tmp_path, monkeypatch, {NIM_URL: TimeoutBody(500)}, api_keys="k1",
    )
    response = await client.post("/v1/chat/completions", json={
        "model": "nim/z-ai/glm-5.3-flash",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 504
    assert response.json()["error"]["code"] == "upstream_timeout"
    assert "reading error response" in response.text
    assert "k1 must not escape" not in response.text
    leaf = backend.nim_pool._leaf("nim/z-ai/glm-5.3-flash", 0)
    assert leaf.errors == 1 and leaf.inflight == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_playground_error_body_read_timeout_returns_504(
    tmp_path, monkeypatch,
) -> None:
    class TimeoutBody(FakeStreamResponse):
        async def aread(self) -> bytes:
            raise httpx.ReadTimeout("wrapper-secret must not escape")

    backend, client, _ = make_router_app(
        tmp_path,
        monkeypatch,
        {
            URL: TimeoutBody(500),
            "http://127.0.0.1:8000/health": FakeHTTPResponse(200, {"ok": True}),
        },
    )
    response = await client.post("/v1/chat/completions", json={
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}],
    })
    assert response.status_code == 504
    assert response.json()["error"]["code"] == "upstream_timeout"
    assert "reading error response" in response.text
    assert "wrapper-secret must not escape" not in response.text
    assert backend._inflight["kimi-k3.1-pro-ph01"] == 0
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_nim_probe_timeout_releases_only_pool_slot(tmp_path, monkeypatch):
    """A second cancellation during HTTP/1.1 cleanup strands an ACTIVE connection."""
    import httpcore

    router, app_client, _ = make_router_app(tmp_path, monkeypatch, {}, api_keys="k1")
    router.cfg.nim_probe_timeout_s = 0.2
    model = "nim/z-ai/glm-5.3-flash"
    received = asyncio.Event()

    async def upstream(reader, writer):
        try:
            line = await reader.readline()
            if line.startswith(b"POST"):
                received.set()
                await reader.read()  # stall before headers until client disconnects
            else:
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                await writer.drain()
        finally:
            writer.close()

    # Widen the normal scheduling gap between selection and transport, then
    # keep cleanup pending across the second deadline on the old code.
    select = router.nim_pool._auto_select
    close = httpcore.AsyncHTTP11Connection._response_closed

    async def slow_select(*args, **kwargs):
        await asyncio.sleep(0.04)
        return await select(*args, **kwargs)

    async def slow_close(self):
        await asyncio.sleep(0.08)
        await close(self)

    monkeypatch.setattr(router.nim_pool, "_auto_select", slow_select)
    monkeypatch.setattr(httpcore.AsyncHTTP11Connection, "_response_closed", slow_close)
    server = await asyncio.start_server(upstream, "127.0.0.1", 0)
    url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    monkeypatch.setattr(nim_pool, "NIM_UPSTREAM", url)
    async with server, app_client, httpx.AsyncClient(
        trust_env=False, limits=httpx.Limits(max_connections=1),
    ) as client:
        monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: client)
        await router._probe_model("nim", model)
        assert received.is_set()
        assert (await client.get(url, timeout=0.5)).status_code == 200
    await router.close()
