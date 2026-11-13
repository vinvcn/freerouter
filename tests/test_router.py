from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from nim_openai.config import Config
from nim_openai.errors import OpenAIError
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
    router = RouterBackend(Config(router_instances_dir=str(tmp_path / "instances")))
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
        self.stream_calls: list[tuple[str, Any]] = []
        self.post_calls: list[tuple[str, Any]] = []

    def stream(self, method: str, url: str, json: Any = None) -> FakeStreamResponse:
        self.stream_calls.append((json.get("model") if isinstance(json, dict) else json, json))
        return self.responses[url]

    async def post(self, url: str, json: Any = None) -> FakeHTTPResponse:
        self.post_calls.append((url, json))
        return self.responses[url]

    async def get(self, url: str) -> FakeHTTPResponse:
        return self.responses[url]


URL = "http://127.0.0.1:8000/v1/chat/completions"


def make_router_app(
    tmp_path, monkeypatch, responses: dict[str, Any]
) -> tuple[RouterBackend, httpx.AsyncClient, FakeClient]:
    make_instance(tmp_path, "kimi-k3.1-pro-ph01", 8000)
    fake = FakeClient(responses)
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    cfg = Config(router_instances_dir=str(tmp_path / "instances"))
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
