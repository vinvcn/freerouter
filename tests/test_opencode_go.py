from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from nim_openai import opencode_go
from nim_openai.config import Config
from nim_openai.nim_pool import NimKeyPool
from nim_openai.opencode_go import (
    OPENCODE_GO_MODELS,
    OPENCODE_GO_UPSTREAM,
    OPENCODE_GO_USER_AGENT,
    OpenCodeGoBackend,
    load_api_key,
    session_id,
)
from nim_openai.router import RouterBackend
from nim_openai.server import create_app

GO_MODEL = OPENCODE_GO_MODELS[0]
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


class FakeClient:
    def __init__(self, responses: dict[str, Any]) -> None:
        self.responses = responses
        self.stream_calls: list[tuple[str, dict[str, Any], dict[str, str]]] = []
        self.post_calls: list[tuple[str, dict[str, Any], dict[str, str]]] = []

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
    ) -> FakeHTTPResponse:
        self.post_calls.append((url, json or {}, headers or {}))
        return self.responses[url]


def make_app(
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
        lines.append(f"OPENCODE_GO_API_KEY={key}")
    key_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    fake = FakeClient(responses)
    monkeypatch.setattr(RouterBackend, "_get_client", lambda self: fake)
    monkeypatch.setattr(NimKeyPool, "_get_client", lambda self: fake)
    monkeypatch.setattr(OpenCodeGoBackend, "_get_client", lambda self: fake)
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(key_file),
    )
    backend = RouterBackend(cfg)
    app = create_app(cfg, backend=backend)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    return backend, client, fake


def test_load_api_key_reads_only_the_go_key(tmp_path) -> None:
    path = tmp_path / "router.env"
    path.write_text(
        "# comment\nNIM_API_KEYS=one,two\nOPENCODE_GO_API_KEY='go secret'\n",
        encoding="utf-8",
    )
    assert load_api_key(path) == "go secret"
    path.write_text("OPENCODE_GO_API_KEY=\n", encoding="utf-8")
    assert load_api_key(path) is None
    assert load_api_key(tmp_path / "missing.env") is None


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
    backend, client, _ = make_app(tmp_path, monkeypatch, {}, key=None)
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
        "models": [GO_MODEL],
        "last_error": None,
        "last_error_age_s": None,
    }
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_forwards_headers_and_restores_public_model(
    tmp_path, monkeypatch,
) -> None:
    response = FakeHTTPResponse(200, {
        "id": "go-1",
        "object": "chat.completion",
        "model": GO_UPSTREAM_MODEL,
        "choices": [],
        "usage": {
            "prompt_tokens": 11,
            "completion_tokens": 4,
            "prompt_tokens_details": {"cached_tokens": 3},
        },
    })
    backend, client, fake = make_app(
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
    url, payload, headers = fake.post_calls[0]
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
    assert (leaf.prompt, leaf.completion, leaf.cached) == (11, 4, 3)
    assert "go-secret" not in (await client.get("/metrics")).text
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_stream_records_usage_and_ttft_and_derives_stable_session(
    tmp_path, monkeypatch,
) -> None:
    stream = FakeStreamResponse(200, (
        b'data: {"model":"deepseek-v4.1-flash","choices":[{"delta":{"content":"hi"',
        b'}}]}\n\n',
        b'data: {"usage":{"prompt_tokens":7,"comp',
        b'letion_tokens":9}}\n\n',
        b"data: [DONE]\n\n",
    ))
    backend, client, fake = make_app(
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
    backend, client, _ = make_app(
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
    response = (
        FakeStreamResponse(status, payload=payload, headers={"retry-after": "7"})
        if stream else
        FakeHTTPResponse(status, payload, headers={"retry-after": "7"})
    )
    backend, client, fake = make_app(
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
    calls = fake.stream_calls if stream else fake.post_calls
    assert len(calls) == 1
    leaf = backend.opencode_go._leaves[GO_MODEL]
    assert leaf.errors == 1 and leaf.inflight == 0
    assert leaf.last_error == message
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_models_and_metrics_carry_go_provider_without_secret(
    tmp_path, monkeypatch,
) -> None:
    backend, client, _ = make_app(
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
    backend, client, fake = make_app(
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


def test_only_the_deepseek_go_model_is_registered() -> None:
    assert opencode_go.OPENCODE_GO_MODELS == (GO_MODEL,)
    assert opencode_go.OPENCODE_GO_UPSTREAM_MODELS == {
        GO_MODEL: GO_UPSTREAM_MODEL,
    }
    assert opencode_go.OPENCODE_GO_MODEL_LABELS == {
        GO_MODEL: "DeepSeek V4.1 Flash 1017",
    }
