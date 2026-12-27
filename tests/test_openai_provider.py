from __future__ import annotations

import asyncio
import base64
import json
import time
from typing import Any

import httpx
import pytest

from nim_openai import openai_provider as provider_module
from nim_openai.config import Config
from nim_openai.openai_provider_settings import (
    OpenAIProviderSettings,
    catalog_from_entries,
)
from nim_openai.router import RouterBackend
from nim_openai.server import create_app

MODEL = "openai/gpt-test"
UPSTREAM = "gpt-test"
CAPS_ALL = {
    "streaming": True, "multi_turn": True, "images": True,
    "tools": True, "structured_output": True, "reasoning": True,
}
CAPS_BASIC = {
    "streaming": True, "multi_turn": True, "images": False,
    "tools": False, "structured_output": False, "reasoning": False,
}


def entry(model_id: str, caps: dict[str, bool] | None = None) -> dict[str, Any]:
    return {
        "id": model_id,
        "name": f"Model {model_id}",
        "context": 400000,
        "output": 128000,
        "capabilities": dict(CAPS_ALL if caps is None else caps),
    }


def jwt(claims: dict[str, Any]) -> str:
    def enc(value: Any) -> str:
        raw = json.dumps(value, separators=(",", ":")).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()
    return f"{enc({'alg': 'none'})}.{enc(claims)}.sig"


def events_bytes(*events: tuple[str, dict[str, Any]]) -> bytes:
    return b"".join(
        f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n".encode()
        for name, data in events
    )


def ok_events(
    text: str = "Hello",
    *,
    usage: dict[str, Any] | None = None,
    reasoning: str | None = None,
) -> list[tuple[str, dict[str, Any]]]:
    usage = usage if usage is not None else {
        "input_tokens": 10,
        "output_tokens": 5,
        "total_tokens": 15,
        "input_tokens_details": {"cached_tokens": 2},
        "output_tokens_details": {"reasoning_tokens": 1},
    }
    events: list[tuple[str, dict[str, Any]]] = [
        ("response.created", {
            "type": "response.created",
            "response": {"id": "resp_1", "created_at": 1700000000},
        }),
    ]
    if reasoning:
        events.append((
            "response.reasoning_summary_text.delta",
            {"type": "response.reasoning_summary_text.delta", "delta": reasoning},
        ))
    if len(text) > 2:
        events.append((
            "response.output_text.delta",
            {"type": "response.output_text.delta", "delta": text[:2]},
        ))
        events.append((
            "response.output_text.delta",
            {"type": "response.output_text.delta", "delta": text[2:]},
        ))
    elif text:
        events.append((
            "response.output_text.delta",
            {"type": "response.output_text.delta", "delta": text},
        ))
    events.append(("response.completed", {
        "type": "response.completed",
        "response": {
            "id": "resp_1", "status": "completed", "usage": usage, "output": [],
        },
    }))
    return events


class FakeResponse:
    def __init__(
        self, status_code: int = 200, payload: Any = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}
        self.text = json.dumps(payload) if payload is not None else ""

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakeStream:
    def __init__(
        self,
        chunks: list[bytes] | None = None,
        *,
        status_code: int = 200,
        payload: Any = None,
        headers: dict[str, str] | None = None,
        enter_error: Exception | None = None,
        hooks: dict[int, Any] | None = None,
    ) -> None:
        self.status_code = status_code
        self._chunks = list(chunks or [b""])
        self._payload = payload
        self.headers = headers or {}
        self.enter_error = enter_error
        self.hooks = hooks or {}
        self.closed = False

    async def __aenter__(self) -> FakeStream:
        if self.enter_error is not None:
            raise self.enter_error
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        self.closed = True
        return False

    async def aiter_bytes(self):
        for index, chunk in enumerate(self._chunks):
            hook = self.hooks.get(index)
            if hook is not None:
                await hook()
            yield chunk

    async def aread(self) -> bytes:
        if self._payload is None:
            return b""
        return json.dumps(self._payload).encode()


class FakeClient:
    def __init__(
        self,
        *,
        streams: list[Any] | None = None,
        posts: list[Any] | None = None,
        gets: list[Any] | None = None,
    ) -> None:
        self.streams = list(streams or [])
        self.posts = list(posts or [])
        self.gets = list(gets or [])
        self.stream_calls: list[tuple[str, dict[str, Any], dict[str, str], Any]] = []
        self.post_calls: list[dict[str, Any]] = []
        self.get_calls: list[tuple[str, dict[str, str], Any]] = []

    def stream(
        self, method: str, url: str, *, json: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None, timeout: Any = None,
    ) -> Any:
        assert method == "POST"
        self.stream_calls.append((url, dict(json or {}), dict(headers or {}), timeout))
        item = self.streams.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def post(
        self, url: str, *, data: dict[str, Any] | None = None,
        json: Any = None, headers: Any = None, timeout: Any = None,
    ) -> Any:
        self.post_calls.append({
            "url": url, "data": dict(data or {}),
            "json": json, "timeout": timeout,
        })
        item = self.posts.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def get(
        self, url: str, *, headers: dict[str, str] | None = None,
        timeout: Any = None,
    ) -> Any:
        self.get_calls.append((url, dict(headers or {}), timeout))
        item = self.gets.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def aclose(self) -> None:
        return None


def write_settings_file(
    path: Any,
    entries: list[dict[str, Any]],
    *,
    aliases: list[dict[str, Any]] | None = None,
    limits: dict[str, Any] | None = None,
    model_enabled: dict[str, bool] | None = None,
    enabled: bool = True,
) -> None:
    settings = OpenAIProviderSettings(str(path))
    settings.sync_catalog(catalog_from_entries(entries))
    for model_id, flag in (model_enabled or {}).items():
        settings.update({
            "action": "set_model_enabled", "model": model_id, "enabled": flag,
        })
    for alias in aliases or []:
        settings.update({
            "action": "add_alias",
            "alias": alias["alias"],
            "target": alias["target"],
        })
        if alias.get("enabled", True) is False:
            settings.update({
                "action": "set_alias_enabled",
                "alias": alias["alias"], "enabled": False,
            })
    if limits:
        settings.update({"action": "update_limits", "limits": limits})
    if not enabled:
        settings.update({"action": "set_enabled", "enabled": False})


def write_credentials_file(
    path: Any,
    *,
    access: str = "access-secret",
    refresh: str = "refresh-secret",
    expires_in: float = 3600,
    needs_reauth: bool = False,
    email: str = "user@example.com",
    account_id: str = "acct-12345678",
    plan: str = "plus",
) -> None:
    id_token = jwt({
        "email": email,
        "https://api.openai.com/auth": {
            "chatgpt_account_id": account_id,
            "chatgpt_plan_type": plan,
        },
    })
    path.write_text(json.dumps({
        "version": 1,
        "access_token": access,
        "refresh_token": refresh,
        "id_token": id_token,
        "expires_at": time.time() + expires_in,
        "token_type": "Bearer",
        "scope": "openid profile email offline_access",
        "account_id": account_id,
        "email": email,
        "plan": plan,
        "needs_reauth": needs_reauth,
    }), encoding="utf-8")
    path.chmod(0o600)


async def make_router(
    tmp_path: Any,
    *,
    entries: list[dict[str, Any]] | None = None,
    aliases: list[dict[str, Any]] | None = None,
    limits: dict[str, Any] | None = None,
    model_enabled: dict[str, bool] | None = None,
    enabled: bool = True,
    creds: bool = True,
    creds_kwargs: dict[str, Any] | None = None,
    streams: list[Any] | None = None,
    posts: list[Any] | None = None,
    gets: list[Any] | None = None,
    oauth_posts: list[Any] | None = None,
    cfg_overrides: dict[str, Any] | None = None,
) -> tuple[RouterBackend, httpx.AsyncClient, FakeClient, FakeClient]:
    key_file = tmp_path / "keys.env"
    key_file.write_text("NIM_API_KEYS=\n", encoding="utf-8")
    settings_path = tmp_path / "openai-provider-settings.json"
    write_settings_file(
        settings_path,
        entries or [entry(UPSTREAM)],
        aliases=aliases,
        limits=limits,
        model_enabled=model_enabled,
        enabled=enabled,
    )
    creds_path = tmp_path / "openai-provider-credentials.json"
    if creds:
        write_credentials_file(creds_path, **(creds_kwargs or {}))
    cfg = Config(
        router_instances_dir=str(tmp_path / "instances"),
        router_api_keys_file=str(key_file),
        openai_provider_settings_file=str(settings_path),
        openai_provider_credentials_file=str(creds_path),
        router_maintenance_state=str(tmp_path / "maint.json"),
    )
    cfg.openai_oauth_redirect_uri = "https://intercept.example/oauth/openai/callback"
    for key, value in (cfg_overrides or {}).items():
        setattr(cfg, key, value)
    backend = RouterBackend(cfg)
    provider_client = FakeClient(streams=streams, posts=posts, gets=gets)
    oauth_client = FakeClient(posts=oauth_posts)
    backend.openai_provider._client = provider_client
    backend.openai_provider._client_proxy = backend.openai_provider._proxy_url()
    backend.openai_oauth._client = oauth_client
    backend.openai_oauth._client_proxy = backend.openai_oauth._proxy_url()
    app = create_app(cfg, backend=backend)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    return backend, client, provider_client, oauth_client


async def close_router(backend: RouterBackend, client: httpx.AsyncClient) -> None:
    await client.aclose()
    await backend.close()


@pytest.mark.asyncio
async def test_non_stream_translation_response_and_stats(tmp_path) -> None:
    backend, client, provider_client, _ = await make_router(tmp_path, streams=[
        FakeStream(chunks=[events_bytes(*ok_events("Hello", reasoning="hmm "))]),
    ])
    try:
        response = await client.post("/v1/chat/completions", json={
            "model": MODEL,
            "messages": [
                {"role": "system", "content": "Be brief"},
                {"role": "user", "content": "hi"},
            ],
            "temperature": 0.2,
            "max_tokens": 32,
        })
        assert response.status_code == 200, response.text
        result = response.json()
        assert result["object"] == "chat.completion"
        assert result["model"] == MODEL
        assert result["choices"][0]["message"]["content"] == "Hello"
        assert result["choices"][0]["message"]["reasoning_content"] == "hmm "
        assert result["choices"][0]["finish_reason"] == "stop"
        assert result["usage"]["prompt_tokens"] == 10
        assert result["usage"]["completion_tokens"] == 5
        assert result["usage"]["total_tokens"] == 15
        assert result["usage"]["prompt_tokens_details"]["cached_tokens"] == 2
        assert result["usage"]["completion_tokens_details"]["reasoning_tokens"] == 1
        assert "access-secret" not in response.text

        url, payload, headers, timeout = provider_client.stream_calls[0]
        assert url == provider_module.OPENAI_RESPONSES_URL
        assert payload["model"] == UPSTREAM
        assert payload["stream"] is True and payload["store"] is False
        assert payload["instructions"] == "Be brief"
        assert payload["max_output_tokens"] == 32
        assert payload["temperature"] == 0.2
        assert payload["input"] == [{
            "type": "message", "role": "user",
            "content": [{"type": "input_text", "text": "hi"}],
        }]
        assert headers["authorization"] == "Bearer access-secret"
        assert headers["ChatGPT-Account-Id"] == "acct-12345678"
        assert headers["originator"] == "codex_cli_rs"
        assert headers["session_id"]
        assert timeout is not None

        models = (await client.get("/v1/models")).json()["data"]
        assert [m["id"] for m in models] == [MODEL]
        assert models[0]["owned_by"] == "openai"
        snapshot = backend.routing_metrics()["openai"]
        assert snapshot["configured"] is True
        assert snapshot["models"] == [MODEL]
        account = snapshot["models_state"][MODEL]["accounts"]["account-1"]
        assert account["requests_total"] == 1
        assert account["errors_total"] == 0
        assert account["prompt_tokens_total"] == 10
        assert account["completion_tokens_total"] == 5
        assert account["cached_tokens_total"] == 2
        assert snapshot["usage"]["pending"] == 0
        assert snapshot["usage"]["delayed_events_total"] == 0
        assert snapshot["usage"]["backfilled_events_total"] == 1
        assert snapshot["usage"]["missing_usage_total"] == 0
        assert snapshot["account"]["email"] == "u***@example.com"
        assert "access-secret" not in json.dumps(snapshot)
        events = backend.usage_events.snapshot(0)["events"]
        assert events[0]["provider"] == "openai"
        assert events[0]["usage_delayed"] is False
        health = (await client.get("/health")).json()
        assert health["openai"]["configured"] is True
        assert health["ok"] is False  # no Playground instances in this isolated router
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_streaming_tool_calls_usage_chunk_and_delayed_marker(tmp_path) -> None:
    tool_events = [
        ("response.created", {
            "type": "response.created",
            "response": {"id": "resp_tool", "created_at": 1700000001},
        }),
        ("response.output_item.added", {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {
                "type": "function_call", "id": "fc_1",
                "call_id": "call_abc", "name": "get_weather", "arguments": "",
            },
        }),
        ("response.function_call_arguments.delta", {
            "type": "response.function_call_arguments.delta",
            "item_id": "fc_1", "delta": "{\"city\":",
        }),
        ("response.function_call_arguments.delta", {
            "type": "response.function_call_arguments.delta",
            "item_id": "fc_1", "delta": "\"Paris\"}",
        }),
        ("response.output_item.done", {
            "type": "response.output_item.done",
            "item": {
                "type": "function_call", "id": "fc_1",
                "call_id": "call_abc", "name": "get_weather",
                "arguments": "{\"city\":\"Paris\"}",
            },
        }),
        ("response.completed", {
            "type": "response.completed",
            "response": {
                "id": "resp_tool", "status": "completed",
                "usage": {"input_tokens": 20, "output_tokens": 9, "total_tokens": 29},
                "output": [],
            },
        }),
    ]
    backend, client, provider_client, _ = await make_router(tmp_path, streams=[
        FakeStream(chunks=[events_bytes(*tool_events)]),
    ])
    try:
        response = await client.post("/v1/chat/completions", json={
            "model": MODEL,
            "messages": [{"role": "user", "content": "weather?"}],
            "tools": [{
                "type": "function",
                "function": {
                    "name": "get_weather",
                    "description": "Lookup weather",
                    "parameters": {"type": "object", "properties": {
                        "city": {"type": "string"},
                    }},
                },
            }],
            "tool_choice": {"type": "function", "function": {"name": "get_weather"}},
            "stream": True,
            "stream_options": {"include_usage": True},
        })
        assert response.status_code == 200, response.text
        assert response.headers["content-type"].startswith("text/event-stream")
        data = [
            line[len("data: "):] for line in response.text.splitlines()
            if line.startswith("data: ")
        ]
        assert data[-1] == "[DONE]"
        chunks = [json.loads(item) for item in data[:-1]]
        assert all(c["model"] == MODEL for c in chunks)
        tool_deltas = [
            tc for c in chunks for choice in c.get("choices", [])
            for tc in (choice.get("delta") or {}).get("tool_calls") or []
        ]
        assert tool_deltas[0]["id"] == "call_abc"
        assert tool_deltas[0]["function"]["name"] == "get_weather"
        arguments = "".join(
            tc.get("function", {}).get("arguments", "") for tc in tool_deltas
        )
        assert arguments == "{\"city\":\"Paris\"}"
        finish = [
            choice.get("finish_reason") for c in chunks
            for choice in c.get("choices", []) if choice.get("finish_reason")
        ]
        assert finish == ["tool_calls"]
        usage_chunks = [c for c in chunks if c.get("usage")]
        assert usage_chunks == [{
            "id": "chatcmpl-resp_tool",
            "object": "chat.completion.chunk",
            "created": 1700000001,
            "model": MODEL,
            "choices": [],
            "usage": {
                "prompt_tokens": 20, "completion_tokens": 9, "total_tokens": 29,
            },
        }]
        _, payload, _, _ = provider_client.stream_calls[0]
        assert payload["tools"] == [{
            "type": "function", "name": "get_weather",
            "description": "Lookup weather",
            "parameters": {"type": "object", "properties": {
                "city": {"type": "string"},
            }},
        }]
        assert payload["tool_choice"] == {"type": "function", "name": "get_weather"}
        snapshot = backend.routing_metrics()["openai"]
        assert snapshot["usage"]["delayed_events_total"] == 1
        assert snapshot["usage"]["backfilled_events_total"] == 1
        assert snapshot["usage"]["pending"] == 0
        events = backend.usage_events.snapshot(0)["events"]
        assert events[0]["usage_delayed"] is True
        assert events[0]["model"] == MODEL
        assert events[0]["stream"] is True
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_streaming_pending_usage_stays_delayed_until_completion(tmp_path) -> None:
    release = asyncio.Event()

    async def block() -> None:
        await release.wait()

    events = ok_events("Hi")
    chunks = [events_bytes(*events[:2]), events_bytes(*events[2:])]
    backend, client, _provider_client, _ = await make_router(tmp_path, streams=[
        FakeStream(chunks=chunks, hooks={1: block}),
    ])
    try:
        response = await backend.openai_provider.forward({
            "model": MODEL,
            "messages": [{"role": "user", "content": "hi"}],
            "stream": True,
            "stream_options": {"include_usage": True},
        })
        iterator = response.body_iterator
        first = await iterator.__anext__()
        assert b'"content":"Hi"' in first or b'content' in first
        snapshot = backend.openai_provider.snapshot()
        assert snapshot["usage"]["pending"] == 1
        assert snapshot["usage"]["delayed_events_total"] == 0
        release.set()
        rest = b""
        async for chunk in iterator:
            rest += chunk if isinstance(chunk, bytes) else chunk.encode()
        assert b"data: [DONE]" in rest
        snapshot = backend.openai_provider.snapshot()
        assert snapshot["usage"]["pending"] == 0
        assert snapshot["usage"]["delayed_events_total"] == 1
        assert snapshot["usage"]["backfilled_events_total"] == 1
        events_log = backend.usage_events.snapshot(0)["events"]
        assert events_log[0]["usage_delayed"] is True
        assert events_log[0]["status"] == "ok"
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_images_multiturn_structured_output_and_reasoning_payload(tmp_path) -> None:
    backend, client, provider_client, _ = await make_router(tmp_path, streams=[
        FakeStream(chunks=[events_bytes(*ok_events("{}"))]),
    ])
    try:
        response = await client.post("/v1/chat/completions", json={
            "model": MODEL,
            "messages": [
                {"role": "system", "content": [{"type": "text", "text": "rules"}]},
                {"role": "user", "content": [
                    {"type": "text", "text": "describe"},
                    {"type": "image_url", "image_url": {"url": "https://img.example/x.png"}},
                ]},
                {"role": "assistant", "content": "earlier", "tool_calls": [{
                    "id": "call_1", "type": "function",
                    "function": {"name": "lookup", "arguments": "{}"},
                }]},
                {"role": "tool", "tool_call_id": "call_1", "content": "result"},
                {"role": "user", "content": "now"},
            ],
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "answer",
                    "schema": {"type": "object", "properties": {}},
                    "strict": True,
                },
            },
            "reasoning_effort": "high",
            "max_completion_tokens": 50,
        })
        assert response.status_code == 200, response.text
        _, payload, _, _ = provider_client.stream_calls[0]
        assert payload["instructions"] == "rules"
        assert payload["input"][0]["content"][1] == {
            "type": "input_image", "image_url": "https://img.example/x.png",
        }
        assert payload["input"][1] == {
            "type": "message", "role": "assistant",
            "content": [{"type": "output_text", "text": "earlier"}],
        }
        assert payload["input"][2] == {
            "type": "function_call", "call_id": "call_1",
            "name": "lookup", "arguments": "{}",
        }
        assert payload["input"][3] == {
            "type": "function_call_output", "call_id": "call_1", "output": "result",
        }
        assert payload["text"] == {"format": {
            "type": "json_schema", "name": "answer",
            "schema": {"type": "object", "properties": {}}, "strict": True,
        }}
        assert payload["reasoning"] == {"effort": "high", "summary": "auto"}
        assert payload["max_output_tokens"] == 50
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_unsupported_capabilities_and_parameters_are_rejected(tmp_path) -> None:
    no_mt = dict(CAPS_ALL)
    no_mt.update({"multi_turn": False, "streaming": False})
    backend, client, provider_client, _ = await make_router(
        tmp_path,
        entries=[
            entry("gpt-all"),
            entry("gpt-basic", CAPS_BASIC),
            entry("gpt-nomt", no_mt),
        ],
    )
    try:
        cases: list[tuple[dict[str, Any], str, str]] = [
            ({"model": "openai/gpt-basic", "messages": [{"role": "user", "content": "x"}],
              "response_format": {"type": "json_object"}},
             "unsupported_capability", "structured_output"),
            ({"model": "openai/gpt-basic", "messages": [{"role": "user", "content": "x"}],
              "tools": [{"type": "function", "function": {"name": "f"}}]},
             "unsupported_capability", "tools"),
            ({"model": "openai/gpt-basic", "messages": [{"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "https://x/y.png"}},
            ]}]}, "unsupported_capability", "images"),
            ({"model": "openai/gpt-basic", "messages": [{"role": "user", "content": "x"}],
              "reasoning_effort": "low"},
             "unsupported_capability", "reasoning"),
            ({"model": "openai/gpt-nomt", "messages": [
                {"role": "user", "content": "x"},
                {"role": "assistant", "content": "y"},
                {"role": "user", "content": "z"},
            ]}, "unsupported_capability", "multi_turn"),
            ({"model": "openai/gpt-nomt", "messages": [{"role": "user", "content": "x"}],
              "stream": True}, "unsupported_capability", "streaming"),
            ({"model": "openai/gpt-basic", "messages": [{"role": "user", "content": "x"}],
              "stop": ["END"]}, "unsupported_parameter", "stop"),
            ({"model": "openai/gpt-basic", "messages": [{"role": "user", "content": "x"}],
              "mystery_field": 1}, "unsupported_parameter", "mystery_field"),
            ({"model": "openai/gpt-all", "messages": [{"role": "user", "content": "x"}],
              "response_format": {"type": "json_schema", "json_schema": {}}},
             "invalid_request", ""),
        ]
        for body, code, marker in cases:
            response = await client.post("/v1/chat/completions", json=body)
            assert response.status_code == 400, (body, response.text)
            error = response.json()["error"]
            assert error["code"] == code, (body, error)
            if marker:
                assert marker in error["message"], (body, error)
        assert provider_client.stream_calls == []
        snapshot = backend.routing_metrics()["openai"]
        assert snapshot["usage"]["errors_by_category"]["unsupported"] == len(cases)
        assert snapshot["usage"]["test_requests_total"] == 0
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_prefix_alias_disable_and_no_fallback(tmp_path) -> None:
    backend, client, provider_client, _ = await make_router(
        tmp_path,
        entries=[entry("gpt-test"), entry("gpt-other")],
        aliases=[{"alias": "fast", "target": "gpt-test"}],
        streams=[FakeStream(chunks=[events_bytes(*ok_events("ok"))])],
    )
    try:
        models = {m["id"] for m in (await client.get("/v1/models")).json()["data"]}
        assert models == {"openai/fast", "openai/gpt-other", "openai/gpt-test"}
        response = await client.post("/v1/chat/completions", json={
            "model": "openai/fast",
            "messages": [{"role": "user", "content": "hi"}],
        })
        assert response.status_code == 200, response.text
        assert response.json()["model"] == "openai/fast"
        assert provider_client.stream_calls[0][1]["model"] == "gpt-test"

        for unknown in ("openai/nope", "openai/gpt-test@node", "openai", "gpt-test"):
            bad = await client.post("/v1/chat/completions", json={
                "model": unknown,
                "messages": [{"role": "user", "content": "hi"}],
            })
            assert bad.status_code == 404, (unknown, bad.text)
            assert bad.json()["error"]["code"] == "model_not_found"
        assert len(provider_client.stream_calls) == 1

        # Model/properties take effect immediately for new requests.
        toggled = await client.post("/control/openai/settings", json={
            "action": "set_model_enabled", "model": "gpt-other", "enabled": False,
        })
        assert toggled.status_code == 200
        models = {m["id"] for m in (await client.get("/v1/models")).json()["data"]}
        assert "openai/gpt-other" not in models
        disabled = await client.post("/v1/chat/completions", json={
            "model": "openai/gpt-other",
            "messages": [{"role": "user", "content": "hi"}],
        })
        assert disabled.status_code == 404

        await client.post("/control/openai/settings", json={
            "action": "add_alias", "alias": "later", "target": "gpt-other",
        })
        await client.post("/control/openai/settings", json={
            "action": "set_alias_enabled", "alias": "fast", "enabled": False,
        })
        off_alias = await client.post("/v1/chat/completions", json={
            "model": "openai/fast", "messages": [{"role": "user", "content": "hi"}],
        })
        assert off_alias.status_code == 404
        unavailable = await client.post("/v1/chat/completions", json={
            "model": "openai/later", "messages": [{"role": "user", "content": "hi"}],
        })
        assert unavailable.status_code == 503
        assert unavailable.json()["error"]["code"] == "alias_target_unavailable"
        await client.post("/control/openai/settings", json={
            "action": "set_model_enabled", "model": "gpt-other", "enabled": True,
        })
        await client.post("/control/openai/settings", json={
            "action": "delete_alias", "alias": "later",
        })
        assert len(provider_client.stream_calls) == 1

        # Provider-wide disable removes routes immediately.
        await client.post("/control/openai/settings", json={
            "action": "set_enabled", "enabled": False,
        })
        models = {m["id"] for m in (await client.get("/v1/models")).json()["data"]}
        assert not any(m.startswith("openai/") for m in models)
        refused = await client.post("/v1/chat/completions", json={
            "model": MODEL, "messages": [{"role": "user", "content": "hi"}],
        })
        assert refused.status_code == 404
        await client.post("/control/openai/settings", json={
            "action": "set_enabled", "enabled": True,
        })
        assert backend.routing_metrics()["openai"]["active"] is True
    finally:
        await close_router(backend, client)


def test_proxied_model_proxy_rejects_openai_targets() -> None:
    from pydantic import ValidationError

    from nim_openai.model_proxy import Alias

    with pytest.raises(ValidationError) as exc:
        Alias.model_validate({
            "id": "proxied/mix", "description": "", "enabled": True,
            "wait_budget_seconds": 180,
            "targets": [
                {"model": "openai/gpt-test", "enabled": True,
                 "max_retries": 1, "retry_interval_seconds": 1,
                 "failure_threshold": 3, "cooldown_seconds": 60,
                 "first_response_timeout_seconds": 60},
            ],
        })
    assert "openai" in str(exc.value)


@pytest.mark.asyncio
async def test_oauth_control_flow_logout_and_callback_route(tmp_path) -> None:
    id_token = jwt({
        "email": "user@example.com",
        "https://api.openai.com/auth": {
            "chatgpt_account_id": "acct-12345678",
            "chatgpt_plan_type": "plus",
        },
    })
    token_response = FakeResponse(200, {
        "access_token": "new-access",
        "refresh_token": "new-refresh",
        "id_token": id_token,
        "expires_in": 3600,
    })
    backend, client, _provider_client, oauth_client = await make_router(
        tmp_path, creds=False,
        oauth_posts=[token_response, token_response, FakeResponse(200, {})],
    )
    try:
        models = (await client.get("/v1/models")).json()["data"]
        assert not any(m["id"].startswith("openai/") for m in models)
        unauthenticated = await client.post("/v1/chat/completions", json={
            "model": MODEL, "messages": [{"role": "user", "content": "hi"}],
        })
        assert unauthenticated.status_code == 401
        assert unauthenticated.json()["error"]["code"] == "openai_not_configured"

        started = await client.post("/control/openai/oauth/start", json={})
        assert started.status_code == 200, started.text
        start_payload = started.json()
        assert start_payload["redirect_uri"] == (
            "https://intercept.example/oauth/openai/callback"
        )
        assert start_payload["manual"] is True
        state = start_payload["state"]
        assert start_payload["listener"]["mode"] == "external"

        bad = await client.post("/control/openai/oauth/complete", json={
            "callback_url": f"http://localhost/cb?code=abc&state=wrong-{state}",
        })
        assert bad.status_code == 400
        assert bad.json()["error"]["code"] == "oauth_state_invalid"

        completed = await client.post("/control/openai/oauth/complete", json={
            "callback_url": f"http://localhost/cb?code=abc&state={state}",
        })
        assert completed.status_code == 200, completed.text
        snapshot = completed.json()
        assert snapshot["configured"] is True
        assert snapshot["account"]["status"] == "ok"
        assert snapshot["account"]["email"] == "u***@example.com"
        assert "new-access" not in completed.text
        creds_path = tmp_path / "openai-provider-credentials.json"
        assert creds_path.exists() and creds_path.stat().st_mode & 0o777 == 0o600
        assert json.loads(creds_path.read_text())["refresh_token"] == "new-refresh"
        fetched = (await client.get("/control/openai/settings")).json()
        assert fetched["configured"] is True
        assert "new-access" not in json.dumps(fetched)
        assert oauth_client.post_calls[0]["data"]["grant_type"] == "authorization_code"

        # The intercept-proxied callback route completes a fresh login too.
        started = (await client.post("/control/openai/oauth/start", json={})).json()
        callback = await client.get(
            "/oauth/openai/callback",
            params={"code": "route-code", "state": started["state"]},
        )
        assert callback.status_code == 200
        assert "OpenAI" in callback.text
        assert "success" in callback.text.lower() or "成功" in callback.text
        assert json.loads(creds_path.read_text())["access_token"] == "new-access"

        logged_out = await client.post("/control/openai/oauth/logout", json={})
        assert logged_out.status_code == 200
        out_snapshot = logged_out.json()
        assert out_snapshot["account"]["status"] == "signed_out"
        assert out_snapshot["configured"] is False
        assert not creds_path.exists()
        assert oauth_client.post_calls[-1]["data"]["token"] == "new-refresh"
        models = (await client.get("/v1/models")).json()["data"]
        assert not any(m["id"].startswith("openai/") for m in models)
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_upstream_401_refreshes_once_then_marks_reauth(tmp_path) -> None:
    refreshed_id = jwt({
        "email": "user@example.com",
        "https://api.openai.com/auth": {"chatgpt_account_id": "acct-12345678"},
    })
    refresh_ok = FakeResponse(200, {
        "access_token": "access-rotated",
        "refresh_token": "refresh-rotated",
        "id_token": refreshed_id,
        "expires_in": 3600,
    })
    backend, client, provider_client, oauth_client = await make_router(
        tmp_path,
        streams=[
            FakeStream(status_code=401, payload={"error": {"message": "expired"}}),
            FakeStream(chunks=[events_bytes(*ok_events("OK"))]),
            FakeStream(status_code=401, payload={"error": {"message": "expired"}}),
            FakeStream(status_code=401, payload={"error": {"message": "expired"}}),
        ],
        oauth_posts=[refresh_ok, FakeResponse(400, {"error": "invalid_grant"})],
    )
    try:
        ok = await client.post("/v1/chat/completions", json={
            "model": MODEL, "messages": [{"role": "user", "content": "hi"}],
        })
        assert ok.status_code == 200, ok.text
        assert provider_client.stream_calls[0][2]["authorization"] == "Bearer access-secret"
        assert provider_client.stream_calls[1][2]["authorization"] == "Bearer access-rotated"
        assert oauth_client.post_calls[0]["data"]["grant_type"] == "refresh_token"
        saved = json.loads(
            (tmp_path / "openai-provider-credentials.json").read_text()
        )
        assert saved["refresh_token"] == "refresh-rotated"

        denied = await client.post("/v1/chat/completions", json={
            "model": MODEL, "messages": [{"role": "user", "content": "hi"}],
        })
        assert denied.status_code == 401
        assert denied.json()["error"]["code"] == "openai_reauth_required"
        snapshot = backend.routing_metrics()["openai"]
        assert snapshot["account"]["status"] == "reauth_required"
        assert snapshot["usage"]["errors_by_category"]["auth"] >= 1
        calls_before = len(provider_client.stream_calls)
        blocked = await client.post("/v1/chat/completions", json={
            "model": MODEL, "messages": [{"role": "user", "content": "hi"}],
        })
        assert blocked.status_code == 401
        assert blocked.json()["error"]["code"] == "openai_reauth_required"
        assert len(provider_client.stream_calls) == calls_before
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_rate_limit_and_concurrency_queue_rules(tmp_path) -> None:
    backend, client, provider_client, _ = await make_router(
        tmp_path,
        limits={"rpm": 1, "max_concurrency": 1, "queue_max": 1, "queue_wait_s": 5.0},
        streams=[
            FakeStream(chunks=[events_bytes(*ok_events("one"))]),
            FakeStream(chunks=[events_bytes(*ok_events("two"))]),
        ],
    )
    try:
        first = await client.post("/v1/chat/completions", json={
            "model": MODEL, "messages": [{"role": "user", "content": "hi"}],
        })
        assert first.status_code == 200
        second = await client.post("/v1/chat/completions", json={
            "model": MODEL, "messages": [{"role": "user", "content": "hi"}],
        })
        assert second.status_code == 429
        assert second.json()["error"]["code"] == "rate_limit_exceeded"
        assert int(second.headers["retry-after"]) >= 1
        snapshot = backend.routing_metrics()["openai"]
        assert snapshot["usage"]["errors_by_category"]["rate_limit"] == 1
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_concurrency_queue_overload_and_wait_timeout(tmp_path) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def hold() -> None:
        started.set()
        await release.wait()

    sub = tmp_path / "queue"
    sub.mkdir()
    backend, client, _provider, _ = await make_router(
        sub,
        streams=[
            FakeStream(chunks=[events_bytes(*ok_events("slow"))], hooks={0: hold}),
            FakeStream(chunks=[events_bytes(*ok_events("second"))]),
        ],
        limits={"max_concurrency": 1, "queue_max": 1, "queue_wait_s": 5.0},
    )
    body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}]}
    task1 = asyncio.create_task(backend.openai_provider.forward(dict(body)))
    task2 = None
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        task2 = asyncio.create_task(backend.openai_provider.forward(dict(body)))
        await asyncio.sleep(0)
        with pytest.raises(Exception) as exc:
            await backend.openai_provider.forward(dict(body))
        assert getattr(exc.value, "status_code", None) == 503
        assert getattr(exc.value, "code", None) == "server_overloaded"
        release.set()
        first, second = await asyncio.wait_for(
            asyncio.gather(task1, task2), timeout=2,
        )
        assert first.status_code == 200 and second.status_code == 200
        await close_router(backend, client)

        # Queue wait timeout returns a clear 503 and frees the slot on release.
        started2 = asyncio.Event()
        release2 = asyncio.Event()

        async def hold2() -> None:
            started2.set()
            await release2.wait()

        sub2 = tmp_path / "timeout"
        sub2.mkdir()
        backend2, client2, _provider2, _ = await make_router(
            sub2,
            streams=[
                FakeStream(chunks=[events_bytes(*ok_events("slow"))], hooks={0: hold2}),
                FakeStream(chunks=[events_bytes(*ok_events("ok"))]),
            ],
            limits={"max_concurrency": 1, "queue_max": 4, "queue_wait_s": 0.05},
        )
        task3 = asyncio.create_task(backend2.openai_provider.forward(dict(body)))
        try:
            await asyncio.wait_for(started2.wait(), timeout=2)
            with pytest.raises(Exception) as exc:
                await backend2.openai_provider.forward(dict(body))
            assert getattr(exc.value, "status_code", None) == 503
            assert getattr(exc.value, "code", None) == "queue_timeout"
            release2.set()
            awaited = await asyncio.wait_for(task3, timeout=2)
            assert awaited.status_code == 200
            after = await backend2.openai_provider.forward(dict(body))
            assert after.status_code == 200
        finally:
            release2.set()
            await asyncio.gather(task3, return_exceptions=True)
            await close_router(backend2, client2)
    finally:
        release.set()
        if task2 is not None:
            await asyncio.gather(task2, return_exceptions=True)
        await asyncio.gather(task1, return_exceptions=True)


@pytest.mark.asyncio
async def test_total_timeout_and_slot_release(tmp_path) -> None:
    async def slow() -> None:
        await asyncio.sleep(0.3)

    backend, client, provider, _ = await make_router(
        tmp_path,
        limits={"max_concurrency": 1, "queue_max": 0, "queue_wait_s": 0},
        streams=[
            FakeStream(chunks=[events_bytes(*ok_events("late"))], hooks={0: slow}),
            FakeStream(chunks=[events_bytes(*ok_events("ok"))]),
        ],
    )
    body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}]}
    try:
        with pytest.raises(Exception) as exc:
            await backend.openai_provider.forward(dict(body), timeout=0.05)
        assert getattr(exc.value, "status_code", None) == 504
        assert getattr(exc.value, "code", None) == "upstream_timeout"
        result = await backend.openai_provider.forward(dict(body))
        assert result.status_code == 200
        snapshot = backend.openai_provider.snapshot()
        assert snapshot["usage"]["errors_by_category"]["timeout"] == 1
        assert snapshot["usage"]["pending"] == 0
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_minimal_test_prompt_has_separate_counters_and_cost_marker(tmp_path) -> None:
    backend, client, provider_client, _ = await make_router(tmp_path, streams=[
        FakeStream(chunks=[events_bytes(*ok_events("OK"))]),
        FakeStream(status_code=500, payload={"error": {"message": "boom"}}),
    ])
    try:
        response = await client.post("/control/openai/test", json={"model": MODEL})
        assert response.status_code == 200, response.text
        result = response.json()
        assert result["ok"] is True
        assert result["model"] == MODEL
        assert result["consumed_quota"] is True
        assert result["usage"]["completion_tokens"] == 5
        payload = provider_client.stream_calls[0][1]
        assert payload["max_output_tokens"] == 16
        assert payload["input"] == [{
            "type": "message", "role": "user",
            "content": [{"type": "input_text", "text": "Reply with exactly OK."}],
        }]
        snapshot = backend.openai_provider.snapshot()
        assert snapshot["usage"]["test_requests_total"] == 1
        assert snapshot["usage"]["test_errors_total"] == 0
        assert snapshot["usage"]["delayed_events_total"] == 0
        leaf = snapshot["models_state"][MODEL]["accounts"]["account-1"]
        assert leaf["requests_total"] == 0
        assert leaf["errors_total"] == 0

        failed = await client.post("/control/openai/test", json={"model": MODEL})
        assert failed.status_code == 502
        snapshot = backend.openai_provider.snapshot()
        assert snapshot["usage"]["test_requests_total"] == 2
        assert snapshot["usage"]["test_errors_total"] == 1
        leaf = snapshot["models_state"][MODEL]["accounts"]["account-1"]
        assert leaf["requests_total"] == 0 and leaf["errors_total"] == 0
        assert snapshot["usage"]["errors_by_category"] == {}
        missing = await client.post("/control/openai/test", json={"model": "openai/nope"})
        assert missing.status_code == 404
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_sync_models_manual_failure_keeps_catalog_and_auto_hook(
    tmp_path, monkeypatch,
) -> None:
    upstream_catalog = {"data": [
        {"id": "gpt-new", "name": "GPT New", "context": 100, "output": 50},
        {"id": "gpt-test", "name": "GPT Test"},
    ]}
    backend, client, _provider_client, oauth_client = await make_router(
        tmp_path,
        entries=[entry("gpt-test")],
        aliases=[{"alias": "fast", "target": "gpt-test"}],
        gets=[
            FakeResponse(200, upstream_catalog),
            FakeResponse(500, {"error": "down"}),
            FakeResponse(200, {"data": []}),
        ],
    )
    try:
        synced = await client.post("/control/openai/settings", json={
            "action": "sync_models",
        })
        assert synced.status_code == 200, synced.text
        assert "client_version=1.0.0" in _provider_client.get_calls[0][0]
        payload = synced.json()
        assert payload["sync"]["catalog_count"] == 2
        assert set(payload["sync"]["removed_models"]) == set()
        assert sorted(m["id"] for m in payload["models"]) == ["gpt-new", "gpt-test"]
        assert payload["last_sync"]["ok"] is True
        assert payload["aliases"][0]["target_available"] is True
        models = {m["id"] for m in (await client.get("/v1/models")).json()["data"]}
        assert models == {"openai/fast", "openai/gpt-new", "openai/gpt-test"}

        failed = await client.post("/control/openai/settings", json={
            "action": "sync_models",
        })
        assert failed.status_code == 502
        assert failed.json()["error"]["code"] == "catalog_sync_failed"
        current = (await client.get("/control/openai/settings")).json()
        assert sorted(m["id"] for m in current["models"]) == ["gpt-new", "gpt-test"]
        assert current["last_sync"]["ok"] is False
        assert "HTTP 500" in current["last_sync"]["error"]

        empty = await client.post("/control/openai/settings", json={
            "action": "sync_models",
        })
        assert empty.status_code == 502
        current = (await client.get("/control/openai/settings")).json()
        assert sorted(m["id"] for m in current["models"]) == ["gpt-new", "gpt-test"]

        # notify_login only schedules background sync when the router loop runs.
        called = asyncio.Event()

        async def fake_sync() -> dict[str, Any]:
            called.set()
            return {}

        monkeypatch.setattr(backend.openai_provider, "sync_models", fake_sync)
        backend.openai_provider.notify_login()
        assert not called.is_set()
        backend.openai_provider._auto_sync_task = asyncio.create_task(asyncio.sleep(60))
        backend.openai_provider.notify_login()
        await asyncio.wait_for(called.wait(), timeout=1)
        assert oauth_client.post_calls == []
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_settings_api_validation_and_persistence_failure_rollback(tmp_path) -> None:
    backend, client, _provider_client, _ = await make_router(tmp_path)
    try:
        before = (await client.get("/control/openai/settings")).json()
        invalid = await client.post("/control/openai/settings", json={
            "action": "update_limits", "limits": {"rpm": -1},
        })
        assert invalid.status_code == 400
        after = (await client.get("/control/openai/settings")).json()
        assert after["limits"] == before["limits"]

        def fail_save() -> None:
            raise OSError("disk full")

        original_save = backend.openai_settings.save
        backend.openai_settings.save = fail_save  # type: ignore[method-assign]
        failed = await client.post("/control/openai/settings", json={
            "action": "update_limits", "limits": {"max_concurrency": 4},
        })
        assert failed.status_code == 500
        assert failed.json()["error"]["code"] == "settings_persistence_failed"
        backend.openai_settings.save = original_save  # type: ignore[method-assign]
        current = (await client.get("/control/openai/settings")).json()
        assert current["limits"]["max_concurrency"] == 2
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_declared_capability_takes_effect_immediately(tmp_path) -> None:
    backend, client, provider_client, _ = await make_router(
        tmp_path,
        entries=[entry("gpt-basic", CAPS_BASIC)],
        streams=[FakeStream(chunks=[events_bytes(*ok_events("ok"))])],
    )
    try:
        body = {
            "model": "openai/gpt-basic",
            "messages": [{"role": "user", "content": "x"}],
            "tools": [{"type": "function", "function": {"name": "f"}}],
        }
        before = await client.post("/v1/chat/completions", json=body)
        assert before.status_code == 400
        assert before.json()["error"]["code"] == "unsupported_capability"
        updated = await client.post("/control/openai/settings", json={
            "action": "set_model_capabilities",
            "model": "gpt-basic", "capabilities": {"tools": True},
        })
        assert updated.status_code == 200, updated.text
        model = next(
            m for m in updated.json()["models"] if m["id"] == "gpt-basic"
        )
        assert model["capabilities"]["tools"] is True
        assert model["capabilities"]["images"] is False
        after = await client.post("/v1/chat/completions", json=body)
        assert after.status_code == 200, after.text
        assert provider_client.stream_calls[0][1]["tools"] == [
            {"type": "function", "name": "f"},
        ]
    finally:
        await close_router(backend, client)


@pytest.mark.asyncio
async def test_sse_protocol_error_and_upstream_error_mapping(tmp_path) -> None:
    backend, client, _provider_client, _ = await make_router(tmp_path, streams=[
        FakeStream(status_code=429, payload={"error": {"message": "slow down"}},
                   headers={"retry-after": "7"}),
        FakeStream(status_code=400, payload={"error": {"message": "bad input"}}),
        FakeStream(status_code=502, payload={"error": {"message": "boom"}}),
        FakeStream(enter_error=httpx.ReadTimeout("timeout")),
        FakeStream(chunks=[b"event: response.output_text.delta\ndata: not-json\n\n"]),
    ])
    try:
        body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}]}
        limited = await client.post("/v1/chat/completions", json=body)
        assert limited.status_code == 429
        assert limited.json()["error"]["code"] == "rate_limit_exceeded"
        assert limited.headers["retry-after"] == "7"
        bad = await client.post("/v1/chat/completions", json=body)
        assert bad.status_code == 400
        assert bad.json()["error"]["code"] == "upstream_bad_request"
        assert "bad input" in bad.json()["error"]["message"]
        upstream = await client.post("/v1/chat/completions", json=body)
        assert upstream.status_code == 502
        assert upstream.json()["error"]["code"] == "upstream_error"
        timed = await client.post("/v1/chat/completions", json=body)
        assert timed.status_code == 504
        assert timed.json()["error"]["code"] == "upstream_timeout"
        malformed = await client.post("/v1/chat/completions", json=body)
        assert malformed.status_code == 502
        assert malformed.json()["error"]["code"] == "upstream_protocol_error"
        snapshot = backend.openai_provider.snapshot()
        assert snapshot["usage"]["errors_by_category"]["rate_limit"] == 1
        assert snapshot["usage"]["errors_by_category"]["timeout"] == 1
        assert snapshot["usage"]["pending"] == 0
        assert "access-secret" not in malformed.text
    finally:
        await close_router(backend, client)
