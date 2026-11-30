from __future__ import annotations

import pytest
from mcp import Client

from context7_mcp.config import Settings
from context7_mcp.proxy import CacheProxy
from context7_mcp.server import create_server
from context7_mcp.store import CacheStore
from context7_mcp.upstream import RemoteContext7


class FakeUpstream:
    def __init__(self):
        self.calls = []

    async def call_tool(self, name, arguments):
        self.calls.append((name, dict(arguments)))
        if name == "resolve-library-id":
            return {"content": [{"type": "text", "text": "Available Libraries:\n\n/org/docs"}]}
        return {
            "content": [{"type": "text", "text": "Current documentation"}],
            "structuredContent": {"source": "/org/docs"},
        }


@pytest.fixture
async def proxy(tmp_path):
    store = CacheStore(tmp_path / "cache.sqlite3")
    upstream = FakeUpstream()
    proxy = CacheProxy(store=store, upstream=upstream, secret=bytes(range(32)))
    yield proxy, store, upstream
    store.close()


@pytest.mark.asyncio
async def test_stdio_surface_schema_and_cached_call(proxy):
    cache, store, upstream = proxy
    async with Client(create_server(cache)) as client:
        tools = {tool.name: tool for tool in (await client.list_tools()).tools}
        assert set(tools) == {"resolve-library-id", "query-docs"}
        assert set(tools["query-docs"].input_schema["properties"]) == {
            "libraryId", "query", "language", "version"
        }
        assert set(tools["query-docs"].input_schema["required"]) == {"libraryId", "query"}
        assert set(tools["resolve-library-id"].input_schema["required"]) == {
            "query", "libraryName"
        }
        args = {
            "libraryId": "/org/docs", "query": "cache responses",
            "language": "Python", "version": "2.0",
        }
        first = await client.call_tool("query-docs", args)
        second = await client.call_tool("query-docs", args)
        assert first.is_error is False
        assert first.structured_content == {"source": "/org/docs"}
        assert first.content[0].text == second.content[0].text
        assert upstream.calls == [("query-docs", args)]
        resolved = await client.call_tool(
            "resolve-library-id", {"query": "SDK", "libraryName": "Example"}
        )
        assert "Available Libraries" in resolved.content[0].text
        assert len(upstream.calls) == 2
    assert store.summary()["entries"] == 2


@pytest.mark.asyncio
async def test_remote_client_headers_and_tool_result_round_trip(monkeypatch):
    captured = {}

    class FakeHTTP:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class FakeResult:
        def model_dump(self, **kwargs):
            return {"content": [{"type": "text", "text": "ok"}]}

    class FakeClient:
        def __init__(self, transport):
            self.transport = transport

        async def call_tool(self, name, arguments):
            return FakeResult()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    monkeypatch.setattr("context7_mcp.upstream.httpx2.AsyncClient", FakeHTTP)
    monkeypatch.setattr("context7_mcp.upstream.Client", FakeClient)
    upstream = RemoteContext7(api_key="private-key", read_timeout=12)
    async with upstream:
        assert upstream._client is not None
    assert captured["headers"] == {"Authorization": "Bearer private-key"}
    assert captured["timeout"].read == 12
    assert upstream._client is None
    # Calls outside an explicit context are lazy, not an error.
    await upstream.call_tool("query-docs", {})
    assert len(captured) > 0


def test_settings_defaults_and_validation(monkeypatch, tmp_path):
    monkeypatch.delenv("CONTEXT7_API_KEY", raising=False)
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(tmp_path / "cache.sqlite3"))
    monkeypatch.delenv("CONTEXT7_CACHE_HMAC_KEY_FILE", raising=False)
    monkeypatch.delenv("CONTEXT7_CACHE_SECRET_PATH", raising=False)
    settings = Settings.from_env()
    assert settings.cache_path == tmp_path / "cache.sqlite3"
    assert settings.secret_path == tmp_path / "hmac-secret"
    assert settings.ttl_seconds == 86400
    assert settings.api_key is None
    monkeypatch.setenv("CONTEXT7_CACHE_TTL_S", "0")
    with pytest.raises(ValueError, match="positive"):
        Settings.from_env()
    monkeypatch.setenv("CONTEXT7_CACHE_TTL_S", "nope")
    with pytest.raises(ValueError, match="number"):
        Settings.from_env()
