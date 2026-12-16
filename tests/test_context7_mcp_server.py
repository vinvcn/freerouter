from __future__ import annotations

import pathlib

import pytest
from mcp import Client

from context7_mcp.__main__ import transport_security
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
    assert captured["trust_env"] is False
    assert upstream._client is None
    # Calls outside an explicit context are lazy, not an error.
    await upstream.call_tool("query-docs", {})
    assert len(captured) > 0


def test_main_prunes_retained_data_before_starting_server(monkeypatch, tmp_path):
    import time

    from context7_mcp import __main__ as cli
    from context7_mcp.identity import cache_key, content_hash, load_or_create_secret
    from context7_mcp.results import result_size

    cache_path = tmp_path / "cache.sqlite3"
    secret_path = tmp_path / "hmac-secret"
    secret = load_or_create_secret(secret_path)
    principal = "principal"
    key = cache_key(
        secret,
        endpoint="https://mcp.context7.com/mcp",
        principal=principal,
        tool_name="query-docs",
        arguments={"libraryId": "/org/docs", "query": "old"},
    )
    result = {"content": [{"type": "text", "text": "old"}]}
    old = time.time() - 91 * 86400
    with CacheStore(cache_path) as store:
        store.record_success(
            cache_key=key,
            endpoint="https://mcp.context7.com/mcp",
            principal=principal,
            tool_name="query-docs",
            arguments={"libraryId": "/org/docs", "query": "old"},
            result=result,
            content_hash=content_hash(result),
            response_bytes=result_size(result),
            trigger="MISS",
            requested_at=old,
            fetched_at=old,
        )

    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(cache_path))
    monkeypatch.setenv("CONTEXT7_CACHE_SECRET_PATH", str(secret_path))
    monkeypatch.delenv("CONTEXT7_API_KEY", raising=False)

    class FakeUpstream:
        def __init__(self, endpoint, **kwargs):
            pass

    class FakeServer:
        def run(self):
            with CacheStore(cache_path, read_only=True) as store:
                assert store.list_entries() == []

    monkeypatch.setattr(cli, "RemoteContext7", FakeUpstream)
    monkeypatch.setattr(cli, "create_server", lambda proxy: FakeServer())

    cli.main()


def test_default_cache_path_is_independent_of_working_directory(monkeypatch, tmp_path):
    monkeypatch.delenv("CONTEXT7_CACHE_PATH", raising=False)
    monkeypatch.delenv("CONTEXT7_CACHE_SECRET_PATH", raising=False)
    monkeypatch.delenv("CONTEXT7_CACHE_HMAC_KEY_FILE", raising=False)
    monkeypatch.chdir(tmp_path)
    settings = Settings.from_env()
    assert settings.cache_path == (
        pathlib.Path.home() / ".local" / "share" / "context7-mcp" / "cache.sqlite3"
    )


def test_settings_defaults_and_validation(monkeypatch, tmp_path):
    for name in (
        "CONTEXT7_MCP_TRANSPORT", "CONTEXT7_MCP_HOST", "CONTEXT7_MCP_PORT",
        "CONTEXT7_MCP_ALLOWED_HOSTS", "CONTEXT7_MCP_ALLOWED_ORIGINS",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("CONTEXT7_API_KEY", raising=False)
    monkeypatch.delenv("CONTEXT7_API_KEY_FILE", raising=False)
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(tmp_path / "cache.sqlite3"))
    monkeypatch.delenv("CONTEXT7_CACHE_HMAC_KEY_FILE", raising=False)
    monkeypatch.delenv("CONTEXT7_CACHE_SECRET_PATH", raising=False)
    settings = Settings.from_env()
    assert settings.cache_path == tmp_path / "cache.sqlite3"
    assert settings.secret_path == tmp_path / "hmac-secret"
    assert settings.ttl_seconds == 86400
    assert settings.api_key is None
    assert settings.transport == "stdio"
    assert settings.host == "127.0.0.1"
    assert settings.port == 8081
    assert settings.allowed_hosts == ()
    assert settings.allowed_origins == ()
    monkeypatch.setenv("CONTEXT7_MCP_TRANSPORT", "invalid")
    with pytest.raises(ValueError, match="CONTEXT7_MCP_TRANSPORT"):
        Settings.from_env()
    monkeypatch.delenv("CONTEXT7_MCP_TRANSPORT")
    monkeypatch.setenv("CONTEXT7_CACHE_TTL_S", "0")
    with pytest.raises(ValueError, match="positive"):
        Settings.from_env()
    monkeypatch.setenv("CONTEXT7_CACHE_TTL_S", "nope")
    with pytest.raises(ValueError, match="number"):
        Settings.from_env()
    for invalid in ("nan", "inf", "-inf"):
        monkeypatch.setenv("CONTEXT7_CACHE_TTL_S", invalid)
        with pytest.raises(ValueError, match="finite positive"):
            Settings.from_env()


def test_non_loopback_transport_keeps_protection_enabled(monkeypatch, tmp_path):
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(tmp_path / "cache.sqlite3"))
    monkeypatch.setenv("CONTEXT7_CACHE_SECRET_PATH", str(tmp_path / "secret"))
    monkeypatch.setenv("CONTEXT7_MCP_HOST", "0.0.0.0")
    monkeypatch.delenv("CONTEXT7_MCP_ALLOWED_HOSTS", raising=False)
    monkeypatch.delenv("CONTEXT7_MCP_ALLOWED_ORIGINS", raising=False)
    security = transport_security(Settings.from_env())
    assert security.enable_dns_rebinding_protection is True
    assert "127.0.0.1:*" in security.allowed_hosts
    assert "http://localhost:*" in security.allowed_origins


def test_api_key_file_and_environment_precedence(monkeypatch, tmp_path):
    key_file = tmp_path / "context7-key"
    key_file.write_text("ctx7sk_file_secret\n", encoding="utf-8")
    key_file.chmod(0o600)
    monkeypatch.delenv("CONTEXT7_API_KEY", raising=False)
    monkeypatch.setenv("CONTEXT7_API_KEY_FILE", str(key_file))
    assert Settings.from_env().api_key == "ctx7sk_file_secret"

    monkeypatch.setenv("CONTEXT7_API_KEY", "ctx7sk_env_secret")
    assert Settings.from_env().api_key == "ctx7sk_env_secret"

    monkeypatch.delenv("CONTEXT7_API_KEY")
    monkeypatch.setenv("CONTEXT7_API_KEY_FILE", str(tmp_path / "missing"))
    with pytest.raises(ValueError, match="CONTEXT7_API_KEY_FILE"):
        Settings.from_env()
