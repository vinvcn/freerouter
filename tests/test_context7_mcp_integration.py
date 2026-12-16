from __future__ import annotations

import asyncio
import os
import socket
import sys
from pathlib import Path

import httpx2
import pytest
import uvicorn
from mcp import ClientSession, StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client
from mcp.server import MCPServer
from mcp.types import CallToolResult, LATEST_PROTOCOL_VERSION, TextContent

from context7_mcp.identity import load_or_create_secret
from context7_mcp.proxy import CacheProxy
from context7_mcp.store import CacheStore
from context7_mcp.upstream import RemoteContext7

ROOT = Path(__file__).resolve().parents[1]


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def serve_upstream(server: MCPServer, port: int, ready: asyncio.Event):
    config = uvicorn.Config(
        server.streamable_http_app(stateless_http=True, json_response=True),
        host="127.0.0.1",
        port=port,
        log_level="error",
    )
    http_server = uvicorn.Server(config)
    task = asyncio.create_task(http_server.serve())
    while not http_server.started:
        if task.done():
            await task
            raise RuntimeError("upstream test server exited")
        await asyncio.sleep(0.01)
    ready.set()
    try:
        await task
    finally:
        http_server.should_exit = True


@pytest.mark.asyncio
async def test_remote_http_mcp_call_round_trip(tmp_path):
    calls = []

    upstream = MCPServer("fixture-context7")

    @upstream.tool(name="query-docs")
    async def query_docs(libraryId: str, query: str) -> CallToolResult:
        calls.append((libraryId, query))
        return CallToolResult(
            content=[TextContent(type="text", text=f"documentation for {query}")],
            structured_content={"libraryId": libraryId},
        )

    port = free_port()
    ready = asyncio.Event()
    server_task = asyncio.create_task(serve_upstream(upstream, port, ready))
    await asyncio.wait_for(ready.wait(), 5)
    endpoint = f"http://127.0.0.1:{port}/mcp"
    try:
        remote = RemoteContext7(endpoint, api_key="fixture-key")
        args = {"libraryId": "/org/docs", "query": "caching"}
        with CacheStore(tmp_path / "remote-cache.sqlite3") as store:
            proxy = CacheProxy(store=store, upstream=remote, secret=bytes(range(32)), endpoint=endpoint)
            first = await proxy.call_tool("query-docs", args)
            second = await proxy.call_tool("query-docs", args)
            assert first.outcome == "INITIAL"
            assert first.result["structuredContent"] == {"libraryId": "/org/docs"}
            assert second.outcome == "HIT"
            assert calls == [("/org/docs", "caching")]
    finally:
        server_task.cancel()
        await asyncio.gather(server_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_real_http_proxy_supports_url_clients_and_shared_cache(tmp_path):
    calls = []
    upstream = MCPServer("fixture-context7-http-client")

    @upstream.tool(name="query-docs")
    async def query_docs(libraryId: str, query: str) -> CallToolResult:
        calls.append((libraryId, query))
        return CallToolResult(content=[TextContent(type="text", text="HTTP documentation")])

    upstream_port = free_port()
    ready = asyncio.Event()
    upstream_task = asyncio.create_task(serve_upstream(upstream, upstream_port, ready))
    await asyncio.wait_for(ready.wait(), 5)
    proxy_port = free_port()
    env = os.environ.copy()
    env.update({
        "CONTEXT7_MCP_TRANSPORT": "streamable-http",
        "CONTEXT7_MCP_HOST": "127.0.0.1",
        "CONTEXT7_MCP_PORT": str(proxy_port),
        "CONTEXT7_MCP_ALLOWED_HOSTS": f"mcp.example.com,127.0.0.1:{proxy_port}",
        "CONTEXT7_MCP_ALLOWED_ORIGINS": "https://mcp.example.com",
        "CONTEXT7_MCP_URL": f"http://127.0.0.1:{upstream_port}/mcp",
        "CONTEXT7_CACHE_PATH": str(tmp_path / "http-cache.sqlite3"),
        "CONTEXT7_CACHE_SECRET_PATH": str(tmp_path / "hmac-secret"),
        "CONTEXT7_API_KEY": "fixture-key",
        "PYTHONPATH": str(ROOT),
    })
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "context7_mcp",
        cwd=ROOT,
        env=env,
        start_new_session=True,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        for _ in range(100):
            if process.returncode is not None:
                _, stderr = await process.communicate()
                raise RuntimeError(stderr.decode())
            try:
                _, writer = await asyncio.open_connection("127.0.0.1", proxy_port)
                writer.close()
                await writer.wait_closed()
                break
            except OSError:
                await asyncio.sleep(0.05)
        else:
            raise RuntimeError("HTTP proxy did not start")
        args = {"libraryId": "/org/docs", "query": "HTTP cache"}
        with socket.create_connection(("127.0.0.1", proxy_port)) as sock:
            sock.sendall(
                b"GET /mcp HTTP/1.1\r\n"
                b"Host: untrusted.example\r\nConnection: close\r\n\r\n"
            )
            assert b" 421 " in sock.recv(1024)
        for _ in range(2):
            async with streamable_http_client(
                f"http://127.0.0.1:{proxy_port}/mcp"
            ) as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    tools = await session.list_tools()
                    assert {tool.name for tool in tools.tools} == {
                        "resolve-library-id", "query-docs"
                    }
                    result = await session.call_tool("query-docs", args)
                assert result.is_error is False
                assert result.content[0].text == "HTTP documentation"
        assert calls == [("/org/docs", "HTTP cache")]
        async with httpx2.AsyncClient(
            base_url=f"http://127.0.0.1:{proxy_port}", trust_env=False
        ) as client:
            response = await client.get(
                "/mcp",
                headers={
                    "Host": "mcp.example.com",
                    "Origin": "https://mcp.example.com",
                    "MCP-Protocol-Version": LATEST_PROTOCOL_VERSION,
                },
            )
            assert response.status_code == 405
            response = await client.get(
                "/mcp",
                headers={
                    "Origin": f"http://localhost:{proxy_port}",
                    "MCP-Protocol-Version": LATEST_PROTOCOL_VERSION,
                },
            )
            assert response.status_code == 405
    finally:
        process.terminate()
        try:
            await asyncio.wait_for(process.wait(), 5)
        except TimeoutError:
            process.kill()
            await process.wait()
        upstream_task.cancel()
        await asyncio.gather(upstream_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_real_stdio_proxy_reuses_cache_after_restart(tmp_path):
    calls = []

    upstream = MCPServer("fixture-context7-stdio")

    @upstream.tool(name="query-docs")
    async def query_docs(libraryId: str, query: str) -> CallToolResult:
        calls.append((libraryId, query))
        return CallToolResult(content=[TextContent(type="text", text="stdio documentation")])

    port = free_port()
    ready = asyncio.Event()
    server_task = asyncio.create_task(serve_upstream(upstream, port, ready))
    await asyncio.wait_for(ready.wait(), 5)
    cache_path = tmp_path / "cache.sqlite3"
    load_or_create_secret(tmp_path / "hmac-secret")
    env = {
        "CONTEXT7_MCP_URL": f"http://127.0.0.1:{port}/mcp",
        "CONTEXT7_CACHE_PATH": str(cache_path),
        "CONTEXT7_CACHE_SECRET_PATH": str(tmp_path / "hmac-secret"),
        "CONTEXT7_CACHE_TTL_S": "86400",
        "PYTHONPATH": str(ROOT),
    }
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "context7_mcp"],
        cwd=ROOT,
        env=env,
    )
    args = {"libraryId": "/org/docs", "query": "stdio cache"}
    try:
        for _ in range(2):
            async with stdio_client(params) as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    tools = await session.list_tools()
                    assert {tool.name for tool in tools.tools} == {
                        "resolve-library-id", "query-docs"
                    }
                    result = await session.call_tool("query-docs", args)
                    assert result.is_error is False
                    assert result.content[0].text == "stdio documentation"
        assert calls == [("/org/docs", "stdio cache")]
        with CacheStore(cache_path) as store:
            entry = store.list_entries()[0]
            assert entry["revision"] == 1
            assert entry["result_kind"] == "success"
            assert len(store.history(entry["cache_key"])) == 1
            assert store.summary()["history"] == {"INITIAL": 1}
        assert cache_path.stat().st_mode & 0o777 == 0o600
    finally:
        server_task.cancel()
        await asyncio.gather(server_task, return_exceptions=True)
